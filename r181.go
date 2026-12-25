package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/ThinkInAIXYZ/go-mcp/client"
	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/server"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

type userKey struct{}
type gen = func(context.Context) string

func user(ctx context.Context) string { u, _ := ctx.Value(userKey{}).(string); return u }
func kind(id string) string {
	if _, err := uuid.Parse(id); err == nil {
		return "random"
	}
	return fmt.Sprintf("%q", id)
}

const initBody = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`
const callBody = `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"whoami"}}`

func whoami(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
	id, err := server.GetSessionIDFromCtx(ctx)
	if err != nil {
		id = "none"
	}
	return protocol.NewCallToolResult([]protocol.Content{&protocol.TextContent{Type: "text", Text: id}}, false), nil
}
func tool(n string) *protocol.Tool {
	return &protocol.Tool{Name: n, InputSchema: protocol.InputSchema{Type: protocol.Object}}
}

type srv struct {
	s  *server.Server
	ts *httptest.Server
}

func start(mode string, g gen) *srv {
	mux := http.NewServeMux()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey{}, r.Header.Get("X-User"))))
	}))
	var tr transport.ServerTransport
	if mode == "sse" {
		t, h, _ := transport.NewSSEServerTransportAndHandler("/message")
		mux.Handle("/mcp", h.HandleSSE())
		tr = t
	} else {
		t, h, _ := transport.NewStreamableHTTPServerTransportAndHandler(
			transport.WithStreamableHTTPServerTransportAndHandlerOptionStateMode(transport.Stateful))
		mux.Handle("/mcp", h.HandleMCP())
		tr = t
	}
	s, err := server.NewServer(tr, server.WithGenSessionIDFunc(g))
	if err != nil {
		panic(err)
	}
	s.RegisterTool(tool("whoami"), whoami)
	return &srv{s, ts}
}

// do returns status, session header and body; status 0 is a client error.
func (v *srv) do(d time.Duration, method, u, id, body string) (int, string, string) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, method, v.ts.URL+"/mcp", strings.NewReader(body))
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User", u)
	if id != "" {
		req.Header.Set("Mcp-Session-Id", id)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", "no answer"
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header.Get("Mcp-Session-Id"), string(b)
}

func out(name, format string, a ...any) { fmt.Printf("CASE\t%s\t%s\n", name, fmt.Sprintf(format, a...)) }

// together makes a function that returns only when n calls are inside it, at most 2 s later.
func together(n int, id string) gen {
	var mu sync.Mutex
	in, all := 0, make(chan struct{})
	return func(context.Context) string {
		mu.Lock()
		if in++; in == n {
			close(all)
		}
		mu.Unlock()
		select {
		case <-all:
		case <-time.After(2 * time.Second):
		}
		return id
	}
}

func atOnce(mode string) {
	const n, rounds = 32, 25
	given, random, distinct, wrong := map[int]int{}, 0, 0, 0
	for i := 0; i < rounds; i++ {
		v := start(mode, together(n, "same"))
		ids := make([]string, n)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		var wg sync.WaitGroup
		for j := 0; j < n; j++ {
			wg.Add(1)
			go func(j int) {
				defer wg.Done()
				if mode != "sse" {
					_, ids[j], _ = v.do(10*time.Second, "POST", "u", "", initBody)
					return
				}
				req, _ := http.NewRequestWithContext(ctx, "GET", v.ts.URL+"/mcp", nil)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					return
				}
				sc := bufio.NewScanner(resp.Body)
				for sc.Scan() {
					if k := strings.Index(sc.Text(), "sessionID="); k >= 0 {
						ids[j] = sc.Text()[k+10:]
						return
					}
				}
			}(j)
		}
		wg.Wait()
		seen, same := map[string]bool{}, 0
		for _, id := range ids {
			seen[id] = true
			if id == "same" {
				same++
			} else if kind(id) == "random" {
				random++
			}
			if mode != "sse" {
				if st, _, b := v.do(5*time.Second, "POST", "u", id, callBody); st != 200 || !strings.Contains(b, `"text":"`+id+`"`) {
					wrong++
				}
			}
		}
		given[same]++
		distinct += len(seen)
		cancel()
		v.ts.CloseClientConnections()
		v.ts.Close()
	}
	out(mode+": 32 sessions start at once with one ID, 25 rounds", "sessions with that ID per round: %v; random %d; distinct IDs %d of %d; wrong tool answers %d",
		given, random, distinct, n*rounds, wrong)
}

func churn() {
	v := start("http", func(context.Context) string { return "same" })
	var mu sync.Mutex
	same, bad := 0, 0
	stop := time.Now().Add(3 * time.Second)
	var wg sync.WaitGroup
	for j := 0; j < 8; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stop) {
				st, id, _ := v.do(5*time.Second, "POST", "u", "", initBody)
				st2, _, _ := v.do(5*time.Second, "POST", "u", id, callBody)
				v.do(5*time.Second, "DELETE", "u", id, "")
				mu.Lock()
				if id == "same" {
					same++
				}
				if st != 200 || st2 != 200 {
					bad++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if same > 1 {
		same = 2
	}
	b := "none"
	if bad > 0 {
		b = "some"
	}
	out("http: 8 clients open, call and close for 3 s with one ID", "the ID was given %d times (2 = more than once); failed opens or calls: %s", same, b)
}

func closed() {
	v := start("http", func(context.Context) string { return "same" })
	_, a, _ := v.do(5*time.Second, "POST", "u", "", initBody)
	v.do(5*time.Second, "DELETE", "u", a, "")
	s1, _, _ := v.do(5*time.Second, "POST", "u", a, callBody)
	_, b, _ := v.do(5*time.Second, "POST", "u", "", initBody)
	s2, _, _ := v.do(5*time.Second, "POST", "u", a, callBody)
	s3, _, _ := v.do(5*time.Second, "POST", "u", b, callBody)
	out("http: a client keeps a closed ID, then another session starts", "first %s, then %s; the closed ID answers %d before and %d after; the new session %d", kind(a), kind(b), s1, s2, s3)
}

func blocks() {
	release := make(chan struct{})
	g := func(ctx context.Context) string {
		if user(ctx) == "slow" {
			<-release
		}
		return "id-" + user(ctx)
	}
	v := start("http", g)
	got := make(chan string, 1)
	go func() {
		st, id, _ := v.do(20*time.Second, "POST", "slow", "", initBody)
		got <- fmt.Sprintf("%d %s", st, kind(id))
	}()
	time.Sleep(300 * time.Millisecond)
	_, f, _ := v.do(5*time.Second, "POST", "fast", "", initBody)
	st, _, _ := v.do(5*time.Second, "POST", "fast", f, callBody)
	early := "waits"
	select {
	case x := <-got:
		early = "answered " + x
		got <- x
	default:
	}
	reg := make(chan struct{})
	go func() { v.s.RegisterTool(tool("late"), whoami); close(reg) }()
	r := "returns"
	select {
	case <-reg:
	case <-time.After(3 * time.Second):
		r = "BLOCKED"
	}
	close(release)
	out("http: a function that blocks for one client", "other client %s, call %d; the blocked one %s; RegisterTool %s; after release: %s", kind(f), st, early, r, <-got)

	never := make(chan struct{})
	v = start("http", func(context.Context) string { <-never; return "x" })
	st, _, _ = v.do(time.Second, "POST", "u", "", initBody)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	t0, done := time.Now(), make(chan error, 1)
	go func() { done <- v.s.Shutdown(ctx) }()
	select {
	case <-done:
		how := "at once"
		if time.Since(t0) > time.Second {
			how = "at its own deadline"
		}
		out("http: a function that never returns", "client status %d after 1 s; Shutdown returns %s", st, how)
	case <-time.After(8 * time.Second):
		out("http: a function that never returns", "client status %d after 1 s; Shutdown HANGS past its deadline", st)
	}
}

func stdio() {
	exe, _ := os.Executable()
	for _, m := range []string{"ok", "empty", "panic", "nil"} {
		tr, err := transport.NewStdioClientTransport(exe, nil, transport.WithStdioClientOptionEnv("R181_CHILD="+m))
		if err != nil {
			panic(err)
		}
		type res struct{ s string }
		ch := make(chan res, 1)
		go func() {
			c, err := client.NewClient(tr, client.WithInitTimeout(4*time.Second))
			if err != nil {
				ch <- res{"client cannot connect"}
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			r, err := c.CallTool(ctx, protocol.NewCallToolRequestWithRawArguments("whoami", json.RawMessage(`{}`)))
			if err != nil {
				ch <- res{"call fails"}
				return
			}
			ch <- res{kind(r.Content[0].(*protocol.TextContent).Text)}
		}()
		select {
		case r := <-ch:
			out("stdio child process, function: "+m, "%s", r.s)
		case <-time.After(12 * time.Second):
			out("stdio child process, function: "+m, "client still not connected after 12 s")
		}
	}
}

func child(m string) {
	g := map[string]gen{"ok": func(context.Context) string { return "stdio-1" }, "empty": func(context.Context) string { return "" },
		"panic": func(context.Context) string { panic("no") }, "nil": nil}[m]
	s, err := server.NewServer(transport.NewStdioServerTransport(), server.WithGenSessionIDFunc(g))
	if err != nil {
		panic(err)
	}
	s.RegisterTool(tool("whoami"), whoami)
	_ = s.Run()
}

func main() {
	log.SetOutput(io.Discard)
	_ = child
	_ = start
	for i := 0; i < 5; i++ {
		tr, h, _ := transport.NewStreamableHTTPServerTransportAndHandler(
			transport.WithStreamableHTTPServerTransportAndHandlerOptionStateMode(transport.Stateful))
		s, err := server.NewServer(tr)
		if err != nil {
			panic(err)
		}
		never := make(chan struct{})
		s.RegisterTool(tool("block"), func(context.Context, *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
			<-never
			return nil, nil
		})
		post := func(id, body string) string {
			r := httptest.NewRequest("POST", "http://localhost/mcp", strings.NewReader(body))
			r.Header.Set("Accept", "application/json, text/event-stream")
			r.Header.Set("Content-Type", "application/json")
			if id != "" {
				r.Header.Set("Mcp-Session-Id", id)
			}
			w := httptest.NewRecorder()
			h.HandleMCP().ServeHTTP(w, r)
			return w.Header().Get("Mcp-Session-Id")
		}
		id := post("", initBody)
		go post(id, strings.Replace(callBody, "whoami", "block", 1))
		time.Sleep(300 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		t0 := time.Now()
		_ = s.Shutdown(ctx)
		cancel()
		out("shutdown with a tool call in flight, no socket", "waited for the call: %v", id != "" && time.Since(t0) > 900*time.Millisecond)
	}
}
