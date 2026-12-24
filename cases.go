package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ThinkInAIXYZ/go-mcp/client"
	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/server"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

type counter struct{ errors int64 }

func (*counter) Debugf(string, ...any)   {}
func (*counter) Infof(string, ...any)    {}
func (*counter) Warnf(string, ...any)    {}
func (c *counter) Errorf(string, ...any) { atomic.AddInt64(&c.errors, 1) }

func show(name string, result any) {
	fmt.Printf("%s\t%s\n", name, strings.ReplaceAll(fmt.Sprint(result), "\n", " "))
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var stopped int64 // tools that were told to stop

type sampler struct{}

func (sampler) CreateMessage(context.Context, *protocol.CreateMessageRequest) (*protocol.CreateMessageResult, error) {
	return protocol.NewCreateMessageResult(&protocol.TextContent{Type: "text", Text: "hi"}, protocol.RoleAssistant, "m", ""), nil
}

func text(s string) *protocol.CallToolResult {
	return protocol.NewCallToolResult([]protocol.Content{&protocol.TextContent{Type: "text", Text: s}}, false)
}

func newServer(mode transport.StateMode, started chan struct{}) http.Handler {
	quiet := &counter{}
	tr, h, err := transport.NewStreamableHTTPServerTransportAndHandler(
		transport.WithStreamableHTTPServerTransportAndHandlerOptionStateMode(mode),
		transport.WithStreamableHTTPServerTransportAndHandlerOptionLogger(quiet))
	must(err)
	s, err := server.NewServer(tr, server.WithLogger(quiet))
	must(err)
	add := func(name string, f server.ToolHandlerFunc) {
		s.RegisterTool(&protocol.Tool{Name: name, InputSchema: protocol.InputSchema{Type: protocol.Object}}, f)
	}
	add("fast", func(context.Context, *protocol.CallToolRequest) (*protocol.CallToolResult, error) { return text("fast"), nil })
	add("slow", func(context.Context, *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		time.Sleep(1500 * time.Millisecond)
		return text("slow"), nil
	})
	add("fails", func(context.Context, *protocol.CallToolRequest) (*protocol.CallToolResult, error) { return nil, errors.New("no such file") })
	add("panics", func(context.Context, *protocol.CallToolRequest) (*protocol.CallToolResult, error) { panic("bug in the tool") })
	add("waits", func(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		started <- struct{}{}
		select {
		case <-ctx.Done():
			atomic.AddInt64(&stopped, 1)
			return nil, ctx.Err()
		case <-time.After(20 * time.Second):
			return text("late"), nil
		}
	})
	add("progress", func(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		for i := 1; i <= 3; i++ {
			must(s.SendProgressNotification(ctx, protocol.NewProgressNotification(float64(i), 3, "")))
		}
		return text("done"), nil
	})
	add("samples", func(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		r, err := s.Sampling(ctx, protocol.NewCreateMessageRequest([]*protocol.SamplingMessage{}, 10))
		if err != nil {
			return nil, err
		}
		return text("sampled " + r.Content.(*protocol.TextContent).Text), nil
	})
	return h.HandleMCP()
}

func connect(url string) (*client.Client, *counter, error) {
	logs := &counter{}
	tr, err := transport.NewStreamableHTTPClientTransport(url, transport.WithStreamableHTTPClientOptionLogger(logs))
	must(err)
	c, err := client.NewClient(tr, client.WithSamplingHandler(sampler{}), client.WithLogger(logs), client.WithInitTimeout(3*time.Second))
	return c, logs, err
}

// run waits up to 3s for f, which uses a context without a deadline.
func run(f func() (*protocol.CallToolResult, error)) string {
	done := make(chan string, 1)
	go func() {
		r, err := f()
		if err != nil {
			done <- "error: " + err.Error()
			return
		}
		done <- r.Content[0].(*protocol.TextContent).Text
	}()
	select {
	case s := <-done:
		return s
	case <-time.After(3 * time.Second):
		return "STILL WAITING after 3s"
	}
}

func call(c *client.Client, tool string) func() (*protocol.CallToolResult, error) {
	return func() (*protocol.CallToolResult, error) {
		return c.CallTool(context.Background(), protocol.NewCallToolRequest(tool, nil))
	}
}

func main() {
	log.SetOutput(io.Discard)
	for _, mode := range []transport.StateMode{transport.Stateless, transport.Stateful} {
		started := make(chan struct{}, 10)
		hs := httptest.NewServer(newServer(mode, started))
		c, logs, err := connect(hs.URL)
		must(err)
		p := string(mode) + ": "
		show(p+"fast tool", run(call(c, "fast")))
		show(p+"slow tool", run(call(c, "slow")))
		show(p+"tool that returns an error", run(call(c, "fails")))
		show(p+"tool that does not exist", run(call(c, "nope")))
		show(p+"tool with progress", run(func() (*protocol.CallToolResult, error) {
			ch := make(chan *protocol.ProgressNotification, 5)
			r, err := c.CallToolWithProgressChan(context.Background(), protocol.NewCallToolRequest("progress", nil), ch)
			if err == nil && len(ch) != 3 {
				return nil, fmt.Errorf("%d progress messages", len(ch))
			}
			return r, err
		}))
		if mode == transport.Stateful {
			show(p+"tool that samples", run(call(c, "samples")))
		}
		show(p+"caller's deadline", run(func() (*protocol.CallToolResult, error) {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			return c.CallTool(ctx, protocol.NewCallToolRequest("waits", nil))
		}))
		<-started
		time.Sleep(300 * time.Millisecond)
		show(p+"errors logged by the client so far", atomic.LoadInt64(&logs.errors))

		other := make(chan string, 1)
		go func() { other <- run(call(c, "slow")) }()
		time.Sleep(200 * time.Millisecond)
		show(p+"tool that panics", run(call(c, "panics")))
		show(p+"slow call open beside the one that panicked", <-other)
		show(p+"next call", run(call(c, "fast")))

		cut := make(chan string, 1)
		go func() { cut <- run(call(c, "waits")) }()
		<-started
		before := atomic.LoadInt64(&stopped)
		hs.CloseClientConnections()
		show(p+"connection cut during a call", <-cut)
		time.Sleep(500 * time.Millisecond)
		show(p+"r107: the tool of the cut call was told to stop", atomic.LoadInt64(&stopped)-before)
		show(p+"next call after the cut", run(call(c, "fast")))

		go func() { cut <- run(call(c, "waits")) }()
		<-started
		go func() { _ = c.Close() }()
		show(p+"client closed during a call", <-cut)
	}

	// session deleted during a call
	var session atomic.Value
	started := make(chan struct{}, 10)
	h := newServer(transport.Stateful, started)
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id := r.Header.Get("Mcp-Session-Id"); id != "" {
			session.Store(id)
		}
		h.ServeHTTP(w, r)
	}))
	c, _, err := connect(hs.URL)
	must(err)
	cut := make(chan string, 1)
	go func() { cut <- run(call(c, "waits")) }()
	<-started
	req, err := http.NewRequest(http.MethodDelete, hs.URL, nil)
	must(err)
	req.Header.Set("Mcp-Session-Id", session.Load().(string))
	resp, err := http.DefaultClient.Do(req)
	must(err)
	resp.Body.Close()
	show("session deleted during a call", <-cut)
	show("next call after the delete", run(call(c, "fast")))

	// a reverse proxy that ends each request after 700 ms
	backend := httptest.NewServer(newServer(transport.Stateless, started))
	target, err := url.Parse(backend.URL)
	must(err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorLog = log.New(io.Discard, "", 0)
	proxy.FlushInterval = -1
	front := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 700*time.Millisecond)
		defer cancel()
		proxy.ServeHTTP(w, r.WithContext(ctx))
	}))
	front.Config.ErrorLog = log.New(io.Discard, "", 0)
	front.Start()
	c, _, err = connect(front.URL)
	must(err)
	show("proxy: fast tool", run(call(c, "fast")))
	show("proxy: tool slower than the proxy allows", run(call(c, "slow")))

	// servers written by others
	for _, v := range []struct{ name, answer string }{
		{"foreign: JSON body", "json"}, {"foreign: numeric id in the response", "number"}, {"foreign: response in one event without final blank line", "eof"},
		{"foreign: response of another id", "wrong"}, {"foreign: 202 and nothing else", "202"}, {"foreign: empty stream, response on the GET stream", "get"},
		{"foreign: initialize answered by an empty stream", "init"},
	} {
		v := v
		answers := make(chan string, 1)
		hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				if v.answer != "get" {
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				select {
				case a := <-answers:
					fmt.Fprintf(w, "data: %s\n\n", a)
				case <-r.Context().Done():
				}
				return
			}
			b, _ := io.ReadAll(r.Body)
			m := &protocol.JSONRPCRequest{}
			_ = json.Unmarshal(b, m)
			var result any
			switch m.Method {
			case protocol.Initialize:
				if v.answer == "init" {
					w.Header().Set("Content-Type", "text/event-stream")
					return
				}
				w.Header().Set("Mcp-Session-Id", "s")
				result = protocol.NewInitializeResult(&protocol.Implementation{}, &protocol.ServerCapabilities{Tools: &protocol.ToolsCapability{}}, protocol.Version, "")
			case protocol.ToolsCall:
				result = text("answer")
			default:
				w.WriteHeader(http.StatusAccepted)
				return
			}
			out, _ := json.Marshal(protocol.NewJSONRPCSuccessResponse(m.ID, result))
			if m.Method == protocol.Initialize || v.answer == "json" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(out)
				return
			}
			if v.answer == "202" {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			switch v.answer {
			case "number":
				fmt.Fprintf(w, "data: %s\n\n", strings.Replace(string(out), fmt.Sprintf(`"id":%q`, m.ID), fmt.Sprintf(`"id":%v`, m.ID), 1))
			case "eof":
				fmt.Fprintf(w, "data: %s\n", out)
			case "wrong":
				fmt.Fprintf(w, "data: %s\n\n", strings.Replace(string(out), fmt.Sprintf(`"id":%q`, m.ID), `"id":"99"`, 1))
			case "get":
				go func() {
					time.Sleep(200 * time.Millisecond)
					answers <- string(out)
				}()
			}
		}))
		c, _, err := connect(hs.URL)
		if err != nil {
			show(v.name, "NewClient: "+err.Error())
			continue
		}
		if v.answer == "get" {
			time.Sleep(1300 * time.Millisecond) // the client opens its GET stream after a second
		}
		show(v.name, run(call(c, "any")))
	}
}
