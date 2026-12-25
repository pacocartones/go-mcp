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
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/ThinkInAIXYZ/go-mcp/client"
	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/server"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

type userKey struct{}

type gen func(context.Context) string

type notify struct {
	*client.BaseNotifyHandler
	ch chan struct{}
}

func (n *notify) ToolsListChanged(context.Context, *protocol.ToolListChangedNotification) error {
	select {
	case n.ch <- struct{}{}:
	default:
	}
	return nil
}

func label(id string) string {
	if _, err := uuid.Parse(id); err == nil {
		return "random"
	}
	return fmt.Sprintf("%q", id)
}

func short(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "error: deadline exceeded"
	}
	s := strings.ReplaceAll(err.Error(), "\n", " ")
	if i := strings.Index(s, "http://"); i >= 0 {
		s = s[:i] + "URL"
	}
	if len(s) > 110 {
		s = s[:110]
	}
	return "error: " + s
}

func whoami(c *client.Client) string {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	r, err := c.CallTool(ctx, protocol.NewCallToolRequestWithRawArguments("whoami", json.RawMessage(`{}`)))
	if err != nil {
		return "call " + short(err)
	}
	return r.Content[0].(*protocol.TextContent).Text
}

func tool(name string) *protocol.Tool {
	return &protocol.Tool{Name: name, InputSchema: protocol.InputSchema{Type: protocol.Object}}
}

func handler(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
	id, err := server.GetSessionIDFromCtx(ctx)
	if err != nil {
		id = "no session"
	} else {
		id = label(id)
	}
	return &protocol.CallToolResult{Content: []protocol.Content{&protocol.TextContent{Type: "text", Text: id}}}, nil
}

// run opens the clients one after another; reopen closes each one before the next.
func run(kind string, opts []server.Option, users []string, reopen bool) string {
	var tr transport.ServerTransport
	var url string
	var err error
	mux := http.NewServeMux()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := r.Header.Get("X-User")
		if u == "" {
			u = r.URL.Query().Get("user")
		}
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey{}, u)))
	}))
	var sr, cr *io.PipeReader
	var sw, cw *io.PipeWriter
	switch kind {
	case "stateful", "stateless":
		mode := transport.Stateful
		if kind == "stateless" {
			mode = transport.Stateless
		}
		var h *transport.StreamableHTTPHandler
		tr, h, err = transport.NewStreamableHTTPServerTransportAndHandler(
			transport.WithStreamableHTTPServerTransportAndHandlerOptionStateMode(mode))
		if err == nil {
			mux.Handle("/mcp", h.HandleMCP())
		}
		url = ts.URL + "/mcp"
	case "sse":
		var h *transport.SSEHandler
		tr, h, err = transport.NewSSEServerTransportAndHandler(ts.URL + "/message")
		if err == nil {
			mux.Handle("/sse", h.HandleSSE())
			mux.Handle("/message", h.HandleMessage())
		}
		url = ts.URL + "/sse"
	case "pipe":
		sr, cw = io.Pipe()
		cr, sw = io.Pipe()
		tr = transport.NewMockServerTransport(sr, sw)
	}
	if err != nil {
		return "transport " + short(err)
	}
	s, err := server.NewServer(tr, opts...)
	if err != nil {
		return "NewServer " + short(err)
	}
	s.RegisterTool(tool("whoami"), handler)
	stopped := make(chan string, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				stopped <- "Run panics (the program ends)"
			}
		}()
		_ = s.Run()
	}()

	var parts []string
	var cs []*client.Client
	var ns []*notify
	for _, u := range users {
		var ct transport.ClientTransport
		switch kind {
		case "pipe":
			ct = transport.NewMockClientTransport(cr, cw)
		case "sse":
			ct, err = transport.NewSSEClientTransport(url + "?user=" + u)
		default:
			ct, err = transport.NewStreamableHTTPClientTransport(url,
				transport.WithStreamableHTTPClientOptionHeader(map[string]string{"X-User": u}))
		}
		if err != nil {
			return "client transport " + short(err)
		}
		n := &notify{client.NewBaseNotifyHandler(), make(chan struct{}, 1)}
		type res struct {
			c   *client.Client
			err error
		}
		got := make(chan res, 1)
		go func() {
			c, err := client.NewClient(ct, client.WithNotifyHandler(n), client.WithInitTimeout(3*time.Second))
			got <- res{c, err}
		}()
		select {
		case r := <-got:
			if r.err != nil {
				parts = append(parts, "connect "+short(r.err))
				continue
			}
			parts = append(parts, whoami(r.c))
			if reopen {
				_ = r.c.Close()
				time.Sleep(500 * time.Millisecond)
				continue
			}
			cs, ns = append(cs, r.c), append(ns, n)
		case why := <-stopped:
			parts = append(parts, why)
		case <-time.After(8 * time.Second):
			parts = append(parts, "client still not connected after 8 s")
		}
	}
	if len(cs) == 0 {
		return strings.Join(parts, "; ")
	}
	if kind != "stateless" {
		time.Sleep(2 * time.Second) // the client opens its GET stream after a second
		s.RegisterTool(tool("new"), handler)
		for i, n := range ns {
			select {
			case <-n.ch:
				parts = append(parts, fmt.Sprintf("client %d notified", i+1))
			case <-time.After(3 * time.Second):
				parts = append(parts, fmt.Sprintf("client %d NOT notified", i+1))
			}
		}
	}
	for i, c := range cs {
		parts = append(parts, fmt.Sprintf("client %d again %s", i+1, whoami(c)))
	}
	return strings.Join(parts, "; ")
}

func fixed(s string) gen { return func(context.Context) string { return s } }

func byUser(ctx context.Context) string {
	u, _ := ctx.Value(userKey{}).(string)
	return "user-" + u
}

func counter() gen {
	var n int64
	return func(context.Context) string { return fmt.Sprintf("s-%d", atomic.AddInt64(&n, 1)) }
}

func with(g gen) server.Option { return server.WithGenSessionIDFunc(g) }

func main() {
	log.SetOutput(io.Discard)
	one, two := []string{"ana"}, []string{"ana", "ben"}
	var results []chan string
	var names []string
	slots := make(chan struct{}, 8)
	add := func(name, kind string, users []string, reopen bool, opts ...server.Option) {
		ch := make(chan string, 1)
		names, results = append(names, kind+": "+name), append(results, ch)
		go func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			ch <- run(kind, opts, users, reopen)
		}()
	}

	for _, kind := range []string{"stateful", "sse", "pipe", "stateless"} {
		users := two
		if kind == "pipe" {
			users = one
		}
		add("no option", kind, users, false)
		add("counter", kind, users, false, with(counter()))
		add("counter, WithSessionMaxIdleTime and WithPagination after it", kind, users, false, with(counter()),
			server.WithSessionMaxIdleTime(time.Hour), server.WithPagination(5))
		add("ID from the request context", kind, users, false, with(byUser))
		add("JWT-like ID", kind, one, false, with(fixed("eyJhbGciOi.J9-_~+/=.abc")))
		add("option given twice, the last one wins", kind, one, false, with(fixed("first")), with(fixed("second")))
		add("empty ID", kind, users, false, with(fixed("")))
		add("ID with a space", kind, one, false, with(fixed("two words")))
		add("ID with a line break", kind, one, false, with(fixed("a\r\nb")))
		add("ID that is not ASCII", kind, one, false, with(fixed("sesi\u00f3n")))
		add("ID of 4000 characters", kind, one, false, with(fixed(strings.Repeat("x", 4000))))
		add("nil function", kind, one, false, with(nil))
		add("function that panics", kind, one, false, with(func(context.Context) string { panic("no user") }))
		if kind != "pipe" {
			add("same ID for two open clients", kind, two, false, with(fixed("same")))
			add("same ID after the first client closed", kind, two, true, with(fixed("same")))
		}
	}
	for i, ch := range results {
		fmt.Printf("%s\t%s\n", names[i], strings.ReplaceAll(<-ch, strings.Repeat("x", 4000), "x...x"))
	}
}
