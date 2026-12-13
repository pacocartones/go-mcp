package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

const wantActive = false

// Proof only: a Stateful Streamable HTTP client with no GET stream, a tool call longer than the sweep tick (1 s here).
func TestE2ELongCallOnStatefulStreamableHTTP(t *testing.T) {
	tr, handler, err := transport.NewStreamableHTTPServerTransportAndHandler(
		transport.WithStreamableHTTPServerTransportAndHandlerOptionStateMode(transport.Stateful))
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewServer(tr)
	if err != nil {
		t.Fatal(err)
	}
	s.RegisterTool(&protocol.Tool{Name: "slow", InputSchema: protocol.InputSchema{Type: protocol.Object}},
		func(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
			select {
			case <-ctx.Done():
				t.Logf("handler canceled: %v", ctx.Err())
				return nil, ctx.Err()
			case <-time.After(4 * time.Second):
			}
			return &protocol.CallToolResult{Content: []protocol.Content{&protocol.TextContent{Type: "text", Text: "finished"}}}, nil
		})
	go func() { _ = s.Run() }()
	ts := httptest.NewServer(handler.HandleMCP())
	defer ts.Close()

	var session string
	post := func(body string) string {
		req, _ := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(body))
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Content-Type", "application/json")
		if session != "" {
			req.Header.Set("Mcp-Session-Id", session)
		}
		resp, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		if session == "" {
			session = resp.Header.Get("Mcp-Session-Id")
		}
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	post(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}`)
	if session == "" {
		t.Fatal("no session id")
	}
	post(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	out := post(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"slow"}}`)
	active := s.sessionManager.IsActiveSession(session)
	if !strings.Contains(out, "finished") {
		t.Fatalf("the tool call got no result on its POST stream: %q (session active: %v)", out, active)
	}
	if active != wantActive {
		t.Fatalf("session active when the call ended: %v, want %v", active, wantActive)
	}
	time.Sleep(2500 * time.Millisecond)
	if s.sessionManager.IsActiveSession(session) {
		t.Fatal("the session is still open 2.5 s after the call ended")
	}
}
