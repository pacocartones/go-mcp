package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ThinkInAIXYZ/go-mcp/client"
	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

const sessionHeader = "Mcp-Session-Id"

// newStatefulHandler returns the MCP endpoint of a new stateful Streamable HTTP server with one tool, "session",
// which returns the ID of the session that the call belongs to.
func newStatefulHandler(t *testing.T) http.Handler {
	t.Helper()

	tr, handler, err := transport.NewStreamableHTTPServerTransportAndHandler(
		transport.WithStreamableHTTPServerTransportAndHandlerOptionStateMode(transport.Stateful))
	if err != nil {
		t.Fatalf("NewStreamableHTTPServerTransportAndHandler: %v", err)
	}
	s, err := NewServer(tr)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	s.RegisterTool(&protocol.Tool{Name: "session", InputSchema: protocol.InputSchema{Type: protocol.Object}},
		func(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
			sessionID, err := GetSessionIDFromCtx(ctx)
			if err != nil {
				return nil, err
			}
			return protocol.NewCallToolResult([]protocol.Content{&protocol.TextContent{Type: "text", Text: sessionID}}, false), nil
		})
	return handler.HandleMCP()
}

func serveMCP(handler http.Handler, method, sessionID, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if sessionID != "" {
		req.Header.Set(sessionHeader, sessionID)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

// A POST or GET that names a session the server does not have gets a 404, which tells the client to start a new session.
// One that names no session where it needs one keeps its 400. An InitializeRequest starts a new session in any case.
func TestStatefulStatusForUnknownSession(t *testing.T) {
	const (
		initialize = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},` +
			`"clientInfo":{"name":"test","version":"1"}}}`
		listTools = `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`
		response  = `{"jsonrpc":"2.0","id":3,"result":{}}`
	)
	handler := newStatefulHandler(t)
	closed := serveMCP(handler, http.MethodPost, "", initialize).Header().Get(sessionHeader)
	if closed == "" {
		t.Fatal("initialize returned no session ID")
	}
	if w := serveMCP(handler, http.MethodPost, closed, listTools); w.Code != http.StatusOK {
		t.Fatalf("POST in the open session: got status %d, want %d", w.Code, http.StatusOK)
	}
	if w := serveMCP(handler, http.MethodDelete, closed, ""); w.Code != http.StatusOK {
		t.Fatalf("DELETE: got status %d, want %d", w.Code, http.StatusOK)
	}

	tests := []struct {
		name, method, sessionID, body string
		want                          int
	}{
		{"GET, closed session", http.MethodGet, closed, "", http.StatusNotFound},
		{"GET, session of another process", http.MethodGet, "gone", "", http.StatusNotFound},
		{"GET, no session", http.MethodGet, "", "", http.StatusBadRequest},
		{"POST, closed session", http.MethodPost, closed, listTools, http.StatusNotFound},
		{"POST, session of another process", http.MethodPost, "gone", listTools, http.StatusNotFound},
		{"POST, initialize naming a session of another process", http.MethodPost, "gone", initialize, http.StatusOK},
		{"POST, response without session", http.MethodPost, "", response, http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if w := serveMCP(handler, tt.method, tt.sessionID, tt.body); w.Code != tt.want {
				t.Errorf("got status %d (%s), want %d", w.Code, w.Body, tt.want)
			}
		})
	}
}

// A client that is connected when the server restarts must be able to go on: its session is gone with the old process.
func TestClientGoesOnAfterStatefulServerRestart(t *testing.T) {
	var current atomic.Value
	current.Store(newStatefulHandler(t))
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current.Load().(http.Handler).ServeHTTP(w, r)
	}))
	defer httpSrv.Close()

	tr, err := transport.NewStreamableHTTPClientTransport(httpSrv.URL)
	if err != nil {
		t.Fatalf("NewStreamableHTTPClientTransport: %v", err)
	}
	c, err := client.NewClient(tr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	callTool := func(when string) string {
		t.Helper()
		result, callErr := c.CallTool(ctx, protocol.NewCallToolRequest("session", nil))
		if callErr != nil {
			t.Fatalf("CallTool %s the restart: %v", when, callErr)
		}
		text, ok := result.Content[0].(*protocol.TextContent)
		if !ok || result.IsError {
			t.Fatalf("CallTool %s the restart: got %+v, want the session ID", when, result.Content[0])
		}
		return text.Text
	}

	first := callTool("before")
	current.Store(newStatefulHandler(t))
	if second := callTool("after"); second == first {
		t.Fatalf("CallTool after the restart ran in session %q, want a new one", second)
	}
}
