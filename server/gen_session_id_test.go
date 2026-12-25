package server

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

type tenantKey struct{}

// serveTenant starts handler behind a middleware that puts the X-Tenant header in the request context.
func serveTenant(t *testing.T, handler http.Handler) string {
	t.Helper()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), tenantKey{}, r.Header.Get("X-Tenant"))))
	}))
	t.Cleanup(ts.Close)
	return ts.URL
}

func tenantSessionID(ctx context.Context) string {
	tenant, _ := ctx.Value(tenantKey{}).(string)
	return "session-of-" + tenant
}

func do(t *testing.T, method, url, sessionID, body string) *http.Response {
	t.Helper()

	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("X-Tenant", "acme")
	if sessionID != "" {
		req.Header.Set("Mcp-Session-Id", sessionID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestWithGenSessionIDFuncStreamableHTTP(t *testing.T) {
	tr, handler, err := transport.NewStreamableHTTPServerTransportAndHandler(
		transport.WithStreamableHTTPServerTransportAndHandlerOptionStateMode(transport.Stateful))
	if err != nil {
		t.Fatalf("transport: %v", err)
	}
	s, err := NewServer(tr, WithGenSessionIDFunc(tenantSessionID))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	s.RegisterTool(&protocol.Tool{Name: "whoami", InputSchema: protocol.InputSchema{Type: protocol.Object}},
		func(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
			sessionID, err := GetSessionIDFromCtx(ctx)
			if err != nil {
				return nil, err
			}
			return protocol.NewCallToolResult([]protocol.Content{&protocol.TextContent{Type: "text", Text: sessionID}}, false), nil
		})
	url := serveTenant(t, handler.HandleMCP())

	const initialize = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26",` +
		`"capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`
	sessionID := do(t, http.MethodPost, url, "", initialize).Header.Get("Mcp-Session-Id")
	if sessionID != "session-of-acme" {
		t.Fatalf("Mcp-Session-Id = %q, want the ID from WithGenSessionIDFunc, %q", sessionID, "session-of-acme")
	}

	resp := do(t, http.MethodPost, url, sessionID, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"whoami"}}`)
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read the tool result: %v", err)
	}
	if !strings.Contains(string(body), `"text":"session-of-acme"`) {
		t.Fatalf("tool result = %s, want the session ID session-of-acme", body)
	}
}

func TestWithGenSessionIDFuncSSE(t *testing.T) {
	tr, handler, err := transport.NewSSEServerTransportAndHandler("/message")
	if err != nil {
		t.Fatalf("transport: %v", err)
	}
	if _, err = NewServer(tr, WithGenSessionIDFunc(tenantSessionID)); err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	resp := do(t, http.MethodGet, serveTenant(t, handler.HandleSSE()), "", "")

	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		if !strings.HasPrefix(scanner.Text(), "data: ") {
			continue
		}
		if want := "data: /message?sessionID=session-of-acme"; scanner.Text() != want {
			t.Fatalf("endpoint event = %q, want the ID from WithGenSessionIDFunc, %q", scanner.Text(), want)
		}
		return
	}
	t.Fatalf("the stream ended without an endpoint event: %v", scanner.Err())
}

func newGenSessionIDServer(t *testing.T, genSessionID func(context.Context) string) *Server {
	t.Helper()

	reader, _ := io.Pipe()
	_, writer := io.Pipe()
	s, err := NewServer(transport.NewMockServerTransport(reader, writer), WithGenSessionIDFunc(genSessionID))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return s
}

func requireRandomSession(t *testing.T, s *Server, sessionID string) {
	t.Helper()

	if _, err := uuid.Parse(sessionID); err != nil {
		t.Fatalf("session ID = %q, want a random UUID", sessionID)
	}
	if !s.sessionManager.IsActiveSession(sessionID) {
		t.Fatalf("session %q is not open", sessionID)
	}
}

func TestWithGenSessionIDFuncUnusableID(t *testing.T) {
	for name, generated := range map[string]string{
		"empty":         "",
		"space":         "two words",
		"line break":    "a\r\nb",
		"delete":        "a\x7f",
		"not ASCII":     "sesi\u00f3n",
		"invalid UTF-8": "a\xff",
	} {
		t.Run(name, func(t *testing.T) {
			s := newGenSessionIDServer(t, func(context.Context) string { return generated })
			requireRandomSession(t, s, s.sessionManager.CreateSession(context.Background()))
		})
	}

	t.Run("nil function", func(t *testing.T) {
		s := newGenSessionIDServer(t, nil)
		requireRandomSession(t, s, s.sessionManager.CreateSession(context.Background()))
	})
}

func TestWithGenSessionIDFuncRepeatedID(t *testing.T) {
	const generated = "!repeated~" // the first and the last visible ASCII characters
	s := newGenSessionIDServer(t, func(context.Context) string { return generated })

	if sessionID := s.sessionManager.CreateSession(context.Background()); sessionID != generated {
		t.Fatalf("session ID = %q, want %q", sessionID, generated)
	}
	first, _ := s.sessionManager.GetSession(generated)

	requireRandomSession(t, s, s.sessionManager.CreateSession(context.Background()))
	if now, _ := s.sessionManager.GetSession(generated); now != first {
		t.Fatal("the second session replaced the first one, which is still open")
	}

	s.sessionManager.CloseSession(generated)
	if sessionID := s.sessionManager.CreateSession(context.Background()); sessionID != generated {
		t.Fatalf("session ID after the first session closed = %q, want %q", sessionID, generated)
	}
}
