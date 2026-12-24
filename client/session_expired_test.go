package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ThinkInAIXYZ/go-mcp/pkg"
	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

// sessionExpiringServer is a minimal Streamable HTTP server that answers 404
// to any request carrying a session ID it no longer knows, as the go-mcp
// server does for a closed session.
type sessionExpiringServer struct {
	mu       sync.Mutex
	session  string
	sessions int
	toolCall int
	refuse   int  // answer an InitializeRequest with this status; 200 stands for a JSON-RPC error
	unheard  bool // answer 500 to the next notification
	forget   bool // drop the next session as soon as it is initialized
}

func (s *sessionExpiringServer) expire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.session = ""
}

func (s *sessionExpiringServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var msg struct {
		ID     protocol.RequestID `json:"id"`
		Method protocol.Method    `json:"method"`
	}
	if err = json.Unmarshal(body, &msg); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if got := r.Header.Get("Mcp-Session-Id"); got != "" && got != s.session {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	var result interface{}
	switch msg.Method {
	case protocol.Initialize:
		if s.refuse == http.StatusOK {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(protocol.NewJSONRPCErrorResponse(msg.ID, protocol.InternalError, "not now"))
			return
		}
		if s.refuse != 0 {
			w.WriteHeader(s.refuse)
			return
		}
		s.sessions++
		s.session = fmt.Sprintf("session-%d", s.sessions)
		w.Header().Set("Mcp-Session-Id", s.session)
		result = protocol.NewInitializeResult(&protocol.Implementation{Name: "test", Version: "1"},
			&protocol.ServerCapabilities{Tools: &protocol.ToolsCapability{}}, protocol.Version, "")
	case protocol.Ping:
		result = protocol.NewPingResult()
	case protocol.ToolsList:
		s.toolCall++
		result = protocol.NewListToolsResult([]*protocol.Tool{}, "")
	default: // notifications
		if s.unheard {
			s.unheard = false
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if s.forget {
			s.session, s.forget = "", false
		}
		w.WriteHeader(http.StatusAccepted)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(protocol.NewJSONRPCSuccessResponse(msg.ID, result))
}

func TestClient_ReinitializesAndResendsAfterSessionExpired(t *testing.T) {
	srv := &sessionExpiringServer{}
	httpSrv := httptest.NewServer(srv)
	defer httpSrv.Close()

	tr, err := transport.NewStreamableHTTPClientTransport(httpSrv.URL)
	if err != nil {
		t.Fatalf("NewStreamableHTTPClientTransport: %v", err)
	}
	c, err := NewClient(tr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	srv.expire()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, listErr := c.ListTools(ctx)
		done <- listErr
	}()

	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ListTools did not return after the session expired")
	}
	if err != nil {
		t.Fatalf("ListTools after the session expired: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.sessions != 2 {
		t.Fatalf("sessions initialized = %d, want 2", srv.sessions)
	}
	if srv.toolCall != 1 {
		t.Fatalf("tools/list answered %d times, want 1", srv.toolCall)
	}
}

// A notification or a response is not sent again after a 404, so the next request must be the one that starts the new
// session: sent without a session ID, it would be answered outside of any session.
func TestClient_RequestStartsNewSessionAfterNotificationGetsNotFound(t *testing.T) {
	srv := &sessionExpiringServer{}
	httpSrv := httptest.NewServer(srv)
	defer httpSrv.Close()
	c := newSessionClient(t, httpSrv.URL)
	defer func() { _ = c.Close() }()

	srv.expire()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.sendNotification4Cancel(ctx, "1", "deadline exceeded"); !errors.Is(err, pkg.ErrSessionClosed) {
		t.Fatalf("notification after the session expired: err = %v, want %v", err, pkg.ErrSessionClosed)
	}
	if _, err := c.ListTools(ctx); err != nil {
		t.Fatalf("ListTools after the notification: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.sessions != 2 {
		t.Fatalf("sessions initialized = %d, want 2", srv.sessions)
	}
}

// The InitializeRequest that replaces an expired session must not name it: a 404 to that request made the client wait for
// itself.
func TestClient_InitializeWithExpiredSessionReturns(t *testing.T) {
	srv := &sessionExpiringServer{}
	httpSrv := httptest.NewServer(srv)
	defer httpSrv.Close()
	c := newSessionClient(t, httpSrv.URL)

	srv.expire()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.againInitialization(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("initialize with an expired session: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("initialize with an expired session still waits after 5s")
	}
	if _, err := c.ListTools(ctx); err != nil {
		t.Fatalf("ListTools in the new session: %v", err)
	}
	_ = c.Close()
}

// A new session that could not be started must not leave the client unusable: the next call tries again.
func TestClient_NextCallRetriesFailedInitialize(t *testing.T) {
	srv := &sessionExpiringServer{}
	httpSrv := httptest.NewServer(srv)
	defer httpSrv.Close()
	c := newSessionClient(t, httpSrv.URL)
	defer func() { _ = c.Close() }()
	refuse := func(status int) {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		srv.refuse = status
	}

	srv.expire()
	refuse(http.StatusNotFound)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 2; i++ {
		if _, err := c.ListTools(ctx); err == nil {
			t.Fatal("ListTools succeeded while the server refused a new session")
		}
	}
	refuse(0)
	if _, err := c.ListTools(ctx); err != nil {
		t.Fatalf("ListTools once the server accepts a new session: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.sessions != 2 {
		t.Fatalf("sessions initialized = %d, want 2", srv.sessions)
	}
}

// A client that makes no calls, and only listens, has nothing but its pings to start the new session.
func TestClient_PingRetriesFailedInitialize(t *testing.T) {
	srv := &sessionExpiringServer{}
	httpSrv := httptest.NewServer(srv)
	defer httpSrv.Close()
	c := newSessionClient(t, httpSrv.URL)
	defer func() { _ = c.Close() }()
	refuse := func(status int) {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		srv.refuse = status
	}

	srv.expire()
	refuse(http.StatusOK)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := c.Ping(ctx, protocol.NewPingRequest()); err == nil {
		t.Fatal("Ping succeeded while the server refused a new session")
	}
	refuse(0)
	if _, err := c.Ping(ctx, protocol.NewPingRequest()); err != nil {
		t.Fatalf("Ping once the server accepts a new session: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.sessions != 2 {
		t.Fatalf("sessions initialized = %d, want 2", srv.sessions)
	}
}

// A session that the server started, but whose "initialized" notification failed, must not be used: the next call starts
// another one.
func TestClient_NextCallReplacesHalfInitializedSession(t *testing.T) {
	srv := &sessionExpiringServer{}
	httpSrv := httptest.NewServer(srv)
	defer httpSrv.Close()
	c := newSessionClient(t, httpSrv.URL)
	defer func() { _ = c.Close() }()

	srv.expire()
	srv.mu.Lock()
	srv.unheard = true
	srv.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := c.ListTools(ctx); err == nil {
		t.Fatal("ListTools succeeded while the server refused the notification")
	}
	if _, err := c.ListTools(ctx); err != nil {
		t.Fatalf("next ListTools: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.sessions != 3 {
		t.Fatalf("sessions initialized = %d, want 3", srv.sessions)
	}
}

// When the new session is gone as well before the request is sent again, the next call must start another one.
func TestClient_NextCallReplacesLostNewSession(t *testing.T) {
	srv := &sessionExpiringServer{}
	httpSrv := httptest.NewServer(srv)
	defer httpSrv.Close()
	c := newSessionClient(t, httpSrv.URL)
	defer func() { _ = c.Close() }()

	srv.expire()
	srv.mu.Lock()
	srv.forget = true
	srv.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := c.ListTools(ctx); !errors.Is(err, pkg.ErrSessionClosed) {
		t.Fatalf("ListTools in a new session that is gone: err = %v, want %v", err, pkg.ErrSessionClosed)
	}
	if _, err := c.ListTools(ctx); err != nil {
		t.Fatalf("next ListTools: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.sessions != 3 {
		t.Fatalf("sessions initialized = %d, want 3", srv.sessions)
	}
}

func newSessionClient(t *testing.T, url string) *Client {
	t.Helper()

	tr, err := transport.NewStreamableHTTPClientTransport(url)
	if err != nil {
		t.Fatalf("NewStreamableHTTPClientTransport: %v", err)
	}
	c, err := NewClient(tr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}
