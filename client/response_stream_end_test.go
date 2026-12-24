package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ThinkInAIXYZ/go-mcp/pkg"
	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

// newToolCallClient returns a client of a Streamable HTTP server that opens an SSE stream for each tools/call and
// leaves the rest of the answer to answerCall.
func newToolCallClient(t *testing.T, answerCall func(w http.ResponseWriter, r *http.Request, id protocol.RequestID),
	opts ...Option,
) *Client { //nolint:whitespace
	t.Helper()

	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		req := &protocol.JSONRPCRequest{}
		if err = json.Unmarshal(body, req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch req.Method {
		case protocol.Initialize:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(protocol.NewJSONRPCSuccessResponse(req.ID,
				protocol.NewInitializeResult(&protocol.Implementation{Name: "test", Version: "1"},
					&protocol.ServerCapabilities{Tools: &protocol.ToolsCapability{}}, protocol.Version, "")))
		case protocol.ToolsCall:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			answerCall(w, r, req.ID)
		default: // notifications
			w.WriteHeader(http.StatusAccepted)
		}
	}))
	t.Cleanup(httpSrv.Close)

	tr, err := transport.NewStreamableHTTPClientTransport(httpSrv.URL)
	if err != nil {
		t.Fatalf("NewStreamableHTTPClientTransport: %v", err)
	}
	c, err := NewClient(tr, opts...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

// callTool runs a tools/call in the background, with a context that has no deadline of its own.
func callTool(t *testing.T, c *Client) <-chan error {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		_, err := c.CallTool(ctx, protocol.NewCallToolRequest("slow", nil))
		done <- err
	}()
	return done
}

func wantConnectionError(t *testing.T, done <-chan error) {
	t.Helper()

	select {
	case err := <-done:
		var respErr *pkg.ResponseError
		if !errors.As(err, &respErr) || respErr.Code != protocol.ConnectionError {
			t.Fatalf("CallTool: got error %v, want one with code %d", err, protocol.ConnectionError)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("CallTool still waits 5s after its response stream ended")
	}
}

// No other stream brings the response to a request, so a call must not outlive its own.
func TestClient_CallEndsWithItsResponseStream(t *testing.T) {
	tests := []struct {
		name   string
		answer func(w http.ResponseWriter)
	}{
		{"nothing sent", func(http.ResponseWriter) {}},
		{"only a notification sent", func(w http.ResponseWriter) {
			_, _ = fmt.Fprint(w, "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}\n\n")
		}},
		{"response cut short", func(w http.ResponseWriter) {
			_, _ = fmt.Fprint(w, "data: {\"jsonrpc\":\"2.0\",\"id\":\"2\",\"resu\n\n")
		}},
		{"connection dropped", func(http.ResponseWriter) { panic(http.ErrAbortHandler) }},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := newToolCallClient(t, func(w http.ResponseWriter, _ *http.Request, _ protocol.RequestID) { tt.answer(w) })
			defer func() { _ = c.Close() }()

			wantConnectionError(t, callTool(t, c))
		})
	}
}

// notifiedHandler closes received on the first tools/list_changed notification.
type notifiedHandler struct {
	*BaseNotifyHandler
	received chan struct{}
}

func (h *notifiedHandler) ToolsListChanged(context.Context, *protocol.ToolListChangedNotification) error {
	close(h.received)
	return nil
}

func TestClient_CloseEndsCallInFlight(t *testing.T) {
	handler := &notifiedHandler{NewBaseNotifyHandler(), make(chan struct{})}
	c := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request, _ protocol.RequestID) {
		_, _ = fmt.Fprint(w, "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}, WithNotifyHandler(handler))
	done := callTool(t, c)
	<-handler.received // the client is reading the response stream
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	wantConnectionError(t, done)
}

// The end of one response stream must not touch a call that waits on another, and a call that got its response is done.
func TestClient_StreamEndLeavesOtherCallsAlone(t *testing.T) {
	arrived := make(chan struct{}, 2)
	turns := make(chan bool)
	c := newToolCallClient(t, func(w http.ResponseWriter, _ *http.Request, id protocol.RequestID) {
		arrived <- struct{}{}
		if !<-turns {
			return // ends the stream with no response
		}
		message, _ := json.Marshal(protocol.NewJSONRPCSuccessResponse(id, protocol.NewCallToolResult([]protocol.Content{}, false)))
		_, _ = fmt.Fprintf(w, "data: %s\n\n", message)
	})
	defer func() { _ = c.Close() }()

	first, second := callTool(t, c), callTool(t, c)
	<-arrived
	<-arrived

	turns <- false
	var ended, open <-chan error
	select {
	case err := <-first:
		ended, open = resent(err), second
	case err := <-second:
		ended, open = resent(err), first
	case <-time.After(5 * time.Second):
		close(turns)
		t.Fatal("no call ended 5s after a response stream ended")
	}
	wantConnectionError(t, ended)

	turns <- true
	select {
	case err := <-open:
		if err != nil {
			t.Fatalf("the other call: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the other call got no response")
	}
}

func resent(err error) <-chan error {
	ch := make(chan error, 1)
	ch <- err
	return ch
}
