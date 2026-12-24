package transport

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

// The transport reports the end of a response stream only for a request that is still waiting for its response.
func TestStreamableHTTPClientTransport_responseStreamEnd(t *testing.T) {
	const (
		request  = `{"jsonrpc":"2.0","id":"7","method":"tools/call"}`
		response = `{"jsonrpc":"2.0","id":"7","result":{}}`
		other    = `{"jsonrpc":"2.0","id":"8","result":{}}`
		sampling = `{"jsonrpc":"2.0","id":"7","method":"sampling/createMessage"}` // the server numbers its own requests
		ended    = `{"jsonrpc":"2.0","id":"7","error":{"code":-32400,"message":"SSE stream ended without a response"}}`
	)
	tests := []struct {
		name     string
		msg      string
		stream   []string
		canceled bool // the caller gives up while the stream is open
		want     []string
	}{
		{name: "response received", msg: request, stream: []string{response}, want: []string{response}},
		{name: "no response", msg: request, want: []string{ended}},
		{name: "response to another request", msg: request, stream: []string{other}, want: []string{other, ended}},
		{name: "request with the same id", msg: request, stream: []string{sampling}, want: []string{sampling, ended}},
		{name: "caller gave up", msg: request, canceled: true},
		{name: "notification", msg: `{"jsonrpc":"2.0","method":"notifications/initialized"}`},
		{name: "response to the server", msg: response},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				for _, data := range tt.stream {
					_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
				}
				w.(http.Flusher).Flush()
				if tt.canceled {
					<-r.Context().Done()
				}
			}))
			defer server.Close()

			client, err := NewStreamableHTTPClientTransport(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			client.SetReceiver(NewClientReceiver(func(_ context.Context, msg []byte) error {
				got = append(got, string(msg))
				return nil
			}, nil))

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if err = client.Send(ctx, Message(tt.msg)); err != nil {
				t.Fatalf("Send: %v", err)
			}
			if tt.canceled {
				cancel()
			}
			client.(*streamableHTTPClientTransport).sseInFlyConnect.Wait() // the stream has been read to its end
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("messages = %q, want %q", got, tt.want)
			}
		})
	}
}
