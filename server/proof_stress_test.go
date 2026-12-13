package server

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

func TestProofStressCloseAgainstReceive(t *testing.T) {
	reader, _ := io.Pipe()
	_, writer := io.Pipe()
	s, err := NewServer(transport.NewMockServerTransport(reader, writer),
		WithCapabilities(protocol.ServerCapabilities{Tools: &protocol.ToolsCapability{}}))
	if err != nil {
		t.Fatal(err)
	}
	var ran, canceled, uncanceled, refused int64
	s.RegisterTool(&protocol.Tool{Name: "slow", InputSchema: protocol.InputSchema{Type: protocol.Object}},
		func(ctx context.Context, _ *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
			atomic.AddInt64(&ran, 1)
			select {
			case <-ctx.Done():
				atomic.AddInt64(&canceled, 1)
			case <-time.After(10 * time.Second):
				atomic.AddInt64(&uncanceled, 1)
			}
			return &protocol.CallToolResult{}, nil
		})
	const rounds = 5000
	for i := 0; i < rounds; i++ {
		id := s.sessionManager.CreateSession(context.Background())
		closed := make(chan struct{})
		go func() { defer close(closed); s.sessionManager.CloseSession(id) }()
		if _, err := s.receive(context.Background(), id, []byte(callSlowTool)); err != nil {
			refused++
		}
		<-closed
	}
	s.inFlyRequest.Wait()
	t.Logf("rounds %d: refused %d, ran %d, canceled %d, uncanceled %d", rounds, refused, ran, canceled, uncanceled)
	if uncanceled > 0 {
		t.Errorf("%d handlers ran uncanceled after their session closed", uncanceled)
	}
	if refused == 0 || ran == 0 {
		t.Error("one of the two orderings never happened: the stress proves nothing")
	}
}
