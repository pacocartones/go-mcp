package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ThinkInAIXYZ/go-mcp/pkg"
	"github.com/ThinkInAIXYZ/go-mcp/protocol"
)

func (client *Client) sendMsgWithRequest(ctx context.Context, requestID protocol.RequestID, method protocol.Method, params protocol.ClientRequest) error {
	if requestID == nil {
		return fmt.Errorf("requestID can't is nil")
	}

	req := protocol.NewJSONRPCRequest(requestID, method, params)

	message, err := json.Marshal(req)
	if err != nil {
		return err
	}

	if err = client.transport.Send(ctx, message); err != nil {
		if !errors.Is(err, pkg.ErrSessionClosed) {
			return fmt.Errorf("sendRequest: transport send: %w", err)
		}
		// An InitializeRequest starts the new session itself: it only goes out again, now without the old session ID.
		if method != protocol.Initialize {
			if err = client.againInitialization(ctx); err != nil {
				return err
			}
		}
		if err = client.transport.Send(ctx, message); err != nil {
			if errors.Is(err, pkg.ErrSessionClosed) {
				client.ready.Store(false) // the new session is gone too: the next call starts another one
			}
			return fmt.Errorf("sendRequest: transport send: %w", err)
		}
	}
	return nil
}

func (client *Client) sendMsgWithResponse(ctx context.Context, requestID protocol.RequestID, result protocol.ClientResponse) error {
	if requestID == nil {
		return fmt.Errorf("requestID can't is nil")
	}

	resp := protocol.NewJSONRPCSuccessResponse(requestID, result)

	message, err := json.Marshal(resp)
	if err != nil {
		return err
	}

	if err = client.transport.Send(ctx, message); err != nil {
		return fmt.Errorf("sendResponse: transport send: %w", err)
	}
	return nil
}

func (client *Client) sendMsgWithNotification(ctx context.Context, method protocol.Method, params protocol.ClientNotify) error {
	notify := protocol.NewJSONRPCNotification(method, params)

	message, err := json.Marshal(notify)
	if err != nil {
		return err
	}

	if err = client.transport.Send(ctx, message); err != nil {
		return fmt.Errorf("sendNotification: transport send: %w", err)
	}
	return nil
}

func (client *Client) sendMsgWithError(ctx context.Context, requestID protocol.RequestID, code int, msg string) error {
	if requestID == nil {
		return fmt.Errorf("requestID can't is nil")
	}

	resp := protocol.NewJSONRPCErrorResponse(requestID, code, msg)

	message, err := json.Marshal(resp)
	if err != nil {
		return err
	}

	if err = client.transport.Send(ctx, message); err != nil {
		return fmt.Errorf("sendResponse: transport send: %w", err)
	}
	return nil
}

func (client *Client) againInitialization(ctx context.Context) error {
	client.ready.Store(false)

	client.initializationMu.Lock()
	defer client.initializationMu.Unlock()

	return client.initializeUnlessReady(ctx)
}

// retryInitialization starts the new session that an earlier call failed to start. While another call is at it, this one
// fails at once, as its own context may end first.
func (client *Client) retryInitialization(ctx context.Context) error {
	if !client.initializationMu.TryLock() {
		return errors.New("client not ready")
	}
	defer client.initializationMu.Unlock()

	return client.initializeUnlessReady(ctx)
}

// initializeUnlessReady must be called with initializationMu held.
func (client *Client) initializeUnlessReady(ctx context.Context) error {
	if client.ready.Load() {
		return nil
	}

	if _, err := client.initialization(ctx, protocol.NewInitializeRequest(client.clientInfo, client.clientCapabilities)); err != nil {
		return err
	}
	client.ready.Store(true)
	return nil
}
