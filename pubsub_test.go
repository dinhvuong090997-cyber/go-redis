package redis

import (
	"errors"
	"testing"
	"time"
)

func TestResubscriptionRetrySucceeds(t *testing.T) {
	ps := NewPubSub()
	defer ps.Close()

	ps.Subscribe("news")

	// Simulate disconnect + reconnect
	ps.SimulateDisconnect()
	ps.handleReconnect()

	// Should reconnect and not close channels
	select {
	case <-ps.msgCh:
		t.Error("unexpected message")
	case <-ps.errCh:
		t.Error("unexpected error on successful reconnect")
	default:
		// OK - channels still open, no error
	}
}

func TestResubscriptionFailureClosesChannels(t *testing.T) {
	ps := NewPubSub()
	ps.maxRetries = 1
	ps.retryDelay = 10 * time.Millisecond

	ps.Subscribe("alerts")

	// Simulate permanent subscription failure even after reconnect
	// Override subscribe to always fail
	origSub := ps.conn.subscribe
	ps.conn.subscribe = func(channels []string) error {
		return errors.New("subscribe rejected")
	}
	defer func() { ps.conn.subscribe = origSub }()

	ps.SimulateDisconnect()
	ps.handleReconnect()

	// Should receive error
	select {
	case err := <-ps.ErrChannel():
		if err != ErrSubscriptionFailed {
			t.Errorf("expected ErrSubscriptionFailed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for subscription error")
	}

	// Channels should be closed
	_, ok := <-ps.Channel()
	if ok {
		t.Error("message channel should be closed after permanent failure")
	}
}

func TestChannelNotClosedOnSuccess(t *testing.T) {
	ps := NewPubSub()
	defer ps.Close()

	ps.Subscribe("test")

	// Normal operation - channel stays open
	select {
	case <-ps.Channel():
		t.Error("unexpected message")
	case err := <-ps.ErrChannel():
		t.Errorf("unexpected error: %v", err)
	default:
		if ps.closed {
			t.Error("pubsub should not be closed")
		}
	}
}

func TestCloseCleansUp(t *testing.T) {
	ps := NewPubSub()
	ps.Subscribe("ch1", "ch2")

	ps.Close()

	if !ps.closed {
		t.Error("should be marked closed")
	}

	// Channels should be closed
	_, ok := <-ps.Channel()
	if ok {
		t.Error("msgCh should be closed")
	}
	_, ok2 := <-ps.ErrChannel()
	if ok2 {
		t.Error("errCh should be closed")
	}
}

func TestSubscribeAfterClose(t *testing.T) {
	ps := NewPubSub()
	ps.Close()

	err := ps.Subscribe("x")
	if err != ErrChannelClosed {
		t.Errorf("expected ErrChannelClosed, got %v", err)
	}
}
