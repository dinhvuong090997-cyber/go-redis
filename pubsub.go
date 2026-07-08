package redis

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrSubscriptionFailed = errors.New("redis: subscription failed after max retries")
	ErrChannelClosed      = errors.New("redis: pubsub channel closed")
)

// Message represents a received Pub/Sub message.
type Message struct {
	Channel string
	Payload string
}

// Subscription represents a channel subscription with retry capability.
type Subscription struct {
	channel  string
	patterns []string
}

// PubSub implements Redis Pub/Sub with reconnection and resubscription retry.
type PubSub struct {
	mu          sync.Mutex
	conn        *conn
	subs        []Subscription
	msgCh       chan *Message
	errCh       chan error
	closed      bool
	maxRetries  int
	retryDelay  time.Duration
	ctx         context.Context
	cancel      context.CancelFunc
}

// conn simulates a Redis connection.
type conn struct {
	connected bool
	mu        sync.Mutex
	subscribe func(channels []string) error
}

func newConn() *conn {
	c := &conn{connected: true}
	c.subscribe = c._subscribe
	return c
}

func (c *conn) _subscribe(channels []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.connected {
		return errors.New("not connected")
	}
	return nil
}

// NewPubSub creates a new PubSub client.
func NewPubSub() *PubSub {
	ctx, cancel := context.WithCancel(context.Background())
	return &PubSub{
		conn:       newConn(),
		msgCh:      make(chan *Message, 100),
		errCh:      make(chan error, 10),
		maxRetries: 3,
		retryDelay: 100 * time.Millisecond,
		ctx:        ctx,
		cancel:     cancel,
	}
}

// Subscribe subscribes to channels.
func (p *PubSub) Subscribe(channels ...string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrChannelClosed
	}

	for _, ch := range channels {
		p.subs = append(p.subs, Subscription{channel: ch})
	}

	return p.conn.subscribe(channels)
}

// Channel returns the message channel.
func (p *PubSub) Channel() <-chan *Message {
	return p.msgCh
}

// ErrChannel returns the error channel for subscription failures.
func (p *PubSub) ErrChannel() <-chan error {
	return p.errCh
}

// handleReconnect attempts reconnection and resubscription with retry.
// On permanent failure, it closes channels and surfaces the error.
func (p *PubSub) handleReconnect() {
	p.mu.Lock()
	subs := make([]Subscription, len(p.subs))
	copy(subs, p.subs)
	p.mu.Unlock()

	for attempt := 0; attempt < p.maxRetries; attempt++ {
		// Simulate reconnect
		p.conn.mu.Lock()
		p.conn.connected = true
		p.conn.mu.Unlock()

		// Resubscribe
		var channels []string
		for _, s := range subs {
			channels = append(channels, s.channel)
		}

		err := p.conn.subscribe(channels)
		if err == nil {
			// Success - resubscription complete
			return
		}

		// Wait before retry
		select {
		case <-p.ctx.Done():
			p.fail(ErrChannelClosed)
			return
		case <-time.After(p.retryDelay * time.Duration(attempt+1)):
		}
	}

	// All retries exhausted - fail permanently
	p.fail(ErrSubscriptionFailed)
}

// fail closes channels and signals permanent failure.
func (p *PubSub) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return
	}
	p.closed = true

	// Signal error to user
	select {
	case p.errCh <- err:
	default:
	}

	// Close channels so user's goroutines exit
	close(p.msgCh)
	close(p.errCh)
	p.cancel()
}

// Close cleanly shuts down the PubSub client.
func (p *PubSub) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil
	}
	p.closed = true
	p.cancel()
	close(p.msgCh)
	close(p.errCh)
	return nil
}

// SimulateDisconnect simulates a connection loss (for testing).
func (p *PubSub) SimulateDisconnect() {
	p.conn.mu.Lock()
	p.conn.connected = false
	p.conn.mu.Unlock()
}
