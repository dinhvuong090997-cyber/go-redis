package redis

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

type Message struct {
	Channel      string
	Pattern      string
	Payload      string
	PayloadSlice []string
}

type Subscription struct {
	Kind    string // "subscribe", "unsubscribe", "psubscribe", "punsubscribe"
	Channel string
	Count   int
}

type Pong struct {
	Payload string
}

//------------------------------------------------------------------------------

type PubSub struct {
	opt *Options

	newConn   func(ctx context.Context, channels []string) (*pool.Conn, error)
	closeConn func(*pool.Conn) error

	mu       sync.Mutex
	cn       *pool.Conn
	channels map[string]struct{}
	patterns map[string]struct{}

	ch chan *Message

	closed bool
	err    error
}

func (c *PubSub) init() {
	c.channels = make(map[string]struct{})
	c.patterns = make(map[string]struct{})
}

func (c *PubSub) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return fmt.Sprintf("PubSub(%s, %s)", mapKeys(c.channels), mapKeys(c.patterns))
}

func (c *PubSub) isClosed() bool {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	return closed
}

func (c *PubSub) retryBackoff(attempt int) time.Duration {
	minBackoff := 8 * time.Millisecond
	maxBackoff := 512 * time.Millisecond
	if c.opt != nil {
		if c.opt.MinRetryBackoff > 0 {
			minBackoff = c.opt.MinRetryBackoff
		} else if c.opt.MinRetryBackoff == -1 {
			return 0
		}
		if c.opt.MaxRetryBackoff > 0 {
			maxBackoff = c.opt.MaxRetryBackoff
		} else if c.opt.MaxRetryBackoff == -1 {
			return 0
		}
	}
	
	backoff := minBackoff * (1 << uint(attempt))
	if backoff > maxBackoff || backoff < 0 {
		backoff = maxBackoff
	}
	return backoff
}

func (c *PubSub) reconnect(ctx context.Context, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}

	maxRetries := 3
	if c.opt != nil && c.opt.MaxRetries >= 0 {
		maxRetries = c.opt.MaxRetries
	}

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			c.mu.Unlock()
			time.Sleep(c.retryBackoff(attempt - 1))
			c.mu.Lock()
		}

		if c.closed {
			return
		}

		if err := c._reconnect(ctx); err != nil {
			internal.Logger.Printf(ctx, "pubsub: reconnect failed: %s", err)
			continue
		}

		if err := c.resubscribe(ctx); err != nil {
			internal.Logger.Printf(ctx, "pubsub: resubscribe failed: %s", err)
			continue
		}

		return
	}

	c.err = fmt.Errorf("pubsub: resubscribe failed permanently after %d retries", maxRetries)
	c.closed = true
	c.closeChannels()
	_ = c.closeConn()
}

func (c *PubSub) _reconnect(ctx context.Context) error {
	c.closeConn()

	cn, err := c.newConn(ctx, nil)
	if err != nil {
		return err
	}

	c.cn = cn
	return nil
}

func (c *PubSub) closeConn() error {
	if c.cn == nil {
		return nil
	}
	err := c.closeConn(c.cn)
	c.cn = nil
	return err
}

func (c *PubSub) closeChannels() {
	if c.ch != nil {
		close(c.ch)
		c.ch = nil
	}
}

func (c *PubSub) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return errClosed
	}
	c.closed = true
	c.closeChannels()

	return c.closeConn()
}

func (c *PubSub) Subscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		if c.err != nil {
			return c.err
		}
		return errClosed
	}

	err := c._subscribe(ctx, "subscribe", channels)
	if err != nil {
		return err
	}

	for _, channel := range channels {
		c.channels[channel] = struct{}{}
	}

	return nil
}

func (c *PubSub) PSubscribe(ctx context.Context, patterns ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		if c.err != nil {
			return c.err
		}
		return errClosed
	}

	err := c._subscribe(ctx, "psubscribe", patterns)
	if err != nil {
		return err
	}

	for _, pattern := range patterns {
		c.patterns[pattern] = struct{}{}
	}

	return nil
}

func (c *PubSub) Unsubscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		if c.err != nil {
			return c.err
		}
		return errClosed
	}

	err := c._subscribe(ctx, "unsubscribe", channels)
	if err != nil {
		return err
	}

	for _, channel := range channels {
		delete(c.channels, channel)
	}

	return nil
}

func (c *PubSub) PUnsubscribe(ctx context.Context, patterns ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		if c.err != nil {
			return c.err
		}
		return errClosed
	}

	err := c._subscribe(ctx, "punsubscribe", patterns)
	if err != nil {
		return err
	}

	for _, pattern := range patterns {
		delete(c.patterns, pattern)
	}

	return nil
}

func (c *PubSub) _subscribe(ctx context.Context, cmd string, channels []string) error {
	if len(channels) == 0 {
		return nil
	}

	if c.cn == nil {
		if err := c._reconnect(ctx); err != nil {
			return err
		}
	}

	args := make([]interface{}, 1+len(channels))
	args[0] = cmd
	for i, key := range channels {
		args[1+i] = key
	}

	return c.cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmd(wr, args...)
	})
}

func (c *PubSub) resubscribe(ctx context.Context) error {
	var err error
	if len(c.channels) > 0 {
		err = c._subscribe(ctx, "subscribe", mapKeys(c.channels))
	}
	if len(c.patterns) > 0 {
		err = c._subscribe(ctx, "psubscribe", mapKeys(c.patterns))
	}
	return err
}

func (c *PubSub) Ping(ctx context.Context, payload ...string) error {
	args := []interface{}{"ping"}
	if len(payload) == 1 {
		args = append(args, payload[0])
	} else if len(payload) > 1 {
		return errors.New("redis: too many arguments for ping")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		if c.err != nil {
			return c.err
		}
		return errClosed
	}

	if c.cn == nil {
		if err := c._reconnect(ctx); err != nil {
			return err
		}
	}

	return c.cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmd(wr, args...)
	})
}

func (c *PubSub) Receive(ctx context.Context) (interface{}, error) {
	status, err := c.receive(ctx)
	if err != nil {
		return nil, err
	}
	return status, nil
}

func (c *PubSub) receive(ctx context.Context) (interface{}, error) {
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return nil, err
	}
	cn := c.cn
	c.mu.Unlock()

	if cn == nil {
		return nil, errClosed
	}

	var num int
	var reply interface{}
	err := cn.WithReader(ctx, c.opt.ReadTimeout, func(rd *proto.Reader) error {
		var err error
		reply, err = rd.ReadReply()
		return err
	})
	if err != nil {
		c.reconnect(ctx, err)
		return nil, err
	}

	switch reply := reply.(type) {
	case string:
		return &Pong{
			Payload: reply,
		}, nil
	case []interface{}:
		if len(reply) < 3 {
			return nil, fmt.Errorf("redis: invalid pubsub message length: %d", len(reply))
		}

		kind, ok := reply[0].(string)
		if !ok {
			return nil, fmt.Errorf("redis: invalid pubsub message type: %T", reply[0])
		}

		switch kind {
		case "subscribe", "unsubscribe", "psubscribe", "punsubscribe":
			channel, _ := reply[1].(string)
			num, _ = reply[2].(int)
			return &Subscription{
				Kind:    kind,
				Channel: channel,
				Count:   num,
			}, nil
		case "message":
			channel, _ := reply[1].(string)
			payload, _ := reply[2].(string)
			return &Message{
				Channel: channel,
				Payload: payload,
			}, nil
		case "pmessage":
			if len(reply) < 4 {
				return nil, fmt.Errorf("redis: invalid pubsub pmessage length: %d", len(reply))
			}
			pattern, _ := reply[1].(string)
			channel, _ := reply[2].(string)
			payload, _ := reply[3].(string)
			return &Message{
				Pattern: pattern,
				Channel: channel,
				Payload: payload,
			}, nil
		case "pong":
			payload, _ := reply[1].(string)
			return &Pong{
				Payload: payload,
			}, nil
		}
	}

	return nil, fmt.Errorf("redis: unsupported pubsub message: %#v", reply)
}

func (c *PubSub) ReceiveMessage(ctx context.Context) (*Message, error) {
	for {
		msgi, err := c.Receive(ctx)
		if err != nil {
			return nil, err
		}

		switch msg := msgi.(type) {
		case *Message:
			return msg, nil
		case *Subscription:
			// Ignore.
		case *Pong:
			// Ignore.
		default:
			return nil, fmt.Errorf("redis: unknown message: %T", msgi)
		}
	}
}

func (c *PubSub) ReceiveTimeout(ctx context.Context, timeout time.Duration) (interface{}, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return c.Receive(ctx)
}

func (c *PubSub) Channel() <-chan *Message {
	return c.ChannelSize(100)
}

func (c *PubSub) ChannelSize(size int) <-chan *Message {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.ch == nil {
		c.ch = make(chan *Message, size)
		go c.initChan(context.TODO())
	}

	return c.ch
}

func (c *PubSub) initChan(ctx context.Context) {
	for {
		msg, err := c.Receive(ctx)
		if err != nil {
			if c.isClosed() {
				break
			}
			c.reconnect(ctx, err)
			continue
		}

		switch msg := msg.(type) {
		case *Subscription:
			// Ignore.
		case *Pong:
			// Ignore.
		case *Message:
			select {
			case c.ch <- msg:
			default:
				internal.Logger.Printf(ctx, "pubsub: channel buffer is full (message dropped)")
			}
		default:
			internal.Logger.Printf(ctx, "pubsub: unknown message type: %T", msg)
		}
	}
}

func mapKeys(m map[string]struct{}) []string {
	s := make([]string, 0, len(m))
	for k := range m {
		s = append(s, k)
		}
	return s
}
