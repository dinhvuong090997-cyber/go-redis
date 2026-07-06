package redis

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPubSubResubscribeFailureRetryAndSuccess(t *testing.T) {
	ctx := context.Background()

	// Create a mock Redis server
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var subscribeAttempts int32

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 1024)
				for {
					n, err := c.Read(buf)
					if err != nil {
						return
					}
					req := string(buf[:n])
					if strings.Contains(req, "HELLO") || strings.Contains(req, "hello") {
						_, _ = c.Write([]byte("-ERR unknown command\r\n"))
					} else if strings.Contains(req, "SUBSCRIBE") || strings.Contains(req, "subscribe") {
						attempts := atomic.AddInt32(&subscribeAttempts, 1)
						if attempts <= 2 {
							// Fail the first 2 subscribe attempts
							_, _ = c.Write([]byte("-ERR subscription failed\r\n"))
						} else {
							// Succeed on subsequent attempts
							_, _ = c.Write([]byte("*3\r\n$9\r\nsubscribe\r\n$4\r\nmych\r\n:1\r\n"))
							
							// Send a message after successful subscription
							go func() {
								time.Sleep(100 * time.Millisecond)
								_, _ = c.Write([]byte("*3\r\n$7\r\nmessage\r\n$4\r\nmych\r\n$5\r\nhello\r\n"))
							}()
						}
					} else if strings.Contains(req, "PING") || strings.Contains(req, "ping") {
						_, _ = c.Write([]byte("+PONG\r\n"))
					} else {
						_, _ = c.Write([]byte("+OK\r\n"))
					}
				}
			}(conn)
		}
	}()

	client := NewClient(&Options{
		Addr:             ln.Addr().String(),
		MaxRetries:       3,
		MinRetryBackoff:  10 * time.Millisecond,
		MaxRetryBackoff:  50 * time.Millisecond,
		DisableIndividually: true,
	})
	defer client.Close()

	pubsub := client.Subscribe(ctx, "mych")
	defer pubsub.Close()

	// Wait for the message
	ch := pubsub.Channel()
	select {
	case msg := <-ch:
		if msg.Payload != "hello" {
			t.Errorf("expected hello, got %s", msg.Payload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for message")
	}

	if atomic.LoadInt32(&subscribeAttempts) < 3 {
		t.Errorf("expected at least 3 subscribe attempts, got %d", subscribeAttempts)
	}
}

func TestPubSubResubscribeFailurePermanent(t *testing.T) {
	ctx := context.Background()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 1024)
				for {
					n, err := c.Read(buf)
					if err != nil {
						return
					}
					req := string(buf[:n])
					if strings.Contains(req, "HELLO") || strings.Contains(req, "hello") {
						_, _ = c.Write([]byte("-ERR unknown command\r\n"))
					} else if strings.Contains(req, "SUBSCRIBE") || strings.Contains(req, "subscribe") {
						_, _ = c.Write([]byte("-ERR subscription failed permanently\r\n"))
					} else {
						_, _ = c.Write([]byte("+OK\r\n"))
					}
				}
			}(conn)
		}
	}()

	client := NewClient(&Options{
		Addr:             ln.Addr().String(),
		MaxRetries:       2,
		MinRetryBackoff:  10 * time.Millisecond,
		MaxRetryBackoff:  50 * time.Millisecond,
		DisableIndividually: true,
	})
	defer client.Close()

	pubsub := client.Subscribe(ctx, "mych")
	defer pubsub.Close()

	ch := pubsub.Channel()
	select {
	case msg, ok := <-ch:
		if ok {
			t.Errorf("expected channel to be closed, but got message: %v", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for channel to close")
	}

	// Verify that Receive returns the subscription error
	_, err = pubsub.Receive(ctx)
	if err == nil || !strings.Contains(err.Error(), "subscription failed permanently") {
		t.Errorf("expected subscription error, got: %v", err)
	}
}
