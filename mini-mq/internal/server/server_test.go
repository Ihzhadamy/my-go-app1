package server

import (
	"context"
	"io"
	"log"
	"net"
	"testing"
	"time"

	"github.com/yourusername/mini-mq/internal/broker"
	"github.com/yourusername/mini-mq/pkg/client"
)

func mustListen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return ln
}

// startTestServer brings up a broker on an ephemeral port and returns its
// address plus a cancel func that triggers graceful shutdown.
func startTestServer(t *testing.T) (addr string, cancel func()) {
	t.Helper()
	b := broker.New(64)
	srv := New("", b, log.New(io.Discard, "", 0))

	ln := mustListen(t)
	addr = ln.Addr().String()

	ctx, cancelFn := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.serve(ctx, ln)
		close(done)
	}()
	return addr, func() {
		cancelFn()
		<-done
	}
}

func TestEndToEndPubSub(t *testing.T) {
	addr, cancel := startTestServer(t)
	defer cancel()

	sub, err := client.Dial(addr)
	if err != nil {
		t.Fatalf("dial sub: %v", err)
	}
	defer sub.Close()
	if err := sub.Subscribe("orders"); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	pub, err := client.Dial(addr)
	if err != nil {
		t.Fatalf("dial pub: %v", err)
	}
	defer pub.Close()
	if err := pub.Publish("orders", []byte("order-42")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	type result struct {
		msg *client.Message
		err error
	}
	ch := make(chan result, 1)
	go func() {
		m, err := sub.Receive()
		ch <- result{m, err}
	}()

	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("receive: %v", r.err)
		}
		if string(r.msg.Payload) != "order-42" || r.msg.Topic != "orders" {
			t.Fatalf("unexpected message: %+v", r.msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delivery")
	}
}
