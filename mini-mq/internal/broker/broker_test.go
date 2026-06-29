package broker

import (
	"testing"
	"time"
)

func TestPublishFanOut(t *testing.T) {
	b := New(8)
	s1 := b.NewSubscriber()
	s2 := b.NewSubscriber()
	b.Subscribe("orders", s1)
	b.Subscribe("orders", s2)

	if n := b.Publish("orders", []byte("hello")); n != 2 {
		t.Fatalf("expected delivery to 2 subscribers, got %d", n)
	}

	for i, s := range []*Subscriber{s1, s2} {
		select {
		case msg := <-s.C:
			if string(msg.Payload) != "hello" {
				t.Errorf("subscriber %d: unexpected payload %q", i, msg.Payload)
			}
		case <-time.After(time.Second):
			t.Fatalf("subscriber %d: timed out waiting for message", i)
		}
	}
}

func TestUnsubscribeStopsDelivery(t *testing.T) {
	b := New(8)
	s := b.NewSubscriber()
	b.Subscribe("t", s)
	b.Unsubscribe("t", s)

	if n := b.Publish("t", []byte("x")); n != 0 {
		t.Fatalf("expected 0 deliveries after unsubscribe, got %d", n)
	}
}

func TestPublishNoSubscribers(t *testing.T) {
	b := New(8)
	if n := b.Publish("ghost", []byte("x")); n != 0 {
		t.Fatalf("expected 0 deliveries, got %d", n)
	}
}

func TestTopicIsolation(t *testing.T) {
	b := New(8)
	a := b.NewSubscriber()
	b.Subscribe("a", a)

	b.Publish("b", []byte("nope")) // different topic; a must not receive it
	select {
	case msg := <-a.C:
		t.Fatalf("received message on wrong topic: %q", msg.Payload)
	case <-time.After(50 * time.Millisecond):
		// expected: nothing delivered
	}
}

// DropOnFullBuffer documents the non-blocking delivery policy: once a
// subscriber's buffer fills, further messages are dropped rather than blocking
// the broker.
func TestDropOnFullBuffer(t *testing.T) {
	b := New(1) // buffer of exactly one
	s := b.NewSubscriber()
	b.Subscribe("t", s)

	if n := b.Publish("t", []byte("first")); n != 1 {
		t.Fatalf("first publish: expected 1, got %d", n)
	}
	if n := b.Publish("t", []byte("second")); n != 0 {
		t.Fatalf("second publish should be dropped (buffer full): got %d", n)
	}
}

func BenchmarkPublishFanOut(b *testing.B) {
	br := New(1 << 16)
	for i := 0; i < 100; i++ {
		s := br.NewSubscriber()
		br.Subscribe("bench", s)
		go func() { // drain so buffers never fill
			for range s.C {
			}
		}()
	}
	payload := []byte("benchmark-payload")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		br.Publish("bench", payload)
	}
}
