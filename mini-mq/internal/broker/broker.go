// Package broker is the in-memory core: it routes messages from publishers to
// subscribers via topic-based fan-out. It knows nothing about TCP or the wire
// protocol, which keeps it easy to unit-test in isolation.
package broker

import (
	"sync"
	"sync/atomic"
)

// Message is a payload delivered on a topic.
type Message struct {
	Topic   string
	Payload []byte
}

// Subscriber receives messages for the topics it is registered on. Each
// subscriber owns a buffered channel; the connection handler drains it.
type Subscriber struct {
	ID uint64
	C  chan Message
}

// Broker fans messages out from publishers to subscribers. It is safe for
// concurrent use by many goroutines.
type Broker struct {
	mu      sync.RWMutex
	topics  map[string]map[uint64]*Subscriber
	nextID  atomic.Uint64
	bufSize int
}

// New creates a Broker. subBuffer sets the per-subscriber channel buffer; a
// larger buffer tolerates brief consumer slowness before messages are dropped.
func New(subBuffer int) *Broker {
	if subBuffer < 1 {
		subBuffer = 1
	}
	return &Broker{
		topics:  make(map[string]map[uint64]*Subscriber),
		bufSize: subBuffer,
	}
}

// NewSubscriber allocates a subscriber with a unique ID and a delivery channel.
func (b *Broker) NewSubscriber() *Subscriber {
	return &Subscriber{
		ID: b.nextID.Add(1),
		C:  make(chan Message, b.bufSize),
	}
}

// Subscribe registers sub to receive messages published to topic.
func (b *Broker) Subscribe(topic string, sub *Subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	subs, ok := b.topics[topic]
	if !ok {
		subs = make(map[uint64]*Subscriber)
		b.topics[topic] = subs
	}
	subs[sub.ID] = sub
}

// Unsubscribe removes sub from topic. The topic is dropped once it has no
// subscribers left, so the map does not grow unbounded.
func (b *Broker) Unsubscribe(topic string, sub *Subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if subs, ok := b.topics[topic]; ok {
		delete(subs, sub.ID)
		if len(subs) == 0 {
			delete(b.topics, topic)
		}
	}
}

// Publish fans payload out to every subscriber of topic and returns how many
// received it. Delivery is non-blocking: if a subscriber's buffer is full it is
// skipped rather than stalling the whole broker. A production system might
// instead disconnect the slow consumer or spill to disk; dropping keeps this
// skeleton simple and the broker responsive.
func (b *Broker) Publish(topic string, payload []byte) int {
	b.mu.RLock()
	defer b.mu.RUnlock()

	delivered := 0
	for _, sub := range b.topics[topic] {
		select {
		case sub.C <- Message{Topic: topic, Payload: payload}:
			delivered++
		default:
			// Slow consumer: drop and move on.
		}
	}
	return delivered
}
