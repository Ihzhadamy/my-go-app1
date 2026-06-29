// Package client is a small library for talking to the broker, so that other
// programs don't have to hand-roll the wire protocol. Shipping a client library
// alongside the server signals that you thought about your API's consumers.
//
// A single Client connection is intended for one role at a time: either publish
// (call Publish, which waits for the +OK reply) or subscribe (call Subscribe,
// then loop on Receive). Mixing both on one connection would interleave reply
// and pushed-message frames; supporting that cleanly is a natural next step —
// dispatch frames by their leading token (+OK / -ERR / MSG).
package client

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
)

// Client is a connection to the broker.
type Client struct {
	conn net.Conn
	r    *bufio.Reader
}

// Message is a message delivered to a subscriber.
type Message struct {
	Topic   string
	Payload []byte
}

// Dial connects to the broker at addr (e.g. "localhost:9000").
func Dial(addr string) (*Client, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, r: bufio.NewReader(conn)}, nil
}

// Close closes the underlying connection.
func (c *Client) Close() error { return c.conn.Close() }

// Publish sends payload to topic and waits for the broker's acknowledgement.
func (c *Client) Publish(topic string, payload []byte) error {
	if _, err := fmt.Fprintf(c.conn, "PUB %s %d\r\n", topic, len(payload)); err != nil {
		return err
	}
	if _, err := c.conn.Write(payload); err != nil {
		return err
	}
	if _, err := io.WriteString(c.conn, "\r\n"); err != nil {
		return err
	}
	return c.readStatus()
}

// Subscribe registers interest in topic. After it returns, call Receive in a
// loop to consume messages.
func (c *Client) Subscribe(topic string) error {
	if _, err := fmt.Fprintf(c.conn, "SUB %s\r\n", topic); err != nil {
		return err
	}
	return c.readStatus()
}

// Unsubscribe stops delivery for topic.
func (c *Client) Unsubscribe(topic string) error {
	if _, err := fmt.Fprintf(c.conn, "UNSUB %s\r\n", topic); err != nil {
		return err
	}
	return c.readStatus()
}

// Receive blocks until the next message arrives on a subscribed topic.
func (c *Client) Receive() (*Message, error) {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(strings.TrimRight(line, "\r\n"))
	if len(fields) != 3 || fields[0] != "MSG" {
		return nil, fmt.Errorf("unexpected frame: %q", line)
	}
	n, err := strconv.Atoi(fields[2])
	if err != nil {
		return nil, fmt.Errorf("bad length in frame: %v", err)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		return nil, err
	}
	if _, err := c.r.Discard(2); err != nil { // trailing CRLF
		return nil, err
	}
	return &Message{Topic: fields[1], Payload: payload}, nil
}

// readStatus reads a single +OK / -ERR reply.
func (c *Client) readStatus() error {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return err
	}
	line = strings.TrimRight(line, "\r\n")
	switch {
	case line == "+OK":
		return nil
	case strings.HasPrefix(line, "-ERR"):
		return fmt.Errorf("broker: %s", strings.TrimSpace(strings.TrimPrefix(line, "-ERR")))
	default:
		return fmt.Errorf("unexpected reply: %q", line)
	}
}
