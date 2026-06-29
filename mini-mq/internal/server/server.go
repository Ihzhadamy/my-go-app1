// Package server adapts the in-memory broker to the network: it accepts TCP
// connections, parses the wire protocol, and pushes delivered messages back to
// subscribers. Each connection is served by its own goroutine — the idiomatic
// Go model, made cheap by goroutines being far lighter than OS threads.
package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yourusername/mini-mq/internal/broker"
	"github.com/yourusername/mini-mq/internal/protocol"
)

// Server owns the listener and the broker it serves.
type Server struct {
	addr   string
	broker *broker.Broker
	log    *log.Logger
	wg     sync.WaitGroup // tracks in-flight connection handlers
	active atomic.Int64   // current number of open connections
}

// New constructs a Server bound to addr (e.g. ":9000").
func New(addr string, b *broker.Broker, logger *log.Logger) *Server {
	return &Server{addr: addr, broker: b, log: logger}
}

// ListenAndServe accepts connections until ctx is cancelled, then waits for
// active handlers to finish before returning (graceful shutdown).
func (s *Server) ListenAndServe(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.log.Printf("listening on %s", ln.Addr())
	return s.serve(ctx, ln)
}

// serve runs the accept loop on an already-bound listener. Splitting it out
// from ListenAndServe lets tests bind an ephemeral port and inject the listener.
func (s *Server) serve(ctx context.Context, ln net.Listener) error {
	// Closing the listener unblocks the Accept call below on shutdown.
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				s.log.Printf("shutting down; waiting for %d connection(s)", s.active.Load())
				s.wg.Wait()
				return nil
			default:
				s.log.Printf("accept error: %v", err)
				continue
			}
		}
		s.wg.Add(1)
		s.active.Add(1)
		go func() {
			defer s.wg.Done()
			defer s.active.Add(-1)
			s.handleConn(ctx, conn)
		}()
	}
}

// handleConn serves a single client. Two goroutines cooperate: this one reads
// commands, while a writer goroutine pushes delivered messages. Both write to
// the same connection, so writes are serialized with writeMu.
func (s *Server) handleConn(parentCtx context.Context, conn net.Conn) {
	defer conn.Close()

	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	sub := s.broker.NewSubscriber()
	var subscribed sync.Map // topic -> struct{}, for cleanup on disconnect
	var writeMu sync.Mutex

	// Unblock a pending Read when the connection context is cancelled (either
	// this client disconnected or the whole server is shutting down).
	go func() {
		<-ctx.Done()
		_ = conn.SetReadDeadline(time.Now())
	}()

	// Writer goroutine: deliver pushed messages to this subscriber.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-sub.C:
				writeMu.Lock()
				err := protocol.WriteMessage(conn, msg.Topic, msg.Payload)
				writeMu.Unlock()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()

	// On exit, remove this subscriber from every topic it joined.
	defer subscribed.Range(func(topic, _ any) bool {
		s.broker.Unsubscribe(topic.(string), sub)
		return true
	})

	r := bufio.NewReader(conn)
	for {
		cmd, err := protocol.ReadCommand(r)
		if err != nil {
			select {
			case <-ctx.Done():
				return // shutting down or peer gone
			default:
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return
			}
			if errors.Is(err, protocol.ErrMalformed) || errors.Is(err, protocol.ErrBadLength) {
				writeMu.Lock()
				_ = protocol.WriteErr(conn, err.Error())
				writeMu.Unlock()
				continue
			}
			return // unexpected I/O error
		}

		switch cmd.Kind {
		case protocol.CmdSub:
			s.broker.Subscribe(cmd.Topic, sub)
			subscribed.Store(cmd.Topic, struct{}{})
			s.reply(conn, &writeMu, nil)

		case protocol.CmdUnsub:
			s.broker.Unsubscribe(cmd.Topic, sub)
			subscribed.Delete(cmd.Topic)
			s.reply(conn, &writeMu, nil)

		case protocol.CmdPub:
			s.broker.Publish(cmd.Topic, cmd.Payload)
			s.reply(conn, &writeMu, nil)
		}
	}
}

// reply writes +OK (or -ERR if cmdErr is set) under the write lock.
func (s *Server) reply(conn net.Conn, mu *sync.Mutex, cmdErr error) {
	mu.Lock()
	defer mu.Unlock()
	if cmdErr != nil {
		_ = protocol.WriteErr(conn, cmdErr.Error())
		return
	}
	_ = protocol.WriteOK(conn)
}
