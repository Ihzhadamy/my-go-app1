// Package protocol defines the wire format spoken between clients and the
// broker. It is a small, line-oriented text protocol inspired by RESP/NATS:
//
//	PUB <topic> <nbytes>\r\n<payload>\r\n   -- publish a message
//	SUB <topic>\r\n                         -- subscribe to a topic
//	UNSUB <topic>\r\n                       -- unsubscribe from a topic
//
// The broker replies with:
//
//	+OK\r\n                                 -- command succeeded
//	-ERR <reason>\r\n                       -- command failed
//	MSG <topic> <nbytes>\r\n<payload>\r\n   -- a delivered message (server push)
package protocol

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Command kinds sent by clients.
const (
	CmdPub   = "PUB"
	CmdSub   = "SUB"
	CmdUnsub = "UNSUB"
)

// Protocol-level errors. These are recoverable: the broker reports them to the
// client with -ERR and keeps the connection open.
var (
	ErrMalformed = errors.New("malformed command")
	ErrBadLength = errors.New("invalid payload length")
)

// Command is a single parsed client request.
type Command struct {
	Kind    string
	Topic   string
	Payload []byte // populated only for PUB
}

// ReadCommand reads and parses exactly one command from r. It returns io.EOF
// when the client has closed the connection cleanly.
func ReadCommand(r *bufio.Reader) (*Command, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(strings.TrimRight(line, "\r\n"))
	if len(fields) == 0 {
		return nil, ErrMalformed
	}

	switch fields[0] {
	case CmdSub, CmdUnsub:
		if len(fields) != 2 {
			return nil, ErrMalformed
		}
		return &Command{Kind: fields[0], Topic: fields[1]}, nil

	case CmdPub:
		if len(fields) != 3 {
			return nil, ErrMalformed
		}
		n, err := strconv.Atoi(fields[2])
		if err != nil || n < 0 {
			return nil, ErrBadLength
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
		// Consume the trailing CRLF that follows the payload.
		if _, err := r.Discard(2); err != nil {
			return nil, err
		}
		return &Command{Kind: CmdPub, Topic: fields[1], Payload: payload}, nil

	default:
		return nil, ErrMalformed
	}
}

// WriteOK reports a successful command.
func WriteOK(w io.Writer) error {
	_, err := io.WriteString(w, "+OK\r\n")
	return err
}

// WriteErr reports a failed command with a human-readable reason.
func WriteErr(w io.Writer, reason string) error {
	_, err := fmt.Fprintf(w, "-ERR %s\r\n", reason)
	return err
}

// WriteMessage pushes a delivered message frame to a subscriber.
func WriteMessage(w io.Writer, topic string, payload []byte) error {
	if _, err := fmt.Fprintf(w, "MSG %s %d\r\n", topic, len(payload)); err != nil {
		return err
	}
	if _, err := w.Write(payload); err != nil {
		return err
	}
	_, err := io.WriteString(w, "\r\n")
	return err
}
