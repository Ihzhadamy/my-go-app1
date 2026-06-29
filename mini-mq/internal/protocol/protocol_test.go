package protocol

import (
	"bufio"
	"bytes"
	"testing"
)

func TestReadSubCommand(t *testing.T) {
	r := bufio.NewReader(bytes.NewBufferString("SUB orders\r\n"))
	cmd, err := ReadCommand(r)
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Kind != CmdSub || cmd.Topic != "orders" {
		t.Fatalf("unexpected command: %+v", cmd)
	}
}

func TestReadPubCommand(t *testing.T) {
	r := bufio.NewReader(bytes.NewBufferString("PUB orders 5\r\nhello\r\n"))
	cmd, err := ReadCommand(r)
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Kind != CmdPub || cmd.Topic != "orders" || string(cmd.Payload) != "hello" {
		t.Fatalf("unexpected command: %+v", cmd)
	}
}

func TestReadPubWithBinaryPayload(t *testing.T) {
	// Length-prefixed framing must handle payloads containing CRLF/spaces.
	payload := "a b\r\nc"
	input := "PUB t 6\r\n" + payload + "\r\n"
	r := bufio.NewReader(bytes.NewBufferString(input))
	cmd, err := ReadCommand(r)
	if err != nil {
		t.Fatal(err)
	}
	if string(cmd.Payload) != payload {
		t.Fatalf("payload not preserved: got %q want %q", cmd.Payload, payload)
	}
}

func TestReadMalformed(t *testing.T) {
	for _, in := range []string{"WAT\r\n", "SUB\r\n", "PUB only-two\r\n", "\r\n"} {
		r := bufio.NewReader(bytes.NewBufferString(in))
		if _, err := ReadCommand(r); err == nil {
			t.Errorf("expected error for input %q", in)
		}
	}
}

func TestReadBadLength(t *testing.T) {
	r := bufio.NewReader(bytes.NewBufferString("PUB t notanumber\r\n"))
	if _, err := ReadCommand(r); err != ErrBadLength {
		t.Fatalf("expected ErrBadLength, got %v", err)
	}
}

func TestWriteMessageRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteMessage(&buf, "orders", []byte("hi")); err != nil {
		t.Fatal(err)
	}
	if got, want := buf.String(), "MSG orders 2\r\nhi\r\n"; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}
