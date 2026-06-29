# mini-mq

A small publish/subscribe **message broker** written in Go — a focused study of
the things Go does well: TCP networking, goroutine-per-connection concurrency,
channel-based fan-out, and graceful shutdown with `context`.

It is intentionally small and dependency-free (standard library only), but
structured the way a real service would be: thin entrypoints, a testable core,
a wire protocol, and a reusable client library.

> Replace `yourusername` in `go.mod` and the import paths with your own module
> path before pushing to GitHub.

## What it does

Producers publish messages to named **topics**; subscribers receive every
message on the topics they subscribe to (fan-out). Communication happens over
TCP using a tiny text protocol.

```
┌──────────┐   PUB orders   ┌────────────┐   MSG orders   ┌────────────┐
│ producer │ ─────────────► │   broker   │ ─────────────► │ subscriber │
└──────────┘                │  (topics + │ ─────────────► │ subscriber │
                            │   fan-out) │                └────────────┘
                            └────────────┘
        one goroutine per connection · channel per subscriber
```

## Quick start

```bash
make build                                   # builds ./bin/broker and ./bin/client

./bin/broker                                 # terminal 1: start broker on :9000
./bin/client -mode sub -topic orders         # terminal 2: subscribe
./bin/client -mode pub  -topic orders        # terminal 3: type lines to publish
```

Anything you type in the publisher appears in the subscriber. Start several
subscribers on the same topic to see fan-out.

## Wire protocol

Line-oriented text, inspired by RESP/NATS. Payloads are length-prefixed so they
may contain spaces or newlines.

| Direction       | Frame                                       |
| --------------- | ------------------------------------------- |
| client → broker | `PUB <topic> <nbytes>\r\n<payload>\r\n`     |
| client → broker | `SUB <topic>\r\n`                           |
| client → broker | `UNSUB <topic>\r\n`                          |
| broker → client | `+OK\r\n` / `-ERR <reason>\r\n`              |
| broker → client | `MSG <topic> <nbytes>\r\n<payload>\r\n`      |

## Layout

```
cmd/broker     entrypoint: flags, signals, wiring (thin)
cmd/client     CLI for manual pub/sub testing
internal/broker    core: topics, subscribers, fan-out (no networking)
internal/protocol  wire-format parse/encode
internal/server    TCP listener + per-connection handling + shutdown
pkg/client     reusable client library (importable by other programs)
```

`internal/` cannot be imported from outside the module, keeping the public
surface to just `pkg/client`. The broker core has no knowledge of TCP, so it is
unit-tested in isolation.

## Design notes

- **One goroutine per connection.** Each connection runs a reader goroutine
  (parsing commands) and a writer goroutine (pushing delivered messages); writes
  to the shared socket are serialized with a mutex.
- **Non-blocking delivery.** If a subscriber's buffer is full, the broker drops
  the message rather than stalling every other subscriber. A real system might
  disconnect the slow consumer or spill to disk; dropping keeps the broker
  responsive and the code simple.
- **Graceful shutdown.** `SIGINT`/`SIGTERM` cancel a root `context`; the broker
  stops accepting, unblocks in-flight reads, and waits for active handlers
  before exiting.

## Testing

```bash
make test      # go test -race ./...   (unit + end-to-end)
make bench     # publish/fan-out throughput
make vet       # go vet
```

Coverage includes protocol round-trips, fan-out and topic isolation, the
drop-on-full-buffer policy, and a full end-to-end test that boots the server on
an ephemeral port and drives it through the client library.

## Coming from Java? Design choices, side by side

This project was a way to learn Go idioms after working with Java/Spring
backends. The interesting part isn't the feature list — it's *why the same
problem is solved differently*:

| Concern              | Java / JVM approach                              | Here (Go)                                             |
| -------------------- | ----------------------------------------------- | ----------------------------------------------------- |
| Queue between stages | `ArrayBlockingQueue` + `ExecutorService`        | a buffered **channel** — concurrency is a language primitive, not a library |
| Connection handling  | thread-per-connection is costly (~1 MB/stack)   | **goroutine-per-connection** is the recommended pattern (~2 KB to start) |
| Shared state         | `synchronized` / `ReentrantLock` by reflex      | `sync.RWMutex` here, but channels are the idiomatic alternative — chosen per case |
| Cancellation/timeout | juggling `Thread.interrupt()`, `Future.cancel()`| a single `context.Context` threaded through the stack |
| Delivery semantics   | JMS/RabbitMQ ack modes (auto vs manual ack)     | currently fire-and-forget; ACK + redelivery is the planned next step |

## Roadmap

Built so far: in-memory broker → TCP → multi-topic pub/sub → graceful shutdown.
Natural next steps, roughly in order of payoff:

1. **Acknowledgements + redelivery** — at-least-once delivery (the JMS-style
   manual-ack model). The biggest jump from "toy" to "real queue semantics".
2. **Frame dispatch in the client** — let one connection both publish and
   subscribe by routing frames on their leading token.
3. **Persistence** — an append-only write-ahead log replayed on startup, so
   undelivered messages survive a restart.
```
