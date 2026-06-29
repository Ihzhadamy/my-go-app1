// Command broker starts the message-queue broker. The entrypoint stays thin:
// parse flags, wire dependencies, install signal handling, run. All real logic
// lives in internal/.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/yourusername/mini-mq/internal/broker"
	"github.com/yourusername/mini-mq/internal/server"
)

func main() {
	addr := flag.String("addr", ":9000", "address to listen on")
	subBuf := flag.Int("subbuf", 64, "per-subscriber delivery buffer size")
	flag.Parse()

	logger := log.New(os.Stdout, "[broker] ", log.LstdFlags|log.Lmsgprefix)

	b := broker.New(*subBuf)
	srv := server.New(*addr, b, logger)

	// NotifyContext cancels ctx on SIGINT/SIGTERM, triggering graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := srv.ListenAndServe(ctx); err != nil {
		logger.Fatalf("server error: %v", err)
	}
	logger.Println("shutdown complete")
}
