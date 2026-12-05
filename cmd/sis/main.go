
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis/internal/app"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	var cfg app.Config
	addr := flag.String("addr", ":8080", "HTTP listen address")
	flag.IntVar(&cfg.Workers, "workers", 4, "number of worker goroutines")
	flag.IntVar(&cfg.QueueSize, "queue", 16, "capacity of the bounded task queue")
	flag.DurationVar(&cfg.TaskTimeout, "task-timeout", 30*time.Second, "max processing time of one task")
	flag.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", 15*time.Second, "max time to wait for graceful shutdown")
	flag.Parse()

	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))


	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	return app.Run(ctx, ln, cfg)
}
