package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"sis/internal/api"
	"sis/internal/pool"
	"sis/internal/store"
	"sis/internal/task"
)


type Config struct {
	Workers         int
	QueueSize       int
	TaskTimeout     time.Duration
	ShutdownTimeout time.Duration

	ForceGrace time.Duration

	Processor pool.Processor

	Logger *slog.Logger
}


const DefaultShutdownTimeout = 15 * time.Second

func Run(ctx context.Context, ln net.Listener, cfg Config) error {
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(discard{}, nil))
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}

	st := store.New()
	p, err := pool.New(st, pool.Config{
		Workers:     cfg.Workers,
		QueueSize:   cfg.QueueSize,
		TaskTimeout: cfg.TaskTimeout,
		ForceGrace:  cfg.ForceGrace,
		Processor:   cfg.Processor,
		OnFinish: func(t task.Task) {
			log.Info("task finished", "id", t.ID, "status", t.Status)
		},
	})
	if err != nil {
		return fmt.Errorf("create pool: %w", err)
	}

	srv := &http.Server{
		Handler:           api.NewHandler(st, p),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		log.Info("http server listening", "addr", ln.Addr().String())
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErr <- err
	}()

	select {
	case err := <-serveErr:

		sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = p.Shutdown(sctx)
		if err != nil {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	case <-ctx.Done():
		log.Info("shutdown initiated", "timeout", cfg.ShutdownTimeout.String())
	}


	sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	p.StopAccepting() 

	var errs []error
	if err := srv.Shutdown(sctx); err != nil { 
		log.Error("http shutdown failed", "err", err)
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
		_ = srv.Close() 
	}
	if err := p.Shutdown(sctx); err != nil { // 3. workers
		log.Error("pool shutdown failed", "err", err)
		errs = append(errs, fmt.Errorf("pool shutdown: %w", err))
	}
	if err := <-serveErr; err != nil {
		errs = append(errs, fmt.Errorf("http server: %w", err))
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	log.Info("shutdown complete")
	return nil
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
