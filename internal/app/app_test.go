package app

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"sis/internal/pool"
	"sis/internal/task"
)

const failsafe = 5 * time.Second

func startApp(t *testing.T, ctx context.Context, cfg Config) (url string, ln net.Listener, done <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan error, 1)
	go func() { ch <- Run(ctx, ln, cfg) }()
	return "http://" + ln.Addr().String(), ln, ch
}

func postTask(t *testing.T, url string) {
	t.Helper()
	client := &http.Client{Timeout: failsafe}
	resp, err := client.Post(url+"/tasks", "application/json", bytes.NewBufferString(`{"text":"hello world"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}
}

func TestGracefulShutdownFinishesAcceptedTasks(t *testing.T) {
	var completed atomic.Int32
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	proc := func(ctx context.Context, _ string) (task.Result, error) {
		started <- struct{}{}
		select {
		case <-release:
			completed.Add(1)
			return task.Result{Words: 2}, nil
		case <-ctx.Done():
			return task.Result{}, ctx.Err()
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	url, _, done := startApp(t, ctx, Config{
		Workers: 1, QueueSize: 4, TaskTimeout: time.Minute,
		ShutdownTimeout: failsafe, Processor: proc,
	})

	postTask(t, url)
	<-started 

	cancel() 
	select {
	case err := <-done:
		t.Fatalf("Run returned before the accepted task finished: %v", err)
	default:
	}
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil (clean shutdown)", err)
		}
	case <-time.After(failsafe):
		t.Fatal("Run did not return")
	}
	if completed.Load() != 1 {
		t.Fatal("the accepted task must complete during graceful shutdown")
	}

	
	if conn, err := net.DialTimeout("tcp", url[len("http://"):], time.Second); err == nil {
		conn.Close()
		t.Fatal("server still accepts connections after shutdown")
	}
}

func TestShutdownTimeoutIsReported(t *testing.T) {
	started := make(chan struct{}, 1)
	proc := func(ctx context.Context, _ string) (task.Result, error) {
		started <- struct{}{}
		<-ctx.Done() 
		return task.Result{}, ctx.Err()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	url, _, done := startApp(t, ctx, Config{
		Workers: 1, QueueSize: 1, TaskTimeout: time.Minute,
		ShutdownTimeout: 50 * time.Millisecond, Processor: proc,
	})

	postTask(t, url)
	<-started
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, pool.ErrShutdownTimeout) {
			t.Fatalf("Run = %v, want an error wrapping ErrShutdownTimeout", err)
		}
	case <-time.After(failsafe):
		t.Fatal("Run did not return after the shutdown deadline")
	}
}

func TestRunRejectsInvalidConfig(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := Run(context.Background(), ln, Config{Workers: 0, QueueSize: 1}); err == nil {
		t.Fatal("expected an error for zero workers")
	}
}

func TestShutdownWithIdleServer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	_, _, done := startApp(t, ctx, Config{Workers: 2, QueueSize: 2, ShutdownTimeout: failsafe})
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(failsafe):
		t.Fatal("Run did not return")
	}
}
