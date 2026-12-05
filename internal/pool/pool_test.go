package pool

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"sis/internal/store"
	"sis/internal/task"
)


const failsafe = 5 * time.Second


type blocker struct {
	started chan struct{}
	release chan struct{}
}

func newBlocker() *blocker {
	return &blocker{started: make(chan struct{}, 100), release: make(chan struct{})}
}

func (b *blocker) process(ctx context.Context, _ string) (task.Result, error) {
	b.started <- struct{}{}
	select {
	case <-b.release:
		return task.Result{Words: 1}, nil
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	}
}

func (b *blocker) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-b.started:
	case <-time.After(failsafe):
		t.Fatal("processor did not start")
	}
}

type env struct {
	store    *store.Store
	pool     *Pool
	finished chan task.Task
}

func newEnv(t *testing.T, cfg Config) *env {
	t.Helper()
	e := &env{store: store.New(), finished: make(chan task.Task, 1000)}
	cfg.OnFinish = func(tk task.Task) { e.finished <- tk }
	p, err := New(e.store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.pool = p
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), failsafe)
		defer cancel()
		_ = p.Shutdown(ctx)
	})
	return e
}


func (e *env) submit(t *testing.T, text string) (string, error) {
	t.Helper()
	tk, err := task.New(text)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.store.Add(tk); err != nil {
		t.Fatal(err)
	}
	if err := e.pool.Submit(context.Background(), tk.ID); err != nil {
		e.store.Delete(tk.ID)
		return "", err
	}
	return tk.ID, nil
}

func (e *env) waitFinished(t *testing.T) task.Task {
	t.Helper()
	select {
	case tk := <-e.finished:
		return tk
	case <-time.After(failsafe):
		t.Fatal("no task finished in time")
		return task.Task{}
	}
}

func (e *env) status(t *testing.T, id string) task.Status {
	t.Helper()
	tk, err := e.store.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return tk.Status
}

func TestNewValidatesConfig(t *testing.T) {
	s := store.New()
	if _, err := New(nil, Config{Workers: 1, QueueSize: 1}); err == nil {
		t.Error("nil store must be rejected")
	}
	if _, err := New(s, Config{Workers: 0, QueueSize: 1}); err == nil {
		t.Error("zero workers must be rejected")
	}
	if _, err := New(s, Config{Workers: 1, QueueSize: 0}); err == nil {
		t.Error("zero queue size must be rejected")
	}
}

func TestProcessesTask(t *testing.T) {
	e := newEnv(t, Config{Workers: 2, QueueSize: 4})
	id, err := e.submit(t, "Hello Go world")
	if err != nil {
		t.Fatal(err)
	}
	got := e.waitFinished(t)
	if got.ID != id || got.Status != task.StatusCompleted {
		t.Fatalf("finished = %+v", got)
	}
	if got.Result == nil || got.Result.Words != 3 || got.Result.Characters != 14 {
		t.Fatalf("result = %+v", got.Result)
	}
}

func TestQueueFull(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, Config{Workers: 1, QueueSize: 1, Processor: b.process})

	if _, err := e.submit(t, "one"); err != nil {
		t.Fatal(err)
	}
	b.waitStarted(t) 

	if _, err := e.submit(t, "two"); err != nil {
		t.Fatalf("second task must fit into the queue: %v", err)
	}
	if _, err := e.submit(t, "three"); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("err = %v, want ErrQueueFull", err)
	}
	if e.pool.QueueLen() != 1 {
		t.Fatalf("QueueLen = %d, want 1", e.pool.QueueLen())
	}

	close(b.release)
	e.waitFinished(t)
	e.waitFinished(t)
}

func TestTaskTimeout(t *testing.T) {
	proc := func(ctx context.Context, _ string) (task.Result, error) {
		<-ctx.Done()
		return task.Result{}, ctx.Err()
	}
	e := newEnv(t, Config{Workers: 1, QueueSize: 1, TaskTimeout: 20 * time.Millisecond, Processor: proc})
	id, _ := e.submit(t, "slow")

	got := e.waitFinished(t)
	if got.ID != id || got.Status != task.StatusTimedOut {
		t.Fatalf("status = %q, want timed_out", got.Status)
	}
	if got.Result != nil {
		t.Fatalf("timed out task must not have a result: %+v", got.Result)
	}
	if got.Error == "" {
		t.Fatal("timed out task must explain the error")
	}
}

func TestTimeoutThenWorkerKeepsWorking(t *testing.T) {
	proc := func(ctx context.Context, text string) (task.Result, error) {
		if text == "slow" {
			<-ctx.Done()
			return task.Result{}, ctx.Err()
		}
		return task.Result{Words: 7}, nil
	}
	e := newEnv(t, Config{Workers: 1, QueueSize: 2, TaskTimeout: 20 * time.Millisecond, Processor: proc})
	_, _ = e.submit(t, "slow")
	_, _ = e.submit(t, "fast")

	if got := e.waitFinished(t); got.Status != task.StatusTimedOut {
		t.Fatalf("first status = %q", got.Status)
	}
	if got := e.waitFinished(t); got.Status != task.StatusCompleted || got.Result.Words != 7 {
		t.Fatalf("second = %+v", got)
	}
}

func TestProcessorErrorAndPanic(t *testing.T) {
	proc := func(_ context.Context, text string) (task.Result, error) {
		switch text {
		case "error":
			return task.Result{}, errors.New("boom")
		case "panic":
			panic("kaboom")
		}
		return task.Result{Words: 1}, nil
	}
	e := newEnv(t, Config{Workers: 1, QueueSize: 3, Processor: proc})
	_, _ = e.submit(t, "error")
	_, _ = e.submit(t, "panic")
	_, _ = e.submit(t, "ok")

	if got := e.waitFinished(t); got.Status != task.StatusFailed || got.Error != "boom" {
		t.Fatalf("error task = %+v", got)
	}
	if got := e.waitFinished(t); got.Status != task.StatusFailed || !strings.Contains(got.Error, "kaboom") {
		t.Fatalf("panic task = %+v", got)
	}
	// The single worker survived the panic.
	if got := e.waitFinished(t); got.Status != task.StatusCompleted {
		t.Fatalf("task after panic = %+v", got)
	}
}

func TestSubmitWithCanceledContext(t *testing.T) {
	e := newEnv(t, Config{Workers: 1, QueueSize: 1})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.pool.Submit(ctx, "id"); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if e.pool.QueueLen() != 0 {
		t.Fatal("canceled submission must not enqueue anything")
	}
}

func TestSubmitContextDoesNotCancelAcceptedTask(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, Config{Workers: 1, QueueSize: 1, Processor: b.process})

	ctx, cancel := context.WithCancel(context.Background())
	tk, _ := task.New("text")
	_ = e.store.Add(tk)
	if err := e.pool.Submit(ctx, tk.ID); err != nil {
		t.Fatal(err)
	}
	cancel() 
	b.waitStarted(t)
	close(b.release)

	if got := e.waitFinished(t); got.Status != task.StatusCompleted {
		t.Fatalf("status = %q, want completed", got.Status)
	}
}

func TestSubmitAfterShutdown(t *testing.T) {
	e := newEnv(t, Config{Workers: 1, QueueSize: 1})
	if err := e.pool.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.submit(t, "late"); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
}

func TestShutdownIsIdempotent(t *testing.T) {
	e := newEnv(t, Config{Workers: 2, QueueSize: 1})
	for i := 0; i < 3; i++ {
		if err := e.pool.Shutdown(context.Background()); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
}

func TestShutdownDrainsAcceptedTasks(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, Config{Workers: 2, QueueSize: 10, Processor: b.process})

	ids := make([]string, 0, 6)
	for i := 0; i < 6; i++ {
		id, err := e.submit(t, "text")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	b.waitStarted(t)


	e.pool.StopAccepting()
	if _, err := e.submit(t, "late"); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}


	result := make(chan error, 1)
	go func() { result <- e.pool.Shutdown(context.Background()) }()
	close(b.release)

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(failsafe):
		t.Fatal("Shutdown did not return: workers did not terminate")
	}
	for _, id := range ids {
		if st := e.status(t, id); st != task.StatusCompleted {
			t.Errorf("task %s status = %q, want completed", id, st)
		}
	}
}

func TestShutdownDeadlineCancelsRemainingTasks(t *testing.T) {
	b := newBlocker() // never released: only the context can stop it
	e := newEnv(t, Config{Workers: 1, QueueSize: 5, Processor: b.process})

	ids := make([]string, 0, 3)
	for i := 0; i < 3; i++ {
		id, err := e.submit(t, "text")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	b.waitStarted(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := e.pool.Shutdown(ctx)
	if !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("err = %v, want ErrShutdownTimeout", err)
	}


	for _, id := range ids {
		if st := e.status(t, id); st != task.StatusCanceled {
			t.Errorf("task %s status = %q, want canceled (never completed)", id, st)
		}
	}
}

func TestShutdownDeadlineWithStuckWorker(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)

	proc := func(_ context.Context, _ string) (task.Result, error) {
		started <- struct{}{}
		<-release
		return task.Result{}, nil
	}
	e := newEnv(t, Config{Workers: 1, QueueSize: 1, ForceGrace: 20 * time.Millisecond, Processor: proc})
	_, _ = e.submit(t, "stuck")
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := e.pool.Shutdown(ctx)
	if !errors.Is(err, ErrShutdownTimeout) || !strings.Contains(err.Error(), "did not stop") {
		t.Fatalf("err = %v, want ErrShutdownTimeout about stuck workers", err)
	}
	close(release) 
}

func TestFinalStatusIsNotOverwritten(t *testing.T) {
	
	e := newEnv(t, Config{Workers: 1, QueueSize: 2})
	id, _ := e.submit(t, "a b c")
	e.waitFinished(t)

	if err := e.pool.Submit(context.Background(), id); err != nil {
		t.Fatal(err)
	}

	id2, _ := e.submit(t, "x")
	for {
		if got := e.waitFinished(t); got.ID == id2 {
			break
		}
	}
	if st := e.status(t, id); st != task.StatusCompleted {
		t.Fatalf("status = %q, want completed", st)
	}
}

func TestConcurrentSubmitDuringShutdown(t *testing.T) {
	e := newEnv(t, Config{Workers: 4, QueueSize: 8})

	var (
		mu       sync.Mutex
		accepted []string
		wg       sync.WaitGroup
		start    = make(chan struct{})
	)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				id, err := e.submit(t, "some text to analyse")
				switch {
				case err == nil:
					mu.Lock()
					accepted = append(accepted, id)
					mu.Unlock()
				case errors.Is(err, ErrQueueFull):
					// try again
				case errors.Is(err, ErrClosed):
					return
				default:
					t.Error(err)
					return
				}
			}
		}()
	}
	close(start)
	e.waitFinished(t) 


	stopDrain := make(chan struct{})
	defer close(stopDrain)
	go func() {
		for {
			select {
			case <-e.finished:
			case <-stopDrain:
				return
			}
		}
	}()

	if err := e.pool.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(accepted) == 0 {
		t.Fatal("nothing was accepted")
	}
	for _, id := range accepted {
		if st := e.status(t, id); st != task.StatusCompleted {
			t.Fatalf("accepted task %s ended as %q, want completed", id, st)
		}
	}
}
