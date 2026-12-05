package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"sis/internal/store"
	"sis/internal/task"
)


var (

	ErrQueueFull = errors.New("task queue is full")

	ErrClosed = errors.New("pool is shutting down")


	ErrShutdownTimeout = errors.New("shutdown deadline exceeded")
)


type Processor func(ctx context.Context, text string) (task.Result, error)


type Config struct {

	Workers int

	QueueSize int


	TaskTimeout time.Duration

	ForceGrace time.Duration

	Processor Processor

	OnFinish func(task.Task)
}


const (
	DefaultTaskTimeout = 30 * time.Second
	DefaultForceGrace  = 2 * time.Second
)


type Pool struct {
	store    *store.Store
	proc     Processor
	timeout  time.Duration
	grace    time.Duration
	onFinish func(task.Task)

	queue chan string


	mu     sync.RWMutex
	closed bool

	wg         sync.WaitGroup
	baseCtx    context.Context
	cancelBase context.CancelFunc
}


func New(s *store.Store, cfg Config) (*Pool, error) {
	if s == nil {
		return nil, errors.New("pool: store is nil")
	}
	if cfg.Workers < 1 {
		return nil, errors.New("pool: workers must be >= 1")
	}
	if cfg.QueueSize < 1 {
		return nil, errors.New("pool: queue size must be >= 1")
	}
	if cfg.TaskTimeout <= 0 {
		cfg.TaskTimeout = DefaultTaskTimeout
	}
	if cfg.ForceGrace <= 0 {
		cfg.ForceGrace = DefaultForceGrace
	}
	if cfg.Processor == nil {
		cfg.Processor = task.Analyze
	}

	baseCtx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		store:      s,
		proc:       cfg.Processor,
		timeout:    cfg.TaskTimeout,
		grace:      cfg.ForceGrace,
		onFinish:   cfg.OnFinish,
		queue:      make(chan string, cfg.QueueSize),
		baseCtx:    baseCtx,
		cancelBase: cancel,
	}
	p.wg.Add(cfg.Workers)
	for i := 0; i < cfg.Workers; i++ {
		go p.worker()
	}
	return p, nil
}

func (p *Pool) Submit(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrClosed
	}
	select {
	case p.queue <- id:
		return nil
	default:
		return ErrQueueFull
	}
}


func (p *Pool) QueueLen() int { return len(p.queue) }


func (p *Pool) StopAccepting() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
}


func (p *Pool) Shutdown(ctx context.Context) error {
	p.StopAccepting()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.cancelBase() 
		return nil
	case <-ctx.Done():
	}

	
	p.cancelBase()
	select {
	case <-done:
		return fmt.Errorf("%w: %v (remaining tasks were canceled)", ErrShutdownTimeout, ctx.Err())
	case <-time.After(p.grace):
		return fmt.Errorf("%w: %v (workers did not stop within %s)", ErrShutdownTimeout, ctx.Err(), p.grace)
	}
}

func (p *Pool) worker() {
	defer p.wg.Done()

	for id := range p.queue {
		p.handle(id)
	}
}

func (p *Pool) handle(id string) {

	if err := p.baseCtx.Err(); err != nil {
		p.finish(id, func(t *task.Task) {
			t.Status = task.StatusCanceled
			t.Error = "canceled: shutdown deadline exceeded"
		})
		return
	}

	snap, applied, err := p.store.Update(id, func(t *task.Task) {
		t.Status = task.StatusProcessing
	})
	if err != nil || !applied {
		return 
	}

	ctx, cancel := context.WithTimeout(p.baseCtx, p.timeout)
	res, perr := p.safeProcess(ctx, snap.Text)
	cancel()

	switch {
	case perr == nil:
		p.finish(id, func(t *task.Task) {
			t.Status = task.StatusCompleted
			t.Result = &res
			t.Error = ""
		})
	case errors.Is(perr, context.DeadlineExceeded):
		p.finish(id, func(t *task.Task) {
			t.Status = task.StatusTimedOut
			t.Error = fmt.Sprintf("processing exceeded timeout of %s", p.timeout)
		})
	case errors.Is(perr, context.Canceled):
		p.finish(id, func(t *task.Task) {
			t.Status = task.StatusCanceled
			t.Error = "processing was canceled"
		})
	default:
		p.finish(id, func(t *task.Task) {
			t.Status = task.StatusFailed
			t.Error = perr.Error()
		})
	}
}


func (p *Pool) safeProcess(ctx context.Context, text string) (res task.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("processor panic: %v", r)
		}
	}()
	return p.proc(ctx, text)
}

func (p *Pool) finish(id string, fn func(t *task.Task)) {
	snap, applied, err := p.store.Update(id, fn)
	if err != nil || !applied {
		return
	}
	if p.onFinish != nil {
		p.onFinish(snap)
	}
}
