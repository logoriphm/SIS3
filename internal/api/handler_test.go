package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"sis/internal/pool"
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
	pool     *pool.Pool
	handler  http.Handler
	finished chan task.Task
}

func newEnv(t *testing.T, cfg pool.Config) *env {
	t.Helper()
	e := &env{store: store.New(), finished: make(chan task.Task, 1000)}
	cfg.OnFinish = func(tk task.Task) { e.finished <- tk }
	p, err := pool.New(e.store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.pool = p
	e.handler = NewHandler(e.store, p)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), failsafe)
		defer cancel()
		_ = p.Shutdown(ctx)
	})
	return e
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

func (e *env) do(req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func (e *env) post(body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return e.do(req)
}

func (e *env) get(id string) *httptest.ResponseRecorder {
	return e.do(httptest.NewRequest(http.MethodGet, "/tasks/"+id, nil))
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("response is not valid JSON: %v\nbody: %s", err, rec.Body.String())
	}
	return v
}

func mustCreate(t *testing.T, e *env, text string) string {
	t.Helper()
	rec := e.post(fmt.Sprintf(`{"text": %q}`, text))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("create status = %d, body: %s", rec.Code, rec.Body.String())
	}
	return decode[createResponse](t, rec).ID
}

func TestCreateTask(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 2, Processor: b.process})

	rec := e.post(`{"text": "Hello Go world"}`)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	resp := decode[createResponse](t, rec)
	if !strings.HasPrefix(resp.ID, "task-") || resp.Status != task.StatusQueued {
		t.Fatalf("response = %+v", resp)
	}
	if loc := rec.Header().Get("Location"); loc != "/tasks/"+resp.ID {
		t.Fatalf("Location = %q", loc)
	}

	// The handler returned although processing has not even finished (the
	// processor is blocked): creation really is asynchronous.
	b.waitStarted(t)
	close(b.release)
	e.waitFinished(t)
}

func TestCreateTaskInvalidInput(t *testing.T) {
	tests := []struct {
		name        string
		body        string
		contentType string
		want        int
	}{
		{"truncated json", `{"text":`, "application/json", http.StatusBadRequest},
		{"not json", `hello`, "application/json", http.StatusBadRequest},
		{"empty body", ``, "application/json", http.StatusBadRequest},
		{"wrong field type", `{"text": 123}`, "application/json", http.StatusBadRequest},
		{"unknown field", `{"text": "a", "extra": 1}`, "application/json", http.StatusBadRequest},
		{"two json values", `{"text":"a"} {"text":"b"}`, "application/json", http.StatusBadRequest},
		{"json array", `["a"]`, "application/json", http.StatusBadRequest},
		{"missing text", `{}`, "application/json", http.StatusUnprocessableEntity},
		{"blank text", `{"text": "   \n"}`, "application/json", http.StatusUnprocessableEntity},
		{"text too long", `{"text": "` + strings.Repeat("a", task.MaxTextLength+1) + `"}`, "application/json", http.StatusUnprocessableEntity},
		{"body too large", `{"text": "` + strings.Repeat("a", MaxBodyBytes) + `"}`, "application/json", http.StatusRequestEntityTooLarge},
		{"wrong content type", `{"text":"a"}`, "text/plain", http.StatusUnsupportedMediaType},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1})
			req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			rec := e.do(req)

			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d; body: %s", rec.Code, tc.want, rec.Body.String())
			}
			if msg := decode[errorResponse](t, rec).Error; msg == "" {
				t.Fatal("error response must contain a message")
			}
			if e.store.Len() != 0 {
				t.Fatal("invalid input must not create a task")
			}
		})
	}
}

func TestGetTaskCompleted(t *testing.T) {
	e := newEnv(t, pool.Config{Workers: 2, QueueSize: 4})
	id := mustCreate(t, e, "Hello Go world")
	e.waitFinished(t)

	rec := e.get(id)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	resp := decode[taskResponse](t, rec)
	if resp.ID != id || resp.Status != task.StatusCompleted {
		t.Fatalf("response = %+v", resp)
	}
	if resp.Result == nil || resp.Result.Words != 3 || resp.Result.Characters != 14 {
		t.Fatalf("result = %+v", resp.Result)
	}
	if resp.CreatedAt.IsZero() || resp.UpdatedAt.Before(resp.CreatedAt) {
		t.Fatalf("bad timestamps: %+v", resp)
	}
}

func TestGetTaskWhileProcessing(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1, Processor: b.process})
	id := mustCreate(t, e, "text")
	b.waitStarted(t)

	resp := decode[taskResponse](t, e.get(id))
	if resp.Status != task.StatusProcessing || resp.Result != nil {
		t.Fatalf("response = %+v, want processing without result", resp)
	}

	close(b.release)
	e.waitFinished(t)
	if resp := decode[taskResponse](t, e.get(id)); resp.Status != task.StatusCompleted {
		t.Fatalf("status = %q, want completed", resp.Status)
	}
}

func TestGetTaskNotFound(t *testing.T) {
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1})
	rec := e.get("task-doesnotexist")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	if decode[errorResponse](t, rec).Error == "" {
		t.Fatal("error message expected")
	}
}

func TestMethodNotAllowed(t *testing.T) {
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1})
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/tasks"},
		{http.MethodPut, "/tasks"},
		{http.MethodDelete, "/tasks/task-1"},
		{http.MethodPost, "/tasks/task-1"},
	} {
		rec := e.do(httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s = %d, want 405", tc.method, tc.path, rec.Code)
		}
	}
}

func TestQueueFull(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1, Processor: b.process})

	mustCreate(t, e, "one")
	b.waitStarted(t)
	mustCreate(t, e, "two") // fills the queue

	rec := e.post(`{"text": "three"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("Retry-After header expected")
	}
	if decode[errorResponse](t, rec).Error == "" {
		t.Fatal("error message expected")
	}
	if e.store.Len() != 2 {
		t.Fatalf("store has %d tasks, rejected task must not be stored (want 2)", e.store.Len())
	}

	// The server recovers as soon as there is room again.
	close(b.release)
	e.waitFinished(t)
	e.waitFinished(t)
	if rec := e.post(`{"text": "four"}`); rec.Code != http.StatusAccepted {
		t.Fatalf("after recovery status = %d, want 202", rec.Code)
	}
}

func TestCreateRejectedAfterShutdownBegins(t *testing.T) {
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1})
	e.pool.StopAccepting()

	rec := e.post(`{"text": "late"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if !strings.Contains(decode[errorResponse](t, rec).Error, "shutting down") {
		t.Fatalf("unexpected message: %s", rec.Body.String())
	}
	if e.store.Len() != 0 {
		t.Fatal("rejected task must not be stored")
	}
	// Reads keep working during shutdown.
	if rec := e.get("task-x"); rec.Code != http.StatusNotFound {
		t.Fatalf("GET status = %d, want 404", rec.Code)
	}
}

func TestRequestContextDoesNotCancelAcceptedTask(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1, Processor: b.process})

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"text"}`)).WithContext(ctx)
	rec := e.do(req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d", rec.Code)
	}
	id := decode[createResponse](t, rec).ID

	cancel() // the client went away; the HTTP request context is canceled
	b.waitStarted(t)
	close(b.release)

	got := e.waitFinished(t)
	if got.ID != id || got.Status != task.StatusCompleted {
		t.Fatalf("task = %+v, want completed despite canceled request context", got)
	}
}

func TestCanceledRequestIsNotQueued(t *testing.T) {
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"text"}`)).WithContext(ctx)

	rec := e.do(req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if e.store.Len() != 0 || e.pool.QueueLen() != 0 {
		t.Fatal("canceled request must leave no trace")
	}
}

func TestTaskTimeoutVisibleOverHTTP(t *testing.T) {
	proc := func(ctx context.Context, _ string) (task.Result, error) {
		<-ctx.Done()
		return task.Result{}, ctx.Err()
	}
	e := newEnv(t, pool.Config{Workers: 1, QueueSize: 1, TaskTimeout: 20 * time.Millisecond, Processor: proc})
	id := mustCreate(t, e, "slow")
	e.waitFinished(t)

	resp := decode[taskResponse](t, e.get(id))
	if resp.Status != task.StatusTimedOut || resp.Result != nil || resp.Error == "" {
		t.Fatalf("response = %+v, want timed_out with error and no result", resp)
	}
}

func TestConcurrentRequests(t *testing.T) {
	const n = 60
	e := newEnv(t, pool.Config{Workers: 4, QueueSize: n})
	srv := httptest.NewServer(e.handler)
	defer srv.Close()

	var (
		wg  sync.WaitGroup
		mu  sync.Mutex
		ids = make(map[string]bool)
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := fmt.Sprintf(`{"text": "request number %d"}`, i)
			resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(body))
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusAccepted {
				t.Errorf("status = %d, want 202", resp.StatusCode)
				return
			}
			var cr createResponse
			if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			ids[cr.ID] = true
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	if len(ids) != n {
		t.Fatalf("got %d unique ids, want %d", len(ids), n)
	}
	for i := 0; i < n; i++ {
		e.waitFinished(t)
	}

	// Concurrent reads of all tasks.
	for id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			resp, err := http.Get(srv.URL + "/tasks/" + id)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			var tr taskResponse
			if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
				t.Error(err)
				return
			}
			if resp.StatusCode != http.StatusOK || tr.Status != task.StatusCompleted || tr.Result == nil || tr.Result.Words != 3 {
				t.Errorf("task %s: status=%d body=%+v", id, resp.StatusCode, tr)
			}
		}(id)
	}
	wg.Wait()
}
