# SIS Project - Text Analyzer (Checkpoint 3: Application Integration)

A concurrent text-analysis service written in Go (standard library only).
Clients submit text over HTTP; a worker pool analyses it asynchronously
(word / character / line counts, unique words, top-5 words) and clients poll
for the result.

Cumulative project:

| Checkpoint | What it added | Where |
|---|---|---|
| 1 | domain model, validation, in-memory storage, processing logic | `internal/task`, `internal/store` |
| 2 | worker pool, bounded task queue, synchronization | `internal/pool` |
| 3 | HTTP API, context cancellation/timeouts, graceful shutdown, integration tests | `internal/api`, `internal/app`, `cmd/sis` |

## Project layout

```
cmd/sis/            main(): flags, signal handling
internal/task/      Task, statuses, validation, Analyze(ctx, text)
internal/store/     concurrency-safe in-memory repository
internal/pool/      worker pool + bounded queue + shutdown
internal/api/       net/http handlers
internal/app/       wiring and the graceful-shutdown sequence
```

## Build and run

Requires Go 1.22+ (uses the `METHOD /path/{id}` routing of `net/http`).

```bash
go build -o sis ./cmd/sis
./sis                      # listens on :8080
./sis -addr :9000 -workers 8 -queue 64 -task-timeout 10s -shutdown-timeout 20s
```

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `:8080` | HTTP listen address |
| `-workers` | `4` | number of worker goroutines |
| `-queue` | `16` | capacity of the bounded task queue |
| `-task-timeout` | `30s` | max processing time of one task |
| `-shutdown-timeout` | `15s` | max time to wait for graceful shutdown |

Stop the server with `Ctrl+C` (SIGINT) or SIGTERM - this starts graceful shutdown.

## HTTP API

All bodies are JSON. Errors have the form `{"error": "message"}`.

### `POST /tasks` - create a task

Request:

```bash
curl -i -X POST localhost:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"text": "Hello Go world"}'
```

Response (does not wait for processing):

```
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/task-430292ce10cde592

{"id":"task-430292ce10cde592","status":"queued"}
```

| Status | When |
|---|---|
| `202 Accepted` | task validated, stored and queued |
| `400 Bad Request` | malformed JSON, empty body, wrong field type, unknown field, extra data after the JSON object |
| `413 Request Entity Too Large` | body larger than 1 MiB |
| `415 Unsupported Media Type` | `Content-Type` is present and is not `application/json` |
| `422 Unprocessable Entity` | valid JSON, invalid input: empty/blank text or more than 100 000 characters |
| `503 Service Unavailable` | queue is full (with `Retry-After: 1`) **or** the server is shutting down |
| `405 Method Not Allowed` | wrong HTTP method for the path |

### `GET /tasks/{id}` - get task state and result

```bash
curl localhost:8080/tasks/task-430292ce10cde592
```

```json
{
  "id": "task-430292ce10cde592",
  "status": "completed",
  "result": {
    "words": 3,
    "characters": 14,
    "lines": 1,
    "unique_words": 3,
    "top_words": [{"word": "go", "count": 1}, {"word": "hello", "count": 1}, {"word": "world", "count": 1}]
  },
  "created_at": "2026-12-07T06:05:23.256Z",
  "updated_at": "2026-12-07T06:05:23.258Z"
}
```

`404 Not Found` is returned for an unknown id.

### Task statuses

`queued` -> `processing` -> one of the final statuses:

| Status | Meaning |
|---|---|
| `completed` | success, `result` is present |
| `failed` | the processor returned an error / panicked, see `error` |
| `timed_out` | exceeded `-task-timeout`, no `result` |
| `canceled` | canceled by a forced shutdown, no `result` |

A task in a final status is immutable (enforced in `store.Update`).

## How the HTTP API interacts with the worker pool

1. The handler decodes and validates the JSON and creates a `task.Task` with a random unique ID.
2. The task is saved in the store with status `queued`.
3. The handler calls `pool.Submit(ctx, id)`, which does a **non-blocking** send of the ID into the bounded queue (`chan string`). Handlers never process tasks themselves.
4. If the queue is full, `Submit` returns `ErrQueueFull`; the handler removes the task from the store again and answers `503` + `Retry-After`. Backpressure is explicit; requests never block on a full queue.
5. Otherwise the handler immediately answers `202 Accepted`.
6. A worker takes the ID from the queue, sets `processing`, runs the analysis and writes the final status/result to the store.
7. `GET /tasks/{id}` reads a *snapshot copy* from the store (`sync.RWMutex`), so handlers and workers never share mutable memory.

## Cancellation and timeouts

* **Per-task timeout.** Each task is processed with `context.WithTimeout(baseCtx, -task-timeout)`. `task.Analyze` checks the context while it iterates over the words, so a long analysis really stops. On `context.DeadlineExceeded` the task becomes `timed_out`, on `context.Canceled` it becomes `canceled`; the partial result is discarded, so a canceled or timed-out task is **never** reported as `completed`.
* **Request context is NOT propagated into the background task.** The pool owns its own background context (`baseCtx`); the HTTP request context is used only for the act of submitting (`Submit` returns early if it is already canceled). Therefore a client disconnect cannot cancel a task that was already accepted. (Covered by `TestRequestContextDoesNotCancelAcceptedTask`.)
* **Forced shutdown.** If the shutdown deadline expires, `baseCtx` is canceled: running tasks stop with `canceled`, still-queued tasks are marked `canceled` without being processed. No task stays in an inconsistent state, no goroutine is left blocked.
* A panic inside a processor is recovered and turns into `failed`, so a worker never dies silently.

## Graceful shutdown

Triggered by SIGINT/SIGTERM (`signal.NotifyContext` in `main`). `app.Run` then:

1. `pool.StopAccepting()` - closes the submission gate: `POST /tasks` now answers `503 server is shutting down`. The queue channel is closed under a mutex that `Submit` also holds while sending, so a send on a closed channel is impossible.
2. `http.Server.Shutdown(ctx)` - stops listening and waits for in-flight requests.
3. `pool.Shutdown(ctx)` - workers finish every already accepted task (they `range` over the closed queue until it is drained) and exit; `Shutdown` waits on a `sync.WaitGroup`.

Steps 2-3 share one deadline (`-shutdown-timeout`). If it expires, the pool cancels in-flight tasks (see above), waits a short grace period for the workers, and `Run` returns an error wrapping `pool.ErrShutdownTimeout`; `main` prints it and exits with code 1. On a clean shutdown the exit code is 0.

## Automated tests

```bash
go test ./...          # all tests
go test -race ./...    # with the race detector
go vet ./...
gofmt -l .             # must print nothing
```

Tests do not use `time.Sleep` for synchronization: they use channels (`OnFinish` hook of the pool, "started"/"release" channels in test processors). Short timers appear only as fail-safes that convert a hang into a failure, and as task timeouts that are themselves the thing under test.

| Area | Tests |
|---|---|
| Domain / analysis / ctx in analysis | `internal/task` |
| Store concurrency, snapshots, immutability of final states | `internal/store` |
| Queue full, per-task timeout, cancellation, panic recovery, shutdown drain, shutdown deadline, stuck worker, submit after shutdown, concurrent submit vs. shutdown | `internal/pool` |
| Create (202), invalid input / malformed JSON (400/413/415/422), get (200), not found (404), 405, full queue (503), rejected after shutdown, request ctx vs. background task, timeout over HTTP, concurrent requests | `internal/api` |
| Full graceful shutdown incl. server stop, shutdown timeout reporting | `internal/app` |
