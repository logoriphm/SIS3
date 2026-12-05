
package api

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"time"

	"sis/internal/pool"
	"sis/internal/store"
	"sis/internal/task"
)


const MaxBodyBytes = 1 << 20 


type Handler struct {
	store *store.Store
	pool  *pool.Pool
}


func NewHandler(s *store.Store, p *pool.Pool) http.Handler {
	h := &Handler{store: s, pool: p}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", h.createTask)
	mux.HandleFunc("GET /tasks/{id}", h.getTask)
	return mux
}



type createRequest struct {
	Text string `json:"text"`
}

type createResponse struct {
	ID     string      `json:"id"`
	Status task.Status `json:"status"`
}

type taskResponse struct {
	ID        string       `json:"id"`
	Status    task.Status  `json:"status"`
	Result    *task.Result `json:"result,omitempty"`
	Error     string       `json:"error,omitempty"`
	CreatedAt time.Time    `json:"created_at"`
	UpdatedAt time.Time    `json:"updated_at"`
}

type errorResponse struct {
	Error string `json:"error"`
}



func (h *Handler) createTask(w http.ResponseWriter, r *http.Request) {
	if ct := r.Header.Get("Content-Type"); ct != "" {
		mt, _, err := mime.ParseMediaType(ct)
		if err != nil || mt != "application/json" {
			writeError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
			return
		}
	}

	var req createRequest
	if status, msg := decodeJSON(w, r, &req); status != 0 {
		writeError(w, status, msg)
		return
	}

	t, err := task.New(req.Text)
	if err != nil {
		if errors.Is(err, task.ErrEmptyText) || errors.Is(err, task.ErrTextLong) {
			writeError(w, http.StatusUnprocessableEntity, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, "could not create task")
		return
	}

	if err := h.store.Add(t); err != nil {
		writeError(w, http.StatusInternalServerError, "could not store task")
		return
	}


	if err := h.pool.Submit(r.Context(), t.ID); err != nil {
		h.store.Delete(t.ID) 
		switch {
		case errors.Is(err, pool.ErrQueueFull):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "task queue is full, try again later")
		case errors.Is(err, pool.ErrClosed):
			writeError(w, http.StatusServiceUnavailable, "server is shutting down, not accepting new tasks")
		default: 
			writeError(w, http.StatusServiceUnavailable, "request was canceled before the task was queued")
		}
		return
	}

	w.Header().Set("Location", "/tasks/"+t.ID)
	writeJSON(w, http.StatusAccepted, createResponse{ID: t.ID, Status: t.Status})
}

func (h *Handler) getTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	t, err := h.store.Get(id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "task not found")
			return
		}
		writeError(w, http.StatusInternalServerError, "could not read task")
		return
	}
	writeJSON(w, http.StatusOK, taskResponse{
		ID:        t.ID,
		Status:    t.Status,
		Result:    t.Result,
		Error:     t.Error,
		CreatedAt: t.CreatedAt,
		UpdatedAt: t.UpdatedAt,
	})
}


func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) (int, string) {
	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		switch {
		case errors.As(err, &maxErr):
			return http.StatusRequestEntityTooLarge, "request body is too large"
		case errors.Is(err, io.EOF):
			return http.StatusBadRequest, "request body must not be empty"
		default:
			return http.StatusBadRequest, "malformed JSON: " + err.Error()
		}
	}

	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return http.StatusRequestEntityTooLarge, "request body is too large"
		}
		return http.StatusBadRequest, "malformed JSON: unexpected data after the JSON object"
	}
	return 0, ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}
