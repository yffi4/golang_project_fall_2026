// Package api exposes the task service over HTTP using only net/http.
//
// Handlers never process a task themselves: POST /tasks validates and stores
// the task, hands its ID to the worker pool and returns 202 right away.
// Workers run under the pool's own context, never under the request's, so a
// client disconnecting cannot cancel a task that was already accepted.
package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"sis/internal/analyzer"
	"sis/internal/pool"
	"sis/internal/task"
)

// maxBodyBytes caps the size of a POST /tasks body (logs can be large, but not unbounded).
const maxBodyBytes = 1 << 20

// Server wires the HTTP routes to a task service and a worker pool.
type Server struct {
	svc  *task.Service
	pool *pool.Pool
	mux  *http.ServeMux
}

// New builds the HTTP handler for svc and p.
func New(svc *task.Service, p *pool.Pool) *Server {
	s := &Server{svc: svc, pool: p, mux: http.NewServeMux()}
	s.mux.HandleFunc("POST /tasks", s.createTask)
	s.mux.HandleFunc("GET /tasks/{id}", s.getTask)
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

type createRequest struct {
	Input string `json:"input"`
}

type errorResponse struct {
	Error string `json:"error"`
}

type taskResponse struct {
	ID     string          `json:"id"`
	Status task.Status     `json:"status"`
	Result *resultResponse `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

type resultResponse struct {
	TotalLines     int                    `json:"total_lines"`
	ValidEntries   int                    `json:"valid_entries"`
	MalformedLines int                    `json:"malformed_lines"`
	LevelCounts    map[analyzer.Level]int `json:"level_counts"`
	FirstEntry     time.Time              `json:"first_entry"`
	LastEntry      time.Time              `json:"last_entry"`
	TimeSpan       string                 `json:"time_span"`
	ErrorRate      float64                `json:"error_rate"`
	TopErrors      []topError             `json:"top_errors"`
}

type topError struct {
	Message string `json:"message"`
	Count   int    `json:"count"`
}

func toResponse(t task.Task) taskResponse {
	resp := taskResponse{ID: t.ID, Status: t.Status, Error: t.Error}
	if r := t.Result; r != nil {
		rr := &resultResponse{
			TotalLines:     r.TotalLines,
			ValidEntries:   r.ValidEntries,
			MalformedLines: r.MalformedLines,
			LevelCounts:    r.LevelCounts,
			FirstEntry:     r.FirstEntry,
			LastEntry:      r.LastEntry,
			TimeSpan:       r.TimeSpan.String(),
			ErrorRate:      r.ErrorRate,
			TopErrors:      make([]topError, 0, len(r.TopErrors)),
		}
		for _, e := range r.TopErrors {
			rr.TopErrors = append(rr.TopErrors, topError{Message: e.Message, Count: e.Count})
		}
		resp.Result = rr
	}
	return resp
}

func (s *Server) createTask(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req createRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "malformed JSON: "+err.Error())
		return
	}
	if dec.More() {
		writeError(w, http.StatusBadRequest, "malformed JSON: unexpected data after the JSON object")
		return
	}

	t, err := s.svc.Create(req.Input)
	if err != nil {
		if errors.Is(err, task.ErrInvalidInput) {
			writeError(w, http.StatusUnprocessableEntity, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	// r.Context() only bounds the act of submitting. Once the ID is queued
	// the worker runs under the pool's context, so the request ending
	// (client gone, handler returned) does not cancel the task.
	if err := s.pool.SubmitContext(r.Context(), t.ID); err != nil {
		// The task never reached the pool: remove it so it cannot linger as
		// a Pending task that nothing will ever process.
		_ = s.svc.Delete(t.ID)
		switch {
		case errors.Is(err, pool.ErrQueueFull):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "task queue is full, retry later")
		case errors.Is(err, pool.ErrStopped):
			writeError(w, http.StatusServiceUnavailable, "server is shutting down")
		default: // request context canceled/expired before enqueue
			writeError(w, http.StatusServiceUnavailable, "submission canceled: "+err.Error())
		}
		return
	}

	w.Header().Set("Location", "/tasks/"+t.ID)
	// Report the state we created (pending/"queued"); a worker may already
	// have moved the stored task on, and re-reading would race with it.
	writeJSON(w, http.StatusAccepted, toResponse(t))
}

func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	t, err := s.svc.Get(r.PathValue("id"))
	if err != nil {
		if errors.Is(err, task.ErrNotFound) {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, toResponse(t))
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, errorResponse{Error: msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
