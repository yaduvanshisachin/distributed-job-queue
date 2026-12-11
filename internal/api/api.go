// Package api exposes the HTTP interface for submitting and inspecting jobs.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"jobqueue/internal/job"
	"jobqueue/internal/queue"
	"jobqueue/internal/store"
)

const (
	defaultMaxAttempts = 3
	maxBodyBytes       = 1 << 20 // 1 MiB
)

var queueNameRe = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)

type Server struct {
	store *store.Store
	q     *queue.Queue
	log   *slog.Logger
}

func New(s *store.Store, q *queue.Queue, log *slog.Logger) *Server {
	return &Server{store: s, q: q, log: log}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", s.createJob)
	mux.HandleFunc("GET /v1/jobs", s.listJobs)
	mux.HandleFunc("GET /v1/jobs/{id}", s.getJob)
	mux.HandleFunc("GET /v1/jobs/{id}/events", s.getEvents)
	mux.HandleFunc("POST /v1/jobs/{id}/cancel", s.cancelJob)
	mux.HandleFunc("GET /v1/stats", s.stats)
	mux.HandleFunc("GET /healthz", s.health)
	return s.middleware(mux)
}

type createJobRequest struct {
	Queue          string          `json:"queue"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	IdempotencyKey string          `json:"idempotency_key"`
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req createJobRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}

	if req.Type == "" || len(req.Type) > 200 {
		writeError(w, http.StatusBadRequest, "type is required (max 200 chars)")
		return
	}
	if req.Queue == "" {
		req.Queue = "default"
	}
	if !queueNameRe.MatchString(req.Queue) {
		writeError(w, http.StatusBadRequest, "queue must match "+queueNameRe.String())
		return
	}
	if req.MaxAttempts == 0 {
		req.MaxAttempts = defaultMaxAttempts
	}
	if req.MaxAttempts < 1 || req.MaxAttempts > 100 {
		writeError(w, http.StatusBadRequest, "max_attempts must be between 1 and 100")
		return
	}
	if len(req.Payload) > 0 && !json.Valid(req.Payload) {
		writeError(w, http.StatusBadRequest, "payload must be valid JSON")
		return
	}
	key := req.IdempotencyKey
	if key == "" {
		key = r.Header.Get("Idempotency-Key")
	}
	if len(key) > 255 {
		writeError(w, http.StatusBadRequest, "idempotency key too long (max 255 chars)")
		return
	}
	var keyPtr *string
	if key != "" {
		keyPtr = &key
	}

	j, created, err := s.store.InsertJob(r.Context(), job.NewJob{
		Queue: req.Queue, Type: req.Type, Payload: req.Payload, Priority: req.Priority,
		MaxAttempts: req.MaxAttempts, IdempotencyKey: keyPtr,
	})
	if err != nil {
		s.log.Error("insert job", "err", err)
		writeError(w, http.StatusInternalServerError, "could not create job")
		return
	}
	if !created {
		w.Header().Set("Idempotent-Replayed", "true")
		writeJSON(w, http.StatusOK, j)
		return
	}

	// The job is durable in Postgres at this point. If the push fails, the
	// request still succeeds; the phase-2 reconciler re-enqueues stranded rows.
	if err := s.q.Enqueue(r.Context(), j.Queue, j.ID); err != nil {
		s.log.Error("enqueue failed, job stranded until reconciler runs", "job", j.ID, "err", err)
	}
	writeJSON(w, http.StatusCreated, j)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	j, err := s.store.GetJob(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		s.internal(w, "get job", err)
		return
	}
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) getEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetJob(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "job not found")
			return
		}
		s.internal(w, "get job", err)
		return
	}
	events, err := s.store.GetEvents(r.Context(), id)
	if err != nil {
		s.internal(w, "get events", err)
		return
	}
	writeJSON(w, http.StatusOK, events)
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.ListFilter{Status: q.Get("status"), Queue: q.Get("queue"), Limit: 50}
	if f.Status != "" {
		if _, ok := job.ParseStatus(f.Status); !ok {
			writeError(w, http.StatusBadRequest, "unknown status")
			return
		}
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 200")
			return
		}
		f.Limit = n
	}
	jobs, err := s.store.ListJobs(r.Context(), f)
	if err != nil {
		s.internal(w, "list jobs", err)
		return
	}
	writeJSON(w, http.StatusOK, jobs)
}

func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request) {
	j, err := s.store.Cancel(r.Context(), r.PathValue("id"))
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "job not found")
	case errors.Is(err, store.ErrNotCancelled):
		writeError(w, http.StatusConflict, "job can only be cancelled before it starts running")
	case err != nil:
		s.internal(w, "cancel job", err)
	default:
		writeJSON(w, http.StatusOK, j)
	}
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	byQueue, err := s.store.QueueStats(r.Context())
	if err != nil {
		s.internal(w, "stats", err)
		return
	}
	type queueStats struct {
		ByStatus   map[string]int64 `json:"by_status"`
		RedisDepth int64            `json:"redis_depth"`
	}
	out := map[string]queueStats{}
	for name, counts := range byQueue {
		depth, err := s.q.Depth(r.Context(), name)
		if err != nil {
			s.internal(w, "queue depth", err)
			return
		}
		out[name] = queueStats{ByStatus: counts, RedisDepth: depth}
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": out})
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "postgres unavailable")
		return
	}
	if err := s.q.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "redis unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) internal(w http.ResponseWriter, what string, err error) {
	s.log.Error(what, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Error("panic in handler", "panic", rec, "path", r.URL.Path)
				writeError(w, http.StatusInternalServerError, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
		s.log.Debug("request", "method", r.Method, "path", r.URL.Path, "took", time.Since(start))
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
