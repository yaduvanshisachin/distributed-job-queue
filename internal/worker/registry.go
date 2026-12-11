package worker

import (
	"context"
	"encoding/json"
	"sync"

	"jobqueue/internal/job"
)

// Handler executes one attempt of a job. Returning an error fails the attempt.
// Handlers should be idempotent: delivery is at-least-once.
type Handler func(ctx context.Context, j *job.Job) (json.RawMessage, error)

type Registry struct {
	mu sync.RWMutex
	m  map[string]Handler
}

func NewRegistry() *Registry { return &Registry{m: map[string]Handler{}} }

func (r *Registry) Register(jobType string, h Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[jobType] = h
}

func (r *Registry) Get(jobType string) (Handler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.m[jobType]
	return h, ok
}
