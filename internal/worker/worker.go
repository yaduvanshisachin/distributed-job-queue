// Package worker pulls jobs from Redis, claims them in Postgres and runs handlers.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"jobqueue/internal/job"
	"jobqueue/internal/queue"
	"jobqueue/internal/store"
)

type Config struct {
	ID              string
	Queues          []string
	Concurrency     int
	Lease           time.Duration
	PollTimeout     time.Duration // how long one blocking pop waits, min 1s (also bounds shutdown latency)
	ShutdownTimeout time.Duration // grace period for in-flight jobs on shutdown
}

type Worker struct {
	cfg      Config
	store    *store.Store
	q        *queue.Queue
	reg      *Registry
	log      *slog.Logger
	sem      chan struct{} // bounds in-flight jobs: backpressure
	inflight sync.WaitGroup
}

func New(cfg Config, s *store.Store, q *queue.Queue, reg *Registry, log *slog.Logger) *Worker {
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 1
	}
	if cfg.PollTimeout <= 0 {
		cfg.PollTimeout = 2 * time.Second
	}
	if cfg.PollTimeout < time.Second {
		cfg.PollTimeout = time.Second // Redis BLMOVE has 1s granularity in go-redis
	}
	if cfg.Lease <= 0 {
		cfg.Lease = time.Minute
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	return &Worker{
		cfg: cfg, store: s, q: q, reg: reg,
		log: log.With("worker", cfg.ID),
		sem: make(chan struct{}, cfg.Concurrency),
	}
}

// Run blocks until ctx is cancelled, then drains in-flight jobs.
func (w *Worker) Run(ctx context.Context) error {
	w.log.Info("worker started", "queues", w.cfg.Queues, "concurrency", w.cfg.Concurrency)

	// Handlers run under jobCtx, not ctx, so a shutdown signal lets them finish
	// instead of aborting them. jobCtx is only cancelled after the grace period.
	jobCtx, cancelJobs := context.WithCancel(context.Background())
	defer cancelJobs()

	var fetchers sync.WaitGroup
	for _, qn := range w.cfg.Queues {
		fetchers.Add(1)
		go func(qn string) {
			defer fetchers.Done()
			w.fetchLoop(ctx, jobCtx, qn)
		}(qn)
	}

	<-ctx.Done()
	w.log.Info("shutdown requested, draining in-flight jobs")
	fetchers.Wait()

	done := make(chan struct{})
	go func() { w.inflight.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.cfg.ShutdownTimeout):
		w.log.Warn("grace period elapsed, cancelling running jobs")
		cancelJobs()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			w.log.Error("some handlers ignored cancellation")
		}
	}
	w.log.Info("worker stopped")
	return nil
}

// fetchLoop takes a concurrency slot *before* popping, so a busy worker never
// pulls more work than it can run.
func (w *Worker) fetchLoop(ctx, jobCtx context.Context, qn string) {
	for ctx.Err() == nil {
		select {
		case w.sem <- struct{}{}:
		case <-ctx.Done():
			return
		}

		// Deliberately not ctx: cancelling a BLMOVE mid-flight could move an ID
		// into our processing list and lose the reply. The short poll timeout
		// already bounds how long shutdown waits.
		id, err := w.q.Dequeue(context.Background(), qn, w.cfg.ID, w.cfg.PollTimeout)
		if err != nil {
			<-w.sem
			if !errors.Is(err, queue.ErrEmpty) {
				w.log.Error("dequeue failed", "queue", qn, "err", err)
				sleep(ctx, time.Second)
			}
			continue
		}

		w.inflight.Add(1)
		go func() {
			defer w.inflight.Done()
			defer func() { <-w.sem }()
			w.process(jobCtx, qn, id)
		}()
	}
}

func (w *Worker) process(ctx context.Context, qn, id string) {
	bg := context.Background()

	j, err := w.store.Claim(bg, id, w.cfg.ID, w.cfg.Lease)
	switch {
	case errors.Is(err, store.ErrNotClaimable):
		// Duplicate delivery, already finished, or cancelled. Postgres said no.
		w.log.Info("skipping delivery, job not claimable", "job", id)
		w.ack(id)
		return
	case err != nil:
		w.log.Error("claim failed, returning job to queue", "job", id, "err", err)
		sleep(ctx, time.Second)
		w.requeue(qn, id)
		return
	}

	log := w.log.With("job", j.ID, "type", j.Type, "attempt", j.Attempt)
	log.Info("job started")
	start := time.Now()

	result, herr := w.run(ctx, j)

	if herr == nil {
		err := retry(3, func() error {
			return w.store.Complete(bg, j.ID, j.Attempt, w.cfg.ID, result)
		}, store.ErrStaleAttempt)
		switch {
		case errors.Is(err, store.ErrStaleAttempt):
			log.Warn("lost ownership of job, discarding result")
		case err != nil:
			// Job stays RUNNING; the phase-2 reaper requeues it when the lease expires.
			log.Error("could not record success", "err", err)
		default:
			log.Info("job succeeded", "took", time.Since(start))
		}
		w.ack(id)
		return
	}

	var newStatus job.Status
	err = retry(3, func() (e error) {
		newStatus, e = w.store.Fail(bg, j.ID, j.Attempt, w.cfg.ID, herr.Error())
		return e
	}, store.ErrStaleAttempt)
	switch {
	case errors.Is(err, store.ErrStaleAttempt):
		log.Warn("lost ownership of job, discarding failure")
	case err != nil:
		log.Error("could not record failure", "err", err)
	case newStatus == job.StatusQueued:
		log.Warn("job failed, retrying", "err", herr, "took", time.Since(start))
		if err := w.q.Enqueue(bg, qn, j.ID); err != nil {
			// Row is QUEUED in Postgres; phase-2 reconciler re-enqueues orphans.
			log.Error("could not re-enqueue job", "err", err)
		}
	default:
		log.Error("job failed permanently, moved to DEAD", "err", herr, "took", time.Since(start))
	}
	w.ack(id)
}

// run executes the handler, converting panics into ordinary failures.
func (w *Worker) run(ctx context.Context, j *job.Job) (result json.RawMessage, err error) {
	h, ok := w.reg.Get(j.Type)
	if !ok {
		return nil, fmt.Errorf("no handler registered for job type %q", j.Type)
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return h(ctx, j)
}

func (w *Worker) ack(id string) {
	if err := w.q.Ack(context.Background(), w.cfg.ID, id); err != nil {
		w.log.Error("ack failed", "job", id, "err", err)
	}
}

// requeue puts the ID back on the ready list, then acks. Push first so a crash
// in between yields a duplicate (harmless) rather than a loss.
func (w *Worker) requeue(qn, id string) {
	if err := w.q.Enqueue(context.Background(), qn, id); err != nil {
		w.log.Error("requeue failed", "job", id, "err", err)
		return
	}
	w.ack(id)
}

// retry runs fn up to n times with a short backoff, stopping early on a permanent error.
func retry(n int, fn func() error, permanent ...error) error {
	var err error
	for i := 0; i < n; i++ {
		if err = fn(); err == nil {
			return nil
		}
		for _, p := range permanent {
			if errors.Is(err, p) {
				return err
			}
		}
		time.Sleep(time.Duration(i+1) * 200 * time.Millisecond)
	}
	return err
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}
