// Package store is the Postgres-backed source of truth for jobs.
//
// Every state change is a single SQL statement guarded by a WHERE clause on
// the expected current state (and, for worker-driven changes, on the attempt
// number and lock owner). That guard is the fencing mechanism that stops a
// stale worker from overwriting the outcome of a newer attempt.
package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"jobqueue/internal/job"
)

var (
	ErrNotFound     = errors.New("job not found")
	ErrNotClaimable = errors.New("job is not claimable")
	ErrStaleAttempt = errors.New("stale attempt: job is no longer owned by this worker/attempt")
	ErrNotCancelled = errors.New("job cannot be cancelled in its current state")
)

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Migrate applies *.sql files from fsys in lexical order, once each.
// An advisory lock makes it safe to call from several processes at startup.
func (s *Store) Migrate(ctx context.Context, fsys fs.FS) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(727274)`); err != nil {
		return err
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(727274)`) //nolint:errcheck

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}

	files, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(files)

	for _, f := range files {
		var applied bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version=$1)`, f).Scan(&applied); err != nil {
			return err
		}
		if applied {
			continue
		}
		sqlText, err := fs.ReadFile(fsys, f)
		if err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sqlText)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migration %s: %w", f, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ($1)`, f); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

const jobCols = `id::text, queue, type, payload, status, priority, attempt, max_attempts, run_at,
	idempotency_key, locked_by, lease_expires_at, last_error, result,
	created_at, updated_at, started_at, finished_at`

func scanJob(row pgx.Row) (*job.Job, error) {
	var j job.Job
	var status string
	err := row.Scan(&j.ID, &j.Queue, &j.Type, &j.Payload, &status, &j.Priority, &j.Attempt,
		&j.MaxAttempts, &j.RunAt, &j.IdempotencyKey, &j.LockedBy, &j.LeaseExpiresAt,
		&j.LastError, &j.Result, &j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.FinishedAt)
	if err != nil {
		return nil, err
	}
	j.Status = job.Status(status)
	return &j, nil
}

// assertTransition keeps the hard-coded SQL in this file honest: if someone
// edits the state machine and forgets a query, we fail loudly in tests.
func assertTransition(from, to job.Status) {
	if !job.CanTransition(from, to) {
		panic(fmt.Sprintf("illegal job transition %s -> %s", from, to))
	}
}

func isInvalidUUID(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "22P02"
}

// InsertJob creates a QUEUED job. If an idempotency key is supplied and a job
// with that key already exists, the existing job is returned with created=false.
func (s *Store) InsertJob(ctx context.Context, n job.NewJob) (j *job.Job, created bool, err error) {
	payload := string(n.Payload)
	if payload == "" {
		payload = "{}"
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	row := tx.QueryRow(ctx, `
		INSERT INTO jobs (queue, type, payload, status, priority, max_attempts, idempotency_key)
		VALUES ($1, $2, $3, 'QUEUED', $4, $5, $6)
		ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING `+jobCols,
		n.Queue, n.Type, payload, n.Priority, n.MaxAttempts, n.IdempotencyKey)
	j, err = scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		_ = tx.Rollback(ctx)
		existing, gerr := scanJob(s.pool.QueryRow(ctx,
			`SELECT `+jobCols+` FROM jobs WHERE idempotency_key=$1`, *n.IdempotencyKey))
		if gerr != nil {
			return nil, false, gerr
		}
		return existing, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO job_events (job_id, from_status, to_status, attempt) VALUES ($1, NULL, 'QUEUED', 0)`, j.ID); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}
	return j, true, nil
}

func (s *Store) GetJob(ctx context.Context, id string) (*job.Job, error) {
	j, err := scanJob(s.pool.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id=$1`, id))
	if errors.Is(err, pgx.ErrNoRows) || (err != nil && isInvalidUUID(err)) {
		return nil, ErrNotFound
	}
	return j, err
}

type ListFilter struct {
	Status string
	Queue  string
	Limit  int
}

func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func (s *Store) ListJobs(ctx context.Context, f ListFilter) ([]*job.Job, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+jobCols+` FROM jobs
		WHERE ($1::text IS NULL OR status = $1) AND ($2::text IS NULL OR queue = $2)
		ORDER BY created_at DESC, id LIMIT $3`,
		nilIfEmpty(f.Status), nilIfEmpty(f.Queue), f.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*job.Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func (s *Store) GetEvents(ctx context.Context, jobID string) ([]job.Event, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, job_id::text, from_status, to_status, attempt, worker_id, error, at
		FROM job_events WHERE job_id=$1 ORDER BY id`, jobID)
	if err != nil {
		if isInvalidUUID(err) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	defer rows.Close()
	out := []job.Event{}
	for rows.Next() {
		var e job.Event
		if err := rows.Scan(&e.ID, &e.JobID, &e.FromStatus, &e.ToStatus, &e.Attempt, &e.WorkerID, &e.Error, &e.At); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// QueueStats returns job counts grouped by queue and status.
func (s *Store) QueueStats(ctx context.Context) (map[string]map[string]int64, error) {
	rows, err := s.pool.Query(ctx, `SELECT queue, status, count(*) FROM jobs GROUP BY queue, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]int64{}
	for rows.Next() {
		var q, st string
		var n int64
		if err := rows.Scan(&q, &st, &n); err != nil {
			return nil, err
		}
		if out[q] == nil {
			out[q] = map[string]int64{}
		}
		out[q][st] = n
	}
	return out, rows.Err()
}

// Claim atomically moves QUEUED -> RUNNING, bumps the attempt counter and
// takes a lease. Only one caller can win for a given attempt, which is what
// makes duplicate deliveries from Redis harmless.
func (s *Store) Claim(ctx context.Context, id, workerID string, lease time.Duration) (*job.Job, error) {
	assertTransition(job.StatusQueued, job.StatusRunning)
	j, err := scanJob(s.pool.QueryRow(ctx, `
		WITH upd AS (
			UPDATE jobs SET status='RUNNING', attempt=attempt+1, locked_by=$2,
				lease_expires_at = now() + make_interval(secs => $3),
				started_at = COALESCE(started_at, now()), updated_at = now()
			WHERE id=$1 AND status='QUEUED' AND run_at <= now()
			RETURNING `+jobCols+`
		), ev AS (
			INSERT INTO job_events (job_id, from_status, to_status, attempt, worker_id)
			SELECT id::uuid, 'QUEUED', 'RUNNING', attempt, $2 FROM upd
		)
		SELECT `+jobCols+` FROM upd`, id, workerID, lease.Seconds()))
	if errors.Is(err, pgx.ErrNoRows) || (err != nil && isInvalidUUID(err)) {
		return nil, ErrNotClaimable
	}
	return j, err
}

// Complete marks the job SUCCEEDED, but only if this exact worker/attempt still owns it.
func (s *Store) Complete(ctx context.Context, id string, attempt int, workerID string, result []byte) error {
	assertTransition(job.StatusRunning, job.StatusSucceeded)
	var res any
	if len(result) > 0 {
		res = string(result)
	}
	tag, err := s.pool.Exec(ctx, `
		WITH upd AS (
			UPDATE jobs SET status='SUCCEEDED', result=$4, locked_by=NULL, lease_expires_at=NULL,
				finished_at=now(), updated_at=now()
			WHERE id=$1 AND status='RUNNING' AND attempt=$2 AND locked_by=$3
			RETURNING id, attempt
		)
		INSERT INTO job_events (job_id, from_status, to_status, attempt, worker_id)
		SELECT id, 'RUNNING', 'SUCCEEDED', attempt, $3 FROM upd`, id, attempt, workerID, res)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleAttempt
	}
	return nil
}

// Fail records a failed attempt. In phase 1 a job with attempts left goes
// straight back to QUEUED (immediate retry); otherwise it becomes DEAD.
// Phase 2 replaces the immediate retry with RETRYING + exponential backoff.
// It returns the new status so the caller knows whether to re-enqueue.
func (s *Store) Fail(ctx context.Context, id string, attempt int, workerID, errMsg string) (job.Status, error) {
	assertTransition(job.StatusRunning, job.StatusQueued)
	assertTransition(job.StatusRunning, job.StatusDead)
	var status string
	err := s.pool.QueryRow(ctx, `
		WITH upd AS (
			UPDATE jobs SET
				status = CASE WHEN attempt < max_attempts THEN 'QUEUED' ELSE 'DEAD' END,
				last_error=$4, locked_by=NULL, lease_expires_at=NULL, updated_at=now(),
				finished_at = CASE WHEN attempt < max_attempts THEN NULL ELSE now() END
			WHERE id=$1 AND status='RUNNING' AND attempt=$2 AND locked_by=$3
			RETURNING id, attempt, status
		), ev AS (
			INSERT INTO job_events (job_id, from_status, to_status, attempt, worker_id, error)
			SELECT id, 'RUNNING', status, attempt, $3, $4 FROM upd
		)
		SELECT status FROM upd`, id, attempt, workerID, errMsg).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrStaleAttempt
	}
	if err != nil {
		return "", err
	}
	return job.Status(status), nil
}

// Cancel moves a not-yet-running job to CANCELLED.
func (s *Store) Cancel(ctx context.Context, id string) (*job.Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var cur string
	var attempt int
	err = tx.QueryRow(ctx, `SELECT status, attempt FROM jobs WHERE id=$1 FOR UPDATE`, id).Scan(&cur, &attempt)
	if errors.Is(err, pgx.ErrNoRows) || (err != nil && isInvalidUUID(err)) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if !job.CanTransition(job.Status(cur), job.StatusCancelled) {
		return nil, ErrNotCancelled
	}
	j, err := scanJob(tx.QueryRow(ctx, `
		UPDATE jobs SET status='CANCELLED', finished_at=now(), updated_at=now()
		WHERE id=$1 RETURNING `+jobCols, id))
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO job_events (job_id, from_status, to_status, attempt) VALUES ($1, $2, 'CANCELLED', $3)`,
		id, cur, attempt); err != nil {
		return nil, err
	}
	return j, tx.Commit(ctx)
}
