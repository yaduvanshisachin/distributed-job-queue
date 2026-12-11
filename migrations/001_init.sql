-- Phase 1 schema. Columns for later phases (run_at, lease_*, priority) are
-- created now so we don't need a migration for every phase.

CREATE TABLE jobs (
    id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    queue            text        NOT NULL DEFAULT 'default',
    type             text        NOT NULL,
    payload          jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status           text        NOT NULL
                     CHECK (status IN ('SCHEDULED','QUEUED','RUNNING','SUCCEEDED','RETRYING','DEAD','CANCELLED')),
    priority         integer     NOT NULL DEFAULT 0,
    attempt          integer     NOT NULL DEFAULT 0,
    max_attempts     integer     NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    run_at           timestamptz NOT NULL DEFAULT now(),
    idempotency_key  text,
    locked_by        text,
    lease_expires_at timestamptz,
    last_error       text,
    result           jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    started_at       timestamptz,
    finished_at      timestamptz
);

-- Duplicate *submission* guard: same key => same job.
CREATE UNIQUE INDEX jobs_idempotency_key_uniq ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX jobs_status_run_at_idx ON jobs (status, run_at);
CREATE INDEX jobs_queue_status_idx  ON jobs (queue, status);
CREATE INDEX jobs_running_lease_idx ON jobs (lease_expires_at) WHERE status = 'RUNNING';

-- Append-only audit log of every state transition.
CREATE TABLE job_events (
    id          bigserial   PRIMARY KEY,
    job_id      uuid        NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    from_status text,
    to_status   text        NOT NULL,
    attempt     integer     NOT NULL DEFAULT 0,
    worker_id   text,
    error       text,
    at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX job_events_job_id_idx ON job_events (job_id, id);
