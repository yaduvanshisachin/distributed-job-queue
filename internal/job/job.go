// Package job defines the job model and its state machine.
package job

import (
	"encoding/json"
	"time"
)

type Status string

const (
	StatusScheduled Status = "SCHEDULED" // waiting for run_at (phase 3)
	StatusQueued    Status = "QUEUED"    // ready to be picked up by a worker
	StatusRunning   Status = "RUNNING"   // claimed by a worker (has a lease)
	StatusSucceeded Status = "SUCCEEDED"
	StatusRetrying  Status = "RETRYING" // waiting for backoff to elapse (phase 2)
	StatusDead      Status = "DEAD"     // exhausted retries: the DLQ
	StatusCancelled Status = "CANCELLED"
)

var AllStatuses = []Status{
	StatusScheduled, StatusQueued, StatusRunning, StatusSucceeded,
	StatusRetrying, StatusDead, StatusCancelled,
}

// transitions is the single source of truth for legal state changes.
var transitions = map[Status][]Status{
	StatusScheduled: {StatusQueued, StatusCancelled},
	StatusQueued:    {StatusRunning, StatusCancelled},
	// RUNNING -> QUEUED is an immediate retry (phase 1) and, later, lease-expiry recovery.
	StatusRunning:  {StatusSucceeded, StatusQueued, StatusRetrying, StatusDead},
	StatusRetrying: {StatusQueued, StatusCancelled, StatusDead},
	StatusDead:     {StatusQueued}, // manual replay from the DLQ (phase 2)
}

func CanTransition(from, to Status) bool {
	for _, t := range transitions[from] {
		if t == to {
			return true
		}
	}
	return false
}

func (s Status) IsTerminal() bool {
	return s == StatusSucceeded || s == StatusDead || s == StatusCancelled
}

func ParseStatus(s string) (Status, bool) {
	for _, st := range AllStatuses {
		if string(st) == s {
			return st, true
		}
	}
	return "", false
}

type Job struct {
	ID             string          `json:"id"`
	Queue          string          `json:"queue"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	Priority       int             `json:"priority"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	RunAt          time.Time       `json:"run_at"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	LockedBy       *string         `json:"locked_by,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	Result         json.RawMessage `json:"result,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
}

type NewJob struct {
	Queue          string
	Type           string
	Payload        json.RawMessage
	Priority       int
	MaxAttempts    int
	IdempotencyKey *string
}

// Event is one row of the append-only transition log.
type Event struct {
	ID         int64     `json:"id"`
	JobID      string    `json:"job_id"`
	FromStatus *string   `json:"from_status"`
	ToStatus   string    `json:"to_status"`
	Attempt    int       `json:"attempt"`
	WorkerID   *string   `json:"worker_id,omitempty"`
	Error      *string   `json:"error,omitempty"`
	At         time.Time `json:"at"`
}
