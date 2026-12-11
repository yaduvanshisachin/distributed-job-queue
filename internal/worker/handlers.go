package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jobqueue/internal/job"
)

// RegisterDemoHandlers adds a few handlers that are handy for trying the system out.
//
//	echo   {"any": "json"}        -> returns the payload
//	sleep  {"seconds": 3}         -> sleeps, honouring cancellation
//	fail   {}                     -> always fails
//	flaky  {"fail_times": 2}      -> fails the first N attempts, then succeeds
func RegisterDemoHandlers(r *Registry) {
	r.Register("echo", func(ctx context.Context, j *job.Job) (json.RawMessage, error) {
		return j.Payload, nil
	})

	r.Register("sleep", func(ctx context.Context, j *job.Job) (json.RawMessage, error) {
		var p struct {
			Seconds float64 `json:"seconds"`
		}
		if err := json.Unmarshal(j.Payload, &p); err != nil {
			return nil, err
		}
		select {
		case <-time.After(time.Duration(p.Seconds * float64(time.Second))):
			return json.RawMessage(`{"slept":true}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})

	r.Register("fail", func(ctx context.Context, j *job.Job) (json.RawMessage, error) {
		return nil, errors.New("this job always fails")
	})

	r.Register("flaky", func(ctx context.Context, j *job.Job) (json.RawMessage, error) {
		var p struct {
			FailTimes int `json:"fail_times"`
		}
		if err := json.Unmarshal(j.Payload, &p); err != nil {
			return nil, err
		}
		if j.Attempt <= p.FailTimes {
			return nil, fmt.Errorf("simulated failure on attempt %d", j.Attempt)
		}
		return json.RawMessage(fmt.Sprintf(`{"succeeded_on_attempt":%d}`, j.Attempt)), nil
	})
}
