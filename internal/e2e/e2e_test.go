// End-to-end tests: real Postgres, real Redis, the HTTP API and live workers.
//
//	TEST_DATABASE_URL=postgres://... TEST_REDIS_ADDR=localhost:6379 go test ./internal/e2e/ -v
package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jobqueue/internal/api"
	"jobqueue/internal/job"
	"jobqueue/internal/queue"
	"jobqueue/internal/store"
	"jobqueue/internal/worker"
	"jobqueue/migrations"
)

type env struct {
	t     *testing.T
	st    *store.Store
	q     *queue.Queue
	srv   *httptest.Server
	log   *slog.Logger
	qname string // unique queue per test so tests don't see each other's jobs
}

func setup(t *testing.T) *env {
	t.Helper()
	dsn, addr := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set TEST_DATABASE_URL and TEST_REDIS_ADDR to run e2e tests")
	}
	ctx := context.Background()
	st, err := store.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Migrate(ctx, migrations.FS); err != nil {
		t.Fatal(err)
	}
	q := queue.New(addr, "", 0)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := httptest.NewServer(api.New(st, q, log).Handler())
	t.Cleanup(func() { srv.Close(); q.Close(); st.Close() })
	return &env{t: t, st: st, q: q, srv: srv, log: log, qname: "t-" + randHex(4)}
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// startWorker runs a worker until the test ends and returns a stop func.
func (e *env) startWorker(reg *worker.Registry, concurrency int) (stop func()) {
	w := worker.New(worker.Config{
		ID: "w-" + randHex(3), Queues: []string{e.qname}, Concurrency: concurrency,
		Lease: time.Minute, PollTimeout: time.Second, ShutdownTimeout: 5 * time.Second,
	}, e.st, e.q, reg, e.log)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = w.Run(ctx) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); wg.Wait() }) }
	e.t.Cleanup(stop)
	return stop
}

func (e *env) submit(body map[string]any) (*job.Job, int) {
	e.t.Helper()
	if _, ok := body["queue"]; !ok {
		body["queue"] = e.qname
	}
	b, _ := json.Marshal(body)
	resp, err := http.Post(e.srv.URL+"/v1/jobs", "application/json", bytes.NewReader(b))
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var j job.Job
	if err := json.NewDecoder(resp.Body).Decode(&j); err != nil {
		e.t.Fatal(err)
	}
	return &j, resp.StatusCode
}

func (e *env) waitStatus(id string, want job.Status) *job.Job {
	e.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		j, err := e.st.GetJob(context.Background(), id)
		if err != nil {
			e.t.Fatal(err)
		}
		if j.Status == want {
			return j
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("job %s: want %s, still %s", id, want, j.Status)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (e *env) transitions(id string) []string {
	e.t.Helper()
	evs, err := e.st.GetEvents(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	out := make([]string, len(evs))
	for i, ev := range evs {
		from := "-"
		if ev.FromStatus != nil {
			from = *ev.FromStatus
		}
		out[i] = from + ">" + ev.ToStatus
	}
	return out
}

func demoRegistry() *worker.Registry {
	r := worker.NewRegistry()
	worker.RegisterDemoHandlers(r)
	return r
}

func eq(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestSubmitRunAndTrackStatus(t *testing.T) {
	e := setup(t)
	e.startWorker(demoRegistry(), 2)

	j, code := e.submit(map[string]any{"type": "echo", "payload": map[string]any{"hello": "world"}})
	if code != http.StatusCreated || j.Status != job.StatusQueued {
		t.Fatalf("got %d / %s", code, j.Status)
	}
	done := e.waitStatus(j.ID, job.StatusSucceeded)
	if done.Attempt != 1 || string(done.Result) != `{"hello": "world"}` {
		t.Fatalf("attempt=%d result=%s", done.Attempt, done.Result)
	}
	if got := e.transitions(j.ID); !eq(got, []string{"->QUEUED", "QUEUED>RUNNING", "RUNNING>SUCCEEDED"}) {
		t.Fatalf("transitions: %v", got)
	}
}

func TestRetriesThenDead(t *testing.T) {
	e := setup(t)
	e.startWorker(demoRegistry(), 1)

	j, _ := e.submit(map[string]any{"type": "fail", "max_attempts": 3})
	dead := e.waitStatus(j.ID, job.StatusDead)
	if dead.Attempt != 3 || dead.LastError == nil {
		t.Fatalf("attempt=%d lastErr=%v", dead.Attempt, dead.LastError)
	}
	if got := len(e.transitions(j.ID)); got != 1+3*2 { // created + 3x(claim, fail)
		t.Fatalf("expected 7 events, got %d: %v", got, e.transitions(j.ID))
	}
}

func TestFlakyJobEventuallySucceeds(t *testing.T) {
	e := setup(t)
	e.startWorker(demoRegistry(), 1)
	j, _ := e.submit(map[string]any{"type": "flaky", "payload": map[string]any{"fail_times": 2}, "max_attempts": 5})
	done := e.waitStatus(j.ID, job.StatusSucceeded)
	if done.Attempt != 3 {
		t.Fatalf("want success on attempt 3, got %d", done.Attempt)
	}
}

func TestIdempotentSubmission(t *testing.T) {
	e := setup(t)
	key := "key-" + randHex(6)
	a, codeA := e.submit(map[string]any{"type": "echo", "idempotency_key": key})
	b, codeB := e.submit(map[string]any{"type": "echo", "idempotency_key": key})
	if codeA != http.StatusCreated || codeB != http.StatusOK || a.ID != b.ID {
		t.Fatalf("codes %d/%d ids %s/%s", codeA, codeB, a.ID, b.ID)
	}
	depth, _ := e.q.Depth(context.Background(), e.qname)
	if depth != 1 {
		t.Fatalf("job should be enqueued once, depth=%d", depth)
	}
}

func TestDuplicateDeliveryRunsOnce(t *testing.T) {
	e := setup(t)
	var runs atomic.Int32
	reg := worker.NewRegistry()
	reg.Register("count", func(ctx context.Context, j *job.Job) (json.RawMessage, error) {
		runs.Add(1)
		time.Sleep(100 * time.Millisecond)
		return nil, nil
	})
	j, _ := e.submit(map[string]any{"type": "count"})
	// Simulate Redis delivering the same ID several more times.
	for i := 0; i < 4; i++ {
		if err := e.q.Enqueue(context.Background(), e.qname, j.ID); err != nil {
			t.Fatal(err)
		}
	}
	e.startWorker(reg, 5)
	e.waitStatus(j.ID, job.StatusSucceeded)
	time.Sleep(500 * time.Millisecond) // let the duplicate deliveries drain
	if runs.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", runs.Load())
	}
}

func TestFencingRejectsStaleWorker(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	j, _ := e.submit(map[string]any{"type": "echo", "max_attempts": 3})

	// Worker A claims attempt 1, then "hangs". Pretend its lease expired and the job
	// was failed back to QUEUED and claimed by worker B as attempt 2.
	a, err := e.st.Claim(ctx, j.ID, "worker-A", time.Minute)
	if err != nil || a.Attempt != 1 {
		t.Fatalf("claim A: %v %+v", err, a)
	}
	if _, err := e.st.Fail(ctx, j.ID, 1, "worker-A", "lease expired"); err != nil {
		t.Fatal(err)
	}
	b, err := e.st.Claim(ctx, j.ID, "worker-B", time.Minute)
	if err != nil || b.Attempt != 2 {
		t.Fatalf("claim B: %v %+v", err, b)
	}

	// Worker A wakes up and tries to report success for its stale attempt.
	if err := e.st.Complete(ctx, j.ID, 1, "worker-A", []byte(`{}`)); !errors.Is(err, store.ErrStaleAttempt) {
		t.Fatalf("stale complete should be rejected, got %v", err)
	}
	if err := e.st.Complete(ctx, j.ID, 2, "worker-B", []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("current owner should succeed: %v", err)
	}
	// Nobody can claim a finished job.
	if _, err := e.st.Claim(ctx, j.ID, "worker-C", time.Minute); !errors.Is(err, store.ErrNotClaimable) {
		t.Fatalf("want ErrNotClaimable, got %v", err)
	}
}

func TestCancelBeforeRun(t *testing.T) {
	e := setup(t)
	j, _ := e.submit(map[string]any{"type": "echo"})
	resp, err := http.Post(e.srv.URL+"/v1/jobs/"+j.ID+"/cancel", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("cancel: %v %v", err, resp)
	}
	e.startWorker(demoRegistry(), 1)
	time.Sleep(600 * time.Millisecond)
	got, _ := e.st.GetJob(context.Background(), j.ID)
	if got.Status != job.StatusCancelled || got.Attempt != 0 {
		t.Fatalf("status=%s attempt=%d", got.Status, got.Attempt)
	}
	if d, _ := e.q.Depth(context.Background(), e.qname); d != 0 {
		t.Fatalf("redis depth should drain to 0, got %d", d)
	}
	// Cancelling a finished job is a conflict.
	j2, _ := e.submit(map[string]any{"type": "echo"})
	e.waitStatus(j2.ID, job.StatusSucceeded)
	resp, _ = http.Post(e.srv.URL+"/v1/jobs/"+j2.ID+"/cancel", "application/json", nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("want 409, got %d", resp.StatusCode)
	}
}

func TestManyJobsAcrossMultipleWorkersRunExactlyOnce(t *testing.T) {
	e := setup(t)
	const n = 100
	var mu sync.Mutex
	seen := map[string]int{}
	ranBy := map[string]bool{}
	mkReg := func(name string) *worker.Registry {
		r := worker.NewRegistry()
		r.Register("work", func(ctx context.Context, j *job.Job) (json.RawMessage, error) {
			time.Sleep(10 * time.Millisecond)
			mu.Lock()
			seen[j.ID]++
			ranBy[name] = true
			mu.Unlock()
			return nil, nil
		})
		return r
	}
	ids := make([]string, n)
	for i := range ids {
		j, _ := e.submit(map[string]any{"type": "work"})
		ids[i] = j.ID
	}
	e.startWorker(mkReg("A"), 5)
	e.startWorker(mkReg("B"), 5)
	e.startWorker(mkReg("C"), 5)
	for _, id := range ids {
		e.waitStatus(id, job.StatusSucceeded)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, id := range ids {
		if seen[id] != 1 {
			t.Fatalf("job %s ran %d times", id, seen[id])
		}
	}
	if len(ranBy) < 2 {
		t.Fatalf("expected work to spread across workers, only %v ran", ranBy)
	}
}

func TestGracefulShutdownFinishesInFlightJob(t *testing.T) {
	e := setup(t)
	stop := e.startWorker(demoRegistry(), 1)
	j, _ := e.submit(map[string]any{"type": "sleep", "payload": map[string]any{"seconds": 1}})
	e.waitStatus(j.ID, job.StatusRunning)
	stop() // SIGTERM equivalent: must wait for the running job
	got, _ := e.st.GetJob(context.Background(), j.ID)
	if got.Status != job.StatusSucceeded {
		t.Fatalf("in-flight job should finish before shutdown, status=%s", got.Status)
	}
}

func TestValidation(t *testing.T) {
	e := setup(t)
	cases := []map[string]any{
		{"payload": map[string]any{}},        // missing type
		{"type": "x", "queue": "bad queue!"}, // bad queue name
		{"type": "x", "max_attempts": 1000},  // out of range
	}
	for i, c := range cases {
		b, _ := json.Marshal(c)
		resp, _ := http.Post(e.srv.URL+"/v1/jobs", "application/json", bytes.NewReader(b))
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("case %d: want 400, got %d", i, resp.StatusCode)
		}
	}
	resp, _ := http.Get(e.srv.URL + "/v1/jobs/not-a-uuid")
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("bad id: want 404, got %d", resp.StatusCode)
	}
	_ = fmt.Sprint()
}
