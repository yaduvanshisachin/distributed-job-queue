// Package queue wraps the Redis "ready" lists that workers pull from.
//
// Delivery is at-least-once: a worker atomically moves an ID from the ready
// list into its own processing list (BLMOVE), and only removes it after the
// outcome has been written to Postgres. If a worker dies, its processing list
// still holds the ID, which the phase-2 reaper uses for recovery.
//
// Redis only carries job IDs. Postgres decides whether a delivery is valid.
package queue

import (
	"context"
	"errors"
	"time"  

	"github.com/redis/go-redis/v9"
)

var ErrEmpty = errors.New("queue empty")

type Queue struct {
	rdb *redis.Client
}

func New(addr, password string, db int) *Queue {
	return &Queue{rdb: redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db})}
}

func (q *Queue) Close() error                   { return q.rdb.Close() }
func (q *Queue) Ping(ctx context.Context) error { return q.rdb.Ping(ctx).Err() }

func ReadyKey(queue string) string       { return "jq:queue:" + queue }
func ProcessingKey(worker string) string { return "jq:processing:" + worker }

func (q *Queue) Enqueue(ctx context.Context, queue, id string) error {
	return q.rdb.LPush(ctx, ReadyKey(queue), id).Err()
}

// Dequeue blocks up to timeout for an ID, moving it into the worker's
// processing list. It returns ErrEmpty on timeout.
func (q *Queue) Dequeue(ctx context.Context, queue, workerID string, timeout time.Duration) (string, error) {
	id, err := q.rdb.BLMove(ctx, ReadyKey(queue), ProcessingKey(workerID), "RIGHT", "LEFT", timeout).Result()
	if errors.Is(err, redis.Nil) {
		return "", ErrEmpty
	}
	return id, err
}

// Ack removes an ID from the worker's processing list.
func (q *Queue) Ack(ctx context.Context, workerID, id string) error {
	return q.rdb.LRem(ctx, ProcessingKey(workerID), 1, id).Err()
}

func (q *Queue) Depth(ctx context.Context, queue string) (int64, error) {
	return q.rdb.LLen(ctx, ReadyKey(queue)).Result()
}

func (q *Queue) ProcessingDepth(ctx context.Context, workerID string) (int64, error) {
	return q.rdb.LLen(ctx, ProcessingKey(workerID)).Result()
}
