package bullmq

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// A queue's global rate limit keeps its own duration when the worker has a
// limiter too (upstream #5330): moveToActive and fetchNextJob used to take the
// worker limiter's duration first, so a 50ms worker window replaced the 2s global
// one and the queue ran far over its global limit. Ported from
// tests/rate_limiter.test.ts "should keep the global rate limit duration".
func TestGlobalRateLimitDurationWinsOverWorkerLimiter(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}

	q, err := NewQueue("rl-global-wins", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Close()
	if err := q.SetGlobalRateLimit(ctx, 1, 2000); err != nil {
		t.Fatalf("SetGlobalRateLimit: %v", err)
	}

	var processed atomic.Int32
	w, err := NewWorker("rl-global-wins", func(ctx context.Context, j *Job) (any, error) {
		processed.Add(1)
		return nil, nil
	}, WithClient(client), WithLimiter(10, 50), WithSkipStalledCheck())
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	go func() { _ = w.Run(ctx) }()

	specs := make([]BulkJob, 4)
	for i := range specs {
		specs[i] = BulkJob{Name: "rate test"}
	}
	if _, err := q.AddBulk(ctx, specs); err != nil {
		t.Fatalf("AddBulk: %v", err)
	}

	time.Sleep(time.Second)
	ttl, err := q.GetRateLimitTtl(ctx, 0)
	if err != nil {
		t.Fatalf("GetRateLimitTtl: %v", err)
	}
	_ = w.Close()

	if n := processed.Load(); n != 1 {
		t.Errorf("processed %d jobs within the 2s global window, want 1", n)
	}
	if ttl <= 500 {
		t.Errorf("rate limit ttl = %d ms after 1s, want > 500 (the 2s global window)", ttl)
	}
}
