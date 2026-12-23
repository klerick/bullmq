package bullmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// hashAtm reads the job's attemptsMade straight from its hash; a missing field
// reads as 0, which is what Redis holds before the first attempt is counted.
func hashAtm(t *testing.T, ctx context.Context, client *redis.Client, q *Queue, id string) int64 {
	t.Helper()
	v, err := client.HGet(ctx, q.keys.JobKey(id), "atm").Int64()
	if err == redis.Nil {
		return 0
	}
	if err != nil {
		t.Fatalf("HGET atm: %v", err)
	}
	return v
}

// A processor that defers its job with MoveToDelayed and returns ErrDelayed has
// not failed: no attempt is spent, nothing is reported as failed, and the job is
// processed again once the delay is over. Upstream: job.ts:1189-1199 passes
// skipAttempt, worker.ts:1218-1230 returns before moveToFailed on DelayedError.
//
// Attempts is 1 on purpose: if the deferral counted as a failed attempt, the job
// would be failed for good instead of coming back. Lock renewal stays on, and the
// processor outlives a renewal tick after giving up its lock, to show that renewing
// a lock the job no longer holds is harmless (extendLock reports 0, not an error).
func TestMoveToDelayedDoesNotSpendAnAttempt(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}

	q, err := NewQueue("mtd-attempt", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Close()

	qe, err := NewQueueEvents("mtd-attempt", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueueEvents: %v", err)
	}
	defer qe.Close()
	lctx, lcancel := context.WithCancel(ctx)
	defer lcancel()
	events, _ := qe.Listen(lctx, "0")

	const wait = 1200 * time.Millisecond
	var runs atomic.Int32
	var recordedDelay atomic.Int64
	parked := make(chan struct{}, 1)

	var rec recorder
	w, err := NewWorker("mtd-attempt", func(ctx context.Context, j *Job) (any, error) {
		if runs.Add(1) == 1 {
			if err := j.MoveToDelayed(ctx, time.Now().Add(wait)); err != nil {
				return nil, err
			}
			recordedDelay.Store(j.Delay)
			time.Sleep(700 * time.Millisecond) // past one renewal tick (lockDuration/2)
			select {
			case parked <- struct{}{}:
			default:
			}
			return nil, ErrDelayed
		}
		return "done", nil
	}, WithClient(client), WithSkipStalledCheck(), WithLockDuration(1000),
		WithWorkerListener(rec.listener()))
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	defer w.Close()
	go func() { _ = w.Run(ctx) }()

	job, err := q.Add(ctx, "task", nil, &JobOptions{Attempts: 1})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}

	select {
	case <-parked:
	case <-ctx.Done():
		t.Fatal("processor never deferred the job")
	}
	if state, _ := q.GetJobState(ctx, job.ID); state != "delayed" {
		t.Errorf("state after deferral = %q, want delayed", state)
	}
	if atm := hashAtm(t, ctx, client, q, job.ID); atm != 0 {
		t.Errorf("atm after deferral = %d, want 0 (no attempt spent)", atm)
	}
	if d := recordedDelay.Load(); d <= 0 || d > wait.Milliseconds() {
		t.Errorf("Job.Delay after MoveToDelayed = %d, want in (0, %d]", d, wait.Milliseconds())
	}

	eventually(t, 15*time.Second, func() bool { return len(rec.kinds("completed")) == 1 })

	if state, _ := q.GetJobState(ctx, job.ID); state != "completed" {
		t.Errorf("final state = %q, want completed", state)
	}
	// One attempt in total: the successful one. The deferral did not count.
	if atm := hashAtm(t, ctx, client, q, job.ID); atm != 1 {
		t.Errorf("atm after completion = %d, want 1", atm)
	}
	if n := runs.Load(); n != 2 {
		t.Errorf("processor ran %d times, want 2", n)
	}
	if n := len(rec.kinds("active")); n != 2 {
		t.Errorf("got %d active events, want 2", n)
	}
	if f := rec.kinds("failed"); len(f) != 0 {
		t.Errorf("a deferral must not report failed: %v", f)
	}
	if e := rec.kinds("error"); len(e) != 0 {
		t.Errorf("unexpected worker errors: %v", e)
	}

	// The Lua script publishes 'delayed' itself; a listener in another process
	// must see it, and must not see 'failed'.
	sawDelayed := false
	deadline := time.After(5 * time.Second)
	for !sawDelayed {
		select {
		case ev := <-events:
			if ev.JobID != job.ID {
				continue
			}
			switch ev.Event {
			case "delayed":
				sawDelayed = true
			case "failed":
				t.Fatalf("QueueEvents saw failed for a deferred job: %+v", ev)
			}
		case <-deadline:
			t.Fatal("QueueEvents never saw the delayed event")
		}
	}
}

// A timestamp in the past means no delay at all (job.ts:1191-1192 clamps it at 0):
// the job goes through delayed and straight back to be processed.
func TestMoveToDelayedInThePastMeansNoDelay(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}

	q, err := NewQueue("mtd-past", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Close()

	var runs atomic.Int32
	var recordedDelay atomic.Int64
	recordedDelay.Store(-1)
	var rec recorder
	w, err := NewWorker("mtd-past", func(ctx context.Context, j *Job) (any, error) {
		if runs.Add(1) == 1 {
			if err := j.MoveToDelayed(ctx, time.Now().Add(-time.Hour)); err != nil {
				return nil, err
			}
			recordedDelay.Store(j.Delay)
			return nil, ErrDelayed
		}
		return "done", nil
	}, WithClient(client), WithSkipStalledCheck(), WithSkipLockRenewal(),
		WithWorkerListener(rec.listener()))
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	defer w.Close()
	go func() { _ = w.Run(ctx) }()

	job, err := q.Add(ctx, "task", nil, nil)
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	eventually(t, 10*time.Second, func() bool { return len(rec.kinds("completed")) == 1 })

	if d := recordedDelay.Load(); d != 0 {
		t.Errorf("Job.Delay = %d, want 0 for a timestamp in the past", d)
	}
	if v, _ := client.HGet(ctx, q.keys.JobKey(job.ID), "delay").Result(); v != "0" {
		t.Errorf("stored delay = %q, want \"0\"", v)
	}
	if atm := hashAtm(t, ctx, client, q, job.ID); atm != 1 {
		t.Errorf("atm = %d, want 1", atm)
	}
	if f := rec.kinds("failed"); len(f) != 0 {
		t.Errorf("unexpected failed events: %v", f)
	}
}

// ErrDelayed without MoveToDelayed behaves as upstream's DelayedError thrown on
// its own: the worker finalises nothing, so the job stays active, still locked by
// a worker that has let go of it, until the stalled check recovers it. Pinned
// here so the behaviour is a decision, not an accident.
func TestErrDelayedWithoutMoveLeavesJobActive(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}

	q, err := NewQueue("mtd-bare", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Close()

	returned := make(chan struct{}, 1)
	var rec recorder
	w, err := NewWorker("mtd-bare", func(ctx context.Context, j *Job) (any, error) {
		defer func() {
			select {
			case returned <- struct{}{}:
			default: // a wrongly retried run must not block the worker's Close
			}
		}()
		return nil, ErrDelayed
	}, WithClient(client), WithSkipStalledCheck(), WithSkipLockRenewal(),
		WithWorkerListener(rec.listener()))
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	defer w.Close()
	go func() { _ = w.Run(ctx) }()

	job, err := q.Add(ctx, "task", nil, &JobOptions{Attempts: 3})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	<-returned
	time.Sleep(300 * time.Millisecond) // give a wrong finalisation time to land

	if state, _ := q.GetJobState(ctx, job.ID); state != "active" {
		t.Errorf("state = %q, want active (nothing finalised)", state)
	}
	if atm := hashAtm(t, ctx, client, q, job.ID); atm != 0 {
		t.Errorf("atm = %d, want 0", atm)
	}
	if f := rec.kinds("failed"); len(f) != 0 {
		t.Errorf("unexpected failed events: %v", f)
	}
}

// Regression: a failure retried with backoff goes through the same moveToDelayed
// script, and that path must keep spending the attempt (skipAttempt "0").
func TestBackoffRetryStillSpendsAnAttempt(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}

	q, err := NewQueue("mtd-backoff", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Close()

	var rec recorder
	w, err := NewWorker("mtd-backoff", func(ctx context.Context, j *Job) (any, error) {
		return nil, errors.New("boom")
	}, WithClient(client), WithSkipStalledCheck(), WithSkipLockRenewal(),
		WithWorkerListener(rec.listener()))
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	defer w.Close()
	go func() { _ = w.Run(ctx) }()

	job, err := q.Add(ctx, "task", nil, &JobOptions{
		Attempts: 2,
		Backoff:  &BackoffOptions{Type: "fixed", Delay: 5000},
	})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	eventually(t, 10*time.Second, func() bool { return len(rec.kinds("failed")) == 1 })

	if state, _ := q.GetJobState(ctx, job.ID); state != "delayed" {
		t.Errorf("state = %q, want delayed (waiting out the backoff)", state)
	}
	if atm := hashAtm(t, ctx, client, q, job.ID); atm != 1 {
		t.Errorf("atm = %d, want 1 (the failed attempt counts)", atm)
	}
}
