package bullmq

import (
	"context"
	"testing"
	"time"
)

// The iteration count is internal to a scheduler: upstream strips it from the
// options a caller passes to upsertJobScheduler ({...repeatOpts, count: undefined},
// job-scheduler.ts, #5109), so declaring a scheduler always starts at iteration 1.
// Before that, a stale Count — read back from a scheduler and passed on to
// redeclare it, say — shifted the start, and with a Limit could swallow the
// schedule altogether: Count 5 with Limit 3 produced nothing and no error.
func TestUpsertJobSchedulerIgnoresCount(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}

	q, err := NewQueue("sched-count", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Close()

	job, err := q.UpsertJobScheduler(ctx, "every-minute",
		RepeatOptions{Every: 60_000, Limit: 3, Count: 5}, "tick", nil, nil)
	if err != nil {
		t.Fatalf("UpsertJobScheduler: %v", err)
	}
	if job == nil {
		t.Fatal("UpsertJobScheduler produced no job: Count was taken as the starting iteration")
	}

	stored, err := q.GetJob(ctx, job.ID)
	if err != nil || stored == nil {
		t.Fatalf("GetJob(%s): %v", job.ID, err)
	}
	if got := repeatFromOpts(stored.opts["repeat"]).Count; got != 1 {
		t.Errorf("first iteration count = %d, want 1", got)
	}
}
