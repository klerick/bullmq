package bullmq

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// completeJob adds a job with a fixed id to queue and runs a worker until it has
// completed it, leaving a finished job a later flow can reference by id.
func completeJob(t *testing.T, ctx context.Context, client *redis.Client, queue, id string, result any) {
	t.Helper()
	q, err := NewQueue(queue, WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Close()
	if _, err := q.Add(ctx, "pre", nil, &JobOptions{JobID: id}); err != nil {
		t.Fatalf("Add %s: %v", id, err)
	}
	w, err := NewWorker(queue, func(ctx context.Context, j *Job) (any, error) { return result, nil },
		WithClient(client), WithSkipStalledCheck(), WithSkipLockRenewal())
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	go func() { _ = w.Run(ctx) }()
	eventually(t, 10*time.Second, func() bool {
		s, _ := q.GetJobState(ctx, id)
		return s == "completed"
	})
	_ = w.Close()
}

// Upstream #4944 (fixed by #4988): a flow whose first child already exists and is
// completed must not release the parent while that child is the only dependency
// inserted so far. The add scripts run one after another inside the transaction,
// so without the deferral the completed child empties the parent's (still
// partial) dependency set and moves it to wait — and the parent then runs before
// the siblings queued after it.
func TestFlowCompletedChildDoesNotReleaseParentEarly(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}
	completeJob(t, ctx, client, "dr-kids", "x", "from-x")

	fp, err := NewFlowProducer(WithClient(client))
	if err != nil {
		t.Fatalf("NewFlowProducer: %v", err)
	}
	defer fp.Close()
	tree, err := fp.Add(ctx, &FlowJob{
		QueueName: "dr-parents", Name: "parent",
		Children: []*FlowJob{
			{QueueName: "dr-kids", Name: "x", Opts: &JobOptions{JobID: "x"}},
			{QueueName: "dr-kids", Name: "y", Opts: &JobOptions{JobID: "y"}},
		},
	})
	if err != nil {
		t.Fatalf("flow Add: %v", err)
	}

	parents, err := NewQueue("dr-parents", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer parents.Close()
	if s, _ := parents.GetJobState(ctx, tree.Job.ID); s != "waiting-children" {
		t.Fatalf("parent state = %q right after the flow add, want waiting-children (y is still pending)", s)
	}

	// Once y completes the parent is released, with both children's values.
	w, err := NewWorker("dr-kids", func(ctx context.Context, j *Job) (any, error) { return "from-y", nil },
		WithClient(client), WithSkipStalledCheck(), WithSkipLockRenewal())
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	defer w.Close()
	go func() { _ = w.Run(ctx) }()
	eventually(t, 10*time.Second, func() bool {
		s, _ := parents.GetJobState(ctx, tree.Job.ID)
		return s == "waiting"
	})
	parent, err := parents.GetJob(ctx, tree.Job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	values, err := parent.GetChildrenValues(ctx)
	if err != nil {
		t.Fatalf("GetChildrenValues: %v", err)
	}
	if len(values) != 2 {
		t.Errorf("children values = %v, want both x and y", values)
	}
}

// The other half of the fix: when every child of a parent already exists and is
// completed, nothing in the inserts releases it any more, so the flow must do it
// at the end of the transaction (releaseParentIfNoPendingDependencies).
func TestFlowAllChildrenCompletedReleasesParent(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}
	completeJob(t, ctx, client, "dr2-kids", "a", "from-a")
	completeJob(t, ctx, client, "dr2-kids", "b", "from-b")

	fp, err := NewFlowProducer(WithClient(client))
	if err != nil {
		t.Fatalf("NewFlowProducer: %v", err)
	}
	defer fp.Close()
	tree, err := fp.Add(ctx, &FlowJob{
		QueueName: "dr2-parents", Name: "parent",
		Children: []*FlowJob{
			{QueueName: "dr2-kids", Name: "a", Opts: &JobOptions{JobID: "a"}},
			{QueueName: "dr2-kids", Name: "b", Opts: &JobOptions{JobID: "b"}},
		},
	})
	if err != nil {
		t.Fatalf("flow Add: %v", err)
	}

	parents, err := NewQueue("dr2-parents", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer parents.Close()
	if s, _ := parents.GetJobState(ctx, tree.Job.ID); s != "waiting" {
		t.Errorf("parent state = %q, want waiting (no pending dependency left)", s)
	}
}

// A child that already belongs to another live parent cannot be attached (-7).
// With the release deferred, the script marks the new parent with
// flowAttachmentFailed instead, and the release step clears that mark without
// releasing the parent, so no stray field is left on the job hash.
func TestFlowAttachmentFailureLeavesNoMark(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}

	fp, err := NewFlowProducer(WithClient(client))
	if err != nil {
		t.Fatalf("NewFlowProducer: %v", err)
	}
	defer fp.Close()
	if _, err := fp.Add(ctx, &FlowJob{
		QueueName: "dr3-parents", Name: "first", Opts: &JobOptions{JobID: "p1"},
		Children: []*FlowJob{{QueueName: "dr3-kids", Name: "shared", Opts: &JobOptions{JobID: "shared"}}},
	}); err != nil {
		t.Fatalf("first flow Add: %v", err)
	}

	_, err = fp.Add(ctx, &FlowJob{
		QueueName: "dr3-parents", Name: "second", Opts: &JobOptions{JobID: "p2"},
		Children: []*FlowJob{{QueueName: "dr3-kids", Name: "shared", Opts: &JobOptions{JobID: "shared"}}},
	})
	if err == nil {
		t.Fatal("second flow Add succeeded, want the -7 error for a child of another parent")
	}

	key := NewQueueKeys("dr3-parents", "").JobKey("p2")
	if ok, _ := client.HExists(ctx, key, "flowAttachmentFailed").Result(); ok {
		t.Errorf("%s keeps flowAttachmentFailed after the flow add", key)
	}
}
