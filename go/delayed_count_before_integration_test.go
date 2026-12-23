package bullmq

import (
	"context"
	"testing"
	"time"
)

// GetDelayedCountBefore counts the delayed jobs due strictly before a time
// (upstream #5026, queue-getters.ts getDelayedCount(timestamp)): getCounts gets
// the cutoff as ARGV[1] and ZCOUNTs up to cutoff*0x1000-1, so a job due exactly at
// the cutoff is not counted.
func TestGetDelayedCountBefore(t *testing.T) {
	client := requireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}

	q, err := NewQueue("delayed-before", WithClient(client))
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Close()

	base := nowMillis() + 60_000 // all due in the future, so none is promoted meanwhile
	for _, d := range []int64{1_000, 5_000, 60_000} {
		if _, err := q.Add(ctx, "task", nil, &JobOptions{Timestamp: base, Delay: d}); err != nil {
			t.Fatalf("Add delay %d: %v", d, err)
		}
	}
	at := func(ms int64) time.Time { return time.UnixMilli(ms) }

	cases := []struct {
		before time.Time
		want   int64
	}{
		{at(base), 0},
		{at(base + 5_000), 1}, // the job due exactly at the cutoff is excluded
		{at(base + 5_001), 2},
		{at(base + 120_000), 3},
	}
	for _, c := range cases {
		got, err := q.GetDelayedCountBefore(ctx, c.before)
		if err != nil {
			t.Fatalf("GetDelayedCountBefore: %v", err)
		}
		if got != c.want {
			t.Errorf("GetDelayedCountBefore(base%+d ms) = %d, want %d", c.before.UnixMilli()-base, got, c.want)
		}
	}
	if all, _ := q.GetDelayedCount(ctx); all != 3 {
		t.Errorf("GetDelayedCount = %d, want 3", all)
	}
}
