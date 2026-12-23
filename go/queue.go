package bullmq

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// maxSafeInteger matches JS Number.MAX_SAFE_INTEGER, the sentinel BullMQ writes to
// the limiter key to rate-limit a whole queue.
const maxSafeInteger = 9007199254740991

// Queue adds jobs to a named queue. Construct it with NewQueue and functional
// options (WithClient for DI, WithRedisOptions to build a client, WithPrefix).
type Queue struct {
	name            string
	prefix          string
	conn            *connection
	scripts         *scripts
	keys            QueueKeys
	tel             telemetryHelper
	backoffStrategy BackoffStrategy
	// defaultJobOptions is the queue-wide policy merged into every job this queue
	// adds (upstream's jobsOpts, queue.ts:189). nil when none was declared.
	defaultJobOptions *JobOptions
}

// NewQueue creates a queue. The name must not be empty or contain ':'.
func NewQueue(name string, opts ...Option) (*Queue, error) {
	if err := ValidateQueueName(name); err != nil {
		return nil, err
	}
	cfg := newConfig(opts...)
	conn, err := newConnectionFromConfig(cfg)
	if err != nil {
		return nil, err
	}
	q := &Queue{
		name:              name,
		prefix:            cfg.prefix,
		conn:              conn,
		keys:              NewQueueKeys(name, cfg.prefix),
		tel:               telemetryHelper{t: cfg.telemetry, name: name},
		backoffStrategy:   cfg.backoffStrategy,
		defaultJobOptions: cfg.defaultJobOptions,
	}
	q.scripts = newScripts(conn, cfg.prefix, name)
	return q, nil
}

// DefaultJobOptions returns the options declared through WithDefaultJobOptions, or
// nil when none were. The value is a copy, as upstream's getter is
// (queue.ts:241-243), so reading the policy cannot change it.
func (q *Queue) DefaultJobOptions() *JobOptions {
	if q.defaultJobOptions == nil {
		return nil
	}
	copied := *q.defaultJobOptions
	if copied.Extra != nil {
		extra := make(map[string]any, len(copied.Extra))
		for k, v := range copied.Extra {
			extra[k] = v
		}
		copied.Extra = extra
	}
	return &copied
}

// jobOpts applies the queue's defaults to the options of one add. Without
// declared defaults the caller's options are handed on untouched, so a queue that
// does not use them is on exactly the path it was before (rust short-circuits the
// same way, queue.rs:369-380).
func (q *Queue) jobOpts(o *JobOptions) *JobOptions {
	if q.defaultJobOptions == nil {
		return o
	}
	return MergeJobOptions(q.defaultJobOptions, o)
}

// Add enqueues a job and returns it with its assigned id. A nil opts is allowed.
func (q *Queue) Add(ctx context.Context, name string, data any, opts *JobOptions) (*Job, error) {
	var job *Job
	err := q.tel.trace(ctx, SpanKindProducer, "add", func(ctx context.Context, span Span) error {
		var e error
		if job, e = newJob(q, name, data, q.jobOpts(opts)); e != nil {
			return e
		}
		q.tel.injectTM(ctx, job.opts) // propagate trace context to the consumer
		id, e := q.scripts.addJob(ctx, job)
		if e != nil {
			return e
		}
		job.ID = id
		if span != nil {
			span.SetAttributes(map[string]any{"bullmq.queue": q.name, "bullmq.job.name": name, "bullmq.job.id": id})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return job, nil
}

// countTypes is the default set of states counted by GetJobCounts.
var countTypes = []string{"waiting", "active", "completed", "failed", "delayed", "prioritized", "paused", "waiting-children"}

// GetJob loads a job by id, or returns nil if it does not exist.
func (q *Queue) GetJob(ctx context.Context, id string) (*Job, error) {
	raw, err := q.conn.client.HGetAll(ctx, q.keys.JobKey(id)).Result()
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	return jobFromRaw(q, raw, id), nil
}

// GetJobTelemetryMetadata returns the trace context stored on a job (its `tm`
// option), or "" when the job carries none or no longer exists — a job removed by
// removeOnComplete/removeOnFail takes its trace context with it, and the caller
// falls back to a new trace.
//
// It reads a single hash field instead of the whole job, which matters on the path
// it exists for: reacting to a queue event, where the alternative (GetJob) would
// pull data, stacktrace and returnvalue just to read one string.
func (q *Queue) GetJobTelemetryMetadata(ctx context.Context, jobID string) (string, error) {
	raw, err := q.conn.client.HGet(ctx, q.keys.JobKey(jobID), "opts").Result()
	if err == redis.Nil {
		return "", nil // job (or its opts) is gone
	}
	if err != nil {
		return "", err
	}
	var opts map[string]any
	if err := json.Unmarshal([]byte(raw), &opts); err != nil {
		return "", err
	}
	return toStr(opts["tm"]), nil
}

// GetJobCounts returns the number of jobs in each given state, keyed by the state
// name passed in. With no types it counts all standard states.
func (q *Queue) GetJobCounts(ctx context.Context, types ...string) (map[string]int64, error) {
	if len(types) == 0 {
		types = countTypes
	}
	counts, err := q.scripts.getCounts(ctx, types)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(types))
	for i, t := range types {
		if i < len(counts) {
			out[t] = counts[i]
		}
	}
	return out, nil
}

func (q *Queue) singleCount(ctx context.Context, t string) (int64, error) {
	counts, err := q.scripts.getCounts(ctx, []string{t})
	if err != nil || len(counts) == 0 {
		return 0, err
	}
	return counts[0], nil
}

// Per-state counts.
func (q *Queue) GetWaitingCount(ctx context.Context) (int64, error) {
	return q.singleCount(ctx, "waiting")
}
func (q *Queue) GetActiveCount(ctx context.Context) (int64, error) {
	return q.singleCount(ctx, "active")
}
func (q *Queue) GetCompletedCount(ctx context.Context) (int64, error) {
	return q.singleCount(ctx, "completed")
}
func (q *Queue) GetFailedCount(ctx context.Context) (int64, error) {
	return q.singleCount(ctx, "failed")
}
func (q *Queue) GetDelayedCount(ctx context.Context) (int64, error) {
	return q.singleCount(ctx, "delayed")
}

// GetDelayedCountBefore returns the number of delayed jobs due strictly before
// the given time; a job due exactly at it is not counted. Upstream's
// getDelayedCount(timestamp) (queue-getters.ts, #5026), kept as its own method so
// GetDelayedCount keeps its signature.
func (q *Queue) GetDelayedCountBefore(ctx context.Context, before time.Time) (int64, error) {
	ms := before.UnixMilli()
	if ms <= 0 {
		return 0, nil // nothing can be due before the epoch, and 0 would mean "no cutoff"
	}
	counts, err := q.scripts.getCountsBefore(ctx, []string{"delayed"}, ms)
	if err != nil || len(counts) == 0 {
		return 0, err
	}
	return counts[0], nil
}
func (q *Queue) GetPrioritizedCount(ctx context.Context) (int64, error) {
	return q.singleCount(ctx, "prioritized")
}

// GetJobState returns a job's current state.
func (q *Queue) GetJobState(ctx context.Context, id string) (string, error) {
	return q.scripts.getState(ctx, id)
}

// GetJobs returns jobs in the given states within [start, end].
func (q *Queue) GetJobs(ctx context.Context, types []string, start, end int64, asc bool) ([]*Job, error) {
	ranges, err := q.scripts.getRanges(ctx, types, start, end, asc)
	if err != nil {
		return nil, err
	}
	var jobs []*Job
	for _, ids := range ranges {
		for _, id := range ids {
			job, err := q.GetJob(ctx, id)
			if err != nil {
				return nil, err
			}
			if job != nil {
				jobs = append(jobs, job)
			}
		}
	}
	return jobs, nil
}

// Per-state job listers.
func (q *Queue) GetWaiting(ctx context.Context, start, end int64) ([]*Job, error) {
	return q.GetJobs(ctx, []string{"waiting"}, start, end, false)
}
func (q *Queue) GetActive(ctx context.Context, start, end int64) ([]*Job, error) {
	return q.GetJobs(ctx, []string{"active"}, start, end, false)
}
func (q *Queue) GetCompleted(ctx context.Context, start, end int64) ([]*Job, error) {
	return q.GetJobs(ctx, []string{"completed"}, start, end, false)
}
func (q *Queue) GetFailed(ctx context.Context, start, end int64) ([]*Job, error) {
	return q.GetJobs(ctx, []string{"failed"}, start, end, false)
}
func (q *Queue) GetDelayed(ctx context.Context, start, end int64) ([]*Job, error) {
	return q.GetJobs(ctx, []string{"delayed"}, start, end, false)
}

// GetCountsPerPriority returns the job count for each given priority.
func (q *Queue) GetCountsPerPriority(ctx context.Context, priorities []int) ([]int64, error) {
	return q.scripts.getCountsPerPriority(ctx, priorities)
}

// IsMaxed reports whether the queue has reached its concurrency/limit ceiling.
func (q *Queue) IsMaxed(ctx context.Context) (bool, error) {
	return q.scripts.isMaxed(ctx)
}

// GetMeta returns the queue's meta hash.
func (q *Queue) GetMeta(ctx context.Context) (map[string]string, error) {
	return q.conn.client.HGetAll(ctx, q.keys.Meta()).Result()
}

// Metrics is a raw job time series recorded by a worker's metrics option. It is
// intentionally raw data (no exposition format) so callers can feed it into their
// own prometheus/client_golang collectors.
type Metrics struct {
	Count     int64   // total jobs of this type recorded
	PrevTS    int64   // timestamp of the last recorded data point (ms)
	PrevCount int64   // job count at the previous data point
	NumPoints int64   // total data points available
	Data      []int64 // per-minute counts within the requested window
}

// GetMetrics returns the recorded time series for "completed" or "failed" jobs in
// the data-point window [start, end] (end -1 = to the latest).
func (q *Queue) GetMetrics(ctx context.Context, metricType string, start, end int64) (*Metrics, error) {
	if metricType != "completed" && metricType != "failed" {
		return nil, fmt.Errorf("%w: metric type must be \"completed\" or \"failed\", got %q", ErrInvalidConfig, metricType)
	}
	return q.scripts.getMetrics(ctx, metricType, start, end)
}

// Pause stops the queue from handing out new jobs. Jobs stay in wait; the marker
// is dropped so workers stop waking up, and the paused flag makes moveToActive
// hand out nothing.
func (q *Queue) Pause(ctx context.Context) (err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "pause")
	defer func() { span.finish(err) }()
	_, err = q.scripts.pause(ctx, true, true)
	return err
}

// Resume undoes Pause. A queue paused by a pre-v6 runtime still holds jobs in the
// legacy paused list, which the script migrates back into wait in batches — so
// this loops until none are left, emitting the resumed event only once.
func (q *Queue) Resume(ctx context.Context) (err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "resume")
	defer func() { span.finish(err) }()
	for emitEvent := true; ; emitEvent = false {
		remaining, e := q.scripts.pause(ctx, false, emitEvent)
		if e != nil {
			return e
		}
		if remaining <= 0 {
			return nil
		}
	}
}

// IsPaused reports whether the queue is paused.
func (q *Queue) IsPaused(ctx context.Context) (bool, error) {
	return q.conn.client.HExists(ctx, q.keys.Meta(), "paused").Result()
}

// Drain removes waiting and prioritized jobs (and delayed if includeDelayed).
// Active, completed and failed jobs are left untouched.
func (q *Queue) Drain(ctx context.Context, includeDelayed bool) (err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "drain")
	defer func() { span.finish(err) }()
	return q.scripts.drain(ctx, includeDelayed)
}

// Clean removes jobs older than grace (ms) from a state set, up to limit
// (0 = unlimited). Returns the removed job ids.
func (q *Queue) Clean(ctx context.Context, grace, limit int64, state string) (_ []string, err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "clean")
	defer func() { span.finish(err) }()
	return q.scripts.cleanJobsInSet(ctx, state, grace, limit)
}

// RetryJobs moves failed (or completed) jobs back to wait, in batches of count.
func (q *Queue) RetryJobs(ctx context.Context, state string, count int) (err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "retryJobs")
	defer func() { span.finish(err) }()
	if state == "" {
		state = "failed"
	}
	for {
		more, err := q.scripts.moveJobsToWait(ctx, state, count, nowMillis())
		if err != nil {
			return err
		}
		if more == 0 {
			return nil
		}
	}
}

// PromoteJobs moves delayed jobs to wait, in batches of count.
func (q *Queue) PromoteJobs(ctx context.Context, count int) (err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "promoteJobs")
	defer func() { span.finish(err) }()
	for {
		// A far-future timestamp promotes all delayed jobs regardless of their time.
		more, err := q.scripts.moveJobsToWait(ctx, "delayed", count, 1<<62)
		if err != nil {
			return err
		}
		if more == 0 {
			return nil
		}
	}
}

// Obliterate pauses the queue and removes it entirely. With force it also removes
// active jobs.
func (q *Queue) Obliterate(ctx context.Context, force bool) (err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "obliterate")
	defer func() { span.finish(err) }()
	if err := q.Pause(ctx); err != nil {
		return err
	}
	for {
		r, err := q.scripts.obliterate(ctx, 1000, force)
		if err != nil {
			return err
		}
		switch r {
		case -1:
			return fmt.Errorf("%w: cannot obliterate a non-paused queue", ErrInvalidConfig)
		case -2:
			return fmt.Errorf("%w: cannot obliterate a queue with active jobs (use force)", ErrInvalidConfig)
		case 0:
			return nil
		}
	}
}

// Remove deletes a job (and its children unless removeChildren is false). Returns
// true if the job was removed.
func (q *Queue) Remove(ctx context.Context, id string, removeChildren bool) (_ bool, err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "remove")
	defer func() { span.finish(err) }()
	r, err := q.scripts.removeJob(ctx, id, removeChildren)
	return r == 1, err
}

// TrimEvents caps the events stream to maxLen entries.
func (q *Queue) TrimEvents(ctx context.Context, maxLen int64) (_ int64, err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "trimEvents")
	defer func() { span.finish(err) }()
	return q.conn.client.XTrimMaxLen(ctx, q.keys.Events(), maxLen).Result()
}

// GetVersion returns the queue's stored library version, if any.
func (q *Queue) GetVersion(ctx context.Context) (string, error) {
	v, err := q.conn.client.HGet(ctx, q.keys.Meta(), "version").Result()
	if err == redis.Nil {
		return "", nil
	}
	return v, err
}

// BulkJob describes one job for AddBulk.
type BulkJob struct {
	Name string
	Data any
	Opts *JobOptions
}

// AddBulk enqueues many jobs in a single pipeline and returns them with ids.
func (q *Queue) AddBulk(ctx context.Context, specs []BulkJob) (_ []*Job, err error) {
	ctx, span := q.tel.start(ctx, SpanKindProducer, "addBulk")
	defer func() { span.finish(err) }()

	// Scripts must be loaded before a pipeline: there is no EVALSHA -> EVAL fallback
	// inside one. The cache is shared with every other user of this connection, so
	// this costs nothing while Redis still holds the scripts.
	gen, err := q.conn.scriptCache.ensure(ctx)
	if err != nil {
		return nil, err
	}

	jobs, applied, err := q.addBulkOnce(ctx, specs)
	if isNoScriptErr(err) {
		// Redis lost the scripts. Reload them for everyone regardless — otherwise the
		// cache would keep claiming they are there and every later call would fail
		// the same way.
		if rerr := q.conn.scriptCache.reload(ctx, gen); rerr != nil {
			return nil, rerr
		}
		// Replay only when the failed pass wrote nothing. Unlike a flow, bulk jobs
		// without an explicit id get theirs from Redis (INCR), so re-sending a pass
		// that partly succeeded would enqueue those jobs a second time.
		if applied == 0 {
			jobs, _, err = q.addBulkOnce(ctx, specs)
		}
	}
	if err != nil {
		return nil, err
	}
	return jobs, nil
}

// addBulkOnce runs one pipeline pass. applied counts the jobs Redis accepted,
// which is what decides whether replaying the pass is safe.
func (q *Queue) addBulkOnce(ctx context.Context, specs []BulkJob) (_ []*Job, applied int, err error) {
	jobs := make([]*Job, len(specs))
	cmds := make([]*redis.Cmd, len(specs))
	if _, err = q.conn.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i, spec := range specs {
			job, e := newJob(q, spec.Name, spec.Data, q.jobOpts(spec.Opts))
			if e != nil {
				return e
			}
			q.tel.injectTM(ctx, job.opts) // every job of the bulk continues the addBulk span
			jobs[i] = job
			cmd, e := q.scripts.enqueueAddJob(ctx, pipe, job, false)
			if e != nil {
				return e
			}
			cmds[i] = cmd
		}
		return nil
	}); err != nil {
		// A pipeline reports the first failing command; the rest may still have run,
		// so count what got through before deciding anything.
		for _, cmd := range cmds {
			if cmd != nil && cmd.Err() == nil {
				applied++
			}
		}
		return nil, applied, err
	}

	for i, cmd := range cmds {
		res, e := cmd.Result()
		if e != nil {
			return nil, applied, e
		}
		applied++
		id, e := parseAddResult(res, jobs[i].ParentKey)
		if e != nil {
			return nil, applied, e
		}
		jobs[i].ID = id
	}
	return jobs, applied, nil
}

// ── Rate limiting & global controls ──────────────────────────────────────

// SetGlobalConcurrency caps the total number of jobs processed concurrently
// across all workers of this queue.
func (q *Queue) SetGlobalConcurrency(ctx context.Context, n int) error {
	return q.conn.client.HSet(ctx, q.keys.Meta(), "concurrency", n).Err()
}

// GetGlobalConcurrency returns the configured global concurrency (0 if unset).
func (q *Queue) GetGlobalConcurrency(ctx context.Context) (int64, error) {
	v, err := q.conn.client.HGet(ctx, q.keys.Meta(), "concurrency").Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return toInt64(v), nil
}

// RemoveGlobalConcurrency clears the global concurrency limit.
func (q *Queue) RemoveGlobalConcurrency(ctx context.Context) error {
	return q.conn.client.HDel(ctx, q.keys.Meta(), "concurrency").Err()
}

// SetGlobalRateLimit sets a queue-wide rate limit of max jobs per durationMs.
func (q *Queue) SetGlobalRateLimit(ctx context.Context, max int, durationMs int64) error {
	return q.conn.client.HSet(ctx, q.keys.Meta(), "max", max, "duration", durationMs).Err()
}

// GetGlobalRateLimit returns the configured (max, durationMs), zeroes if unset.
func (q *Queue) GetGlobalRateLimit(ctx context.Context) (max, durationMs int64, err error) {
	vals, err := q.conn.client.HMGet(ctx, q.keys.Meta(), "max", "duration").Result()
	if err != nil {
		return 0, 0, err
	}
	if len(vals) == 2 {
		max = toInt64(vals[0])
		durationMs = toInt64(vals[1])
	}
	return max, durationMs, nil
}

// RemoveGlobalRateLimit clears the queue-wide rate limit.
func (q *Queue) RemoveGlobalRateLimit(ctx context.Context) error {
	return q.conn.client.HDel(ctx, q.keys.Meta(), "max", "duration").Err()
}

// RateLimit rate-limits the whole queue for expireMs milliseconds.
func (q *Queue) RateLimit(ctx context.Context, expireMs int64) (err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "rateLimit")
	defer func() { span.finish(err) }()
	return q.conn.client.Set(ctx, q.keys.Limiter(), maxSafeInteger, time.Duration(expireMs)*time.Millisecond).Err()
}

// RemoveRateLimitKey clears an active rate limit, returning the keys removed.
func (q *Queue) RemoveRateLimitKey(ctx context.Context) (_ int64, err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "removeRateLimitKey")
	defer func() { span.finish(err) }()
	return q.conn.client.Del(ctx, q.keys.Limiter()).Result()
}

// GetRateLimitTtl returns the ms until the rate limit lifts (0 if not limited).
func (q *Queue) GetRateLimitTtl(ctx context.Context, maxJobs int) (int64, error) {
	return q.scripts.getRateLimitTtl(ctx, maxJobs)
}

// ── Workers discovery & deduplication ────────────────────────────────────

// GetWorkers returns the workers connected to this queue, parsed from CLIENT LIST.
// Workers register a client name via CLIENT SETNAME; providers that block those
// commands yield an empty list.
func (q *Queue) GetWorkers(ctx context.Context) (_ []map[string]string, err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "getWorkers")
	defer func() { span.finish(err) }()
	list, listErr := q.conn.client.Do(ctx, "CLIENT", "LIST").Text()
	if listErr != nil {
		return nil, nil // best-effort: CLIENT LIST may be unavailable
	}
	return parseClientList(list, q.keys.ClientName("")), nil
}

// GetWorkersCount returns how many workers are connected to this queue.
func (q *Queue) GetWorkersCount(ctx context.Context) (int, error) {
	workers, err := q.GetWorkers(ctx)
	return len(workers), err
}

// GetDeduplicationJobID returns the job id currently holding a deduplication id,
// or "" if none.
func (q *Queue) GetDeduplicationJobID(ctx context.Context, id string) (string, error) {
	v, err := q.conn.client.Get(ctx, q.keys.Get("de")+":"+id).Result()
	if err == redis.Nil {
		return "", nil
	}
	return v, err
}

// RemoveDeduplicationKey clears a deduplication id, returning the keys removed.
func (q *Queue) RemoveDeduplicationKey(ctx context.Context, id string) (_ int64, err error) {
	ctx, span := q.tel.start(ctx, SpanKindInternal, "removeDeduplicationKey")
	defer func() { span.finish(err) }()
	return q.conn.client.Del(ctx, q.keys.Get("de")+":"+id).Result()
}

// GetDebounceJobID is a deprecated alias for GetDeduplicationJobID.
//
// Deprecated: use GetDeduplicationJobID.
func (q *Queue) GetDebounceJobID(ctx context.Context, id string) (string, error) {
	return q.GetDeduplicationJobID(ctx, id)
}

// RemoveDebounceKey is a deprecated alias for RemoveDeduplicationKey.
//
// Deprecated: use RemoveDeduplicationKey.
func (q *Queue) RemoveDebounceKey(ctx context.Context, id string) (int64, error) {
	return q.RemoveDeduplicationKey(ctx, id)
}

// parseClientList extracts CLIENT LIST rows whose name matches this queue's
// worker-client prefix.
func parseClientList(list, prefix string) []map[string]string {
	var out []map[string]string
	for _, line := range strings.Split(strings.TrimSpace(list), "\n") {
		if line == "" {
			continue
		}
		fields := make(map[string]string)
		for _, kv := range strings.Fields(line) {
			if k, v, ok := strings.Cut(kv, "="); ok {
				fields[k] = v
			}
		}
		if strings.HasPrefix(fields["name"], prefix) {
			out = append(out, fields)
		}
	}
	return out
}

// Name returns the queue name.
func (q *Queue) Name() string { return q.name }

// Close releases resources, closing only clients the queue owns (see connection.Close).
func (q *Queue) Close() error { return q.conn.Close() }
