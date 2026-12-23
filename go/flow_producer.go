package bullmq

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// FlowJob is a node in a job flow tree. A node with Children becomes a parent job
// (placed in waiting-children); leaves are added normally. Prefix overrides the
// producer prefix for that node's queue.
type FlowJob struct {
	Name      string
	QueueName string
	Data      any
	Opts      *JobOptions
	Children  []*FlowJob
	Prefix    string
}

// JobNode is the result of adding a flow: the created job and its children.
type JobNode struct {
	Job      *Job
	Children []*JobNode
}

// FlowQueueOptions carries what a flow applies to the nodes that belong to one
// queue. Upstream's shape is Omit<QueueOptions, 'connection' | 'prefix'>
// (flow-job.ts:48-51) of which only defaultJobOptions is ever read
// (flow-producer.ts:420); rust models that one field too
// (flow_producer.rs:150-156), and so does this.
type FlowQueueOptions struct {
	// DefaultJobOptions is merged into every node of the tree whose QueueName is
	// this entry's key, at any depth. Node options win per key — see
	// MergeJobOptions — except for the parent link, which is always structural.
	DefaultJobOptions *JobOptions
}

// FlowOpts is the optional second argument of FlowProducer.Add, mirroring
// upstream's `add(flow, opts?)` (flow-producer.ts:235). A FlowProducer has no
// defaults of its own in any port: policy is declared per queue, here, because one
// tree spans several queues.
type FlowOpts struct {
	// QueuesOptions is keyed by queue name. A queue with no entry is left alone.
	QueuesOptions map[string]FlowQueueOptions
}

// FlowProducer adds trees of parent/child jobs atomically. A parent completes only
// after all of its children have completed (the cascade is handled Redis-side by
// moveToFinished). Construct with the same options as Queue.
type FlowProducer struct {
	conn   *connection
	prefix string
	tel    Telemetry
}

// NewFlowProducer creates a flow producer.
func NewFlowProducer(opts ...Option) (*FlowProducer, error) {
	cfg := newConfig(opts...)
	conn, err := newConnectionFromConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &FlowProducer{conn: conn, prefix: cfg.prefix, tel: cfg.telemetry}, nil
}

// telFor builds the span helper for one queue. Unlike a Queue, a flow spans many
// queues, so the span-name prefix belongs to the node, not to the producer.
func (fp *FlowProducer) telFor(queueName string) telemetryHelper {
	return telemetryHelper{t: fp.tel, name: queueName}
}

// flowPlan is everything Add settles about a tree before the first attempt: the
// id and the effective options of every node. Both are decided once and read from
// here afterwards, so a retry re-adds exactly the same jobs, and neither is
// written back into the caller's FlowJob.
type flowPlan struct {
	ids  map[*FlowJob]string
	opts map[*FlowJob]*JobOptions
}

// newFlowPlan walks the tree once for ids and once for options.
func newFlowPlan(flow *FlowJob, queues map[string]FlowQueueOptions) *flowPlan {
	plan := &flowPlan{ids: make(map[*FlowJob]string), opts: make(map[*FlowJob]*JobOptions)}
	assignFlowIDs(flow, plan.ids)
	resolveFlowOptions(flow, queues, plan.opts)
	return plan
}

// resolveFlowOptions merges each node's options with the defaults of its queue,
// into a map keyed by node. It is a pre-pass rather than something addNode does on
// the way down for two reasons: the deduplication limits are checked before the
// transaction and must see the merged options, and the caller's tree may not be
// touched — python guards that invariant explicitly (flow_producer.py:103-107),
// while rust can mutate because it owns a clone (flow_producer.rs:1111-1116).
//
// A node whose queue has no entry keeps its own options, pointer and all, so a
// flow added without FlowOpts travels the path it did before.
func resolveFlowOptions(node *FlowJob, queues map[string]FlowQueueOptions, out map[*FlowJob]*JobOptions) {
	if node == nil {
		return
	}
	if defaults := queues[node.QueueName].DefaultJobOptions; defaults != nil {
		merged := MergeJobOptions(defaults, node.Opts)
		// The parent link is structural: it comes from the tree walk, or for the
		// root from its own options, and never from a queue's defaults — upstream
		// writes `parent: parent?.parentOpts` over the merge result
		// (flow-producer.ts:430), undefined included.
		merged.Parent = nil
		if node.Opts != nil {
			merged.Parent = node.Opts.Parent
		}
		out[node] = merged
	} else if node.Opts != nil {
		out[node] = node.Opts
	}
	for _, child := range node.Children {
		resolveFlowOptions(child, queues, out)
	}
}

// assignFlowIDs gives every node that has no explicit id one, up front. The ids
// must be decided before the first attempt: a retry has to re-add the very same
// jobs, which the add scripts recognise as duplicates (EXISTS on the job key)
// instead of enqueueing a second copy. Generating them inside addNode would make
// a retry produce a whole new tree. The caller's FlowJob is left untouched.
func assignFlowIDs(node *FlowJob, ids map[*FlowJob]string) {
	if node == nil {
		return
	}
	if node.Opts == nil || node.Opts.JobID == "" {
		ids[node] = genID()
	}
	for _, child := range node.Children {
		assignFlowIDs(child, ids)
	}
}

// hasDeduplication reports whether the options ask for deduplication, through the
// typed field or through Extra (long or short key), the way the parent-failure
// options are read.
func hasDeduplication(o *JobOptions) bool {
	if o == nil {
		return false
	}
	if o.Deduplication != nil {
		return true
	}
	_, long := o.Extra["deduplication"]
	_, short := o.Extra["de"]
	return long || short
}

// deduplicationReplace reports whether the options ask for the replace branch,
// through the typed field or through Extra (long or short key).
func deduplicationReplace(o *JobOptions) bool {
	if o == nil {
		return false
	}
	if o.Deduplication != nil && o.Deduplication.Replace {
		return true
	}
	for _, key := range []string{"deduplication", "de"} {
		if de, ok := o.Extra[key].(map[string]any); ok {
			if b, _ := de["replace"].(bool); b {
				return true
			}
		}
	}
	return false
}

// checkFlowDeduplication applies the two limits a flow puts on deduplication, both
// before the transaction so a rejected flow writes nothing at all:
//
//   - only the root may carry a deduplication id (ErrDeduplicationNotOnRoot) — a
//     deduplicated child never joins its parent's dependencies, leaving the tree
//     stuck while the add reports success;
//   - no node may ask for replace (ErrDeduplicationReplaceInFlow), which upstream
//     types out of flows altogether.
//
// It reads the effective options from the plan, not from the node: a
// deduplication id arriving from a queue's defaults strands the tree exactly as an
// explicit one would.
func checkFlowDeduplication(node *FlowJob, plan *flowPlan) error {
	if deduplicationReplace(plan.opts[node]) {
		return fmt.Errorf("%w: %q in queue %q", ErrDeduplicationReplaceInFlow, node.Name, node.QueueName)
	}
	for _, child := range node.Children {
		if hasDeduplication(plan.opts[child]) {
			return fmt.Errorf("%w: %q in queue %q", ErrDeduplicationNotOnRoot, child.Name, child.QueueName)
		}
		if err := checkFlowDeduplication(child, plan); err != nil {
			return err
		}
	}
	return nil
}

// Add inserts a whole flow tree in a single transaction and returns the job tree.
//
// opts is upstream's optional second argument (flow-producer.ts:235): it carries
// the per-queue default job options applied to the nodes of the tree. It is
// variadic only to stay source-compatible with Add(ctx, flow); passing more than
// one is a mistake, and reported as ErrInvalidConfig rather than half-applied.
func (fp *FlowProducer) Add(ctx context.Context, flow *FlowJob, opts ...FlowOpts) (*JobNode, error) {
	if len(opts) > 1 {
		return nil, fmt.Errorf("%w: Add accepts at most one FlowOpts, got %d", ErrInvalidConfig, len(opts))
	}
	var queues map[string]FlowQueueOptions
	if len(opts) == 1 {
		queues = opts[0].QueuesOptions
	}
	plan := newFlowPlan(flow, queues)

	if err := checkFlowDeduplication(flow, plan); err != nil {
		return nil, err
	}

	// The scripts must be in Redis before the transaction: inside MULTI, go-redis
	// cannot fall back from EVALSHA to EVAL, because it checks the error while the
	// command is still only queued.
	gen, err := fp.conn.scriptCache.ensure(ctx)
	if err != nil {
		return nil, err
	}

	var out *JobNode
	err = fp.telFor(flow.QueueName).trace(ctx, SpanKindProducer, "addFlow", func(ctx context.Context, span Span) error {
		if span != nil {
			span.SetAttributes(map[string]any{"bullmq.queue": flow.QueueName, "bullmq.flow.name": flow.Name})
		}
		tree, e := fp.addTree(ctx, flow, plan)
		if !isNoScriptErr(e) {
			out = tree
			return e
		}
		// Redis lost the script cache (restart, failover, SCRIPT FLUSH). Reload it
		// once for every caller that noticed, then replay the transaction — with the
		// same ids, so a partially applied attempt cannot become a second tree.
		if rerr := fp.conn.scriptCache.reload(ctx, gen); rerr != nil {
			return rerr
		}
		tree, e = fp.addTree(ctx, flow, plan)
		out = tree
		return e
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// flowCmd is one queued add together with what it was asked to do, so the reply
// can be judged against it: an add script echoes the id it was given, and any
// other id means the job was deduplicated onto an existing one.
type flowCmd struct {
	cmd       *redis.Cmd
	node      *JobNode
	jobID     string // the id we assigned to this node
	parentKey string // for the error message when the parent is genuinely missing
}

// flowParent is a parent touched by a flow insert, released (or not) once the
// whole tree is in the transaction.
type flowParent struct {
	key      string // the parent's job key
	queueKey string // its queue's qualified name, e.g. "bull:user"
	id       string
}

// flowTx collects what one attempt queues: the add of every node, and every
// distinct parent, in insertion order.
type flowTx struct {
	cmds    []*flowCmd
	parents []flowParent
	seen    map[string]bool
}

func (tx *flowTx) addParent(p *ParentOptions, key string) {
	if p == nil || key == "" || tx.seen[key] {
		return
	}
	tx.seen[key] = true
	tx.parents = append(tx.parents, flowParent{key: key, queueKey: p.Queue, id: p.ID})
}

// addTree runs one attempt: the whole tree in a single MULTI.
//
// Every add defers its parent's release, and each parent is then validated at the
// end of the same transaction (upstream #4944, redis-queue-backend.ts addFlow):
// the adds run one after another, so a child that already exists and is completed
// would otherwise release its parent while the siblings queued after it are not
// in the parent's dependencies yet.
func (fp *FlowProducer) addTree(ctx context.Context, flow *FlowJob, plan *flowPlan) (*JobNode, error) {
	var tree *JobNode
	tx := &flowTx{seen: make(map[string]bool)}
	var releases []*redis.Cmd
	if _, err := fp.conn.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		var e error
		tree, e = fp.addNode(ctx, pipe, tx, flow, nil, plan)
		if e != nil {
			return e
		}
		sc := newScripts(fp.conn, fp.prefix, flow.QueueName) // the release script takes explicit keys
		now := nowMillis()
		for _, p := range tx.parents {
			releases = append(releases, sc.enqueueReleaseParent(ctx, pipe, p.key, p.queueKey, p.id, now))
		}
		return nil
	}); err != nil && err != redis.Nil {
		// The release script replies nil, which go-redis reports as redis.Nil;
		// the adds always reply with a value, and each command is checked below.
		return nil, err
	}
	for _, cmd := range releases {
		if err := cmd.Err(); err != nil && err != redis.Nil {
			return nil, err
		}
	}

	byNode := make(map[*JobNode]*flowCmd, len(tx.cmds))
	for _, rec := range tx.cmds {
		byNode[rec.node] = rec
	}
	return resolveFlowResults(tree, byNode)
}

// resolveFlowResults reads what the scripts returned and shapes the tree to match
// what Redis actually holds.
//
// A deduplicated node returns the id of the job that already owns the key, having
// stored nothing — so the id is corrected (upstream does this for the root only,
// src/classes/flow-producer.ts:253-264; every node is corrected here because the
// results are all on hand and a stale id is a stale id wherever it sits) and its
// children are dropped: they were queued in the same MULTI against a parent key
// that never came into existence, so each of them returned -5 and none was
// created. Those -5s are the expected consequence of the short circuit; a -5 from
// a node whose parent was not deduplicated is still a real error.
func resolveFlowResults(node *JobNode, byNode map[*JobNode]*flowCmd) (*JobNode, error) {
	rec := byNode[node]
	if rec == nil {
		return node, nil
	}
	res, err := rec.cmd.Result()
	if err != nil {
		return nil, err
	}
	if code, ok := res.(int64); ok && code < 0 {
		return nil, finishedError(ScriptErrorCode(code), errorContext{
			jobID: rec.jobID, parentKey: rec.parentKey, command: "addJob",
		})
	}
	if id, ok := res.(string); ok && id != rec.jobID {
		node.Job.ID = id
		node.Children = nil
		return node, nil
	}
	for _, child := range node.Children {
		if _, err := resolveFlowResults(child, byNode); err != nil {
			return nil, err
		}
	}
	return node, nil
}

// addNode recursively adds a node and its children, threading parentOpts downward.
// Flow jobs get a generated id up-front so children can reference the parent before
// the pipeline executes.
func (fp *FlowProducer) addNode(ctx context.Context, pipe redis.Pipeliner, tx *flowTx, node *FlowJob, parent *ParentOptions, plan *flowPlan) (*JobNode, error) {
	prefix := node.Prefix
	if prefix == "" {
		prefix = fp.prefix
	}
	sc := newScripts(fp.conn, prefix, node.QueueName)
	tel := fp.telFor(node.QueueName)

	opts := JobOptions{}
	if o := plan.opts[node]; o != nil {
		opts = *o // the node's options, already merged with its queue's defaults
	}
	if parent != nil {
		opts.Parent = parent
	}
	if opts.JobID == "" {
		opts.JobID = plan.ids[node] // assigned once by Add, so a retry re-adds the same job
	}

	// One span per node, opened inside the parent node's span (and inside addFlow),
	// so the trace mirrors the tree and each job propagates its own span through tm.
	var out *JobNode
	err := tel.trace(ctx, SpanKindProducer, "addNode", func(ctx context.Context, span Span) error {
		q := &Queue{name: node.QueueName, prefix: prefix, conn: fp.conn,
			keys: NewQueueKeys(node.QueueName, prefix), scripts: sc, tel: tel}
		job, err := newJob(q, node.Name, node.Data, &opts)
		if err != nil {
			return err
		}
		tel.injectTM(ctx, job.opts)
		if span != nil {
			span.SetAttributes(map[string]any{"bullmq.queue": node.QueueName, "bullmq.job.name": node.Name, "bullmq.job.id": job.ID})
		}
		tx.addParent(opts.Parent, job.ParentKey)

		if len(node.Children) > 0 {
			cmd, err := sc.enqueueAddParentJob(ctx, pipe, job)
			if err != nil {
				return err
			}
			out = &JobNode{Job: job}
			tx.cmds = append(tx.cmds, &flowCmd{cmd: cmd, node: out, jobID: job.ID, parentKey: job.ParentKey})

			childParent := &ParentOptions{ID: job.ID, Queue: sc.keys.QualifiedName()}
			children := make([]*JobNode, 0, len(node.Children))
			for _, child := range node.Children {
				cn, err := fp.addNode(ctx, pipe, tx, child, childParent, plan)
				if err != nil {
					return err
				}
				children = append(children, cn)
			}
			out.Children = children
			return nil
		}

		cmd, err := sc.enqueueAddJob(ctx, pipe, job, true)
		if err != nil {
			return err
		}
		out = &JobNode{Job: job}
		tx.cmds = append(tx.cmds, &flowCmd{cmd: cmd, node: out, jobID: job.ID, parentKey: job.ParentKey})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Close releases resources, closing only clients the producer owns.
func (fp *FlowProducer) Close() error { return fp.conn.Close() }
