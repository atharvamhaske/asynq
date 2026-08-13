# 06 — Features Deep-Dive

The core loop (enqueue → dequeue → run → retry/ack) is only half of Asynq. The other half is
a set of features that make it usable in production: **priority queues, scheduling, retry
backoff, uniqueness/deduplication, and group aggregation.** This doc explains how each is
implemented on top of the same Redis primitives you've already met — the recurring lesson is
that almost every feature is "a sorted set + a small Lua script," reused in a new costume.

---

## 1. Weighted & strict priority queues

**The problem:** you have `critical`, `default`, and `low` queues. You want critical tasks to
usually go first — but you *don't* want low-priority tasks to starve (never run because
higher queues are always busy).

**How Asynq solves it — weighted priority.** You give each queue a weight:

```245:249:README.md
            Queues: map[string]int{
                "critical": 6,
                "default":  3,
                "low":      1,
            },
```

The processor turns those weights into a *probabilistic* ordering. Every time it dequeues, it
builds a candidate list where each queue appears as many times as its weight, then **shuffles
it**:

```411:418:processor.go
	var names []string
	for qname, priority := range p.queueConfig {
		for i := 0; i < priority; i++ {
			names = append(names, qname)
		}
	}
	rand.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
	return uniq(names, len(p.queueConfig))
```

So with weights 6/3/1, the list is `[critical×6, default×3, low×1]`, shuffled. The dequeue
then tries queues in that shuffled order. Over many iterations, critical is checked first ~60%
of the time, default ~30%, low ~10% — but low is *never* zero, so it can't starve. This is the
elegant bit: priority is achieved with a weighted shuffle, not a strict ordering, precisely to
avoid starvation.

**Strict priority** is the opt-out. Set `StrictPriority: true` and the processor uses a fixed
descending order instead of shuffling — higher queues are *always* drained before lower ones
even touch a worker:

```96:99:processor.go
	orderedQueues := []string(nil)
	if params.strictPriority {
		orderedQueues = sortByPriority(queues)
	}
```

There's also a neat micro-optimization: weights are normalized by their GCD (`normalizeQueues`
divides `10/5/5` down to `2/1/1`) so the candidate list stays small. And the dequeue Lua
script *itself* checks the `paused` key first, so a paused queue is skipped even if it's
highest priority — pause and priority compose cleanly because they're handled at different
layers.

```mermaid
flowchart LR
    cfg["weights 6/3/1"] --> build["build list:\ncritical×6, default×3, low×1"]
    build --> shuffle["rand.Shuffle"]
    shuffle --> uniq["dedupe → try order"]
    uniq --> dq["Dequeue tries each\nqueue in that order"]
```

---

## 2. Scheduling — "run this later"

**How it works:** a scheduled task's ID goes into the `{q}:scheduled` sorted set with its
**score set to the target Unix time**. Nothing runs it yet. The forwarder, once a due-time
arrives, promotes it to `pending`.

You already saw the promotion script in [doc 03](./03-task-lifecycle.md) — `forwardCmd` does
`ZRANGEBYSCORE ... -inf <now>` to grab everything due and moves it. The exact same sorted-set
+ forwarder pattern serves *two* features at once:

- **`scheduled`** — tasks you deliberately deferred with `ProcessAt`/`ProcessIn`.
- **`retry`** — tasks that failed and are waiting out their backoff delay.

Both are "IDs scored by a future timestamp, swept into pending when their time comes." One
mechanism, two use cases. That reuse is why the forwarder handles both `scheduled` and `retry`
sets in its loop — they're structurally identical.

> **Two layers of scheduling.** Don't confuse the *forwarder* (moves already-enqueued future
> tasks into pending) with the *Scheduler* (`scheduler.go`, a cron engine that *creates* tasks
> on a recurring spec). The Scheduler is a producer; the forwarder is a server-side promoter.
> A cron task fires → Scheduler enqueues it (maybe as pending, maybe scheduled) → forwarder
> eventually moves it to pending if it was future-dated. Different jobs, easy to mix up.

---

## 3. Retry with exponential backoff

When a task fails and has retries left, it goes to the `retry` set scored by *when* to retry.
That "when" comes from the retry-delay function. The default is exponential backoff with
jitter, borrowed from Sidekiq:

```399:405:server.go
func DefaultRetryDelayFunc(n int, e error, t *Task) time.Duration {
	// Formula taken from https://github.com/mperham/sidekiq.
	s := int(math.Pow(float64(n), 4)) + 15 + (rand.IntN(30) * (n + 1))
	return time.Duration(s) * time.Second
}
```

Two design choices worth understanding:

- **`n^4` growth** means delays climb steeply: retry 1 ≈ 15s, retry 2 ≈ 30s, retry 3 ≈ 100s,
  retry 15 ≈ 14 hours. A failing task backs off fast so it stops hammering a struggling
  downstream dependency.
- **`+ rand.IntN(30) * (n+1)` jitter** spreads retries out. If 1,000 tasks all failed at once
  (e.g. a database blipped), you do *not* want them all retrying at the exact same second and
  re-crushing it — the "thundering herd." Jitter smears them across a window.

You can fully override this with `Config.RetryDelayFunc`. The max retry count per task is
25 by default (`defaultMaxRetry` in `client.go`); when `Retried >= Retry` the task is archived
instead — the branch you saw in `handleFailedMessage` ([doc 03](./03-task-lifecycle.md)).

---

## 4. Uniqueness — deduplication

**The problem:** you enqueue "generate daily report for user 42" from three places and only
want it to run once.

**How Asynq solves it:** the `Unique(ttl)` option computes a deterministic **uniqueness key**
from the task's queue + type + payload, and uses Redis to hold a lock on that key for the TTL:

```199:206:internal/base/base.go
// UniqueKey returns a redis key with the given type, payload, and queue name.
func UniqueKey(qname, tasktype string, payload []byte) string {
	if payload == nil {
		return QueueKeyPrefix(qname) + "unique:" + tasktype + ":"
	}
	checksum := md5.Sum(payload)
	return QueueKeyPrefix(qname) + "unique:" + tasktype + ":" + hex.EncodeToString(checksum[:])
}
```

The enqueue-unique Lua script does a `SET ... NX` (set-if-not-exists) on that key. If the key
already exists, another identical task is already in flight → the enqueue is rejected with
`ErrDuplicateTask`. When the task completes (or the TTL expires), the lock releases and an
identical task may be enqueued again.

Note the semantics carefully, because they surprise people: uniqueness is a **lock with a
timeout**, not a permanent guarantee. It says "no duplicate *within this TTL window*", and the
uniqueness is based purely on `queue + type + md5(payload)` — change one byte of payload and
it's considered a different task. The MD5 is just to keep the key length bounded regardless of
payload size.

---

## 5. Group aggregation — batching

This is the most sophisticated feature, so it gets the most space. **The goal:** instead of
processing 100 "user clicked" events as 100 separate tasks, batch them into one task with all
100 events — far more efficient for things like bulk notifications or analytics rollups.

### The flow

```mermaid
flowchart TB
    e1["Enqueue w/ Group('notify')"] --> g["{q}:g:notify zset\n(state: aggregating)"]
    e2["Enqueue w/ Group('notify')"] --> g
    e3["Enqueue w/ Group('notify')"] --> g
    g -->|AggregationCheck: criteria met| set["aggregation set\n(frozen batch)"]
    set -->|ReadAggregationSet| agg["GroupAggregator.Aggregate()\nyour code: N tasks → 1 task"]
    agg -->|Enqueue| pending["{q}:pending\n(one combined task)"]
```

A task with a `Group` option doesn't go to pending — it goes to a per-group sorted set in the
`aggregating` state and *waits*. The **aggregator** actor ([doc 04](./04-server-anatomy.md))
periodically runs an `AggregationCheck` on each group, and when a batching condition is met, it
freezes the current members into an immutable "aggregation set," hands them to your
`GroupAggregator` to combine into one task, and enqueues that single task.

### The three trigger conditions

The clever part is *when* to fire the batch. There are three independent triggers, all
evaluated in one Lua script (`aggregationCheckCmd`, `internal/rdb/rdb.go`):

```1144:1151:internal/rdb/rdb.go
// aggregationCheckCmd checks the given group for whether to create an aggregation set.
// An aggregation set is created if one of the aggregation criteria is met:
// 1) group has reached or exceeded its max size
// 2) group's oldest task has reached or exceeded its max delay
// 3) group's latest task has reached or exceeded its grace period
```

Understanding *why there are three* is the whole point:

- **`GroupMaxSize`** — "don't let a batch grow unbounded." Fire as soon as N tasks pile up,
  regardless of time. Protects memory and keeps batches a sane size.
- **`GroupMaxDelay`** — "don't make the *oldest* task wait forever." Even if tasks keep
  trickling in, once the first task in the batch has waited this long, fire. Bounds latency.
- **`GroupGracePeriod`** — the smart default. "Fire once things go quiet." The grace period
  resets every time a *new* task joins the group. So a bursty stream keeps the batch open and
  growing; once the stream pauses for `GroupGracePeriod`, the batch closes. This naturally
  groups related activity — exactly what you want.

The grace period is checked against the *latest* entry's timestamp (`ZREVRANGE ... 0 0`), which
is what makes "reset on each new arrival" work:

```1209:1212:internal/rdb/rdb.go
local latestEntry = redis.call("ZREVRANGE", KEYS[1], 0, 0, "WITHSCORES")
local latestEntryScore = tonumber(latestEntry[2])
local gracePeriodStartTime = currentTime - tonumber(ARGV[3])
if latestEntryScore <= gracePeriodStartTime then
```

### Why "freeze into an aggregation set" instead of aggregating in place?

Because aggregation isn't instant — your `GroupAggregator.Aggregate` runs in Go, then a task
gets enqueued, then the group is cleaned up. During that window, *new* tasks might arrive for
the same group. By atomically moving the current members into a separate, immutable
aggregation set (and giving it a 2-minute timeout), Asynq cleanly separates "the batch being
processed now" from "new tasks accumulating for the next batch." And if the server crashes
mid-aggregation, the recoverer reclaims stale aggregation sets (`ReclaimStaleAggregationSets`)
back into the group — so a batch is never lost, consistent with the at-least-once guarantee
from [doc 05](./05-reliability-and-recovery.md).

---

## The recurring pattern

Step back and notice how little *new* machinery each feature needed:

| Feature | Redis structure | Trigger |
|---------|-----------------|---------|
| Priority | multiple pending lists | weighted shuffle at dequeue |
| Scheduling | `scheduled` zset (score = run time) | forwarder sweep |
| Retry backoff | `retry` zset (score = retry time) | forwarder sweep |
| Uniqueness | `unique:*` key with TTL | `SET NX` at enqueue |
| Aggregation | `g:<name>` zset + aggregation set | aggregator check (3 conditions) |

Almost everything is **"a sorted set scored by time, swept by a background actor,"** or **"a
key with a TTL."** Learn those two shapes and the whole feature set stops feeling like a
grab-bag and starts feeling like variations on a theme. That economy of mechanism is itself a
design decision — which is where we go next.

→ Next: [07 — Design Decisions](./07-design-decisions.md).
