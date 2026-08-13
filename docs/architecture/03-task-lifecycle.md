# 03 — Task Lifecycle & State Machine

**A task is always in exactly one of seven states, and the whole system is machinery for
moving tasks between those states — atomically, and in the right order.** This doc is the map
of that state machine. If docs 01 and 02 told you the *pieces*, this one shows you the
*motion*.

## The seven states

They're defined once in `internal/base/base.go` and mirrored in the public API in `asynq.go`:

```46:54:internal/base/base.go
const (
	TaskStateActive TaskState = iota + 1
	TaskStatePending
	TaskStateScheduled
	TaskStateRetry
	TaskStateArchived
	TaskStateCompleted
	TaskStateAggregating // describes a state where task is waiting in a group to be aggregated
)
```

Here's what each one means in plain terms, and which Redis structure holds the task's ID
while it's there (from [doc 02](./02-redis-data-model.md)):

| State | Plain meaning | Lives in |
|-------|---------------|----------|
| **pending** | ready to run right now, waiting for a free worker | `{q}:pending` list |
| **active** | a worker is running it *right now* | `{q}:active` list |
| **scheduled** | enqueued for the future, not due yet | `{q}:scheduled` zset |
| **retry** | failed, waiting for its backoff delay before trying again | `{q}:retry` zset |
| **archived** | dead — gave up on it, kept only for inspection | `{q}:archived` zset |
| **completed** | succeeded and being *retained* for a while (opt-in) | `{q}:completed` zset |
| **aggregating** | held in a group, waiting to be batched with siblings | `{q}:g:<group>` zset |

## The full state machine

```mermaid
stateDiagram-v2
    [*] --> pending: Enqueue (now)
    [*] --> scheduled: Enqueue (ProcessAt future)
    [*] --> aggregating: Enqueue (Group set)

    scheduled --> pending: forwarder (due)
    aggregating --> pending: aggregator (batched)
    retry --> pending: forwarder (backoff elapsed)

    pending --> active: processor Dequeue

    active --> completed: success + Retention>0
    active --> [*]: success + no Retention (deleted)
    active --> retry: handler error, retries left
    active --> archived: retries exhausted / SkipRetry
    active --> pending: worker shutdown (requeue) / lease lost (recoverer)

    completed --> [*]: janitor (TTL expired)
    archived --> [*]: manual delete / capacity evicted
```

A few things worth pointing out in that diagram, because they're the parts that trip people
up:

- **Three entry points.** A task doesn't always start as `pending`. Where it starts is the
  producer-side `if/else` we saw in [doc 01](./01-mental-model.md).
- **`pending` is the funnel.** Everything eventually converges on `pending` before it can run
  — scheduled tasks, retried tasks, and aggregated tasks all get *forwarded* into pending.
  There is exactly one way to become `active`: get dequeued from the pending list.
- **`active` is the only place your code runs**, and it's the most interesting node because it
  has the most exits. Let's zoom into it.

## The heart: what happens in `active`

When the processor pulls a task, it becomes `active` and your `Handler` runs. The outcome of
that run is decided in one function, `handleFailedMessage` (plus the success path). This is
the single most important branch in the whole codebase:

```335:349:processor.go
func (p *processor) handleFailedMessage(ctx context.Context, l *base.Lease, msg *base.TaskMessage, err error) {
	if p.errHandler != nil {
		p.errHandler.HandleError(ctx, NewTaskWithHeaders(msg.Type, msg.Payload, msg.Headers), err)
	}
	switch {
	case errors.Is(err, RevokeTask):
		p.logger.Warnf("revoke task id=%s", msg.ID)
		p.markAsDone(l, msg)
	case msg.Retried >= msg.Retry || errors.Is(err, SkipRetry):
		p.logger.Warnf("Retry exhausted for task id=%s", msg.ID)
		p.archive(l, msg, err)
	default:
		p.retry(l, msg, err, p.isFailureFunc(err))
	}
}
```

Read that `switch` top to bottom — it's the failure policy of the entire library:

1. **`RevokeTask`** → the handler explicitly said "drop this, don't retry, don't keep it".
   Task is simply removed (treated like a silent success). This is an escape hatch for "this
   task is no longer relevant."
2. **retries exhausted, or `SkipRetry`** → give up. Move to `archived` so a human can inspect
   it later, but stop trying. `SkipRetry` is the handler saying "this error is permanent,
   don't waste retries on it" (e.g. a malformed payload — no number of retries will fix it).
3. **otherwise** → **retry**: schedule it to run again after a backoff delay.

And the success side:

```276:282:processor.go
func (p *processor) handleSucceededMessage(l *base.Lease, msg *base.TaskMessage) {
	if msg.Retention > 0 {
		p.markAsComplete(l, msg)
	} else {
		p.markAsDone(l, msg)
	}
}
```

Success has two flavors: if you asked for **retention** (`Retention(24*time.Hour)`), the task
moves to `completed` and hangs around for that long so you can look at its result; otherwise
it's just *deleted* — the common case, because most tasks don't need to leave a trace.

> **The subtle guard you'll see everywhere:** every one of these transition methods starts
> with `if !l.IsValid() { return }`, where `l` is the task's **lease**. That's the processor
> saying "if I've lost my lease on this task, I must NOT write to Redis — the recoverer now
> owns this task's fate." That single check is load-bearing for correctness under crashes,
> and it's the entire subject of [doc 05](./05-reliability-and-recovery.md).

## Transitions are atomic Lua scripts

Every arrow in the state diagram is implemented as a small Lua script in `internal/rdb/rdb.go`
so that the "remove from here, add to there, update the hash" happens as one indivisible
operation. The cleanest example is **dequeue** (`pending → active`):

```339:350:internal/rdb/rdb.go
var dequeueCmd = redis.NewScript(`
if redis.call("EXISTS", KEYS[2]) == 0 then
	local id = redis.call("RPOPLPUSH", KEYS[1], KEYS[3])
	if id then
		local key = ARGV[2] .. id
		redis.call("HSET", key, "state", "active")
		redis.call("HDEL", key, "pending_since")
		redis.call("ZADD", KEYS[4], ARGV[1], id)
		return redis.call("HGET", key, "msg")
	end
end
return nil`)
```

Walk it line by line — this tiny script is a masterclass in the whole design:

- `KEYS[2]` is the queue's `paused` key. `EXISTS ... == 0` means "only proceed if this queue
  is **not** paused." Pausing a queue is just setting that key; the dequeue script checks it
  first, so pausing takes effect instantly with zero extra machinery.
- `RPOPLPUSH KEYS[1] KEYS[3]` atomically pops a task ID off the *tail* of the pending list and
  pushes it onto the active list. `RPOPLPUSH` is the classic "reliable queue" primitive — the
  ID is never in a limbo where it belongs to neither list. If the script died right here, the
  ID would already be safely in `active`, and the recoverer would eventually rescue it.
- `HSET ... "state" "active"` and `HDEL ... "pending_since"` update the task's own hash to
  reflect its new state.
- `ZADD KEYS[4] ARGV[1] id` adds the task to the **lease** sorted set with a score of "now +
  30 seconds" — this registers the worker's time-bounded claim on the task. (Doc 05.)
- Finally it returns the `msg` bytes so the worker has the payload to run.

All of that is one atomic step. There's no window where a task is half-dequeued. Every other
transition (`retry`, `archive`, `forward`, `schedule`, ...) follows the same pattern: a
purpose-built Lua script that moves the ID and updates the hash together.

## Who drives each transition?

The state machine doesn't run itself — specific background actors push tasks along specific
edges. Here's the ownership map (each actor gets a full treatment in
[doc 04](./04-server-anatomy.md)):

```mermaid
flowchart TD
    Client -->|Enqueue| pending & scheduled & aggregating
    forwarder -->|due tasks| p1["scheduled/retry → pending"]
    aggregator -->|batch ready| p2["aggregating → pending"]
    processor -->|Dequeue| p3["pending → active"]
    processor -->|handler result| p4["active → completed/retry/archived/done"]
    recoverer -->|worker crashed| p5["orphaned active → retry/archived"]
    janitor -->|TTL expired| p6["completed → deleted"]
```

The elegant part: **producers and consumers never coordinate directly.** The forwarder
doesn't know who scheduled a task; the recoverer doesn't know which worker died. Each actor
just repeatedly asks Redis a simple question ("any due tasks?", "any expired leases?") and
acts on the answer. The state machine emerges from many independent loops sharing one Redis.

→ Next: [04 — Server Anatomy](./04-server-anatomy.md), where we meet each of those actors.
