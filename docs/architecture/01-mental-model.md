# 01 — The Mental Model

**The whole system is three roles talking through Redis.** If you hold onto that one idea,
every file in the repo slots into place. Let's build it up.

## The problem Asynq solves

Imagine a web request comes in and needs to send a welcome email. Sending email is slow and
can fail (the mail server might be down). You don't want the user's HTTP request to hang for
three seconds — or fail entirely — because of it. So you want to *hand the work off* to be
done later, in the background, reliably.

That "hand it off and do it later, reliably" is a **task queue** (also called a *job queue*
or *message queue* in this context). Asynq is one, built specifically for Go and backed by
Redis.

> **Jargon check — "broker":** In message-queue land, the *broker* is the middleman that
> stores messages and hands them out to consumers. In Asynq the broker is **Redis**. When
> the code says `base.Broker` (an interface) it means "the thing that stores and moves
> tasks", and the concrete implementation is `rdb.RDB`.

## The three roles

```mermaid
flowchart TB
    subgraph producers["PRODUCERS (put work in)"]
        Client["Client\nclient.go"]
        Scheduler["Scheduler\nscheduler.go"]
    end

    Broker[("BROKER = Redis\ninternal/rdb/rdb.go\nspeaks via internal/base")]

    subgraph consumers["CONSUMER (take work out)"]
        Server["Server\nserver.go + processor.go"]
    end

    Client -->|Enqueue| Broker
    Scheduler -->|Enqueue on cron| Broker
    Broker -->|Dequeue| Server
    Server -.->|retry / archive / complete| Broker
```

### 1. The Client — the producer

The `Client` is what your application code holds to enqueue work. Its job is small: take a
`Task` (a type name + a payload of bytes), apply options, and write it into Redis.

```53:60:asynq.go
// NewTask returns a new Task given a type name and payload data.
// Options can be passed to configure task processing behavior.
func NewTask(typename string, payload []byte, opts ...Option) *Task {
	return &Task{
		typename: typename,
		payload:  payload,
		headers:  nil,
		opts:     opts,
	}
}
```

Notice a `Task` is deliberately dumb: a `typename` string and an opaque `payload []byte`.
Asynq does **not** care what's in the payload — JSON, protobuf, gob, whatever you like. This
is a design choice (keep the library unopinionated about serialization) and you'll see the
`payload []byte` type flow all the way down to Redis untouched.

The moment of enqueue is `Client.EnqueueContext`. It decides *which of three doors* the task
goes through based on the options you passed:

```433:447:client.go
	now := time.Now()
	var state base.TaskState
	if opt.processAt.After(now) {
		err = c.schedule(ctx, msg, opt.processAt, opt.uniqueTTL)
		state = base.TaskStateScheduled
	} else if opt.group != "" {
		// Use zero value for processAt since we don't know when the task will be aggregated and processed.
		opt.processAt = time.Time{}
		err = c.addToGroup(ctx, msg, opt.group, opt.uniqueTTL)
		state = base.TaskStateAggregating
	} else {
		opt.processAt = now
		err = c.enqueue(ctx, msg, opt.uniqueTTL)
		state = base.TaskStatePending
	}
```

Read that `if/else` as the three ways a task can start life:
- **scheduled** — "run this later" (`ProcessAt`/`ProcessIn` in the future),
- **aggregating** — "hold this and batch it with siblings" (a `Group` was set),
- **pending** — "run this ASAP" (the default).

That's the entire producer side. Everything the client does is a thin wrapper around one of
these writes.

### 2. The Scheduler — the *periodic* producer

The `Scheduler` is just a Client on a timer. You register a task against a cron spec (e.g.
`"*/5 * * * *"` for every five minutes) and it enqueues that task on schedule. Internally it
literally wraps a `cron.Cron` and calls `client.Enqueue` when a job fires:

```181:195:scheduler.go
func (j *enqueueJob) Run() {
	if j.preEnqueueFunc != nil {
		j.preEnqueueFunc(j.task, j.opts)
	}
	info, err := j.client.Enqueue(j.task, j.opts...)
	if j.postEnqueueFunc != nil {
		j.postEnqueueFunc(info, err)
	}
```

Why is it a separate role and not just "use a Client in a loop"? Because periodic scheduling
has its own concerns — timezones, surviving restarts, not double-firing across a fleet — and
Asynq handles those. But conceptually: **Scheduler is a producer that fires on a clock.**

### 3. The Server — the consumer

The `Server` is the workhorse. You give it a `Handler` (your code that actually does the
work) and it spins up a pool of worker goroutines that pull tasks out of Redis and run them.

```638:651:server.go
type Handler interface {
	ProcessTask(context.Context, *Task) error
}

// The HandlerFunc type is an adapter to allow the use of
// ordinary functions as a Handler. If f is a function
// with the appropriate signature, HandlerFunc(f) is a
// Handler that calls f.
type HandlerFunc func(context.Context, *Task) error
```

This interface is intentionally modeled on `net/http.Handler` — `ProcessTask(ctx, task)`
mirrors `ServeHTTP(w, r)`. If you've written Go HTTP servers, the mental model transfers
directly: there's even a `ServeMux` (`servemux.go`) that routes task *types* to handlers the
same way `http.ServeMux` routes URL paths, and `MiddlewareFunc` for wrapping handlers.

The Server is much more than a dequeue loop, though. It's a small society of background
goroutines (the forwarder, recoverer, heartbeater, and friends) all cooperating. Doc
[04 — Server Anatomy](./04-server-anatomy.md) is dedicated to them.

## Why Redis in the middle?

Because Redis gives Asynq exactly the primitives a task queue needs, and gives them *fast*:

- **Lists** (`LPUSH`/`RPOPLPUSH`) → FIFO queues of pending task IDs.
- **Sorted sets** (`ZADD`/`ZRANGEBYSCORE`) → "run this at time T" — score by timestamp, then
  range-query for everything due. This is how scheduling, retries, and leases all work.
- **Hashes** → the task's actual data and metadata (`state`, `pending_since`, etc.).
- **Lua scripts** → *atomic* multi-key operations. This is the big one. A dequeue has to pop
  from one structure and push to another and update a hash and register a lease — all or
  nothing. Redis runs Lua scripts atomically, so Asynq expresses every state transition as a
  small Lua script and gets atomicity for free without distributed locks.

The whole [Redis Data Model](./02-redis-data-model.md) doc unpacks this, and it's where the
cleverness lives.

The tradeoff — the honest downside — is that "add a task" is a Redis write and "look for a
task" is Redis polling. Asynq deliberately **polls** rather than using Redis blocking pops,
which adds load to Redis; that decision and its reasoning are covered in
[Design Decisions](./07-design-decisions.md).

## One end-to-end trace

Let's follow a single "send email" task through the whole system so the roles connect:

```mermaid
sequenceDiagram
    participant App as Your app
    participant Cli as Client
    participant Redis
    participant Fwd as forwarder
    participant Proc as processor
    participant H as your Handler

    App->>Cli: Enqueue(emailTask)
    Cli->>Redis: LPUSH pending list (Lua, atomic)
    Note over Redis: task sits in {queue}:pending

    loop processor poll loop
        Proc->>Redis: Dequeue (RPOPLPUSH pending→active + lease)
        Redis-->>Proc: task message
    end
    Proc->>H: ProcessTask(ctx, task)
    alt success
        H-->>Proc: nil
        Proc->>Redis: Done (remove from active)
    else error
        H-->>Proc: err
        Proc->>Redis: Retry (active→retry set, score=retryAt)
        Note over Redis: later, forwarder moves it back
        Fwd->>Redis: ForwardIfReady (retry→pending when due)
    end
```

If a task was *scheduled* for the future instead of enqueued immediately, it starts in the
`scheduled` sorted set and the **forwarder** is what promotes it to `pending` once its time
arrives — the same mechanism that later re-activates a failed task waiting in the `retry`
set. One reusable idea (a due-time sorted set + a forwarder) powers scheduling *and* retries.

## What to take away

- **Producers write, the consumer reads, Redis is the only shared truth.** No process talks
  to another process directly.
- **A task is a dumb type-name + byte payload.** Serialization is your problem, which keeps
  Asynq flexible.
- **Every meaningful change is an atomic Lua script against Redis.** That's the substitute
  for locks and transactions in a distributed system.
- **State lives in Redis keys, and tasks move between those keys.** So the next thing to
  understand is *what those keys are* → [02 — The Redis Data Model](./02-redis-data-model.md).
