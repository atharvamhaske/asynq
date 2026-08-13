# 08 — Concurrency Patterns & Scalable Design

Asynq is, at its core, a concurrency program: dozens of goroutines running at once, plus many
server processes running at once across machines. What makes it *readable* is that it reuses a
small set of well-worn Go concurrency patterns over and over. This doc is a **catalog of those
patterns**, each pulled straight from this codebase, explained so you can recognize them here
and reach for them in your own code.

There are two levels of concurrency to keep separate in your head, and we'll cover both:

- **In-process concurrency** — goroutines and channels *inside one server*. This is idiomatic
  Go: semaphores, `select` fan-in, `WaitGroup`, `sync.Once`, confinement.
- **Distributed concurrency** — many *processes/machines* coordinating. This is done entirely
  through Redis + atomic Lua scripts, because ([doc 07](./07-design-decisions.md)) Redis is the
  only shared state.

> **Why this matters for "scalable functions":** scalability in Asynq doesn't come from clever
> lock-free algorithms. It comes from (1) capping in-process work so one server stays healthy,
> and (2) pushing all cross-process coordination into atomic Redis operations so you can add
> more servers without them stepping on each other. Every pattern below serves one of those two
> goals.

---

## Pattern 1: The counting semaphore as a channel

**The pattern:** limit how many things run at once using a buffered channel. Sending into it
"acquires" a slot; receiving "releases" one. When it's full, senders block — which throttles
you automatically, with no explicit pool or counter.

**Where:** the processor caps concurrent workers to `Config.Concurrency` this way.

```113:113:processor.go
		sema:              make(chan struct{}, params.concurrency),
```

```170:174:processor.go
func (p *processor) exec() {
	select {
	case <-p.quit:
		return
	case p.sema <- struct{}{}: // acquire token
```

The buffered channel of `struct{}` (a zero-byte type — you only care about the count, not the
value) *is* the concurrency limit. The genius is that back-pressure is free: when all
`Concurrency` slots are taken, `p.sema <- struct{}{}` simply blocks in the `select`, so the
processor stops dequeuing new work until a worker finishes and releases its slot with
`<-p.sema`. No mutex, no atomic counter, no worker-pool struct.

**The scalability point:** this is what keeps a single server from melting under load. It will
never run more than N handlers at once no matter how many tasks are waiting, so memory and
CPU stay bounded. You scale *out* (more servers), not *up* (unbounded goroutines).

**The same pattern, again:** the aggregator uses it to cap concurrent aggregation checks —
once you know the pattern you spot it instantly:

```119:127:aggregator.go
func (a *aggregator) exec(t time.Time) {
	select {
	case a.sema <- struct{}{}: // acquire token
		go a.aggregate(t)
	default:
		// If the semaphore blocks, then we are currently running max number of
		// aggregation checks. Skip this round and log warning.
		a.logger.Warnf("Max number of aggregation checks in flight. Skipping")
	}
}
```

Note the twist: it uses `select` with a `default` case, so instead of *blocking* when full it
*skips this round*. Same semaphore primitive, different overflow policy — block vs. drop. That
choice ("if I'm already maxed out, is it better to wait or to skip?") is worth internalizing;
it comes up constantly in real systems.

---

## Pattern 2: `select`-based fan-in — racing multiple outcomes

**The pattern:** use `select` to wait on several channels at once and act on whichever fires
first. This is how you compose independent signals (a result, a timeout, a cancellation, a
shutdown) into one decision point.

**Where:** the beating heart of the processor — one worker goroutine races four possible
outcomes:

```237:256:processor.go
			select {
			case <-p.abort:
				// time is up, push the message back to queue and quit this worker goroutine.
				p.logger.Warnf("Quitting worker. task id=%s", msg.ID)
				p.requeue(lease, msg)
				return
			case <-lease.Done():
				cancel()
				p.handleFailedMessage(ctx, lease, msg, ErrLeaseExpired)
				return
			case <-ctx.Done():
				p.handleFailedMessage(ctx, lease, msg, ctx.Err())
				return
			case resErr := <-resCh:
				if resErr != nil {
					p.handleFailedMessage(ctx, lease, msg, resErr)
					return
				}
				p.handleSucceededMessage(lease, msg)
			}
```

Four totally independent concerns — graceful shutdown (`p.abort`), lease loss (`lease.Done()`),
task timeout/cancel (`ctx.Done()`), and the actual handler result (`resCh`) — converge into
one place. The handler itself runs in a *separate* goroutine and reports back over `resCh`;
this `select` is the supervisor watching it. That separation (do the work over there, watch it
from here) is the only way to enforce a timeout on code you don't control — you can't
"interrupt" a running goroutine in Go, but you *can* stop waiting for it and move on.

**Why a buffered result channel?** `resCh := make(chan error, 1)` — buffered with capacity 1.
This matters: if the task times out and this `select` picks the `ctx.Done()` case, the handler
goroutine is still running and will eventually send to `resCh`. Because the channel is
buffered, that send *doesn't block forever* on a reader that's already gone — the goroutine can
finish and exit cleanly instead of leaking. An unbuffered channel here would be a goroutine
leak. This is a classic, easy-to-miss Go bug that the buffer size prevents.

---

## Pattern 3: The "actor" loop — `for { select { done / timer } }`

**The pattern:** a long-lived goroutine that owns one responsibility, driven by a timer, and
shut down via a `done` channel. This is the skeleton *every* background actor in
[doc 04](./04-server-anatomy.md) shares.

**Where:** the forwarder is the cleanest example, but recoverer, janitor, healthchecker, and
heartbeater are all the same shape:

```55:71:forwarder.go
func (f *forwarder) start(wg *sync.WaitGroup) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		timer := time.NewTimer(f.avgInterval)
		for {
			select {
			case <-f.done:
				f.logger.Debug("Forwarder done")
				return
			case <-timer.C:
				f.exec()
				timer.Reset(f.avgInterval)
			}
		}
	}()
}
```

Two channels, two behaviors: `timer.C` says "time to do a unit of work," `done` says "time to
stop." The `for` loop keeps the goroutine alive between ticks. This is the canonical Go pattern
for a periodic background worker, and its uniformity is a feature — once you've read one actor,
all nine are legible. Consistency *is* a form of maintainability.

**The scalability angle:** each actor polls Redis on its *own* independent interval, so they
naturally spread their load over time rather than all hitting Redis at once. And because they
share nothing but Redis, adding a second server just means a second set of these loops —
they'll discover and cooperate on the same queues without any additional wiring.

---

## Pattern 4: `sync.WaitGroup` for coordinated shutdown

**The pattern:** hand every goroutine the same `WaitGroup`; each does `wg.Add(1)` at start and
`defer wg.Done()` at exit; the owner calls `wg.Wait()` to block until all have finished.

**Where:** the Server launches all nine actors with one shared `wg`, then blocks on it during
shutdown:

```746:748:server.go
	srv.healthchecker.shutdown()
	srv.heartbeater.shutdown()
	srv.wg.Wait()
```

The `wg.Wait()` is what makes shutdown *actually graceful* — `Shutdown()` doesn't return until
every background goroutine has cleanly exited, so you get a real guarantee that nothing is
still touching Redis after the server "stops." Combined with the deliberate shutdown *ordering*
([doc 04](./04-server-anatomy.md)), this is textbook lifecycle management for a multi-goroutine
service.

---

## Pattern 5: `sync.Once` for exactly-once signaling

**The pattern:** guarantee an action happens at most once even under concurrent callers, using
`sync.Once`. Especially important for *closing a channel* — closing a channel twice panics, so
you need a guard.

**Where:** the processor's stop path, and the lease's expiration notification.

```127:136:processor.go
func (p *processor) stop() {
	p.once.Do(func() {
		p.logger.Debug("Processor shutting down...")
		// Unblock if processor is waiting for sema token.
		close(p.quit)
		// Signal the processor goroutine to stop processing tasks
		// from the queue.
		p.done <- struct{}{}
	})
}
```

`stop()` might be called from multiple paths (`Stop()` and `Shutdown()` both reach it), but
`close(p.quit)` must happen exactly once. `p.once.Do(...)` makes `stop()` idempotent — call it
five times, the body runs once. The comment even notes the second purpose: closing `p.quit`
*unblocks* the processor if it's currently parked on `p.sema <- struct{}{}`, because a closed
channel makes every `<-p.quit` in a `select` immediately ready. That's a common trick: **close
a channel to broadcast "stop" to any number of waiting goroutines at once.**

The `Lease` uses the same `sync.Once` to make its `Done()` channel safe to close exactly once,
no matter how many times expiration is detected:

```654:664:internal/base/base.go
func (l *Lease) NotifyExpiration() bool {
	if l.IsValid() {
		return false
	}
	l.once.Do(l.closeCh)
	return true
}

func (l *Lease) closeCh() {
	close(l.ch)
}
```

---

## Pattern 6: Goroutine confinement — avoid locks by not sharing

**The pattern:** instead of protecting shared state with a mutex, give it to *one* goroutine
and have everyone else communicate with that goroutine via channels. If only one goroutine
ever touches the data, no lock is needed. "Don't communicate by sharing memory; share memory by
communicating."

**Where:** the heartbeater owns the `workers` map. Other goroutines (the processor) never touch
it directly — they send messages over the `starting`/`finished` channels, and the heartbeater
goroutine mutates the map in response:

```134:139:heartbeat.go
			case w := <-h.starting:
				h.workers[w.msg.ID] = w

			case msg := <-h.finished:
				delete(h.workers, msg.ID)
```

The code documents the intent explicitly — this is a *chosen* discipline, not an accident:

```39:51:heartbeat.go
	// following fields are mutable and should be accessed only by the
	// heartbeater goroutine. In other words, confine these variables
	// to this goroutine only.
	started time.Time
	workers map[string]*workerInfo

	// state is shared with other goroutine but is concurrency safe.
	state *serverState

	// channels to receive updates on active workers.
	starting <-chan *workerInfo
	finished <-chan *base.TaskMessage
```

Because `workers` is confined to one goroutine, reads and writes to it need no synchronization
— the map is effectively single-threaded even though the *information* comes from many
goroutines. This is often simpler and faster than a `sync.Mutex` around a shared map, and it
sidesteps whole categories of race and deadlock bugs. Note the honest contrast in the same
struct: `state` genuinely *is* shared across goroutines, so it's wrapped to be concurrency-safe
(next pattern). The author picked the right tool per field.

---

## Pattern 7: When you *do* share — the mutex-guarded type

**The pattern:** when state genuinely must be touched by many goroutines, wrap it in a type
whose methods hold a mutex, so callers can't forget to lock. The lock lives *with* the data.

**Where:** `base.Cancelations` — a map of task-ID → cancel func, read by the subscriber
goroutine and written by every worker goroutine, so it truly is shared:

```583:618:internal/base/base.go
// Cancelations is a collection that holds cancel functions for all active tasks.
//
// Cancelations are safe for concurrent use by multiple goroutines.
type Cancelations struct {
	mu          sync.Mutex
	cancelFuncs map[string]context.CancelFunc
}

// ...

// Add adds a new cancel func to the collection.
func (c *Cancelations) Add(id string, fn context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancelFuncs[id] = fn
}
```

The pattern to copy: keep the `mu` and the map *private*, and only expose `Add`/`Delete`/`Get`
methods that lock. Callers literally cannot access the map without going through a locked
method — the type makes misuse impossible rather than merely discouraged. Contrast with Pattern
6: use confinement when you *can* (one owner), use a guarded type when you *must* (many owners).
Knowing which situation you're in is the actual skill.

---

## Pattern 8: `context.Context` for cancellation & deadline propagation

**The pattern:** thread a `context.Context` through your call tree to propagate cancellation and
deadlines. Cancel the parent → every operation watching that context stops.

**Where:** the processor builds a per-task context carrying the deadline, registers its
`cancel` func so the subscriber can trigger it remotely, and passes it into the handler:

```205:210:processor.go
			ctx, cancel := asynqcontext.New(p.baseCtxFn(), msg, deadline)
			p.cancelations.Add(msg.ID, cancel)
			defer func() {
				cancel()
				p.cancelations.Delete(msg.ID)
			}()
```

This single `ctx` is the wire that connects three separate concerns: (1) the task's
timeout/deadline (baked into the context, fires `ctx.Done()`), (2) remote cancellation (the
subscriber calls the registered `cancel`), and (3) cleanup (`defer cancel()` guarantees
resources are freed when the worker exits, no matter which path it took). The `defer cancel()`
is non-negotiable Go hygiene — a context you create and never cancel leaks its timer goroutine.

Even the `ResultWriter` respects the context, refusing to write results for a task whose
context is already done:

```575:582:asynq.go
func (w *ResultWriter) Write(data []byte) (n int, err error) {
	select {
	case <-w.ctx.Done():
		return 0, fmt.Errorf("failed to write task result: %w", w.ctx.Err())
	default:
	}
	return w.broker.WriteResult(w.qname, w.id, data)
}
```

---

## Pattern 9: Dependency injection of the clock (testable concurrency)

**The pattern:** never call `time.Now()` directly in logic you want to test. Depend on a
`Clock` interface instead, inject a real clock in production and a fake one in tests. This lets
tests control time deterministically — essential when your correctness depends on timing
(leases, backoff, scheduling).

**Where:** `internal/timeutil` defines the seam, and it's injected throughout (`processor`,
`heartbeater`, `rdb`, `Lease` all hold a `Clock`):

```21:29:internal/timeutil/timeutil.go
type Clock interface {
	Now() time.Time
}

func NewRealClock() Clock { return &realTimeClock{} }

type realTimeClock struct{}

func (_ *realTimeClock) Now() time.Time { return time.Now() }
```

```33:47:internal/timeutil/timeutil.go
// A SimulatedClock is a concrete Clock implementation that doesn't "tick" on its own.
// Time is advanced by explicit call to the AdvanceTime() or SetTime() functions.
// This object is concurrency safe.
type SimulatedClock struct {
	mu sync.Mutex
	t  time.Time // guarded by mu
}
```

Why this belongs in a concurrency doc: time-dependent concurrent code is *notoriously* flaky to
test (a test that does `time.Sleep(30 * time.Second)` to wait for a lease is slow and racy).
With an injectable clock, a test can call `clock.AdvanceTime(31 * time.Second)` and instantly,
deterministically, put the system into the "lease expired" state — no sleeping, no flakiness.
`SimulatedClock` itself is mutex-guarded (Pattern 7) because tests may advance time from a
different goroutine than the one reading it.

---

## Pattern 10: The distributed semaphore — scaling *across* processes

Everything so far limits concurrency *within one process*. But what if you have 10 servers and
need "at most 5 of these tasks run across the *entire fleet* at once" (e.g. to protect a
downstream API with a global rate limit)? An in-process channel can't do that — the servers
don't share memory.

**The pattern:** implement the semaphore in Redis, where all processes *do* share state, using
an atomic Lua script. `x/rate/semaphore.go` is a self-contained masterclass:

```49:59:x/rate/semaphore.go
var acquireCmd = redis.NewScript(`
redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", tonumber(ARGV[2])-1)
local count = redis.call("ZCARD", KEYS[1])

if (count < tonumber(ARGV[1])) then
     redis.call("ZADD", KEYS[1], ARGV[3], ARGV[4])
     return 'true'
else
     return 'false'
end
`)
```

Read the script — it's the same "counting semaphore" idea as Pattern 1, but every part is
adapted for a distributed, failure-prone world:

- The semaphore is a **sorted set** where each held token is a member (the task ID) scored by
  its **deadline**. `ZCARD` (the count) is the number of tokens currently held across *all*
  servers.
- **Acquire** = "if fewer than max tokens are held, `ZADD` myself and return true." Atomic, so
  two servers can't both slip in as the Nth holder — the Lua script serializes them.
- The first line, `ZREMRANGEBYSCORE ... -inf, now-1`, is the crucial reliability trick: it
  **auto-expires tokens whose deadline has passed**. This is the distributed analogue of the
  lease from [doc 05](./05-reliability-and-recovery.md). Why? Because a remote process might
  crash *while holding a token* and never call `Release`. In-process, a `defer` guarantees
  release; across processes, there are no defers — a crashed machine just vanishes. So the token
  must carry its own expiry, and every `Acquire` sweeps out the dead ones. The API even enforces
  this by requiring the context to have a deadline:

```66:72:x/rate/semaphore.go
// The context.Context passed to Acquire must have a deadline set,
// this ensures that token is released if the job goroutine crashes and does not call Release.
func (s *Semaphore) Acquire(ctx context.Context) (bool, error) {
	d, ok := ctx.Deadline()
	if !ok {
		return false, fmt.Errorf("provided context must have a deadline")
	}
```

This is the single most important idea for scalable distributed code in the whole codebase:
**in-process, you release resources with `defer`; across processes, you can't trust anyone to
clean up, so every claim must self-expire.** The lease, the heartbeat TTLs, the aggregation-set
timeout, and this semaphore are all the same principle applied in different places.

---

## The two-layer mental model, summarized

| Concern | In-process (one server) | Distributed (many servers) |
|---------|-------------------------|----------------------------|
| Limit concurrency | buffered channel semaphore (P1) | Redis sorted-set semaphore (P10) |
| Mutual exclusion | `sync.Mutex` / confinement (P6, P7) | atomic Lua script |
| "Stop / cancel" signal | close a channel, `context` (P5, P8) | Redis pub/sub, key existence |
| Clean up on failure | `defer` | self-expiring TTL / lease |
| Wait for completion | `sync.WaitGroup` (P4) | poll a Redis structure |

The left column is ordinary Go. The right column is the *same ideas* re-expressed against Redis
because there's no shared memory across processes. Asynq's whole scalability story is: **use the
left column to keep each server healthy and bounded, and the right column to let any number of
those servers cooperate safely.** Master both columns and you can build systems that scale from
one process to a fleet without rethinking the design.

---

## Where to look next in the code

To see these patterns live, read in this order:

1. `processor.go` — Patterns 1, 2, 5, 8 all in ~100 lines. The densest concurrency file.
2. `forwarder.go` / `janitor.go` — Pattern 3 at its simplest.
3. `heartbeat.go` — Pattern 6 (confinement) with an explicit design comment.
4. `internal/base/base.go` (`Cancelations`, `Lease`) — Patterns 5 and 7.
5. `x/rate/semaphore.go` — Pattern 10, the distributed leap. Small enough to read in full.

← Back to the [architecture index](./README.md).
