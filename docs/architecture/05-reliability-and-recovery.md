# 05 — Reliability & Recovery

**Asynq guarantees at-least-once execution using a lease: a time-bounded claim a worker holds
on a task, kept alive by heartbeats. If the worker dies, the lease expires, and the recoverer
rescues the task.** That single mechanism — lease + heartbeat + recoverer — is how a task
survives a worker crash, a network partition, or a `kill -9`. This doc traces exactly how it
works, because it's the most important guarantee the library makes and the trickiest to get
right.

## What "at-least-once" means (and why not exactly-once)

> **At-least-once delivery:** every enqueued task runs *one or more* times. It will never be
> silently lost, but under failure it *might* run twice.

Asynq deliberately chooses at-least-once over exactly-once. Exactly-once across a network is
famously close to impossible without heavy coordination — if a worker finishes a task and
then crashes *before* it can tell Redis "done", nobody knows whether the work happened. Asynq
resolves that ambiguity by re-running, not by dropping. The practical consequence for you:
**make your handlers idempotent** (safe to run twice). That's the price of the guarantee, and
it's stated plainly in the README's feature list.

## The lease: a claim with an expiry date

When a worker dequeues a task, it doesn't get to keep it forever. It gets a **lease** — a
claim that's valid for 30 seconds. Recall from the dequeue Lua script in
[doc 03](./03-task-lifecycle.md) that dequeue does a `ZADD` into the lease sorted set with a
score of "now + 30s":

```25:26:internal/rdb/rdb.go
// LeaseDuration is the duration used to initially create a lease and to extend it thereafter.
const LeaseDuration = 30 * time.Second
```

So the `{q}:lease` sorted set is a list of "task ID → deadline by which its worker must prove
it's still alive." A task's presence in that set with a future score means "someone is
actively working on this, hands off."

On the Go side, that claim is represented by a `base.Lease` object, which is essentially a
deadline plus a notification channel:

```620:638:internal/base/base.go
// Lease is a time bound lease for worker to process task.
// It provides a communication channel between lessor and lessee about lease expiration.
type Lease struct {
	once sync.Once
	ch   chan struct{}

	Clock timeutil.Clock

	mu       sync.Mutex
	expireAt time.Time // guarded by mu
}
```

The `ch` channel is how the system tells the working goroutine "your lease is gone" — remember
the `case <-lease.Done():` arm in the processor's `select` from [doc 04](./04-server-anatomy.md).

## The heartbeat: proving you're still alive

A 30-second lease would be useless if it just expired on every task longer than 30 seconds.
The **heartbeater** keeps it alive: every 5 seconds it re-`ZADD`s every in-flight task with a
fresh "now + 30s" deadline. As long as the worker process is healthy and beating, its tasks'
leases keep sliding forward and never expire.

```186:201:heartbeat.go
	if err := h.broker.WriteServerState(&info, ws, h.interval*2); err != nil {
		h.logger.Errorf("Failed to write server state data: %v", err)
	}

	for qname, ids := range idsByQueue {
		expirationTime, err := h.broker.ExtendLease(qname, ids...)
		if err != nil {
			h.logger.Errorf("Failed to extend lease for tasks %v: %v", ids, err)
			continue
		}
		for _, id := range ids {
			if l := h.workers[id].lease; !l.Reset(expirationTime) {
				h.logger.Warnf("Lease reset failed for %s; lease deadline: %v", id, l.Deadline())
			}
		}
	}
```

The numbers are chosen with a safety margin: heartbeat every **5s**, lease valid for **30s**.
That's a 6× cushion — a worker can miss several heartbeats in a row (GC pause, brief network
hiccup) without losing its tasks. Only a *sustained* failure lets the lease lapse.

There's a subtle correctness detail in the heartbeater: before extending a lease, it checks
`w.lease.IsValid()`. If the lease already expired (this beat is running late), it does **not**
extend it — instead it calls `NotifyExpiration()` to tell the working goroutine to stop. This
prevents the nightmare scenario where a worker "revives" a lease that the recoverer has
already decided is dead and started reprocessing elsewhere.

```176:181:heartbeat.go
		// Check lease before adding to the set to make sure not to extend the lease if the lease is already expired.
		if w.lease.IsValid() {
			idsByQueue[w.msg.Queue] = append(idsByQueue[w.msg.Queue], id)
		} else {
			w.lease.NotifyExpiration() // notify processor if the lease is expired
		}
```

## The recoverer: the safety net

Now the payoff. A worker process crashes (`kill -9`, OOM, machine loses power). Its
heartbeater goroutine dies with it, so it stops extending leases. The task it was running is
still sitting in the `active` list and the `lease` set — but its lease deadline is now frozen
in the past and will never move forward.

Enter the **recoverer**, running (on *other*, healthy servers) once a minute. It asks Redis:
"give me every task whose lease expired more than 30 seconds ago":

```89:104:recoverer.go
func (r *recoverer) recoverLeaseExpiredTasks() {
	// Get all tasks which have expired 30 seconds ago or earlier to accommodate certain amount of clock skew.
	cutoff := time.Now().Add(-30 * time.Second)
	msgs, err := r.broker.ListLeaseExpired(cutoff, r.queues...)
	if err != nil {
		r.logger.Warnf("recoverer: could not list lease expired tasks: %v", err)
		return
	}
	for _, msg := range msgs {
		if msg.Retried >= msg.Retry {
			r.archive(msg, ErrLeaseExpired)
		} else {
			r.retry(msg, ErrLeaseExpired)
		}
	}
}
```

The recovered task is either retried (if it has retries left) or archived (if not), with the
error `ErrLeaseExpired`. Either way it leaves the `active` limbo and re-enters the normal
lifecycle. The task the crashed worker was holding is *not lost* — it runs again on a healthy
worker. That is the at-least-once guarantee, delivered.

Note the `-30 * time.Second` cutoff: the recoverer waits until a lease is expired *by a
margin* before acting. This tolerates clock skew between machines and avoids a race where a
worker's heartbeat is merely a little late. Reliability code is full of these "wait a bit
longer to be sure" buffers — they trade a few seconds of recovery latency for avoiding
false-positive double-runs.

## Putting the timeline together

```mermaid
sequenceDiagram
    participant W as Worker (dequeues task)
    participant HB as its heartbeater
    participant Redis
    participant Rec as recoverer (another server)

    W->>Redis: Dequeue → lease = now+30s
    loop every 5s while healthy
        HB->>Redis: ExtendLease → now+30s
    end
    Note over W,HB: 💥 worker crashes — heartbeats stop
    Note over Redis: lease deadline frozen in the past
    loop every 60s
        Rec->>Redis: ListLeaseExpired(cutoff = now-30s)
        Redis-->>Rec: [orphaned task]
        Rec->>Redis: Retry (or Archive)
    end
    Note over Redis: task back in retry → forwarder → pending → runs again
```

## The other half: don't write to Redis if you've lost the lease

The recoverer only works correctly if the *original* worker cooperates by **not** also writing
to Redis after its lease is gone. If both the crashed-then-recovered path *and* a
briefly-alive original worker tried to mutate the same task, you'd get corruption.

This is why every transition method in the processor begins with the same guard. Here's
`markAsDone`, but `retry`, `archive`, `markAsComplete`, and `requeue` all start identically:

```306:314:processor.go
func (p *processor) markAsDone(l *base.Lease, msg *base.TaskMessage) {
	if !l.IsValid() {
		// If lease is not valid, do not write to redis; Let recoverer take care of it.
		return
	}
	ctx, cancel := context.WithDeadline(context.Background(), l.Deadline())
	defer cancel()
	err := p.broker.Done(ctx, msg)
	// ...
```

Two things to notice:

1. **`if !l.IsValid() { return }`** — "I no longer hold a valid claim on this task, so I have
   no right to change its state. Whatever happens to it is the recoverer's call now." This
   prevents the double-write. It's a tiny check, but it's the linchpin that makes the whole
   lease/recoverer dance safe.
2. **`context.WithDeadline(..., l.Deadline())`** — even the acknowledgement write is bounded by
   the lease deadline. The worker won't sit indefinitely trying to write "done"; if it can't do
   so before its lease would expire, it stops and lets the recoverer handle it. This is the
   same reasoning behind the syncer's deadline-guarded retries from [doc 04](./04-server-anatomy.md).

## Graceful shutdown vs. crash — two different paths

It's worth distinguishing the *clean* case from the *crash* case, because Asynq handles them
differently:

- **Clean shutdown** (SIGTERM, `Shutdown()`): the processor stops pulling new tasks, gives
  in-flight tasks up to `ShutdownTimeout` (8s) to finish, and any that don't finish get
  **requeued** immediately (`p.requeue`) back to pending. Fast handoff, no waiting for a lease
  to expire. From `processor.exec`:

```238:242:processor.go
			case <-p.abort:
				// time is up, push the message back to queue and quit this worker goroutine.
				p.logger.Warnf("Quitting worker. task id=%s", msg.ID)
				p.requeue(lease, msg)
				return
```

- **Hard crash** (`kill -9`, power loss): no chance to requeue. The lease-expiry + recoverer
  path is the *only* thing that saves the task — and it does, at the cost of up to ~90s of
  latency (30s lease + 30s skew margin + up to 60s recoverer interval) before the task runs
  again.

So the lease mechanism is specifically the insurance policy for the *ungraceful* case. Clean
shutdowns don't need it; catastrophic failures depend entirely on it.

## Summary: the reliability contract

| If this happens... | ...this saves the task |
|--------------------|------------------------|
| Handler returns an error | `retry` → backoff → forwarder re-enqueues |
| Handler panics | `recover()` converts to error → same retry path |
| Task exceeds timeout/deadline | `ctx.Done()` → treated as failure → retry/archive |
| Clean server shutdown mid-task | `requeue` back to pending |
| Worker crashes / network partition | lease expires → **recoverer** retries/archives |
| Redis ack write fails transiently | **syncer** retries the write |

Everything routes back into the normal lifecycle. There is no path where an enqueued task
simply vanishes — which is exactly the promise "at-least-once" makes.

→ Next: [06 — Features Deep-Dive](./06-features-deep-dive.md) — priority, scheduling,
uniqueness, and group aggregation.
