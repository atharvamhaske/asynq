# 04 — Server Anatomy

**A `Server` isn't one loop — it's nine independent goroutines ("actors"), each owning one
job, all wired together with channels and a shared Redis broker.** `NewServer` is basically a
factory that constructs these nine and hands them their dependencies; `Start` launches them;
`Shutdown` stops them in a carefully chosen order. This doc introduces the whole cast and
shows how they cooperate.

Think of it like a small kitchen: one cook actually plates food (the processor), and a bunch
of support staff keep the kitchen running — someone restocks the line (forwarder), someone
watches for dropped plates (recoverer), someone posts "we're open" on the door (heartbeater),
someone clears expired leftovers (janitor). No single actor is complicated; the *system*
behavior comes from them running concurrently.

## The cast

```mermaid
flowchart TB
    subgraph Server
        processor["processor\nthe one that runs your Handler"]
        forwarder["forwarder\nscheduled/retry → pending when due"]
        recoverer["recoverer\nrescues tasks from crashed workers"]
        heartbeater["heartbeater\npublishes liveness + extends leases"]
        subscriber["subscriber\nlistens for cancel signals (pub/sub)"]
        syncer["syncer\nretries failed Redis writes"]
        healthchecker["healthchecker\npings Redis for your callback"]
        janitor["janitor\ndeletes expired completed tasks"]
        aggregator["aggregator\nbatches grouped tasks"]
    end
    Redis[("Redis")]
    processor <--> Redis
    forwarder --> Redis
    recoverer --> Redis
    heartbeater --> Redis
    subscriber <--> Redis
    syncer --> Redis
    janitor --> Redis
    aggregator --> Redis
```

You can see all nine being constructed and then started together in `server.go`:

```691:700:server.go
	srv.heartbeater.start(&srv.wg)
	srv.healthchecker.start(&srv.wg)
	srv.subscriber.start(&srv.wg)
	srv.syncer.start(&srv.wg)
	srv.recoverer.start(&srv.wg)
	srv.forwarder.start(&srv.wg)
	srv.processor.start(&srv.wg)
	srv.janitor.start(&srv.wg)
	srv.aggregator.start(&srv.wg)
```

Each `start` takes the same `*sync.WaitGroup` — that shared wait group is how `Shutdown`
later blocks until *every* actor has cleanly exited. Let's go through them, heaviest first.

## The processor — the only one that matters to your code

The processor is the actor that pulls tasks and runs your `Handler`. Everything else exists to
support it. Its core loop is dead simple: acquire a slot, dequeue, run.

```170:198:processor.go
func (p *processor) exec() {
	select {
	case <-p.quit:
		return
	case p.sema <- struct{}{}: // acquire token
		qnames := p.queues()
		msg, leaseExpirationTime, err := p.broker.Dequeue(qnames...)
		switch {
		case errors.Is(err, errors.ErrNoProcessableTask):
			p.logger.Debug("All queues are empty")
			// ... sleep a bit and try again ...
			jitter := rand.N(p.taskCheckInterval)
			time.Sleep(p.taskCheckInterval/2 + jitter)
			<-p.sema // release token
			return
		case err != nil:
			// ... log and release ...
			<-p.sema // release token
			return
		}

		lease := base.NewLease(leaseExpirationTime)
		deadline := p.computeDeadline(msg)
		p.starting <- &workerInfo{msg, time.Now(), deadline, lease}
		go func() {
			// ... run the handler in its own goroutine ...
		}()
	}
}
```

Two design ideas are packed in here:

**1. Concurrency is a counting semaphore, not a worker pool.** `p.sema` is a buffered channel
of size `Concurrency`. To start a task you must send into it (acquire a token); when the task
finishes you receive from it (release). If all tokens are taken, `p.sema <- struct{}{}` blocks
and the loop naturally stops dequeuing more work. This is the idiomatic Go way to cap
concurrency — no explicit pool, the channel *is* the limiter.

```113:113:processor.go
		sema:              make(chan struct{}, params.concurrency),
```

**2. It polls, and it sleeps when idle.** When all queues are empty, it doesn't hammer Redis —
it sleeps `taskCheckInterval/2 + jitter`. The jitter (randomness) matters: if you run 50
workers, you don't want all 50 waking up at the same instant and stampeding Redis. Staggering
them spreads the load. (Why poll at all instead of a blocking pop? See
[doc 07](./07-design-decisions.md) — it's a conscious tradeoff.)

Once a task is dequeued, the handler runs in its *own* goroutine, and the processor uses a
`select` to race several outcomes against each other:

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

Read this as "whichever happens first wins":
- `p.abort` — the server is shutting down and the grace period expired → **requeue** the task
  so another worker gets it.
- `lease.Done()` — we lost our lease (missed heartbeats) → treat as failure; the recoverer may
  already be handling it elsewhere.
- `ctx.Done()` — the task's timeout/deadline hit, or someone canceled it → failure.
- `resCh` — the handler actually returned → success or failure based on the error.

This `select` is where task timeout, cancelation, lease expiry, and graceful shutdown all
converge into one place. It's worth staring at.

### Panics don't take down the process

Your handler might panic. `perform` wraps the call in a `recover()` so one bad task can't
crash the whole worker:

```424:447:processor.go
func (p *processor) perform(ctx context.Context, task *Task) (err error) {
	defer func() {
		if x := recover(); x != nil {
			p.logger.Errorf("recovering from panic. See the stack trace below for details:\n%s", string(debug.Stack()))
			// ... find the file:line that panicked ...
			err = &errors.PanicError{
				ErrMsg: errMsg,
			}
		}
	}()
	return p.handler.ProcessTask(ctx, task)
}
```

A panic is converted into a normal error, which then flows into the same
`handleFailedMessage` retry/archive logic. So a panicking task is just a failing task — it
gets retried, not lost. That's a deliberate reliability choice.

## The support actors

Each of these is a tiny goroutine with the same skeleton: a `time.Timer`/`Ticker`, a `select`
on `done` (shutdown) vs `timer.C` (do work), and one method that does the work. Once you've
read one, you've read them all — so here's what each one *is for*:

### forwarder — the promoter
Every `DelayedTaskCheckInterval` (default 5s) it asks Redis to move any `scheduled` or `retry`
tasks whose time has come into `pending`. It's the actor that makes "run later" and "retry
after backoff" actually happen.

```73:77:forwarder.go
func (f *forwarder) exec() {
	if err := f.broker.ForwardIfReady(f.queues...); err != nil {
		f.logger.Errorf("Failed to forward scheduled tasks: %v", err)
	}
}
```

### recoverer — the safety net
Every minute it looks for tasks whose lease expired more than 30 seconds ago — i.e. tasks
that were `active` on a worker that then crashed or got partitioned — and retries or archives
them. This is the actor that delivers on the at-least-once promise. It's the whole story of
[doc 05](./05-reliability-and-recovery.md).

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

### heartbeater — the pulse
Every 5s it does two things: writes this server's info (host, PID, active worker count) to
Redis so tools can see it's alive, **and** extends the lease on every task its workers are
currently running. That lease extension is what tells the recoverer "these tasks are fine,
their worker is healthy — leave them alone."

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

Notice the TTL is `interval*2` (10s) — long enough that a single missed heartbeat won't
expire the server's liveness record, short enough that a truly dead process disappears
quickly. That "2× the interval" pattern shows up wherever Asynq writes a heartbeat.

### subscriber — the canceler
Subscribes to the `asynq:cancel` Redis pub/sub channel. When someone (via the Inspector/CLI)
publishes a task ID to cancel, whichever worker is running that task cancels its context.

```82:87:subscriber.go
			case msg := <-cancelCh:
				cancel, ok := s.cancelations.Get(msg.Payload)
				if ok {
					cancel()
				}
```

`cancelations` is a shared map (`base.Cancelations`) of task-ID → `context.CancelFunc`. The
processor registers a task's cancel func when it starts running it; the subscriber calls it on
demand. Pub/sub is used here (rather than a Redis key) because cancelation needs to *fan out*
to whichever process happens to hold the task — you don't know which worker that is.

### syncer — the retrier of writes
Sometimes the processor finishes a task but the Redis write to acknowledge it fails (transient
network blip). Rather than lose that state change, the processor hands the failed operation to
the syncer, which retries it periodically until it succeeds or its deadline passes.

```71:84:syncer.go
			case req := <-s.requestsCh:
				requests = append(requests, req)
			case <-time.After(s.interval):
				var temp []*syncRequest
				for _, req := range requests {
					if req.deadline.Before(time.Now()) {
						continue // drop stale request
					}
					if err := req.fn(); err != nil {
						temp = append(temp, req)
					}
				}
				requests = temp
```

This is a small but important reliability detail: it means a task won't be needlessly
re-run just because the *acknowledgement* (not the work) failed to write. The deadline guard
prevents retrying forever — past the task's lease deadline, the write is pointless anyway.

### janitor, healthchecker, aggregator — the rest
- **janitor** deletes `completed` tasks whose retention TTL has expired (default every 8s, in
  batches of 100 to keep the Lua script fast).
- **healthchecker** just pings Redis every 15s and calls your `HealthCheckFunc` with the
  result — a hook so your app can react to a broker outage. It's a no-op if you didn't provide
  the callback.
- **aggregator** is the group-batching engine; it only runs if you configured a
  `GroupAggregator`. Full treatment in [doc 06](./06-features-deep-dive.md).

## How they talk: channels between actors

Most actors only touch Redis, but the processor and heartbeater share state through channels,
wired up in `NewServer`:

```507:509:server.go
	starting := make(chan *workerInfo)
	finished := make(chan *base.TaskMessage)
	syncCh := make(chan *syncRequest)
```

- `starting` / `finished` — the processor tells the heartbeater "I just started/finished task
  X" so the heartbeater knows which tasks' leases to extend. The heartbeater owns the
  `workers` map; keeping it confined to one goroutine and feeding it via channels avoids locks.
- `syncCh` — the processor sends failed writes to the syncer.

This channel wiring is why shutdown order matters so much.

## Shutdown: order is everything

```mermaid
flowchart LR
    A[forwarder] --> B[processor] --> C[recoverer] --> D[syncer] --> E[subscriber] --> F[janitor] --> G[aggregator] --> H[healthchecker] --> I[heartbeater]
```

```735:748:server.go
	// Note: The order of shutdown is important.
	// Sender goroutines should be terminated before the receiver goroutines.
	// processor -> syncer (via syncCh)
	// processor -> heartbeater (via starting, finished channels)
	srv.forwarder.shutdown()
	srv.processor.shutdown()
	srv.recoverer.shutdown()
	srv.syncer.shutdown()
	srv.subscriber.shutdown()
	srv.janitor.shutdown()
	srv.aggregator.shutdown()
	srv.healthchecker.shutdown()
	srv.heartbeater.shutdown()
	srv.wg.Wait()
```

The rule stated in the comment is the key: **a sender must shut down before its receiver.** If
the heartbeater stopped first, the processor's `p.starting <- ...` would block forever on a
channel nobody's reading, deadlocking shutdown. So the processor (sender) is stopped before
the heartbeater (receiver). The `srv.wg.Wait()` at the end blocks until all nine have
returned.

There's also the graceful part: when the processor shuts down it gives in-flight tasks a
`ShutdownTimeout` (default 8s) to finish; any that don't get **requeued** back to pending so a
surviving worker picks them up. No task is dropped on shutdown.

→ Next: [05 — Reliability & Recovery](./05-reliability-and-recovery.md), the deep dive on how
leases + heartbeats + recoverer combine to guarantee at-least-once execution.
