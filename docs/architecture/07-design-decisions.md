# 07 — Design Decisions

This final doc steps back from "how it works" to "**why it was built this way**" — the
tradeoffs the authors made, what each one buys, and what it costs. Every one of these is a
fork in the road where a different choice would have produced a meaningfully different library.
Understanding the *reasoning* is what lets you decide whether Asynq fits your use case, and
where its sharp edges are.

## Decision 1: Redis as the only shared state

**The choice:** all coordination happens through Redis. No separate coordination service (no
ZooKeeper/etcd), no direct process-to-process communication, no leader election.

**What it buys:**
- **Stateless processes.** Clients, schedulers, and servers hold no durable state, so scaling
  is trivial — start more servers and they immediately begin pulling work. Kill any process and
  the rest are unaffected. This is why the README can promise "high availability and horizontal
  scaling" almost as a side effect.
- **One dependency.** Most teams already run Redis. Asynq adds no new infrastructure.
- **Speed.** Redis is in-memory; enqueue is a fast write, which is exactly what you want when
  enqueue sits on a user-facing request path.

**What it costs:**
- **Redis is a single point of failure and a scaling ceiling.** Your whole task system is only
  as available and as fast as your Redis. Asynq mitigates availability with Redis Sentinel
  support (`RedisFailoverClientOpt`) and scale with Redis Cluster, but the ceiling is real.
- **No durability guarantees beyond Redis's own.** If Redis loses data (e.g. an unflushed AOF
  on power loss), enqueued tasks can be lost. Asynq's at-least-once guarantee is *within* the
  Redis durability model, not beyond it.

This decision is the root of the tree — nearly every other decision follows from "we only have
Redis to work with."

## Decision 2: Polling instead of blocking pops

**The choice:** the processor *polls* — it calls `Dequeue`, and if queues are empty it sleeps
and tries again. It deliberately does **not** use Redis's blocking `BRPOPLPUSH`. The code even
calls this out:

```180:187:processor.go
			p.logger.Debug("All queues are empty")
			// Queues are empty, this is a normal behavior.
			// Sleep to avoid slamming redis and let scheduler move tasks into queues.
			// Note: We are not using blocking pop operation and polling queues instead.
			// This adds significant load to redis.
			jitter := rand.N(p.taskCheckInterval)
			time.Sleep(p.taskCheckInterval/2 + jitter)
```

**Why poll when blocking pops exist?** Because Asynq needs to check **multiple queues in
priority order** on every iteration, and it needs a Lua script (to check the paused flag, set
the lease, update the hash) — neither composes with a simple blocking pop. Blocking pops also
tie up a connection per worker and don't play well with the weighted-priority shuffle. Polling
with a Lua-script dequeue keeps all that logic in one atomic place.

**The cost, stated honestly in the comment:** polling "adds significant load to redis." Idle
workers still generate a steady stream of `EVALSHA` calls. Asynq softens this with
`taskCheckInterval` (default 1s), the half-interval-plus-jitter sleep (spreads load, avoids
stampedes), and by encouraging you to tune the interval. But if you run hundreds of idle
workers, you'll see baseline Redis load. It's the most-felt tradeoff in the library.

## Decision 3: Atomicity via Lua scripts, not transactions or locks

**The choice:** every state transition is a hand-written Lua script (`internal/rdb/rdb.go` is
mostly these). Redis executes each script atomically start-to-finish, with no other command
interleaving.

**What it buys:**
- **Multi-key atomicity without distributed locks.** "Pop from pending, push to active, update
  the hash, set the lease" is four operations that must be all-or-nothing. A Lua script gives
  exactly that, and it's simpler and faster than `WATCH`/`MULTI`/`EXEC` optimistic transactions
  with retry loops.
- **Correctness under concurrency for free.** Two workers can't dequeue the same task, because
  `RPOPLPUSH` inside the atomic script can only hand the ID to one of them.

**What it costs:**
- **Cluster incompatibility in places.** A script can only touch keys on one Redis node. This
  is *the* reason for the `{qname}` hash-tag scheme from [doc 02](./02-redis-data-model.md) —
  it forces one queue's keys onto one shard. But it also means the README has to warn: "Some of
  the lua scripts in this library may not be compatible with Redis Cluster." Cross-queue atomic
  operations are simply off the table.
- **Logic lives in Lua, not Go.** The trickiest business rules (aggregation triggers, archival
  eviction) are written in a second language, embedded as strings, harder to unit-test and
  debug than plain Go. It's a real maintainability tax the authors chose to pay for atomicity.

## Decision 4: Leases + heartbeats for at-least-once (not exactly-once)

Covered mechanically in [doc 05](./05-reliability-and-recovery.md); here's the *decision*.

**The choice:** guarantee at-least-once and require idempotent handlers, rather than attempt
exactly-once.

**Why:** exactly-once delivery over an unreliable network is effectively unachievable without
distributed transactions spanning Redis *and* your handler's side effects — enormous
complexity, and Asynq can't control your handler's side effects anyway. The lease model is a
pragmatic middle ground: cheap to implement (a scored sorted set + a periodic `ZADD`), degrades
gracefully (miss heartbeats → lease expires → recoverer retries), and pushes the one hard part
(idempotency) to where it can actually be solved — your code.

**The cost:** you must write idempotent handlers, and under crashes a task can run twice. Also,
recovery isn't instant: the 30s lease + 30s skew margin + up-to-60s recoverer interval means a
crashed task can take ~1–2 minutes to be picked back up. That's a deliberate latency-for-safety
trade — the margins exist to avoid false-positive double-runs from mere clock skew.

## Decision 5: Protobuf wire format, opaque byte payloads

**Two related choices:**

1. **The internal `TaskMessage` is protobuf-encoded** ([doc 02](./02-redis-data-model.md)) —
   compact and fast on the enqueue/dequeue hot path, with a versioned schema.
2. **Your task payload is an opaque `[]byte`** — Asynq never inspects or deserializes it.

**What it buys:** the library stays unopinionated about *your* serialization (use JSON,
protobuf, msgpack — your call) while keeping *its own* metadata format efficient. The
separation is clean: Asynq owns the envelope, you own the letter inside.

**What it costs:** protobuf means a codegen step and non-human-readable bytes in Redis (you
can't just `HGET` a task and read it). And opaque payloads mean Asynq can't help you with
payload validation or schema evolution — that's entirely on you.

## Decision 6: An actor-per-concern server

**The choice:** rather than one big event loop, the Server is nine small single-purpose
goroutines ([doc 04](./04-server-anatomy.md)), each with the same tiny
`select { done / timer }` skeleton.

**What it buys:**
- **Separation of concerns.** Each actor is a few dozen lines you can understand in isolation.
  Adding a feature (the janitor, the aggregator) meant adding an actor, not modifying a monolith.
- **Independent failure and tuning.** Each has its own interval and its own error handling; a
  slow janitor doesn't block the processor.

**What it costs:**
- **Coordination complexity at the seams.** The channels between processor/heartbeater/syncer
  create ordering requirements — which is exactly why `Shutdown` has that carefully commented
  "senders before receivers" sequence. Get the order wrong and you deadlock. The cost of many
  small concurrent parts is that their *interactions* need careful thought.

## How to reason about whether Asynq fits you

Putting the tradeoffs together, Asynq is an excellent fit when:

- You're in **Go** and already run **Redis**.
- **At-least-once with idempotent handlers** is acceptable (it usually is).
- Your throughput fits comfortably within one Redis instance/cluster.
- You value **operational simplicity** (no extra coordination infra) over squeezing out every
  last guarantee.

It's a *worse* fit when you need cross-queue transactional guarantees, exactly-once semantics
you can't get via idempotency, durability stronger than Redis provides, or a broker other than
Redis (the `base.Broker` interface hints at future flexibility, but today Redis is assumed —
note the `CancelationPubSub` method's own TODO about decoupling from Redis).

```696:744:internal/base/base.go
// Broker is a message broker that supports operations to manage task queues.
//
// See rdb.RDB as a reference implementation.
type Broker interface {
	Ping() error
	Close() error
	Enqueue(ctx context.Context, msg *TaskMessage) error
	// ...
	CancelationPubSub() (*redis.PubSub, error) // TODO: Need to decouple from redis to support other brokers
	// ...
}
```

That `Broker` interface is the seam the authors left for someday supporting non-Redis backends
— everything above the interface (`Client`, `Server`, all nine actors) is written against the
abstraction, and only `rdb.RDB` knows about Redis. It's a nice illustration of the whole
codebase's discipline: **one well-chosen abstraction, one concrete implementation, and every
feature expressed as a variation on a small set of Redis primitives.**

---

That's the tour. You now have the mental model (01), the storage (02), the lifecycle (03), the
runtime (04), the reliability core (05), the features (06), and the reasoning behind all of it
(07). The best next step is to open `processor.go` and `internal/rdb/rdb.go` side by side and
trace a single task through — with these docs as the map, the code should now read like a
story you already know the plot of.
