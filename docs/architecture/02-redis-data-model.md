# 02 — The Redis Data Model

**A task is a Redis hash that holds its data, and its *position in the pipeline* is
represented by which list/sorted-set its ID currently sits in.** The task's payload never
moves; only a lightweight ID hops between structures as the task changes state. That
separation is the key insight of Asynq's storage design, and once you see it the Lua scripts
read like plain English.

This is the doc where the "why is it shaped like this" pays off the most, so we'll go slow.

## The naming scheme (and the `{...}` you'll keep seeing)

Every key for a queue is namespaced under `asynq:{<queuename>}:`. All the key builders live
in one file — `internal/base/base.go` — which is the single source of truth for the schema:

```105:157:internal/base/base.go
// QueueKeyPrefix returns a prefix for all keys in the given queue.
func QueueKeyPrefix(qname string) string {
	return "asynq:{" + qname + "}:"
}

// TaskKeyPrefix returns a prefix for task key.
func TaskKeyPrefix(qname string) string {
	return QueueKeyPrefix(qname) + "t:"
}

// TaskKey returns a redis key for the given task message.
func TaskKey(qname, id string) string {
	return TaskKeyPrefix(qname) + id
}

// PendingKey returns a redis key for the given queue name.
func PendingKey(qname string) string {
	return QueueKeyPrefix(qname) + "pending"
}

// ActiveKey returns a redis key for the active tasks.
func ActiveKey(qname string) string {
	return QueueKeyPrefix(qname) + "active"
}
// ... scheduled, retry, archived, lease, completed, paused ...
```

**Why the curly braces?** `{qname}` is a Redis Cluster *hash tag*. Redis Cluster shards keys
across nodes by hashing the key name — but anything inside `{}` is what actually gets hashed.
By wrapping the queue name in braces, Asynq guarantees that **every key belonging to one
queue lands on the same shard**. That matters because the Lua scripts touch several keys at
once (pending list + active list + task hash + lease set), and Redis only allows a
multi-key operation if all keys live on the same node. The hash tag is what makes the atomic
scripts legal under Cluster. It's a small detail with big consequences — miss it and you get
`CROSSSLOT` errors the moment someone runs a cluster.

## The two kinds of keys

For each queue there are exactly two categories of key:

### 1. The task hash — where the data actually lives

`asynq:{<qname>}:t:<task_id>` is a Redis **hash** holding everything about one task:

| Field | Meaning |
|-------|---------|
| `msg` | the serialized `TaskMessage` (protobuf bytes) — the real payload + metadata |
| `state` | current state as a string: `pending`, `active`, `scheduled`, ... |
| `pending_since` | when it entered pending (used to measure queue latency) |
| `result` | optional result bytes written by the handler |
| `unique_key`, `group` | set when those features are used |

This hash is written once at enqueue and then *updated in place* as the task moves. The heavy
payload bytes never get copied around Redis.

### 2. The state structures — where the ID sits

The task's **ID** (a short string) is placed into one of these, and that placement *is* the
task's state:

```mermaid
flowchart LR
    subgraph lists["Redis LISTs (FIFO)"]
        pending["{q}:pending"]
        active["{q}:active"]
    end
    subgraph zsets["Redis SORTED SETs (scored by time)"]
        scheduled["{q}:scheduled"]
        retry["{q}:retry"]
        archived["{q}:archived"]
        completed["{q}:completed"]
        lease["{q}:lease"]
    end
```

- **Lists** are used where order-but-not-time matters: `pending` (waiting to run) and
  `active` (currently running). `LPUSH` + `RPOPLPUSH` give you a FIFO queue.
- **Sorted sets** are used wherever a task has an associated *time*: `scheduled` (score = when
  to run), `retry` (score = when to retry), `completed`/`archived` (score = expiry), and
  `lease` (score = when the worker's lease expires). The sorted set lets Asynq ask "give me
  everything whose time is ≤ now" with a single `ZRANGEBYSCORE` — the workhorse query behind
  scheduling, retries, and crash recovery alike.

> **Why split "data" from "position" at all?** Two reasons. First, moving a task between
> states becomes moving a tiny ID string, not a whole payload — cheap. Second, a list/zset of
> IDs is exactly the shape you want to *query* ("what's pending?", "what's due?") without
> deserializing every payload. The hash answers "tell me about task X"; the structures answer
> "which tasks are in state Y". Different questions, different structures.

## Global keys (not per-queue)

A handful of keys are process-wide rather than per-queue:

```34:41:internal/base/base.go
// Global Redis keys.
const (
	AllServers    = "asynq:servers"    // ZSET
	AllWorkers    = "asynq:workers"    // ZSET
	AllSchedulers = "asynq:schedulers" // ZSET
	AllQueues     = "asynq:queues"     // SET
	CancelChannel = "asynq:cancel"     // PubSub channel
)
```

- `asynq:queues` is a plain set of every queue name that has ever been used — this is how the
  Inspector/CLI can discover queues without you telling it their names.
- `asynq:servers` / `asynq:workers` are written by the **heartbeater** so tools can see which
  worker processes are alive and what they're currently running.
- `asynq:cancel` is a **pub/sub channel** — the one place Asynq uses pub/sub instead of keys.
  It's how a "please cancel task X" signal fans out to whichever worker happens to be running
  that task (covered in [Server Anatomy](./04-server-anatomy.md)).

## What's actually in a task — `TaskMessage`

The `msg` field of the task hash is a serialized `TaskMessage`. This is the internal,
on-the-wire representation (distinct from the public `Task` you create) and carries all the
metadata the system needs:

```236:300:internal/base/base.go
// TaskMessage is the internal representation of a task with additional metadata fields.
// Serialized data of this type gets written to redis.
type TaskMessage struct {
	// Type indicates the kind of the task to be performed.
	Type string
	// Payload holds data needed to process the task.
	Payload []byte
	// Headers holds additional metadata for the task.
	Headers map[string]string
	// ID is a unique identifier for each task.
	ID string
	// Queue is a name this message should be enqueued to.
	Queue string
	// Retry is the max number of retry for this task.
	Retry int
	// Retried is the number of times we've retried this task so far.
	Retried int
	// ErrorMsg holds the error message from the last failure.
	ErrorMsg string
	// ... LastFailedAt, Timeout, Deadline, UniqueKey, GroupKey, Retention, CompletedAt
}
```

### Why protobuf and not JSON?

The message is serialized with **Protocol Buffers**, not JSON:

```302:324:internal/base/base.go
// EncodeMessage marshals the given task message and returns an encoded bytes.
func EncodeMessage(msg *TaskMessage) ([]byte, error) {
	if msg == nil {
		return nil, fmt.Errorf("cannot encode nil message")
	}
	return proto.Marshal(&pb.TaskMessage{
		Type:         msg.Type,
		Payload:      msg.Payload,
		Headers:      msg.Headers,
		Id:           msg.ID,
		Queue:        msg.Queue,
		Retry:        int32(msg.Retry),
		// ...
	})
}
```

This is a deliberate tradeoff. A `TaskMessage` is encoded once per enqueue and decoded once
per dequeue, on the hot path, potentially millions of times a day. Protobuf is more compact
(less Redis memory, less network) and faster to (de)serialize than JSON, and the schema
(`internal/proto/asynq.proto`) gives a stable, versioned wire format. The cost is that the
bytes aren't human-readable and there's a codegen step — an acceptable trade for an internal
format users never see directly. (Your *payload* inside can still be JSON; that's separate.)

## Putting it together: reading Redis by hand

Because the schema is just conventionally-named keys, you can inspect a running system with
`redis-cli`. This is genuinely the fastest way to build intuition — here's roughly what
you'd see for a queue named `default` with one pending task:

```text
127.0.0.1:6379> SMEMBERS asynq:queues
1) "default"

127.0.0.1:6379> LRANGE asynq:{default}:pending 0 -1
1) "d0f9a2c1-..."                     # <- the task ID sits in the pending list

127.0.0.1:6379> HGETALL asynq:{default}:t:d0f9a2c1-...
1) "msg"            2) "\n\x05email..."   # <- protobuf bytes (the real data)
3) "state"          4) "pending"
5) "pending_since"  6) "1699999999000000000"
```

The task ID `d0f9a2c1-...` appears in *both* places: as a member of the pending list (its
position/state) and as the suffix of its hash key (its data). Watch that ID move from the
`pending` list to the `active` list the instant a worker dequeues it — that hop *is* the
state transition, which is exactly what the next doc traces.

→ Next: [03 — Task Lifecycle & State Machine](./03-task-lifecycle.md)
