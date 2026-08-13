# Asynq Architecture Guide

This folder is a **learning-oriented walkthrough** of how Asynq works under the hood.
It's written for someone who has just cloned the repo and wants to actually understand
the design — not just skim the public API. Every doc leads with a plain-language answer,
grounds it in the real code in this repository, and explains *why* the design is the way
it is, not just *what* it does.

If you only read one page, read [01 — The Mental Model](./01-mental-model.md). It gives
you the whole system in one picture, and everything else zooms into a piece of it.

## What Asynq is, in one sentence

Asynq is a Go library that turns **Redis into a distributed task queue**: your app hands
off a unit of work ("send this email"), and a fleet of worker processes pick it up and run
it in the background, with retries, scheduling, priorities, and crash recovery handled for
you.

The one-line promise it makes is **at-least-once delivery** — a task you enqueue will be
executed at least once, even if a worker crashes mid-flight. Understanding how it keeps that
promise is the through-line of this whole guide.

## The 10,000-foot view

```mermaid
flowchart LR
    subgraph App["Your application"]
        C["Client.Enqueue()"]
        S["Scheduler (cron)"]
    end

    subgraph Redis["Redis (the broker / source of truth)"]
        R[("Queues, task hashes,\nsorted sets, leases")]
    end

    subgraph Worker["Worker Server process"]
        P["processor\n(pulls & runs tasks)"]
        BG["background actors\n(forwarder, recoverer,\nheartbeater, janitor, ...)"]
        H["your Handler\nProcessTask(ctx, task)"]
    end

    C -->|"writes task"| R
    S -->|"writes task on schedule"| R
    P -->|"atomic dequeue (Lua)"| R
    P --> H
    BG <--> R
```

The critical thing to internalize: **Redis is the only shared state.** The Client, the
Scheduler, and every Worker Server are stateless and know nothing about each other. They
coordinate purely through carefully-designed Redis keys and atomic Lua scripts. That is the
single decision everything else follows from — it's what makes Asynq horizontally scalable
(add more workers, they just start pulling) and highly available (kill any process, the rest
carry on).

## Reading order

| # | Doc | What you'll learn |
|---|-----|-------------------|
| 01 | [The Mental Model](./01-mental-model.md) | The three roles (Client, Server, Broker) and how work flows between them |
| 02 | [The Redis Data Model](./02-redis-data-model.md) | Exactly which Redis keys exist, why they're shaped that way, and how a task is encoded |
| 03 | [Task Lifecycle & State Machine](./03-task-lifecycle.md) | Every state a task can be in and the transitions between them, with flow diagrams |
| 04 | [Server Anatomy](./04-server-anatomy.md) | The ~9 background goroutines ("actors") inside a Server and how they cooperate |
| 05 | [Reliability & Recovery](./05-reliability-and-recovery.md) | Leases, heartbeats, and how at-least-once survives crashes |
| 06 | [Features Deep-Dive](./06-features-deep-dive.md) | Weighted/strict priority, scheduling, retries, uniqueness, and group aggregation |
| 07 | [Design Decisions](./07-design-decisions.md) | The big tradeoffs — polling vs blocking, Lua atomicity, protobuf, and their costs |
| 08 | [Concurrency Patterns & Scalable Design](./08-concurrency-patterns.md) | A catalog of the Go concurrency patterns used here — semaphores, `select` fan-in, confinement, `sync.Once`, and the distributed-semaphore leap |

## Where things live in the repo

A quick map so the docs' file references make sense:

```text
asynq/
├── asynq.go            # Task, TaskInfo, RedisConnOpt, public types
├── client.go           # Client — the enqueue side
├── server.go           # Server — wires up all background actors
├── processor.go        # The core loop: dequeue → run handler → ack/retry/archive
├── scheduler.go        # Periodic (cron) task registration
├── inspector.go        # Read/administer queues (powers the CLI & Web UI)
├── servemux.go         # Route task types to handlers (like http.ServeMux)
├── forwarder.go        # Moves scheduled/retry tasks → pending when due
├── recoverer.go        # Rescues tasks orphaned by crashed workers
├── heartbeat.go        # Publishes server liveness + extends task leases
├── syncer.go           # Retries failed Redis state-change writes
├── subscriber.go       # Listens for task cancelation over Redis pub/sub
├── healthcheck.go      # Periodic broker ping for user callback
├── janitor.go          # Deletes expired completed tasks
├── aggregator.go       # Batches grouped tasks into one
└── internal/
    ├── base/base.go    # Redis key schema, TaskMessage, Broker interface
    ├── rdb/rdb.go      # The Broker implementation — all the Lua scripts
    ├── proto/          # Protobuf definition for the wire format
    └── ...
```

> A note on trust: everything here was written by reading the source in this repo at its
> current state. Where a doc quotes code, it's the real thing with file paths — go open it
> alongside and poke at it. That's the fastest way for this to click.
