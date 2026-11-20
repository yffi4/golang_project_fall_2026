# SIS — Log Analysis Task Service

A small service that turns plain-text application logs into statistics
(level counts, time range, error rate, most frequent error messages), built
up over two checkpoints:

- **Checkpoint 1** — the domain logic (`internal/analyzer`), the task
  lifecycle and in-memory storage (`internal/task`), and a synchronous
  `Service.Process(id)` call that runs one task to completion.
- **Checkpoint 2** — `internal/pool`, a fixed-size worker pool that lets
  tasks be submitted for **asynchronous, concurrent** processing on top of
  the same `Service`, instead of the caller processing them one at a time.

## How it fits together

```
Create(input) -> Task{Pending}
                     |
                     |  Submit(id)            (internal/pool)
                     v
              +--------------+        +-----------+     +-----------+
  Submit() -> | bounded queue| -----> | worker #1 | --+  |           |
              | (chan string)|        +-----------+  +->| MemoryStore|
              | capacity N   | -----> | worker #2 | --+  | (mutex-   |
              +--------------+        +-----------+     |  guarded) |
                                            ...          +-----------+
```

- `task.Service` creates, stores, retrieves and processes tasks. It is
  unchanged in its synchronous API from Checkpoint 1.
- `task.MemoryStore` now guards its map and slice with a `sync.RWMutex`, so
  it can be called from multiple worker goroutines at once.
- `pool.Pool` owns a bounded channel (`chan string` of task IDs) and a fixed
  number of worker goroutines that range over it, calling
  `Service.Process(id)` for each ID they receive.

## Task lifecycle

```
Pending --Submit()/Start()--> Processing --Complete()--> Completed
                                   \
                                    --Fail()--> Failed
```

- **Pending** — created, not yet started. A task also stays *logically*
  Pending while it sits in the pool's queue; see "Why no separate Queued
  state" below.
- **Processing** — a worker (or a direct synchronous `Process` call) is
  running it right now.
- **Completed** — finished successfully; `Task.Result` is set.
- **Failed** — the processor returned an error; `Task.Error` holds the
  cause. Completed and Failed are terminal — neither has an outgoing
  transition (see `allowedTransitions` in `internal/task/task.go`).

Any transition not in that table is rejected with `ErrInvalidTransition`
(e.g. submitting/processing a task that is already Processing, Completed or
Failed). This table, and therefore all of Checkpoint 1's tests and
behavior, is unchanged by Checkpoint 2.

### Why no separate "Queued" status

The checkpoint spec explicitly allows a task to stay `Pending` while it
waits in the queue, as long as duplicate processing is still prevented. The
pool takes that option: instead of adding a `Queued` status to the task
itself, `Pool` keeps its own `inFlight` set (a `map[string]struct{}` guarded
by `Pool.mu`) of task IDs that are currently queued or being processed.
`Submit` checks and updates that set atomically with the enqueue, so:

- a task can never be enqueued twice (`Submit` returns `ErrAlreadySubmitted`
  for an ID that is already `inFlight`), and
- since each ID can only be in the queue once, and a Go channel delivers
  each value to exactly one receiver, two workers can never pick up and
  process the same task at the same time.

## The worker pool (`internal/pool`)

- **Workers**: a fixed number of goroutines, set when the pool is created
  (`pool.New(svc, workers, queueCapacity)`), each looping `for id := range
  queue { process(id) }`. The demo in `cmd/sis` uses 2 workers; nothing in
  the design limits it to 2. Workers pick up whatever is next in the queue,
  so the order in which tasks *finish* is not guaranteed and nothing in the
  code depends on it.
- **Queue**: a buffered channel of task IDs, `make(chan string,
  queueCapacity)`. It has a fixed capacity decided at construction time —
  it never grows, and `Submit` never spawns a goroutine to work around a
  full queue.
- **Full queue — rejected, not blocked.** `Submit` uses a non-blocking send
  (`select { case queue <- id: ... default: return ErrQueueFull }`). A
  rejected task is left exactly as it was (still Pending, not marked
  Processing, removed from `inFlight`) so the caller can retry later. This
  was chosen over blocking so that `Submit` can never hang: a blocking
  version could still be waiting to enqueue when `Shutdown` is called, with
  no worker left to ever free a slot.
- **Submission is asynchronous.** `Submit` returns as soon as the task is on
  the queue (or rejected) — it never waits for a worker to start or finish
  it. `TestSubmitDoesNotWaitForProcessing` proves this directly: the task's
  simulated work blocks on an unreleased channel, and `Submit` still
  returns.

## Synchronization

- `MemoryStore` has a single `sync.RWMutex` guarding its map and slice.
  Every method takes the lock only for the duration of the map/slice access
  and always hands out/stores a deep copy (`Task.Clone`), so no caller ever
  holds a reference into the store, and nothing is ever mutated while a
  lock is held by someone else.
- `Service.nextID` is a `sync/atomic.Int64`, incremented with `Add` before
  the ID is used, so two concurrent `Create` calls can never be handed the
  same ID.
- `Pool.mu` (a plain `sync.Mutex`) guards exactly three things together:
  the `stopped` flag, the `inFlight` set, and the send onto the queue
  channel. Keeping all three under one lock is what makes `Submit` and
  `Shutdown` safe to call concurrently: `Shutdown` sets `stopped = true`
  and closes the queue while holding the lock, so a `Submit` either
  completes its send strictly *before* that close (and the task is safely
  in the queue) or observes `stopped` and returns `ErrStopped` without ever
  touching the channel. There is no window in which a send can race a
  close, so sending on a closed channel (a panic) can never happen.
- **What is *not* held under a lock:** the actual call to
  `Service.Process(id)` inside a worker. Processing can take arbitrarily
  long; holding `Pool.mu` (or the store's mutex) for that long would block
  every other `Submit`/`Shutdown`/`Get` in the program for no reason. Only
  the bookkeeping immediately before and after processing is synchronized.

## Worker shutdown

`Pool.Shutdown()`:

1. Takes `Pool.mu`, and if the pool is already stopped, returns `nil`
   immediately (idempotent — safe to call more than once).
2. Otherwise sets `stopped = true` and closes the queue channel, still
   under `mu`, then releases the lock.
3. Calls `wg.Wait()` for every worker goroutine to exit.

Because workers `range` over the queue, closing it does **not** discard
whatever is already buffered: each worker keeps receiving until the channel
is both closed and drained, so every task that was successfully `Submit`ted
before `Shutdown` is still processed to completion — `Shutdown` only
returns once that is actually true. New submissions made after `Shutdown`
(even concurrently with it) are rejected with `ErrStopped` and never reach
the channel, so there is no send-on-closed-channel panic.

## Running it

```sh
go build ./...
go run ./cmd/sis        # demo: Checkpoint 1 synchronous processing,
                         # then the Checkpoint 2 worker pool
gofmt -l .               # should print nothing
go vet ./...
go test ./...
go test -race ./...
```

## Package layout

- `internal/analyzer` — the domain logic: parses logs and computes
  statistics (`LogAnalyzer`, implementing the `Processor` interface).
- `internal/task` — `Task`, its lifecycle, `Store`/`MemoryStore`, and
  `Service` (create/get/list/process).
- `internal/pool` — the Checkpoint 2 worker pool (`Pool.Submit`,
  `Pool.Shutdown`), built only on `task.Service`'s existing public methods.
- `cmd/sis` — a runnable demo exercising both the synchronous and the
  pool-based paths.
