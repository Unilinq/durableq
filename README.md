<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.png">
    <img alt="durableq" src="docs/assets/logo-light.png" width="420">
  </picture>
</p>

<p align="center">A durable queue with multi-step job semantics, on an ordinary database.</p>

DurableQ sits between a plain work queue and a workflow engine. It gives you
**item-level reliability** — at-least-once delivery, independent retries, worker
leases, per-queue dead-letter queues — together with **run-level observability**,
so you can ask what happened to a whole ingestion run and not only to one item.

It needs an application and a database. No Redis, no Kafka, no control plane.

```
Run exec_b79042f5842b25bbea297b97 (document-ingestion)
Status: COMPLETE

STEP      RECEIVED  SUCCESS  FILTERED  DLQ  ACTIVE  PRODUCED
discover  1         1        0         0    0       25
crawl     25        23       0         2    0       23
process   23        20       3         0    0       20
index     20        20       0         0    0       0

Terminal successful: 20
Terminal DLQ:        2
Active:              0
```

## Status

PostgreSQL is the supported backend. SQLite is deliberately not written yet: the
storage contract and its conformance suite exist so adding it is additive rather
than a re-derivation of the semantics.

Processing is **at-least-once**. A handler may see the same item twice, so its
side effects must tolerate that. DurableQ does not claim exactly-once.

## Guarantees

- **Delivery**: at-least-once. A crash between a handler finishing and the ack
  landing means the item is redelivered; handlers must be safe to run twice.
- **Claim**: `SELECT ... FOR UPDATE SKIP LOCKED` plus a state/lease update in
  one transaction, so concurrent claimers never see the same row and never
  block on each other.
- **Leasing**: a claimed item is owned for `LeaseDuration`, renewed by a
  heartbeat. A lease that is not renewed (crashed worker, lost heartbeat)
  expires and the item is reclaimed and redelivered — see Shutdown below for
  the one case where an item is returned without counting against its retry
  budget.
- **Retry**: exhausting a policy's attempts moves an item to its queue's DLQ
  rather than retrying forever. See Configuration below for the default
  policy and how it is resolved per queue or step.
- **DLQ**: every queue has its own dead-letter queue, never auto-swept.
  Replay puts an item back to `ready` without altering its attempt history.
- **Concurrency**: each queue and job step enforces its own worker cap; a
  slow or stuck handler holds one slot, not the whole pool.
- **Transactions**: acking a step and enqueuing the items it produced happen
  in one database transaction — a step is never marked done without its
  downstream work existing, and never creates that work twice.

## Install

```bash
go get github.com/unilinq/durableq@latest
```

```go
import (
    "github.com/unilinq/durableq"
    "github.com/unilinq/durableq/storage/postgres"
)
```

## Migrations

Schema changes are a deploy step, not application startup.

```bash
go build -o durableq ./cmd/durableq
export DURABLEQ_DATABASE_URL='postgres://user:pass@host:5432/db?sslmode=disable'

./durableq -schema durableq migrate up
./durableq -schema durableq migrate status
```

Or from Go, if you prefer to migrate in your own deploy tooling:

```go
conn, _ := pgx.Connect(ctx, databaseURL)
err := postgres.MigrateUp(ctx, conn, "durableq")
```

Every statement durableq issues is schema-qualified, so the tables can live in
their own schema alongside your application's.

## PostgreSQL requirements

- **Version**: tested on PostgreSQL 16. The claim path relies on `SELECT ...
  FOR UPDATE SKIP LOCKED`, available since 9.5, so older supported versions
  should work but are untested.
- **Extensions**: none. Payloads and policies are stored as `jsonb`, which is
  built in.
- **Locks**: no advisory locks. Concurrency control is row-level, via
  `FOR UPDATE SKIP LOCKED` inside ordinary transactions.
- **Isolation**: the default `READ COMMITTED`. Nothing in the store raises
  the isolation level or depends on serializable behaviour.
- **Schema ownership**: all durableq tables live in one schema, set with
  `-schema` (CLI) or `Config.Schema` (library) and defaulting to `public`.
  Every statement is schema-qualified so this can be a schema you don't
  otherwise own.
- **Migrations**: applied as an explicit deploy step (`durableq migrate up`
  or `postgres.MigrateUp`), never automatically on startup.
- **Connection pooling**: the store takes a caller-provided `*pgxpool.Pool`;
  it does not open its own connections. Whether that pool can safely sit
  behind PgBouncer in transaction-pooling mode is untested — durableq's own
  queries are self-contained within a single transaction, which is the
  friendlier case for transaction pooling, but this has not been verified
  against PgBouncer.

## A queue on its own

```go
store, _ := postgres.New(postgres.Config{Pool: pool, Schema: "durableq"})
app, _ := durableq.New(durableq.Config{Store: store})

type IndexInput struct {
    URL string `json:"url"`
}

q := app.Queue("indexing", durableq.WithConcurrency(8))

q.Work(func(ctx context.Context, in IndexInput) error {
    return index(ctx, in.URL)
})

app.Start(ctx)
defer app.Stop(context.Background())

q.Enqueue(ctx, IndexInput{URL: "https://example.com/a"})
```

The handler's only job is to return an error or not. Leases, backoff, retries
and dead-lettering never appear in worker code.

A handler takes `func(ctx context.Context, in T) error` where `T` is any
JSON-decodable type. Use `[]byte` or `json.RawMessage` for the raw payload, or
`storage.Item` for the whole item. The signature is checked when you register
it, not on the first item in production.

## A multi-step job

```go
job := app.Job("document-ingestion").
    Step("discover", func(ctx context.Context, in Site) ([]Page, error) {
        return discover(ctx, in.Root)          // one item in, thousands out
    }).
    Step("crawl", func(ctx context.Context, in Page) (Document, error) {
        return crawl(ctx, in.URL)              // exactly one item out
    }, durableq.StepConcurrency(8)).
    Step("process", func(ctx context.Context, in Document) ([]Record, error) {
        if in.Empty() {
            return nil, nil                    // a deliberate filter, not a failure
        }
        return extract(ctx, in)
    }, durableq.StepConcurrency(8)).
    Step("index", func(ctx context.Context, in Record) error {
        return index(ctx, in)                  // terminal step: no output
    }, durableq.StepConcurrency(8))

app.Start(ctx)

exec, err := job.Run(ctx, Site{Root: "https://example.com"})
```

`Run` returns as soon as the work is durable. Progress is observed through the
execution, not by waiting on the call.

Each step gets its own durable queue, including the first, so the trigger
survives the process that created it. Acking a step and enqueuing the work it
produced happen in one transaction: a step is never marked done without its
downstream work existing, and never creates it twice.

Fan-out needs no special primitive. A step returning 50,000 items simply
enqueues 50,000 items; the queue absorbs the cardinality. A step returning
nothing is a terminal success recorded as *filtered*, so a deliberate filter is
never mistaken for lost work. A step that exhausts its attempts is dead-lettered
and produces nothing downstream, while every other item carries on.

## Streaming steps

A fan-out step sends its output when it returns. A step that turns one input
into very many outputs can send them while it runs. Wrap the handler in
`durableq.Stream`. It gets an `Out` handle bound to the item it runs.

```go
job := app.Job("document-ingestion").
    Step("discover", durableq.Stream(func(ctx context.Context, in Site, out durableq.Out[Page]) error {
        for batch := range pages(ctx, in.Root) {
            if err := out.Add(batch...); err != nil {
                return err
            }
        }
        return nil
    })).
    Step("crawl", crawl, durableq.After("discover"))
```

`Add` buffers items for every successor step. DurableQ commits the buffer to
the successor queues when it holds `FlushSize` items (default 500), or when
`FlushInterval` (default 1s) has passed since the last flush. The interval is
checked inside `Add`, so no background goroutine runs. `Flush` commits the
buffer at once. When `Flush` returns nil, the items are durable and successor
workers can claim them. `StepFlush(size, interval)` overrides both settings for
one step.

When the handler returns nil, items still in the buffer are committed with the
ack, in one transaction. When it returns an error, the buffer is dropped.
Items that were already flushed stay.

A flush commits only while this worker holds the item's lease. If the handler
overran `HandlerTimeout`, or another worker reclaimed the item, the flush
inserts nothing. `Add` and `Flush` return an error that wraps
`storage.ErrLeaseLost`, and every later call returns the same error at once.
After the handler returns, `Add` and `Flush` return `ErrOutClosed`.

Processing is at-least-once. A retried streaming step sends the items it
flushed in the earlier attempt again, so the successor steps must tolerate
duplicates. A streaming step needs at least one successor step.

## Asking what happened

```go
p, _ := app.Projection(ctx, exec.ID)

fmt.Println(p.Status)           // RUNNING or COMPLETE
fmt.Println(p.TerminalSuccess)  // items that made it all the way
fmt.Println(p.TerminalDLQ)      // items that did not
for _, leak := range p.Leaks {
    fmt.Println(leak)           // work the counts cannot account for
}
```

The projection is a query over durable state, never an in-memory counter, so the
answer is the same whichever process asks and survives any metrics retention
window.

It checks two invariants per edge: everything that entered a step is finished or
in flight, and what one step produced is what the next one received once the
upstream step settles. Work that disappears between stages is reported rather
than absorbed. A step that deliberately capped its output says so — otherwise
the counts balance perfectly while thousands of discovered items were never
emitted.

To follow one item:

```go
trace, _ := app.Lineage(ctx, exec.ID, itemID)
// discover  success
// crawl     success, 2 attempts
// process   dlq
// index     never entered
```

Lineage is durable state, not telemetry.

## Operating it

```bash
durableq queues                              # counts per queue
durableq runs                                # recent executions, status derived
durableq run <exec-id>                       # the run table above
durableq trace <exec-id> <item-id>           # one item through every step
durableq item <id>                           # one item and its attempt history

durableq dlq ls indexing.dlq                 # what failed and why
durableq dlq replay indexing.dlq -limit 100  # after fixing the worker
durableq dlq replay indexing.dlq -error-contains unsupported_pdf

durableq pause indexing                      # stop claiming; in-flight work finishes
durableq resume indexing
durableq gc -retention 168h                  # delete completed items; the DLQ is never swept
durableq gc -retention 0 -fold -filter-label crawl=gone,excluded  # the same, keeping their counts
```

Every working queue has a dead-letter queue named after it (`indexing.dlq`). The
DLQ belongs to the queue, not to an error type; the error stays as metadata on
the item, which is what makes `-error-contains` replay useful after a fix.

## Configuration worth knowing

| Field | Default | Why you would change it |
| --- | --- | --- |
| `PollInterval` | 200ms | Latency against database load. Polls are jittered so workers do not stampede. |
| `LeaseDuration` | 30s | How long after a crash before work is recovered. |
| `HeartbeatInterval` | `LeaseDuration/3` | Tolerates two missed beats before an item is reclaimable. |
| `HandlerTimeout` | 5m | A handler that overruns frees its worker slot and the item is retried. Per queue with `WithTimeout`, per step with `StepTimeout`. |
| `DrainTimeout` | 30s | How long `Stop` waits before handing work back. |
| `Retention` | 7 days | How long completed items are kept. `storage.RetentionNever` keeps them for ever; `storage.RetentionZero` sweeps them on the next pass. Dead-lettered items are never swept. |
| `SweepBatch` | 1000 | Most items one sweep statement deletes. |
| `SweepBudget` | 0 | How long one sweep pass keeps deleting full batches. Zero is one batch per `SweepInterval`; set it when more items finish per minute than one batch holds. |
| `Fold` | off | Keep counts, item history and lineage when completed items are swept. See below. |
| `HistoryRetention` | 7 days | With `Fold`, how long a swept item stays readable by `durableq item` and `trace`. |
| `FlushSize` | 500 | Items a streaming step buffers before it commits them. `StepFlush` sets it per step. |
| `FlushInterval` | 1s | Longest a streaming step holds buffered items; checked inside `Add`. |
| `DefaultPolicy` | 5 attempts, 5s / 30s / 2m / 10m, 10% jitter | Per queue with `WithPolicy`, per step with `StepPolicy`. |

The policy is snapshotted onto an item when it is enqueued, so changing a
queue's policy never rewrites work already in flight. Timeouts are not:
`HandlerTimeout`, `WithTimeout` and `StepTimeout` are each worker process's
own setting, so during a rolling deploy an attempt gets the limit of
whichever worker claimed it.

## Sweeping without losing counts

Projections, `Stats` and lineage are queries over the items table, so sweeping
a completed item normally removes it from them too, and `Retention` is also how
far back a run's numbers reach. With `Fold`, the statement that deletes a batch
of completed items also adds them to saved per-step counts, a per-hour done
tally and a per-day item history, and every reader adds those to the rows still
in the table in one statement. Nothing anyone reads changes when an item is
swept, a batch cut off part-way rolls back whole, and retention can drop to
`storage.RetentionZero`, which keeps the items table to the work in flight and
the dead letters:

```go
app, _ := durableq.New(durableq.Config{
    Store:       store,
    Fold:        true,
    Retention:   storage.RetentionZero,
    SweepBatch:  10_000,
    SweepBudget: 30 * time.Second,
})
app.Job("crawl", durableq.FilterLabels("gone", "excluded")) // see below
```

- `Stats` keeps reporting swept items as done for `postgres.Config.DoneWindow`
  (7 days) after they finished, as a seven-day sweep without folding would.
- `durableq item` and `trace` read a swept item from its history for
  `HistoryRetention`. The history keeps no payload, policy or `available_at`.
- `FilterLabels` names boolean payload fields that say why an item was
  filtered. A filtered item with one of them true is also counted under that
  label (`postgres.Store.FilteredByLabel`). The payload is read when the item
  is swept, so items that finished before the option was set count too.
- The readers read the saved tables whether or not anything folds, so apply
  migration 3 before deploying a version that has them.
- `durableq gc -fold` folds the same way. A `gc` without `-fold` on an
  installation that folds loses the counts of what it deletes.

## Shutdown

`app.Stop(ctx)` stops claiming, gives running handlers `DrainTimeout` to finish,
and hands back anything still running **without consuming an attempt**. Work
interrupted by a deploy does not count against its retry budget. A handler that
finished successfully during shutdown is acked rather than thrown away.

## Examples

```bash
export DURABLEQ_DATABASE_URL='postgres://...'

go run ./examples/queue    -schema durableq_example   # a queue on its own
go run ./examples/pipeline -schema durableq_pipeline  # the four-step job
```

Both migrate their own schema and print what happened.

## Testing your handlers

The storage conformance suite is exported so a new backend can prove itself
against the same semantics:

```go
storagetest.Run(t, storagetest.Harness{
    New: func(t *testing.T) (storage.Store, storagetest.Clock) { ... },
})
```

## Observability

DurableQ does not depend on a metrics library. Implement `durableq.Observer` and
hand it to `Config`; an adapter over whatever your application already runs is a
few lines.

```go
app, _ := durableq.New(durableq.Config{
    Store:         store,
    Observer:      myMetrics{},   // ItemsClaimed, ItemFinished, LeasesExpired, ...
    DepthInterval: 15 * time.Second, // queue depth is the one polled gauge; off by default
})
```

The interface carries `queue`, `step` and `worker` and never an execution or
item id. High-cardinality identifiers belong in logs and traces, and making that
structural means nobody has to remember it. An idle poll emits nothing, so a
worker with no work does not look busy on a dashboard.

## Performance

On a laptop (Colima, PostgreSQL 16 in Docker, 6 vCPU), 100,000 items through the
four-step pipeline — 200,101 item transitions — took 2m42s at roughly 1,230
item-steps/sec, with heap in use going from 3.4 MiB to 18.2 MiB and no growth in
goroutines. At 20,000 items the same pipeline runs at about 3,700
item-steps/sec, so throughput falls as the tables grow; if that matters for your
volumes, retention and per-queue partitioning are the levers to look at first.

Run it yourself:

```bash
DURABLEQ_LOAD=1 DURABLEQ_LOAD_ITEMS=100000 go test . -run TestLoad -timeout 30m -v
DURABLEQ_SOAK=1 DURABLEQ_SOAK_MINUTES=30 go test . -run TestSoak -timeout 45m -v
```

## Running durableq's own tests

They need a PostgreSQL to work against:

```bash
docker run -d --rm --name durableq-test-pg \
  -e POSTGRES_PASSWORD=durableq -e POSTGRES_DB=durableq_test \
  -p 45432:5432 postgres:16

go test ./... -race
DURABLEQ_RACE_SOAK=1 go test ./... -race   # the 60s sustained-load soak
```

Tests give themselves an isolated schema, so the whole suite runs in parallel
against one database with no truncation between runs. Nothing sleeps to
synchronise: tests wait on signals or advance an injected clock.

## Project status

DurableQ is v0.x, pre-1.0. PostgreSQL is the only supported backend. The
exported API may still change between minor versions; see CONTRIBUTING.md.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Contributions require a DCO
sign-off (`git commit -s`).

## Security

See [SECURITY.md](SECURITY.md) for how to report a vulnerability.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

## Project origin

DurableQ was designed and built at [Unilinq Inc](https://unilinq.ai/) to run
the ingestion pipelines behind its data plane, and open-sourced in 2026 under
the Apache License 2.0. Initial design and implementation: Chitresh
Deshpande.
