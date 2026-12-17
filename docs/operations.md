# Operating the adapter

This note covers the settings that decide how `orka-storage-postgres` behaves
under load: its connection pools, how many calls it admits, its background
maintenance, its metrics, and the PostgreSQL server settings that matter to a
workload of `SERIALIZABLE` transactions. The design behind them is in
[design.md](design.md). Run `orka-storage-postgres --help` for every flag.

Measurements quoted here were taken on a shared development machine against
PostgreSQL 17 in Docker. They show direction and rough size, not what a
production server will do.

## Connection pools

| Flag | Default | Meaning |
| --- | --- | --- |
| `--max-conns` | 16 | Connections in the main pool, which serves every write and the reads the other two pools do not. |
| `--read-max-conns` | 8 | Connections in the read pool, which serves the reads no write waits for: interactive reads and `GetResult`. `0` serves them from the main pool. |
| `--control-max-conns` | 2 | Connections in the control pool: `Describe`, `HealthCheck`, controller epoch and binding calls. |
| `--min-conns` | 4 | Connections each pool opens at start and keeps open, capped at the pool's size. `0` keeps none. |

- **Size the server for the pools.** Each replica holds up to `--max-conns` +
  `--read-max-conns` + `--control-max-conns` connections (26 with the
  defaults), plus one while it migrates at start. Each replica keeps
  `--min-conns` per pool open even when idle (4 + 4 + 2 with the defaults).
  The total across replicas must fit the server's `max_connections` with room
  for operators and monitoring.
- **Reads have their own pool.** Lists, searches, reports, results and
  lookups, which are what a dashboard and the controller's own queries make,
  take their connection from the read pool. Under load every connection of
  the main pool is in a write's transaction and each call waits its turn for
  one; a read that shares the pool waits in the same queue, and a slow report
  that shares it holds a connection the writes are waiting for.
- **Three kinds of read stay on the main pool**: the Task data fence and Task
  Job authority reads Orka makes before each fenced write, which arrive at
  the rate of the writes and would bring the writers' queue to the read pool
  with them; bulk reads other than `GetResult`, such as `GetArtifact`, which
  may carry megabytes; and background reads such as exports, which may run
  for minutes.
- **Size the read pool for the reads in flight.** Each read holds a
  connection while its statement runs, so many open dashboards, or reports
  over long periods, need more of them. Raise `--read-max-conns` when
  `orka_storage_postgres_pool_empty_acquire_wait_seconds_total{pool="read"}`
  grows. A read pool does not make a read's own statement faster: a report
  that takes 100 ms on a busy server still does.
- **What the read pool costs and gains.** It adds connections, so on a server
  short of CPU each statement runs a little slower. On a shared, busy machine
  with 8 readers, 27 pairs of runs with and without it, at 64 and at 256
  writers, had the median read 30% to 55% lower with it, and no wait for a
  connection. The write rate was lower with it in 18 of the 27, by 3% to 14%
  in the three larger sets and 30% in the smallest, and the p99 of all reads,
  which the reports set, went either way. Giving the same 8 connections to the
  main pool instead kept the reads in the writers' queue: at 256 writers it
  did no better for reads than no read pool. With 32 readers that never
  paused, all 8 connections were in use and reads waited as long as they did
  without the pool. Set `--read-max-conns=0` where the write rate matters more
  than how soon a list loads.
- **More connections are not more throughput.** Every connection in use is a
  concurrent `SERIALIZABLE` transaction, and concurrent transactions that
  touch the same rows fail and run again. In one sweep of the concurrent Task
  harness on an empty dataset with 256 Tasks in flight, pools of 8, 16, 32 and
  64 gave 2.3, 4.6, 7.2 and 10.3 retries per committed write, and a Task
  finished soonest with 16. Raise `--max-conns` only when
  `orka_storage_postgres_pool_empty_acquire_wait_seconds_total` shows calls
  waiting for a connection while
  `orka_storage_postgres_transaction_retries_total` stays low.
- **Warm connections.** A connection lives at most 45 minutes, so it renews
  its Entra token and follows DNS after a failover; one beyond `--min-conns`
  closes after 5 idle minutes. Without `--min-conns` the first call after a
  quiet spell waits for a new connection and its sign-in.
- **Pings.** The pool pings a connection before handing it out only if it sat
  idle for more than 30 seconds. pgxpool's own threshold is 1 second, which
  costs a call that arrives every few seconds a round trip before its
  transaction: measured after 1.5 seconds idle, acquiring a connection took
  about 2 ms with the 1 second threshold and 3 µs without the ping. The price
  is after a failover: a call that gets a connection used within the last 30
  seconds, which the server has since dropped, fails as unavailable instead of
  being given another connection. Orka sends a failed write again.

## Call limits

adapterkit admits a bounded number of calls of each class at once. A call
beyond its class's limit is not queued: it is refused at once with reason
`OVERLOADED`, which Orka's storage client sees as `ErrUnavailable`. Orka sends
a refused write again, after 50 ms and then with growing pauses for up to 30
seconds. It does not send a refused read again; the caller gets the error.

| Flag | Default | With 16 connections | Calls |
| --- | --- | --- | --- |
| `--max-interactive-calls` | 8 × `--max-conns` | 128 | Everything not listed below: Task, Session, event, usage and dashboard reads and writes. |
| `--max-bulk-calls` | `--max-conns` | 16 | Calls that may carry megabytes: results, prompt result receipts, artifacts, sealed snapshots and native sessions, export records. |
| `--max-background-calls` | ⅛ of `--max-conns` | 2 | Maintenance, import and export. |
| (none) | 8 | 8 | Control calls, on the control pool. |

- The limits follow `--max-conns`, so a larger pool admits more calls without
  further flags. One client connection carries every call the limits admit
  (HTTP/2 `MaxConcurrentStreams` is their sum, and at least 256), so the calls
  of one class never wait at the client behind those of another.
- An admitted call that finds every connection of its pool in use waits for
  one, in arrival order, within its class's time limit. So the interactive
  limit is how deep that queue may grow before calls are refused instead.
- **Reads and writes share the interactive limit.** adapterkit admits by call
  class, not by pool, so the read pool keeps a read from waiting behind
  writes for a connection, but not from being refused when writes alone fill
  the limit; `--read-max-conns` does not change it. If
  `orka_storage_server_requests_total{reason="OVERLOADED"}` shows reads
  refused while the read pool has idle connections, raise
  `--max-interactive-calls`.
- **Bulk calls are admitted for the whole main pool**, as adapterkit's own
  default is for a pool of 16. They are on every Task's path (`SaveResult`,
  `CommitSealedSessionTurnFinalization`, `GetResult`), and Orka does not send
  a refused read such as `GetResult` again, so a lower limit would turn load
  into errors. A bulk call that finds every connection in use waits for one.
  If large results or artifacts hold connections long enough to starve
  interactive calls, lower `--max-bulk-calls`.
- **Background calls get an eighth of the pool**: maintenance, import and
  export are on no Task's path, and an export can hold its connection for
  minutes.
- Watch `orka_storage_server_requests_total{reason="OVERLOADED"}` on the probe
  address, by method: any sustained rate means a limit is too low for the
  load, or the database too slow for it.

## Readiness and the dataset description

The wire server admits a read that names its dataset on a description of the
Store no older than 5 seconds, and otherwise describes the Store first, on the
control pool. The adapter checks readiness, which renews the description,
every 2 seconds, so no read pays for a `Describe`. `Describe` itself takes a
few milliseconds: it reads the dataset row, the server's settings and the
dataset's size, and checks whether any table holds a record, starting with
the controller epochs so that its predicate lock lands on a table only an
epoch advance or mirror sync writes.

## Operation receipt pruning

Every write leaves an operation receipt, kept for 75 minutes (the contract's
hour plus an allowance for clock steps). Nothing in Orka prunes a storage
adapter's receipts, so the adapter does:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--receipt-prune-interval` | `1m` | How often a pruning pass starts, give or take a quarter. `0` turns pruning off. |
| `--receipt-prune-batch` | 25 | Receipts one transaction removes. |

- A pass removes expired receipts a batch at a time, 10 ms apart, until a
  batch comes back short. A full batch took about 7 ms on the test server,
  and up to 45 ms while other work saturated it, so one replica removes
  between about 500 and 1,500 receipts a second. The harness reached 230
  writes a second on the same server. If writes are sustained above the
  pruning rate, `operation_receipts` grows: raise the batch size, and read
  the next point.
- **Keep batches small.** The pruning transaction reads each receipt it
  removes through the primary key, into which every write inserts. Measured on
  PostgreSQL 17 with default settings, a batch of 30 held predicate locks on 30
  single index pages; a batch of 50 held one on the whole index, and a batch of
  200 one on the whole table. A lock that wide makes every concurrent write a
  candidate for a serialization failure. The server settings below move that
  threshold.
- Every replica prunes. Their passes start at different times, and two that
  meet remove different receipts after one of them runs again; with many
  replicas, turn pruning off on all but one or two.
- With pruning off everywhere, `operation_receipts` grows without bound, and
  it holds a copy of each write's result.
- `orka_storage_postgres_receipts_pruned_total`,
  `..._receipt_prune_passes_total` and `..._receipt_prune_failures_total`
  show it working. A failed pass is logged and tried again an interval later.

## Metrics

adapterkit serves the calls' metrics, `orka_storage_server_*`, at `/metrics`
on `--probe-address`. It has no way for an adapter to add to them, so the
adapter's own metrics are served at `/metrics` on `--metrics-address`, which
is empty by default: set it, for example to `:9090`, and scrape both.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `orka_storage_postgres_transaction_retries_total` | | Transactions run again after a serialization failure or deadlock. Divide by the write rate for retries per write. |
| `orka_storage_postgres_pool_acquires_total` | `pool` | Connections acquired. One per transaction attempt. |
| `orka_storage_postgres_pool_acquire_seconds_total` | `pool` | Time spent acquiring. |
| `orka_storage_postgres_pool_empty_acquires_total` | `pool` | Acquires that found every connection in use. |
| `orka_storage_postgres_pool_empty_acquire_wait_seconds_total` | `pool` | Time those acquires waited. |
| `orka_storage_postgres_pool_canceled_acquires_total` | `pool` | Acquires that ended with their call. |
| `orka_storage_postgres_pool_connections` | `pool`, `state` | Connections `acquired`, `idle` and `constructing`. |
| `orka_storage_postgres_pool_max_connections` | `pool` | The pool's size. |
| `orka_storage_postgres_pool_connections_opened_total` | `pool` | Connections opened. |
| `orka_storage_postgres_pool_connections_closed_total` | `pool`, `reason` | Connections closed for `lifetime` or `idle`. |
| `orka_storage_postgres_receipts_pruned_total` | | Expired receipts removed. |
| `orka_storage_postgres_receipt_prune_passes_total` | | Pruning passes that ran to their end. |
| `orka_storage_postgres_receipt_prune_failures_total` | | Pruning passes an error ended. |

`pool` is `main`, `read` or `control`; without a read pool there is no `read`
series. The counters come from pgxpool's own
statistics, read at each scrape; no call does extra work for them. Which
statements conflict is not exported: find a hot spot with the server's log or
the harness in `internal/pgstore/perf_test.go`.

## PostgreSQL server settings

Every transaction is `SERIALIZABLE`, so PostgreSQL tracks what each one read
with predicate locks, and it widens them when a transaction holds many: locks
on rows become a lock on their page, and locks on pages become a lock on the
whole table or index. A wide lock is correct but conflicts with more
concurrent writes, and each conflict can cost a transaction a retry. Three
[settings](https://www.postgresql.org/docs/17/runtime-config-locks.html)
decide when that happens. The adapter changes none of them; set them on the
server, where the service allows.

| Setting | Default | Takes effect | Meaning |
| --- | --- | --- | --- |
| `max_pred_locks_per_transaction` | 64 | Server restart | Sizes the shared predicate lock table: this many locked objects for each connection the server allows. |
| `max_pred_locks_per_relation` | -2 | Configuration reload | Pages or rows of one table or index a transaction may lock before the lock covers all of it. A negative value divides `max_pred_locks_per_transaction` by its absolute value, so the default is 32. |
| `max_pred_locks_per_page` | 2 | Configuration reload | Rows of one page a transaction may lock before the lock covers the page. |

- With the defaults, a transaction that reads more than about 30 pages of one
  table or index locks all of it. The measured case is the receipt pruning
  batch above: 30 rows kept page locks, 50 did not. Any transaction that
  reads that widely, such as a long list or a cleanup of many records, can
  cross the same threshold.
- Raise `max_pred_locks_per_transaction` first, for example to 256: the
  per-relation limit follows it (to 128 with the default -2), and the lock
  table grows with it, so wide locks are no longer forced by a full table
  either. It costs shared memory in proportion to `max_connections` and needs
  a restart.
- `max_pred_locks_per_relation` and `max_pred_locks_per_page` can be raised
  alone with a reload when a restart is not possible, as long as
  `max_pred_locks_per_transaction` leaves room for the locks they keep.
- These recommendations follow from how the thresholds work and from the lock
  counts measured above; their effect on throughput was not measured here.
  Change them one at a time and watch
  `orka_storage_postgres_transaction_retries_total` against the write rate.
- `max_connections` must cover every replica's pools, as above.

`work_mem` (default 4MB, takes effect on a reload) bounds what one step of a
statement keeps in memory before it writes to temporary files. Usage reports
are the statements that cross it: on a seeded namespace of 21,000 usage
records the report of all time wrote about 25 MB to temporary files and the
report of the last 7 days about 3 MB. `work_mem` of 32MB kept both in memory
and made neither measurably faster, so the default is fine here. Where
temporary files are slow, watch `temp_bytes` in `pg_stat_database` before
raising it, and remember that every connection may use that much for each
such step.
