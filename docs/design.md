# Design: a PostgreSQL storage adapter for Orka

This repository builds `orka-storage-postgres`, a separately deployed storage
adapter that serves Orka's `orka.storage.v1` contract from PostgreSQL. It
implements the provider interfaces in
[`pkg/storage/v1`](https://github.com/orka-agents/orka/tree/main/pkg/storage/v1),
serves them over Orka's gRPC transport in `pkg/storage/v1/wire` through
`wire/adapterkit`, and proves its behavior with Orka's shared conformance suite,
`pkg/storage/v1/storagetest`. The target database is Azure Database for
PostgreSQL flexible server, reached with Microsoft Entra ID tokens; any
PostgreSQL 16 or later works with password authentication for development and
tests.

This note records the design before the code. It was written against
orka-agents/orka `main` at `f3c67643` and the `pkg/storage/v0.4.0` module tag,
which is `ContractRevision` 16 and wire `ProtocolRevision` 2. The storage work
it builds on is tracked in
[orka-agents/orka#512](https://github.com/orka-agents/orka/issues/512).

## 1. What Orka provides today

- **The contract.** `StateProvider` (state.v1) embeds about 45 store
  interfaces; `ArtifactProvider` (artifacts.v1) has the artifact store plus
  the ownership interfaces both parts share. The method catalog
  (`storagev1.Methods()`) lists 300 provider methods with their kind (read,
  write, admin), contract part, natural key and call class. Every write
  carries a `WriteEnvelope` and leaves an operation receipt.
- **The obligations.** Each method is atomic and linearizable per dataset,
  multi-record reads come from one snapshot, times round-trip to the
  nanosecond, provider-assigned sequences become visible in commit order, and
  the provider checks dataset, receipt, operation age, clock skew, dataset
  state and controller epoch fence in the transaction that commits each write.
  `docs/development/storage-contracts.md` in Orka states them and already
  gives PostgreSQL-specific guidance (isolation, migration locking, durability
  settings), which this design follows.
- **The suite.** `storagetest.RunState` and `RunArtifacts` take a factory that
  returns a provider over a fresh dataset. A fresh PostgreSQL schema per case
  is an explicitly supported isolation. `WithMaintenance` and
  `WithDurability` add cases that need a provider harness; `Parallel` runs
  families concurrently. `wire/wiretest` serves a provider over a TLS gRPC
  loopback, sending the families that have RPCs over the wire and calling the
  rest in process.
- **The reference engine.** `internal/store/sqlite` (about 26,000 lines
  without tests, 80 tables) is the provider Orka runs today. It gets
  linearizability from SQLite's single writer. This adapter ports its
  semantics, not its SQL: PostgreSQL runs transactions concurrently, so every
  read-then-write path needs the isolation described in section 5.

Two parts of the path from Orka to this adapter are not on Orka `main` yet:

1. **Wire coverage.** `main` carries 19 RPCs: Describe, HealthCheck, results,
   plans, prompt result receipts, messages and artifacts. The open layers
   [#1399](https://github.com/orka-agents/orka/pull/1399) (execution events),
   [#1401](https://github.com/orka-agents/orka/pull/1401) (operation
   receipts, controller epochs, dataset binding, write watermark) and
   [#1402](https://github.com/orka-agents/orka/pull/1402) (turn cleanup
   receipts, the epoch mirror, Task Job authority) add RPCs, and
   [#972](https://github.com/orka-agents/orka/pull/972) covers the rest of
   sessions, control and ownership. Gateway, memory, security, repository
   monitor, usage, AHP, auth session, sealed record and export families are
   not covered by these changes.
2. **Runtime binding.** Orka's storage configuration accepts an adapter
   binding, but the controller refuses it with
   `AdapterTransportUnavailable` (`storageconfig.Config.RequireEmbeddedSQLite`)
   until the storage client can reach a provider through `wire.Client`.

Neither blocks this adapter's development or conformance: the suite drives the
Go interfaces directly, and over `wiretest` it uses the wire for exactly the
families that have RPCs. The adapter needs no code change when Orka adds
RPCs; the server library maps them. Raising the `pkg/storage` pin is what
picks them up.

## 2. Module layout and the Orka pin

```text
cmd/orka-storage-postgres/   adapter process: configuration, pools, migrations, adapterkit.Serve
internal/pgstore/            the provider: one Store type implementing StateProvider and ArtifactProvider,
                             its migration runner, and its conformance and race tests
internal/pgstore/schema/     embedded, numbered SQL migrations
internal/pgconn/             pool configuration, Entra token source, pool lifetimes
internal/pgtest/             test helper: an isolated schema per test on a shared database
internal/tools/stubgen/      generates stubs for the contract methods not ported yet
docs/                        this note and operator documentation
```

- The module is `github.com/orka-agents/orka-storage-postgres`. From Orka it
  requires only `github.com/orka-agents/orka/pkg/storage`, which Orka publishes as its
  own module so a provider can import the contract, suite and wire library
  without Orka's module graph. It never imports Orka's `internal/` packages.
- **Pin.** `require github.com/orka-agents/orka/pkg/storage v0.4.0`, a tagged
  release. A new tag is adopted in its own pull request that bumps the
  version and runs the full suite, so a contract change shows up as a
  failing case in one place. Between tags, a pseudo-version of an Orka `main`
  commit is acceptable only when a needed change has merged but is not yet
  tagged, and is replaced by the next tag.
- **Vendored contract.** For now the module builds against a pre-release
  copy of `pkg/storage` in `third_party/orka-storage`, through a `replace`
  directive in `go.mod`. That copy is `ContractRevision` 20 and wire
  `ProtocolRevision` 16: it adds wire services for the families after layer 3,
  including the security scan, finding and scan ingestion services, and
  adapterkit's Kubernetes ServiceAccount token authentication. The copy is
  not edited here. It is replaced, together with the `replace` directive, by
  the first tag that carries that revision.
- The PostgreSQL driver is `github.com/jackc/pgx/v5` with `pgxpool`, used
  directly rather than through `database/sql`: it exposes `BeforeConnect` for
  Entra tokens, `pgconn.SafeToRetry` for send evidence, binary bytea, batched
  statements and `COPY`. Entra tokens come from
  `github.com/Azure/azure-sdk-for-go/sdk/azidentity`.
- `Describe` reports the pinned module's `storagev1.ContractRevision`. Until
  every family passes the suite, the process refuses to serve unless started
  with `--allow-incomplete`, and every method not yet ported returns
  `ErrIncompatible` naming the method. An incomplete build that serves logs
  those methods at startup. Its `HealthCheck` judges the dataset as a
  complete build's does, so it reports ready once the dataset is ready: a
  client can call the methods the build implements, and any other call fails
  as incompatible without committing anything.

## 3. Schema and types

**One dataset per PostgreSQL schema.** A dataset is the set of tables in one
schema (default `orka`) of one database. The adapter sets `search_path` to
that schema on every connection and never writes outside it. Tests create a
schema per case; production can host several datasets in one database. A
singleton row in `dataset` holds the dataset ID (UUID), origin, state,
schema version, bootstrap flag, installation binding, write watermark,
migration source and markers, and the guard generation described in section
5. Both contract parts are served from the same dataset by default, because
fenced artifact writes check cleanup generations that live with state, and
Orka's storage client refuses to split state and artifacts across stores.

**Types.**

| Contract value | PostgreSQL | Why |
| --- | --- | --- |
| `time.Time` | `orka_time`: a domain over `text COLLATE "C"`, fixed width `YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ` in UTC, checked by a pattern | Exact to the nanosecond for 0001–9999, ordered correctly by byte comparison and indexable. `timestamptz` keeps microseconds only, and a `bigint` of nanoseconds cannot hold years before 1678, including the zero time. |
| `*time.Time` | `orka_time` nullable | `NULL` is nil; the zero time is a value. |
| `string` | `text COLLATE "C"` | Byte order and byte equality, as SQLite's `BINARY` collation, independent of the server's locale. A schema test fails on any text column with another collation. |
| `[]byte`, encoded results, sealed records | `bytea` | Exact bytes. |
| JSON carried as `json.RawMessage` | `bytea` or `text`, never `jsonb` | `jsonb` reorders keys and drops whitespace, which would change digests. |
| integers, booleans | `bigint`, `integer`, `boolean` | |

The time encoding is the main deviation from PostgreSQL convention. Orka's
contract notes suggest `timestamptz` plus a separate nanosecond column; a
single fixed-width text column gives the same exactness with one column per
time and plain comparisons, and the SQLite engine also compares times as
text. A helper SQL function converts to `timestamptz` for operators.

**Strings and NUL.** PostgreSQL `text` cannot hold U+0000, which is valid
UTF-8 and so allowed by the contract's wire rules. The adapter refuses such a
string with `ErrValidation` and commits nothing (see section 10, question 1).
This blocks completion: layer 10 does not remove the incomplete-build guard
until the contract excludes U+0000, or, if it keeps it, until the affected
columns store such strings losslessly.

**Database encoding.** The adapter serves only a database whose server
encoding is UTF8. `Migrate` refuses another encoding with `ErrIncompatible`
before it creates anything. A dataset found in such a database is
incompatible: `Describe` reports it so, and every other call, the health
check included, returns `ErrIncompatible`. Orka's strings are UTF-8, and the
adapter counts their bytes both in SQL (`octet_length`) and in Go (`len`),
which agree only in UTF8. Another encoding would also refuse or convert some
strings.

**Case-insensitive matching** (`SearchTranscript`, memory search,
`ReasonContains`) follows SQLite: ASCII-only case folding and `LIKE` with
`%` and `_` as SQLite treats them. PostgreSQL's `lower` under `COLLATE "C"`
changes ASCII letters only, whatever the server's locale, and `LIKE ...
ESCAPE ''` has no escape character, as SQLite's `LIKE` has none.

## 4. Migrations

The schema is a sequence of embedded SQL files (`0001_dataset.sql`,
`0002_results.sql`, ...). Once a file has merged it never changes; a test
records each file's SHA-256 and fails on an edit. The runner follows Orka's
"Writer exclusivity and schema migration for adapters":

1. Open one dedicated connection (port 5432, never a transaction-pooling
   PgBouncer) and take a session advisory lock keyed by the schema name, so
   migrators serialize across replicas and the lock is released if the
   process dies.
2. In one transaction, lock the dataset row `FOR UPDATE` (the lock
   `AdvanceControllerEpoch` takes), so writes in progress finish, set state
   `migrating` and bump the guard generation.
3. Apply each pending file in its own transaction with `lock_timeout` set,
   recording the version with it. Steps that cannot run in a transaction,
   such as `CREATE INDEX CONCURRENTLY`, are written to be rerun (an invalid
   index is dropped and built again).
4. Return to `ready`, then release the advisory lock.

A crash leaves the dataset `migrating`, refusing new writes with
`ErrNotReady` while replays and reads continue, until a migrator runs again.
A dataset whose recorded version is newer than the binary knows is reported
as `incompatible`. A new, empty schema is created and given its identity
(origin `new`) by the same runner. The adapter migrates at startup by default
(`--migrate=auto`); `--migrate=off` plus a `migrate` subcommand supports
running it as a separate Job. `SchemaVersion` is `postgres/<n>`.

## 5. Transactions, isolation and fencing

**Every provider method is one transaction at `SERIALIZABLE`.** Orka's
contract notes warn that a PostgreSQL provider at `READ COMMITTED` can pass a
serial suite and still let two dispatchers claim one gateway event.
Serializable snapshot isolation makes every ported read-then-write path
behave as it does under SQLite's single writer without hand-placing a row
lock in each of about 150 write methods, and gives multi-record reads one
snapshot. Reads run `SERIALIZABLE READ ONLY`, not `REPEATABLE READ`, because a
read-only snapshot transaction can observe a state no serial order produces.

**Retries.** A serialization failure (`40001`) or deadlock (`40P01`) from any
statement, including `COMMIT`, means nothing committed. The runner rolls
back and reruns the whole method body with jittered backoff while the call's
deadline allows, then returns `ErrUnavailable`. The number of retries is
exported as a metric (`orka_storage_postgres_transaction_retries_total`, on
`--metrics-address`), so a workload that conflicts with itself is visible;
which statements conflict is found with the server's log or the performance
harness.

**Guard rows give fencing real-time order.** Serializability alone is not
enough for fences: a write that read epoch 5 may commit after
`AdvanceControllerEpoch` to epoch 6 has returned, because a single
read-write dependency forms no cycle. Every write therefore starts by
reading the rows that decide whether it may commit with `FOR SHARE`, and
every change to such a row is an `UPDATE` of it:

| Guard | Read `FOR SHARE` by | Updated by |
| --- | --- | --- |
| `dataset` row (state, binding, guard generation) | every write and `ResolveOperation` | `AdvanceControllerEpoch`, `SyncControllerEpochMirror`, migration, import, bind, detach |
| `task_data_namespaces` row of the namespace (created at generation 0 when missing) | writes that carry a Task data fence, for the fence's namespace and its Jobs' | cleanup deletions and `DeleteTaskJobRevocations` (generation), `RevokeTaskJob` and `ReleaseTaskDataFence` (revision) |

An advance waits for writes that hold the guard to finish. A write that
began before the advance and reaches the guard after it gets a serialization
failure, retries with a new snapshot, sees the new epoch and is refused with
`ErrFenced`. So once an advance, cleanup or revocation returns, no write
under the old fence can commit. The guard read also assigns the transaction
an ID, so a replay or `ResolveOperation` answer commits through the same
synchronous-replication wait as a write, as Orka's notes require.

**Commit and send evidence.** `COMMIT` runs under
`adapterkit.SettleContext`, so a cancelled call does not abandon a commit
already sent. Only a refusal the server reports with severity ERROR proves
that `COMMIT` rolled back, because PostgreSQL reports ERROR only before it
writes the commit record; a serialization failure there is retried. A FATAL
or PANIC can follow a commit record already made durable, for example when
the backend is terminated while it waits for a synchronous standby, so it is
`ErrOutcomeUnknown`, and so is a connection failure after `COMMIT` was sent.
A failure the driver reports as `SafeToRetry` (the request never left) is
`ErrUnavailable`. A rejected database login is the adapter's own credential,
not the caller's, so it is `ErrUnavailable`, never `ErrUnauthenticated`.

**Operation receipts.** `operation_receipts` keeps the operation ID, method,
request digest, state (`committed` or `aborted`), fence, issued time,
recorded time and the encoded result, inserted in the transaction of the
write. A replay returns the stored result after the Task data fence check, as
SQLite does; writes whose result names records keep identifiers and read
them again. Results are kept whole up to the contract's 10 MiB result bound.
Retention is `MinReceiptRetention` plus a 15-minute clock-step allowance, the
SQLite value; `PruneOperationReceipts` deletes expired receipts in bounded
batches ordered by an index on the recorded time. Orka's maintenance loop
prunes only its embedded SQLite store and calls no adapter, so the adapter
process calls it itself: every `--receipt-prune-interval` it removes the
expired receipts in batches of `--receipt-prune-batch`, small enough that the
transaction's predicate locks stay on single index pages. Connector custody receipts carry a custody scope so removing
the custody clears the receipt's copy.

**Leases** (Session locks, chat turns, gateway event and delivery claims,
outbox claims) are rows with an owner, token and expiry, decided against the
time the request carries, as contract revision 7 requires. They need no
advisory locks: the transaction that claims or renews one reads and writes
the row under serializable isolation. A claim of "the next" item reads in
the contract's order and does not use `SKIP LOCKED`, which would skip an item
whose holder is about to roll back.

A Session's Task lock and chat turn reservation live on its `sessions` row.
Every write that judges or changes them, or appends to the transcript, first
locks that row with `FOR NO KEY UPDATE`. Serializable isolation alone already
refuses a write that read the row before another write changed it, because
each such write also updates the row; the lock makes those writes wait at the
start instead of failing after their inserts.

**Provider-assigned sequences** (message IDs, transcript order, execution
event sequences, usage accounting order) come from a counter row per stream,
incremented in the inserting transaction. The row lock serializes
allocation, so sequence order is commit order, which a database sequence does
not give: with a sequence, a send that took a higher ID could commit first,
and a reader could consume it before the lower one appears. Message IDs use
one counter row for the dataset, so they stay unique across namespaces as
they are in the SQLite engine. A send takes its ID last, so the row is held
only until the commit; concurrent sends queue on it and the runner retries
the serialization failures that follow. Transcript order needs no counter: a
message takes the next even order after the transcript's last, as in the
SQLite engine, while its write holds the Session row.

**Bounded reads.** Message batches stop at `MaxMessageBatch` messages or
before `MaxMessageBatchBytes`, using a running sum ordered by message ID.
Paged lists use keyset cursors over the contract's sort keys. That includes
the lists the SQLite engine pages by row offset: the repository monitor
lists, scan runs, review slices, findings and dropped findings. Their cursor
is an opaque string in the contract, so the adapter issues its own: the sort
key of the page's last record. Where an index carries the list's order, it
seeks to that key, and a deep page does not read the pages before it. The
adapter refuses any cursor it did not issue, a SQLite offset among them,
with `ErrValidation`, so a cursor does not carry over from one engine to
the other.

## 6. Provider clock, incarnation and durability

- **Clock.** The provider clock is the database server's `clock_timestamp()`,
  read in the transaction that uses it. It is the same clock for every adapter
  replica, so receipt age, operation expiry, clock skew and `ObservedAt`
  agree across replicas.
- **Incarnation** is a digest of `pg_postmaster_start_time()`,
  `inet_server_addr()` and `inet_server_port()`. It changes when the server
  restarts or a standby is promoted, and stays the same otherwise.
- **Durability class** is configuration, checked against what the role can
  see. `local-fsync` is the default and fits a server without high
  availability. `synchronous-replicated` may be declared only for a server
  with zone-redundant or same-zone high availability, and the adapter refuses
  to start with it unless `fsync`, `full_page_writes` and
  `synchronous_commit` are on and `synchronous_standby_names` names a
  standby. The adapter sets `synchronous_commit=on` on
  every connection. A development server that does not sync its commits is
  declared `local-buffered`, and Describe never reports a class stronger than
  these settings support. Without
  full-page writes a crash can tear a page the write-ahead log cannot repair,
  so that counts as `local-buffered`. The adapter never declares
  `async-replicated`, whose post-switch write gate it does not implement.
- **Usage** is `pg_total_relation_size` summed over the schema's tables.

## 7. Artifacts: PostgreSQL, not Blob Storage

Artifacts are stored as `bytea` in the same dataset. An artifact is at most
`MaxArtifactBytes` (10 MiB), and the contract keeps an artifact's bytes and
metadata together, orders replacement by write stamp, fences writes on Task
data generations held with state, and moves both in export. In one database
all of that is one transaction and one receipt. Blob Storage would need a
two-phase write (upload, then commit metadata), orphan collection, a second
identity and credential, and its own export path, for a volume that is small
in practice. An artifacts-only Blob provider can be a separate adapter later
if volume or cost calls for it; artifacts.v1 can be bound separately once
Orka allows it.

## 8. Authentication and connection pooling

**Entra ID.** With `--auth=entra`, `pgxpool.Config.BeforeConnect` sets each
new connection's password to an access token for
`https://ossrdbms-aad.database.windows.net/.default` from
`azidentity.NewDefaultAzureCredential`, which uses workload identity in
Kubernetes. A small cache reuses the token until five minutes before it
expires, so each new connection presents a valid token. The PostgreSQL user
is the Entra principal's role name, given in the connection string. The
token is a bearer credential, so the adapter refuses Entra sign-in unless
every host it may try is reached with `sslmode=verify-full`. Tokens are
never logged.

**Passwords** (`--auth=password`, from a mounted file) are for local and CI
databases only, and the check fails closed. Every host the connection may
try must be a loopback address, a Unix socket or a host the operator names
with `--password-host`; any other host is refused, so a DNS alias or an
address cannot carry a stored password to an Azure server. An
`*.postgres.database.azure.com` host is refused even when named.

**Pools.** Three `pgxpool` pools on direct connections (port 5432):

- a control pool (default 2 connections) for the methods the catalog gives
  `CallControl`, such as `Describe`, `HealthCheck`,
  `AdvanceControllerEpoch`, `ResolveOperation` and the binding methods, so
  health and ownership checks get through when storage traffic saturates the
  main pool;
- a read pool (default 8, none with `--read-max-conns=0`) for the reads no
  write waits for: the interactive reads, such as lists, searches and
  reports, and `GetResult`. They run the same `SERIALIZABLE READ ONLY`
  transaction on the same server as on any other pool, so a read still sees
  every write that returned before it began; only the queue for a connection
  differs;
- a main pool (default 16) for everything else: every write, the Task data
  fence reads Orka makes before each fenced write, and the other bulk and the
  background reads.

Connections live at most 45 minutes with jitter, so they renew their tokens
and follow DNS after a failover, and idle ones close after 5 minutes, except
the `--min-conns` (default 4, capped at the pool's size) each pool opens at
start and keeps, so a call after a quiet spell does not wait for a connection
and its sign-in. The pool pings a connection before handing it out only when
it sat idle for more than 30 seconds, not pgxpool's 1 second, which cost
low-rate calls a round trip each. Each connection sets `application_name`,
`search_path`, `synchronous_commit=on` and
`idle_in_transaction_session_timeout`. Call deadlines come from the call's
context, which adapterkit bounds per call class. The migration runner uses
its own connection. Pool sizes must fit the server tier's `max_connections`
across replicas; the adapter is stateless apart from its pools, so it can run
more than one replica.

**Admission.** adapterkit admits a bounded number of calls of each class and
refuses the next as overloaded. The limits follow the main pool: 8 times its
size for interactive calls, its size for bulk calls and one eighth of it for
background calls, each settable by flag. They count a class's reads and
writes together, whichever pool serves them. An admitted call that finds
every connection of its pool in use waits for one. The adapter checks readiness every 2
seconds, under the 5 seconds a description of the dataset stays good for
admitting reads, so no read describes the Store first.
[operations.md](operations.md) has the flags, the metrics and the PostgreSQL
settings to review.

## 9. Testing and CI

- **Database.** Tests read `ORKA_STORAGE_POSTGRES_TEST_DSN`. Each storagetest
  case gets a new schema (`CREATE SCHEMA`, migrations, a new dataset) and
  drops it at cleanup, so families run with `storagetest.Parallel()`. Without
  the variable, database tests skip locally; CI sets
  `ORKA_STORAGE_POSTGRES_REQUIRE_DB=1` so a missing database fails instead.
  CI uses a GitHub Actions `postgres` service container; locally,
  `make test-db` starts one with Docker. No testcontainers or kind: the suite
  needs only a database, and kind belongs to a later end-to-end check with
  Orka itself.
- **Runs.** `RunState` and `RunArtifacts` in process, with
  `WithMaintenance` (Enter and Exit drive the real migration runner's
  `migrating` state) and `WithDurability` (Restart closes the provider and
  opens a new one over the same schema; no failovers are declared for
  `local-fsync`). Both run again through `wiretest.State` and
  `wiretest.Artifacts` with `RecomputesRequestDigests`, so every family with
  RPCs crosses a real TLS gRPC loopback.
- **Per-layer case list.** Until the last layer, the factory skips every case
  whose name matches no entry of `internal/pgstore/ported_test.go`, using
  `t.Name()`. Entries name families and, for cross-cutting families
  (`write-envelopes`, `missing-envelopes`, `maintenance`, `durability`,
  `timestamps`, `concurrency`), the methods or cases a layer has ported. Each
  layer adds its entries. Layer 10 removes the list, and a test then
  requires that nothing is skipped except the export cases, which the suite
  skips until the provider reports `export.v1` in layer 11.
- **Own tests** cover what the suite cannot see: the time codec at its
  bounds, error and retry classification, the fencing races of section 5
  (an advance, cleanup or revocation racing in-flight writes), concurrent
  migrators and a crash mid-migration, guard-row coverage, collation and the
  Entra token source with a fake credential.
- **CI** (GitHub Actions): `go build`, `go vet`, `golangci-lint` (v2, the
  linters Orka enables), and `go test -race ./...` against PostgreSQL 17,
  with a second job on PostgreSQL 16 for the conformance run. Actions are
  pinned by commit SHA.

## 10. Questions for Orka

These change the contract or Orka itself, so the adapter does not decide
them alone.

1. **U+0000 in strings.** PostgreSQL `text` cannot store it. Smallest
   change: add "Strings contain no U+0000" to the wire rules in
   `pkg/storage/v1/provider.go`, with `ErrValidation` for a provider that
   cannot store one, and check it in the wire client. Until then the adapter
   refuses such strings with `ErrValidation`.
2. **Case-insensitive matching** is not specified beyond "case-insensitive".
   SQLite folds ASCII only; the adapter matches that. Smallest change: state
   ASCII folding in the method docs.
3. **Export.** SQLite does not implement `export.v1` yet, so there is no
   source to import an existing installation from. The adapter implements
   export and import last (layer 11), after the rest passes.
4. **Wire coverage and runtime binding** (section 1). Running Orka on this
   adapter needs every family's RPCs and a controller that dials
   `wire.Client`. Until both exist, the adapter is exercised through
   storagetest and wiretest only.

## 11. Layer plan

Each layer is one pull request to `main`, at most about 3,000 changed lines
including tests, that passes the conformance cases it adds to the case list
in process and over the wire, with CI green. Line counts are estimates from
the size of the SQLite code each layer ports.

| # | Layer | Contract scope | Suite families | Est. lines |
| --- | --- | --- | --- | --- |
| 0 | Design | this note | none | 450 |
| 1a | Dataset and ownership | migration runner, time codec, dataset and `Describe`/`HealthCheck`, transaction runner, `AdvanceControllerEpoch`, epoch mirror, binding, stubs, CI | describe, controller-epoch-mirror, dataset-binding and controller-ownership, each without the cases that need a later family | 2,700 |
| 1b | Writes and receipts | envelope checks, operation receipts (`ResolveOperation`, `PruneOperationReceipts`), write watermark, fencing race tests | write-watermark, installations, the write-catalog cases of `AdvanceWriteWatermark` | 1,000 |
| 1c | Adapter process | command, pools and Entra ID sign-in | none; unit tests and a local smoke run | 650 |
| 2 | Tasks and artifacts | results, plans, prompt result receipts, messages and budget, Task data fences, Task Job authority, artifacts | results, plans, messages, message-budget, task-data-fences, task-job-authority, result-write-order, artifact-fence, all of `RunArtifacts` | 2,600 |
| 3 | Sessions | sessions, transcripts, type and creation readers, locks, chat turns and the turn committer, fenced owner writes, lease clocks, token counts | sessions, session-locks, chat-turns, lease-clocks | 3,000 |
| 4 | Session turns | soul, lineage, turn records, cleanup persistence, turn cleanup receipts | session-soul, session-lineage, session-turn-records, session-cleanup-persistence | 2,800 |
| 5 | Outbox and events | outbox persistence and backlog, execution events, grouped events, usage | outbox-persistence, execution-events, grouped-execution-events, usage | 2,800 |
| 6 | Gateway | gateway events, deliveries, messages, Task and Session cleanup | gateway-events, gateway-deliveries, gateway-cleanup | 3,000 |
| 7 | Security | security records and scan ingestion | security, scan-ingestion | 2,400 |
| 8 | Repository monitors | monitors, runs, work actions and the workflow records they own | repository-monitors | 2,700 |
| 9 | Memory, AHP, auth | memories, proposals, consolidation and runs, AHP, auth sessions | memories, memory-proposal-application, memory-consolidation, memory-consolidation-runs, ahp, auth-sessions | 3,000 |
| 10 | Sealed records and completion | sealed snapshots and lifecycle, native sessions, connector custody and consents; remove stubs and the case list; full suite including concurrency, lost-responses, grouped-writes, protocols, maintenance and durability; container image and deployment example | everything | 3,000 |
| 11 | Export and import | `export.v1`: 74 families, import sessions, migration markers | export-import | 3,000 |

That is about 33,000 lines in fourteen pull requests. Layer 1 measured over
the bound once written, so it opened as three (1a to 1c); any later layer
that does splits the same way, at an interface boundary, before it opens.
Line counts exclude the generated stubs, which shrink with every layer. At
about one layer a day, the adapter passes the whole suite in two to three
weeks of work; review time decides the calendar.
