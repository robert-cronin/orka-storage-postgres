# orka-storage-postgres

A PostgreSQL storage adapter for [Orka](https://github.com/orka-agents/orka).

Orka keeps its application state behind a storage contract, `orka.storage.v1`, defined in
[`pkg/storage/v1`](https://github.com/orka-agents/orka/tree/main/pkg/storage/v1). By default
Orka serves it from an embedded SQLite database. A storage adapter is a separately deployed
process that serves the same contract from another database over Orka's gRPC storage transport
(`pkg/storage/v1/wire`). This adapter serves both contract parts, `state.v1` and `artifacts.v1`,
from PostgreSQL 16 or later, including Azure Database for PostgreSQL flexible server with
Microsoft Entra ID authentication.

## Status

Under development. The provider is built one contract family at a time, and each step must pass
the matching cases of Orka's shared conformance suite, `pkg/storage/v1/storagetest`, both in
process and over the wire transport. Until every family passes, the adapter refuses to serve
Orka. The design, and the order in which families are built, are described in
[docs/design.md](docs/design.md).

## How it works

- Each dataset is one PostgreSQL schema. The adapter creates and migrates it.
- Every contract method runs as one `SERIALIZABLE` transaction, and every write is checked
  against the dataset, its controller epoch fence and its operation receipt in the transaction
  that commits it, as the contract requires.
- On Azure, the adapter signs in with a Microsoft Entra ID access token from workload identity,
  refreshed before it expires, and sends it only over TLS that verifies the server's
  certificate and host name (`sslmode=verify-full`). Password sign-in is for local and CI
  databases: it reaches only loopback addresses, Unix sockets and hosts named with
  `--password-host`, and never an Azure server.
- The adapter process is built on Orka's `wire/adapterkit`: TLS, client authentication by bearer
  token or mTLS, per-class concurrency limits, and health, readiness and metrics endpoints.
- While it serves, the adapter prunes the dataset's expired operation receipts in small batches.

## Operating it

[docs/operations.md](docs/operations.md) covers the flags that matter under load and the
PostgreSQL settings to review. In short:

| Flag | Default | |
| --- | --- | --- |
| `--max-conns`, `--read-max-conns`, `--control-max-conns` | 16, 8, 2 | Size of the main, the read and the control connection pool. |
| `--min-conns` | 4 | Connections each pool keeps open, capped at its size. |
| `--max-interactive-calls`, `--max-bulk-calls`, `--max-background-calls` | 8, 1 and ⅛ times `--max-conns` | Calls admitted at once, by class; one more is refused as overloaded. |
| `--receipt-prune-interval`, `--receipt-prune-batch` | `1m`, 25 | Pruning of expired operation receipts; an interval of `0` turns it off. |
| `--metrics-address` | none | Serves the adapter's pool, retry and pruning metrics, beside adapterkit's on `--probe-address`. |

## Running the conformance suite

The conformance tests need a PostgreSQL server; each test case creates and drops its own schema.

```bash
docker run -d --name orka-storage-postgres-test -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres postgres:17
export ORKA_STORAGE_POSTGRES_TEST_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
go test ./...
```

Without `ORKA_STORAGE_POSTGRES_TEST_DSN`, the tests that need a database are skipped.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Changes to the storage contract belong in Orka.

## License

[MIT](LICENSE)
