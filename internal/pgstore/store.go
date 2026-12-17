// Package pgstore is a PostgreSQL provider of Orka's orka.storage.v1
// contract. A Store serves one dataset: the tables of one PostgreSQL schema,
// created and upgraded by Migrate.
package pgstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// The Store serves both contract parts from one dataset.
var (
	_ storagev1.StateProvider    = (*Store)(nil)
	_ storagev1.ArtifactProvider = (*Store)(nil)
	_ storagev1.SecurityStore    = (*Store)(nil)
)

const (
	// receiptRetention is how long an operation receipt or aborted record is
	// kept: the contract's minimum plus receiptClockStepAllowance.
	receiptRetention = storagev1.MinReceiptRetention + receiptClockStepAllowance
	// receiptClockStepAllowance bounds how far the database server's clock
	// may step back, in total, between pruning and a later resolution.
	receiptClockStepAllowance = 15 * time.Minute
	// maxReceiptResultBytes is the largest encoded result a receipt keeps.
	// Results are kept whole, and the contract's largest result is
	// MaxResultBytes.
	maxReceiptResultBytes = 64 << 20
)

// Config configures a Store.
type Config struct {
	// Main serves every call that Read and Control do not. Its connections
	// must use the dataset's schema as their search_path.
	Main *pgxpool.Pool
	// Read serves the interactive reads no write waits for, such as lists,
	// searches and reports, so that they do not wait for a connection behind
	// the writes, nor the writes behind a slow report: see Store.readPool.
	// Nil uses Main.
	Read *pgxpool.Pool
	// Control serves the calls the method catalog gives CallControl, such as
	// Describe and AdvanceControllerEpoch, so they get through when Main is
	// saturated. Nil uses Main.
	Control *pgxpool.Pool
	// Durability is the class the operator declares: local-fsync (the
	// default); synchronous-replicated, for a server with synchronous high
	// availability; or local-buffered, for a development server that does not
	// sync its commits. Describe reports a weaker class when the server's
	// settings do not support the declared one. async-replicated is not
	// supported: the adapter has no post-failover write gate.
	Durability storagev1.DurabilityClass
}

// Store is a PostgreSQL provider of state.v1 and artifacts.v1 over one
// dataset.
type Store struct {
	main       *pgxpool.Pool
	reads      *pgxpool.Pool
	control    *pgxpool.Pool
	durability storagev1.DurabilityClass
	// retries counts transactions run again after a serialization failure
	// or deadlock.
	retries atomic.Int64
}

// New returns a Store over the dataset that config's pools reach. It does
// not contact the database; Migrate must have created the dataset.
func New(config Config) (*Store, error) {
	if config.Main == nil {
		return nil, errors.New("pgstore: a main pool is required")
	}
	switch config.Durability {
	case "":
		config.Durability = storagev1.DurabilityLocalFsync
	case storagev1.DurabilityLocalFsync, storagev1.DurabilitySynchronousReplicated, storagev1.DurabilityLocalBuffered:
	default:
		return nil, fmt.Errorf("pgstore: durability class %q is not supported; use %s, %s or %s", config.Durability,
			storagev1.DurabilityLocalFsync, storagev1.DurabilitySynchronousReplicated, storagev1.DurabilityLocalBuffered)
	}
	if config.Read == nil {
		config.Read = config.Main
	}
	if config.Control == nil {
		config.Control = config.Main
	}
	return &Store{main: config.Main, reads: config.Read, control: config.Control, durability: config.Durability}, nil
}

// Retries returns how many transactions ran again after a serialization
// failure or deadlock.
func (s *Store) Retries() int64 {
	return s.retries.Load()
}

// HealthCheck implements storagev1.HealthChecker. It reads the dataset row
// and takes no lock.
func (s *Store) HealthCheck(ctx context.Context) error {
	return s.inTx(ctx, s.control, readOnly, func(ctx context.Context, tx pgx.Tx) error {
		record, err := readDataset(ctx, tx)
		if err != nil {
			return err
		}
		if err := record.requireCompatible(); err != nil {
			return err
		}
		return record.requireReady()
	})
}

// Describe implements storagev1.ProviderDescriber. It reads the dataset row,
// the serving database and the dataset's tables in one pipeline, then
// checks the tables for records: two round trips and the COMMIT.
func (s *Store) Describe(ctx context.Context) (storagev1.ProviderInfo, error) {
	var info storagev1.ProviderInfo
	err := s.inTx(ctx, s.control, readOnly, func(ctx context.Context, tx pgx.Tx) error {
		var (
			record datasetRecord
			server server
			tables []string
		)
		batch := &pgx.Batch{}
		batch.Queue(datasetQuery(lockNone)).QueryRow(func(row pgx.Row) (err error) {
			record, err = scanDataset(row)
			return err
		})
		batch.Queue(serverQuery).QueryRow(func(row pgx.Row) (err error) {
			server, err = scanServer(row)
			return err
		})
		batch.Queue(datasetTablesQuery, metadataTables).Query(func(rows pgx.Rows) (err error) {
			tables, err = collectDatasetTables(rows)
			return err
		})
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return err
		}
		populated, err := tablesHaveRecords(ctx, tx, tables)
		if err != nil {
			return err
		}
		info = storagev1.ProviderInfo{
			ContractVersion:  storagev1.ContractVersion,
			ContractRevision: storagev1.ContractRevision,
			Contracts:        []string{storagev1.StateContract, storagev1.ArtifactsContract},
			DatasetID:        record.id,
			DatasetOrigin:    record.origin,
			SchemaVersion:    "postgres/" + strconv.Itoa(record.schemaVersion),
			Limits: storagev1.ProviderLimits{
				MaxArtifactBytes:       storagev1.MaxArtifactBytes,
				MaxResultBytes:         storagev1.MaxResultBytes,
				MaxMessageContentBytes: storagev1.MaxMessageContentBytes,
				ReceiptRetention:       receiptRetention,
				MaxReceiptResultBytes:  maxReceiptResultBytes,
			},
			Durability:  server.durability(s.durability),
			State:       record.state,
			Incarnation: server.incarnation(),
			ObservedAt:  server.now,
			Bootstrap:   storagev1.DatasetBootstrap{Complete: record.complete, Empty: !populated},
			Usage:       &storagev1.DatasetUsage{DatasetBytes: server.datasetBytes},
			Binding:     record.binding.public(),
		}
		if !record.compatible() {
			info.State = storagev1.DatasetIncompatible
		}
		return nil
	})
	if err != nil {
		return storagev1.ProviderInfo{}, err
	}
	return info, nil
}

// server is what Describe reads about the serving database.
type server struct {
	startedAt      time.Time
	address        string
	port           int32
	fsync          string
	fullPageWrites string
	syncCommit     string
	syncStandbys   string
	datasetBytes   int64
	now            time.Time
}

// serverQuery reads what Describe reports about the serving database.
const serverQuery = `SELECT pg_postmaster_start_time(), coalesce(host(inet_server_addr()), ''),
		coalesce(inet_server_port(), 0), current_setting('fsync'), current_setting('full_page_writes'),
		current_setting('synchronous_commit'), current_setting('synchronous_standby_names'),
		coalesce((SELECT sum(pg_total_relation_size(c.oid)) FROM pg_class c
			WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = current_schema()) AND c.relkind IN ('r', 'p', 'm')), 0)::bigint,
		clock_timestamp()`

// scanServer scans the row of serverQuery.
func scanServer(row pgx.Row) (server, error) {
	var srv server
	err := row.Scan(&srv.startedAt, &srv.address, &srv.port, &srv.fsync, &srv.fullPageWrites, &srv.syncCommit,
		&srv.syncStandbys, &srv.datasetBytes, &srv.now)
	if err != nil {
		return server{}, fmt.Errorf("read the serving database: %w", err)
	}
	srv.now = srv.now.UTC()
	return srv, nil
}

// incarnation identifies one run of the serving database: it changes when
// the server restarts or a standby takes over, and not otherwise.
func (srv server) incarnation() string {
	sum := sha256.Sum256([]byte(srv.startedAt.UTC().Format(time.RFC3339Nano) + "\x00" + srv.address + "\x00" +
		strconv.Itoa(int(srv.port))))
	return hex.EncodeToString(sum[:16])
}

// durability returns the declared class when the server's settings support
// it, and otherwise the strongest class they do support.
//
// Without full-page writes a crash can tear a data page that the write-ahead
// log cannot repair, so that is no better than buffered. A commit waits for
// a standby only when synchronous_commit asks for it and
// synchronous_standby_names names one.
func (srv server) durability(declared storagev1.DurabilityClass) storagev1.DurabilityClass {
	if srv.fsync != "on" || srv.fullPageWrites != "on" || srv.syncCommit == "off" {
		return storagev1.DurabilityLocalBuffered
	}
	if declared == storagev1.DurabilitySynchronousReplicated &&
		(strings.TrimSpace(srv.syncStandbys) == "" || (srv.syncCommit != "on" && srv.syncCommit != "remote_apply")) {
		return storagev1.DurabilityLocalFsync
	}
	return declared
}

// metadataTables hold the dataset's identity and bookkeeping, not records:
// they do not make a dataset non-empty. message_ids is the message ID
// counter, which SQLite keeps in its own sqlite_sequence table.
var metadataTables = []string{"dataset", "message_ids", "schema_migrations", "write_watermark"}

// datasetHasRecords reports whether any table of the dataset other than its
// metadata holds a row: an application, artifact or control record.
func datasetHasRecords(ctx context.Context, tx pgx.Tx) (bool, error) {
	rows, err := tx.Query(ctx, datasetTablesQuery, metadataTables)
	if err != nil {
		return false, fmt.Errorf("list dataset tables: %w", err)
	}
	tables, err := collectDatasetTables(rows)
	if err != nil {
		return false, err
	}
	return tablesHaveRecords(ctx, tx, tables)
}

// datasetTablesQuery lists the dataset's tables other than those its
// argument names.
const datasetTablesQuery = `SELECT c.relname FROM pg_class c
		WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = current_schema()) AND c.relkind IN ('r', 'p')
		AND NOT (c.relname = ANY($1)) ORDER BY c.relname`

// collectDatasetTables collects the rows of datasetTablesQuery.
func collectDatasetTables(rows pgx.Rows) ([]string, error) {
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list dataset tables: %w", err)
	}
	return tables, nil
}

// checkedFirst are the tables tablesHaveRecords checks before the others: a
// dataset in use has a row in each, and few writes touch them. The check
// stops at the first table that holds a row, and scanning a table takes a
// predicate lock on the whole of it, which conflicts with every concurrent
// write to that table. Describe runs every few seconds, so its lock belongs
// on a table only an epoch advance or mirror sync writes, not on whichever
// busy table sorts first.
var checkedFirst = []string{"controller_epochs"}

// checkOrder returns tables with those of checkedFirst in front, otherwise
// in the order given.
func checkOrder(tables []string) []string {
	ordered := make([]string, 0, len(tables))
	for _, first := range []bool{true, false} {
		for _, table := range tables {
			if slices.Contains(checkedFirst, table) == first {
				ordered = append(ordered, table)
			}
		}
	}
	return ordered
}

// tablesHaveRecords reports whether any of tables holds a row. It reads no
// further than the first table that does, in checkOrder.
func tablesHaveRecords(ctx context.Context, tx pgx.Tx, tables []string) (bool, error) {
	if len(tables) == 0 {
		return false, nil
	}
	checks := make([]string, 0, len(tables))
	for _, table := range checkOrder(tables) {
		checks = append(checks, "EXISTS (SELECT 1 FROM "+pgx.Identifier{table}.Sanitize()+")")
	}
	var populated bool
	if err := tx.QueryRow(ctx, "SELECT "+strings.Join(checks, " OR ")).Scan(&populated); err != nil {
		return false, fmt.Errorf("check dataset tables for records: %w", err)
	}
	return populated, nil
}
