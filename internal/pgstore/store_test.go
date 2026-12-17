package pgstore_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

func TestTheRecordCheckStartsWithARarelyWrittenTable(t *testing.T) {
	require.Equal(t, []string{"controller_epochs", "artifacts", "results", "sessions"},
		pgstore.CheckOrderForTest([]string{"artifacts", "controller_epochs", "results", "sessions"}))
	require.Equal(t, []string{"artifacts", "results"}, pgstore.CheckOrderForTest([]string{"artifacts", "results"}))
	require.Empty(t, pgstore.CheckOrderForTest(nil))
}

// siReadLockedTables returns the tables of the dataset on which the
// transaction holds a predicate lock on the whole table.
func siReadLockedTables(ctx context.Context, t *testing.T, tx pgx.Tx) []string {
	t.Helper()
	// A committed transaction's predicate locks outlive it under its
	// backend's ID, so the locks are matched by transaction, not by backend.
	rows, err := tx.Query(ctx, `SELECT c.relname::text FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
		WHERE l.mode = 'SIReadLock' AND l.locktype = 'relation' AND l.virtualtransaction =
			(SELECT virtualtransaction FROM pg_locks WHERE locktype = 'virtualxid' AND pid = pg_backend_pid())
		AND c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = current_schema()) ORDER BY 1`)
	require.NoError(t, err)
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return tables
}

// Describe checks every few seconds whether the dataset holds a record, and
// the scan that finds one locks its whole table against concurrent writes
// for the transaction's serialization checks. In a dataset in use that scan
// reads the controller epochs, which only an advance or a mirror sync
// writes, and no table that sorts before them, however busy.
func TestTheRecordCheckLocksOnlyTheControllerEpochsOfADatasetInUse(t *testing.T) {
	store := newDataset(t)
	ctx := t.Context()

	require.NoError(t, pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
		populated, err := pgstore.DatasetHasRecordsForTest(ctx, tx)
		require.NoError(t, err)
		require.False(t, populated, "a new dataset holds no record")
		locked := siReadLockedTables(ctx, t, tx)
		require.Contains(t, locked, "artifacts", "every table of an empty dataset is read")
		require.Contains(t, locked, "controller_epochs")
		return nil
	}))

	_, err := datasetConn(t, store).Exec(ctx, `INSERT INTO artifacts
		(namespace, task_name, filename, content_type, size, data, created_at, write_epoch, write_seq)
		VALUES ('tenant-a', 'task-1', 'report.txt', 'text/plain', 1, '\x00', '2026-12-17T00:00:00.000000000Z', 1, 1)`)
	require.NoError(t, err)
	require.NoError(t, pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
		populated, err := pgstore.DatasetHasRecordsForTest(ctx, tx)
		require.NoError(t, err)
		require.True(t, populated, "a record in any table counts, wherever the check starts")
		return nil
	}))

	advance(t, store)
	require.NoError(t, pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
		populated, err := pgstore.DatasetHasRecordsForTest(ctx, tx)
		require.NoError(t, err)
		require.True(t, populated)
		require.Equal(t, []string{"controller_epochs"}, siReadLockedTables(ctx, t, tx),
			"the check stops at the controller epochs and reads no table that sorts before them")
		return nil
	}))
	info, err := store.Describe(ctx)
	require.NoError(t, err)
	require.False(t, info.Bootstrap.Empty)
}
