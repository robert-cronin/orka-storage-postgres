package pgstore_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

const (
	datasetRead = "FROM dataset"
	resultRead  = "SELECT data FROM results"
)

// firstStatements are the ways a read's function can send its first
// statement, each returning the error the function saw.
var firstStatements = map[string]func(context.Context, pgx.Tx) error{
	"Exec": func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "SELECT 1")
		return err
	},
	"Query": func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, "SELECT 1")
		if err != nil {
			return err
		}
		values, err := pgx.CollectRows(rows, pgx.RowTo[int])
		if err == nil && (len(values) != 1 || values[0] != 1) {
			return errors.New("the statement returned another statement's rows")
		}
		return err
	},
	"QueryRow": func(ctx context.Context, tx pgx.Tx) error {
		var one int
		err := tx.QueryRow(ctx, "SELECT 1").Scan(&one)
		if err == nil && one != 1 {
			return errors.New("the statement returned another statement's row")
		}
		return err
	},
	"SendBatch": func(ctx context.Context, tx pgx.Tx) error {
		batch := &pgx.Batch{}
		batch.Queue("SELECT 1")
		batch.Queue("SELECT 2")
		results := tx.SendBatch(ctx, batch)
		var one, two int
		err := results.QueryRow().Scan(&one)
		if err == nil {
			err = results.QueryRow().Scan(&two)
		}
		if closeErr := results.Close(); err == nil {
			err = closeErr
		}
		if err == nil && (one != 1 || two != 2) {
			return errors.New("the batch returned other statements' rows")
		}
		return err
	},
}

// A read sends its BEGIN and the dataset row with its first statement, so it
// costs that round trip and its COMMIT.
func TestAReadSendsItsDatasetRowWithItsFirstStatement(t *testing.T) {
	log := &sendLog{}
	store := newDataset(t, log.trace)
	epoch := advance(t, store)
	require.NoError(t, store.SaveResult(writeContext(t, store, epoch, "SaveResult"), namespace, taskName, []byte("result")))

	t.Run("a read method", func(t *testing.T) {
		log.take()
		result, err := store.GetResult(t.Context(), namespace, taskName)
		require.NoError(t, err)
		require.Equal(t, []byte("result"), result)
		sends := log.take()
		require.Len(t, sends, 2, "the read and the COMMIT: %q", sends)
		require.Len(t, sends[0], 3, "the BEGIN, the dataset row and the read: %q", sends[0])
		require.Equal(t, beginReadOnly, sends[0][0])
		require.Contains(t, sends[0][1], datasetRead)
		require.Contains(t, sends[0][2], resultRead)
		require.Equal(t, []string{"commit"}, sends[1])
	})

	for name, first := range firstStatements {
		t.Run(name, func(t *testing.T) {
			log.take()
			require.NoError(t, pgstore.ReadForTest(t.Context(), store, func(ctx context.Context, tx pgx.Tx) error {
				if err := first(ctx, tx); err != nil {
					return err
				}
				// The transaction serves the statements after the first.
				return firstStatements["QueryRow"](ctx, tx)
			}))
			sends := log.take()
			require.Len(t, sends, 3, "the first statement, the second and the COMMIT: %q", sends)
			require.Equal(t, beginReadOnly, sends[0][0])
			require.Contains(t, sends[0][1], datasetRead)
			require.Equal(t, "SELECT 1", sends[0][2])
		})
	}

	// The dataset row is still read, and judged, when nothing rides with it.
	t.Run("a read that sends no statement", func(t *testing.T) {
		log.take()
		require.NoError(t, pgstore.ReadForTest(t.Context(), store, func(context.Context, pgx.Tx) error { return nil }))
		sends := log.take()
		require.Len(t, sends, 2, "the dataset row and the COMMIT: %q", sends)
		require.Len(t, sends[0], 2, "the BEGIN and the dataset row: %q", sends[0])
		require.Contains(t, sends[0][1], datasetRead)
		require.Equal(t, []string{"commit"}, sends[1])
	})

	// A savepoint cannot carry the BEGIN, so the dataset row goes first.
	t.Run("a read that starts with a savepoint", func(t *testing.T) {
		log.take()
		require.NoError(t, pgstore.ReadForTest(t.Context(), store, func(ctx context.Context, tx pgx.Tx) error {
			nested, err := tx.Begin(ctx)
			if err != nil {
				return err
			}
			if err := firstStatements["QueryRow"](ctx, nested); err != nil {
				return err
			}
			return nested.Commit(ctx)
		}))
		sends := log.take()
		require.Len(t, sends[0], 2, "the BEGIN and the dataset row: %q", sends[0])
		require.Contains(t, sends[0][1], datasetRead)
		require.Equal(t, []string{"commit"}, sends[len(sends)-1])
	})
}

// The dataset row judges a read before the read's function: a dataset the
// adapter cannot serve refuses the read whatever its function sends, makes
// of the refusal, or returns, and the function's later statements reach no
// server.
func TestTheDatasetRowRefusesAReadBeforeItsFirstStatementAnswers(t *testing.T) {
	log := &sendLog{}
	store := newDataset(t, log.trace)
	require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), store, storagev1.DatasetIncompatible))
	const refusal = "the dataset is incompatible with this adapter"
	retries := store.Retries()
	requireRefused := func(t *testing.T, err error) {
		t.Helper()
		require.ErrorIs(t, err, storagev1.ErrIncompatible)
		require.ErrorContains(t, err, refusal)
	}

	for name, first := range firstStatements {
		t.Run(name, func(t *testing.T) {
			var saw, sawNext error
			log.take()
			err := pgstore.ReadForTest(t.Context(), store, func(ctx context.Context, tx pgx.Tx) error {
				saw = first(ctx, tx)
				sawNext = firstStatements["QueryRow"](ctx, tx)
				// The function takes the failure for an absent record.
				return nil
			})
			requireRefused(t, err)
			requireRefused(t, saw)
			requireRefused(t, sawNext)
			sends := log.take()
			require.Len(t, sends, 2, "the first statement and the ROLLBACK: %q", sends)
			require.Contains(t, sends[0][1], datasetRead)
			require.Equal(t, []string{"rollback"}, sends[1])
		})
	}

	t.Run("a function that wraps the refusal", func(t *testing.T) {
		err := pgstore.ReadForTest(t.Context(), store, func(ctx context.Context, tx pgx.Tx) error {
			return storagev1.ValidationErrorf("read: %v", firstStatements["Exec"](ctx, tx))
		})
		requireRefused(t, err)
		require.NotErrorIs(t, err, storagev1.ErrValidation)
	})

	t.Run("a function that sends no statement", func(t *testing.T) {
		log.take()
		requireRefused(t, pgstore.ReadForTest(t.Context(), store, func(context.Context, pgx.Tx) error { return nil }))
		sends := log.take()
		require.Len(t, sends, 2, "the dataset row and the ROLLBACK: %q", sends)
		require.Contains(t, sends[0][1], datasetRead)
	})

	t.Run("a function that fails before it sends a statement", func(t *testing.T) {
		err := pgstore.ReadForTest(t.Context(), store, func(context.Context, pgx.Tx) error {
			return storagev1.ValidationErrorf("refused by the function")
		})
		requireRefused(t, err)
		require.NotErrorIs(t, err, storagev1.ErrValidation)
	})

	t.Run("a function that starts with a savepoint", func(t *testing.T) {
		var saw error
		err := pgstore.ReadForTest(t.Context(), store, func(ctx context.Context, tx pgx.Tx) error {
			_, saw = tx.Begin(ctx)
			return nil
		})
		requireRefused(t, err)
		requireRefused(t, saw)
	})

	t.Run("a read method", func(t *testing.T) {
		_, err := store.GetResult(t.Context(), namespace, taskName)
		requireRefused(t, err)
	})
	require.Equal(t, retries, store.Retries(), "a refusal is not a conflict")
}

// A read of a dataset of an earlier schema version is refused by the
// dataset row, although the read's statement cannot be prepared there and
// so keeps the round trip it shares with the row from running: version 1
// has no results table. The row then goes first, alone.
func TestAReadOfADatasetOfAnEarlierVersionIsRefusedByItsRow(t *testing.T) {
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.MigrateToVersionForTest(t.Context(), pgtest.Conn(t, dsn), schema, 1))
	log := &sendLog{}
	store := openStore(t, datasetLocation{dsn: dsn, schema: schema}, log.trace)
	retries := store.Retries()

	log.take()
	_, err := store.GetResult(t.Context(), namespace, taskName)
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
	require.ErrorContains(t, err, "the dataset has schema version 1")
	sends := log.take()
	require.Len(t, sends, 3, "the statements that cannot all be prepared, the dataset row and the ROLLBACK: %q", sends)
	require.Contains(t, sends[0][2], resultRead)
	require.Len(t, sends[1], 2, "the BEGIN and the dataset row: %q", sends[1])
	require.Contains(t, sends[1][1], datasetRead)
	require.Equal(t, []string{"rollback"}, sends[2])

	// A statement the dataset can prepare runs with the row, which refuses it.
	log.take()
	err = pgstore.ReadForTest(t.Context(), store, firstStatements["Exec"])
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
	require.ErrorContains(t, err, "the dataset has schema version 1")
	require.Len(t, log.take(), 2, "the statement with the row, and the ROLLBACK")
	require.Equal(t, retries, store.Retries(), "sending the row again is not a conflict")
}

// A read whose first statement cannot be prepared, on a dataset the adapter
// serves, fails with the server's refusal of that statement, as when the
// statement followed the dataset row in a round trip of its own, and leaves
// its connection fit for the next transaction.
func TestAReadsFirstStatementThatCannotBePreparedFailsAsItDidAlone(t *testing.T) {
	log := &sendLog{}
	store := newDataset(t, log.trace)
	retries := store.Retries()
	attempts := 0
	log.take()
	err := pgstore.ReadForTest(t.Context(), store, func(ctx context.Context, tx pgx.Tx) error {
		attempts++
		_, err := tx.Exec(ctx, "SELECT * FROM no_such_table")
		return err
	})
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "42P01", pgErr.Code)
	_, unprepared := errors.AsType[pgx.ErrPreprocessingBatch](err)
	require.False(t, unprepared, "the statement failed on its own, not with the dataset row: %v", err)
	require.Equal(t, 2, attempts)
	require.Equal(t, retries, store.Retries(), "sending the row again is not a conflict")
	sends := log.take()
	require.Len(t, sends, 4, "the statements that cannot all be prepared, the row, the statement and the ROLLBACK: %q", sends)
	require.Len(t, sends[1], 2, "the BEGIN and the dataset row: %q", sends[1])
	require.Equal(t, []string{"SELECT * FROM no_such_table"}, sends[2])

	require.NoError(t, pgstore.ReadForTest(t.Context(), store, firstStatements["QueryRow"]))
}

// A read that no write waits for takes its connection from the read pool, so
// it never waits behind the writes for one, nor they behind it. The Task data
// fence reads that precede each fenced write stay on the main pool with the
// writes, as do the bulk reads other than GetResult, and control reads keep
// the control pool. Without a read pool every read that is not a control read
// takes its connection from the main pool.
func TestEachReadTakesItsConnectionFromItsPool(t *testing.T) {
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema))
	pools := map[string]*pgxpool.Pool{
		"main": pgtest.Pool(t, dsn, schema, 2), "read": pgtest.Pool(t, dsn, schema, 2), "control": pgtest.Pool(t, dsn, schema, 2),
	}
	store, err := pgstore.New(pgstore.Config{Main: pools["main"], Read: pools["read"], Control: pools["control"]})
	require.NoError(t, err)
	locations.Store(store, datasetLocation{dsn: dsn, schema: schema})
	t.Cleanup(func() { locations.Delete(store) })
	epoch := advance(t, store)
	taskData := registeredTask(t, store, epoch)
	require.NoError(t, store.SaveResult(writeContext(t, store, epoch, "SaveResult"), namespace, taskName, []byte("result")))

	// served returns the pools that gave out a connection while call ran.
	served := func(t *testing.T, pools map[string]*pgxpool.Pool, call func() error) []string {
		t.Helper()
		before := map[string]int64{}
		for name, pool := range pools {
			before[name] = pool.Stat().AcquireCount()
		}
		require.NoError(t, call())
		var names []string
		for name, pool := range pools {
			if pool.Stat().AcquireCount() > before[name] {
				names = append(names, name)
			}
		}
		return names
	}
	ctx := t.Context()
	calls := map[string]func(*pgstore.Store) func() error{
		"ListSessionsPage": func(store *pgstore.Store) func() error {
			return func() error {
				_, _, err := store.ListSessionsPage(ctx, namespace, nil, 10, "")
				return err
			}
		},
		"ListExecutionEvents": func(store *pgstore.Store) func() error {
			return func() error {
				_, err := store.ListExecutionEvents(ctx, storagev1.ExecutionEventFilter{Namespace: namespace, StreamID: taskName})
				return err
			}
		},
		"ResolveTaskDataFence": func(store *pgstore.Store) func() error {
			return func() error {
				_, _, err := store.ResolveTaskDataFence(ctx, namespace, taskName)
				return err
			}
		},
		"CheckTaskDataFence": func(store *pgstore.Store) func() error {
			return func() error { return store.CheckTaskDataFence(ctx, taskData) }
		},
		"GetResult": func(store *pgstore.Store) func() error {
			return func() error {
				_, err := store.GetResult(ctx, namespace, taskName)
				return err
			}
		},
		"GetArtifact": func(store *pgstore.Store) func() error {
			return func() error {
				none := storagev1.ArtifactKey{
					Owner:    storagev1.ArtifactOwner{Namespace: namespace, TaskName: taskName, TaskUID: "uid"},
					Filename: "none",
				}
				if _, _, err := store.GetArtifact(ctx, none); !errors.Is(err, storagev1.ErrNotFound) {
					return fmt.Errorf("read an artifact no one saved: %w", err)
				}
				return nil
			}
		},
		"HealthCheck": func(store *pgstore.Store) func() error {
			return func() error { return store.HealthCheck(ctx) }
		},
	}
	for method, pool := range map[string]string{
		"ListSessionsPage": "read", "ListExecutionEvents": "read", "ResolveTaskDataFence": "main", "CheckTaskDataFence": "main",
		"GetResult": "read", "GetArtifact": "main", "HealthCheck": "control",
	} {
		require.Equal(t, []string{pool}, served(t, pools, calls[method](store)), method)
	}

	delete(pools, "read")
	shared, err := pgstore.New(pgstore.Config{Main: pools["main"], Control: pools["control"]})
	require.NoError(t, err)
	for method, pool := range map[string]string{
		"ListSessionsPage": "main", "GetResult": "main", "CheckTaskDataFence": "main", "HealthCheck": "control",
	} {
		require.Equal(t, []string{pool}, served(t, pools, calls[method](shared)), "%s without a read pool", method)
	}
}
