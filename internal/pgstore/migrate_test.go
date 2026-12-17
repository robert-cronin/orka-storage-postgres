package pgstore_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// releasedSchemaFiles are the digests of the schema files main has
// released. A released file never changes, because datasets record the
// digest of every file applied to them; a change is a new file.
var releasedSchemaFiles = map[string]string{
	"0001_foundation.sql":          "f6bc85cac05436788ee70bc44ceb003e574145b94281284461532b2854ddf0b4",
	"0002_task_data.sql":           "698a603c040d7ef0fc7f854dbd037ca4f2f2f0e87092a87f73a0d859bf543d92",
	"0003_sessions.sql":            "306df5451c2634a91029e0ebe61a8f9fb77632258fd5db17ccee86a600f664fa",
	"0004_execution_events.sql":    "4a5ea4b633e38f50f1c869a4f3690a992b95795e92eb2e59b57de0c889dbab56",
	"0005_usage.sql":               "d273f2efdcc52cb0dbff45b6c8a3c695681c1a37f539496ed45cce919a52afca",
	"0006_session_control.sql":     "2ac5a1fae8804fa9c93410cf2da6da65c3b94cb4a2f7456780ac42c9c390fe75",
	"0007_sealed_records.sql":      "e9660b3b7585d2adfef336eeb1b17b4d31a96e599c8c134ba0276070306d5328",
	"0008_session_turns.sql":       "e493d349ccae978b65142ee0336067be3576f2f5de555a9cf641df9483e5502d",
	"0009_repository_monitors.sql": "b99d434e342104a282f1851456de14ac3bca84a54dda60848f373aebc2bcc8aa",
	"0010_outbox_projections.sql":  "f60a1018a8af0b0a3e7c46a126e84c0f75044655e78b580e28f7b05b0dfcb6aa",
	"0011_gateway_events.sql":      "51dc073eeb215d337885d764f82090dc6166135bdd2a780b41bc22e573eecd39",
	"0012_security.sql":            "9d4f163bfd576d8ee9340bdfe32eaecdeaf500b83cf679ac4dda719b05dab662",
	"0013_query_indexes.sql":       "34c7d4c680bda0a589cf6eb5af2dfa01b662368bc22d5f5bd4f7e2db4e867228",
}

func TestReleasedSchemaFilesNeverChange(t *testing.T) {
	files, err := fs.Glob(os.DirFS("schema"), "*.sql")
	require.NoError(t, err)
	require.Len(t, files, pgstore.SchemaVersion())
	for name, want := range releasedSchemaFiles {
		body, err := os.ReadFile("schema/" + name)
		require.NoError(t, err, "released schema file %s was removed", name)
		sum := sha256.Sum256(body)
		require.Equal(t, want, hex.EncodeToString(sum[:]), "released schema file %s changed", name)
	}
}

// Migrate commits the dataset's identity and migration ledger only after they
// are flushed, even on a session whose database or role default does not
// wait for the flush.
func TestMigrateWaitsForTheCommitFlush(t *testing.T) {
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	conn := pgtest.Conn(t, dsn)
	_, err := conn.Exec(t.Context(), `SET synchronous_commit TO off`)
	require.NoError(t, err)
	require.NoError(t, pgstore.Migrate(t.Context(), conn, schema))
	var setting string
	require.NoError(t, conn.QueryRow(t.Context(), `SELECT current_setting('synchronous_commit')`).Scan(&setting))
	require.Equal(t, "on", setting, "Migrate commits with synchronous_commit on")
}

// A dataset created at any earlier version is refused as incompatible until
// Migrate upgrades it, and then served.
func TestEveryEarlierVersionUpgrades(t *testing.T) {
	for version := 1; version < pgstore.SchemaVersion(); version++ {
		t.Run(fmt.Sprintf("from version %d", version), func(t *testing.T) {
			dsn := pgtest.DSN(t)
			schema := pgtest.NewSchema(t, dsn)
			require.NoError(t, pgstore.MigrateToVersionForTest(t.Context(), pgtest.Conn(t, dsn), schema, version))
			store := openStore(t, datasetLocation{dsn: dsn, schema: schema})
			info, err := store.Describe(t.Context())
			require.NoError(t, err)
			require.Equal(t, storagev1.DatasetIncompatible, info.State)

			require.NoError(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema))
			upgraded, err := store.Describe(t.Context())
			require.NoError(t, err)
			require.Equal(t, storagev1.DatasetReady, upgraded.State)
			require.Equal(t, info.DatasetID, upgraded.DatasetID)
			require.Equal(t, fmt.Sprintf("postgres/%d", pgstore.SchemaVersion()), upgraded.SchemaVersion)
			epoch := advance(t, store)
			require.NoError(t, store.SaveResult(writeContext(t, store, epoch, "SaveResult"), namespace, taskName, []byte("result")))
		})
	}
}

func TestMigrateIsIdempotent(t *testing.T) {
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema))
	store := openStore(t, datasetLocation{dsn: dsn, schema: schema})
	before, err := store.Describe(t.Context())
	require.NoError(t, err)
	require.NoError(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema))
	after, err := store.Describe(t.Context())
	require.NoError(t, err)
	require.Equal(t, before.DatasetID, after.DatasetID)
	require.Equal(t, storagev1.DatasetReady, after.State)
	require.Equal(t, storagev1.DatasetOriginNew, after.DatasetOrigin)
}

// Concurrent migrators serialize on the migration lock: one creates the
// dataset and the others find it.
func TestConcurrentMigratorsCreateOneDataset(t *testing.T) {
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	const migrators = 4
	conns := make([]*pgx.Conn, migrators)
	for i := range conns {
		conns[i] = pgtest.Conn(t, dsn)
	}
	var wg sync.WaitGroup
	errs := make([]error, migrators)
	for i, conn := range conns {
		wg.Go(func() { errs[i] = pgstore.Migrate(t.Context(), conn, schema) })
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	var datasets int
	require.NoError(t, pgtest.Conn(t, dsn).QueryRow(t.Context(),
		`SELECT count(*) FROM `+pgx.Identifier{schema, "dataset"}.Sanitize()).Scan(&datasets))
	require.Equal(t, 1, datasets)
}

// A migration that stopped while the dataset was migrating leaves it
// refusing writes until a migrator runs again.
func TestMigrateFinishesAnInterruptedMigration(t *testing.T) {
	store := newDataset(t)
	require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), store, storagev1.DatasetMigrating))
	require.ErrorIs(t, store.HealthCheck(t.Context()), storagev1.ErrNotReady)

	location, _ := locations.Load(store)
	require.NoError(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, location.(datasetLocation).dsn),
		location.(datasetLocation).schema))
	require.NoError(t, store.HealthCheck(t.Context()))
	info, err := store.Describe(t.Context())
	require.NoError(t, err)
	require.Equal(t, storagev1.DatasetReady, info.State)
}

func TestMigrateRefusesADatasetItCannotServe(t *testing.T) {
	for name, change := range map[string]string{
		"a newer schema version": fmt.Sprintf(`INSERT INTO schema_migrations (version, name, digest) VALUES (%d, 'future', 'f')`,
			pgstore.SchemaVersion()+1),
		"a changed applied migration": `UPDATE schema_migrations SET digest = 'changed' WHERE version = 1`,
	} {
		t.Run(name, func(t *testing.T) {
			store := newDataset(t)
			location, _ := locations.Load(store)
			dsn, schema := location.(datasetLocation).dsn, location.(datasetLocation).schema
			conn := pgtest.Conn(t, dsn)
			_, err := conn.Exec(t.Context(), `SET search_path TO `+pgx.Identifier{schema}.Sanitize())
			require.NoError(t, err)
			_, err = conn.Exec(t.Context(), change)
			require.NoError(t, err)
			require.ErrorIs(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema), storagev1.ErrIncompatible)
		})
	}
}

// A dataset at another schema version, or with an applied migration that
// differs from the one this adapter embeds, is reported incompatible, and
// every call but Describe refuses it.
func TestAnotherSchemaIsIncompatible(t *testing.T) {
	for name, c := range map[string]struct {
		change        string
		schemaVersion string
	}{
		"a newer schema version": {
			`INSERT INTO schema_migrations (version, name, digest) VALUES (1000, 'future', 'f')`, "postgres/1000",
		},
		"a changed applied migration": {
			`UPDATE schema_migrations SET digest = 'changed' WHERE version = 1`, fmt.Sprintf("postgres/%d", pgstore.SchemaVersion()),
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newDataset(t)
			location, _ := locations.Load(store)
			conn := pgtest.Conn(t, location.(datasetLocation).dsn)
			_, err := conn.Exec(t.Context(), `SET search_path TO `+pgx.Identifier{location.(datasetLocation).schema}.Sanitize())
			require.NoError(t, err)
			_, err = conn.Exec(t.Context(), c.change)
			require.NoError(t, err)

			info, err := store.Describe(t.Context())
			require.NoError(t, err)
			require.Equal(t, storagev1.DatasetIncompatible, info.State)
			require.Equal(t, c.schemaVersion, info.SchemaVersion)
			require.ErrorIs(t, store.HealthCheck(t.Context()), storagev1.ErrIncompatible)
			_, err = store.GetDatasetBinding(t.Context(), info.DatasetID)
			require.ErrorIs(t, err, storagev1.ErrIncompatible)
			_, err = store.AdvanceControllerEpoch(t.Context(), advanceRequest(t, store, 1, "holder-a"))
			require.ErrorIs(t, err, storagev1.ErrIncompatible)
		})
	}
}

// Every text column compares bytes, so ordering and equality do not depend
// on the server's locale.
func TestTextColumnsUseTheCCollation(t *testing.T) {
	store := newDataset(t)
	location, _ := locations.Load(store)
	rows, err := pgtest.Conn(t, location.(datasetLocation).dsn).Query(t.Context(), `
		SELECT c.relname || '.' || a.attname FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_collation coll ON coll.oid = a.attcollation
		WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = $1) AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
			AND coll.collname <> 'C'`, location.(datasetLocation).schema)
	require.NoError(t, err)
	columns, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	require.Empty(t, columns, "text columns without COLLATE \"C\"")
}
