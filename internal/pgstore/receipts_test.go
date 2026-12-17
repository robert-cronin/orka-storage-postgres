package pgstore_test

import (
	"context"
	"strings"
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/storagetest"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

const receiptRead = "FROM operation_receipts WHERE operation_id"

// receiptReads counts the statements among sends that read an operation
// receipt.
func receiptReads(sends [][]string) int {
	reads := 0
	for _, send := range sends {
		for _, statement := range send {
			if strings.Contains(statement, receiptRead) {
				reads++
			}
		}
	}
	return reads
}

// envelopeContext returns a context carrying a new envelope for one call of
// method with request, and the envelope.
func envelopeContext(
	t *testing.T, store *pgstore.Store, fence storagev1.ControllerEpochFence, method string, request ...any,
) (context.Context, storagev1.WriteEnvelope) {
	t.Helper()
	info, err := store.Describe(t.Context())
	require.NoError(t, err)
	envelope := storagetest.NewWriteEnvelope(t, info.DatasetID, fence, method, request...)
	return storagev1.WithWriteEnvelope(t.Context(), envelope), envelope
}

// A write reads for its operation's receipt only when the receipt could
// change its answer: not when it commits, once before it refuses, and first
// when it runs again as a replay. Reading a receipt that is not there locks
// the end of the receipt key against every other write in progress.
func TestAWriteReadsItsReceiptOnlyToRefuseOrReplay(t *testing.T) {
	log := &sendLog{}
	store := newDataset(t, log.trace)
	epoch := advance(t, store)
	session := func(name string) *storagev1.SessionRecord {
		return &storagev1.SessionRecord{
			Namespace: namespace, Name: name, SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
		}
	}

	created := writeContext(t, store, epoch, "CreateSession")
	log.take()
	require.NoError(t, store.CreateSession(created, session("first")))
	require.Zero(t, receiptReads(log.take()), "a write that commits does not read for its receipt")

	conflicting := writeContext(t, store, epoch, "CreateSession")
	log.take()
	require.ErrorIs(t, store.CreateSession(conflicting, session("first")), storagev1.ErrConflict)
	require.Equal(t, 1, receiptReads(log.take()), "a write reads for its receipt before it refuses")

	retries := store.Retries()
	log.take()
	require.NoError(t, store.CreateSession(created, session("first")))
	require.Equal(t, 2, receiptReads(log.take()), "a replay finds its receipt before it refuses, and runs again from it")
	require.Equal(t, retries, store.Retries(), "running again from the receipt is not a conflict")
}

// A replay returns the result its receipt keeps where running the write
// again would fail, or would succeed with another result.
func TestAReplayReturnsTheRecordedResultWhereTheWriteWouldNowDiffer(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)

	t.Run("the write would fail", func(t *testing.T) {
		record := &storagev1.SessionRecord{
			Namespace: namespace, Name: "created", SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
		}
		ctx := writeContext(t, store, epoch, "CreateSession")
		require.NoError(t, store.CreateSession(ctx, record))
		require.ErrorIs(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), record), storagev1.ErrConflict,
			"the create fails once the Session exists")
		retries := store.Retries()
		require.NoError(t, store.CreateSession(ctx, record))
		require.Equal(t, retries, store.Retries())
	})

	t.Run("the write would succeed with another result", func(t *testing.T) {
		ctx := writeContext(t, store, epoch, "RegisterTaskDataFence")
		fence, registered, err := store.RegisterTaskDataFence(ctx, namespace, taskName)
		require.NoError(t, err)
		require.True(t, registered)
		_, registered, err = store.RegisterTaskDataFence(writeContext(t, store, epoch, "RegisterTaskDataFence"), namespace, taskName)
		require.NoError(t, err)
		require.False(t, registered, "a second registration finds the first")
		retries := store.Retries()
		replayed, registered, err := store.RegisterTaskDataFence(ctx, namespace, taskName)
		require.NoError(t, err)
		require.True(t, registered)
		require.Equal(t, fence, replayed)
		require.Equal(t, retries, store.Retries())
	})

	t.Run("the write is fenced by now", func(t *testing.T) {
		record := &storagev1.SessionRecord{
			Namespace: namespace, Name: "before-the-advance", SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
		}
		ctx := writeContext(t, store, epoch, "CreateSession")
		require.NoError(t, store.CreateSession(ctx, record))
		_, err := store.AdvanceControllerEpoch(t.Context(), advanceRequest(t, store, 2, "holder-b"))
		require.NoError(t, err)
		record.Name = "after-the-advance"
		require.ErrorIs(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), record), storagev1.ErrFenced)
		record.Name = "before-the-advance"
		require.NoError(t, store.CreateSession(ctx, record))
	})
}

// An operation ID recorded for one request refuses another request with
// ErrDuplicateMismatch, whatever that request's own write would answer.
func TestAReceiptRefusesADifferentRequestBeforeItsWriteAnswers(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	ctx, recorded := envelopeContext(t, store, epoch, "RegisterTaskDataFence", namespace, taskName)
	_, _, err := store.RegisterTaskDataFence(ctx, namespace, taskName)
	require.NoError(t, err)
	reuse := func(method string, request ...any) context.Context {
		_, envelope := envelopeContext(t, store, epoch, method, request...)
		envelope.OperationID = recorded.OperationID
		return storagev1.WithWriteEnvelope(t.Context(), envelope)
	}

	t.Run("its write would be refused", func(t *testing.T) {
		_, _, err := store.RegisterTaskDataFence(writeContext(t, store, epoch, "RegisterTaskDataFence"), namespace, "")
		require.ErrorIs(t, err, storagev1.ErrValidation, "a registration without a Task name is refused")
		retries := store.Retries()
		_, _, err = store.RegisterTaskDataFence(reuse("RegisterTaskDataFence", namespace, ""), namespace, "")
		require.ErrorIs(t, err, storagev1.ErrDuplicateMismatch)
		require.Equal(t, retries, store.Retries())
	})

	t.Run("its write would commit", func(t *testing.T) {
		_, _, err := store.RegisterTaskDataFence(reuse("RegisterTaskDataFence", namespace, "task-2"), namespace, "task-2")
		require.ErrorIs(t, err, storagev1.ErrDuplicateMismatch)
		_, registered, err := store.ResolveTaskDataFence(t.Context(), namespace, "task-2")
		require.NoError(t, err)
		require.False(t, registered, "the refused request registered nothing")
	})

	t.Run("it is another method's", func(t *testing.T) {
		record := &storagev1.SessionRecord{
			Namespace: namespace, Name: "mismatched", SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
		}
		require.ErrorIs(t, store.CreateSession(reuse("CreateSession"), record), storagev1.ErrDuplicateMismatch)
		_, err := store.GetSession(t.Context(), namespace, "mismatched")
		require.ErrorIs(t, err, storagev1.ErrNotFound, "the refused request created nothing")
	})
}

// An operation resolved as aborted is refused with ErrOperationAborted where
// its write would commit, and commits nothing.
func TestAnAbortedOperationIsRefusedWhereItsWriteWouldCommit(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	ctx, envelope := envelopeContext(t, store, epoch, "CreateSession")
	outcome, err := store.ResolveOperation(t.Context(), storagev1.ResolveOperationRequest{
		DatasetID: envelope.DatasetID, OperationID: envelope.OperationID, Method: "CreateSession",
		RequestDigest: envelope.RequestDigest, IssuedAt: envelope.IssuedAt,
	})
	require.NoError(t, err)
	require.Equal(t, storagev1.OperationAborted, outcome.State)

	retries := store.Retries()
	err = store.CreateSession(ctx, &storagev1.SessionRecord{
		Namespace: namespace, Name: "aborted", SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
	})
	require.ErrorIs(t, err, storagev1.ErrOperationAborted)
	require.Equal(t, retries, store.Retries())
	_, err = store.GetSession(t.Context(), namespace, "aborted")
	require.ErrorIs(t, err, storagev1.ErrNotFound, "the aborted operation created nothing")
}

// A write sends the statements of its commit-time checks with its BEGIN, in
// one round trip, and a fenced write its Task data fence check with them.
// Its receipt and its COMMIT follow its own statements.
func TestAWriteSendsItsChecksInOneRoundTrip(t *testing.T) {
	log := &sendLog{}
	store := newDataset(t, log.trace)
	epoch := advance(t, store)
	taskData := registeredTask(t, store, epoch)
	taskData.Jobs = []storagev1.TaskJobIdentity{{Namespace: namespace, TaskUID: "uid-1", JobUID: "job-1"}}
	plan := &storagev1.PlanState{Iteration: 1, Summary: "plan"}
	const first, statements, receipt, commit = 0, 1, 2, 3

	t.Run("a write", func(t *testing.T) {
		ctx := writeContext(t, store, epoch, "SavePlan")
		log.take()
		require.NoError(t, store.SavePlan(ctx, namespace, taskName, plan))
		sends := log.take()
		require.Len(t, sends, 4, "the checks, the plan, the receipt and the COMMIT: %q", sends)
		require.Len(t, sends[first], 3, "the BEGIN, the dataset row and the controller epoch: %q", sends[first])
		require.Equal(t, beginReadWrite, sends[first][0])
		require.Contains(t, sends[first][1], "FROM dataset FOR SHARE")
		require.Contains(t, sends[first][2], "FROM controller_epochs")
		require.Contains(t, sends[statements][0], "INSERT INTO plan_states")
		require.Contains(t, sends[receipt][0], "INSERT INTO operation_receipts")
		require.Equal(t, []string{"commit"}, sends[commit])
	})

	t.Run("a fenced write", func(t *testing.T) {
		ctx := storagev1.WithTaskDataFence(writeContext(t, store, epoch, "SavePlan"), taskData)
		log.take()
		require.NoError(t, store.SavePlan(ctx, namespace, taskName, plan))
		sends := log.take()
		require.Len(t, sends, 4, "the checks, the plan, the receipt and the COMMIT: %q", sends)
		require.Len(t, sends[first], 7, "and the guard row made and held, the generation and the Job's revocations: %q", sends[first])
		require.Contains(t, sends[first][3], "INSERT INTO task_data_namespaces")
		require.Contains(t, sends[first][4], "FROM task_data_namespaces WHERE namespace = $1 FOR SHARE")
		require.Contains(t, sends[first][5], "FROM task_data_tasks")
		require.Contains(t, sends[first][6], "FROM task_job_revocations")
	})

	t.Run("a fenced write its fence refuses", func(t *testing.T) {
		stale := taskData
		stale.Generation++
		ctx := storagev1.WithTaskDataFence(writeContext(t, store, epoch, "SavePlan"), stale)
		log.take()
		require.ErrorIs(t, store.SavePlan(ctx, namespace, taskName, plan), storagev1.ErrTaskDataCleanupChanged)
		sends := log.take()
		require.Len(t, sends, 3, "the checks, the receipt read and the ROLLBACK: %q", sends)
		require.Contains(t, sends[1][0], receiptRead)
		require.Equal(t, []string{"rollback"}, sends[2])
	})

	t.Run("a fenced read", func(t *testing.T) {
		log.take()
		require.NoError(t, store.CheckTaskDataFence(t.Context(), taskData))
		for _, send := range log.take() {
			if strings.Contains(strings.Join(send, "\n"), "FROM task_data_tasks") {
				require.Contains(t, send[len(send)-1], "FROM task_job_revocations", "the generation and the revocations go out together")
				return
			}
		}
		t.Fatal("the check read no generation")
	})
}

// A write to a dataset of an earlier schema version is refused by the
// dataset row, as incompatible, although the statements that go out with
// the row cannot run there: version 1 has no Task data tables.
func TestAWriteToADatasetOfAnEarlierVersionIsRefusedByItsRow(t *testing.T) {
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.MigrateToVersionForTest(t.Context(), pgtest.Conn(t, dsn), schema, 1))
	store := openStore(t, datasetLocation{dsn: dsn, schema: schema})
	epoch := storagev1.ControllerEpochFence{Name: storagev1.DefaultControllerEpochName, Epoch: 1, HolderID: "holder-a"}
	taskData := storagev1.TaskDataFence{Namespace: namespace, TaskName: taskName}
	plan := &storagev1.PlanState{Iteration: 1, Summary: "plan"}

	err := store.SavePlan(storagev1.WithTaskDataFence(writeContext(t, store, epoch, "SavePlan"), taskData), namespace, taskName, plan)
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
	require.ErrorContains(t, err, "the dataset has schema version 1")
	err = store.SavePlan(writeContext(t, store, epoch, "SavePlan"), namespace, taskName, plan)
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
	require.ErrorContains(t, err, "the dataset has schema version 1")
	require.ErrorIs(t, store.CheckTaskDataFence(t.Context(), taskData), storagev1.ErrIncompatible)
}
