package pgstore_test

import (
	"context"
	"strings"
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/storagetest"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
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
