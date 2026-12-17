package pgstore_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// executionEvent is an event of stream's Task stream in session, if any.
func executionEvent(stream, session string) *storagev1.ExecutionEvent {
	return &storagev1.ExecutionEvent{
		Namespace: namespace, StreamType: storagev1.ExecutionEventStreamTypeTask, StreamID: stream,
		TaskName: stream, SessionName: session, Type: storagev1.ExecutionEventTypeTaskStarted,
	}
}

// appendEvent appends event and returns the persisted event.
func appendEvent(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, event *storagev1.ExecutionEvent,
) *storagev1.ExecutionEvent {
	t.Helper()
	appended, err := store.AppendExecutionEvent(writeContext(t, store, epoch, "AppendExecutionEvent"), event)
	require.NoError(t, err)
	return appended
}

// appendInBackground appends event and returns the persisted event and the
// outcome.
func appendInBackground(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, event *storagev1.ExecutionEvent,
) (*storagev1.ExecutionEvent, <-chan error) {
	t.Helper()
	ctx := writeContext(t, store, epoch, "AppendExecutionEvent")
	var appended storagev1.ExecutionEvent
	done := make(chan error, 1)
	go func() {
		persisted, err := store.AppendExecutionEvent(ctx, event)
		if err == nil {
			appended = *persisted
		}
		done <- err
	}()
	return &appended, done
}

// waitUntilWaitingOrDone waits until as many sessions as waiters wait for a
// lock while running a statement that contains fragment, or done reports
// that the operation the test watches has finished without waiting. A write
// that takes a sequence and inserts its row in one statement waits with the
// same statement as the write it waits for, so a test that wants to see the
// second of them wait counts two.
func waitUntilWaitingOrDone(t *testing.T, store *pgstore.Store, fragment string, waiters int, done func() bool) {
	t.Helper()
	location, _ := locations.Load(store)
	conn := pgtest.Conn(t, location.(datasetLocation).dsn)
	require.Eventually(t, func() bool {
		if done() {
			return true
		}
		var waiting int
		err := conn.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND datname = current_database() AND position($1 in query) > 0`,
			fragment).Scan(&waiting)
		return err == nil && waiting >= waiters
	}, 10*time.Second, 10*time.Millisecond, "%d sessions waiting on %q", waiters, fragment)
}

// An append waits for an earlier append that holds the next sequence of its
// stream, or of its Session, so both sequences follow the order events
// commit, and a reader paging by either never sees an event below one it has
// already read.
func TestExecutionEventSequencesFollowCommitOrder(t *testing.T) {
	for _, tc := range []struct {
		name, secondStream, counter string
	}{
		{"stream", "stream-a", "execution_event_streams"},
		{"session", "stream-b", "execution_event_session_sequences"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newDataset(t)
			epoch := advance(t, store)
			probe := appendEvent(t, store, epoch, executionEvent("stream-a", "session-1"))

			// Another session holds an uncommitted row with the stream's
			// next sequence, so the first append stops at its insert after
			// it has taken both sequences in the same statement.
			tx, err := datasetConn(t, store).Begin(t.Context())
			require.NoError(t, err)
			_, err = tx.Exec(t.Context(), `INSERT INTO execution_events (namespace, stream_type, stream_id, seq, id, type,
					severity, created_at)
				VALUES ($1, 'task', 'stream-a', $2, 'held', 'TaskStarted', 'info', '2026-01-01T00:00:00.000000000Z')`,
				namespace, probe.Seq+1)
			require.NoError(t, err)

			first, firstDone := appendInBackground(t, store, epoch, executionEvent("stream-a", "session-1"))
			waitForLockWaiter(t, store, "INSERT INTO execution_events")
			second, secondDone := appendInBackground(t, store, epoch, executionEvent(tc.secondStream, "session-1"))
			waitUntilWaitingOrDone(t, store, "INSERT INTO "+tc.counter, 2, func() bool { return len(secondDone) > 0 })
			overtook := len(secondDone) > 0

			require.NoError(t, tx.Rollback(t.Context()))
			require.NoError(t, <-firstDone)
			require.NoError(t, <-secondDone)
			require.False(t, overtook, "an append committed before an earlier append that holds a lower sequence")
			require.Equal(t, probe.Seq+1, first.Seq)
			listed, latest, err := store.ListSessionExecutionEvents(t.Context(),
				storagev1.SessionExecutionEventFilter{Namespace: namespace, SessionName: "session-1"})
			require.NoError(t, err)
			require.EqualValues(t, 3, latest)
			require.Len(t, listed, 3)
			require.Equal(t, []string{probe.ID, first.ID, second.ID},
				[]string{listed[0].ID, listed[1].ID, listed[2].ID})
		})
	}
}

// Concurrent appends to one stream and Session queue on the counter rows,
// and the runner retries the serialization failures that follow, so all
// commit with consecutive sequences.
func TestConcurrentExecutionEventAppendsAllCommit(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const appenders = 16
	done := make([]<-chan error, appenders)
	for i := range appenders {
		_, done[i] = appendInBackground(t, store, epoch, executionEvent("stream-a", "session-1"))
	}
	for i := range appenders {
		require.NoError(t, <-done[i])
	}
	listed, err := store.ListExecutionEvents(t.Context(), storagev1.ExecutionEventFilter{Namespace: namespace, StreamID: "stream-a"})
	require.NoError(t, err)
	require.Len(t, listed, appenders)
	sessionEvents, latest, err := store.ListSessionExecutionEvents(t.Context(),
		storagev1.SessionExecutionEventFilter{Namespace: namespace, SessionName: "session-1"})
	require.NoError(t, err)
	require.EqualValues(t, appenders, latest)
	for i := range appenders {
		require.EqualValues(t, i+1, listed[i].Seq)
		require.EqualValues(t, i+1, sessionEvents[i].SessionSeq)
	}
}

// Concurrent appends under one dedupe key append one event, and every caller
// gets it; concurrent terminal decisions of one approval commit one.
func TestConcurrentDeduplicatedAppendsAppendOnce(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const callers = 8
	type outcome struct {
		event    *storagev1.ExecutionEvent
		appended bool
		err      error
	}
	outcomes := make(chan outcome, callers)
	for range callers {
		ctx := writeContext(t, store, epoch, "AppendExecutionEventIfAbsent")
		go func() {
			event, appended, err := store.AppendExecutionEventIfAbsent(ctx, executionEvent("stream-a", ""), "key")
			outcomes <- outcome{event, appended, err}
		}()
	}
	ids := map[string]bool{}
	appended := 0
	for range callers {
		o := <-outcomes
		require.NoError(t, o.err)
		ids[o.event.ID] = true
		if o.appended {
			appended++
		}
	}
	require.Equal(t, 1, appended)
	require.Len(t, ids, 1)

	decisions := []string{storagev1.ExecutionEventTypeApprovalApproved, storagev1.ExecutionEventTypeApprovalDeclined,
		storagev1.ExecutionEventTypeApprovalExpired, storagev1.ExecutionEventTypeApprovalCancelled}
	errs := make(chan error, len(decisions))
	for _, decision := range decisions {
		event := executionEvent("stream-b", "")
		event.Type, event.Content = decision, json.RawMessage(`{"approvalID":"approval-1"}`)
		_, done := appendInBackground(t, store, epoch, event)
		go func() { errs <- <-done }()
	}
	committed := 0
	for range decisions {
		if err := <-errs; err == nil {
			committed++
		} else {
			require.ErrorIs(t, err, storagev1.ErrConflict)
		}
	}
	require.Equal(t, 1, committed)
}

// Deleting a stream advances its Task's cleanup generation, so a fence taken
// before the deletion refuses appends and reads, and a new stream of the
// same name starts again at 1 without reusing Session sequences.
func TestDeletingAStreamFencesItsTask(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	fence := registeredTask(t, store, epoch)
	appendEvent(t, store, epoch, executionEvent(taskName, "session-1"))
	appendEvent(t, store, epoch, executionEvent(taskName, "session-1"))
	require.NoError(t, store.DeleteExecutionEvents(writeContext(t, store, epoch, "DeleteExecutionEvents"),
		namespace, storagev1.ExecutionEventStreamTypeTask, taskName))

	fenced := storagev1.WithTaskDataFence(writeContext(t, store, epoch, "AppendExecutionEvent"), fence)
	_, err := store.AppendExecutionEvent(fenced, executionEvent(taskName, "session-1"))
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
	fenced = storagev1.WithTaskDataFence(writeContext(t, store, epoch, "AppendExecutionEventIfAbsent"), fence)
	_, _, err = store.AppendExecutionEventIfAbsent(fenced, executionEvent(taskName, "session-1"), "key")
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
	fenced = storagev1.WithTaskDataFence(writeContext(t, store, epoch, "AppendExecutionEventWithPlanIfAbsent"), fence)
	_, _, err = store.AppendExecutionEventWithPlanIfAbsent(fenced, executionEvent(taskName, "session-1"), "key",
		&storagev1.PlanState{Namespace: namespace, TaskName: taskName})
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
	fenced = storagev1.WithTaskDataFence(writeContext(t, store, epoch, "AppendExecutionEventsIfAbsent"), fence)
	_, err = store.AppendExecutionEventsIfAbsent(fenced,
		[]storagev1.ExecutionEventAppend{{Event: executionEvent(taskName, "session-1"), DedupeKey: "key"}})
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
	_, err = store.ListExecutionEvents(storagev1.WithTaskDataFence(t.Context(), fence),
		storagev1.ExecutionEventFilter{Namespace: namespace, StreamID: taskName})
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)

	again := appendEvent(t, store, epoch, executionEvent(taskName, "session-1"))
	require.EqualValues(t, 1, again.Seq)
	listed, latest, err := store.ListSessionExecutionEvents(t.Context(),
		storagev1.SessionExecutionEventFilter{Namespace: namespace, SessionName: "session-1"})
	require.NoError(t, err)
	require.EqualValues(t, 3, latest)
	require.Len(t, listed, 1)
	require.EqualValues(t, 3, listed[0].SessionSeq)
}

// Deleting a Session takes its events out of its timeline, keeping them in
// their streams, and resets its sequence, whether or not the Session record
// exists: events name Sessions without referencing them.
func TestDeleteSessionDetachesItsExecutionEvents(t *testing.T) {
	for _, recorded := range []bool{true, false} {
		t.Run(fmt.Sprintf("recorded=%t", recorded), func(t *testing.T) {
			store := newDataset(t)
			epoch := advance(t, store)
			if recorded {
				createSession(t, store, epoch, "session-1")
			}
			appendEvent(t, store, epoch, executionEvent("stream-a", "session-1"))
			appendEvent(t, store, epoch, executionEvent("stream-b", "session-1"))
			appendEvent(t, store, epoch, executionEvent("stream-a", "session-2"))
			require.NoError(t, store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"),
				namespace, "session-1", requestTime))

			listed, latest, err := store.ListSessionExecutionEvents(t.Context(),
				storagev1.SessionExecutionEventFilter{Namespace: namespace, SessionName: "session-1"})
			require.NoError(t, err)
			require.Zero(t, latest)
			require.Empty(t, listed)
			stream, err := store.ListExecutionEvents(t.Context(),
				storagev1.ExecutionEventFilter{Namespace: namespace, StreamID: "stream-a"})
			require.NoError(t, err)
			require.Len(t, stream, 2, "the Session's events stay in their streams")
			require.Empty(t, stream[0].SessionName)
			require.Equal(t, "session-2", stream[1].SessionName)
			other, latest, err := store.ListSessionExecutionEvents(t.Context(),
				storagev1.SessionExecutionEventFilter{Namespace: namespace, SessionName: "session-2"})
			require.NoError(t, err)
			require.EqualValues(t, 1, latest)
			require.Len(t, other, 1)

			appendEvent(t, store, epoch, executionEvent("stream-c", "session-1"))
			listed, latest, err = store.ListSessionExecutionEvents(t.Context(),
				storagev1.SessionExecutionEventFilter{Namespace: namespace, SessionName: "session-1"})
			require.NoError(t, err)
			require.EqualValues(t, 1, latest)
			require.Len(t, listed, 1)
		})
	}
}

// A read of no stream heads still answers only from a dataset the adapter
// can serve: a dataset at an earlier schema version refuses it.
func TestLatestSequencesOfNoStreamsCheckTheDataset(t *testing.T) {
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.MigrateToVersionForTest(t.Context(), pgtest.Conn(t, dsn), schema, pgstore.SchemaVersion()-1))
	store := openStore(t, datasetLocation{dsn: dsn, schema: schema})
	_, err := store.GetLatestExecutionEventSeqs(t.Context(), namespace, storagev1.ExecutionEventStreamTypeTask, nil)
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
}

// Stream heads are read in batches, every requested stream answered once by
// its trimmed ID.
func TestLatestSequencesSpanBatches(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	appendEvent(t, store, epoch, executionEvent("stream-0", ""))
	appendEvent(t, store, epoch, executionEvent("stream-299", ""))
	appendEvent(t, store, epoch, executionEvent("stream-299", ""))
	requested := make([]string, 0, 301)
	for i := range 300 {
		requested = append(requested, fmt.Sprintf(" stream-%d", i))
	}
	requested = append(requested, "stream-0")
	heads, err := store.GetLatestExecutionEventSeqs(t.Context(), namespace, "", requested)
	require.NoError(t, err)
	require.Len(t, heads, 300)
	require.EqualValues(t, 1, heads["stream-0"])
	require.EqualValues(t, 2, heads["stream-299"])
	require.Zero(t, heads["stream-150"])
}

// Event IDs join the stream's namespace, type and ID and the sequence with
// slashes, as in the SQLite engine. A slash or percent sign inside a part is
// percent-encoded, so streams whose parts would join to the same text still
// get distinct IDs, and the ID stays a key of the dataset.
func TestExecutionEventIDsAreDistinctPerStream(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	require.Equal(t, namespace+"/task/stream-a/1", appendEvent(t, store, epoch, executionEvent("stream-a", "")).ID)
	for _, c := range []struct{ namespace, stream, id string }{
		{"a", "b/task/c", "a/task/b%2Ftask%2Fc/1"},
		{"a/task/b", "c", "a%2Ftask%2Fb/task/c/1"},
		{"a", "b%2Ftask%2Fc", "a/task/b%252Ftask%252Fc/1"},
	} {
		event := executionEvent(c.stream, "")
		event.Namespace = c.namespace
		require.Equal(t, c.id, appendEvent(t, store, epoch, event).ID, "namespace %q, stream %q", c.namespace, c.stream)
	}
}
