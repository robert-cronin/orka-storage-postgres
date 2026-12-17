package pgstore_test

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

const (
	gatewayUID     = "gateway-uid"
	gatewayBinding = "binding-uid"
	dispatcher     = "dispatcher"
)

// gatewayEvent is the event suffix for the Gateway Session session, created
// and received at at.
func gatewayEvent(suffix, session string, at time.Time) storagev1.GatewayEvent {
	return storagev1.GatewayEvent{
		ID: "gev-" + suffix, Namespace: namespace, NamespaceUID: namespace + "-uid", GatewayUID: gatewayUID,
		GatewayGeneration: 1, GatewayName: "chat", BindingName: "room", BindingUID: gatewayBinding,
		ExternalEventID: "external-" + suffix, ProtocolVersion: "orka.gateway.v1", EventType: "text",
		AccountID: "acct", ContextID: "context", SenderID: "sender", Text: "hello " + suffix, ReplyTarget: "context",
		SessionName: session, TaskName: "gateway-task-" + suffix,
		ReceivedAt: at, NextAttemptAt: at, ExpiresAt: at.Add(24 * time.Hour), CreatedAt: at, UpdatedAt: at,
	}
}

func admitGateway(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, admission storagev1.GatewayEventAdmission,
) (*storagev1.GatewayEvent, bool, error) {
	t.Helper()
	return store.AdmitGatewayEvent(writeContext(t, store, epoch, "AdmitGatewayEvent"), admission)
}

// acceptance is the admission that queues event in its Session.
func acceptance(event storagev1.GatewayEvent) storagev1.GatewayEventAdmission {
	return storagev1.GatewayEventAdmission{Event: event, AppendUserMessage: true, PendingLimit: 100}
}

// accept queues the new event in its Session.
func accept(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, event storagev1.GatewayEvent,
) *storagev1.GatewayEvent {
	t.Helper()
	admitted, created, err := admitGateway(t, store, epoch, acceptance(event))
	require.NoError(t, err)
	require.True(t, created)
	return admitted
}

// claimGateway claims the next due event of namespace for dispatcher, at
// now, for a minute.
func claimGateway(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, now time.Time,
) (*storagev1.GatewayEvent, error) {
	t.Helper()
	return store.ClaimNextGatewayEvent(writeContext(t, store, epoch, "ClaimNextGatewayEvent"), namespace, dispatcher,
		now, time.Minute)
}

func markTaskCreated(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, event *storagev1.GatewayEvent, uid string,
) error {
	t.Helper()
	return store.MarkGatewayEventTaskCreated(writeContext(t, store, epoch, "MarkGatewayEventTaskCreated"),
		namespace, event.ID, event.TaskName, uid, dispatcher, event.CreatedAt)
}

// linkGatewayTask claims event, which must be the next due, and marks its
// Task created as uid.
func linkGatewayTask(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, event *storagev1.GatewayEvent, uid string,
) {
	t.Helper()
	claimed, err := claimGateway(t, store, epoch, event.CreatedAt)
	require.NoError(t, err)
	require.Equal(t, event.ID, claimed.ID)
	require.NoError(t, markTaskCreated(t, store, epoch, event, uid))
}

// gatewayReply is the delivery id of event's reply of kind, created at at.
func gatewayReply(event *storagev1.GatewayEvent, id, kind string, at time.Time) storagev1.GatewayDelivery {
	return storagev1.GatewayDelivery{
		ID: id, IdempotencyID: id, Namespace: event.Namespace, NamespaceUID: event.NamespaceUID,
		GatewayUID: event.GatewayUID, GatewayGeneration: event.GatewayGeneration, GatewayName: event.GatewayName,
		BindingName: event.BindingName, EventID: event.ID, TaskName: event.TaskName, SessionName: event.SessionName,
		Kind: kind, AccountID: event.AccountID, ContextID: event.ContextID, ReplyTarget: event.ReplyTarget,
		Text: "done", NextAttemptAt: at, ExpiresAt: at.Add(time.Hour), CreatedAt: at, UpdatedAt: at,
	}
}

// terminalProjection is event's final reply, delivered as deliveryID and
// completed at at.
func terminalProjection(event *storagev1.GatewayEvent, deliveryID string, at time.Time) storagev1.GatewayTerminalProjection {
	return storagev1.GatewayTerminalProjection{
		EventID: event.ID, CompletedAt: at,
		Message: storagev1.SessionMessage{
			ID: storagev1.GatewayAssistantMessageID(event.ID), Role: "assistant", Content: "done",
			SourceType: "gateway-task", SourceRef: event.TaskName, Timestamp: at,
		},
		Delivery: gatewayReply(event, deliveryID, "final", at),
	}
}

func project(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, projection storagev1.GatewayTerminalProjection,
) (*storagev1.GatewayDelivery, bool, error) {
	t.Helper()
	return store.ProjectGatewayTerminal(writeContext(t, store, epoch, "ProjectGatewayTerminal"), projection)
}

func expireWithDelivery(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, projection storagev1.GatewayExpiryProjection,
) (*storagev1.GatewayDelivery, bool, error) {
	t.Helper()
	return store.ExpireGatewayEventWithDelivery(writeContext(t, store, epoch, "ExpireGatewayEventWithDelivery"), projection)
}

func expireGateway(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, id, owner string, at time.Time,
) error {
	t.Helper()
	return store.ExpireGatewayEvent(writeContext(t, store, epoch, "ExpireGatewayEvent"), namespace, id, owner, "too late", at)
}

func storedGatewayEvent(t *testing.T, store *pgstore.Store, id string) *storagev1.GatewayEvent {
	t.Helper()
	event, err := store.GetGatewayEvent(t.Context(), namespace, id)
	require.NoError(t, err)
	return event
}

// An admission whose event's record is gone is answered from what retains
// it: an unexpired deduplication tombstone, or the event's user message in
// its Session. Either refuses a changed envelope with ErrDuplicateMismatch.
func TestGatewayAdmissionAnswersRetainedEvents(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)

	tombstoned := gatewayEvent("tombstoned", "gw-tombstoned", requestTime)
	execSQL(t, store, `INSERT INTO gateway_event_tombstones (namespace, gateway_uid, external_event_id, event_id,
			task_name, task_uid, envelope_digest, session_name, transcript_order, expires_at, created_at)
		VALUES ($1, $2, $3, 'gev-compacted', $4, 'uid', $5, 'gw-tombstoned', 4, '2030-01-03T00:00:00.000000000Z',
			'2030-01-01T00:00:00.000000000Z')`,
		namespace, gatewayUID, tombstoned.ExternalEventID, tombstoned.TaskName,
		storagev1.GatewayEventEnvelopeDigest(&tombstoned))
	answer, created, err := admitGateway(t, store, epoch, acceptance(tombstoned))
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, "gev-compacted", answer.ID)
	require.Equal(t, storagev1.GatewayEventCompleted, answer.State)
	require.Equal(t, "gw-tombstoned", answer.SessionName)
	require.EqualValues(t, 4, answer.TranscriptOrder)
	_, err = store.GetGatewayEvent(t.Context(), namespace, tombstoned.ID)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "an answered admission stores nothing")
	changed := tombstoned
	changed.Text = "another envelope"
	_, _, err = admitGateway(t, store, epoch, acceptance(changed))
	require.ErrorIs(t, err, storagev1.ErrDuplicateMismatch)
	duplicate, err := store.GetGatewayEventDuplicate(t.Context(), &tombstoned, requestTime)
	require.NoError(t, err)
	require.Equal(t, "gev-compacted", duplicate.ID)
	expiry := time.Date(2030, 1, 3, 0, 0, 0, 0, time.UTC)
	_, err = store.GetGatewayEventDuplicate(t.Context(), &tombstoned, expiry)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "a tombstone answers nothing from its expiry")
	late := tombstoned
	late.CreatedAt = expiry
	_, created, err = admitGateway(t, store, epoch, acceptance(late))
	require.NoError(t, err)
	require.True(t, created, "an admission at the tombstone's expiry stores the event")

	retained := accept(t, store, epoch, gatewayEvent("retained", "gw-retained", requestTime))
	execSQL(t, store, `DELETE FROM gateway_events WHERE id = $1`, retained.ID)
	answer, created, err = admitGateway(t, store, epoch, acceptance(gatewayEvent("retained", "gw-retained", requestTime)))
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, retained.ID, answer.ID)
	require.Equal(t, storagev1.GatewayEventCompleted, answer.State)
	require.Equal(t, "gw-retained", answer.SessionName)
	require.Equal(t, retained.TranscriptOrder, answer.TranscriptOrder)
	changed = gatewayEvent("retained", "gw-retained", requestTime)
	changed.Text = "another envelope"
	_, _, err = admitGateway(t, store, epoch, acceptance(changed))
	require.ErrorIs(t, err, storagev1.ErrDuplicateMismatch)

	// Only the event's own user message in a Gateway Session retains it,
	// not another message that took its ID.
	createSession(t, store, epoch, "plain")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "plain",
		[]storagev1.SessionMessage{{ID: storagev1.GatewayUserMessageID("gev-unrelated"), Role: "user", Content: "hi"}}))
	_, created, err = admitGateway(t, store, epoch, acceptance(gatewayEvent("unrelated", "gw-unrelated", requestTime)))
	require.NoError(t, err)
	require.True(t, created)
}

// A Gateway's record limits refuse an admission with ErrCapacity: accepted
// events count against the limit of accepted admissions, and rejected events
// against the limit of rejected ones.
func TestGatewayAdmissionEnforcesRecordLimits(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	limited := func(event storagev1.GatewayEvent, limit int) storagev1.GatewayEventAdmission {
		admission := acceptance(event)
		admission.GatewayRecordLimit = limit
		return admission
	}
	_, _, err := admitGateway(t, store, epoch, limited(gatewayEvent("first", "gw-first", requestTime), 1))
	require.NoError(t, err)
	_, _, err = admitGateway(t, store, epoch, limited(gatewayEvent("second", "gw-second", requestTime), 1))
	require.ErrorIs(t, err, storagev1.ErrCapacity)

	rejected, created, err := admitGateway(t, store, epoch, storagev1.GatewayEventAdmission{
		Event: gatewayEvent("rejected", "", requestTime), RejectedRecordLimit: 1,
	})
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, storagev1.GatewayEventRejected, rejected.State)
	_, _, err = admitGateway(t, store, epoch, storagev1.GatewayEventAdmission{
		Event: gatewayEvent("rejected-again", "", requestTime), RejectedRecordLimit: 1,
	})
	require.ErrorIs(t, err, storagev1.ErrCapacity)
	_, _, err = admitGateway(t, store, epoch, limited(gatewayEvent("third", "gw-third", requestTime), 2))
	require.NoError(t, err, "a rejected event does not count against accepted admissions")
}

// An accepted event is queued only in a Gateway Session of its own binding,
// which its admission creates.
func TestGatewayAdmissionRefusesAnotherSession(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "taken")
	_, _, err := admitGateway(t, store, epoch, acceptance(gatewayEvent("taken", "taken", requestTime)))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	_, err = store.GetGatewayEvent(t.Context(), namespace, "gev-taken")
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	accept(t, store, epoch, gatewayEvent("first", "gw-shared", requestTime))
	sessionType, err := store.GetSessionType(t.Context(), namespace, "gw-shared")
	require.NoError(t, err)
	require.Equal(t, storagev1.SessionTypeGateway, sessionType)
	other := gatewayEvent("other", "gw-shared", requestTime)
	other.BindingUID = "other-binding"
	_, _, err = admitGateway(t, store, epoch, acceptance(other))
	require.ErrorIs(t, err, storagev1.ErrConflict)

	// The name of a deleted native Session stays reserved.
	execSQL(t, store, `INSERT INTO native_session_deleted_names (namespace, session_name) VALUES ($1, 'gw-native')`, namespace)
	_, _, err = admitGateway(t, store, epoch, acceptance(gatewayEvent("native", "gw-native", requestTime)))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	_, err = store.GetSession(t.Context(), namespace, "gw-native")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

// A Gateway Session that its binding's retention cleanup removed continues
// under a successor name; a Session another cleanup removed refuses the
// admission.
func TestGatewayAdmissionContinuesAReclaimedSession(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	completed := func(name, operationID, digest string) {
		t.Helper()
		execSQL(t, store, `INSERT INTO session_cleanup_completions
			(namespace, session_name, session_uid, operation_id, operation_digest, completed_at)
			VALUES ($1, $2, '', $3, $4, '2030-01-01T00:00:00.000000000Z')`, namespace, name, operationID, digest)
	}
	operationID, digest := pgstore.GatewaySessionCleanupOperationForTest(namespace, "gw-reclaimed", "", gatewayUID,
		gatewayBinding)
	completed("gw-reclaimed", operationID, digest)
	continued := accept(t, store, epoch, gatewayEvent("continued", "gw-reclaimed", requestTime))
	require.NotEqual(t, "gw-reclaimed", continued.SessionName)
	require.Regexp(t, `^gateway-[a-z2-7]{52}$`, continued.SessionName)
	session, err := store.GetSession(t.Context(), namespace, continued.SessionName)
	require.NoError(t, err)
	require.Len(t, session.Messages, 1)
	_, err = store.GetSession(t.Context(), namespace, "gw-reclaimed")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	again := accept(t, store, epoch, gatewayEvent("again", "gw-reclaimed", requestTime))
	require.Equal(t, continued.SessionName, again.SessionName)

	completed("gw-deleted", "delete-gw-deleted", storagev1.CanonicalBytesDigest([]byte("delete-gw-deleted")))
	_, _, err = admitGateway(t, store, epoch, acceptance(gatewayEvent("deleted", "gw-deleted", requestTime)))
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

// An admission refuses what it cannot store as given: metadata that is not
// valid UTF-8 or that holds U+0000, and an identifier too large for its
// index.
func TestGatewayAdmissionRefusesUnstorableValues(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for name, metadata := range map[string]map[string]string{
		"U+0000 value": {"key": "a\x00b"}, "U+0000 key": {"a\x00b": "value"}, "invalid UTF-8": {"key": "\xff"},
	} {
		event := gatewayEvent("metadata", "gw-metadata", requestTime)
		event.Metadata = metadata
		_, _, err := admitGateway(t, store, epoch, acceptance(event))
		require.ErrorIs(t, err, storagev1.ErrValidation, name)
	}

	random := make([]byte, 12<<10)
	_, err := rand.Read(random)
	require.NoError(t, err)
	event := gatewayEvent("large", "gw-large", requestTime)
	event.ExternalEventID = base64.RawURLEncoding.EncodeToString(random)
	_, _, err = admitGateway(t, store, epoch, acceptance(event))
	require.ErrorIs(t, err, storagev1.ErrValidation)
	_, err = store.GetGatewayEvent(t.Context(), namespace, event.ID)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

// An occurrence time that is set but zero is stored as unset, so a repeated
// admission of the event matches it.
func TestGatewayAdmissionStoresAZeroOccurrenceAsUnset(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	var zero time.Time
	event := gatewayEvent("zero", "gw-zero", requestTime)
	event.OccurredAt = &zero
	require.Nil(t, accept(t, store, epoch, event).OccurredAt)
	replay, created, err := admitGateway(t, store, epoch, acceptance(event))
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, event.ID, replay.ID)
}

// A Session's events are dispatched one at a time, in transcript order: an
// event waits for the events before it, and for another event's Task.
func TestGatewayClaimsFollowTheSessionQueue(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, gatewayEvent("first", "gw-queue", requestTime))
	// Received earlier, but queued after the first.
	second := accept(t, store, epoch, gatewayEvent("second", "gw-queue", requestTime.Add(-time.Second)))
	require.Greater(t, second.TranscriptOrder, first.TranscriptOrder)

	claimed, err := claimGateway(t, store, epoch, requestTime)
	require.NoError(t, err)
	require.Equal(t, first.ID, claimed.ID)
	_, err = claimGateway(t, store, epoch, requestTime)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	require.NoError(t, store.RetryGatewayEvent(writeContext(t, store, epoch, "RetryGatewayEvent"),
		namespace, first.ID, dispatcher, "later", requestTime.Add(time.Hour)))
	_, err = claimGateway(t, store, epoch, requestTime)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "an event waits for the queued events before it")

	claimed, err = claimGateway(t, store, epoch, requestTime.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, first.ID, claimed.ID)
	require.Equal(t, 2, claimed.AttemptCount)
	require.NoError(t, markTaskCreated(t, store, epoch, first, "uid-1"))
	_, _, err = project(t, store, epoch, terminalProjection(first, "gdl-first", requestTime.Add(time.Hour)))
	require.NoError(t, err)
	claimed, err = claimGateway(t, store, epoch, requestTime.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, second.ID, claimed.ID)

	// An event whose Session has another event's Task in progress waits,
	// even with the Session unlocked and nothing before it.
	third := accept(t, store, epoch, gatewayEvent("third", "gw-busy", requestTime))
	fourth := accept(t, store, epoch, gatewayEvent("fourth", "gw-busy", requestTime))
	execSQL(t, store, `UPDATE gateway_events SET state = 'TaskCreated', task_uid = 'uid-4' WHERE id = $1`, fourth.ID)
	_, err = claimGateway(t, store, epoch, requestTime.Add(time.Hour))
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	execSQL(t, store, `UPDATE gateway_events SET state = 'Completed' WHERE id = $1`, fourth.ID)
	claimed, err = claimGateway(t, store, epoch, requestTime.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, third.ID, claimed.ID)
}

// A queued event is not claimed from its expiry.
func TestAnExpiredGatewayEventIsNotClaimed(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("expiring", "gw-expiring", requestTime))
	_, err := claimGateway(t, store, epoch, event.ExpiresAt)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	claimed, err := claimGateway(t, store, epoch, event.ExpiresAt.Add(-time.Nanosecond))
	require.NoError(t, err)
	require.Equal(t, event.ID, claimed.ID)
}

// A claim at a zero time leases at the database clock.
func TestAGatewayClaimDefaultsToTheDatabaseClock(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	accept(t, store, epoch, gatewayEvent("clock", "gw-clock", time.Now().UTC().Add(-time.Hour)))
	before := time.Now()
	claimed, err := claimGateway(t, store, epoch, time.Time{})
	after := time.Now()
	require.NoError(t, err)
	require.WithinRange(t, claimed.ClaimUntil.Add(-time.Minute), before.Add(-time.Second), after.Add(time.Second))
	require.True(t, claimed.UpdatedAt.Equal(claimed.ClaimUntil.Add(-time.Minute)))
}

// A Gateway-owned Session's lock goes only to the Task incarnation its
// event created, once the dispatcher has linked it, and its transcript grows
// only through its events. A Gateway Session without an owner is locked as
// any other.
func TestAGatewaySessionsLockBelongsToItsEventsTask(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("owner", "gw-owner", requestTime))
	lock := func(session, task, uid string) error {
		t.Helper()
		return store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"), namespace, session, task, uid, requestTime)
	}
	require.ErrorIs(t, lock("gw-owner", event.TaskName, ""), storagev1.ErrValidation)
	require.ErrorIs(t, lock("gw-owner", event.TaskName, "uid-1"), storagev1.ErrValidation, "a queued event created no Task")
	_, err := claimGateway(t, store, epoch, requestTime)
	require.NoError(t, err)
	require.ErrorIs(t, lock("gw-owner", event.TaskName, "uid-1"), storagev1.ErrNotReady)
	require.NoError(t, markTaskCreated(t, store, epoch, event, "uid-1"))
	require.ErrorIs(t, lock("gw-owner", event.TaskName, "uid-2"), storagev1.ErrValidation)
	require.ErrorIs(t, lock("gw-owner", "another-task", "uid-1"), storagev1.ErrValidation)
	require.NoError(t, lock("gw-owner", event.TaskName, "uid-1"))

	err = store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "gw-owner",
		[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "hello"}})
	require.ErrorIs(t, err, storagev1.ErrConflict)

	require.NoError(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
		Namespace: namespace, Name: "unowned", SessionType: storagev1.SessionTypeGateway,
		CreatedAt: requestTime, UpdatedAt: requestTime,
	}))
	require.NoError(t, lock("unowned", "task", ""))
}

// A Session with pending Gateway events is neither deleted nor cleaned up.
func TestPendingGatewayEventsKeepTheirSession(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	deleteSession := func(name string) error {
		t.Helper()
		return store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, name, requestTime)
	}
	accept(t, store, epoch, gatewayEvent("pending", "gw-pending", requestTime))
	err := deleteSession("gw-pending")
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorIs(t, err, storagev1.ErrGatewayOwnedSession)

	// An event a Gateway recorded as accepted without appending it.
	createSession(t, store, epoch, "recorded")
	recorded := gatewayEvent("recorded", "recorded", requestTime)
	recorded.State = storagev1.GatewayEventAccepted
	_, _, err = admitGateway(t, store, epoch, storagev1.GatewayEventAdmission{Event: recorded})
	require.NoError(t, err)
	err = deleteSession("recorded")
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.NotErrorIs(t, err, storagev1.ErrGatewayOwnedSession)
	err = prepareError(t, store, epoch, cleanupIntent("recorded", ""))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "pending Gateway events")
	execSQL(t, store, `UPDATE gateway_events SET state = 'Rejected' WHERE id = $1`, recorded.ID)
	require.NoError(t, deleteSession("recorded"))

	// The cleanup of a Session already gone waits for its pending events.
	gone := gatewayEvent("gone", "gone", requestTime)
	gone.State = storagev1.GatewayEventAccepted
	_, _, err = admitGateway(t, store, epoch, storagev1.GatewayEventAdmission{Event: gone})
	require.NoError(t, err)
	err = prepareError(t, store, epoch, cleanupIntent("gone", "gone-uid"))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "pending Gateway events")
	execSQL(t, store, `UPDATE gateway_events SET state = 'Rejected' WHERE id = $1`, gone.ID)
	prepareCleanup(t, store, epoch, cleanupIntent("gone", "gone-uid"))
}

// A Gateway Session's retention cleanup needs its owner's proof and an empty
// transcript: no Gateway event or delivery, and no turn finalized at or
// after the retention boundary.
func TestAGatewayRetentionCleanupNeedsAnEmptyTranscript(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const name = "gw-retention"
	execSQL(t, store, `INSERT INTO sessions (namespace, name, session_type, owner_type, owner_ref, created_at, updated_at)
		VALUES ($1, $2, 'gateway', 'gateway', $3, $4, $4)`,
		namespace, name, gatewayUID+"/"+gatewayBinding, "2030-01-02T03:04:05.000000000Z")
	prepare := func(binding, sessionUID string, cutoff time.Time) error {
		t.Helper()
		operationID, digest := pgstore.GatewaySessionCleanupOperationForTest(namespace, name, sessionUID, gatewayUID, binding)
		return prepareError(t, store, epoch, storagev1.SessionCleanupIntent{
			Namespace: namespace, SessionName: name, SessionUID: sessionUID, OperationID: operationID,
			OperationDigest: digest, PreparedAt: requestTime.Add(2 * time.Hour),
			Gateway: &storagev1.GatewaySessionCleanupProof{
				GatewayUID: gatewayUID, BindingUID: binding, CreatedAt: requestTime, TerminalCutoff: cutoff,
			},
		})
	}
	cutoff := requestTime.Add(time.Hour)
	require.ErrorContains(t, prepare("other-binding", "", cutoff), "owner")

	// An event the Gateway recorded in the Session, and then only its
	// expiry's reply.
	recorded := gatewayEvent("recorded", name, requestTime)
	recorded.State = storagev1.GatewayEventAccepted
	_, _, err := admitGateway(t, store, epoch, storagev1.GatewayEventAdmission{Event: recorded})
	require.NoError(t, err)
	require.ErrorContains(t, prepare(gatewayBinding, "", cutoff), "retained", "the event")
	_, _, err = expireWithDelivery(t, store, epoch, storagev1.GatewayExpiryProjection{
		EventID: recorded.ID, Reason: "too late", CompletedAt: requestTime,
		Delivery: gatewayReply(&recorded, "gdl-recorded", "error", requestTime),
	})
	require.NoError(t, err)
	execSQL(t, store, `DELETE FROM gateway_events WHERE id = $1`, recorded.ID)
	require.ErrorContains(t, prepare(gatewayBinding, "", cutoff), "retained", "the event's delivery")
	execSQL(t, store, `DELETE FROM gateway_deliveries WHERE id = 'gdl-recorded'`)

	// A settled turn whose messages retention removed.
	createTurn(t, store, epoch, name)
	request := finalization(epoch, name, "done")
	_, err = finalize(t, store, epoch, request)
	require.NoError(t, err)
	settleTurnProjection(t, store, epoch, request, storagev1.OutboxProjectionDeadLetter)
	execSQL(t, store, `DELETE FROM session_messages WHERE session_name = $1`, name)
	execSQL(t, store, `UPDATE sessions SET updated_at = '2030-01-02T03:04:05.000000000Z' WHERE name = $1`, name)
	sessionUID := turnKey(name).SessionUID
	require.ErrorContains(t, prepare(gatewayBinding, sessionUID, request.FinalizedAt), "retained",
		"a turn finalized at the boundary")
	require.NoError(t, prepare(gatewayBinding, sessionUID, cutoff))
}

// An expiry appends its reason as the event's error reply after its user
// message and releases the Session lock. A Dispatching event expires only by
// its lease owner. An expired event without a delivery may be dead-lettered.
func TestGatewayExpiryRepliesAndReleasesTheSession(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("expired", "gw-expired", requestTime))
	_, err := claimGateway(t, store, epoch, requestTime)
	require.NoError(t, err)
	require.ErrorIs(t, expireGateway(t, store, epoch, event.ID, "another", requestTime), storagev1.ErrConflict)
	require.NoError(t, expireGateway(t, store, epoch, event.ID, dispatcher, requestTime.Add(time.Minute)))

	expired := storedGatewayEvent(t, store, event.ID)
	require.Equal(t, storagev1.GatewayEventExpired, expired.State)
	require.Equal(t, "too late", expired.StateMessage)
	require.True(t, expired.CompletedAt.Equal(requestTime.Add(time.Minute)))
	require.Empty(t, expired.ClaimOwner)
	require.Nil(t, expired.ClaimUntil)
	session, err := store.GetSession(t.Context(), namespace, "gw-expired")
	require.NoError(t, err)
	require.Empty(t, session.ActiveTask)
	require.Len(t, session.Messages, 2)
	require.Equal(t, storagev1.GatewayErrorMessageID(event.ID), session.Messages[1].ID)
	require.Equal(t, "assistant", session.Messages[1].Role)
	require.Equal(t, "too late", session.Messages[1].Content)
	require.Equal(t, event.TranscriptOrder+1, session.Messages[1].Order)
	require.EqualValues(t, 2, session.MessageCount)
	require.ErrorIs(t, expireGateway(t, store, epoch, event.ID, dispatcher, requestTime), storagev1.ErrConflict)

	deadLetter := func() error {
		return store.MarkExpiredGatewayEventDeadLettered(writeContext(t, store, epoch, "MarkExpiredGatewayEventDeadLettered"),
			namespace, event.ID, "no route", requestTime)
	}
	require.NoError(t, deadLetter())
	require.Equal(t, storagev1.GatewayEventDeadLettered, storedGatewayEvent(t, store, event.ID).State)
	require.ErrorIs(t, deadLetter(), storagev1.ErrConflict)
}

// An expiry with a delivery expires the event and creates its error reply's
// delivery once: repeating it returns that delivery, and another delivery
// for the event is refused. An event already expired gets its delivery.
func TestGatewayExpiryCreatesItsDeliveryOnce(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("reply", "gw-reply", requestTime))
	linkGatewayTask(t, store, epoch, event, "uid-1")
	at := requestTime.Add(time.Minute)
	expiry := storagev1.GatewayExpiryProjection{
		EventID: event.ID, Reason: "too late", CompletedAt: at, Delivery: gatewayReply(event, "gdl-reply", "error", at),
	}
	delivery, created, err := expireWithDelivery(t, store, epoch, expiry)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, "gdl-reply", delivery.ID)
	require.Equal(t, storagev1.GatewayDeliveryPending, delivery.State)
	require.Equal(t, 10, delivery.MaxAttempts)
	expired := storedGatewayEvent(t, store, event.ID)
	require.Equal(t, storagev1.GatewayEventExpired, expired.State)
	require.Equal(t, "gdl-reply", expired.DeliveryID)
	session, err := store.GetSession(t.Context(), namespace, "gw-reply")
	require.NoError(t, err)
	require.Empty(t, session.ActiveTask)

	again, created, err := expireWithDelivery(t, store, epoch, expiry)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, "gdl-reply", again.ID)
	other := expiry
	other.Delivery.ID, other.Delivery.IdempotencyID = "gdl-other", "gdl-other"
	_, _, err = expireWithDelivery(t, store, epoch, other)
	require.ErrorIs(t, err, storagev1.ErrDuplicateMismatch)
	require.ErrorIs(t, store.MarkExpiredGatewayEventDeadLettered(writeContext(t, store, epoch, "MarkExpiredGatewayEventDeadLettered"),
		namespace, event.ID, "no route", at), storagev1.ErrConflict, "an expired event with a delivery")

	plain := accept(t, store, epoch, gatewayEvent("plain", "gw-plain", requestTime))
	require.NoError(t, expireGateway(t, store, epoch, plain.ID, "", requestTime))
	delivery, created, err = expireWithDelivery(t, store, epoch, storagev1.GatewayExpiryProjection{
		EventID: plain.ID, CompletedAt: at, Delivery: gatewayReply(plain, "gdl-plain", "error", at),
	})
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, "gdl-plain", storedGatewayEvent(t, store, plain.ID).DeliveryID)
	require.Equal(t, "gdl-plain", delivery.ID)
}

// A terminal projection replies to the event as it was admitted, with a
// Pending delivery of its reply's text, once the event's Task is created. A
// reply is ordered after its event's message deliveries.
func TestGatewayTerminalProjectionMatchesTheEvent(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("terminal", "gw-terminal", requestTime))
	_, err := claimGateway(t, store, epoch, requestTime)
	require.NoError(t, err)
	_, _, err = project(t, store, epoch, terminalProjection(event, "gdl-terminal", requestTime))
	require.ErrorIs(t, err, storagev1.ErrConflict, "an event without its Task")
	require.NoError(t, markTaskCreated(t, store, epoch, event, "uid-1"))

	for name, change := range map[string]func(*storagev1.GatewayTerminalProjection){
		"reply target": func(p *storagev1.GatewayTerminalProjection) { p.Delivery.ReplyTarget = "elsewhere" },
		"delivered":    func(p *storagev1.GatewayTerminalProjection) { p.Delivery.State = storagev1.GatewayDeliveryDelivered },
		"text":         func(p *storagev1.GatewayTerminalProjection) { p.Message.Content = "another reply" },
		"message ID":   func(p *storagev1.GatewayTerminalProjection) { p.Message.ID = storagev1.GatewayErrorMessageID(event.ID) },
		"task":         func(p *storagev1.GatewayTerminalProjection) { p.Delivery.TaskName = "another-task" },
		"source":       func(p *storagev1.GatewayTerminalProjection) { p.Message.SourceType = "another-source" },
		"kind":         func(p *storagev1.GatewayTerminalProjection) { p.Delivery.Kind = "message" },
	} {
		projection := terminalProjection(event, "gdl-terminal", requestTime)
		change(&projection)
		_, _, err := project(t, store, epoch, projection)
		require.ErrorIs(t, err, storagev1.ErrValidation, name)
	}

	// A progress message the Task sent later than its reply's creation.
	execSQL(t, store, `INSERT INTO gateway_deliveries (namespace, id, idempotency_id, gateway_uid, gateway_name, event_id,
			session_name, kind, state, account_id, context_id, reply_target, text, next_attempt_at, expires_at,
			created_at, updated_at)
		VALUES ($1, 'gdl-progress', 'gdl-progress', $2, 'chat', $3, 'gw-terminal', 'message', 'Delivered', 'acct',
			'context', 'context', 'working', $4, $4, $4, $4)`,
		namespace, gatewayUID, event.ID, "2030-01-02T05:00:00.000000000Z")
	at := requestTime.Add(time.Minute)
	delivery, created, err := project(t, store, epoch, terminalProjection(event, "gdl-terminal", at))
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, "gdl-terminal", delivery.ID)
	require.True(t, delivery.CreatedAt.Equal(time.Date(2030, 1, 2, 5, 0, 0, 1, time.UTC)),
		"the reply follows the message: %s", delivery.CreatedAt)
	completed := storedGatewayEvent(t, store, event.ID)
	require.Equal(t, storagev1.GatewayEventCompleted, completed.State)
	require.Equal(t, "gdl-terminal", completed.DeliveryID)
	require.True(t, completed.CompletedAt.Equal(at))
	session, err := store.GetSession(t.Context(), namespace, "gw-terminal")
	require.NoError(t, err)
	require.Empty(t, session.ActiveTask)
	require.Len(t, session.Messages, 2)
	require.Equal(t, storagev1.GatewayAssistantMessageID(event.ID), session.Messages[1].ID)
	require.Equal(t, event.TranscriptOrder+1, session.Messages[1].Order)
	require.True(t, session.Messages[1].Timestamp.Equal(at))

	again, created, err := project(t, store, epoch, terminalProjection(event, "gdl-another", at))
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, "gdl-terminal", again.ID, "a completed event returns its reply")
}

// A retry by the lease owner queues the event again and releases its
// Session; a deferral reschedules only an event whose Task was created. A
// zero next attempt is the database clock.
func TestGatewayRetryAndDeferReschedule(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("retry", "gw-retry", requestTime))
	_, err := claimGateway(t, store, epoch, requestTime)
	require.NoError(t, err)
	retry := func(owner string, next time.Time) error {
		t.Helper()
		return store.RetryGatewayEvent(writeContext(t, store, epoch, "RetryGatewayEvent"), namespace, event.ID, owner,
			"later", next)
	}
	deferral := func(next time.Time) error {
		t.Helper()
		return store.DeferGatewayEventProjection(writeContext(t, store, epoch, "DeferGatewayEventProjection"),
			namespace, event.ID, next)
	}
	require.ErrorIs(t, deferral(requestTime.Add(time.Hour)), storagev1.ErrConflict, "an event without its Task")
	require.ErrorIs(t, retry("another", requestTime), storagev1.ErrConflict)
	before := time.Now()
	require.NoError(t, retry(dispatcher, time.Time{}))
	after := time.Now()
	queued := storedGatewayEvent(t, store, event.ID)
	require.Equal(t, storagev1.GatewayEventQueued, queued.State)
	require.Equal(t, "later", queued.StateMessage)
	require.Empty(t, queued.ClaimOwner)
	require.WithinRange(t, queued.NextAttemptAt, before.Add(-time.Second), after.Add(time.Second))
	session, err := store.GetSession(t.Context(), namespace, "gw-retry")
	require.NoError(t, err)
	require.Empty(t, session.ActiveTask)
	require.ErrorIs(t, retry(dispatcher, requestTime), storagev1.ErrConflict, "a queued event")

	linkGatewayTask(t, store, epoch, event, "uid-1")
	require.NoError(t, deferral(requestTime.Add(time.Hour)))
	deferred := storedGatewayEvent(t, store, event.ID)
	require.Equal(t, storagev1.GatewayEventTaskCreated, deferred.State)
	require.True(t, deferred.NextAttemptAt.Equal(requestTime.Add(time.Hour)))
}

// Listings filter and order as the SQLite engine does.
func TestListGatewayEventsFiltersAndOrders(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, gatewayEvent("a", "gw-list", requestTime))
	second := accept(t, store, epoch, gatewayEvent("b", "gw-list", requestTime.Add(time.Second)))
	third := accept(t, store, epoch, gatewayEvent("c", "gw-other", requestTime.Add(2*time.Second)))
	list := func(filter storagev1.GatewayEventFilter) []string {
		t.Helper()
		events, err := store.ListGatewayEvents(t.Context(), filter)
		require.NoError(t, err)
		ids := make([]string, 0, len(events))
		for _, event := range events {
			ids = append(ids, event.ID)
		}
		return ids
	}
	require.Equal(t, []string{third.ID, second.ID, first.ID}, list(storagev1.GatewayEventFilter{Namespace: namespace}))
	require.Equal(t, []string{third.ID}, list(storagev1.GatewayEventFilter{Limit: 1}))
	require.Equal(t, []string{second.ID, first.ID}, list(storagev1.GatewayEventFilter{
		Namespace: namespace, BeforeCreatedAt: &third.CreatedAt, BeforeID: third.ID,
	}))
	require.Equal(t, []string{first.ID, second.ID}, list(storagev1.GatewayEventFilter{
		SessionName: "gw-list", OrderByNextAttempt: true,
	}))
	require.Equal(t, []string{first.ID}, list(storagev1.GatewayEventFilter{DueBefore: &requestTime}))
	require.Equal(t, []string{first.ID, third.ID}, list(storagev1.GatewayEventFilter{
		Namespace: namespace, SessionHeadOnly: true, OrderByExpiry: true,
	}))
	require.Len(t, list(storagev1.GatewayEventFilter{GatewayUIDs: []string{" ", "GATEWAY-UID", gatewayUID}}), 0,
		"UIDs equal but for case are one UID, the first given")
	require.Len(t, list(storagev1.GatewayEventFilter{GatewayUIDs: []string{gatewayUID, "other"}}), 3)
	_, err := store.ListGatewayEvents(t.Context(), storagev1.GatewayEventFilter{States: []storagev1.GatewayEventState{"Bogus"}})
	require.ErrorIs(t, err, storagev1.ErrValidation)

	// An expired event without its reply still heads its Session.
	require.NoError(t, expireGateway(t, store, epoch, first.ID, "", requestTime))
	require.Equal(t, []string{first.ID, third.ID}, list(storagev1.GatewayEventFilter{
		Namespace: namespace, SessionHeadOnly: true, OrderByNextAttempt: true,
	}))
	require.Equal(t, []string{first.ID}, list(storagev1.GatewayEventFilter{
		States: []storagev1.GatewayEventState{storagev1.GatewayEventExpired}, MissingDelivery: true,
	}))
}

// Queue statistics count the pending events and deliveries of a namespace,
// or of every namespace, with the oldest of each.
func TestGatewayQueueStatsCountPendingRecords(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, gatewayEvent("a", "gw-stats-a", requestTime))
	accept(t, store, epoch, gatewayEvent("b", "gw-stats-b", requestTime.Add(time.Second)))
	stats, err := store.GetGatewayQueueStats(t.Context(), namespace)
	require.NoError(t, err)
	require.Equal(t, 2, stats.PendingEvents)
	require.True(t, stats.OldestEventReceived.Equal(requestTime))
	require.Zero(t, stats.PendingDeliveries)
	require.Nil(t, stats.OldestDeliveryDue)

	at := requestTime.Add(time.Minute)
	_, _, err = expireWithDelivery(t, store, epoch, storagev1.GatewayExpiryProjection{
		EventID: first.ID, CompletedAt: at, Delivery: gatewayReply(first, "gdl-stats", "error", at),
	})
	require.NoError(t, err)
	stats, err = store.GetGatewayQueueStats(t.Context(), "")
	require.NoError(t, err)
	require.Equal(t, 1, stats.PendingEvents)
	require.True(t, stats.OldestEventReceived.Equal(requestTime.Add(time.Second)))
	require.Equal(t, 1, stats.PendingDeliveries)
	require.True(t, stats.OldestDeliveryDue.Equal(at))
	stats, err = store.GetGatewayQueueStats(t.Context(), "tenant-b")
	require.NoError(t, err)
	require.Zero(t, stats.PendingEvents)
	require.Zero(t, stats.PendingDeliveries)
}

// A Task's event lookup checks the Task data fence its context carries.
func TestGatewayEventForTaskChecksTheTaskDataFence(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	fence := registeredTask(t, store, epoch)
	event := gatewayEvent("fenced", "gw-fenced", requestTime)
	event.TaskName = taskName
	linkGatewayTask(t, store, epoch, accept(t, store, epoch, event), "uid-1")
	found, err := store.GetGatewayEventForTask(storagev1.WithTaskDataFence(t.Context(), fence), namespace, taskName, "uid-1")
	require.NoError(t, err)
	require.Equal(t, event.ID, found.ID)

	require.NoError(t, store.DeleteResult(writeContext(t, store, epoch, "DeleteResult"), namespace, taskName))
	_, err = store.GetGatewayEventForTask(storagev1.WithTaskDataFence(t.Context(), fence), namespace, taskName, "uid-1")
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
}

// A batch read of Task keys returns each Task's latest event, as the single
// lookup does, in one query however many keys it reads, and checks the Task
// data fence its context carries.
func TestGatewayEventsForTasks(t *testing.T) {
	log := &sendLog{}
	store := newDataset(t, log.trace)
	epoch := advance(t, store)
	fence := registeredTask(t, store, epoch)
	older := gatewayEvent("older", "gw-older", requestTime)
	older.TaskName = taskName
	linkGatewayTask(t, store, epoch, accept(t, store, epoch, older), "uid-1")
	newer := gatewayEvent("newer", "gw-newer", requestTime.Add(time.Second))
	newer.TaskName = taskName
	linkGatewayTask(t, store, epoch, accept(t, store, epoch, newer), "uid-1")
	other := gatewayEvent("other", "gw-other", requestTime.Add(2*time.Second))
	linkGatewayTask(t, store, epoch, accept(t, store, epoch, other), "uid-2")

	single, err := store.GetGatewayEventForTask(t.Context(), namespace, taskName, "uid-1")
	require.NoError(t, err)
	require.Equal(t, newer.ID, single.ID, "a Task's latest event")
	keys := make([]storagev1.GatewayTaskKey, 0, 43)
	keys = append(keys,
		storagev1.GatewayTaskKey{Namespace: namespace, TaskName: other.TaskName, TaskUID: "uid-2"},
		storagev1.GatewayTaskKey{Namespace: namespace, TaskName: taskName, TaskUID: "missing"},
		storagev1.GatewayTaskKey{Namespace: namespace, TaskName: taskName, TaskUID: "uid-1"},
	)
	for i := range 40 {
		keys = append(keys, storagev1.GatewayTaskKey{Namespace: namespace, TaskName: fmt.Sprintf("absent-%d", i), TaskUID: "uid"})
	}
	log.take()
	events, err := store.ListGatewayEventsForTasks(t.Context(), keys)
	require.NoError(t, err)
	require.Len(t, events, 2)
	require.Equal(t, other.ID, events[0].ID)
	require.Equal(t, *single, events[1])
	require.Len(t, log.take(), 2, "the BEGIN, the dataset row and one query for every key, and the COMMIT")

	ctx := storagev1.WithTaskDataFence(t.Context(), fence)
	events, err = store.ListGatewayEventsForTasks(ctx, keys[2:3])
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.NoError(t, store.DeleteResult(writeContext(t, store, epoch, "DeleteResult"), namespace, taskName))
	_, err = store.ListGatewayEventsForTasks(ctx, keys[2:3])
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
}
