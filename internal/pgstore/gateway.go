package pgstore

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// gatewayOwner is the owner type of a Session that a Gateway event's
// admission created. Its owner_ref is the Gateway UID and the GatewayBinding
// UID, separated by '/'.
const gatewayOwner = storagev1.SessionTypeGateway

// gatewayEnvelopeDigestKey is the metadata key under which a Gateway user
// message keeps its event's envelope digest, so an admission of the same
// event after its record is gone still finds it.
const gatewayEnvelopeDigestKey = "gatewayEnvelopeDigest"

// The names of the Gateway fields that validation errors and message
// metadata name, as the SQLite engine names them.
const (
	gatewayEventIDField      = "eventId"
	gatewayNamespaceField    = "namespace"
	gatewayNamespaceUIDField = "namespaceUid"
	gatewayUIDField          = "gatewayUid"
	gatewayNameField         = "gatewayName"
	gatewayAccountIDField    = "accountId"
	gatewayContextIDField    = "contextId"
)

// The kinds of Gateway delivery. An event's terminal projection and its
// expiry create a final or an error reply; a Task's progress messages are
// message deliveries.
const (
	gatewayDeliveryFinal   = "final"
	gatewayDeliveryError   = "error"
	gatewayDeliveryMessage = "message"
)

// gatewayPendingStates are the states of an event that still holds its
// Session's transcript order: it has neither a reply nor a final state.
var gatewayPendingStates = []string{
	string(storagev1.GatewayEventAccepted), string(storagev1.GatewayEventQueued),
	string(storagev1.GatewayEventDispatching), string(storagev1.GatewayEventTaskCreated),
}

// resultPair is the result of a write that returns two values. Its fields
// are exported for the receipt codec.
type resultPair[A, B any] struct {
	First  A
	Second B
}

const gatewayEventColumns = `id, namespace, namespace_uid, gateway_uid, gateway_generation, gateway_name,
	binding_name, binding_uid, binding_generation, agent_name, agent_uid, external_event_id, protocol_version,
	event_type, state, state_message, account_id, context_id, thread_id, sender_id, sender_display_name, text,
	reply_target, metadata_json, session_name, task_name, task_uid, task_runtime_allowed_tools_json, delivery_id,
	provider_message_id, trace_parent, trace_state, transcript_order, attempt_count, claim_owner, claim_until,
	next_attempt_at, occurred_at, received_at, expires_at, created_at, updated_at, completed_at`

// scanGatewayEvent scans a row of gatewayEventColumns.
func scanGatewayEvent(row pgx.Row) (*storagev1.GatewayEvent, error) {
	var event storagev1.GatewayEvent
	var state, metadata string
	var allowedTools, claimUntil, occurredAt, completedAt *string
	var nextAttemptAt, receivedAt, expiresAt, createdAt, updatedAt string
	if err := row.Scan(&event.ID, &event.Namespace, &event.NamespaceUID, &event.GatewayUID, &event.GatewayGeneration,
		&event.GatewayName, &event.BindingName, &event.BindingUID, &event.BindingGeneration, &event.AgentName,
		&event.AgentUID, &event.ExternalEventID, &event.ProtocolVersion, &event.EventType, &state, &event.StateMessage,
		&event.AccountID, &event.ContextID, &event.ThreadID, &event.SenderID, &event.SenderDisplayName, &event.Text,
		&event.ReplyTarget, &metadata, &event.SessionName, &event.TaskName, &event.TaskUID, &allowedTools,
		&event.DeliveryID, &event.ProviderMessageID, &event.TraceParent, &event.TraceState, &event.TranscriptOrder,
		&event.AttemptCount, &event.ClaimOwner, &claimUntil, &nextAttemptAt, &occurredAt, &receivedAt, &expiresAt,
		&createdAt, &updatedAt, &completedAt); err != nil {
		return nil, err
	}
	event.State = storagev1.GatewayEventState(state)
	var err error
	if event.Metadata, err = decodeGatewayMetadata(metadata); err != nil {
		return nil, err
	}
	if allowedTools != nil {
		// A frozen policy is an explicit list, which may allow no tools.
		if err := json.Unmarshal([]byte(*allowedTools), &event.TaskAllowedTools); err != nil {
			return nil, fmt.Errorf("decode the Gateway Task's allowed tools: %w", err)
		}
		if event.TaskAllowedTools == nil {
			return nil, errors.New("decode the Gateway Task's allowed tools: a frozen policy must be a list")
		}
		event.TaskPolicyFrozen = true
	}
	for _, field := range []struct {
		encoded string
		decoded *time.Time
	}{
		{nextAttemptAt, &event.NextAttemptAt}, {receivedAt, &event.ReceivedAt}, {expiresAt, &event.ExpiresAt},
		{createdAt, &event.CreatedAt}, {updatedAt, &event.UpdatedAt},
	} {
		if *field.decoded, err = decodeTime(field.encoded); err != nil {
			return nil, err
		}
	}
	for _, field := range []struct {
		encoded *string
		decoded **time.Time
	}{{claimUntil, &event.ClaimUntil}, {occurredAt, &event.OccurredAt}, {completedAt, &event.CompletedAt}} {
		if *field.decoded, err = decodeOptionalTime(field.encoded); err != nil {
			return nil, err
		}
	}
	return &event, nil
}

// readGatewayEvent reads the event id, or ErrNotFound.
func readGatewayEvent(ctx context.Context, tx pgx.Tx, namespace, id string) (*storagev1.GatewayEvent, error) {
	event, err := scanGatewayEvent(tx.QueryRow(ctx, `SELECT `+gatewayEventColumns+`
		FROM gateway_events WHERE namespace = $1 AND id = $2`, namespace, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read gateway event %s/%s: %w", namespace, id, err)
	}
	return event, nil
}

// readGatewayEventByExternalID reads the event a Gateway admitted for an
// external event, or ErrNotFound.
func readGatewayEventByExternalID(
	ctx context.Context, tx pgx.Tx, namespace, gatewayUID, externalID string,
) (*storagev1.GatewayEvent, error) {
	event, err := scanGatewayEvent(tx.QueryRow(ctx, `SELECT `+gatewayEventColumns+`
		FROM gateway_events WHERE namespace = $1 AND gateway_uid = $2 AND external_event_id = $3`,
		namespace, gatewayUID, externalID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read the gateway event of external event %q: %w", externalID, err)
	}
	return event, nil
}

// validateGatewayEvent checks the fields every Gateway event needs.
func validateGatewayEvent(event *storagev1.GatewayEvent) error {
	if event == nil {
		return storagev1.ValidationErrorf("gateway event is required")
	}
	for _, field := range []namedValue{
		{"id", event.ID}, {gatewayNamespaceField, event.Namespace}, {gatewayNamespaceUIDField, event.NamespaceUID},
		{gatewayUIDField, event.GatewayUID}, {gatewayNameField, event.GatewayName},
		{"externalEventId", event.ExternalEventID}, {"protocolVersion", event.ProtocolVersion},
		{"eventType", event.EventType}, {gatewayAccountIDField, event.AccountID}, {gatewayContextIDField, event.ContextID},
		{"senderId", event.SenderID},
	} {
		if strings.TrimSpace(field.value) == "" {
			return storagev1.ValidationErrorf("gateway event %s is required", field.name)
		}
	}
	if event.GatewayGeneration <= 0 {
		return storagev1.ValidationErrorf("gateway event gatewayGeneration must be positive")
	}
	return validateGatewayMetadata(event.Metadata)
}

// normalizeGatewayEventTimes puts an event's times in UTC. An optional time
// that is set but zero is stored as unset, so it is dropped before the
// envelope digest is taken: otherwise the stored event's digest would differ
// from the admitted one.
func normalizeGatewayEventTimes(event *storagev1.GatewayEvent) {
	event.NextAttemptAt, event.ReceivedAt = event.NextAttemptAt.UTC(), event.ReceivedAt.UTC()
	event.ExpiresAt, event.CreatedAt, event.UpdatedAt = event.ExpiresAt.UTC(), event.CreatedAt.UTC(), event.UpdatedAt.UTC()
	for _, value := range []**time.Time{&event.ClaimUntil, &event.OccurredAt, &event.CompletedAt} {
		if *value == nil || (*value).IsZero() {
			*value = nil
			continue
		}
		utc := (*value).UTC()
		*value = &utc
	}
}

// validateGatewayMetadata refuses metadata that its JSON encoding would
// change or that the Session transcript, which reads it as jsonb, cannot
// hold: a key or value that is not valid UTF-8 or that contains U+0000.
func validateGatewayMetadata(metadata map[string]string) error {
	for key, value := range metadata {
		for _, s := range [2]string{key, value} {
			if !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
				return storagev1.ValidationErrorf("gateway metadata is not valid UTF-8 without U+0000")
			}
		}
	}
	return nil
}

// encodeGatewayMetadata encodes metadata as the SQLite engine does: empty
// metadata is "{}".
func encodeGatewayMetadata(metadata map[string]string) (string, error) {
	if err := validateGatewayMetadata(metadata); err != nil {
		return "", err
	}
	if len(metadata) == 0 {
		return "{}", nil
	}
	data, err := json.Marshal(metadata)
	if err != nil {
		return "", fmt.Errorf("encode gateway metadata: %w", err)
	}
	return string(data), nil
}

func decodeGatewayMetadata(encoded string) (map[string]string, error) {
	if encoded == "" || encoded == "{}" {
		return nil, nil
	}
	var metadata map[string]string
	if err := json.Unmarshal([]byte(encoded), &metadata); err != nil {
		return nil, fmt.Errorf("decode gateway metadata: %w", err)
	}
	return metadata, nil
}

func sameGatewayEnvelope(left, right *storagev1.GatewayEvent) bool {
	return storagev1.GatewayEventEnvelopeDigest(left) == storagev1.GatewayEventEnvelopeDigest(right)
}

// retainedGatewayEvent answers an event whose record is gone but whose
// admission is retained: by an unexpired deduplication tombstone or by its
// user message in a Session transcript. It returns the candidate as the
// Completed event it was, ErrDuplicateMismatch when what is retained has
// another envelope, or ErrNotFound.
func retainedGatewayEvent(
	ctx context.Context, tx pgx.Tx, candidate *storagev1.GatewayEvent, now time.Time,
) (*storagev1.GatewayEvent, error) {
	at, err := encodeTime(now)
	if err != nil {
		return nil, err
	}
	digest := storagev1.GatewayEventEnvelopeDigest(candidate)
	retained := *candidate
	retained.State = storagev1.GatewayEventCompleted
	var tombstoneDigest string
	err = tx.QueryRow(ctx, `SELECT event_id, envelope_digest, session_name, transcript_order
		FROM gateway_event_tombstones
		WHERE namespace = $1 AND gateway_uid = $2 AND external_event_id = $3 AND expires_at > $4`,
		candidate.Namespace, candidate.GatewayUID, candidate.ExternalEventID, at).Scan(
		&retained.ID, &tombstoneDigest, &retained.SessionName, &retained.TranscriptOrder)
	if err == nil {
		if tombstoneDigest != digest {
			return nil, storagev1.ErrDuplicateMismatch
		}
		retained.StateMessage = "event is retained by a deduplication tombstone"
		return &retained, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("read the tombstone of external event %q: %w", candidate.ExternalEventID, err)
	}
	var metadata string
	// Message IDs are unique only within a Session: only the event's own
	// user message, which an admission appends to a Gateway Session,
	// retains it.
	err = tx.QueryRow(ctx, `SELECT message.session_name, message.sort_order, message.metadata_json
		FROM session_messages AS message
		JOIN sessions AS session ON session.namespace = message.namespace AND session.name = message.session_name
		WHERE message.namespace = $1 AND message.message_id = $2 AND message.source_type = 'gateway-event'
			AND message.source_ref = $3 AND session.owner_type = $4
		ORDER BY message.id LIMIT 1`,
		candidate.Namespace, storagev1.GatewayUserMessageID(candidate.ID), candidate.ID, gatewayOwner).Scan(
		&retained.SessionName, &retained.TranscriptOrder, &metadata)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read the user message of gateway event %q: %w", candidate.ID, err)
	}
	stored, err := decodeGatewayMetadata(metadata)
	if err != nil {
		return nil, err
	}
	if stored[gatewayEnvelopeDigestKey] == "" || stored[gatewayEnvelopeDigestKey] != digest {
		return nil, storagev1.ErrDuplicateMismatch
	}
	retained.StateMessage = "event is retained in canonical session history"
	return &retained, nil
}

// AdmitGatewayEvent implements storagev1.GatewayEventStore. A repeated
// admission of an event, by its ID or its Gateway's external event ID,
// returns the stored event when its envelope matches and
// ErrDuplicateMismatch when it does not. An admission that appends the
// event's user message queues the event in its Gateway Session, which it
// creates, unless the Session's queue is full: then the event is
// dead-lettered and its message is not appended.
func (s *Store) AdmitGatewayEvent(
	ctx context.Context, admission storagev1.GatewayEventAdmission,
) (*storagev1.GatewayEvent, bool, error) {
	result, err := writeOperation(ctx, s, "AdmitGatewayEvent", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (resultPair[*storagev1.GatewayEvent, bool], error) {
			event, created, err := admitGatewayEvent(ctx, tx, admission, now)
			return resultPair[*storagev1.GatewayEvent, bool]{First: event, Second: created}, err
		})
	return result.First, result.Second, err
}

// prepareGatewayAdmission validates the admitted event and fills in its
// defaults: its times default to its creation time, which defaults to now,
// the database clock.
func prepareGatewayAdmission(admission storagev1.GatewayEventAdmission, now time.Time) (storagev1.GatewayEvent, error) {
	event := admission.Event
	if err := validateGatewayEvent(&event); err != nil {
		return storagev1.GatewayEvent{}, err
	}
	if event.ExpiresAt.IsZero() {
		return storagev1.GatewayEvent{}, storagev1.ValidationErrorf("gateway event expiresAt is required")
	}
	event.CreatedAt = controlTime(event.CreatedAt, now)
	for _, value := range []*time.Time{&event.UpdatedAt, &event.ReceivedAt, &event.NextAttemptAt} {
		*value = controlTime(*value, event.CreatedAt)
	}
	normalizeGatewayEventTimes(&event)
	if admission.AppendUserMessage {
		event.State = storagev1.GatewayEventQueued
		if event.SessionName == "" || event.TaskName == "" {
			return storagev1.GatewayEvent{}, storagev1.ValidationErrorf("accepted gateway event requires sessionName and taskName")
		}
	} else if event.State == "" {
		event.State = storagev1.GatewayEventRejected
	}
	if !storagev1.IsValidGatewayEventState(event.State) {
		return storagev1.GatewayEvent{}, storagev1.ValidationErrorf("unsupported gateway event state %q", event.State)
	}
	return event, nil
}

// admitGatewayEvent admits an event as the SQLite engine does. The event's
// creation time stands for the time of the admission: it judges tombstones
// and times the Session's update.
func admitGatewayEvent(
	ctx context.Context, tx pgx.Tx, admission storagev1.GatewayEventAdmission, now time.Time,
) (*storagev1.GatewayEvent, bool, error) {
	event, err := prepareGatewayAdmission(admission, now)
	if err != nil {
		return nil, false, err
	}
	now = event.CreatedAt
	if existing, err := readGatewayEvent(ctx, tx, event.Namespace, event.ID); err == nil {
		if !sameGatewayEnvelope(existing, &event) {
			return nil, false, storagev1.ErrDuplicateMismatch
		}
		return existing, false, nil
	} else if !errors.Is(err, storagev1.ErrNotFound) {
		return nil, false, err
	}
	if retained, err := retainedGatewayEvent(ctx, tx, &event, now); err == nil {
		return retained, false, nil
	} else if !errors.Is(err, storagev1.ErrNotFound) {
		return nil, false, err
	}
	if existing, err := readGatewayEventByExternalID(ctx, tx, event.Namespace, event.GatewayUID,
		event.ExternalEventID); err == nil {
		if !sameGatewayEnvelope(existing, &event) {
			return nil, false, storagev1.ErrDuplicateMismatch
		}
		return existing, false, nil
	} else if !errors.Is(err, storagev1.ErrNotFound) {
		return nil, false, err
	}
	appendMessage := admission.AppendUserMessage
	if appendMessage {
		if event.SessionName, err = resolveGatewaySessionName(ctx, tx, &event); err != nil {
			return nil, false, err
		}
	}
	if err := checkGatewayRecordLimit(ctx, tx, &event, admission); err != nil {
		return nil, false, err
	}
	if appendMessage {
		if appendMessage, err = applyGatewayPendingLimit(ctx, tx, &event, admission.PendingLimit); err != nil {
			return nil, false, err
		}
	}
	if appendMessage {
		if event.TranscriptOrder, err = prepareGatewaySession(ctx, tx, &event, now); err != nil {
			return nil, false, err
		}
	}
	stored, err := insertGatewayEvent(ctx, tx, &event)
	if err != nil || stored == nil {
		// stored is nil when another admission stored the event first.
		if err != nil {
			return nil, false, err
		}
		existing, err := readGatewayEventByExternalID(ctx, tx, event.Namespace, event.GatewayUID, event.ExternalEventID)
		if err == nil && !sameGatewayEnvelope(existing, &event) {
			return nil, false, storagev1.ErrDuplicateMismatch
		}
		return existing, false, err
	}
	if appendMessage {
		if err := appendGatewayUserMessage(ctx, tx, stored, now); err != nil {
			return nil, false, err
		}
	}
	return stored, true, nil
}

// resolveGatewaySessionName returns the Session an accepted event is queued
// in. A Session whose cleanup is pending defers the admission with
// ErrGatewaySessionCleanupPending. A Session that this Gateway binding's
// retention cleanup removed continues under a successor name; one that
// another cleanup removed is ErrConflict.
func resolveGatewaySessionName(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent) (string, error) {
	name := event.SessionName
	for {
		pending, err := cleanupIntentExists(ctx, tx, event.Namespace, name)
		if err != nil {
			return "", err
		}
		if pending {
			return "", storagev1.ErrGatewaySessionCleanupPending
		}
		completion, err := readCleanupCompletion(ctx, tx, event.Namespace, name)
		if errors.Is(err, storagev1.ErrNotFound) {
			return name, nil
		}
		if err != nil {
			return "", err
		}
		operationID, operationDigest := gatewaySessionCleanupOperation(event.Namespace, name, completion.SessionUID,
			event.GatewayUID, event.BindingUID)
		if completion.OperationID != operationID || completion.OperationDigest != operationDigest {
			return "", storagev1.ConflictErrorf("session %s/%s was reclaimed by another owner or cleanup operation",
				event.Namespace, name)
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sessions WHERE namespace = $1 AND name = $2)`,
			event.Namespace, name).Scan(&exists); err != nil {
			return "", fmt.Errorf("read session %s/%s: %w", event.Namespace, name, err)
		}
		if exists {
			return "", storagev1.ConflictErrorf("reclaimed Gateway session %s/%s still exists", event.Namespace, name)
		}
		name = gatewaySessionSuccessorName(event.Namespace, event.SessionName, completion.OperationDigest)
	}
}

// gatewaySessionSuccessorName is the name under which a Gateway Session
// continues after its retention cleanup, as Orka names it.
func gatewaySessionSuccessorName(namespace, logicalName, operationDigest string) string {
	encoded, _ := json.Marshal([]string{"orka.gateway.session-continuation.v1", namespace, logicalName, operationDigest})
	digest := sha256.Sum256(encoded)
	return "gateway-" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:]))
}

// checkGatewayRecordLimit refuses with ErrCapacity an admission past its
// Gateway's record limit: of events it accepted when the admission appends
// a message, and of events it rejected when it does not.
func checkGatewayRecordLimit(
	ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, admission storagev1.GatewayEventAdmission,
) error {
	limit, predicate := admission.GatewayRecordLimit, `state <> $3`
	if !admission.AppendUserMessage {
		limit, predicate = admission.RejectedRecordLimit, `state = $3`
	}
	if limit <= 0 {
		return nil
	}
	var stored int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM gateway_events WHERE namespace = $1 AND gateway_uid = $2 AND `+
		predicate, event.Namespace, event.GatewayUID, string(storagev1.GatewayEventRejected)).Scan(&stored); err != nil {
		return fmt.Errorf("count the events of gateway %s/%s: %w", event.Namespace, event.GatewayName, err)
	}
	if stored >= int64(limit) {
		return fmt.Errorf("%w: gateway %s/%s stores %d events, its limit", storagev1.ErrCapacity,
			event.Namespace, event.GatewayName, stored)
	}
	return nil
}

// applyGatewayPendingLimit dead-letters an event whose Session already
// queues limit pending events. It reports whether the event's message is
// still appended.
func applyGatewayPendingLimit(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, limit int) (bool, error) {
	if limit <= 0 {
		return true, nil
	}
	var pending int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM gateway_events
		WHERE namespace = $1 AND session_name = $2 AND state = ANY($3)`,
		event.Namespace, event.SessionName, gatewayPendingStates).Scan(&pending); err != nil {
		return false, fmt.Errorf("count the pending events of session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	if pending < int64(limit) {
		return true, nil
	}
	event.State = storagev1.GatewayEventDeadLettered
	event.StateMessage = "session queue limit exceeded"
	event.TaskName = ""
	return false, nil
}

// prepareGatewaySession creates the event's Gateway Session if it is new,
// locks its row, and returns the transcript order of the event's user
// message. A Session of another type or owner is ErrConflict, and so is the
// name of a deleted native Session, which stays reserved.
func prepareGatewaySession(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, now time.Time) (int64, error) {
	at, err := encodeTime(now)
	if err != nil {
		return 0, err
	}
	if err := ensureNativeSessionNameAvailable(ctx, tx, event.Namespace, event.SessionName); err != nil {
		return 0, err
	}
	ownerRef := event.GatewayUID + "/" + event.BindingUID
	if _, err := tx.Exec(ctx, `INSERT INTO sessions (namespace, name, session_type, owner_type, owner_ref,
			created_at, updated_at)
		VALUES ($1, $2, $3, $3, $4, $5, $5) ON CONFLICT (namespace, name) DO NOTHING`,
		event.Namespace, event.SessionName, gatewayOwner, ownerRef, at); err != nil {
		return 0, fmt.Errorf("create gateway session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	var sessionType, ownerType, storedRef string
	if err := tx.QueryRow(ctx, `SELECT session_type, owner_type, owner_ref FROM sessions
		WHERE namespace = $1 AND name = $2 FOR NO KEY UPDATE`, event.Namespace, event.SessionName).Scan(
		&sessionType, &ownerType, &storedRef); err != nil {
		return 0, fmt.Errorf("lock gateway session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	if sessionType != gatewayOwner || ownerType != gatewayOwner || storedRef != ownerRef {
		return 0, storagev1.ConflictErrorf("session %s/%s is not the Gateway Session of this binding",
			event.Namespace, event.SessionName)
	}
	var order int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(max(sort_order), 0) + 2 FROM session_messages
		WHERE namespace = $1 AND session_name = $2`, event.Namespace, event.SessionName).Scan(&order); err != nil {
		return 0, fmt.Errorf("read the transcript order of session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	return order, nil
}

// insertGatewayEvent stores a new event and returns it as stored, or nil
// when an event with its ID or external event ID is stored already.
func insertGatewayEvent(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent) (*storagev1.GatewayEvent, error) {
	metadata, err := encodeGatewayMetadata(event.Metadata)
	if err != nil {
		return nil, err
	}
	var times [5]string
	for i, value := range []time.Time{event.NextAttemptAt, event.ReceivedAt, event.ExpiresAt, event.CreatedAt,
		event.UpdatedAt} {
		if times[i], err = encodeTime(value); err != nil {
			return nil, err
		}
	}
	var optional [3]*string
	for i, value := range []*time.Time{event.ClaimUntil, event.OccurredAt, event.CompletedAt} {
		if optional[i], err = encodeOptionalTime(value); err != nil {
			return nil, err
		}
	}
	stored, err := scanGatewayEvent(tx.QueryRow(ctx, `INSERT INTO gateway_events (id, namespace, namespace_uid,
			gateway_uid, gateway_generation, gateway_name, binding_name, binding_uid, binding_generation, agent_name,
			agent_uid, external_event_id, protocol_version, event_type, state, state_message, account_id, context_id,
			thread_id, sender_id, sender_display_name, text, reply_target, metadata_json, session_name, task_name,
			task_uid, delivery_id, provider_message_id, trace_parent, trace_state, transcript_order, attempt_count,
			claim_owner, claim_until, next_attempt_at, occurred_at, received_at, expires_at, created_at, updated_at,
			completed_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22,
			$23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42)
		ON CONFLICT DO NOTHING
		RETURNING `+gatewayEventColumns,
		event.ID, event.Namespace, event.NamespaceUID, event.GatewayUID, event.GatewayGeneration, event.GatewayName,
		event.BindingName, event.BindingUID, event.BindingGeneration, event.AgentName, event.AgentUID,
		event.ExternalEventID, event.ProtocolVersion, event.EventType, string(event.State), event.StateMessage,
		event.AccountID, event.ContextID, event.ThreadID, event.SenderID, event.SenderDisplayName, event.Text,
		event.ReplyTarget, metadata, event.SessionName, event.TaskName, event.TaskUID, event.DeliveryID,
		event.ProviderMessageID, event.TraceParent, event.TraceState, event.TranscriptOrder, event.AttemptCount,
		event.ClaimOwner, optional[0], times[0], optional[1], times[1], times[2], times[3], times[4], optional[2]))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store gateway event %s/%s: %w", event.Namespace, event.ID, err)
	}
	return stored, nil
}

// appendGatewayUserMessage appends an accepted event's user message to its
// Session at the event's transcript order. The message keeps the event's
// envelope digest.
func appendGatewayUserMessage(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, now time.Time) error {
	metadata := maps.Clone(event.Metadata)
	if metadata == nil {
		metadata = map[string]string{}
	}
	metadata["gateway"] = event.GatewayName
	metadata["binding"] = event.BindingName
	metadata["externalEventId"] = event.ExternalEventID
	metadata[gatewayAccountIDField] = event.AccountID
	metadata[gatewayContextIDField] = event.ContextID
	metadata["senderId"] = event.SenderID
	metadata[gatewayEnvelopeDigestKey] = storagev1.GatewayEventEnvelopeDigest(event)
	if event.ThreadID != "" {
		metadata["threadId"] = event.ThreadID
	}
	if event.SenderDisplayName != "" {
		metadata["senderDisplayName"] = event.SenderDisplayName
	}
	encoded, err := encodeGatewayMetadata(metadata)
	if err != nil {
		return err
	}
	receivedAt, err := encodeTime(event.ReceivedAt)
	if err != nil {
		return err
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO session_messages (namespace, session_name, message_id, sort_order,
			role, content, source_type, source_ref, metadata_json, created_at)
		VALUES ($1, $2, $3, $4, 'user', $5, 'gateway-event', $6, $7, $8)
		ON CONFLICT (namespace, session_name, message_id) DO NOTHING`,
		event.Namespace, event.SessionName, storagev1.GatewayUserMessageID(event.ID), event.TranscriptOrder, event.Text,
		event.ID, encoded, receivedAt)
	if err != nil {
		return fmt.Errorf("append the user message of gateway event %q: %w", event.ID, err)
	}
	if inserted.RowsAffected() == 0 {
		return storagev1.ConflictErrorf("session %s/%s already holds the user message of gateway event %q",
			event.Namespace, event.SessionName, event.ID)
	}
	return countGatewayMessage(ctx, tx, event.Namespace, event.SessionName, now)
}

// countGatewayMessage counts a message appended to a Gateway Session.
func countGatewayMessage(ctx context.Context, tx pgx.Tx, namespace, name string, now time.Time) error {
	at, err := encodeTime(now)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE sessions SET message_count = message_count + 1, updated_at = $3
		WHERE namespace = $1 AND name = $2`, namespace, name, at); err != nil {
		return fmt.Errorf("count the messages of session %s/%s: %w", namespace, name, err)
	}
	return nil
}

// GetGatewayEvent implements storagev1.GatewayEventStore.
func (s *Store) GetGatewayEvent(ctx context.Context, namespace, id string) (*storagev1.GatewayEvent, error) {
	var event *storagev1.GatewayEvent
	err := s.read(ctx, "GetGatewayEvent", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		event, err = readGatewayEvent(ctx, tx, namespace, id)
		return err
	})
	return event, err
}

// GetGatewayEventDuplicate implements storagev1.GatewayEventStore: the event
// stored for the candidate's external event, or the event a tombstone or
// transcript retains for it at now. A duplicate with another envelope is
// ErrDuplicateMismatch.
func (s *Store) GetGatewayEventDuplicate(
	ctx context.Context, candidate *storagev1.GatewayEvent, now time.Time,
) (*storagev1.GatewayEvent, error) {
	if candidate == nil {
		return nil, storagev1.ValidationErrorf("gateway event is required")
	}
	if err := validateGatewayEvent(candidate); err != nil {
		return nil, err
	}
	normalized := *candidate
	normalizeGatewayEventTimes(&normalized)
	var event *storagev1.GatewayEvent
	err := s.read(ctx, "GetGatewayEventDuplicate", func(ctx context.Context, tx pgx.Tx) error {
		existing, err := readGatewayEventByExternalID(ctx, tx, normalized.Namespace, normalized.GatewayUID,
			normalized.ExternalEventID)
		if err == nil {
			if !sameGatewayEnvelope(existing, &normalized) {
				return storagev1.ErrDuplicateMismatch
			}
			event = existing
			return nil
		}
		if !errors.Is(err, storagev1.ErrNotFound) {
			return err
		}
		event, err = retainedGatewayEvent(ctx, tx, &normalized, now.UTC())
		return err
	})
	return event, err
}

// requireTaskIdentity refuses a Task lookup without its namespace, name and
// UID.
func requireTaskIdentity(namespace, taskName, taskUID string) error {
	if strings.TrimSpace(namespace) == "" || strings.TrimSpace(taskName) == "" || strings.TrimSpace(taskUID) == "" {
		return storagev1.ValidationErrorf("namespace, taskName, and taskUID are required")
	}
	return nil
}

// GetGatewayEventForTask implements storagev1.GatewayEventStore: the latest
// event that created the Task incarnation. It checks the Task data fence
// ctx carries first.
func (s *Store) GetGatewayEventForTask(
	ctx context.Context, namespace, taskName, taskUID string,
) (*storagev1.GatewayEvent, error) {
	if err := requireTaskIdentity(namespace, taskName, taskUID); err != nil {
		return nil, err
	}
	var event *storagev1.GatewayEvent
	err := s.read(ctx, "GetGatewayEventForTask", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		var err error
		event, err = scanGatewayEvent(tx.QueryRow(ctx, `SELECT `+gatewayEventColumns+` FROM gateway_events
			WHERE namespace = $1 AND task_name = $2 AND task_uid = $3
			ORDER BY created_at DESC, id DESC LIMIT 1`, namespace, taskName, taskUID))
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read the gateway event of task %s/%s: %w", namespace, taskName, err)
		}
		return nil
	})
	return event, err
}

// ListGatewayEventsForTasks implements storagev1.GatewayEventStore: for each
// distinct key, in the order of its first appearance, what
// GetGatewayEventForTask returns for it, leaving out the keys without one.
// It reads every key in one query, after checking the Task data fence ctx
// carries.
func (s *Store) ListGatewayEventsForTasks(
	ctx context.Context, keys []storagev1.GatewayTaskKey,
) ([]storagev1.GatewayEvent, error) {
	if err := storagev1.ValidateGatewayTaskKeys(keys); err != nil {
		return nil, err
	}
	var namespaces, names, uids []string
	seen := make(map[storagev1.GatewayTaskKey]struct{}, len(keys))
	for _, key := range keys {
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		namespaces = append(namespaces, key.Namespace)
		names = append(names, key.TaskName)
		uids = append(uids, key.TaskUID)
	}
	events := []storagev1.GatewayEvent{}
	err := s.read(ctx, "ListGatewayEventsForTasks", func(ctx context.Context, tx pgx.Tx) error {
		events = events[:0]
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		if len(namespaces) == 0 {
			return nil
		}
		rows, err := tx.Query(ctx, `SELECT event.* FROM unnest($1::text[], $2::text[], $3::text[])
				WITH ORDINALITY AS task(namespace, task_name, task_uid, position)
			CROSS JOIN LATERAL (SELECT `+gatewayEventColumns+` FROM gateway_events
				WHERE namespace = task.namespace AND task_name = task.task_name AND task_uid = task.task_uid
				ORDER BY created_at DESC, id DESC LIMIT 1) AS event
			ORDER BY task.position`, namespaces, names, uids)
		if err != nil {
			return fmt.Errorf("read the gateway events of %d tasks: %w", len(namespaces), err)
		}
		defer rows.Close()
		for rows.Next() {
			event, err := scanGatewayEvent(rows)
			if err != nil {
				return fmt.Errorf("read the gateway events of %d tasks: %w", len(namespaces), err)
			}
			events = append(events, *event)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("read the gateway events of %d tasks: %w", len(namespaces), err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return events, nil
}

// HasGatewayTaskTombstone implements storagev1.GatewayEventStore.
func (s *Store) HasGatewayTaskTombstone(ctx context.Context, namespace, taskName, taskUID string) (bool, error) {
	if err := requireTaskIdentity(namespace, taskName, taskUID); err != nil {
		return false, err
	}
	var exists bool
	err := s.read(ctx, "HasGatewayTaskTombstone", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM gateway_event_tombstones
			WHERE namespace = $1 AND task_name = $2 AND task_uid = $3)`, namespace, taskName, taskUID).Scan(&exists); err != nil {
			return fmt.Errorf("read the gateway tombstones of task %s/%s: %w", namespace, taskName, err)
		}
		return nil
	})
	return exists, err
}

// boundedGatewayLimit is a listing's page size: 100 by default, at most
// 1,000.
func boundedGatewayLimit(limit int) int {
	if limit <= 0 {
		return 100
	}
	return min(limit, 1000)
}

// compactGatewayStrings drops blank values and, as the SQLite engine does,
// values equal to an earlier one but for case.
func compactGatewayStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		key := strings.ToLower(value)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, value)
	}
	return out
}

// gatewayQuery builds a query with numbered parameters.
type gatewayQuery struct {
	sql  strings.Builder
	args []any
}

// arg adds a parameter and returns its placeholder.
func (q *gatewayQuery) arg(value any) string {
	q.args = append(q.args, value)
	return "$" + strconv.Itoa(len(q.args))
}

// equal adds a condition that column equals value when value is not blank.
func (q *gatewayQuery) equal(column, value string) {
	if strings.TrimSpace(value) != "" {
		q.sql.WriteString(` AND ` + column + ` = ` + q.arg(value))
	}
}

// ListGatewayEvents implements storagev1.GatewayEventStore, with the SQLite
// engine's filters and orders.
func (s *Store) ListGatewayEvents(ctx context.Context, filter storagev1.GatewayEventFilter) ([]storagev1.GatewayEvent, error) {
	q, err := gatewayEventListing(filter)
	if err != nil {
		return nil, err
	}
	var events []storagev1.GatewayEvent
	err = s.read(ctx, "ListGatewayEvents", func(ctx context.Context, tx pgx.Tx) error {
		events = nil
		rows, err := tx.Query(ctx, q.sql.String(), q.args...)
		if err != nil {
			return fmt.Errorf("list gateway events: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			event, err := scanGatewayEvent(rows)
			if err != nil {
				return fmt.Errorf("list gateway events: %w", err)
			}
			events = append(events, *event)
		}
		return rows.Err()
	})
	return events, err
}

func gatewayEventListing(filter storagev1.GatewayEventFilter) (*gatewayQuery, error) {
	q := &gatewayQuery{}
	q.sql.WriteString(`SELECT ` + gatewayEventColumns + ` FROM gateway_events AS listed WHERE true`)
	q.equal("namespace", filter.Namespace)
	q.equal("namespace_uid", filter.NamespaceUID)
	q.equal("gateway_uid", filter.GatewayUID)
	if uids := compactGatewayStrings(filter.GatewayUIDs); len(uids) > 0 {
		q.sql.WriteString(` AND gateway_uid = ANY(` + q.arg(uids) + `)`)
	}
	q.equal("id", filter.ID)
	q.equal("gateway_name", filter.GatewayName)
	q.equal("binding_name", filter.BindingName)
	q.equal("session_name", filter.SessionName)
	q.equal("task_name", filter.TaskName)
	if filter.BeforeCreatedAt != nil && filter.BeforeID != "" {
		before, err := encodeTime(*filter.BeforeCreatedAt)
		if err != nil {
			return nil, err
		}
		// A row comparison bounds the scan of an index in this order, as two
		// conditions joined by OR do not.
		q.sql.WriteString(` AND (created_at, id) < (` + q.arg(before) + `, ` + q.arg(filter.BeforeID) + `)`)
	}
	for _, bound := range []struct {
		column string
		value  *time.Time
	}{{"next_attempt_at", filter.DueBefore}, {"expires_at", filter.ExpiresBefore}} {
		if bound.value == nil {
			continue
		}
		at, err := encodeTime(*bound.value)
		if err != nil {
			return nil, err
		}
		q.sql.WriteString(` AND ` + bound.column + ` <= ` + q.arg(at))
	}
	if len(filter.States) > 0 {
		states := make([]string, 0, len(filter.States))
		for _, state := range filter.States {
			if !storagev1.IsValidGatewayEventState(state) {
				return nil, storagev1.ValidationErrorf("unsupported gateway event state %q", state)
			}
			states = append(states, string(state))
		}
		q.sql.WriteString(` AND state = ANY(` + q.arg(states) + `)`)
	}
	if filter.SessionHeadOnly {
		// The event heads its Session's queue: no earlier event in the
		// Session is pending, or expired without its reply.
		q.sql.WriteString(` AND (listed.session_name = '' OR NOT EXISTS (SELECT 1 FROM gateway_events AS earlier
			WHERE earlier.namespace = listed.namespace AND earlier.session_name = listed.session_name
				AND earlier.transcript_order > 0 AND earlier.transcript_order < listed.transcript_order
				AND (earlier.state = ANY(` + q.arg(gatewayPendingStates) + `)
					OR (earlier.state = ` + q.arg(string(storagev1.GatewayEventExpired)) + ` AND earlier.delivery_id = ''))))`)
	}
	if filter.MissingDelivery {
		q.sql.WriteString(` AND delivery_id = ''`)
	}
	switch {
	case filter.OrderByExpiry:
		q.sql.WriteString(` ORDER BY expires_at, received_at, id`)
	case filter.OrderByNextAttempt:
		q.sql.WriteString(` ORDER BY next_attempt_at, received_at, id`)
	default:
		q.sql.WriteString(` ORDER BY created_at DESC, id DESC`)
	}
	q.sql.WriteString(` LIMIT ` + q.arg(boundedGatewayLimit(filter.Limit)))
	return q, nil
}

// GetGatewayQueueStats implements storagev1.GatewayEventStore: the pending
// events and deliveries of a namespace, or of every namespace when it is
// empty.
func (s *Store) GetGatewayQueueStats(ctx context.Context, namespace string) (storagev1.GatewayQueueStats, error) {
	var stats storagev1.GatewayQueueStats
	err := s.read(ctx, "GetGatewayQueueStats", func(ctx context.Context, tx pgx.Tx) error {
		stats = storagev1.GatewayQueueStats{}
		var oldestEvent, oldestDelivery *string
		if err := tx.QueryRow(ctx, `SELECT count(*), min(received_at) FROM gateway_events
			WHERE ($1 = '' OR namespace = $1) AND state = ANY($2)`, namespace, gatewayPendingStates).Scan(
			&stats.PendingEvents, &oldestEvent); err != nil {
			return fmt.Errorf("count pending gateway events: %w", err)
		}
		if err := tx.QueryRow(ctx, `SELECT count(*), min(next_attempt_at) FROM gateway_deliveries
			WHERE ($1 = '' OR namespace = $1) AND state = ANY($2)`, namespace, []string{
			string(storagev1.GatewayDeliveryPending), string(storagev1.GatewayDeliveryRetryScheduled),
			string(storagev1.GatewayDeliverySending),
		}).Scan(&stats.PendingDeliveries, &oldestDelivery); err != nil {
			return fmt.Errorf("count pending gateway deliveries: %w", err)
		}
		var err error
		if stats.OldestEventReceived, err = decodeOptionalTime(oldestEvent); err != nil {
			return err
		}
		stats.OldestDeliveryDue, err = decodeOptionalTime(oldestDelivery)
		return err
	})
	return stats, err
}
