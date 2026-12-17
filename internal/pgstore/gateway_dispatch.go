package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// claimGatewayEventSQL leases the next due event, in arrival order, whose
// Session is free or held by the event's Task, that heads its Session's
// queue, and whose Session has no other event with a Task in progress. Due
// events are Queued ones that have not expired and Dispatching ones whose
// lease has. The statement names its states rather than binding them, so
// that a cached plan can still prove them against the partial index
// gateway_events_claimable and read the claimable events in arrival order.
var claimGatewayEventSQL = `WITH candidate AS (
		SELECT e.namespace AS candidate_namespace, e.id AS candidate_id
		FROM gateway_events AS e
		JOIN sessions AS s ON s.namespace = e.namespace AND s.name = e.session_name
		WHERE ($1 = '' OR e.namespace = $1) AND e.next_attempt_at <= $2 AND e.session_name <> ''
			AND ((e.state = ` + gatewayQueuedSQL + ` AND e.expires_at > $2)
				OR (e.state = ` + gatewayDispatchingSQL + ` AND (e.claim_until IS NULL OR e.claim_until <= $2)))
			AND (s.active_task = '' OR (s.active_task = e.task_name AND s.active_task_uid = e.task_uid))
			AND NOT EXISTS (SELECT 1 FROM gateway_events AS earlier
				WHERE earlier.namespace = e.namespace AND earlier.session_name = e.session_name
					AND earlier.transcript_order > 0 AND earlier.transcript_order < e.transcript_order
					AND earlier.state IN (` + sqlStringList(gatewayPendingStates) + `))
			AND NOT EXISTS (SELECT 1 FROM gateway_events AS active
				WHERE active.namespace = e.namespace AND active.session_name = e.session_name
					AND active.id <> e.id AND active.state = ` + gatewayTaskCreatedSQL + `)
		ORDER BY e.received_at, e.id LIMIT 1)
	UPDATE gateway_events SET state = ` + gatewayDispatchingSQL + `, claim_owner = $3, claim_until = $4,
		attempt_count = attempt_count + 1, updated_at = $2
	FROM candidate WHERE namespace = candidate.candidate_namespace AND id = candidate.candidate_id
	RETURNING ` + gatewayEventColumns

// The states a claim names, as SQL string literals.
const (
	gatewayQueuedSQL      = `'` + string(storagev1.GatewayEventQueued) + `'`
	gatewayDispatchingSQL = `'` + string(storagev1.GatewayEventDispatching) + `'`
	gatewayTaskCreatedSQL = `'` + string(storagev1.GatewayEventTaskCreated) + `'`
)

// sqlStringList is values as a comma-separated list of SQL string literals.
func sqlStringList(values []string) string {
	literals := make([]string, len(values))
	for i, value := range values {
		literals[i] = `'` + strings.ReplaceAll(value, `'`, `''`) + `'`
	}
	return strings.Join(literals, ", ")
}

// requireClaim refuses a claim or renewal without an owner and a positive
// lease.
func requireClaim(owner string, lease time.Duration) error {
	if strings.TrimSpace(owner) == "" || lease <= 0 {
		return storagev1.ValidationErrorf("claim owner and positive lease are required")
	}
	return nil
}

// ClaimNextGatewayEvent implements storagev1.GatewayEventStore: it leases
// the next due event of namespace, or of every namespace when it is empty,
// to owner until now plus lease, and locks the event's Session for its
// Task. A zero now is the database clock. With no due event it returns
// ErrNotFound.
func (s *Store) ClaimNextGatewayEvent(
	ctx context.Context, namespace, owner string, now time.Time, lease time.Duration,
) (*storagev1.GatewayEvent, error) {
	return writeOperation(ctx, s, "ClaimNextGatewayEvent", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (*storagev1.GatewayEvent, error) {
			if err := requireClaim(owner, lease); err != nil {
				return nil, err
			}
			claimedAt := controlTime(now, dbNow)
			at, err := encodeTime(claimedAt)
			if err != nil {
				return nil, err
			}
			until, err := encodeTime(claimedAt.Add(lease))
			if err != nil {
				return nil, err
			}
			event, err := scanGatewayEvent(tx.QueryRow(ctx, claimGatewayEventSQL, namespace, at, owner, until))
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, storagev1.ErrNotFound
			}
			if err != nil {
				return nil, fmt.Errorf("claim a gateway event: %w", err)
			}
			locked, err := tx.Exec(ctx, `UPDATE sessions SET active_task = $3, active_task_uid = $4, updated_at = $5
				WHERE namespace = $1 AND name = $2
					AND (active_task = '' OR (active_task = $3 AND active_task_uid = $4))`,
				event.Namespace, event.SessionName, event.TaskName, event.TaskUID, at)
			if err != nil {
				return nil, fmt.Errorf("lock session %s/%s: %w", event.Namespace, event.SessionName, err)
			}
			if locked.RowsAffected() == 0 {
				return nil, storagev1.ErrNotFound
			}
			return event, nil
		})
}

// RenewGatewayEventClaim implements storagev1.GatewayEventStore: owner's
// unexpired lease of an unexpired event runs until now plus lease. A zero
// now is the database clock.
func (s *Store) RenewGatewayEventClaim(
	ctx context.Context, namespace, id, owner string, now time.Time, lease time.Duration,
) (*storagev1.GatewayEvent, error) {
	return writeOperation(ctx, s, "RenewGatewayEventClaim", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (*storagev1.GatewayEvent, error) {
			if err := requireClaim(owner, lease); err != nil {
				return nil, err
			}
			renewedAt := controlTime(now, dbNow)
			at, err := encodeTime(renewedAt)
			if err != nil {
				return nil, err
			}
			until, err := encodeTime(renewedAt.Add(lease))
			if err != nil {
				return nil, err
			}
			event, err := scanGatewayEvent(tx.QueryRow(ctx, `UPDATE gateway_events SET claim_until = $5, updated_at = $4
				WHERE namespace = $1 AND id = $2 AND state = $6 AND claim_owner = $3 AND claim_until > $4 AND expires_at > $4
				RETURNING `+gatewayEventColumns,
				namespace, id, owner, at, until, string(storagev1.GatewayEventDispatching)))
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, storagev1.ConflictErrorf("gateway event %s/%s is not leased to %q", namespace, id, owner)
			}
			if err != nil {
				return nil, fmt.Errorf("renew the claim of gateway event %s/%s: %w", namespace, id, err)
			}
			return event, nil
		})
}

// FreezeGatewayEventTaskRuntimeAllowedTools implements
// storagev1.GatewayEventStore: while owner's lease of the event holds at
// now, it records the tools the event's Task may use. The first policy
// frozen wins; freezing it again is accepted. A nil list allows no tools.
// The lease is judged only at the time the request carries.
func (s *Store) FreezeGatewayEventTaskRuntimeAllowedTools(
	ctx context.Context, namespace, id, owner string, allowedTools []string, now time.Time,
) (*storagev1.GatewayEvent, error) {
	return writeOperation(ctx, s, "FreezeGatewayEventTaskRuntimeAllowedTools", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (*storagev1.GatewayEvent, error) {
			if strings.TrimSpace(owner) == "" {
				return nil, storagev1.ValidationErrorf("claim owner is required")
			}
			if now.IsZero() {
				return nil, storagev1.ValidationErrorf("the request time is required to check the claim")
			}
			tools := allowedTools
			if tools == nil {
				tools = []string{}
			}
			encoded, err := json.Marshal(tools)
			if err != nil {
				return nil, fmt.Errorf("encode the Gateway Task's allowed tools: %w", err)
			}
			at, err := encodeTime(now)
			if err != nil {
				return nil, err
			}
			event, err := scanGatewayEvent(tx.QueryRow(ctx, `UPDATE gateway_events
				SET task_runtime_allowed_tools_json = $5, updated_at = $4
				WHERE namespace = $1 AND id = $2 AND state = $6 AND claim_owner = $3 AND claim_until > $4 AND expires_at > $4
					AND (task_runtime_allowed_tools_json IS NULL OR task_runtime_allowed_tools_json = $5)
				RETURNING `+gatewayEventColumns,
				namespace, id, owner, at, string(encoded), string(storagev1.GatewayEventDispatching)))
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, storagev1.ConflictErrorf("gateway event %s/%s is not leased to %q or has another tool policy",
					namespace, id, owner)
			}
			if err != nil {
				return nil, fmt.Errorf("freeze the tool policy of gateway event %s/%s: %w", namespace, id, err)
			}
			if !event.TaskPolicyFrozen || !slices.Equal(event.TaskAllowedTools, tools) {
				return nil, storagev1.ConflictErrorf("gateway event %s/%s froze another tool policy", namespace, id)
			}
			return event, nil
		})
}

// MarkGatewayEventTaskCreated implements storagev1.GatewayEventStore: the
// lease owner links the event to the Task incarnation it created, which
// then holds the event's Session lock. Marking the same incarnation again is
// accepted. A zero now is the database clock.
func (s *Store) MarkGatewayEventTaskCreated(
	ctx context.Context, namespace, id, taskName, taskUID, owner string, now time.Time,
) error {
	_, err := writeOperation(ctx, s, "MarkGatewayEventTaskCreated", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (noResult, error) {
			if strings.TrimSpace(taskName) == "" || strings.TrimSpace(taskUID) == "" || strings.TrimSpace(owner) == "" {
				return noResult{}, storagev1.ValidationErrorf("taskName, taskUID, and owner are required")
			}
			at, err := encodeTime(controlTime(now, dbNow))
			if err != nil {
				return noResult{}, err
			}
			event, err := readGatewayEvent(ctx, tx, namespace, id)
			if err != nil {
				return noResult{}, err
			}
			if event.TaskName == "" || event.TaskName != taskName {
				return noResult{}, storagev1.ConflictErrorf("gateway event %s/%s is not for task %q", namespace, id, taskName)
			}
			if event.State == storagev1.GatewayEventTaskCreated {
				if event.TaskUID != taskUID {
					return noResult{}, storagev1.ConflictErrorf("gateway event %s/%s created another incarnation of task %q",
						namespace, id, taskName)
				}
				return noResult{}, nil
			}
			if event.State != storagev1.GatewayEventDispatching || event.ClaimOwner != owner {
				return noResult{}, storagev1.ConflictErrorf("gateway event %s/%s is not leased to %q", namespace, id, owner)
			}
			var activeTask, activeTaskUID string
			err = tx.QueryRow(ctx, `SELECT active_task, active_task_uid FROM sessions
				WHERE namespace = $1 AND name = $2 FOR NO KEY UPDATE`, namespace, event.SessionName).Scan(
				&activeTask, &activeTaskUID)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return noResult{}, fmt.Errorf("lock session %s/%s: %w", namespace, event.SessionName, err)
			}
			if err != nil || activeTask != taskName || (activeTaskUID != "" && activeTaskUID != taskUID) {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s is not locked for task %q",
					namespace, event.SessionName, taskName)
			}
			marked, err := tx.Exec(ctx, `UPDATE gateway_events SET state = $6, task_uid = $4, claim_owner = '',
					claim_until = NULL, state_message = '', updated_at = $5
				WHERE namespace = $1 AND id = $2 AND state = $7 AND claim_owner = $3 AND task_name = $8`,
				namespace, id, owner, taskUID, at, string(storagev1.GatewayEventTaskCreated),
				string(storagev1.GatewayEventDispatching), taskName)
			if err != nil {
				return noResult{}, fmt.Errorf("mark the task of gateway event %s/%s: %w", namespace, id, err)
			}
			if marked.RowsAffected() == 0 {
				return noResult{}, storagev1.ConflictErrorf("gateway event %s/%s is not leased to %q", namespace, id, owner)
			}
			locked, err := tx.Exec(ctx, `UPDATE sessions SET active_task_uid = $4, updated_at = $5
				WHERE namespace = $1 AND name = $2 AND active_task = $3 AND (active_task_uid = '' OR active_task_uid = $4)`,
				namespace, event.SessionName, taskName, taskUID, at)
			if err != nil {
				return noResult{}, fmt.Errorf("lock session %s/%s: %w", namespace, event.SessionName, err)
			}
			if locked.RowsAffected() == 0 {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s is not locked for task %q",
					namespace, event.SessionName, taskName)
			}
			return noResult{}, nil
		})
	return err
}

// releaseGatewaySessionLock releases the event's Session lock if the
// event's Task holds it.
func releaseGatewaySessionLock(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, at string) error {
	if event.SessionName == "" || event.TaskName == "" {
		return nil
	}
	if _, err := tx.Exec(ctx, `UPDATE sessions SET active_task = '', active_task_uid = '', active_task_expires_at = NULL,
			updated_at = $5
		WHERE namespace = $1 AND name = $2 AND active_task = $3 AND active_task_uid = $4`,
		event.Namespace, event.SessionName, event.TaskName, event.TaskUID, at); err != nil {
		return fmt.Errorf("unlock session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	return nil
}

// RetryGatewayEvent implements storagev1.GatewayEventStore: the lease owner
// queues the event again at nextAttemptAt and releases its Session lock. A
// zero nextAttemptAt is the database clock, which also times the update.
func (s *Store) RetryGatewayEvent(ctx context.Context, namespace, id, owner, reason string, nextAttemptAt time.Time) error {
	_, err := writeOperation(ctx, s, "RetryGatewayEvent", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			at, err := encodeTime(now)
			if err != nil {
				return noResult{}, err
			}
			next, err := encodeTime(controlTime(nextAttemptAt, now))
			if err != nil {
				return noResult{}, err
			}
			event, err := readGatewayEvent(ctx, tx, namespace, id)
			if err != nil {
				return noResult{}, err
			}
			retried, err := tx.Exec(ctx, `UPDATE gateway_events SET state = $7, state_message = $4, next_attempt_at = $5,
					claim_owner = '', claim_until = NULL, updated_at = $6
				WHERE namespace = $1 AND id = $2 AND state = $8 AND claim_owner = $3`,
				namespace, id, owner, reason, next, at, string(storagev1.GatewayEventQueued),
				string(storagev1.GatewayEventDispatching))
			if err != nil {
				return noResult{}, fmt.Errorf("retry gateway event %s/%s: %w", namespace, id, err)
			}
			if retried.RowsAffected() == 0 {
				return noResult{}, storagev1.ConflictErrorf("gateway event %s/%s is not leased to %q", namespace, id, owner)
			}
			return noResult{}, releaseGatewaySessionLock(ctx, tx, event, at)
		})
	return err
}

// DeferGatewayEventProjection implements storagev1.GatewayEventStore: the
// terminal projection of an event whose Task was created waits until
// nextAttemptAt. A zero nextAttemptAt is the database clock, which also
// times the update.
func (s *Store) DeferGatewayEventProjection(ctx context.Context, namespace, id string, nextAttemptAt time.Time) error {
	_, err := writeOperation(ctx, s, "DeferGatewayEventProjection", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			at, err := encodeTime(now)
			if err != nil {
				return noResult{}, err
			}
			next, err := encodeTime(controlTime(nextAttemptAt, now))
			if err != nil {
				return noResult{}, err
			}
			deferred, err := tx.Exec(ctx, `UPDATE gateway_events SET next_attempt_at = $3, updated_at = $4
				WHERE namespace = $1 AND id = $2 AND state = $5`,
				namespace, id, next, at, string(storagev1.GatewayEventTaskCreated))
			if err != nil {
				return noResult{}, fmt.Errorf("defer gateway event %s/%s: %w", namespace, id, err)
			}
			if deferred.RowsAffected() == 0 {
				return noResult{}, storagev1.ConflictErrorf("gateway event %s/%s has no Task to project", namespace, id)
			}
			return noResult{}, nil
		})
	return err
}

// ExpireGatewayEvent implements storagev1.GatewayEventStore. A zero now is
// the database clock.
func (s *Store) ExpireGatewayEvent(ctx context.Context, namespace, id, owner, reason string, now time.Time) error {
	_, err := writeOperation(ctx, s, "ExpireGatewayEvent", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (noResult, error) {
			event, err := readGatewayEvent(ctx, tx, namespace, id)
			if err != nil {
				return noResult{}, err
			}
			return noResult{}, expireGatewayEvent(ctx, tx, event, owner, reason, controlTime(now, dbNow))
		})
	return err
}

// expireGatewayEvent expires a pending event at now: one that is
// Dispatching only by its lease owner. An event with a user message in its
// Session gets the reason as its error reply, and the event's Task releases
// the Session lock.
func expireGatewayEvent(
	ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, owner, reason string, now time.Time,
) error {
	switch event.State {
	case storagev1.GatewayEventAccepted, storagev1.GatewayEventQueued, storagev1.GatewayEventTaskCreated:
	case storagev1.GatewayEventDispatching:
		if owner == "" || event.ClaimOwner != owner {
			return storagev1.ConflictErrorf("gateway event %s/%s is leased to another owner", event.Namespace, event.ID)
		}
	default:
		return storagev1.ConflictErrorf("gateway event %s/%s is %s", event.Namespace, event.ID, event.State)
	}
	at, err := encodeTime(now)
	if err != nil {
		return err
	}
	if event.SessionName != "" && event.TranscriptOrder > 0 {
		metadata, err := encodeGatewayMetadata(map[string]string{
			"gateway": event.GatewayName, "binding": event.BindingName, gatewayEventIDField: event.ID,
		})
		if err != nil {
			return err
		}
		inserted, err := tx.Exec(ctx, `INSERT INTO session_messages (namespace, session_name, message_id, sort_order,
				role, content, source_type, source_ref, metadata_json, created_at)
			VALUES ($1, $2, $3, $4, 'assistant', $5, 'gateway-event', $6, $7, $8)
			ON CONFLICT (namespace, session_name, message_id) DO NOTHING`,
			event.Namespace, event.SessionName, storagev1.GatewayErrorMessageID(event.ID), event.TranscriptOrder+1,
			reason, event.ID, metadata, at)
		if err != nil {
			return fmt.Errorf("append the expiry of gateway event %q: %w", event.ID, err)
		}
		if inserted.RowsAffected() > 0 {
			if err := countGatewayMessage(ctx, tx, event.Namespace, event.SessionName, now); err != nil {
				return err
			}
		}
	}
	expired, err := tx.Exec(ctx, `UPDATE gateway_events SET state = $3, state_message = $4, completed_at = $5,
			claim_owner = '', claim_until = NULL, updated_at = $5
		WHERE namespace = $1 AND id = $2`,
		event.Namespace, event.ID, string(storagev1.GatewayEventExpired), reason, at)
	if err != nil {
		return fmt.Errorf("expire gateway event %s/%s: %w", event.Namespace, event.ID, err)
	}
	if expired.RowsAffected() == 0 {
		return storagev1.ConflictErrorf("gateway event %s/%s is gone", event.Namespace, event.ID)
	}
	return releaseGatewaySessionLock(ctx, tx, event, at)
}

// ExpireGatewayEventWithDelivery implements storagev1.GatewayEventStore: it
// expires the event and creates its error delivery. For an event already
// expired it creates the delivery if the event has none, or links the one it
// has.
func (s *Store) ExpireGatewayEventWithDelivery(
	ctx context.Context, projection storagev1.GatewayExpiryProjection,
) (*storagev1.GatewayDelivery, bool, error) {
	result, err := writeOperation(ctx, s, "ExpireGatewayEventWithDelivery", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (resultPair[*storagev1.GatewayDelivery, bool], error) {
			delivery, created, err := expireGatewayEventWithDelivery(ctx, tx, projection, now)
			return resultPair[*storagev1.GatewayDelivery, bool]{First: delivery, Second: created}, err
		})
	return result.First, result.Second, err
}

func expireGatewayEventWithDelivery(
	ctx context.Context, tx pgx.Tx, projection storagev1.GatewayExpiryProjection, now time.Time,
) (*storagev1.GatewayDelivery, bool, error) {
	if projection.EventID == "" || projection.Delivery.EventID != projection.EventID {
		return nil, false, storagev1.ValidationErrorf("event ID and delivery event ID must match")
	}
	delivery := projection.Delivery
	if err := prepareGatewayDelivery(&delivery, now); err != nil {
		return nil, false, err
	}
	if projection.CompletedAt.IsZero() {
		return nil, false, storagev1.ValidationErrorf("completion time is required")
	}
	event, err := readGatewayEvent(ctx, tx, delivery.Namespace, projection.EventID)
	if err != nil {
		return nil, false, err
	}
	if event.State != storagev1.GatewayEventExpired {
		if err := expireGatewayEvent(ctx, tx, event, projection.Owner, projection.Reason, projection.CompletedAt.UTC()); err != nil {
			return nil, false, err
		}
		return createGatewayDelivery(ctx, tx, &delivery)
	}
	existing, err := readGatewayDeliveryForEvent(ctx, tx, event.Namespace, event.ID)
	if errors.Is(err, storagev1.ErrNotFound) {
		return createGatewayDelivery(ctx, tx, &delivery)
	}
	if err != nil {
		return nil, false, err
	}
	if existing.ID != delivery.ID || existing.IdempotencyID != delivery.IdempotencyID ||
		existing.EventID != delivery.EventID || existing.Namespace != delivery.Namespace {
		return nil, false, storagev1.ErrDuplicateMismatch
	}
	at, err := encodeTime(projection.CompletedAt)
	if err != nil {
		return nil, false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE gateway_events SET delivery_id = $3, updated_at = $4
		WHERE namespace = $1 AND id = $2 AND delivery_id = ''`, event.Namespace, event.ID, existing.ID, at); err != nil {
		return nil, false, fmt.Errorf("link gateway event %s/%s to its delivery: %w", event.Namespace, event.ID, err)
	}
	return existing, false, nil
}

// MarkExpiredGatewayEventDeadLettered implements
// storagev1.GatewayEventStore: an expired event without a delivery is
// dead-lettered. A zero now is the database clock.
func (s *Store) MarkExpiredGatewayEventDeadLettered(
	ctx context.Context, namespace, id, reason string, now time.Time,
) error {
	_, err := writeOperation(ctx, s, "MarkExpiredGatewayEventDeadLettered", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (noResult, error) {
			at, err := encodeTime(controlTime(now, dbNow))
			if err != nil {
				return noResult{}, err
			}
			marked, err := tx.Exec(ctx, `UPDATE gateway_events SET state = $5, state_message = $3, updated_at = $4
				WHERE namespace = $1 AND id = $2 AND state = $6 AND delivery_id = ''`,
				namespace, id, reason, at, string(storagev1.GatewayEventDeadLettered),
				string(storagev1.GatewayEventExpired))
			if err != nil {
				return noResult{}, fmt.Errorf("dead-letter gateway event %s/%s: %w", namespace, id, err)
			}
			if marked.RowsAffected() == 0 {
				return noResult{}, storagev1.ConflictErrorf("gateway event %s/%s is not expired without a delivery",
					namespace, id)
			}
			return noResult{}, nil
		})
	return err
}

// ProjectGatewayTerminal implements storagev1.GatewayEventStore: it appends
// the event Task's reply to the event's Session after its user message,
// creates the reply's delivery, completes the event and releases the
// Session lock. Projecting a completed event again returns its delivery.
func (s *Store) ProjectGatewayTerminal(
	ctx context.Context, projection storagev1.GatewayTerminalProjection,
) (*storagev1.GatewayDelivery, bool, error) {
	result, err := writeOperation(ctx, s, "ProjectGatewayTerminal", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (resultPair[*storagev1.GatewayDelivery, bool], error) {
			delivery, created, err := projectGatewayTerminal(ctx, tx, projection, now)
			return resultPair[*storagev1.GatewayDelivery, bool]{First: delivery, Second: created}, err
		})
	return result.First, result.Second, err
}

func projectGatewayTerminal(
	ctx context.Context, tx pgx.Tx, projection storagev1.GatewayTerminalProjection, now time.Time,
) (*storagev1.GatewayDelivery, bool, error) {
	if projection.EventID == "" || projection.Message.ID == "" {
		return nil, false, storagev1.ValidationErrorf("event ID and stable message ID are required")
	}
	delivery := projection.Delivery
	if err := prepareGatewayDelivery(&delivery, now); err != nil {
		return nil, false, err
	}
	event, err := readGatewayEvent(ctx, tx, delivery.Namespace, projection.EventID)
	if err != nil {
		return nil, false, err
	}
	if err := validateGatewayTerminalProjection(event, &projection, &delivery); err != nil {
		return nil, false, err
	}
	if event.State == storagev1.GatewayEventCompleted {
		stored, err := readGatewayDeliveryForEvent(ctx, tx, event.Namespace, event.ID)
		return stored, false, err
	}
	if event.State != storagev1.GatewayEventTaskCreated {
		return nil, false, storagev1.ConflictErrorf("gateway event %s/%s is %s", event.Namespace, event.ID, event.State)
	}
	completedAt := controlTime(projection.CompletedAt, now)
	message := projection.Message
	message.Timestamp = controlTime(message.Timestamp, completedAt)
	encoded, err := encodeSessionMessage(message, completedAt)
	if err != nil {
		return nil, false, err
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO session_messages (namespace, session_name, message_id, sort_order, role,
			content, name, source_type, source_ref, metadata_json, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (namespace, session_name, message_id) DO NOTHING`,
		event.Namespace, event.SessionName, encoded.id, event.TranscriptOrder+1, message.Role, message.Content,
		encoded.name, message.SourceType, message.SourceRef, encoded.metadata, encoded.createdAt)
	if err != nil {
		return nil, false, fmt.Errorf("append the reply of gateway event %q: %w", event.ID, err)
	}
	if inserted.RowsAffected() > 0 {
		if err := countGatewayMessage(ctx, tx, event.Namespace, event.SessionName, completedAt); err != nil {
			return nil, false, err
		}
	}
	stored, created, err := createGatewayDelivery(ctx, tx, &delivery)
	if err != nil {
		return nil, false, err
	}
	at, err := encodeTime(completedAt)
	if err != nil {
		return nil, false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE gateway_events SET state = $3, state_message = '', delivery_id = $4,
			completed_at = $5, claim_owner = '', claim_until = NULL, updated_at = $5
		WHERE namespace = $1 AND id = $2`,
		event.Namespace, event.ID, string(storagev1.GatewayEventCompleted), stored.ID, at); err != nil {
		return nil, false, fmt.Errorf("complete gateway event %s/%s: %w", event.Namespace, event.ID, err)
	}
	if err := releaseGatewaySessionLock(ctx, tx, event, at); err != nil {
		return nil, false, err
	}
	return stored, created, nil
}

// validateGatewayTerminalProjection checks that a terminal projection
// replies to the event as it was admitted, with a Pending delivery whose
// text is the reply's.
func validateGatewayTerminalProjection(
	event *storagev1.GatewayEvent, projection *storagev1.GatewayTerminalProjection, delivery *storagev1.GatewayDelivery,
) error {
	for _, field := range []struct {
		name    string
		matched bool
	}{
		{gatewayEventIDField, projection.EventID == event.ID && delivery.EventID == event.ID},
		{gatewayNamespaceField, delivery.Namespace == event.Namespace},
		{gatewayNamespaceUIDField, delivery.NamespaceUID == event.NamespaceUID},
		{gatewayUIDField, delivery.GatewayUID == event.GatewayUID},
		{"gatewayGeneration", delivery.GatewayGeneration == event.GatewayGeneration},
		{gatewayNameField, delivery.GatewayName == event.GatewayName},
		{"bindingName", delivery.BindingName == event.BindingName},
		{"taskName", event.TaskName != "" && delivery.TaskName == event.TaskName},
		{"sessionName", delivery.SessionName == event.SessionName},
		{gatewayAccountIDField, delivery.AccountID == event.AccountID},
		{gatewayContextIDField, delivery.ContextID == event.ContextID},
		{"threadId", delivery.ThreadID == event.ThreadID},
	} {
		if !field.matched {
			return storagev1.ValidationErrorf("gateway terminal projection %s does not match admitted event", field.name)
		}
	}
	replyTarget := strings.TrimSpace(event.ReplyTarget)
	if replyTarget == "" {
		replyTarget = event.ContextID
	}
	if delivery.ReplyTarget != replyTarget {
		return storagev1.ValidationErrorf("gateway terminal projection replyTarget does not match admitted event")
	}
	if delivery.State != storagev1.GatewayDeliveryPending {
		return storagev1.ValidationErrorf("gateway terminal projection delivery must be Pending")
	}
	messageID := storagev1.GatewayErrorMessageID(event.ID)
	if delivery.Kind == gatewayDeliveryFinal {
		messageID = storagev1.GatewayAssistantMessageID(event.ID)
	}
	message := projection.Message
	if message.ID != messageID || message.Role != "assistant" || message.Content != delivery.Text {
		return storagev1.ValidationErrorf("gateway terminal projection message identity does not match admitted event")
	}
	if message.SourceType != "" && message.SourceType != "gateway-task" {
		return storagev1.ValidationErrorf("gateway terminal projection message sourceType does not match admitted event")
	}
	if message.SourceRef != "" && message.SourceRef != event.TaskName {
		return storagev1.ValidationErrorf("gateway terminal projection message sourceRef does not match admitted event")
	}
	return nil
}

const gatewayDeliveryColumns = `id, idempotency_id, namespace, namespace_uid, gateway_uid, gateway_generation,
	gateway_name, binding_name, event_id, task_name, session_name, kind, state, account_id, context_id, thread_id,
	reply_target, text, metadata_json, attempt_count, max_attempts, manual_retry_count, next_attempt_at, expires_at,
	provider_message_id, trace_parent, trace_state, last_error, claim_owner, claim_until, created_at, updated_at,
	delivered_at`

// scanGatewayDelivery scans a row of gatewayDeliveryColumns.
func scanGatewayDelivery(row pgx.Row) (*storagev1.GatewayDelivery, error) {
	var delivery storagev1.GatewayDelivery
	var state, metadata, nextAttemptAt, expiresAt, createdAt, updatedAt string
	var claimUntil, deliveredAt *string
	if err := row.Scan(&delivery.ID, &delivery.IdempotencyID, &delivery.Namespace, &delivery.NamespaceUID,
		&delivery.GatewayUID, &delivery.GatewayGeneration, &delivery.GatewayName, &delivery.BindingName,
		&delivery.EventID, &delivery.TaskName, &delivery.SessionName, &delivery.Kind, &state, &delivery.AccountID,
		&delivery.ContextID, &delivery.ThreadID, &delivery.ReplyTarget, &delivery.Text, &metadata,
		&delivery.AttemptCount, &delivery.MaxAttempts, &delivery.ManualRetryCount, &nextAttemptAt, &expiresAt,
		&delivery.ProviderMessageID, &delivery.TraceParent, &delivery.TraceState, &delivery.LastError,
		&delivery.ClaimOwner, &claimUntil, &createdAt, &updatedAt, &deliveredAt); err != nil {
		return nil, err
	}
	delivery.State = storagev1.GatewayDeliveryState(state)
	var err error
	if delivery.Metadata, err = decodeGatewayMetadata(metadata); err != nil {
		return nil, err
	}
	for _, field := range []struct {
		encoded string
		decoded *time.Time
	}{
		{nextAttemptAt, &delivery.NextAttemptAt}, {expiresAt, &delivery.ExpiresAt},
		{createdAt, &delivery.CreatedAt}, {updatedAt, &delivery.UpdatedAt},
	} {
		if *field.decoded, err = decodeTime(field.encoded); err != nil {
			return nil, err
		}
	}
	if delivery.ClaimUntil, err = decodeOptionalTime(claimUntil); err != nil {
		return nil, err
	}
	if delivery.DeliveredAt, err = decodeOptionalTime(deliveredAt); err != nil {
		return nil, err
	}
	return &delivery, nil
}

// readGatewayDeliveryWhere reads the first delivery that condition, over
// args from $1, selects, or ErrNotFound.
func readGatewayDeliveryWhere(ctx context.Context, tx pgx.Tx, condition string, args ...any) (*storagev1.GatewayDelivery, error) {
	delivery, err := scanGatewayDelivery(tx.QueryRow(ctx, `SELECT `+gatewayDeliveryColumns+` FROM gateway_deliveries
		WHERE `+condition, args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read gateway delivery: %w", err)
	}
	return delivery, nil
}

// readGatewayDeliveryForEvent reads an event's first final or error
// delivery, or ErrNotFound.
func readGatewayDeliveryForEvent(ctx context.Context, tx pgx.Tx, namespace, eventID string) (*storagev1.GatewayDelivery, error) {
	return readGatewayDeliveryWhere(ctx, tx, `namespace = $1 AND event_id = $2 AND kind = ANY($3)
		ORDER BY created_at, id LIMIT 1`, namespace, eventID, []string{gatewayDeliveryFinal, gatewayDeliveryError})
}

// prepareGatewayDelivery validates a final or error delivery and fills in
// its defaults: it is Pending with ten attempts, and its times default to
// its creation time, which defaults to now, the database clock.
func prepareGatewayDelivery(delivery *storagev1.GatewayDelivery, now time.Time) error {
	for _, field := range []namedValue{
		{"id", delivery.ID}, {"idempotencyId", delivery.IdempotencyID}, {gatewayNamespaceField, delivery.Namespace},
		{gatewayNamespaceUIDField, delivery.NamespaceUID}, {gatewayUIDField, delivery.GatewayUID},
		{gatewayNameField, delivery.GatewayName}, {gatewayEventIDField, delivery.EventID}, {"kind", delivery.Kind},
		{gatewayAccountIDField, delivery.AccountID}, {gatewayContextIDField, delivery.ContextID}, {"replyTarget", delivery.ReplyTarget},
		{"text", delivery.Text},
	} {
		if strings.TrimSpace(field.value) == "" {
			return storagev1.ValidationErrorf("gateway delivery %s is required", field.name)
		}
	}
	if delivery.GatewayGeneration <= 0 {
		return storagev1.ValidationErrorf("gateway delivery gatewayGeneration must be positive")
	}
	if delivery.State == "" {
		delivery.State = storagev1.GatewayDeliveryPending
	}
	if !storagev1.IsValidGatewayDeliveryState(delivery.State) {
		return storagev1.ValidationErrorf("unsupported gateway delivery state %q", delivery.State)
	}
	if delivery.Kind != gatewayDeliveryFinal && delivery.Kind != gatewayDeliveryError {
		return storagev1.ValidationErrorf("unsupported gateway delivery kind %q", delivery.Kind)
	}
	if delivery.MaxAttempts <= 0 {
		delivery.MaxAttempts = 10
	}
	if delivery.ExpiresAt.IsZero() {
		return storagev1.ValidationErrorf("gateway delivery expiresAt is required")
	}
	if err := validateGatewayMetadata(delivery.Metadata); err != nil {
		return err
	}
	delivery.CreatedAt = controlTime(delivery.CreatedAt, now)
	delivery.UpdatedAt = controlTime(delivery.UpdatedAt, delivery.CreatedAt)
	delivery.NextAttemptAt = controlTime(delivery.NextAttemptAt, delivery.CreatedAt)
	delivery.ExpiresAt = delivery.ExpiresAt.UTC()
	for _, value := range []**time.Time{&delivery.ClaimUntil, &delivery.DeliveredAt} {
		if *value == nil || (*value).IsZero() {
			*value = nil
			continue
		}
		utc := (*value).UTC()
		*value = &utc
	}
	return nil
}

// sameGatewayDeliveryOperation reports whether two deliveries are the same
// request, as the SQLite engine compares them.
func sameGatewayDeliveryOperation(left, right *storagev1.GatewayDelivery) bool {
	return left.ID == right.ID && left.IdempotencyID == right.IdempotencyID &&
		left.Namespace == right.Namespace && left.NamespaceUID == right.NamespaceUID &&
		left.GatewayUID == right.GatewayUID && left.GatewayGeneration == right.GatewayGeneration &&
		left.GatewayName == right.GatewayName && left.BindingName == right.BindingName &&
		left.EventID == right.EventID && left.TaskName == right.TaskName && left.SessionName == right.SessionName &&
		left.Kind == right.Kind && left.AccountID == right.AccountID && left.ContextID == right.ContextID &&
		left.ThreadID == right.ThreadID && left.ReplyTarget == right.ReplyTarget && left.Text == right.Text &&
		maps.Equal(left.Metadata, right.Metadata) && left.MaxAttempts == right.MaxAttempts &&
		left.ExpiresAt.Equal(right.ExpiresAt) && left.TraceParent == right.TraceParent && left.TraceState == right.TraceState
}

// createGatewayDelivery stores a prepared delivery and links its event to
// it. A delivery stored under its ID or idempotency ID is returned when it
// is the same request and is ErrDuplicateMismatch when it is not.
func createGatewayDelivery(
	ctx context.Context, tx pgx.Tx, delivery *storagev1.GatewayDelivery,
) (*storagev1.GatewayDelivery, bool, error) {
	existing, err := readGatewayDeliveryWhere(ctx, tx, `namespace = $1 AND id = $2`, delivery.Namespace, delivery.ID)
	if err == nil {
		if !sameGatewayDeliveryOperation(existing, delivery) {
			return nil, false, storagev1.ErrDuplicateMismatch
		}
		return existing, false, nil
	}
	if !errors.Is(err, storagev1.ErrNotFound) {
		return nil, false, err
	}
	if err := advanceGatewayDeliveryOrder(ctx, tx, delivery); err != nil {
		return nil, false, err
	}
	stored, err := insertGatewayDelivery(ctx, tx, delivery)
	if err != nil {
		return nil, false, err
	}
	if stored == nil {
		existing, err := readGatewayDeliveryWhere(ctx, tx, `namespace = $1 AND idempotency_id = $2`,
			delivery.Namespace, delivery.IdempotencyID)
		if err == nil && !sameGatewayDeliveryOperation(existing, delivery) {
			return nil, false, storagev1.ErrDuplicateMismatch
		}
		return existing, false, err
	}
	if delivery.Kind != gatewayDeliveryMessage {
		at, err := encodeTime(delivery.UpdatedAt)
		if err != nil {
			return nil, false, err
		}
		if _, err := tx.Exec(ctx, `UPDATE gateway_events SET delivery_id = $3, updated_at = $4
			WHERE namespace = $1 AND id = $2`, delivery.Namespace, delivery.EventID, delivery.ID, at); err != nil {
			return nil, false, fmt.Errorf("link gateway event %s/%s to its delivery: %w", delivery.Namespace,
				delivery.EventID, err)
		}
	}
	return stored, true, nil
}

// advanceGatewayDeliveryOrder orders a delivery after its event's latest
// message delivery, or after every delivery of its event when it is a
// message: it is created a nanosecond later if it would not be later.
func advanceGatewayDeliveryOrder(ctx context.Context, tx pgx.Tx, delivery *storagev1.GatewayDelivery) error {
	var latest string
	err := tx.QueryRow(ctx, `SELECT created_at FROM gateway_deliveries
		WHERE namespace = $1 AND event_id = $2 AND (kind = $3 OR $4 = $3)
		ORDER BY created_at DESC, id DESC LIMIT 1`,
		delivery.Namespace, delivery.EventID, gatewayDeliveryMessage, delivery.Kind).Scan(&latest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the deliveries of gateway event %s/%s: %w", delivery.Namespace, delivery.EventID, err)
	}
	latestAt, err := decodeTime(latest)
	if err != nil {
		return err
	}
	if !delivery.CreatedAt.After(latestAt) {
		delivery.CreatedAt = latestAt.Add(time.Nanosecond)
	}
	return nil
}

// insertGatewayDelivery stores a new delivery and returns it as stored, or
// nil when a delivery with its ID or idempotency ID is stored already.
func insertGatewayDelivery(ctx context.Context, tx pgx.Tx, delivery *storagev1.GatewayDelivery) (*storagev1.GatewayDelivery, error) {
	metadata, err := encodeGatewayMetadata(delivery.Metadata)
	if err != nil {
		return nil, err
	}
	var times [4]string
	for i, value := range []time.Time{delivery.NextAttemptAt, delivery.ExpiresAt, delivery.CreatedAt, delivery.UpdatedAt} {
		if times[i], err = encodeTime(value); err != nil {
			return nil, err
		}
	}
	claimUntil, err := encodeOptionalTime(delivery.ClaimUntil)
	if err != nil {
		return nil, err
	}
	deliveredAt, err := encodeOptionalTime(delivery.DeliveredAt)
	if err != nil {
		return nil, err
	}
	stored, err := scanGatewayDelivery(tx.QueryRow(ctx, `INSERT INTO gateway_deliveries (id, idempotency_id, namespace,
			namespace_uid, gateway_uid, gateway_generation, gateway_name, binding_name, event_id, task_name,
			session_name, kind, state, account_id, context_id, thread_id, reply_target, text, metadata_json,
			attempt_count, max_attempts, manual_retry_count, next_attempt_at, expires_at, provider_message_id,
			trace_parent, trace_state, last_error, claim_owner, claim_until, created_at, updated_at, delivered_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22,
			$23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33)
		ON CONFLICT DO NOTHING
		RETURNING `+gatewayDeliveryColumns,
		delivery.ID, delivery.IdempotencyID, delivery.Namespace, delivery.NamespaceUID, delivery.GatewayUID,
		delivery.GatewayGeneration, delivery.GatewayName, delivery.BindingName, delivery.EventID, delivery.TaskName,
		delivery.SessionName, delivery.Kind, string(delivery.State), delivery.AccountID, delivery.ContextID,
		delivery.ThreadID, delivery.ReplyTarget, delivery.Text, metadata, delivery.AttemptCount, delivery.MaxAttempts,
		delivery.ManualRetryCount, times[0], times[1], delivery.ProviderMessageID, delivery.TraceParent,
		delivery.TraceState, delivery.LastError, delivery.ClaimOwner, claimUntil, times[2], times[3], deliveredAt))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store gateway delivery %s/%s: %w", delivery.Namespace, delivery.ID, err)
	}
	return stored, nil
}
