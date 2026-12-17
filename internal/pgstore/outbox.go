package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// deferredSessionTurnProjectionTime is the availability a SessionTurn's
// terminal projection is enqueued with when its turn is finalized: no claim
// takes it before ActivateSessionTurnProjection sets the real one.
var deferredSessionTurnProjectionTime = time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC)

// outboxColumns lists a projection's columns, in scanOutboxProjection's
// order, with payload for the payload column.
func outboxColumns(payload string) string {
	return `id, aggregate_kind, aggregate_id, projection_kind, payload_digest, ` + payload + `, state,
	attempts, initial_available_at, available_at, lease_owner, lease_expires_at, delivery_digest, last_error,
	last_operation_id, last_operation_digest, controller_epoch_name, controller_epoch, version,
	created_at, updated_at, delivered_at`
}

var outboxProjectionColumns = outboxColumns("payload")

// scanOutboxProjection scans a row of outboxProjectionColumns, followed by
// a column for each of extra.
func scanOutboxProjection(row pgx.Row, extra ...any) (storagev1.OutboxProjection, error) {
	var projection storagev1.OutboxProjection
	var payload []byte
	var state, initialAvailableAt, availableAt, createdAt, updatedAt string
	var leaseExpiresAt, deliveredAt *string
	if err := row.Scan(append([]any{&projection.ID, &projection.AggregateKind, &projection.AggregateID,
		&projection.ProjectionKind, &projection.PayloadDigest, &payload, &state, &projection.Attempts,
		&initialAvailableAt, &availableAt, &projection.LeaseOwner, &leaseExpiresAt, &projection.DeliveryDigest,
		&projection.LastError, &projection.LastOperationID, &projection.LastOperationDigest,
		&projection.ControllerEpochName, &projection.ControllerEpoch, &projection.Version, &createdAt, &updatedAt,
		&deliveredAt}, extra...)...); err != nil {
		return storagev1.OutboxProjection{}, err
	}
	projection.Payload = json.RawMessage(payload)
	projection.State = storagev1.OutboxProjectionState(state)
	var err error
	for _, field := range []struct {
		encoded string
		decoded *time.Time
	}{
		{initialAvailableAt, &projection.InitialAvailableAt},
		{availableAt, &projection.AvailableAt},
		{createdAt, &projection.CreatedAt},
		{updatedAt, &projection.UpdatedAt},
	} {
		if *field.decoded, err = decodeTime(field.encoded); err != nil {
			return storagev1.OutboxProjection{}, err
		}
	}
	if projection.LeaseExpiresAt, err = decodeOptionalTime(leaseExpiresAt); err != nil {
		return storagev1.OutboxProjection{}, err
	}
	if projection.DeliveredAt, err = decodeOptionalTime(deliveredAt); err != nil {
		return storagev1.OutboxProjection{}, err
	}
	return projection, nil
}

// readOutboxProjection reads the projection id, or ErrNotFound. With lock
// set it holds the row until the transaction ends.
func readOutboxProjection(ctx context.Context, tx pgx.Tx, id string, lock bool) (storagev1.OutboxProjection, error) {
	query := `SELECT ` + outboxProjectionColumns + ` FROM outbox_projections WHERE id = $1`
	if lock {
		query += ` FOR UPDATE`
	}
	projection, err := scanOutboxProjection(tx.QueryRow(ctx, query, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return storagev1.OutboxProjection{}, storagev1.ErrNotFound
	}
	if err != nil {
		return storagev1.OutboxProjection{}, fmt.Errorf("read outbox projection %q: %w", id, err)
	}
	return projection, nil
}

// normalizeOutboxProjection validates a new projection as the SQLite engine
// does and fills in what it leaves to the store: defaultTime, the database
// clock unless the caller set one, for a missing creation time, and the
// creation time for a missing availability.
func normalizeOutboxProjection(
	projection storagev1.OutboxProjection, fence storagev1.ControllerEpochFence, defaultTime time.Time,
) (storagev1.OutboxProjection, error) {
	projection.ID = strings.TrimSpace(projection.ID)
	projection.AggregateKind = strings.TrimSpace(projection.AggregateKind)
	projection.AggregateID = strings.TrimSpace(projection.AggregateID)
	projection.ProjectionKind = strings.TrimSpace(projection.ProjectionKind)
	for field, value := range map[string]string{
		"outbox projection ID":   projection.ID,
		"outbox aggregate kind":  projection.AggregateKind,
		"outbox aggregate ID":    projection.AggregateID,
		"outbox projection kind": projection.ProjectionKind,
	} {
		if err := storagev1.ValidateControlIdentifier(field, value); err != nil {
			return storagev1.OutboxProjection{}, err
		}
	}
	if len(projection.Payload) > storagev1.MaxOutboxPayloadBytes {
		return storagev1.OutboxProjection{}, storagev1.TooLargeError{
			What: "outbox payload", Size: int64(len(projection.Payload)), Limit: storagev1.MaxOutboxPayloadBytes,
		}
	}
	if err := storagev1.ValidateControlPayload("outbox payload", projection.Payload); err != nil {
		return storagev1.OutboxProjection{}, err
	}
	if err := storagev1.ValidateCanonicalDigest("outbox payload digest", projection.PayloadDigest); err != nil {
		return storagev1.OutboxProjection{}, err
	}
	if storagev1.CanonicalBytesDigest(projection.Payload) != projection.PayloadDigest {
		return storagev1.OutboxProjection{}, storagev1.ValidationErrorf("outbox payload digest does not match payload bytes")
	}
	fence, err := storagev1.NormalizeEpochFence(fence)
	if err != nil {
		return storagev1.OutboxProjection{}, err
	}
	if projection.State == "" {
		projection.State = storagev1.OutboxProjectionPending
	}
	if projection.State != storagev1.OutboxProjectionPending {
		return storagev1.OutboxProjection{}, storagev1.ValidationErrorf("new outbox projection must start in %s",
			storagev1.OutboxProjectionPending)
	}
	if projection.Version != 0 && projection.Version != 1 {
		return storagev1.OutboxProjection{}, storagev1.ValidationErrorf("new outbox projection version must be zero or one")
	}
	if projection.Attempts != 0 || projection.LeaseOwner != "" || projection.LeaseExpiresAt != nil ||
		projection.DeliveryDigest != "" || projection.DeliveredAt != nil || projection.LastOperationID != "" ||
		projection.LastOperationDigest != "" {
		return storagev1.OutboxProjection{}, storagev1.ValidationErrorf("new outbox projection must not include delivery state")
	}
	projection.CreatedAt = defaultTime.UTC()
	projection.UpdatedAt = controlTime(projection.UpdatedAt, projection.CreatedAt)
	projection.AvailableAt = controlTime(projection.AvailableAt, projection.CreatedAt)
	projection.InitialAvailableAt = projection.AvailableAt
	projection.ControllerEpochName = fence.Name
	projection.ControllerEpoch = fence.Epoch
	projection.Version = 1
	projection.LastError = ""
	return projection, nil
}

// enqueueOutboxProjection stores a normalized new projection. One already
// stored under its ID is returned when it was created with the same
// aggregate, kind and payload, and, with compareSchedule, the same initial
// availability; otherwise it is a conflict.
func enqueueOutboxProjection(
	ctx context.Context, tx pgx.Tx, projection storagev1.OutboxProjection, compareSchedule bool,
) (storagev1.OutboxProjection, error) {
	times := make([]string, 0, 4)
	for _, t := range []time.Time{projection.InitialAvailableAt, projection.AvailableAt, projection.CreatedAt, projection.UpdatedAt} {
		encoded, err := encodeTime(t)
		if err != nil {
			return storagev1.OutboxProjection{}, err
		}
		times = append(times, encoded)
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO outbox_projections (id, aggregate_kind, aggregate_id, projection_kind,
			payload_digest, payload, state, initial_available_at, available_at, controller_epoch_name, controller_epoch,
			version, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 1, $12, $13)
		ON CONFLICT (id) DO NOTHING`,
		projection.ID, projection.AggregateKind, projection.AggregateID, projection.ProjectionKind,
		projection.PayloadDigest, []byte(projection.Payload), string(projection.State), times[0], times[1],
		projection.ControllerEpochName, projection.ControllerEpoch, times[2], times[3])
	if err != nil {
		return storagev1.OutboxProjection{}, fmt.Errorf("enqueue outbox projection %q: %w", projection.ID, err)
	}
	if inserted.RowsAffected() == 1 {
		return projection, nil
	}
	existing, err := readOutboxProjection(ctx, tx, projection.ID, false)
	if err != nil {
		return storagev1.OutboxProjection{}, err
	}
	if !sameOutboxProjectionCreation(existing, projection, compareSchedule) {
		return storagev1.OutboxProjection{}, storagev1.ConflictErrorf(
			"outbox projection %q was reused with different payload or metadata", projection.ID)
	}
	return existing, nil
}

func sameOutboxProjectionCreation(a, b storagev1.OutboxProjection, compareSchedule bool) bool {
	if a.ID != b.ID || a.AggregateKind != b.AggregateKind || a.AggregateID != b.AggregateID ||
		a.ProjectionKind != b.ProjectionKind || a.PayloadDigest != b.PayloadDigest || string(a.Payload) != string(b.Payload) {
		return false
	}
	return !compareSchedule || a.InitialAvailableAt.Equal(b.InitialAvailableAt)
}

// EnqueueOutboxProjectionRecord implements
// storagev1.OutboxPersistenceStore. An identical enqueue returns the stored
// projection; its schedule is compared only when the caller set one.
func (s *Store) EnqueueOutboxProjectionRecord(
	ctx context.Context, projection *storagev1.OutboxProjection, fence storagev1.ControllerEpochFence,
) (*storagev1.OutboxProjection, error) {
	return writeOperation(ctx, s, "EnqueueOutboxProjectionRecord", &fence,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (*storagev1.OutboxProjection, error) {
			if projection == nil {
				return nil, storagev1.ValidationErrorf("outbox projection is required")
			}
			scheduleExplicit := !projection.AvailableAt.IsZero()
			normalized, err := normalizeOutboxProjection(*projection, fence, controlTime(projection.CreatedAt, now))
			if err != nil {
				return nil, err
			}
			created, err := enqueueOutboxProjection(ctx, tx, normalized, scheduleExplicit)
			if err != nil {
				return nil, err
			}
			return &created, nil
		})
}

// GetOutboxProjection implements storagev1.OutboxPersistenceStore.
func (s *Store) GetOutboxProjection(ctx context.Context, id string) (*storagev1.OutboxProjection, error) {
	id = strings.TrimSpace(id)
	if err := storagev1.ValidateControlIdentifier("outbox projection ID", id); err != nil {
		return nil, err
	}
	var projection storagev1.OutboxProjection
	err := s.read(ctx, "GetOutboxProjection", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		projection, err = readOutboxProjection(ctx, tx, id, false)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &projection, nil
}

// maxOutboxLease is the longest lease a claim may take.
const maxOutboxLease = 24 * time.Hour

// ClaimOutboxProjectionRecords implements
// storagev1.OutboxPersistenceStore. It leases, in availability order, the
// pending projections due at the claim time and the delivering ones whose
// lease has expired, at most the claim limit and MaxOutboxClaimBytes in all.
//
// The candidates are read without their payloads, with each payload's
// length, so a claim holds in memory only the projections it leases. Only
// those rows are locked, by the update that leases them: a concurrent claim
// that leased one first makes this one fail serialization and run again
// past it.
func (s *Store) ClaimOutboxProjectionRecords(
	ctx context.Context, request storagev1.ClaimOutboxProjectionsRequest,
) ([]storagev1.OutboxProjection, error) {
	return writeOperation(ctx, s, "ClaimOutboxProjectionRecords", &request.Fence,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) ([]storagev1.OutboxProjection, error) {
			fence, err := storagev1.NormalizeEpochFence(request.Fence)
			if err != nil {
				return nil, err
			}
			workerID := strings.TrimSpace(request.WorkerID)
			if err := storagev1.ValidateControlIdentifier("outbox worker ID", workerID); err != nil {
				return nil, err
			}
			if request.LeaseDuration <= 0 || request.LeaseDuration > maxOutboxLease {
				return nil, storagev1.ValidationErrorf("outbox lease duration must be greater than zero and no more than 24 hours")
			}
			limit, err := storagev1.OutboxClaimLimit(request.Limit)
			if err != nil {
				return nil, err
			}
			now := controlTime(request.Now, dbNow)
			claimAt, err := encodeTime(now)
			if err != nil {
				return nil, err
			}
			leaseExpiry, err := encodeTime(now.Add(request.LeaseDuration))
			if err != nil {
				return nil, err
			}
			const due = `((state = 'Pending' AND available_at <= $1) OR (state = 'Delivering' AND lease_expires_at <= $1))`
			ids, err := selectOutboxClaim(ctx, tx, outboxClaimCandidatesSQL, claimAt, limit, workerID, fence.Name)
			if err != nil || len(ids) == 0 {
				return nil, err
			}
			rows, err := tx.Query(ctx, `UPDATE outbox_projections SET state = 'Delivering', attempts = attempts + 1,
					lease_owner = $3, lease_expires_at = $4, controller_epoch_name = $5, controller_epoch = $6,
					version = version + 1, updated_at = $1
				WHERE id = ANY($2) AND `+due+`
				RETURNING `+outboxProjectionColumns, claimAt, ids, workerID, leaseExpiry, fence.Name, fence.Epoch)
			if err != nil {
				return nil, fmt.Errorf("claim outbox projections: %w", err)
			}
			leased, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (storagev1.OutboxProjection, error) {
				return scanOutboxProjection(row)
			})
			if err != nil {
				return nil, fmt.Errorf("claim outbox projections: %w", err)
			}
			if len(leased) != len(ids) {
				return nil, fmt.Errorf("claim outbox projections: leased %d of the %d selected", len(leased), len(ids))
			}
			position := make(map[string]int, len(ids))
			for i, id := range ids {
				position[id] = i
			}
			slices.SortFunc(leased, func(a, b storagev1.OutboxProjection) int {
				return position[a.ID] - position[b.ID]
			})
			return leased, nil
		})
}

// outboxCandidateSQL selects projections as claim candidates: without their
// payloads, and followed by the payloads' lengths.
var outboxCandidateSQL = `SELECT ` + outboxColumns(`''::bytea`) + `, octet_length(payload) FROM outbox_projections`

// outboxClaimCandidatesSQL selects the first due projections in availability
// order: pending ones whose time has come and delivering ones whose lease
// has expired. It takes the first of each kind on its own, so that each is
// read through its partial index, and merges the two.
var outboxClaimCandidatesSQL = `SELECT * FROM (
		(` + outboxCandidateSQL + ` WHERE state = 'Pending' AND available_at <= $1
			ORDER BY available_at, created_at, id LIMIT $2)
		UNION ALL
		(` + outboxCandidateSQL + ` WHERE state = 'Delivering' AND lease_expires_at <= $1
			ORDER BY available_at, created_at, id LIMIT $2)
	) AS due ORDER BY available_at, created_at, id LIMIT $2`

// selectOutboxClaim returns, in order, the IDs of the candidates the query
// selects that fit the claim's byte budget: the claim bytes of each
// candidate as workerID leases it under the fence name. The query selects
// outboxColumns without the payload, followed by the payload's length. A
// first candidate larger than the budget alone is ErrTooLarge.
func selectOutboxClaim(
	ctx context.Context, tx pgx.Tx, query string, claimAt string, limit int, workerID, fenceName string,
) ([]string, error) {
	rows, err := tx.Query(ctx, query, claimAt, limit)
	if err != nil {
		return nil, fmt.Errorf("read claimable outbox projections: %w", err)
	}
	type candidate struct {
		projection   storagev1.OutboxProjection
		payloadBytes int
	}
	candidates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (candidate, error) {
		var c candidate
		var err error
		c.projection, err = scanOutboxProjection(row, &c.payloadBytes)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("read claimable outbox projections: %w", err)
	}
	var ids []string
	claimBytes := 0
	for _, c := range candidates {
		leased := c.projection
		leased.State = storagev1.OutboxProjectionDelivering
		leased.LeaseOwner = workerID
		leased.ControllerEpochName = fenceName
		// The claim bytes count the payload by its length.
		recordBytes := storagev1.OutboxProjectionClaimBytes(leased) + c.payloadBytes
		if len(ids) == 0 && recordBytes > storagev1.MaxOutboxClaimBytes {
			return nil, storagev1.TooLargeError{What: "outbox projection " + leased.ID,
				Size: int64(recordBytes), Limit: storagev1.MaxOutboxClaimBytes}
		}
		if claimBytes+recordBytes > storagev1.MaxOutboxClaimBytes {
			break
		}
		claimBytes += recordBytes
		ids = append(ids, leased.ID)
	}
	return ids, nil
}

// CompleteOutboxProjectionRecord implements
// storagev1.OutboxPersistenceStore: the lease owner delivers its leased
// projection, schedules a retry, or dead-letters it, at the version it
// claimed. A repeated completion operation returns the projection when it
// asked for the same outcome.
func (s *Store) CompleteOutboxProjectionRecord(
	ctx context.Context, request storagev1.CompleteOutboxProjectionRequest,
) (*storagev1.OutboxProjection, error) {
	return writeOperation(ctx, s, "CompleteOutboxProjectionRecord", &request.Fence,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (*storagev1.OutboxProjection, error) {
			// A retry that leaves both of its times to the database clock
			// gets a later clock reading when it is repeated.
			clockSchedule := request.UpdatedAt.IsZero() && request.AvailableAt.IsZero()
			request, err := normalizeOutboxCompletion(request, now)
			if err != nil {
				return nil, err
			}
			projection, err := readOutboxProjection(ctx, tx, request.ID, true)
			if err != nil {
				return nil, err
			}
			if projection.LastOperationID == request.OperationID {
				if projection.LastOperationDigest != request.OperationDigest {
					return nil, storagev1.ConflictErrorf("outbox completion operation %q was reused with a different digest",
						request.OperationID)
				}
				// The stored schedule stands for a repeat that left it to
				// the database clock.
				if clockSchedule {
					request.AvailableAt = projection.AvailableAt
				}
				if outboxCompletionMatches(projection, request) {
					return &projection, nil
				}
				return nil, storagev1.ConflictErrorf("outbox completion operation %q was already applied with different target values",
					request.OperationID)
			}
			if projection.Version != request.ExpectedVersion || projection.State != storagev1.OutboxProjectionDelivering ||
				projection.LeaseOwner != request.LeaseOwner {
				return nil, storagev1.ConflictErrorf("outbox projection %q no longer matches expected version or lease owner",
					projection.ID)
			}
			availableAt := projection.AvailableAt
			if request.NewState == storagev1.OutboxProjectionPending {
				availableAt = request.AvailableAt
			}
			var deliveredAt *time.Time
			if request.NewState == storagev1.OutboxProjectionDelivered {
				value := request.UpdatedAt
				deliveredAt = &value
			}
			encodedAvailableAt, err := encodeTime(availableAt)
			if err != nil {
				return nil, err
			}
			updatedAt, err := encodeTime(request.UpdatedAt)
			if err != nil {
				return nil, err
			}
			encodedDeliveredAt, err := encodeOptionalTime(deliveredAt)
			if err != nil {
				return nil, err
			}
			if _, err := tx.Exec(ctx, `UPDATE outbox_projections SET state = $2, available_at = $3, lease_owner = '',
					lease_expires_at = NULL, delivery_digest = $4, last_error = $5, last_operation_id = $6,
					last_operation_digest = $7, controller_epoch_name = $8, controller_epoch = $9, version = version + 1,
					updated_at = $10, delivered_at = $11
				WHERE id = $1`, request.ID, string(request.NewState), encodedAvailableAt, request.DeliveryDigest,
				request.LastError, request.OperationID, request.OperationDigest, request.Fence.Name, request.Fence.Epoch,
				updatedAt, encodedDeliveredAt); err != nil {
				return nil, fmt.Errorf("complete outbox projection %q: %w", request.ID, err)
			}
			projection.State = request.NewState
			projection.AvailableAt = availableAt
			projection.LeaseOwner = ""
			projection.LeaseExpiresAt = nil
			projection.DeliveryDigest = request.DeliveryDigest
			projection.LastError = request.LastError
			projection.LastOperationID = request.OperationID
			projection.LastOperationDigest = request.OperationDigest
			projection.ControllerEpochName = request.Fence.Name
			projection.ControllerEpoch = request.Fence.Epoch
			projection.Version++
			projection.UpdatedAt = request.UpdatedAt
			projection.DeliveredAt = deliveredAt
			return &projection, nil
		})
}

// normalizeOutboxCompletion validates a completion as the SQLite engine
// does, with now, the database clock, for a missing update time.
func normalizeOutboxCompletion(
	request storagev1.CompleteOutboxProjectionRequest, now time.Time,
) (storagev1.CompleteOutboxProjectionRequest, error) {
	request.ID = strings.TrimSpace(request.ID)
	request.LeaseOwner = strings.TrimSpace(request.LeaseOwner)
	if err := storagev1.ValidateControlIdentifier("outbox projection ID", request.ID); err != nil {
		return request, err
	}
	if err := storagev1.ValidateControlIdentifier("outbox lease owner", request.LeaseOwner); err != nil {
		return request, err
	}
	fence, err := storagev1.NormalizeEpochFence(request.Fence)
	if err != nil {
		return request, err
	}
	request.Fence = fence
	if request.ExpectedVersion < 1 {
		return request, storagev1.ValidationErrorf("outbox expected version must be at least 1")
	}
	request.OperationID = strings.TrimSpace(request.OperationID)
	if err := storagev1.ValidateControlIdentifier("outbox completion operation ID", request.OperationID); err != nil {
		return request, err
	}
	if err := storagev1.ValidateCanonicalDigest("outbox completion operation digest", request.OperationDigest); err != nil {
		return request, err
	}
	request.UpdatedAt = controlTime(request.UpdatedAt, now)
	request.LastError = strings.TrimSpace(request.LastError)
	if err := storagev1.ValidateControlReason("outbox last error", request.LastError); err != nil {
		return request, err
	}
	switch request.NewState {
	case storagev1.OutboxProjectionDelivered:
		if err := storagev1.ValidateCanonicalDigest("outbox delivery digest", request.DeliveryDigest); err != nil {
			return request, err
		}
		if request.LastError != "" {
			return request, storagev1.ValidationErrorf("delivered outbox projection must clear last error")
		}
	case storagev1.OutboxProjectionPending:
		if request.LastError == "" {
			return request, storagev1.ValidationErrorf("retrying outbox projection requires an error")
		}
		if request.DeliveryDigest != "" {
			return request, storagev1.ValidationErrorf("retrying outbox projection must not set a delivery digest")
		}
		request.AvailableAt = controlTime(request.AvailableAt, request.UpdatedAt)
	case storagev1.OutboxProjectionDeadLetter:
		if request.LastError == "" {
			return request, storagev1.ValidationErrorf("dead-lettered outbox projection requires an error")
		}
		if request.DeliveryDigest != "" {
			return request, storagev1.ValidationErrorf("dead-lettered outbox projection must not set a delivery digest")
		}
	default:
		return request, storagev1.ValidationErrorf("outbox completion state must be Pending, Delivered, or DeadLetter")
	}
	return request, nil
}

func outboxCompletionMatches(projection storagev1.OutboxProjection, request storagev1.CompleteOutboxProjectionRequest) bool {
	if projection.State != request.NewState {
		return false
	}
	switch request.NewState {
	case storagev1.OutboxProjectionDelivered:
		return projection.DeliveryDigest == request.DeliveryDigest && projection.LastError == ""
	case storagev1.OutboxProjectionPending:
		return projection.DeliveryDigest == "" && projection.LastError == request.LastError &&
			projection.AvailableAt.Equal(request.AvailableAt)
	case storagev1.OutboxProjectionDeadLetter:
		return projection.DeliveryDigest == "" && projection.LastError == request.LastError
	default:
		return false
	}
}

// CountUnsettledOutboxProjections implements storagev1.OutboxBacklogReader:
// the projections still pending or delivering.
func (s *Store) CountUnsettledOutboxProjections(ctx context.Context) (int64, error) {
	var count int64
	err := s.read(ctx, "CountUnsettledOutboxProjections", func(ctx context.Context, tx pgx.Tx) error {
		// Each state is counted through its partial index.
		if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM outbox_projections WHERE state = 'Pending')
			+ (SELECT count(*) FROM outbox_projections WHERE state = 'Delivering')`).Scan(&count); err != nil {
			return fmt.Errorf("count unsettled outbox projections: %w", err)
		}
		return nil
	})
	return count, err
}

// ActivateSessionTurnProjection implements storagev1.SessionTurnRecordStore:
// it makes a finalized SessionTurn's terminal projection, enqueued at a
// deferred availability, available for delivery. The request must name the
// projection the turn recorded. A repeat returns the projection, even after
// its delivery; a first activation of a projection already claimed is a
// conflict.
func (s *Store) ActivateSessionTurnProjection(
	ctx context.Context, request storagev1.ActivateSessionTurnProjectionRequest,
) (*storagev1.OutboxProjection, error) {
	return writeOperation(ctx, s, "ActivateSessionTurnProjection", &request.Fence,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (*storagev1.OutboxProjection, error) {
			request, err := normalizeSessionTurnActivation(request, now)
			if err != nil {
				return nil, err
			}
			turn, err := readSessionTurn(ctx, tx, request.TurnID)
			if err != nil {
				return nil, err
			}
			if turn.State != storagev1.SessionTurnFinalized || turn.FinalizationDigest != request.FinalizationDigest {
				return nil, storagev1.ConflictErrorf("session turn %q is not finalized with the expected digest", request.TurnID)
			}
			// The request names the terminal projection the turn recorded.
			if request.ProjectionID != turn.ProjectionID || request.ExpectedAggregateKind != sessionTurnAggregateKind ||
				request.ExpectedProjectionKind != turn.ProjectionKind || request.ExpectedPayloadDigest != turn.ProjectionDigest {
				return nil, storagev1.ConflictErrorf("outbox projection %q is not the terminal projection of SessionTurn %q",
					request.ProjectionID, request.TurnID)
			}
			var activationDigest string
			projection, err := scanOutboxProjection(tx.QueryRow(ctx, `SELECT `+outboxProjectionColumns+`, activation_digest
				FROM outbox_projections WHERE id = $1 FOR UPDATE`, request.ProjectionID), &activationDigest)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, storagev1.ErrNotFound
			}
			if err != nil {
				return nil, fmt.Errorf("read outbox projection %q: %w", request.ProjectionID, err)
			}
			if projection.AggregateKind != request.ExpectedAggregateKind || projection.AggregateID != request.TurnID ||
				projection.ProjectionKind != request.ExpectedProjectionKind ||
				projection.PayloadDigest != request.ExpectedPayloadDigest {
				return nil, storagev1.ConflictErrorf("outbox projection %q does not match finalized SessionTurn", projection.ID)
			}
			// The activation is kept apart from the last operation, which a
			// completion replaces, so a repeat is recognized after delivery.
			operationID := "activate-session-turn:" + request.TurnID
			if activationDigest != "" {
				if activationDigest != request.FinalizationDigest {
					return nil, storagev1.ConflictErrorf("outbox activation operation %q was reused with a different digest", operationID)
				}
				return &projection, nil
			}
			// A first activation finds the projection unclaimed, even one
			// enqueued already available before its turn's finalization.
			if projection.State != storagev1.OutboxProjectionPending || projection.Attempts != 0 ||
				projection.LeaseOwner != "" || projection.LeaseExpiresAt != nil {
				return nil, storagev1.ConflictErrorf("outbox projection %q was claimed before SessionTurn activation", projection.ID)
			}
			availableAt, err := encodeTime(request.AvailableAt)
			if err != nil {
				return nil, err
			}
			updatedAt, err := encodeTime(request.UpdatedAt)
			if err != nil {
				return nil, err
			}
			if _, err := tx.Exec(ctx, `UPDATE outbox_projections SET available_at = $2, last_operation_id = $3,
					last_operation_digest = $4, activation_digest = $4, controller_epoch_name = $5, controller_epoch = $6,
					version = version + 1, updated_at = $7
				WHERE id = $1`, projection.ID, availableAt, operationID, request.FinalizationDigest,
				request.Fence.Name, request.Fence.Epoch, updatedAt); err != nil {
				return nil, fmt.Errorf("activate outbox projection %q: %w", projection.ID, err)
			}
			projection.AvailableAt = request.AvailableAt
			projection.LastOperationID = operationID
			projection.LastOperationDigest = request.FinalizationDigest
			projection.ControllerEpochName = request.Fence.Name
			projection.ControllerEpoch = request.Fence.Epoch
			projection.Version++
			projection.UpdatedAt = request.UpdatedAt
			return &projection, nil
		})
}

// normalizeSessionTurnActivation validates an activation as the SQLite
// engine does, with now, the database clock, for a missing update time.
func normalizeSessionTurnActivation(
	request storagev1.ActivateSessionTurnProjectionRequest, now time.Time,
) (storagev1.ActivateSessionTurnProjectionRequest, error) {
	request.TurnID = strings.TrimSpace(request.TurnID)
	request.ProjectionID = strings.TrimSpace(request.ProjectionID)
	request.ExpectedAggregateKind = strings.TrimSpace(request.ExpectedAggregateKind)
	request.ExpectedProjectionKind = strings.TrimSpace(request.ExpectedProjectionKind)
	for field, value := range map[string]string{
		"session turn ID":        request.TurnID,
		"outbox projection ID":   request.ProjectionID,
		"outbox aggregate kind":  request.ExpectedAggregateKind,
		"outbox projection kind": request.ExpectedProjectionKind,
	} {
		if err := storagev1.ValidateControlIdentifier(field, value); err != nil {
			return request, err
		}
	}
	if err := storagev1.ValidateCanonicalDigest("outbox payload digest", request.ExpectedPayloadDigest); err != nil {
		return request, err
	}
	fence, err := storagev1.NormalizeEpochFence(request.Fence)
	if err != nil {
		return request, err
	}
	request.Fence = fence
	if err := storagev1.ValidateCanonicalDigest("session turn finalization digest", request.FinalizationDigest); err != nil {
		return request, err
	}
	request.UpdatedAt = controlTime(request.UpdatedAt, now)
	request.AvailableAt = controlTime(request.AvailableAt, request.UpdatedAt)
	return request, nil
}
