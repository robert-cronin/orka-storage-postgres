package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const (
	operationCommitted = string(storagev1.OperationCommitted)
	operationAborted   = string(storagev1.OperationAborted)
)

// noResult is the result of a write that returns only an error.
type noResult struct{}

// writeOperation runs body as one call of the contract write method.
//
// A write without a valid envelope is refused with ErrValidation. Otherwise
// writeOperation runs the contract's commit-time checks in the transaction
// that commits the write, in the contract's order: the dataset, the
// operation receipt, the operation's age and the clock, the dataset state and
// the controller epoch fence. The first statement locks the dataset row for
// share, so the checks and the commit are linearized with every change to the
// dataset's fences. Body then runs in the same transaction, and its result is
// recorded with the operation receipt before the transaction commits. A
// replay of a committed operation returns the recorded result without
// running body. A refusal, or an error from body, commits nothing and records
// no receipt.
//
// The receipt check keeps its place in that order without a write reading
// for its receipt first. Reading a receipt that is not there takes a
// predicate lock on the page of the receipt key where the new receipt goes,
// and operation IDs are time ordered, so that is the same page for every
// write in progress: each would conflict with every other and all but one
// would run again. A write therefore runs first without reading its receipt,
// and that attempt's outcome stands only where the receipt could not have
// changed it. If it commits, the receipt key proves that the operation had no
// receipt. If it fails, at a check after the receipt's place or in body, it
// reads the receipt before it answers, in the same snapshot: with no receipt
// the failure is the answer, as it would have been with the read first. In
// every other case, a receipt found or one the insert collided with, the
// attempt is rolled back and the write runs again reading its receipt first,
// which replays or refuses as the receipt says.
//
// explicitFence is the ControllerEpochFence a method takes as a parameter, or
// nil. It must equal the envelope's fence.
//
// A replay checks the Task data fence the context carries before it returns
// the recorded result, so the outcome of an operation that a later cleanup or
// Job revocation invalidated is never returned. A new operation's body checks
// the fence itself, before its own outcome.
func writeOperation[R any](
	ctx context.Context,
	s *Store,
	method string,
	explicitFence *storagev1.ControllerEpochFence,
	body func(context.Context, pgx.Tx, time.Time) (R, error),
) (R, error) {
	return writeOperationRereading(ctx, s, method, explicitFence, body, nil)
}

// writeOperationLocking is writeOperation for a write that reads tables
// other writes keep changing, such as a retention sweep. lock, a LOCK TABLE
// statement, runs first in every attempt, before the transaction takes its
// snapshot: the write waits for the writes in progress on those tables and
// keeps new ones out until it commits, so writes that commit meanwhile can
// never make it run again.
func writeOperationLocking[R any](
	ctx context.Context,
	s *Store,
	method, lock string,
	body func(context.Context, pgx.Tx, time.Time) (R, error),
) (R, error) {
	return writeOperationWith(ctx, s, method, nil, lock, body, nil)
}

// writeOperationRereading is writeOperation for a write whose receipt keeps
// only the identities of the records it returned, not their content, so the
// content leaves the store with the records. On a replay, reread builds the
// result again from those identities, in the replay's transaction and after
// its Task data fence check, so a replay sees the records as they are now.
func writeOperationRereading[R any](
	ctx context.Context,
	s *Store,
	method string,
	explicitFence *storagev1.ControllerEpochFence,
	body func(context.Context, pgx.Tx, time.Time) (R, error),
	reread func(context.Context, pgx.Tx, R) (R, error),
) (R, error) {
	return writeOperationWith(ctx, s, method, explicitFence, "", body, reread)
}

// writeOperationWith runs a write operation; see writeOperation,
// writeOperationRereading and writeOperationLocking.
func writeOperationWith[R any](
	ctx context.Context,
	s *Store,
	method string,
	explicitFence *storagev1.ControllerEpochFence,
	lock string,
	body func(context.Context, pgx.Tx, time.Time) (R, error),
	reread func(context.Context, pgx.Tx, R) (R, error),
) (R, error) {
	var zero R
	envelope, ok := storagev1.WriteEnvelopeFrom(ctx)
	if !ok {
		return zero, storagev1.ValidationErrorf("%s requires a write envelope", method)
	}
	info, known := storagev1.LookupMethod(method)
	if !known || info.Kind != storagev1.MethodWrite {
		return zero, fmt.Errorf("pgstore: %q is not a contract write method", method)
	}
	if err := envelope.Validate(); err != nil {
		return zero, err
	}
	if explicitFence != nil {
		if err := requireEnvelopeFence(*explicitFence, envelope.Fence); err != nil {
			return zero, err
		}
	}
	pool := s.main
	if info.Class == storagev1.CallControl {
		pool = s.control
	}
	var result R
	// receiptFirst is set by an attempt whose outcome depends on the
	// operation's receipt. The attempts after it read the receipt first.
	receiptFirst := false
	err := s.inTx(ctx, pool, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		var (
			record datasetRecord
			stored []byte
			replay bool
			err    error
		)
		if receiptFirst {
			if lock != "" {
				if _, err := tx.Exec(ctx, lock); err != nil {
					return fmt.Errorf("%s: lock: %w", method, err)
				}
			}
			record, stored, replay, err = checkWrite(ctx, tx, method, envelope)
		} else {
			var held *heldFence
			record, held, err = startWrite(ctx, tx, method, lock, envelope)
			ctx = withHeldFence(ctx, held)
		}
		if err != nil {
			receiptFirst = receiptFirst || errors.Is(err, errRunAgain)
			return err
		}
		if replay {
			if fence, ok := storagev1.TaskDataFenceFrom(ctx); ok {
				if err := checkTaskDataFence(ctx, tx, fence, lockGuards); err != nil {
					return err
				}
			}
			result, err = decodeReceiptResult[R](method, stored)
			if err != nil || reread == nil {
				return err
			}
			result, err = reread(ctx, tx, result)
			return err
		}
		result, err = body(ctx, tx, record.now)
		var encoded []byte
		if err == nil {
			encoded, err = encodeReceiptResult(method, result)
		}
		if err == nil {
			err = insertOperationReceipt(ctx, tx, operationReceipt{
				operationID: envelope.OperationID,
				method:      method,
				digest:      envelope.RequestDigest,
				state:       operationCommitted,
				fence:       envelope.Fence,
				issuedAt:    envelope.IssuedAt,
				recordedAt:  record.now,
				result:      encoded,
			})
		}
		if err != nil && !receiptFirst {
			err = failWithoutReceipt(ctx, tx, envelope.OperationID, err)
			receiptFirst = errors.Is(err, errRunAgain)
		}
		return err
	})
	if err != nil {
		return zero, err
	}
	return result, nil
}

// codeInFailedTransaction is the PostgreSQL error code of a statement sent
// in a transaction that an earlier error aborted.
const codeInFailedTransaction = "25P02"

// failWithoutReceipt returns what a write attempt that has not read its
// operation's receipt answers when it fails with failure, at or after the
// receipt's place in the order of the checks. A serialization failure or
// deadlock is returned as it is: the transaction runs again either way.
// Otherwise the attempt reads the receipt now, from the snapshot the read
// would have had first, and failure stands if there is none. With a receipt,
// or when the receipt key refused the attempt's own receipt, or when the
// transaction is aborted and cannot read, the answer is errRunAgain: the
// write runs again reading its receipt first.
func failWithoutReceipt(ctx context.Context, tx pgx.Tx, operationID string, failure error) error {
	if receiptKeyTaken(failure) {
		return errRunAgain
	}
	if retryable(failure) {
		return failure
	}
	_, found, err := readOperationReceipt(ctx, tx, operationID)
	if err == nil {
		if found {
			return errRunAgain
		}
		return failure
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == codeInFailedTransaction {
		return errRunAgain
	}
	return err
}

// receiptKeyTaken reports whether err is the receipt key refusing a receipt:
// the operation already has one, which the transaction's snapshot may not
// show. It is the one unique violation retryable holds.
func receiptKeyTaken(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == codeUniqueViolation && retryable(err)
}

// requireEnvelopeFence checks that a method's explicit fence equals the
// envelope's fence.
func requireEnvelopeFence(explicit, envelope storagev1.ControllerEpochFence) error {
	normalized, err := storagev1.NormalizeEpochFence(explicit)
	if err != nil {
		return err
	}
	if normalized != envelope {
		return storagev1.ValidationErrorf("controller epoch fence %s/%d/%s does not match the write envelope fence %s/%d/%s",
			normalized.Name, normalized.Epoch, normalized.HolderID, envelope.Name, envelope.Epoch, envelope.HolderID)
	}
	return nil
}

// startWrite runs the commit-time checks of a write attempt that does not
// read its operation's receipt, and sends every statement they need in one
// round trip: lock, if the write has one, then the dataset row locked for
// share, the controller epoch, and for a write of fencedWrites under a Task
// data fence the fence check its body starts with, which it returns for the
// body. It judges the results in the contract's order, so a refusal earlier
// in the order wins over the failure of a later statement. A failure at or
// after the receipt's place is answered as failWithoutReceipt says.
//
// A batch whose statements cannot all be prepared runs none of them, the
// dataset row included, so a dataset the adapter cannot serve could fail it
// before the row says so. Then startWrite answers errRunAgain: the attempt
// that reads the receipt first sends its statements one at a time, and
// refuses such a dataset by its row.
func startWrite(
	ctx context.Context, tx pgx.Tx, method, lock string, envelope storagev1.WriteEnvelope,
) (datasetRecord, *heldFence, error) {
	batch := &pgx.Batch{}
	if lock != "" {
		batch.Queue(lock)
	}
	batch.Queue(datasetQuery(lockShare))
	fence, fenceErr := storagev1.NormalizeEpochFence(envelope.Fence)
	if fenceErr == nil {
		batch.Queue(controllerEpochQuery, fence.Name)
	}
	var guards *fenceCheck
	if taskData, ok := taskDataFenceFrom(ctx); ok && fencedWrites[method] {
		guards = queueFenceCheck(batch, taskData, lockGuards)
	}
	results := tx.SendBatch(ctx, batch)
	var held *heldFence
	// The checks from the receipt's place on.
	afterReceipt := func(record datasetRecord) error {
		if err := refuseNewOperation(record, envelope); err != nil {
			return err
		}
		if fenceErr != nil {
			return fenceErr
		}
		if err := scanControllerEpoch(results.QueryRow(), fence); err != nil {
			return err
		}
		if guards == nil {
			return nil
		}
		refusal, err := guards.read(results)
		held = &heldFence{fence: guards.fence, refusal: refusal}
		return err
	}
	record, err := readWriteDataset(results, method, lock != "", envelope)
	if err != nil {
		_ = results.Close()
		if _, unsent := errors.AsType[pgx.ErrPreprocessingBatch](err); unsent {
			return datasetRecord{}, nil, errRunAgain
		}
		return datasetRecord{}, nil, err
	}
	err = afterReceipt(record)
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return datasetRecord{}, nil, failWithoutReceipt(ctx, tx, envelope.OperationID, err)
	}
	return record, held, nil
}

// readWriteDataset judges the first results of startWrite's statements: the
// lock, if the write has one, and the dataset row, which must be one the
// adapter can serve and the dataset the write names.
func readWriteDataset(
	results pgx.BatchResults, method string, locked bool, envelope storagev1.WriteEnvelope,
) (datasetRecord, error) {
	if locked {
		if _, err := results.Exec(); err != nil {
			return datasetRecord{}, fmt.Errorf("%s: lock: %w", method, err)
		}
	}
	record, err := scanDataset(results.QueryRow())
	if err != nil {
		return datasetRecord{}, err
	}
	if err := record.requireCompatible(); err != nil {
		return datasetRecord{}, err
	}
	if err := record.requireDataset(envelope.DatasetID); err != nil {
		return datasetRecord{}, err
	}
	return record, nil
}

// checkWrite runs the commit-time checks of a write attempt that reads its
// operation's receipt in its place in the order, one statement at a time. It
// returns the stored result and true for a replay of a committed operation.
func checkWrite(
	ctx context.Context, tx pgx.Tx, method string, envelope storagev1.WriteEnvelope,
) (datasetRecord, []byte, bool, error) {
	record, err := lockDatasetForShare(ctx, tx)
	if err != nil {
		return datasetRecord{}, nil, false, err
	}
	if err := record.requireCompatible(); err != nil {
		return datasetRecord{}, nil, false, err
	}
	if err := record.requireDataset(envelope.DatasetID); err != nil {
		return datasetRecord{}, nil, false, err
	}
	receipt, found, err := readOperationReceipt(ctx, tx, envelope.OperationID)
	if err != nil {
		return datasetRecord{}, nil, false, err
	}
	if found {
		stored, err := receipt.replay(method, envelope.RequestDigest)
		if err != nil {
			return datasetRecord{}, nil, false, err
		}
		return record, stored, true, nil
	}
	if err := refuseNewOperation(record, envelope); err != nil {
		return datasetRecord{}, nil, false, err
	}
	if err := requireControllerEpoch(ctx, tx, envelope.Fence); err != nil {
		return datasetRecord{}, nil, false, err
	}
	return record, nil, false, nil
}

// refuseNewOperation runs the checks of an operation that has no receipt
// which the dataset row decides: the operation's age, the clock and the
// dataset state. The controller epoch fence follows them.
func refuseNewOperation(record datasetRecord, envelope storagev1.WriteEnvelope) error {
	now := record.now
	if now.Sub(envelope.IssuedAt) > storagev1.MaxOperationAge {
		return fmt.Errorf("%w: operation %q was issued at %s, more than %s ago",
			storagev1.ErrOperationExpired, envelope.OperationID, envelope.IssuedAt.UTC().Format(time.RFC3339Nano),
			storagev1.MaxOperationAge)
	}
	if envelope.IssuedAt.Sub(now) > storagev1.MaxClockSkew {
		return fmt.Errorf("%w: operation %q was issued at %s, more than %s ahead of the database clock",
			storagev1.ErrClockSkew, envelope.OperationID, envelope.IssuedAt.UTC().Format(time.RFC3339Nano),
			storagev1.MaxClockSkew)
	}
	if err := record.requireReady(); err != nil {
		return err
	}
	return record.binding.refuseDetached()
}

// controllerEpochQuery reads what a controller epoch fence is checked
// against: the epoch the dataset holds under a name, and its holder.
const controllerEpochQuery = `SELECT epoch, holder_id FROM controller_epochs WHERE name = $1`

// requireControllerEpoch checks that fence is the epoch the dataset holds.
// The caller holds the dataset row, which every epoch change updates.
func requireControllerEpoch(ctx context.Context, tx pgx.Tx, fence storagev1.ControllerEpochFence) error {
	fence, err := storagev1.NormalizeEpochFence(fence)
	if err != nil {
		return err
	}
	return scanControllerEpoch(tx.QueryRow(ctx, controllerEpochQuery, fence.Name), fence)
}

// scanControllerEpoch checks fence, normalized, against the row of
// controllerEpochQuery for its name.
func scanControllerEpoch(row pgx.Row, fence storagev1.ControllerEpochFence) error {
	var (
		epoch  int64
		holder string
	)
	err := row.Scan(&epoch, &holder)
	if errors.Is(err, pgx.ErrNoRows) {
		return storagev1.FencedErrorf("controller epoch %q does not exist", fence.Name)
	}
	if err != nil {
		return fmt.Errorf("read controller epoch: %w", err)
	}
	if epoch != fence.Epoch || holder != fence.HolderID {
		return storagev1.FencedErrorf("controller epoch fence %s/%d/%s does not match current %d/%s",
			fence.Name, fence.Epoch, fence.HolderID, epoch, holder)
	}
	return nil
}

type operationReceipt struct {
	operationID string
	method      string
	digest      string
	state       string
	fence       storagev1.ControllerEpochFence
	issuedAt    time.Time
	recordedAt  time.Time
	result      []byte
	// custodyScope is the Connection UID whose custody the result carries,
	// or empty.
	custodyScope string
	// cleared reports that the result was removed with that custody.
	cleared bool
}

func (r operationReceipt) matches(method, digest string) error {
	if r.method != method || r.digest != digest {
		return fmt.Errorf("%w: operation %q was recorded for a different %s request",
			storagev1.ErrDuplicateMismatch, r.operationID, r.method)
	}
	return nil
}

// replay returns the result the receipt keeps for a replay of its operation
// as the method request with digest. It refuses a different request, an
// aborted operation and a result cleared with its custody.
func (r operationReceipt) replay(method, digest string) ([]byte, error) {
	if err := r.matches(method, digest); err != nil {
		return nil, err
	}
	if r.state == operationAborted {
		return nil, fmt.Errorf("%w: operation %q", storagev1.ErrOperationAborted, r.operationID)
	}
	if r.cleared {
		return nil, fmt.Errorf(
			"%w: operation %q committed, but its result was cleared with the connector custody it carried",
			storagev1.ErrConflict, r.operationID)
	}
	return r.result, nil
}

func (r operationReceipt) outcome() storagev1.OperationOutcome {
	return storagev1.OperationOutcome{
		OperationID:   r.operationID,
		Method:        r.method,
		RequestDigest: r.digest,
		State:         storagev1.OperationState(r.state),
		Fence:         r.fence,
		IssuedAt:      r.issuedAt,
		RecordedAt:    r.recordedAt,
	}
}

func readOperationReceipt(ctx context.Context, tx pgx.Tx, operationID string) (operationReceipt, bool, error) {
	receipt := operationReceipt{operationID: operationID}
	var issuedAt, recordedAt string
	err := tx.QueryRow(ctx, `SELECT method, request_digest, state, fence_name, fence_epoch, fence_holder, issued_at,
		recorded_at, result, custody_scope, result_cleared FROM operation_receipts WHERE operation_id = $1`,
		operationID,
	).Scan(&receipt.method, &receipt.digest, &receipt.state, &receipt.fence.Name, &receipt.fence.Epoch,
		&receipt.fence.HolderID, &issuedAt, &recordedAt, &receipt.result, &receipt.custodyScope, &receipt.cleared)
	if errors.Is(err, pgx.ErrNoRows) {
		return operationReceipt{}, false, nil
	}
	if err != nil {
		return operationReceipt{}, false, fmt.Errorf("read operation receipt: %w", err)
	}
	if receipt.issuedAt, err = decodeTime(issuedAt); err != nil {
		return operationReceipt{}, false, err
	}
	if receipt.recordedAt, err = decodeTime(recordedAt); err != nil {
		return operationReceipt{}, false, err
	}
	return receipt, true, nil
}

func insertOperationReceipt(ctx context.Context, tx pgx.Tx, receipt operationReceipt) error {
	issuedAt, err := encodeTime(receipt.issuedAt)
	if err != nil {
		return err
	}
	recordedAt, err := encodeTime(receipt.recordedAt)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO operation_receipts (operation_id, method, request_digest, state, fence_name,
		fence_epoch, fence_holder, issued_at, recorded_at, result, custody_scope)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		receipt.operationID, receipt.method, receipt.digest, receipt.state, receipt.fence.Name, receipt.fence.Epoch,
		receipt.fence.HolderID, issuedAt, recordedAt, receipt.result, receipt.custodyScope)
	if err != nil {
		return fmt.Errorf("record operation receipt: %w", err)
	}
	return nil
}

// encodeReceiptResult encodes a write's result for its receipt with the
// receipt codec, so a replay returns a value equal to the original.
func encodeReceiptResult[R any](method string, result R) ([]byte, error) {
	if _, ok := any(result).(noResult); ok {
		return nil, nil
	}
	encoded, err := marshalReceiptValue(result)
	if err != nil {
		return nil, fmt.Errorf("encode %s result for its operation receipt: %w", method, err)
	}
	if len(encoded) > maxReceiptResultBytes {
		return nil, fmt.Errorf("%w: %s result is %d bytes, more than an operation receipt keeps",
			storagev1.ErrTooLarge, method, len(encoded))
	}
	return encoded, nil
}

func decodeReceiptResult[R any](method string, data []byte) (R, error) {
	var value R
	if _, ok := any(value).(noResult); ok {
		return value, nil
	}
	if err := unmarshalReceiptValue(data, &value); err != nil {
		return value, fmt.Errorf("decode %s result from its operation receipt: %w", method, err)
	}
	return value, nil
}

// ResolveOperation implements storagev1.OperationReceiptStore. It locks the
// dataset row for share, as a write does, so its answer commits through the
// same synchronous-replication wait as a write.
func (s *Store) ResolveOperation(ctx context.Context, request storagev1.ResolveOperationRequest) (storagev1.OperationOutcome, error) {
	if err := request.Validate(); err != nil {
		return storagev1.OperationOutcome{}, err
	}
	var outcome storagev1.OperationOutcome
	err := s.inTx(ctx, s.control, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		record, err := lockDatasetForShare(ctx, tx)
		if err != nil {
			return err
		}
		if err := record.requireCompatible(); err != nil {
			return err
		}
		if err := record.requireDataset(request.DatasetID); err != nil {
			return err
		}
		receipt, found, err := readOperationReceipt(ctx, tx, request.OperationID)
		if err != nil {
			return err
		}
		if found {
			if err := receipt.matches(request.Method, request.RequestDigest); err != nil {
				return err
			}
			outcome = receipt.outcome()
			return nil
		}
		if err := record.requireReady(); err != nil {
			return err
		}
		now := record.now
		if request.IssuedAt.Sub(now) > storagev1.MaxClockSkew {
			return fmt.Errorf("%w: operation %q was issued more than %s ahead of the database clock",
				storagev1.ErrClockSkew, request.OperationID, storagev1.MaxClockSkew)
		}
		// A receipt the operation left is kept at least MinReceiptRetention
		// after it was recorded, and was recorded no earlier than IssuedAt
		// minus MaxClockSkew. Past that bound a missing receipt proves nothing.
		if now.Sub(request.IssuedAt) > storagev1.MinReceiptRetention-storagev1.MaxClockSkew {
			return fmt.Errorf("%w: operation %q is too old to establish whether it committed",
				storagev1.ErrOperationExpired, request.OperationID)
		}
		aborted := operationReceipt{
			operationID: request.OperationID,
			method:      request.Method,
			digest:      request.RequestDigest,
			state:       operationAborted,
			issuedAt:    request.IssuedAt.UTC(),
			recordedAt:  now,
		}
		if err := insertOperationReceipt(ctx, tx, aborted); err != nil {
			return err
		}
		outcome = aborted.outcome()
		return nil
	})
	if err != nil {
		return storagev1.OperationOutcome{}, err
	}
	return outcome, nil
}

// PruneOperationReceipts implements storagev1.OperationReceiptStore. It
// removes the oldest receipts recorded before the retention cutoff on the
// database clock.
func (s *Store) PruneOperationReceipts(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		return 0, storagev1.ValidationErrorf("operation receipt prune limit must be at least 1")
	}
	var removed int
	err := s.inTx(ctx, s.main, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return fmt.Errorf("read the database clock: %w", err)
		}
		cutoff, err := encodeTime(now.Add(-receiptRetention))
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM operation_receipts WHERE operation_id IN (
			SELECT operation_id FROM operation_receipts WHERE recorded_at < $1 ORDER BY recorded_at LIMIT $2)`,
			cutoff, limit)
		if err != nil {
			return fmt.Errorf("prune operation receipts: %w", err)
		}
		removed = int(tag.RowsAffected())
		return nil
	})
	if err != nil {
		return 0, err
	}
	return removed, nil
}
