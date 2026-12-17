package pgstore

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/wire/adapterkit"
)

// txMode says whether a transaction may write.
type txMode int

const (
	readOnly txMode = iota
	readWrite
)

// Retry bounds for transactions that end in a serialization failure or a
// deadlock. The call's deadline bounds them too.
const (
	maxAttempts      = 30
	firstRetryDelay  = time.Millisecond
	maxRetryDelay    = 100 * time.Millisecond
	rollbackDeadline = 5 * time.Second
)

// commitError marks an error COMMIT returned, which classifyCommit maps.
type commitError struct{ err error }

func (e commitError) Error() string { return e.err.Error() }
func (e commitError) Unwrap() error { return e.err }

// errRunAgain is what a transaction's function returns to have its
// transaction rolled back and to run again at once in a new one, because it
// must take another path through the same work. It is not a conflict: inTx
// counts no retry for it and does not wait, and it answers it once a call.
var errRunAgain = errors.New("pgstore: run the transaction again")

// inTx runs fn in one SERIALIZABLE transaction on pool and commits it. A
// serialization failure or deadlock anywhere, including a COMMIT the server
// refused, means nothing committed, so fn runs again in a new transaction,
// with backoff, until it succeeds, fails otherwise, or the context or
// attempts run out. fn must therefore change nothing outside the
// transaction. A COMMIT that may have committed is never run again. Errors
// are the contract's: see classify and classifyCommit.
func (s *Store) inTx(ctx context.Context, pool *pgxpool.Pool, mode txMode, fn func(context.Context, pgx.Tx) error) error {
	return s.inTxLed(ctx, pool, mode, nil, fn)
}

// errLeadUnprepared reports that a transaction's lead went out with its
// first statement and the pipeline could not be prepared, so the server ran
// neither.
var errLeadUnprepared = errors.New("pgstore: the transaction's lead was not prepared")

// inTxLed is inTx for a transaction that runs lead before its first
// statement, if lead is not nil: see txLead and attemptTx. The lead goes out
// with fn's first statement. A statement that cannot be prepared keeps the
// whole pipeline from running, the lead included, so the transaction then
// runs again with the lead sent on its own: the lead judges before fn's
// statement is prepared, as if it had run first all along. Like errRunAgain,
// that is not a conflict.
func (s *Store) inTxLed(
	ctx context.Context, pool *pgxpool.Pool, mode txMode, lead *txLead, fn func(context.Context, pgx.Tx) error,
) error {
	options := pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadWrite}
	if mode == readOnly {
		options.AccessMode = pgx.ReadOnly
	}
	delay := firstRetryDelay
	ranAgain, alone := false, false
	for attempt := 1; ; attempt++ {
		err := attemptTx(ctx, pool, options, lead, alone, fn)
		if err == nil {
			return nil
		}
		if errors.Is(err, errRunAgain) && !ranAgain {
			ranAgain = true
			attempt--
			continue
		}
		if errors.Is(err, errLeadUnprepared) && !alone {
			alone = true
			attempt--
			continue
		}
		if commitErr, ok := errors.AsType[commitError](err); ok && mode == readWrite && !commitRefused(commitErr.err) {
			return classifyCommit(ctx, commitErr.err)
		}
		if !retryable(err) {
			// A read-only transaction has nothing to commit: its reads are what
			// failed.
			return classify(ctx, err)
		}
		s.retries.Add(1)
		if attempt == maxAttempts {
			return fmt.Errorf("%w: transaction conflicted %d times: %w", storagev1.ErrUnavailable, attempt, err)
		}
		timer := time.NewTimer(delay/2 + rand.N(delay/2+1))
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("%w: %w", storagev1.ErrUnavailable, ctx.Err())
		case <-timer.C:
		}
		delay = min(2*delay, maxRetryDelay)
	}
}

// attemptTx runs one attempt of a transaction. The transaction's BEGIN goes
// out with its first statement, so it costs no round trip of its own, and so
// does lead, if there is one, unless alone sends it first. The lead judges
// the transaction before fn: what fails the lead is what the attempt
// answers, whatever fn made of the failure of its statements, and a
// transaction in which fn sent nothing sends the lead before it ends.
func attemptTx(
	ctx context.Context, pool *pgxpool.Pool, options pgx.TxOptions, lead *txLead, alone bool,
	fn func(context.Context, pgx.Tx) error,
) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// A connection released inside a transaction is closed, not reused.
	defer conn.Release()
	tx := &pipelinedTx{conn: conn.Conn(), options: options, lead: lead, alone: alone}
	err = fn(ctx, tx)
	if leadErr := tx.settleLead(ctx); leadErr != nil {
		err = leadErr
		if tx.unprepared {
			err = errLeadUnprepared
		}
	}
	if err != nil {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackDeadline)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
		return err
	}
	// The commit is sent even if the caller has gone, so an operation that
	// may have committed settles one way or the other.
	settleCtx, cancel := adapterkit.SettleContext(ctx)
	defer cancel()
	if err := tx.Commit(settleCtx); err != nil {
		return commitError{err: err}
	}
	return nil
}
