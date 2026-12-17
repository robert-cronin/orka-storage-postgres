package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeReceipts is a dataset of expired receipts that records how it is
// pruned.
type fakeReceipts struct {
	mu      sync.Mutex
	expired int
	err     error
	// hang makes a prune wait for its context to end.
	hang  bool
	calls []pruneCall
}

type pruneCall struct {
	at    time.Time
	limit int
}

func (f *fakeReceipts) PruneOperationReceipts(ctx context.Context, limit int) (int, error) {
	f.mu.Lock()
	f.calls = append(f.calls, pruneCall{at: time.Now(), limit: limit})
	hang, err := f.hang, f.err
	removed := min(limit, f.expired)
	if !hang && err == nil {
		f.expired -= removed
	}
	f.mu.Unlock()
	if hang {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	if err != nil {
		return 0, err
	}
	return removed, nil
}

func (f *fakeReceipts) set(change func(*fakeReceipts)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

func (f *fakeReceipts) pruneCalls() []pruneCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pruneCall(nil), f.calls...)
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// A pass starts between minPassWait and maxPassWait after the pruner starts
// or its last pass ends. A test that sleeps until afterNextPass past such a
// moment therefore finds exactly one more pass run, and done unless it met
// a batch that hangs.
const (
	minPassWait   = 45 * time.Second
	maxPassWait   = 75 * time.Second
	afterNextPass = 80 * time.Second
)

// sleepUntil sleeps until d after from.
func sleepUntil(from time.Time, d time.Duration) {
	time.Sleep(time.Until(from.Add(d)))
	synctest.Wait()
}

// startPruner runs pruner in the test's bubble and returns a function that
// stops it and waits for it.
func startPruner(t *testing.T, pruner *receiptPruner) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		pruner.run(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}

// A pass removes the expired receipts in batches of the configured size,
// pausing between them, and ends at the first batch that comes back short.
// The next pass starts about an interval later.
func TestThePrunerDrainsExpiredReceiptsInSmallBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		receipts := &fakeReceipts{expired: 60}
		pruner := newReceiptPruner(receipts, time.Minute, 25, discardLogger())
		started := time.Now()
		stop := startPruner(t, pruner)
		defer stop()

		sleepUntil(started, minPassWait-time.Millisecond)
		require.Empty(t, receipts.pruneCalls(), "no pass starts before three quarters of the interval")
		sleepUntil(started, afterNextPass)
		calls := receipts.pruneCalls()
		require.Len(t, calls, 3, "two full batches and the short one that ends the pass")
		for _, call := range calls {
			require.Equal(t, 25, call.limit)
		}
		require.LessOrEqual(t, calls[0].at.Sub(started), maxPassWait, "a pass starts within five quarters of the interval")
		require.Equal(t, receiptPrunePause, calls[1].at.Sub(calls[0].at), "the batches of a pass are a pause apart")
		require.Equal(t, receiptPrunePause, calls[2].at.Sub(calls[1].at))
		require.EqualValues(t, 60, pruner.pruned.Load())
		require.EqualValues(t, 1, pruner.passes.Load())
		require.Zero(t, pruner.failures.Load())

		receipts.set(func(f *fakeReceipts) { f.expired = 25 })
		sleepUntil(calls[2].at, afterNextPass)
		calls = receipts.pruneCalls()
		require.Len(t, calls, 5, "a batch that comes back full is followed by another, which finds nothing")
		require.GreaterOrEqual(t, calls[3].at.Sub(calls[2].at), minPassWait, "passes are about an interval apart")
		require.EqualValues(t, 85, pruner.pruned.Load())
		require.EqualValues(t, 2, pruner.passes.Load())
	})
}

// The pruner stops when its context ends: while it waits for the next pass,
// between the batches of a pass, and during a batch.
func TestThePrunerStopsWhenItsContextEnds(t *testing.T) {
	t.Run("between passes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			receipts := &fakeReceipts{}
			stop := startPruner(t, newReceiptPruner(receipts, time.Minute, 25, discardLogger()))
			time.Sleep(minPassWait / 2)
			stop()
			time.Sleep(10 * time.Minute)
			require.Empty(t, receipts.pruneCalls())
		})
	})
	t.Run("between batches", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			receipts := &fakeReceipts{expired: 1 << 30}
			pruner := newReceiptPruner(receipts, time.Minute, 25, discardLogger())
			started := time.Now()
			stop := startPruner(t, pruner)
			sleepUntil(started, afterNextPass)
			stop()
			calls := len(receipts.pruneCalls())
			require.Positive(t, calls)
			time.Sleep(10 * time.Minute)
			require.Len(t, receipts.pruneCalls(), calls, "a stopped pruner starts no further batch")
			require.Zero(t, pruner.passes.Load(), "the pass did not reach its end")
			require.Zero(t, pruner.failures.Load())
		})
	})
	t.Run("during a batch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			receipts := &fakeReceipts{hang: true}
			pruner := newReceiptPruner(receipts, time.Minute, 25, discardLogger())
			stop := startPruner(t, pruner)
			for len(receipts.pruneCalls()) == 0 {
				sleepUntil(time.Now(), time.Second)
			}
			stop()
			require.Len(t, receipts.pruneCalls(), 1)
			require.Zero(t, pruner.failures.Load(), "a batch the shutdown ended is not a failure")
		})
	})
}

// An error ends a pass and is counted; the next pass tries again. A batch
// that does not finish is given up after its timeout, so it does not hold a
// connection for good.
func TestThePrunerTriesAgainAfterAFailedPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		receipts := &fakeReceipts{expired: 10, err: errors.New("the database is unavailable")}
		pruner := newReceiptPruner(receipts, time.Minute, 25, discardLogger())
		started := time.Now()
		stop := startPruner(t, pruner)
		defer stop()

		sleepUntil(started, afterNextPass)
		calls := receipts.pruneCalls()
		require.Len(t, calls, 1, "a failed batch ends its pass")
		require.EqualValues(t, 1, pruner.failures.Load())
		require.Zero(t, pruner.passes.Load())

		receipts.set(func(f *fakeReceipts) { f.err, f.hang = nil, true })
		sleepUntil(calls[0].at, maxPassWait+receiptPruneTimeout+time.Second)
		calls = receipts.pruneCalls()
		require.Len(t, calls, 2)
		require.EqualValues(t, 2, pruner.failures.Load(), "a batch that outlasts its timeout fails")

		receipts.set(func(f *fakeReceipts) { f.hang = false })
		sleepUntil(calls[1].at.Add(receiptPruneTimeout), afterNextPass)
		require.Len(t, receipts.pruneCalls(), 3)
		require.EqualValues(t, 10, pruner.pruned.Load())
		require.EqualValues(t, 1, pruner.passes.Load())
	})
}

// A pruner without an interval or a batch size runs nothing: the zero
// interval is how an operator leaves pruning to another process.
func TestThePrunerIsOffWithoutAnInterval(t *testing.T) {
	for _, pruner := range []*receiptPruner{
		newReceiptPruner(&fakeReceipts{}, 0, 25, discardLogger()),
		newReceiptPruner(&fakeReceipts{}, time.Minute, 0, discardLogger()),
	} {
		require.False(t, pruner.enabled())
		pruner.run(t.Context())
	}
	require.True(t, newReceiptPruner(&fakeReceipts{}, defaultReceiptPruneInterval, defaultReceiptPruneBatch, discardLogger()).enabled())
	require.Less(t, defaultReceiptPruneBatch, 30, "a batch stays below the size at which its predicate locks cover the whole index")
}
