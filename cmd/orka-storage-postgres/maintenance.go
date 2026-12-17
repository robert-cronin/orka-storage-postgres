package main

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// Operation receipt pruning. Every write leaves a receipt, and nothing
// else removes one: Orka's own maintenance loop prunes only its embedded
// SQLite store, never a storage adapter. So the adapter prunes its dataset.
const (
	defaultReceiptPruneInterval = time.Minute
	// defaultReceiptPruneBatch is how many receipts one transaction removes.
	// The transaction reads each receipt it removes through the primary key,
	// and every write inserts into that index. On PostgreSQL 17 with its
	// default max_pred_locks_per_relation, a batch of 30 holds predicate
	// locks on single index pages; at 50 they become one lock on the whole
	// index, and at 200 one on the table, which conflicts with every
	// concurrent write.
	defaultReceiptPruneBatch = 25
	// receiptPrunePause separates the batches of one pass, so a backlog is
	// removed at a bounded rate: one to two thousand receipts a second with
	// the default batch, by how long the database takes over each.
	receiptPrunePause = 10 * time.Millisecond
	// receiptPruneTimeout bounds one batch, so a batch that cannot finish
	// does not keep a connection of the main pool.
	receiptPruneTimeout = 30 * time.Second
)

// operationReceiptStore is the part of the Store the pruner calls.
type operationReceiptStore interface {
	PruneOperationReceipts(ctx context.Context, limit int) (int, error)
}

// receiptPruner removes expired operation receipts from the dataset in
// small batches, on an interval.
type receiptPruner struct {
	store    operationReceiptStore
	interval time.Duration
	batch    int
	logger   *slog.Logger

	// pruned counts the receipts removed, passes the passes that ran to
	// their end and failures the passes an error ended.
	pruned   atomic.Int64
	passes   atomic.Int64
	failures atomic.Int64
}

func newReceiptPruner(store operationReceiptStore, interval time.Duration, batch int, logger *slog.Logger) *receiptPruner {
	return &receiptPruner{store: store, interval: interval, batch: batch, logger: logger}
}

// enabled reports whether the pruner has anything to run: an interval and a
// batch size.
func (p *receiptPruner) enabled() bool {
	return p.interval > 0 && p.batch > 0
}

// run prunes until ctx ends. Each pass starts a varying time after the
// last, between three and five quarters of the interval, so the replicas of
// an adapter do not all prune the same receipts at once.
func (p *receiptPruner) run(ctx context.Context) {
	if !p.enabled() {
		return
	}
	for {
		if !wait(ctx, p.interval*3/4+rand.N(p.interval/2+1)) {
			return
		}
		p.pass(ctx)
	}
}

// pass removes the receipts that have expired, a batch at a time with a
// pause between batches, until a batch comes back short. An error ends the
// pass; the next one tries again.
func (p *receiptPruner) pass(ctx context.Context) {
	for {
		removed, err := p.pruneBatch(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			p.failures.Add(1)
			p.logger.WarnContext(ctx, "pruning operation receipts failed; the next pass tries again", "error", err)
			return
		}
		p.pruned.Add(int64(removed))
		if removed < p.batch {
			p.passes.Add(1)
			return
		}
		if !wait(ctx, receiptPrunePause) {
			return
		}
	}
}

func (p *receiptPruner) pruneBatch(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, receiptPruneTimeout)
	defer cancel()
	return p.store.PruneOperationReceipts(ctx, p.batch)
}

// wait waits for d, and reports false if ctx ended first.
func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
