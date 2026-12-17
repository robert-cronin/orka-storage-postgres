package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The adapter's own metrics: its connection pools, the transactions it ran
// again and its receipt pruning. adapterkit serves the metrics of the calls
// on the probe address and has no way to add to them, so these are served
// from --metrics-address.

// namedPool is a connection pool and the name its metrics carry.
type namedPool struct {
	name string
	pool *pgxpool.Pool
}

// metricsSource is what the metrics are read from, at each scrape.
type metricsSource struct {
	retries func() int64
	pruner  *receiptPruner
	pools   []namedPool
}

// poolMetrics is one pool's statistics. pgxpool counts them as it works, so
// reading them costs a scrape a lock and no call any work.
type poolMetrics struct {
	name                    string
	acquires                int64
	acquireSeconds          float64
	emptyAcquires           int64
	emptyAcquireWaitSeconds float64
	canceledAcquires        int64
	acquired                int32
	idle                    int32
	constructing            int32
	maxConns                int32
	opened                  int64
	closedForLifetime       int64
	closedForIdleness       int64
}

// adapterMetrics is one reading of the adapter's metrics.
type adapterMetrics struct {
	retries       int64
	pools         []poolMetrics
	pruned        int64
	prunePasses   int64
	pruneFailures int64
}

func (s metricsSource) read() adapterMetrics {
	metrics := adapterMetrics{
		retries: s.retries(), pruned: s.pruner.pruned.Load(), prunePasses: s.pruner.passes.Load(),
		pruneFailures: s.pruner.failures.Load(),
	}
	for _, named := range s.pools {
		stat := named.pool.Stat()
		metrics.pools = append(metrics.pools, poolMetrics{
			name:                    named.name,
			acquires:                stat.AcquireCount(),
			acquireSeconds:          stat.AcquireDuration().Seconds(),
			emptyAcquires:           stat.EmptyAcquireCount(),
			emptyAcquireWaitSeconds: stat.EmptyAcquireWaitTime().Seconds(),
			canceledAcquires:        stat.CanceledAcquireCount(),
			acquired:                stat.AcquiredConns(),
			idle:                    stat.IdleConns(),
			constructing:            stat.ConstructingConns(),
			maxConns:                stat.MaxConns(),
			opened:                  stat.NewConnsCount(),
			closedForLifetime:       stat.MaxLifetimeDestroyCount(),
			closedForIdleness:       stat.MaxIdleDestroyCount(),
		})
	}
	return metrics
}

// exposition returns m in the Prometheus text format.
func (m adapterMetrics) exposition() string {
	var out strings.Builder
	family := func(name, kind, help string) {
		fmt.Fprintf(&out, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
	}
	perPool := func(name, kind, help string, value func(poolMetrics) string) {
		family(name, kind, help)
		for _, pool := range m.pools {
			fmt.Fprintf(&out, "%s{pool=%q} %s\n", name, pool.name, value(pool))
		}
	}
	count := func(value int64) string { return strconv.FormatInt(value, 10) }
	seconds := func(value float64) string { return strconv.FormatFloat(value, 'g', -1, 64) }

	family("orka_storage_postgres_transaction_retries_total", "counter",
		"Transactions run again after a serialization failure or deadlock.")
	fmt.Fprintf(&out, "orka_storage_postgres_transaction_retries_total %d\n", m.retries)

	perPool("orka_storage_postgres_pool_acquires_total", "counter", "Connections acquired from the pool.",
		func(p poolMetrics) string { return count(p.acquires) })
	perPool("orka_storage_postgres_pool_acquire_seconds_total", "counter", "Time spent acquiring connections from the pool.",
		func(p poolMetrics) string { return seconds(p.acquireSeconds) })
	perPool("orka_storage_postgres_pool_empty_acquires_total", "counter",
		"Acquires that found every connection in use and waited for one.",
		func(p poolMetrics) string { return count(p.emptyAcquires) })
	perPool("orka_storage_postgres_pool_empty_acquire_wait_seconds_total", "counter",
		"Time acquires spent waiting for a connection because every one was in use.",
		func(p poolMetrics) string { return seconds(p.emptyAcquireWaitSeconds) })
	perPool("orka_storage_postgres_pool_canceled_acquires_total", "counter",
		"Acquires that ended because the call was canceled or reached its time limit.",
		func(p poolMetrics) string { return count(p.canceledAcquires) })

	family("orka_storage_postgres_pool_connections", "gauge", "Connections of the pool, by state.")
	for _, pool := range m.pools {
		for _, state := range []struct {
			name  string
			conns int32
		}{{"acquired", pool.acquired}, {"idle", pool.idle}, {"constructing", pool.constructing}} {
			fmt.Fprintf(&out, "orka_storage_postgres_pool_connections{pool=%q,state=%q} %d\n", pool.name, state.name, state.conns)
		}
	}
	perPool("orka_storage_postgres_pool_max_connections", "gauge", "Connections the pool may open.",
		func(p poolMetrics) string { return count(int64(p.maxConns)) })
	perPool("orka_storage_postgres_pool_connections_opened_total", "counter", "Connections the pool opened.",
		func(p poolMetrics) string { return count(p.opened) })
	family("orka_storage_postgres_pool_connections_closed_total", "counter",
		"Connections the pool closed, by reason: their lifetime ended or they sat idle.")
	for _, pool := range m.pools {
		fmt.Fprintf(&out, "orka_storage_postgres_pool_connections_closed_total{pool=%q,reason=\"lifetime\"} %d\n",
			pool.name, pool.closedForLifetime)
		fmt.Fprintf(&out, "orka_storage_postgres_pool_connections_closed_total{pool=%q,reason=\"idle\"} %d\n",
			pool.name, pool.closedForIdleness)
	}

	family("orka_storage_postgres_receipts_pruned_total", "counter", "Expired operation receipts the adapter removed.")
	fmt.Fprintf(&out, "orka_storage_postgres_receipts_pruned_total %d\n", m.pruned)
	family("orka_storage_postgres_receipt_prune_passes_total", "counter",
		"Pruning passes that removed every expired operation receipt.")
	fmt.Fprintf(&out, "orka_storage_postgres_receipt_prune_passes_total %d\n", m.prunePasses)
	family("orka_storage_postgres_receipt_prune_failures_total", "counter", "Pruning passes an error ended.")
	fmt.Fprintf(&out, "orka_storage_postgres_receipt_prune_failures_total %d\n", m.pruneFailures)
	return out.String()
}

// serveMetrics serves the metrics of source at /metrics on listener until
// ctx ends.
func serveMetrics(ctx context.Context, listener net.Listener, source metricsSource, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, source.read().exposition())
	})
	server := &http.Server{
		Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: time.Minute,
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	logger.InfoContext(ctx, "serving adapter metrics", "address", listener.Addr().String())
	select {
	case err := <-served:
		if !errors.Is(err, http.ErrServerClosed) {
			logger.ErrorContext(ctx, "the metrics server stopped", "error", err)
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}
}
