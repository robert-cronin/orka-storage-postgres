package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The exposition is the Prometheus text format: each family described and
// typed once, each pool's samples labelled with its name.
func TestMetricsExposition(t *testing.T) {
	text := adapterMetrics{
		retries: 7,
		pools: []poolMetrics{
			{
				name: "main", acquires: 100, acquireSeconds: 1.5, emptyAcquires: 9, emptyAcquireWaitSeconds: 0.25,
				canceledAcquires: 1, acquired: 3, idle: 5, constructing: 1, maxConns: 16, opened: 12, closedForLifetime: 2,
				closedForIdleness: 1,
			},
			{name: "control", acquires: 4, maxConns: 2, idle: 2},
		},
		pruned: 50, prunePasses: 3, pruneFailures: 1,
	}.exposition()

	for _, line := range []string{
		`orka_storage_postgres_transaction_retries_total 7`,
		`orka_storage_postgres_pool_acquires_total{pool="main"} 100`,
		`orka_storage_postgres_pool_acquires_total{pool="control"} 4`,
		`orka_storage_postgres_pool_acquire_seconds_total{pool="main"} 1.5`,
		`orka_storage_postgres_pool_empty_acquires_total{pool="main"} 9`,
		`orka_storage_postgres_pool_empty_acquire_wait_seconds_total{pool="main"} 0.25`,
		`orka_storage_postgres_pool_canceled_acquires_total{pool="main"} 1`,
		`orka_storage_postgres_pool_connections{pool="main",state="acquired"} 3`,
		`orka_storage_postgres_pool_connections{pool="main",state="idle"} 5`,
		`orka_storage_postgres_pool_connections{pool="main",state="constructing"} 1`,
		`orka_storage_postgres_pool_connections{pool="control",state="idle"} 2`,
		`orka_storage_postgres_pool_max_connections{pool="main"} 16`,
		`orka_storage_postgres_pool_max_connections{pool="control"} 2`,
		`orka_storage_postgres_pool_connections_opened_total{pool="main"} 12`,
		`orka_storage_postgres_pool_connections_closed_total{pool="main",reason="lifetime"} 2`,
		`orka_storage_postgres_pool_connections_closed_total{pool="main",reason="idle"} 1`,
		`orka_storage_postgres_receipts_pruned_total 50`,
		`orka_storage_postgres_receipt_prune_passes_total 3`,
		`orka_storage_postgres_receipt_prune_failures_total 1`,
	} {
		require.Contains(t, text, line+"\n")
	}

	sample := regexp.MustCompile(`^(orka_storage_postgres_[a-z_]+)(\{[a-z]+="[a-z]+"(,[a-z]+="[a-z]+")*\})? [0-9.e+-]+$`)
	described := map[string]string{}
	for line := range strings.Lines(strings.TrimSuffix(text, "\n")) {
		line = strings.TrimSuffix(line, "\n")
		if name, found := strings.CutPrefix(line, "# TYPE "); found {
			name, kind, _ := strings.Cut(name, " ")
			require.NotContains(t, described, name, "a family is typed once")
			require.Contains(t, []string{"counter", "gauge"}, kind)
			require.Equal(t, kind == "counter", strings.HasSuffix(name, "_total"), "%s: counters, and only counters, end in _total", name)
			described[name] = kind
			continue
		}
		if strings.HasPrefix(line, "# HELP ") {
			continue
		}
		match := sample.FindStringSubmatch(line)
		require.NotNil(t, match, "not a sample: %q", line)
		require.Contains(t, described, match[1], "a sample follows its family's type")
	}
	require.Len(t, described, 13)
}

// metricValue returns the value of the sample line names in text.
func metricValue(t *testing.T, text, sample string) float64 {
	t.Helper()
	for line := range strings.Lines(text) {
		if value, found := strings.CutPrefix(strings.TrimSuffix(line, "\n"), sample+" "); found {
			parsed, err := strconv.ParseFloat(value, 64)
			require.NoError(t, err)
			return parsed
		}
	}
	t.Fatalf("no sample %s in:\n%s", sample, text)
	return 0
}

// scrape returns what url serves, or "" when it cannot be read.
func scrape(client *http.Client, url string) string {
	response, err := client.Get(url)
	if err != nil {
		return ""
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK {
		return ""
	}
	return string(body)
}

// With --metrics-address the adapter serves its pools' statistics, its
// retry count and its pruning counters. The pools open their minimum
// connections without waiting for a call, and the pruner runs against the
// dataset on its interval. Both stop with the adapter.
func TestTheAdapterServesItsOwnMetricsAndPrunes(t *testing.T) {
	probeAddress, metricsAddress := freeAddress(t), freeAddress(t)
	args := append(serveArgs(t), "--probe-address", probeAddress, "--bearer-token-dir", bearerTokenDir(t),
		"--metrics-address", metricsAddress, "--max-conns", "6", "--min-conns", "3", "--receipt-prune-interval", "200ms")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var logs lockedBuffer
	done := make(chan error, 1)
	go func() { done <- run(ctx, args, io.Discard, slog.New(slog.NewJSONHandler(&logs, nil))) }()

	client := &http.Client{Timeout: time.Second}
	var text string
	require.Eventually(t, func() bool {
		select {
		case err := <-done:
			t.Fatalf("the adapter stopped: %v\n%s", err, logs.String())
		default:
		}
		text = scrape(client, "http://"+metricsAddress+"/metrics")
		if text == "" || readyStatus(client, "http://"+probeAddress+"/readyz") != http.StatusOK {
			return false
		}
		warm := metricValue(t, text, `orka_storage_postgres_pool_connections{pool="main",state="idle"}`) +
			metricValue(t, text, `orka_storage_postgres_pool_connections{pool="main",state="acquired"}`)
		return warm >= 3 && metricValue(t, text, `orka_storage_postgres_receipt_prune_passes_total`) >= 2
	}, time.Minute, 50*time.Millisecond, "the main pool keeps three connections and the pruner has run twice:\n%s\n%s", text, logs.String())

	require.EqualValues(t, 6, metricValue(t, text, `orka_storage_postgres_pool_max_connections{pool="main"}`))
	require.EqualValues(t, 2, metricValue(t, text, `orka_storage_postgres_pool_max_connections{pool="control"}`))
	require.EqualValues(t, defaultReadMaxConns, metricValue(t, text, `orka_storage_postgres_pool_max_connections{pool="read"}`),
		"the read pool is served unless --read-max-conns=0")
	require.Positive(t, metricValue(t, text, `orka_storage_postgres_pool_acquires_total{pool="control"}`),
		"the readiness check ran on the control pool")
	require.Positive(t, metricValue(t, text, `orka_storage_postgres_pool_acquires_total{pool="main"}`), "the pruner ran on the main pool")
	require.Zero(t, metricValue(t, text, `orka_storage_postgres_receipt_prune_failures_total`), logs.String())
	require.Zero(t, metricValue(t, text, `orka_storage_postgres_receipts_pruned_total`), "a new dataset has no expired receipt")
	require.Zero(t, metricValue(t, text, `orka_storage_postgres_transaction_retries_total`))

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Minute):
		t.Fatal("the adapter did not stop")
	}
	require.Empty(t, scrape(client, "http://"+metricsAddress+"/metrics"), "the metrics server stopped with the adapter")
}

// A metrics address the adapter cannot listen on stops it at startup.
func TestAMetricsAddressInUseStopsTheAdapter(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = listener.Close() }()
	args := append(serveArgs(t), "--probe-address", freeAddress(t), "--bearer-token-dir", bearerTokenDir(t),
		"--metrics-address", listener.Addr().String())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	err = run(ctx, args, io.Discard, discardLogger())
	require.ErrorContains(t, err, "listen for metrics")
}
