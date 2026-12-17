package pgstore_test

// TestPerfPagination times the first page and a deep page of every list
// that pages by an opaque cursor, on the dataset TestPerfSeed seeds. It is
// part of the performance harness in perf_test.go, takes the same knobs and
// skips unless ORKA_PERF=1:
//
//	ORKA_PERF=1 ORKA_PERF_KEEP=1 ORKA_PERF_SCALE=0.25 ORKA_PERF_EXPLAIN=1 \
//	  go test ./internal/pgstore -run 'TestPerfPagination' -count=1 -v
//
// A cursor is the provider's own, so the harness cannot make one: it reads
// the pages before the deep one, outside the timed read, and keeps the
// cursor the last of them returned.

import (
	"context"
	"fmt"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// perfPaginationDeepPage is how deep the deep page of each list is.
const perfPaginationDeepPage = 50

// perfPaginationList reads the page of a list after cursor: how many records
// it holds, and the cursor of the page after it.
type perfPaginationList func(ctx context.Context, cursor string) (int, string, error)

func perfPaginationPage[T any](items []T, next string, err error) (int, string, error) {
	return len(items), next, err
}

// perfPaginationWalkTo reads the pages of list before page number deep and
// returns the cursor of that page, or of the last page that holds a record
// when the list ends sooner, with that page's number.
func perfPaginationWalkTo(t *testing.T, name string, deep int, list perfPaginationList) (int, string) {
	t.Helper()
	page, cursor := 1, ""
	for page < deep {
		_, next, err := list(t.Context(), cursor)
		if err != nil {
			t.Fatalf("walk the pages of %s: %v", name, err)
		}
		if next == "" {
			break
		}
		// A full last page has a cursor too, of a page that holds nothing.
		if n, _, err := list(t.Context(), next); err != nil || n == 0 {
			if err != nil {
				t.Fatalf("walk the pages of %s: %v", name, err)
			}
			break
		}
		page, cursor = page+1, next
	}
	return page, cursor
}

// perfPaginationReads are the first and the deep page of each paged list.
func perfPaginationReads(t *testing.T, d *perfDataset) []perfRead {
	t.Helper()
	store, ns := d.store, perfNamespace(0)
	const findingLimit, runLimit, monitorLimit, sliceLimit, droppedLimit = 50, 20, 20, 10, 20
	findings := func(filter storagev1.FindingFilter) perfPaginationList {
		filter.Namespace, filter.Limit = ns, findingLimit
		return func(ctx context.Context, cursor string) (int, string, error) {
			filter.Cursor = cursor
			return perfPaginationPage(store.ListFindings(ctx, filter))
		}
	}
	lists := []struct {
		name string
		list perfPaginationList
	}{
		{"ListFindings repo", findings(storagev1.FindingFilter{RepositoryScan: perfMainRepo})},
		{"ListFindings repo, recommended", findings(storagev1.FindingFilter{RepositoryScan: perfMainRepo, Recommended: true})},
		{"ListFindings repo, with duplicates", findings(storagev1.FindingFilter{RepositoryScan: perfMainRepo, IncludeDuplicates: true})},
		{"ListFindings namespace", findings(storagev1.FindingFilter{})},
		{"ListScanRuns", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListScanRuns(ctx, ns, perfMainRepo, runLimit, cursor))
		}},
		{"ListReviewSlices", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListReviewSlices(ctx, storagev1.ReviewSliceFilter{
				Namespace: ns, RepositoryScan: perfMainRepo, Limit: sliceLimit, Cursor: cursor}))
		}},
		{"ListDroppedFindings repo", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListDroppedFindings(ctx, storagev1.DroppedFindingFilter{
				Namespace: ns, RepositoryScan: perfMainRepo, Limit: droppedLimit, Cursor: cursor}))
		}},
		{"ListMonitorRuns", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListMonitorRuns(ctx, storagev1.MonitorRunFilter{Namespace: ns, Limit: monitorLimit, Cursor: cursor}))
		}},
		{"ListMonitorRuns oldest first", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListMonitorRuns(ctx, storagev1.MonitorRunFilter{
				Namespace: ns, OldestFirst: true, Limit: monitorLimit, Cursor: cursor}))
		}},
		{"ListMonitorItems", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListMonitorItems(ctx, storagev1.MonitorItemFilter{Namespace: ns, Limit: monitorLimit, Cursor: cursor}))
		}},
		{"ListWorkActions", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListWorkActions(ctx, storagev1.WorkActionFilter{Namespace: ns, Limit: monitorLimit, Cursor: cursor}))
		}},
		{"ListActionRecords", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListActionRecords(ctx, storagev1.ActionRecordFilter{Namespace: ns, Limit: monitorLimit, Cursor: cursor}))
		}},
		{"ListReviewRecords", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListReviewRecords(ctx, storagev1.ReviewRecordFilter{Namespace: ns, Limit: monitorLimit, Cursor: cursor}))
		}},
		{"ListMonitorEvents", func(ctx context.Context, cursor string) (int, string, error) {
			return perfPaginationPage(store.ListMonitorEvents(ctx, storagev1.MonitorEventFilter{Namespace: ns, Limit: monitorLimit, Cursor: cursor}))
		}},
	}
	reads := make([]perfRead, 0, 2*len(lists))
	for _, l := range lists {
		page, cursor := perfPaginationWalkTo(t, l.name, perfPaginationDeepPage, l.list)
		reads = append(reads, perfRead{l.name + " page 1", func(ctx context.Context) (int, error) {
			n, _, err := l.list(ctx, "")
			return n, err
		}})
		if page > 1 {
			reads = append(reads, perfRead{fmt.Sprintf("%s page %d (deep)", l.name, page), func(ctx context.Context) (int, error) {
				n, _, err := l.list(ctx, cursor)
				return n, err
			}})
		}
	}
	return reads
}

func TestPerfPagination(t *testing.T) {
	cfg := perfLoadConfig(t)
	d := perfSeededDataset(t, cfg)
	reads := perfPaginationReads(t, d)
	rows := make([]string, 0, len(reads))
	for _, read := range reads {
		samples := make([]time.Duration, 0, cfg.iterations)
		records := 0
		for i := range cfg.warmup + cfg.iterations {
			ctx, cancel := context.WithTimeout(t.Context(), perfCallTimeout)
			start := time.Now()
			n, err := read.run(ctx)
			elapsed := time.Since(start)
			cancel()
			if err != nil {
				t.Errorf("%s: %v", read.name, err)
				break
			}
			if records = n; i >= cfg.warmup {
				samples = append(samples, elapsed)
			}
		}
		s := perfSummarize(samples)
		rows = append(rows, fmt.Sprintf("%s\t%d\t%s\t%s\t%s\t%s", read.name, records, perfMS(s.p50), perfMS(s.p95),
			perfMS(s.p99), perfMS(s.max)))
	}
	t.Logf("paged lists on %s (scale %g): %d timed iterations after %d warm-up, one reader\n%s", d.schema, cfg.scale,
		cfg.iterations, cfg.warmup, perfTable("read\trecords\tp50 ms\tp95 ms\tp99 ms\tmax ms\t", rows))
	if cfg.explain {
		perfExplainReads(t, d, reads, cfg.explainReads)
	}
}
