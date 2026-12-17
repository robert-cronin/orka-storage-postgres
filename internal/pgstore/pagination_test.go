package pgstore_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// The keyset lists page by the sort key of a page's last record. These tests
// store records that tie on the time a list orders by, one nanosecond apart
// between groups, and check that pages of every size hold each record once,
// in the list's order.

const (
	pagedRecords = 7
	pagedRepo    = "repo-a"
	pagedRun     = "run-1"
)

var pagedBase = time.Date(2031, 3, 4, 5, 6, 7, 0, time.UTC)

// pagedAt is the list time of record i: records 0 to 2 tie, as do 3 to 5.
func pagedAt(i int) time.Time { return pagedBase.Add(time.Duration(i / 3)) }

// pagedOtherAt is a time of record i that its list does not order by. It
// runs against the list's order, so a cursor built from it loses records.
func pagedOtherAt(i int) time.Time { return pagedBase.Add(time.Duration(100-i) * time.Hour) }

// pagedID is the ID of record i. IDs do not follow the order records are
// stored in, so ties are not broken by it.
func pagedID(prefix string, i int) string { return prefix + "-" + strconv.Itoa(i*5%pagedRecords) }

// pagedList reads the page of at most limit records after cursor, as the
// identities of its records and the next page's cursor.
type pagedList func(limit int, cursor string) ([]string, string, error)

// identities maps a page of records to their identities, passing the
// cursor and error of the list call through.
func identities[T any](identity func(T) string) func([]T, string, error) ([]string, string, error) {
	return func(records []T, next string, err error) ([]string, string, error) {
		ids := make([]string, 0, len(records))
		for _, record := range records {
			ids = append(ids, identity(record))
		}
		return ids, next, err
	}
}

// newestFirst is the order of the stored records of these prefixes in a
// list that orders by time and then ID, both descending.
func newestFirst(prefixes ...string) []string {
	type record struct {
		at time.Time
		id string
	}
	records := make([]record, 0, pagedRecords*len(prefixes))
	for _, prefix := range prefixes {
		for i := range pagedRecords {
			records = append(records, record{pagedAt(i), pagedID(prefix, i)})
		}
	}
	slices.SortFunc(records, func(a, b record) int { return cmp.Or(b.at.Compare(a.at), cmp.Compare(b.id, a.id)) })
	ids := make([]string, 0, len(records))
	for _, r := range records {
		ids = append(ids, r.id)
	}
	return ids
}

// requireKeysetPages checks that list holds want, in order, whatever the
// page size: a full page carries a cursor, a short page ends the list, and
// no record is repeated or skipped where records tie.
func requireKeysetPages(t *testing.T, name string, want []string, list pagedList) {
	t.Helper()
	whole, next, err := list(len(want)+1, "")
	require.NoError(t, err, name)
	require.Equal(t, want, whole, "%s in one page", name)
	require.Empty(t, next, "%s: a short page ends the list", name)
	for limit := 1; limit <= len(want); limit++ {
		var got []string
		cursor := ""
		for pages := 0; ; pages++ {
			require.LessOrEqual(t, pages, len(want), "%s at limit %d terminates", name, limit)
			page, next, err := list(limit, cursor)
			require.NoError(t, err, "%s at limit %d", name, limit)
			require.LessOrEqual(t, len(page), limit, "%s at limit %d", name, limit)
			got = append(got, page...)
			if len(page) < limit {
				require.Empty(t, next, "%s at limit %d: a short page ends the list", name, limit)
				break
			}
			require.NotEmpty(t, next, "%s at limit %d: a full page has a next cursor", name, limit)
			require.NotEqual(t, cursor, next, "%s at limit %d: the cursor advances", name, limit)
			cursor = next
		}
		require.Equal(t, want, got, "%s in pages of %d", name, limit)
	}
}

// restamps sets times the provider stamps itself, so records tie on them.
type restamps struct {
	statements []string
	args       [][]any
}

// set queues statement, whose first argument is the time and whose others
// are key, and which changes one row.
func (r *restamps) set(statement string, at time.Time, key ...any) {
	r.statements = append(r.statements, statement)
	r.args = append(r.args, append([]any{at.UTC().Format("2006-01-02T15:04:05.000000000Z")}, key...))
}

func (r *restamps) apply(t *testing.T, store *pgstore.Store) {
	t.Helper()
	require.NoError(t, pgstore.InTxForTest(t.Context(), store, func(ctx context.Context, tx pgx.Tx) error {
		for i, statement := range r.statements {
			tag, err := tx.Exec(ctx, statement, r.args[i]...)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("%s with %v changed %d rows", statement, r.args[i], tag.RowsAffected())
			}
		}
		return nil
	}))
}

func TestMonitorListsPageByKey(t *testing.T) {
	t.Parallel()
	store := newDataset(t)
	epoch := advance(t, store)
	ctx := t.Context()
	write := func(method string) context.Context { return writeContext(t, store, epoch, method) }
	var times restamps
	for i := range pagedRecords {
		at, other := pagedAt(i), pagedOtherAt(i)
		require.NoError(t, store.CreateMonitorRun(write("CreateMonitorRun"), &storagev1.MonitorRun{
			ID: pagedID("run", i), MonitorNamespace: namespace, MonitorName: monitorName, Trigger: "manual",
			Phase: "succeeded", StartedAt: at}))
		require.NoError(t, store.CreateWorkAction(write("CreateWorkAction"), &storagev1.WorkAction{
			ID: pagedID("action", i), MonitorNamespace: namespace, MonitorName: monitorName,
			Status: storagev1.WorkActionStatusQueued, DedupeKey: pagedID("dedupe", i), CreatedAt: other}))
		times.set(`UPDATE work_actions SET updated_at = $1 WHERE id = $2`, at, pagedID("action", i))
		require.NoError(t, store.CreateImplementationJob(write("CreateImplementationJob"), &storagev1.ImplementationJob{
			ID: pagedID("implementation", i), MonitorNamespace: namespace, MonitorName: monitorName, CreatedAt: other}))
		times.set(`UPDATE implementation_jobs SET updated_at = $1 WHERE id = $2`, at, pagedID("implementation", i))
		require.NoError(t, store.CreateRepairJob(write("CreateRepairJob"), &storagev1.RepairJob{
			ID: pagedID("repair", i), MonitorNamespace: namespace, MonitorName: monitorName, CreatedAt: other}))
		times.set(`UPDATE repair_jobs SET updated_at = $1 WHERE id = $2`, at, pagedID("repair", i))
		require.NoError(t, store.CreateReviewPublishRecord(write("CreateReviewPublishRecord"), &storagev1.ReviewPublishRecord{
			ID: pagedID("publish", i), MonitorNamespace: namespace, MonitorName: monitorName, ItemKind: "pull_request",
			ItemNumber: int64(i + 1), Phase: "started", CreatedAt: other, UpdatedAt: at}))
		require.NoError(t, store.CreateActionRecord(write("CreateActionRecord"), &storagev1.ActionRecord{
			ID: pagedID("record", i), MonitorNamespace: namespace, MonitorName: monitorName, Kind: "pull_request",
			ActionKind: "review", CreatedAt: at}))
		require.NoError(t, store.CreateReviewRecord(write("CreateReviewRecord"), &storagev1.ReviewRecord{
			ID: pagedID("review", i), MonitorNamespace: namespace, MonitorName: monitorName, CreatedAt: at}))
		require.NoError(t, store.CreateCommandEvent(write("CreateCommandEvent"), &storagev1.CommandEvent{
			ID: pagedID("command", i), MonitorNamespace: namespace, MonitorName: monitorName,
			DedupeKey: pagedID("command", i), CommentID: strconv.Itoa(i + 1), CreatedAt: at}))
		for _, mutationNamespace := range []string{namespace, "tenant-b"} {
			require.NoError(t, store.CreateGitHubMutationRecord(write("CreateGitHubMutationRecord"), &storagev1.GitHubMutationRecord{
				ID: pagedID("mutation-"+mutationNamespace, i), MonitorNamespace: mutationNamespace, MonitorName: monitorName,
				Operation: "comment", CreatedAt: at}))
		}
		require.NoError(t, store.CreateMonitorEvent(write("CreateMonitorEvent"), &storagev1.MonitorEvent{
			ID: pagedID("event", i), MonitorNamespace: namespace, MonitorName: monitorName, EventType: "observed",
			CreatedAt: at}))
	}
	times.apply(t, store)

	oldestFirst := newestFirst("run")
	slices.Reverse(oldestFirst)
	everyNamespace := newestFirst("mutation-"+namespace, "mutation-tenant-b")

	lists := []struct {
		name string
		want []string
		list pagedList
	}{
		{"ListMonitorRuns", newestFirst("run"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(r storagev1.MonitorRun) string { return r.ID })(store.ListMonitorRuns(ctx,
				storagev1.MonitorRunFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListMonitorRuns oldest first", oldestFirst, func(limit int, cursor string) ([]string, string, error) {
			return identities(func(r storagev1.MonitorRun) string { return r.ID })(store.ListMonitorRuns(ctx,
				storagev1.MonitorRunFilter{Namespace: namespace, OldestFirst: true, Limit: limit, Cursor: cursor}))
		}},
		{"ListMonitorRuns of one monitor", newestFirst("run"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(r storagev1.MonitorRun) string { return r.ID })(store.ListMonitorRuns(ctx,
				storagev1.MonitorRunFilter{Namespace: namespace, MonitorName: monitorName, Phase: "succeeded",
					Limit: limit, Cursor: cursor}))
		}},
		{"ListWorkActions", newestFirst("action"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(a storagev1.WorkAction) string { return a.ID })(store.ListWorkActions(ctx,
				storagev1.WorkActionFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListImplementationJobs", newestFirst("implementation"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(j storagev1.ImplementationJob) string { return j.ID })(store.ListImplementationJobs(ctx,
				storagev1.ImplementationJobFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListRepairJobs", newestFirst("repair"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(j storagev1.RepairJob) string { return j.ID })(store.ListRepairJobs(ctx,
				storagev1.RepairJobFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListReviewPublishRecords", newestFirst("publish"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(p storagev1.ReviewPublishRecord) string { return p.ID })(store.ListReviewPublishRecords(ctx,
				storagev1.ReviewPublishRecordFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListActionRecords", newestFirst("record"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(a storagev1.ActionRecord) string { return a.ID })(store.ListActionRecords(ctx,
				storagev1.ActionRecordFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListReviewRecords", newestFirst("review"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(v storagev1.ReviewRecord) string { return v.ID })(store.ListReviewRecords(ctx,
				storagev1.ReviewRecordFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListCommandEvents", newestFirst("command"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(e storagev1.CommandEvent) string { return e.ID })(store.ListCommandEvents(ctx,
				storagev1.CommandEventFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListGitHubMutationRecords", newestFirst("mutation-" + namespace), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(m storagev1.GitHubMutationRecord) string { return m.ID })(store.ListGitHubMutationRecords(ctx,
				storagev1.GitHubMutationRecordFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListGitHubMutationRecords of every namespace", everyNamespace, func(limit int, cursor string) ([]string, string, error) {
			return identities(func(m storagev1.GitHubMutationRecord) string { return m.ID })(store.ListGitHubMutationRecords(ctx,
				storagev1.GitHubMutationRecordFilter{AllNamespaces: true, Operation: "comment", Limit: limit, Cursor: cursor}))
		}},
		{"ListMonitorEvents", newestFirst("event"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(e storagev1.MonitorEvent) string { return e.ID })(store.ListMonitorEvents(ctx,
				storagev1.MonitorEventFilter{Namespace: namespace, EventType: "observed", Limit: limit, Cursor: cursor}))
		}},
	}
	for _, c := range lists {
		requireKeysetPages(t, c.name, c.want, c.list)
		for _, cursor := range []string{"not-a-cursor", "-1", "40"} {
			_, _, err := c.list(2, cursor)
			require.ErrorIs(t, err, storagev1.ErrValidation, "%s with cursor %q", c.name, cursor)
		}
	}
}

// Monitor items order by update time, newest first, and then ascending by
// key, monitor and kind: items of two monitors and two kinds that share a
// key and an update time are each listed once.
func TestMonitorItemsPageByKeyAcrossMonitorsAndKinds(t *testing.T) {
	t.Parallel()
	store := newDataset(t)
	epoch := advance(t, store)
	var times restamps
	type item struct {
		monitor, kind, key string
		at                 time.Time
	}
	items := make([]item, 0, 12)
	for i, key := range []string{"7", "12", "3"} {
		for _, monitor := range []string{"monitor-b", "monitor-a"} {
			for _, kind := range []string{"pull_request", "issue"} {
				// The first two keys tie on the update time.
				items = append(items, item{monitor, kind, key, pagedBase.Add(time.Duration(i / 2))})
			}
		}
	}
	for _, it := range items {
		require.NoError(t, store.UpsertMonitorItem(writeContext(t, store, epoch, "UpsertMonitorItem"), &storagev1.MonitorItem{
			MonitorNamespace: namespace, MonitorName: it.monitor, Kind: it.kind, ItemKey: it.key, State: "open"}))
		times.set(`UPDATE monitor_items SET updated_at = $1 WHERE monitor_name = $2 AND kind = $3 AND item_key = $4`,
			it.at, it.monitor, it.kind, it.key)
	}
	times.apply(t, store)
	identity := func(it item) string { return it.key + "/" + it.monitor + "/" + it.kind }
	want := func(keep func(item) bool) []string {
		kept := slices.DeleteFunc(slices.Clone(items), func(it item) bool { return !keep(it) })
		slices.SortFunc(kept, func(a, b item) int {
			return cmp.Or(b.at.Compare(a.at), cmp.Compare(a.key, b.key), cmp.Compare(a.monitor, b.monitor),
				cmp.Compare(a.kind, b.kind))
		})
		ids := make([]string, 0, len(kept))
		for _, it := range kept {
			ids = append(ids, identity(it))
		}
		return ids
	}
	list := func(filter storagev1.MonitorItemFilter) pagedList {
		return func(limit int, cursor string) ([]string, string, error) {
			filter.Namespace, filter.Limit, filter.Cursor = namespace, limit, cursor
			return identities(func(m storagev1.MonitorItem) string {
				return identity(item{monitor: m.MonitorName, kind: m.Kind, key: m.ItemKey})
			})(store.ListMonitorItems(t.Context(), filter))
		}
	}
	all := want(func(item) bool { return true })
	require.Equal(t, "3/monitor-a/issue", all[0], "the newest item is first")
	require.Equal(t, []string{"12/monitor-a/issue", "12/monitor-a/pull_request", "12/monitor-b/issue"}, all[4:7],
		"keys order as text, then monitors, then kinds")
	requireKeysetPages(t, "ListMonitorItems", all, list(storagev1.MonitorItemFilter{}))
	requireKeysetPages(t, "ListMonitorItems of one kind", want(func(it item) bool { return it.kind == "issue" }),
		list(storagev1.MonitorItemFilter{Kind: "issue", State: "open"}))
	requireKeysetPages(t, "ListMonitorItems of one monitor", want(func(it item) bool { return it.monitor == "monitor-b" }),
		list(storagev1.MonitorItemFilter{MonitorName: "monitor-b"}))

	for _, cursor := range []string{"not-a-cursor", "-1", "40", monitorEventCursor(t, store, epoch)} {
		_, _, err := list(storagev1.MonitorItemFilter{})(2, cursor)
		require.ErrorIs(t, err, storagev1.ErrValidation, "cursor %q", cursor)
	}
}

// monitorEventCursor returns a cursor of the monitor event list, which
// orders by a time and one ID.
func monitorEventCursor(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence) string {
	t.Helper()
	for i := range 2 {
		require.NoError(t, store.CreateMonitorEvent(writeContext(t, store, epoch, "CreateMonitorEvent"), &storagev1.MonitorEvent{
			ID: "cursor-event-" + strconv.Itoa(i), MonitorNamespace: namespace, MonitorName: monitorName,
			EventType: "observed", CreatedAt: pagedBase}))
	}
	_, cursor, err := store.ListMonitorEvents(t.Context(), storagev1.MonitorEventFilter{Namespace: namespace, Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, cursor)
	return cursor
}

func pagedFinding(id, severity, validation, confidence, state string) *storagev1.Finding {
	return &storagev1.Finding{
		ID: id, Namespace: namespace, RepositoryScan: pagedRepo, ScanRunID: pagedRun, Fingerprint: id,
		Title: "Finding " + id, Summary: "summary", Severity: severity, Confidence: confidence,
		ValidationStatus: validation, State: state,
	}
}

func TestSecurityListsPageByKey(t *testing.T) {
	t.Parallel()
	store := newDataset(t)
	epoch := advance(t, store)
	ctx := t.Context()
	write := func(method string) context.Context { return writeContext(t, store, epoch, method) }
	var times restamps
	admitted := make([]string, 0, pagedRecords)
	for i := range pagedRecords {
		at := pagedAt(i)
		run := &storagev1.ScanRun{ID: pagedID("scan", i), Namespace: namespace, RepositoryScan: pagedRepo,
			Phase: "succeeded", StartedAt: pagedOtherAt(i)}
		require.NoError(t, store.CreateScanRun(write("CreateScanRun"), run))
		admitted = append(admitted, run.ID)
		require.NoError(t, store.CreateScanRun(write("CreateScanRun"), &storagev1.ScanRun{ID: pagedID("other-scan", i),
			Namespace: namespace, RepositoryScan: "repo-b", Phase: "succeeded", StartedAt: at}))
		require.NoError(t, store.UpsertReviewSlice(write("UpsertReviewSlice"), &storagev1.ReviewSlice{
			ID: pagedID("slice", i), Namespace: namespace, RepositoryScan: pagedRepo, Source: "deterministic",
			Title: "slice", LastScanRunID: pagedRun, CreatedAt: pagedOtherAt(i)}))
		times.set(`UPDATE security_review_slices SET updated_at = $1 WHERE id = $2`, at, pagedID("slice", i))
		require.NoError(t, store.UpsertFinding(write("UpsertFinding"), pagedFinding(pagedID("finding", i), "high",
			"validated", "high", "open")))
		times.set(`UPDATE security_findings SET updated_at = $1, created_at = $3 WHERE id = $2`, at,
			pagedID("finding", i), pagedOtherAt(i).Format("2006-01-02T15:04:05.000000000Z"))
		require.NoError(t, store.CreateDroppedFinding(write("CreateDroppedFinding"), &storagev1.DroppedFinding{
			ID: pagedID("dropped", i), Namespace: namespace, RepositoryScan: pagedRepo, ScanRunID: pagedRun,
			TaskName: "scan-task", Reason: "low confidence", Layer: "triage", CreatedAt: at}))
	}
	slices.Reverse(admitted)

	duplicate := pagedFinding("finding-45", "high", "validated", "high", "open")
	duplicate.DuplicateOf = pagedID("finding", 0)
	require.NoError(t, store.UpsertFinding(write("UpsertFinding"), duplicate))
	times.set(`UPDATE security_findings SET updated_at = $1 WHERE id = $2`, pagedAt(4), duplicate.ID)
	times.apply(t, store)
	withDuplicate := newestFirst("finding")
	at := slices.Index(withDuplicate, pagedID("finding", 5))
	require.Equal(t, pagedID("finding", 4), withDuplicate[at-1], "records 3 to 5 tie, and the duplicate's ID sorts between two of them")
	require.Less(t, pagedID("finding", 5), duplicate.ID)
	require.Less(t, duplicate.ID, pagedID("finding", 4))
	withDuplicate = slices.Insert(withDuplicate, at, duplicate.ID)

	findings := func(filter storagev1.FindingFilter) pagedList {
		return func(limit int, cursor string) ([]string, string, error) {
			filter.Namespace, filter.Limit, filter.Cursor = namespace, limit, cursor
			return identities(func(f storagev1.Finding) string { return f.ID })(store.ListFindings(ctx, filter))
		}
	}
	lists := []struct {
		name string
		want []string
		list pagedList
	}{
		{"ListScanRuns", admitted, func(limit int, cursor string) ([]string, string, error) {
			return identities(func(r storagev1.ScanRun) string { return r.ID })(
				store.ListScanRuns(ctx, namespace, pagedRepo, limit, cursor))
		}},
		{"ListReviewSlices", newestFirst("slice"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(s storagev1.ReviewSlice) string { return s.ID })(store.ListReviewSlices(ctx,
				storagev1.ReviewSliceFilter{Namespace: namespace, RepositoryScan: pagedRepo, Limit: limit, Cursor: cursor}))
		}},
		{"ListReviewSlices of one status", newestFirst("slice"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(s storagev1.ReviewSlice) string { return s.ID })(store.ListReviewSlices(ctx,
				storagev1.ReviewSliceFilter{Namespace: namespace, RepositoryScan: pagedRepo, Status: "pending",
					LastScanRunID: pagedRun, Limit: limit, Cursor: cursor}))
		}},
		{"ListFindings", newestFirst("finding"), findings(storagev1.FindingFilter{})},
		{"ListFindings of one RepositoryScan", newestFirst("finding"),
			findings(storagev1.FindingFilter{RepositoryScan: pagedRepo, Severity: "high", State: "open"})},
		{"ListFindings with duplicates", withDuplicate, findings(storagev1.FindingFilter{IncludeDuplicates: true})},
		{"ListDroppedFindings", newestFirst("dropped"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(d storagev1.DroppedFinding) string { return d.ID })(store.ListDroppedFindings(ctx,
				storagev1.DroppedFindingFilter{Namespace: namespace, Limit: limit, Cursor: cursor}))
		}},
		{"ListDroppedFindings of one run", newestFirst("dropped"), func(limit int, cursor string) ([]string, string, error) {
			return identities(func(d storagev1.DroppedFinding) string { return d.ID })(store.ListDroppedFindings(ctx,
				storagev1.DroppedFindingFilter{Namespace: namespace, RepositoryScan: pagedRepo, ScanRunID: pagedRun,
					Layer: "triage", ReasonContains: "CONFIDENCE", Limit: limit, Cursor: cursor}))
		}},
	}
	cursors := map[string]string{}
	for _, c := range lists {
		requireKeysetPages(t, c.name, c.want, c.list)
		_, next, err := c.list(2, "")
		require.NoError(t, err)
		cursors[c.name] = next
		for _, cursor := range []string{"not-a-cursor", "-1", "40"} {
			_, _, err := c.list(2, cursor)
			require.ErrorIs(t, err, storagev1.ErrValidation, "%s with cursor %q", c.name, cursor)
		}
	}
	// A cursor names a position in the order of the list that issued it.
	_, _, err := store.ListScanRuns(ctx, namespace, pagedRepo, 2, cursors["ListFindings"])
	require.ErrorIs(t, err, storagev1.ErrValidation, "scan runs refuse a findings cursor")
	_, _, err = findings(storagev1.FindingFilter{})(2, cursors["ListScanRuns"])
	require.ErrorIs(t, err, storagev1.ErrValidation, "findings refuse a scan run cursor")
	_, _, err = findings(storagev1.FindingFilter{Recommended: true})(2, cursors["ListFindings"])
	require.ErrorIs(t, err, storagev1.ErrValidation, "the Recommended order refuses an update-time cursor")
	_, recommended, err := findings(storagev1.FindingFilter{Recommended: true})(2, "")
	require.NoError(t, err)
	require.NotEmpty(t, recommended)
	_, _, err = findings(storagev1.FindingFilter{})(2, recommended)
	require.ErrorIs(t, err, storagev1.ErrValidation, "the update-time order refuses a Recommended cursor")

	empty, next, err := store.ListScanRuns(ctx, "tenant-b", pagedRepo, 3, "")
	require.NoError(t, err)
	require.Empty(t, empty)
	require.Empty(t, next)
}

// The Recommended order ranks severity, validation and confidence before the
// update time. Findings that tie on every rank and on the update time are
// each listed once, and the ranks are what the test computes them to be.
func TestRecommendedFindingsPageByKey(t *testing.T) {
	t.Parallel()
	store := newDataset(t)
	epoch := advance(t, store)
	rank := func(value string, order ...string) int { return slices.Index(order, value) + 1 }
	type ranked struct {
		id                               string
		severity, validation, confidence int
		at                               time.Time
	}
	var want []ranked
	var times restamps
	n, combination := 0, 0
	for _, severity := range []string{"critical", "low", "informational", "high", "medium"} {
		for _, validation := range []string{"unvalidated", "validated", "failed", "skipped", "inconclusive"} {
			for _, confidence := range []string{"medium", "high", "speculative", "low"} {
				// Every third combination of ranks has two findings, updated
				// at one time: only their IDs tell them apart. One finding in
				// seven is dismissed.
				copies := 1
				if combination%3 == 0 {
					copies = 2
				}
				at := pagedBase.Add(time.Duration(combination % 2))
				combination++
				for range copies {
					state := "open"
					if n%7 == 3 {
						state = "dismissed"
					}
					finding := pagedFinding(fmt.Sprintf("rec-%03d", n*37%200), severity, validation, confidence, state)
					n++
					require.NoError(t, store.UpsertFinding(writeContext(t, store, epoch, "UpsertFinding"), finding))
					times.set(`UPDATE security_findings SET updated_at = $1 WHERE id = $2`, at, finding.ID)
					if validation == "failed" || state == "dismissed" {
						continue
					}
					want = append(want, ranked{finding.ID, rank(severity, "low", "medium", "high", "critical"),
						rank(validation, "skipped", "unvalidated", "validated"), rank(confidence, "low", "medium", "high"), at})
				}
			}
		}
	}
	times.apply(t, store)
	slices.SortFunc(want, func(a, b ranked) int {
		return cmp.Or(cmp.Compare(b.severity, a.severity), cmp.Compare(b.validation, a.validation),
			cmp.Compare(b.confidence, a.confidence), b.at.Compare(a.at), cmp.Compare(b.id, a.id))
	})
	ids := make([]string, 0, len(want))
	ties := 0
	for i, w := range want {
		ids = append(ids, w.id)
		if i > 0 && w.severity == want[i-1].severity && w.validation == want[i-1].validation &&
			w.confidence == want[i-1].confidence && w.at.Equal(want[i-1].at) {
			ties++
		}
	}
	require.Greater(t, len(ids), 80)
	require.Greater(t, ties, 10, "findings that only their IDs tell apart")
	list := func(limit int, cursor string) ([]string, string, error) {
		return identities(func(f storagev1.Finding) string { return f.ID })(store.ListFindings(t.Context(),
			storagev1.FindingFilter{Namespace: namespace, RepositoryScan: pagedRepo, Recommended: true, Limit: limit, Cursor: cursor}))
	}
	whole, next, err := list(len(ids)+1, "")
	require.NoError(t, err)
	require.Equal(t, ids, whole)
	require.Empty(t, next)
	for _, limit := range []int{1, 2, 7, 16, len(ids) - 1, len(ids)} {
		var got []string
		cursor := ""
		for pages := 0; ; pages++ {
			require.LessOrEqual(t, pages, len(ids), "limit %d terminates", limit)
			page, next, err := list(limit, cursor)
			require.NoError(t, err)
			got = append(got, page...)
			if cursor = next; cursor == "" {
				require.Less(t, len(page), limit, "limit %d: only a short page ends the list", limit)
				break
			}
			require.Len(t, page, limit)
		}
		require.Equal(t, ids, got, "pages of %d", limit)
	}
}

// Sessions created at one instant page by name within it, and a page that
// starts between two of them holds neither twice.
func TestSessionPagesBreakCreationTiesByName(t *testing.T) {
	t.Parallel()
	store := newDataset(t)
	epoch := advance(t, store)
	want := make([]storagev1.SessionPageCursor, 0, pagedRecords)
	for i := range pagedRecords {
		session := &storagev1.SessionRecord{Namespace: namespace, Name: pagedID("session", i), SessionType: "task",
			CreatedAt: pagedAt(i), UpdatedAt: pagedOtherAt(i)}
		if i == 4 {
			session.SessionType = storagev1.SessionTypeGateway
		}
		require.NoError(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), session))
		want = append(want, storagev1.SessionPageCursor{CreatedAt: session.CreatedAt, Name: session.Name})
	}
	slices.SortFunc(want, func(a, b storagev1.SessionPageCursor) int {
		return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), cmp.Compare(a.Name, b.Name))
	})
	names := func(sessions []storagev1.SessionPageCursor, skip string) []string {
		var out []string
		for _, s := range sessions {
			if s.Name != skip {
				out = append(out, s.Name)
			}
		}
		return out
	}
	for _, exclude := range []string{"", storagev1.SessionTypeGateway} {
		skip := ""
		if exclude != "" {
			skip = pagedID("session", 4)
		}
		all := names(want, skip)
		for limit := 1; limit <= len(all)+1; limit++ {
			var got []string
			var cursor *storagev1.SessionPageCursor
			for pages := 0; ; pages++ {
				require.LessOrEqual(t, pages, len(all), "limit %d terminates", limit)
				page, more, err := store.ListSessionsPage(t.Context(), namespace, cursor, limit, exclude)
				require.NoError(t, err)
				for _, session := range page {
					got = append(got, session.Name)
				}
				if !more {
					break
				}
				require.Len(t, page, limit)
				cursor = &storagev1.SessionPageCursor{CreatedAt: page[limit-1].CreatedAt, Name: page[limit-1].Name}
			}
			require.Equal(t, all, got, "pages of %d excluding %q", limit, exclude)
		}
	}
	// A cursor need not name a stored Session: it is a position.
	page, more, err := store.ListSessionsPage(t.Context(), namespace,
		&storagev1.SessionPageCursor{CreatedAt: pagedAt(3), Name: "session-"}, 2, "")
	require.NoError(t, err)
	require.True(t, more)
	tied := names(want, "")[1:3]
	require.Equal(t, tied, []string{page[0].Name, page[1].Name})
	page, more, err = store.ListSessionsPage(t.Context(), "tenant-b", nil, 2, "")
	require.NoError(t, err)
	require.False(t, more)
	require.Empty(t, page)
}

// Gateway events created at one instant list by ID within it: a listing
// before one of them holds the events with a lower ID at that instant and
// every earlier event.
func TestGatewayEventsBeforeACursorBreakCreationTiesByID(t *testing.T) {
	t.Parallel()
	store := newDataset(t)
	epoch := advance(t, store)
	for i := range pagedRecords {
		event := accept(t, store, epoch, gatewayEvent(strconv.Itoa(i*5%pagedRecords), "gw-"+strconv.Itoa(i), pagedAt(i)))
		require.Equal(t, pagedID("gev", i), event.ID)
		require.True(t, event.CreatedAt.Equal(pagedAt(i)))
	}
	want := newestFirst("gev")
	for limit := 1; limit <= len(want); limit++ {
		var got []string
		filter := storagev1.GatewayEventFilter{Namespace: namespace, Limit: limit}
		for pages := 0; ; pages++ {
			require.LessOrEqual(t, pages, len(want), "limit %d terminates", limit)
			events, err := store.ListGatewayEvents(t.Context(), filter)
			require.NoError(t, err)
			for _, event := range events {
				got = append(got, event.ID)
			}
			if len(events) < limit {
				break
			}
			last := events[len(events)-1]
			filter.BeforeCreatedAt, filter.BeforeID = &last.CreatedAt, last.ID
		}
		require.Equal(t, want, got, "pages of %d", limit)
	}
}

// ListPatchProposals reads, in one statement, what the SQLite engine reads
// in two: the canonical finding of the one asked for, then the proposals of
// that finding and of its duplicates.
func TestListPatchProposalsOfAFindingAndItsDuplicates(t *testing.T) {
	t.Parallel()
	store := newDataset(t)
	epoch := advance(t, store)
	write := func(method string) context.Context { return writeContext(t, store, epoch, method) }
	for id, duplicateOf := range map[string]string{
		"canonical": "", "duplicate-a": "canonical", "duplicate-b": "canonical", "unrelated": "", "orphan": "gone",
	} {
		finding := pagedFinding(id, "high", "validated", "high", "open")
		finding.DuplicateOf = duplicateOf
		require.NoError(t, store.UpsertFinding(write("UpsertFinding"), finding))
	}
	other := pagedFinding("canonical", "high", "validated", "high", "open")
	other.Namespace = "tenant-b"
	require.NoError(t, store.UpsertFinding(write("UpsertFinding"), other))
	for i, proposal := range []struct{ id, namespace, finding string }{
		{"p-canonical-1", namespace, "canonical"}, {"p-canonical-2", namespace, "canonical"},
		{"p-duplicate-a", namespace, "duplicate-a"}, {"p-duplicate-b", namespace, "duplicate-b"},
		{"p-unrelated", namespace, "unrelated"}, {"p-orphan", namespace, "orphan"}, {"p-gone", namespace, "gone"},
		{"p-unknown", namespace, "unknown"}, {"p-other-namespace", "tenant-b", "canonical"},
	} {
		// Proposals 0 to 2 tie on the creation time, as do 3 to 5.
		require.NoError(t, store.CreatePatchProposal(write("CreatePatchProposal"), &storagev1.PatchProposal{
			ID: proposal.id, Namespace: proposal.namespace, RepositoryScan: pagedRepo, FindingID: proposal.finding,
			TaskName: "patch-task", Branch: "orka/fix", Status: "pending", CreatedAt: pagedAt(i)}))
	}
	list := func(ns, findingID string) []string {
		t.Helper()
		proposals, err := store.ListPatchProposals(t.Context(), ns, findingID)
		require.NoError(t, err)
		ids := make([]string, 0, len(proposals))
		for _, p := range proposals {
			ids = append(ids, p.ID)
		}
		return ids
	}
	family := []string{"p-duplicate-b", "p-duplicate-a", "p-canonical-2", "p-canonical-1"}
	require.Equal(t, family, list(namespace, "canonical"))
	require.Equal(t, family, list(namespace, "duplicate-a"), "a duplicate lists its canonical finding's proposals")
	require.Equal(t, family, list(namespace, "duplicate-b"))
	require.Equal(t, []string{"p-unrelated"}, list(namespace, "unrelated"))
	require.Equal(t, []string{"p-gone", "p-orphan"}, list(namespace, "orphan"),
		"a duplicate of a finding that is gone lists that finding's proposals and its own")
	require.Equal(t, []string{"p-gone", "p-orphan"}, list(namespace, "gone"))
	require.Equal(t, []string{"p-unknown"}, list(namespace, "unknown"), "a finding need not be stored")
	require.Empty(t, list(namespace, "missing"))
	require.Equal(t, []string{"p-other-namespace"}, list("tenant-b", "canonical"))
	require.Empty(t, list("tenant-b", "duplicate-a"))

	// The statement it replaced, for every finding ID above and for none.
	for _, findingID := range []string{"canonical", "duplicate-a", "duplicate-b", "unrelated", "orphan", "gone", "unknown",
		"missing", ""} {
		var legacy []string
		require.NoError(t, pgstore.InTxForTest(t.Context(), store, func(ctx context.Context, tx pgx.Tx) error {
			canonical := findingID
			var alias string
			err := tx.QueryRow(ctx, `SELECT duplicate_of FROM security_findings WHERE namespace=$1 AND id=$2`,
				namespace, findingID).Scan(&alias)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if alias != "" {
				canonical = alias
			}
			rows, err := tx.Query(ctx, `SELECT id FROM security_patch_proposals WHERE namespace=$1 AND (finding_id=$2
				OR finding_id IN (SELECT id FROM security_findings WHERE namespace=$3 AND duplicate_of=$4))
				ORDER BY created_at DESC,id DESC`, namespace, canonical, namespace, canonical)
			if err != nil {
				return err
			}
			legacy, err = pgx.CollectRows(rows, pgx.RowTo[string])
			return err
		}))
		got := list(namespace, findingID)
		if len(legacy) == 0 {
			require.Empty(t, got, "finding %q", findingID)
			continue
		}
		require.Equal(t, legacy, got, "finding %q", findingID)
	}
	require.Equal(t, []string{"p-unrelated", "p-canonical-2", "p-canonical-1"}, list(namespace, ""),
		"no finding ID lists the proposals of the findings that duplicate none, as the SQLite engine does")
}

// A file path filter compares the start of a path, which an index holds,
// alongside the whole path: findings whose paths share a start and differ
// after it are told apart.
func TestListFindingsOfAFilePath(t *testing.T) {
	t.Parallel()
	store := newDataset(t)
	epoch := advance(t, store)
	deep := strings.Repeat("d/", 150)
	paths := map[string]string{
		"a-1": deep + "a.go", "a-2": deep + "a.go", "b-1": deep + "b.go",
		"c-1": "short.go", "u-1": strings.Repeat("ü", 255) + "/a.go", "u-2": strings.Repeat("ü", 255) + "/b.go",
		"none-1": "",
	}
	for id, path := range paths {
		finding := pagedFinding(id, "high", "validated", "high", "open")
		finding.FilePath = path
		require.NoError(t, store.UpsertFinding(writeContext(t, store, epoch, "UpsertFinding"), finding))
	}
	list := func(path string) pagedList {
		return func(limit int, cursor string) ([]string, string, error) {
			return identities(func(f storagev1.Finding) string { return f.ID })(store.ListFindings(t.Context(),
				storagev1.FindingFilter{Namespace: namespace, RepositoryScan: pagedRepo, FilePath: path, Limit: limit, Cursor: cursor}))
		}
	}
	of := func(path string) []string {
		ids, next, err := list(path)(len(paths)+1, "")
		require.NoError(t, err)
		require.Empty(t, next)
		slices.Sort(ids)
		return ids
	}
	require.Equal(t, []string{"a-1", "a-2"}, of(deep+"a.go"))
	require.Equal(t, []string{"b-1"}, of(deep+"b.go"))
	require.Equal(t, []string{"c-1"}, of("short.go"))
	require.Equal(t, []string{"u-1"}, of(strings.Repeat("ü", 255)+"/a.go"))
	require.Equal(t, []string{"u-2"}, of(strings.Repeat("ü", 255)+"/b.go"))
	require.Empty(t, of(deep[:256]), "the start of a path is not the path")
	require.Empty(t, of(deep+"c.go"))
	require.Empty(t, of("SHORT.go"))
	require.Len(t, of(""), len(paths), "no path lists the findings of every file")

	first, next, err := list(deep+"a.go")(1, "")
	require.NoError(t, err)
	require.NotEmpty(t, next)
	second, next, err := list(deep+"a.go")(1, next)
	require.NoError(t, err)
	require.NotEmpty(t, next)
	last, next, err := list(deep+"a.go")(1, next)
	require.NoError(t, err)
	require.Empty(t, next)
	require.Empty(t, last)
	both := append(first, second...)
	slices.Sort(both)
	require.Equal(t, []string{"a-1", "a-2"}, both)
}
