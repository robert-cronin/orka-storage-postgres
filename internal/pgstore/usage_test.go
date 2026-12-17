package pgstore_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

var usageTime = time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)

// usageObservation is an observation of one counter by taskName at usageTime.
func usageObservation(id string) storagev1.UsageObservation {
	input, output := int64(10), int64(1)
	return storagev1.UsageObservation{ID: id, Namespace: namespace, TaskUID: taskName, TaskName: taskName, CounterID: "counter",
		Scope: storagev1.UsageScopeCall, Source: storagev1.UsageSourceAgent, Model: "model", InputTokens: &input,
		OutputTokens: &output, Status: "running", ObservedAt: usageTime}
}

func recordUsage(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, observation storagev1.UsageObservation) {
	t.Helper()
	require.NoError(t, store.RecordUsage(writeContext(t, store, epoch, "RecordUsage"), observation))
}

func observationIDs(observations []storagev1.UsageObservation) []string {
	ids := make([]string, 0, len(observations))
	for _, observation := range observations {
		ids = append(ids, observation.ID)
	}
	return ids
}

// replica opens another provider over store's dataset, as a second adapter
// process serving it would.
func replica(t *testing.T, store *pgstore.Store) *pgstore.Store {
	t.Helper()
	location, ok := locations.Load(store)
	require.True(t, ok)
	return openStore(t, location.(datasetLocation))
}

// A recording waits for an earlier one of its namespace that holds its
// accounting sequence, so observations with equal times are read in the
// order they committed. A database sequence would let the later recording
// commit first, and a reader that saw it could then see the earlier one
// appear before it. The two recordings go through two providers, as two
// adapter processes would send them: only the counter row orders those.
func TestUsageAccountingOrderFollowsCommitOrder(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	other := replica(t, store)
	recordUsage(t, store, epoch, usageObservation("probe"))

	// Another session holds an uncommitted row with the next sequence, so
	// the first recording stops at its insert after it has taken it in the
	// same statement.
	tx, err := datasetConn(t, store).Begin(t.Context())
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), `INSERT INTO usage_observations (namespace, id, recorded_seq, namespace_uid, task_uid,
			counter_id, model, observed_at, data)
		VALUES ($1, 'held', 2, '', '', 'other', '', '2025-01-02T03:04:05.000000000Z', '{}')`, namespace)
	require.NoError(t, err)

	firstCtx := writeContext(t, store, epoch, "RecordUsage")
	first := inBackground(func() error { return store.RecordUsage(firstCtx, usageObservation("first")) })
	waitForLockWaiter(t, store, "INSERT INTO usage_observations ")
	secondCtx := writeContext(t, other, epoch, "RecordUsage")
	second := inBackground(func() error { return other.RecordUsage(secondCtx, usageObservation("second")) })
	waitUntilWaitingOrDone(t, store, "INSERT INTO usage_observation_seqs", 2, func() bool { return len(second) > 0 })
	overtook := len(second) > 0

	require.NoError(t, tx.Rollback(t.Context()))
	require.NoError(t, <-first)
	require.NoError(t, <-second)
	require.False(t, overtook, "a recording committed before an earlier one that holds a lower sequence")
	require.Positive(t, other.Retries(), "the later recording ran again once the earlier one had committed")
	observations, err := store.ListTaskCounterObservations(t.Context(), namespace, taskName)
	require.NoError(t, err)
	require.Equal(t, []string{"probe", "first", "second"}, observationIDs(observations))
}

// Recordings of one namespace through one provider take turns before their
// transactions begin, so the later one takes its snapshot after the earlier
// one has committed and is never refused for the counter row it changed.
// Without the turn it would wait for that row inside its transaction and
// run again.
func TestUsageRecordingsOfANamespaceTakeTurns(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	recordUsage(t, store, epoch, usageObservation("probe"))
	retries := store.Retries()

	release := holdLock(t, store, `SELECT * FROM usage_observation_seqs WHERE namespace = 'tenant-a' FOR UPDATE`)
	firstCtx := writeContext(t, store, epoch, "RecordUsage")
	first := inBackground(func() error { return store.RecordUsage(firstCtx, usageObservation("first")) })
	waitForLockWaiter(t, store, "INSERT INTO usage_observation_seqs")
	secondCtx := writeContext(t, store, epoch, "RecordUsage")
	second := inBackground(func() error { return store.RecordUsage(secondCtx, usageObservation("second")) })
	// The second recording has no transaction to wait in, so nothing shows
	// that it has reached its turn; give it the time to.
	time.Sleep(200 * time.Millisecond)
	require.Empty(t, second, "the later recording waits for the earlier one")

	release()
	require.NoError(t, <-first)
	require.NoError(t, <-second)
	require.Equal(t, retries, store.Retries(), "neither recording ran again")
	observations, err := store.ListTaskCounterObservations(t.Context(), namespace, taskName)
	require.NoError(t, err)
	require.Equal(t, []string{"probe", "first", "second"}, observationIDs(observations))
}

// An append that carries usage takes turns with the recordings of its
// namespace, since it takes the same accounting sequence.
func TestAnAppendCarryingUsageTakesTurnsWithRecordings(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	recordUsage(t, store, epoch, usageObservation("probe"))
	retries := store.Retries()

	release := holdLock(t, store, `SELECT * FROM usage_observation_seqs WHERE namespace = 'tenant-a' FOR UPDATE`)
	firstCtx := writeContext(t, store, epoch, "RecordUsage")
	first := inBackground(func() error { return store.RecordUsage(firstCtx, usageObservation("first")) })
	waitForLockWaiter(t, store, "INSERT INTO usage_observation_seqs")
	carrying := executionEvent("stream-a", "session-1")
	carrying.Usage = &storagev1.ExecutionEventUsage{Observation: usageObservation("second")}
	_, second := appendInBackground(t, store, epoch, carrying)
	// The append has no transaction to wait in, so nothing shows that it
	// has reached its turn; give it the time to.
	time.Sleep(200 * time.Millisecond)
	require.Empty(t, second, "the append carrying usage waits for the earlier recording")

	release()
	require.NoError(t, <-first)
	require.NoError(t, <-second)
	require.Equal(t, retries, store.Retries(), "neither write ran again")
	observations, err := store.ListTaskCounterObservations(t.Context(), namespace, taskName)
	require.NoError(t, err)
	require.Equal(t, []string{"probe", "first", "second"}, observationIDs(observations))
}

// A recording whose context ends while it waits for its turn is refused as
// unavailable, and leaves the turn to the recordings behind it.
func TestAUsageRecordingGivesUpItsTurnWithItsContext(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	recordUsage(t, store, epoch, usageObservation("probe"))

	release := holdLock(t, store, `SELECT * FROM usage_observation_seqs WHERE namespace = 'tenant-a' FOR UPDATE`)
	firstCtx := writeContext(t, store, epoch, "RecordUsage")
	first := inBackground(func() error { return store.RecordUsage(firstCtx, usageObservation("first")) })
	waitForLockWaiter(t, store, "INSERT INTO usage_observation_seqs")

	secondCtx, cancel := context.WithTimeout(writeContext(t, store, epoch, "RecordUsage"), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, store.RecordUsage(secondCtx, usageObservation("second")), storagev1.ErrUnavailable)

	release()
	require.NoError(t, <-first)
	recordUsage(t, store, epoch, usageObservation("third"))
	observations, err := store.ListTaskCounterObservations(t.Context(), namespace, taskName)
	require.NoError(t, err)
	require.Equal(t, []string{"probe", "first", "third"}, observationIDs(observations))
}

// Concurrent recordings of one namespace take turns, so a burst of
// recordings all commit with distinct sequences.
func TestConcurrentUsageRecordingsAllCommit(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const recorders = 16
	results := make([]<-chan error, recorders)
	for i := range recorders {
		ctx := writeContext(t, store, epoch, "RecordUsage")
		observation := usageObservation(fmt.Sprintf("burst-%d", i))
		results[i] = inBackground(func() error { return store.RecordUsage(ctx, observation) })
	}
	for i := range recorders {
		require.NoError(t, <-results[i])
	}
	var distinct, highest int64
	require.NoError(t, datasetConn(t, store).QueryRow(t.Context(),
		`SELECT count(DISTINCT recorded_seq), max(recorded_seq) FROM usage_observations WHERE namespace = $1`,
		namespace).Scan(&distinct, &highest))
	require.EqualValues(t, recorders, distinct)
	require.EqualValues(t, recorders, highest, "sequences have no gaps")
}

// Each namespace has its own accounting sequence, so recordings in
// different namespaces do not queue on one row.
func TestUsageAccountingSequencesArePerNamespace(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	recordUsage(t, store, epoch, usageObservation("first"))
	release := holdLock(t, store, `SELECT * FROM usage_observation_seqs WHERE namespace = 'tenant-a' FOR UPDATE`)
	blockedCtx := writeContext(t, store, epoch, "RecordUsage")
	blocked := inBackground(func() error { return store.RecordUsage(blockedCtx, usageObservation("second")) })
	waitForLockWaiter(t, store, "INSERT INTO usage_observation_seqs")

	other := usageObservation("first")
	other.Namespace = "tenant-b"
	otherCtx := writeContext(t, store, epoch, "RecordUsage")
	recorded := inBackground(func() error { return store.RecordUsage(otherCtx, other) })
	select {
	case err := <-recorded:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("a recording in another namespace waited for this namespace's sequence")
	}
	require.Empty(t, blocked, "the recording in the held namespace waits")
	release()
	require.NoError(t, <-blocked)
}

// A rerun of RegisterUsageTask starts again from the request: the phase the
// first attempt added to a new Task's history is not added twice.
func TestRegisterUsageTaskRunsAgainFromTheRequest(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)

	// The other transaction holds the receipts, so the first attempt stops
	// at its receipt after it has inserted the Task's row. The other
	// transaction then inserts the same row; the two wait for each other.
	// The other transaction checks for a deadlock only after a minute, so
	// the first attempt's check finds it and the first attempt is the
	// victim, however the two sessions are scheduled.
	other, err := datasetConn(t, store).Begin(t.Context())
	require.NoError(t, err)
	_, err = other.Exec(t.Context(), `SET LOCAL deadlock_timeout = '60s'`)
	require.NoError(t, err)
	_, err = other.Exec(t.Context(), `LOCK TABLE operation_receipts IN EXCLUSIVE MODE`)
	require.NoError(t, err)
	ctx := writeContext(t, store, epoch, "RegisterUsageTask")
	task := storagev1.UsageTask{Namespace: namespace, TaskUID: "uid-1", TaskName: taskName, Phase: "Running", StartedAt: usageTime}
	registered := inBackground(func() error { return store.RegisterUsageTask(ctx, task) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	retriesBefore := store.Retries()
	_, err = other.Exec(t.Context(), `INSERT INTO usage_tasks (namespace, task_uid, task_name, namespace_uid, work_id,
			repository, pr_number, session_name, phase, started_at, data)
		VALUES ($1, 'uid-1', 'other', '', '', '', 0, '', 'Running', '2025-01-02T03:04:05.000000000Z', '{}')`, namespace)
	require.NoError(t, err)
	require.NoError(t, other.Rollback(t.Context()))

	require.NoError(t, <-registered)
	require.Greater(t, store.Retries(), retriesBefore, "the first attempt ran again")
	data, err := store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace}})
	require.NoError(t, err)
	require.Len(t, data.Tasks, 1)
	require.Len(t, data.Tasks[0].PhaseHistory, 1, "one phase observation, recorded by the attempt that committed")
	require.Empty(t, task.PhaseHistory, "the caller's request is unchanged")
}

// A report refuses a selection past MaxRecords, counted across its
// namespaces, and returns one of exactly MaxRecords.
func TestLoadUsageStopsAtMaxRecords(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for _, tenant := range []string{namespace, "tenant-b"} {
		task := storagev1.UsageTask{Namespace: tenant, TaskUID: "uid-1", TaskName: taskName, Phase: "Running", StartedAt: usageTime}
		require.NoError(t, store.RegisterUsageTask(writeContext(t, store, epoch, "RegisterUsageTask"), task))
		observation := usageObservation("observation-1")
		observation.Namespace, observation.TaskUID = tenant, "uid-1"
		recordUsage(t, store, epoch, observation)
	}
	filter := storagev1.UsageFilter{Namespaces: []string{namespace, "tenant-b"}, MaxRecords: 4}
	data, err := store.LoadUsage(t.Context(), filter)
	require.NoError(t, err)
	require.Len(t, data.Tasks, 2)
	require.Len(t, data.Observations, 2)

	filter.MaxRecords = 3
	_, err = store.LoadUsage(t.Context(), filter)
	require.ErrorIs(t, err, storagev1.ErrUsageSelectionTooLarge)
	filter.Namespaces, filter.MaxRecords = []string{namespace}, 1
	_, err = store.LoadUsage(t.Context(), filter)
	require.ErrorIs(t, err, storagev1.ErrUsageSelectionTooLarge)
}

// A report lists observations with equal times in accounting order, not by
// their IDs.
func TestLoadUsageListsEqualTimesInAccountingOrder(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for _, id := range []string{"z", "a", "m"} {
		recordUsage(t, store, epoch, usageObservation(id))
	}
	data, err := store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace}})
	require.NoError(t, err)
	require.Equal(t, []string{"z", "a", "m"}, observationIDs(data.Observations))
}

// A report of a period keeps the period's observations that belong to no
// Task, and with them every other observation of their counters, also from
// before the period. An observation outside the period whose counter has none
// inside it is left out.
func TestAUsageReportOfAPeriodKeepsObservationsWithoutATask(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	day := func(n int) time.Time { return usageTime.AddDate(0, 0, n) }
	require.NoError(t, store.RegisterUsageTask(writeContext(t, store, epoch, "RegisterUsageTask"), storagev1.UsageTask{
		Namespace: namespace, NamespaceUID: "ns-1", TaskUID: "known", TaskName: "known", Phase: "Running", StartedAt: day(0),
	}))
	for _, o := range []struct {
		id, taskUID, namespaceUID, counter string
		day                                int
	}{
		{"known-in", "known", "ns-1", "known", 5},
		{"orphan-before", "orphan", "ns-1", "orphan", 1},
		{"orphan-in", "orphan", "ns-1", "orphan", 5},
		{"orphan-out", "other-orphan", "ns-1", "other", 1},
		{"other-uid-in", "stray", "ns-2", "other-uid", 6},
	} {
		observation := usageObservation(o.id)
		observation.TaskUID, observation.TaskName, observation.NamespaceUID = o.taskUID, o.taskUID, o.namespaceUID
		observation.CounterID, observation.ObservedAt = o.counter, day(o.day)
		recordUsage(t, store, epoch, observation)
	}
	report := func(filter storagev1.UsageFilter) []string {
		t.Helper()
		filter.Namespaces, filter.AsOf = []string{namespace}, day(30)
		data, err := store.LoadUsage(t.Context(), filter)
		require.NoError(t, err)
		return observationIDs(data.Observations)
	}
	// The known Task started before the period, so its own observation is
	// left out with it.
	require.Equal(t, []string{"orphan-before", "orphan-in", "other-uid-in"}, report(storagev1.UsageFilter{From: day(4), Until: day(10)}))
	require.Equal(t, []string{"orphan-before", "orphan-in"}, report(storagev1.UsageFilter{From: day(4), Until: day(6)}),
		"the period ends before its bound")
	require.Equal(t, []string{"orphan-before", "orphan-in", "other-uid-in"}, report(storagev1.UsageFilter{From: day(4)}))
	require.Equal(t, []string{"orphan-before", "orphan-out", "known-in", "orphan-in"}, report(storagev1.UsageFilter{Until: day(2)}))
	require.Len(t, report(storagev1.UsageFilter{}), 5)
	require.Equal(t, []string{"orphan-before", "orphan-in"}, report(storagev1.UsageFilter{
		From: day(4), NamespaceUIDs: map[string]string{namespace: "ns-1"},
	}))
	require.Empty(t, report(storagev1.UsageFilter{From: day(4), Repository: "owner/repo"}), "an observation has no repository")
}

// Retention compares a Task's last phase time at second precision, as the
// SQLite engine does: a Task whose last phase is in the cutoff's second,
// even before the cutoff itself, keeps its work.
func TestPruneUsageComparesPhaseTimesBySecond(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	start := time.Now().UTC().Add(-120 * 24 * time.Hour).Truncate(time.Second)
	cutoffSecond := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Second)
	require.NoError(t, store.RegisterUsageWork(writeContext(t, store, epoch, "RegisterUsageWork"), storagev1.UsageWorkRequest{
		Namespace: namespace, MonitorName: "monitor", MonitorUID: "monitor-uid", Repository: "org/repo", Kind: "issue",
		Number: 1, StartedAt: start}))
	work := storagev1.UsageWorkID(namespace, "monitor-uid", "org/repo", "issue", 1)
	require.NoError(t, store.RegisterUsageTask(writeContext(t, store, epoch, "RegisterUsageTask"), storagev1.UsageTask{
		Namespace: namespace, TaskUID: "uid-1", TaskName: taskName, WorkID: work, Phase: "Succeeded", StartedAt: start,
		PhaseObservedAt: cutoffSecond.Add(100 * time.Millisecond)}))

	require.NoError(t, store.PruneUsage(writeContext(t, store, epoch, "PruneUsage"), cutoffSecond.Add(900*time.Millisecond)))
	data, err := store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace}})
	require.NoError(t, err)
	require.Len(t, data.Works, 1, "a Task finished in the cutoff's second keeps its work")
	require.Len(t, data.Tasks, 1)

	require.NoError(t, store.PruneUsage(writeContext(t, store, epoch, "PruneUsage"), cutoffSecond.Add(time.Second)))
	data, err = store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace}})
	require.NoError(t, err)
	require.Empty(t, data.Works, "a cutoff in the next second expires the cohort")
	require.Empty(t, data.Tasks)
}

// A pull request linked from several works is listed once for refresh.
func TestUsagePullRequestLinksListAPullRequestOnce(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for number := int64(1); number <= 2; number++ {
		require.NoError(t, store.RegisterUsageWork(writeContext(t, store, epoch, "RegisterUsageWork"), storagev1.UsageWorkRequest{
			Namespace: namespace, MonitorName: "monitor", MonitorUID: "monitor-uid", Repository: "org/repo", Kind: "issue",
			Number: number, StartedAt: usageTime}))
		require.NoError(t, store.LinkUsagePullRequest(writeContext(t, store, epoch, "LinkUsagePullRequest"), storagev1.UsagePRLink{
			Namespace: namespace, WorkID: storagev1.UsageWorkID(namespace, "monitor-uid", "org/repo", "issue", number),
			Repository: "org/repo", Number: 7, Origin: storagev1.UsagePRAssisted, EvidenceID: "evidence", LinkedAt: usageTime}))
	}
	links, err := store.ListUsagePullRequestLinks(t.Context(), namespace, "monitor-uid", usageTime.Add(time.Hour), 10)
	require.NoError(t, err)
	require.Len(t, links, 1)
	require.EqualValues(t, 7, links[0].Number)
}

// Concurrent snapshots of one Task conflict at their upserts, and the runner
// merges the ones that failed again, so every phase observation is kept.
func TestConcurrentUsageTaskSnapshotsAllMerge(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const snapshots = 8
	results := make([]<-chan error, snapshots)
	for i := range snapshots {
		ctx := writeContext(t, store, epoch, "RegisterUsageTask")
		task := storagev1.UsageTask{Namespace: namespace, TaskUID: "uid-1", TaskName: taskName, Phase: "Running",
			StartedAt: usageTime, PhaseObservedAt: usageTime.Add(time.Duration(i) * time.Second)}
		results[i] = inBackground(func() error { return store.RegisterUsageTask(ctx, task) })
	}
	for i := range snapshots {
		require.NoError(t, <-results[i])
	}
	data, err := store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace}})
	require.NoError(t, err)
	require.Len(t, data.Tasks, 1)
	require.Len(t, data.Tasks[0].PhaseHistory, snapshots)
}

// Every time a Task keeps, in any phase of its history, is within the
// contract's years 0001 to 9999, or the snapshot is refused with
// ErrValidation and nothing is stored.
func TestRegisterUsageTaskRefusesPhaseTimesOutsideTheContractRange(t *testing.T) {
	yearZero := time.Date(0, 6, 1, 0, 0, 0, 0, time.UTC)
	yearTenThousand := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	earlier := usageTime.Add(-time.Hour)
	for name, phase := range map[string]storagev1.UsageTaskPhase{
		"an earlier phase observed in year 0":  {Phase: "Pending", ObservedAt: yearZero, RecordedAt: earlier},
		"a phase recorded in year 0":           {Phase: "Pending", ObservedAt: earlier, RecordedAt: yearZero},
		"a phase recorded in year 10000":       {Phase: "Pending", ObservedAt: earlier, RecordedAt: yearTenThousand},
		"an earlier phase observed in year -1": {Phase: "Pending", ObservedAt: yearZero.AddDate(-1, 0, 0), RecordedAt: earlier},
	} {
		t.Run(name, func(t *testing.T) {
			store := newDataset(t)
			epoch := advance(t, store)
			task := storagev1.UsageTask{Namespace: namespace, TaskUID: "uid-1", TaskName: taskName, Phase: "Running",
				StartedAt: usageTime, PhaseObservedAt: usageTime, PhaseHistory: []storagev1.UsageTaskPhase{phase}}
			err := store.RegisterUsageTask(writeContext(t, store, epoch, "RegisterUsageTask"), task)
			require.ErrorIs(t, err, storagev1.ErrValidation)
			data, err := store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace}})
			require.NoError(t, err)
			require.Empty(t, data.Tasks)
		})
	}
}

// A usage record whose strings JSON cannot keep exactly, invalid UTF-8 or
// U+0000, is refused with ErrValidation before it is stored. JSON would
// replace invalid bytes with U+FFFD, so an identical observation recorded
// again would no longer equal the stored one.
func TestUsageRecordsRefuseStringsTheyCannotKeep(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	work := storagev1.UsageWorkRequest{Namespace: namespace, MonitorName: "monitor", MonitorUID: "monitor-uid",
		Repository: "org/repo", Kind: "issue", Number: 1, StartedAt: usageTime}
	require.NoError(t, store.RegisterUsageWork(writeContext(t, store, epoch, "RegisterUsageWork"), work))
	workID := storagev1.UsageWorkID(namespace, "monitor-uid", "org/repo", "issue", 1)
	for _, bad := range []string{"bad\xff", "bad\x00"} {
		writes := map[string]func() error{
			"work": func() error {
				w := work
				w.Number, w.MonitorName = 2, bad
				return store.RegisterUsageWork(writeContext(t, store, epoch, "RegisterUsageWork"), w)
			},
			"task": func() error {
				return store.RegisterUsageTask(writeContext(t, store, epoch, "RegisterUsageTask"), storagev1.UsageTask{
					Namespace: namespace, TaskUID: "uid-1", TaskName: taskName, Phase: "Running", Runtime: bad, StartedAt: usageTime})
			},
			"task requester": func() error {
				return store.RegisterUsageTask(writeContext(t, store, epoch, "RegisterUsageTask"), storagev1.UsageTask{
					Namespace: namespace, TaskUID: "uid-2", TaskName: taskName, Phase: "Running", StartedAt: usageTime,
					Requester: &storagev1.UsageRequester{Issuer: "issuer", Subject: bad}})
			},
			"observation": func() error {
				observation := usageObservation("observation-1")
				observation.TaskName = bad
				return store.RecordUsage(writeContext(t, store, epoch, "RecordUsage"), observation)
			},
			"link": func() error {
				return store.LinkUsagePullRequest(writeContext(t, store, epoch, "LinkUsagePullRequest"), storagev1.UsagePRLink{
					Namespace: namespace, WorkID: workID, Repository: "org/repo", Number: 7, Origin: storagev1.UsagePRAssisted,
					EvidenceID: bad, LinkedAt: usageTime})
			},
			"pull request": func() error {
				return store.RecordUsagePullRequest(writeContext(t, store, epoch, "RecordUsagePullRequest"),
					storagev1.UsagePullRequest{Namespace: namespace, Repository: "org/repo", Number: 7, URL: bad, State: "open",
						ObservedAt: usageTime})
			},
		}
		for name, write := range writes {
			require.ErrorIs(t, write(), storagev1.ErrValidation, "%s with %q", name, bad)
		}
	}
	data, err := store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace}})
	require.NoError(t, err)
	require.Len(t, data.Works, 1, "only the valid work was stored")
	require.Empty(t, data.Tasks)
	require.Empty(t, data.Observations)
	require.Empty(t, data.Links)
}

// A repository is checked before it is lowercased. Lowercasing replaces
// invalid UTF-8, so two different repositories would otherwise become one.
func TestUsageRepositoriesAreCheckedBeforeLowercasing(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	work := storagev1.UsageWorkRequest{Namespace: namespace, MonitorName: "monitor", MonitorUID: "monitor-uid",
		Repository: "org/repo", Kind: "issue", Number: 1, StartedAt: usageTime}
	require.NoError(t, store.RegisterUsageWork(writeContext(t, store, epoch, "RegisterUsageWork"), work))
	workID := storagev1.UsageWorkID(namespace, "monitor-uid", "org/repo", "issue", 1)
	const bad = "Org/Repo\xff"
	writes := map[string]func() error{
		"work": func() error {
			w := work
			w.Number, w.Repository = 2, bad
			return store.RegisterUsageWork(writeContext(t, store, epoch, "RegisterUsageWork"), w)
		},
		"task": func() error {
			return store.RegisterUsageTask(writeContext(t, store, epoch, "RegisterUsageTask"), storagev1.UsageTask{
				Namespace: namespace, TaskUID: "uid-1", TaskName: taskName, Phase: "Running", Repository: bad, StartedAt: usageTime})
		},
		"link": func() error {
			return store.LinkUsagePullRequest(writeContext(t, store, epoch, "LinkUsagePullRequest"), storagev1.UsagePRLink{
				Namespace: namespace, WorkID: workID, Repository: bad, Number: 7, Origin: storagev1.UsagePRAssisted,
				EvidenceID: "evidence", LinkedAt: usageTime})
		},
		"pull request": func() error {
			return store.RecordUsagePullRequest(writeContext(t, store, epoch, "RecordUsagePullRequest"),
				storagev1.UsagePullRequest{Namespace: namespace, Repository: bad, Number: 7, URL: "https://forge.example/pr",
					State: "open", ObservedAt: usageTime})
		},
	}
	for name, write := range writes {
		require.ErrorIs(t, write(), storagev1.ErrValidation, name)
	}
}

// A read of no Sessions' Tasks still answers only from a dataset the adapter
// can serve: a dataset at an earlier schema version refuses it.
func TestUsageTasksOfNoSessionsCheckTheDataset(t *testing.T) {
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.MigrateToVersionForTest(t.Context(), pgtest.Conn(t, dsn), schema, pgstore.SchemaVersion()-1))
	store := openStore(t, datasetLocation{dsn: dsn, schema: schema})
	_, err := store.ListUsageTasksInSessions(t.Context(), namespace, "", nil, time.Time{}, 10)
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
}

// A refresh lists each pull request once, by the link of its lowest work
// ID, least recently observed first, with one never observed counted at the
// Unix epoch, and applies its limit to pull requests, however many works
// link one and however many times it was observed.
func TestUsagePullRequestLinksPinTheRepresentativeAndOrder(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	works := make([]string, 0, 3)
	for number := int64(1); number <= 3; number++ {
		require.NoError(t, store.RegisterUsageWork(writeContext(t, store, epoch, "RegisterUsageWork"), storagev1.UsageWorkRequest{
			Namespace: namespace, MonitorName: "monitor", MonitorUID: "monitor-uid", Repository: "org/repo", Kind: "issue",
			Number: number, StartedAt: usageTime}))
		works = append(works, storagev1.UsageWorkID(namespace, "monitor-uid", "org/repo", "issue", number))
	}
	link := func(work string, pr int64, evidence string) {
		require.NoError(t, store.LinkUsagePullRequest(writeContext(t, store, epoch, "LinkUsagePullRequest"), storagev1.UsagePRLink{
			Namespace: namespace, WorkID: work, Repository: "org/repo", Number: pr, Origin: storagev1.UsagePRAssisted,
			EvidenceID: evidence, LinkedAt: usageTime}))
	}
	observe := func(pr int64, at time.Time) {
		require.NoError(t, store.RecordUsagePullRequest(writeContext(t, store, epoch, "RecordUsagePullRequest"),
			storagev1.UsagePullRequest{Namespace: namespace, Repository: "org/repo", Number: pr, URL: "https://forge.example/pr",
				State: "open", ObservedAt: at}))
	}
	// Pull request 7 is linked from every work and observed three times; 8
	// from one work, observed once, before 7's latest; 9 never observed.
	for _, work := range works {
		link(work, 7, "evidence-"+work)
	}
	link(works[2], 8, "evidence-8")
	link(works[1], 9, "evidence-9")
	observe(7, usageTime.Add(time.Minute))
	observe(7, usageTime.Add(3*time.Minute))
	observe(7, usageTime.Add(2*time.Minute))
	observe(8, usageTime.Add(2*time.Minute))
	lowest := slices.Min(works)

	links, err := store.ListUsagePullRequestLinks(t.Context(), namespace, "monitor-uid", usageTime.Add(time.Hour), 10)
	require.NoError(t, err)
	require.Len(t, links, 3)
	require.Equal(t, []int64{9, 8, 7}, []int64{links[0].Number, links[1].Number, links[2].Number})
	require.Equal(t, lowest, links[2].WorkID, "the link of the lowest work ID represents the pull request")
	require.Equal(t, "evidence-"+lowest, links[2].EvidenceID)

	links, err = store.ListUsagePullRequestLinks(t.Context(), namespace, "monitor-uid", usageTime.Add(time.Hour), 2)
	require.NoError(t, err)
	require.Len(t, links, 2)
	require.Equal(t, []int64{9, 8}, []int64{links[0].Number, links[1].Number})

	links, err = store.ListUsagePullRequestLinks(t.Context(), namespace, "monitor-uid", usageTime.Add(3*time.Minute), 10)
	require.NoError(t, err)
	require.Len(t, links, 2)
	require.Equal(t, []int64{9, 8}, []int64{links[0].Number, links[1].Number},
		"a pull request last observed at the cutoff is not listed")
}

// A prune waits for a usage write in progress, and takes its snapshot only
// once that write has committed. A write that commits while the prune waits
// therefore never makes it run again, so a steady stream of recordings cannot
// refuse every attempt. The write here reads the expired observation the
// prune deletes and changes the live one the prune reads: had the prune's
// snapshot been taken first, serializable isolation would refuse it once.
func TestPruneUsageWaitsForWritesBeforeItsSnapshot(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	expired, live := usageObservation("expired"), usageObservation("live")
	expired.CounterID, live.CounterID, live.ObservedAt = "expired-counter", "live-counter", usageTime.Add(2*time.Hour)
	recordUsage(t, store, epoch, expired)
	recordUsage(t, store, epoch, live)

	writer, err := datasetConn(t, store).BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.Serializable})
	require.NoError(t, err)
	defer func() { _ = writer.Rollback(context.WithoutCancel(t.Context())) }()
	var observations int
	require.NoError(t, writer.QueryRow(t.Context(), `SELECT count(*) FROM usage_observations`).Scan(&observations))
	require.Equal(t, 2, observations)
	_, err = writer.Exec(t.Context(), `UPDATE usage_observations SET data = data WHERE namespace = $1 AND id = 'live'`,
		namespace)
	require.NoError(t, err)

	retries := store.Retries()
	pruned := inBackground(func() error {
		return store.PruneUsage(writeContext(t, store, epoch, "PruneUsage"), usageTime.Add(time.Hour))
	})
	waitUntilBlockedOrDone(t, store, "LOCK TABLE", func() bool { return len(pruned) > 0 })
	require.Empty(t, pruned, "the prune waits for the write in progress")
	require.NoError(t, writer.Commit(t.Context()))
	require.NoError(t, <-pruned)
	require.Equal(t, retries, store.Retries(), "the prune ran once")

	data, err := store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace},
		AsOf: usageTime.Add(3 * time.Hour)})
	require.NoError(t, err)
	require.Len(t, data.Observations, 1)
	require.Equal(t, "live", data.Observations[0].ID)
}

// A prune also waits for a transaction that only reads usage, and holds new
// ones off until it commits. A replay of a recorded observation reads the
// observation a prune deletes and then commits its operation receipt; had it
// committed while the prune ran, the prune would be refused, and a steady
// stream of replays could refuse every attempt.
func TestPruneUsageWaitsForReadersBeforeItsSnapshot(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	recordUsage(t, store, epoch, usageObservation("expired"))

	replay, err := datasetConn(t, store).BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.Serializable})
	require.NoError(t, err)
	defer func() { _ = replay.Rollback(context.WithoutCancel(t.Context())) }()
	var recorded string
	require.NoError(t, replay.QueryRow(t.Context(), `SELECT data FROM usage_observations WHERE namespace = $1 AND id = 'expired'`,
		namespace).Scan(&recorded))

	retries := store.Retries()
	pruned := inBackground(func() error {
		return store.PruneUsage(writeContext(t, store, epoch, "PruneUsage"), usageTime.Add(time.Hour))
	})
	waitUntilBlockedOrDone(t, store, "LOCK TABLE", func() bool { return len(pruned) > 0 })
	require.Empty(t, pruned, "the prune waits for the reader in progress")
	_, err = replay.Exec(t.Context(), `INSERT INTO operation_receipts (operation_id, method, request_digest, state, issued_at, recorded_at)
		VALUES ('op-replay', 'RecordUsage', '', 'committed', '2030-01-02T03:04:05.000000000Z', '2030-01-02T03:04:05.000000000Z')`)
	require.NoError(t, err)
	require.NoError(t, replay.Commit(t.Context()))
	require.NoError(t, <-pruned)
	require.Equal(t, retries, store.Retries(), "the prune ran once")

	data, err := store.LoadUsage(t.Context(), storagev1.UsageFilter{Namespaces: []string{namespace},
		AsOf: usageTime.Add(3 * time.Hour)})
	require.NoError(t, err)
	require.Empty(t, data.Observations)
}
