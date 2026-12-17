package pgstore

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// Usage records are kept as the JSON readers return, beside the columns
// reports select by. A write normalizes a record's times to UTC before it
// stores it, and a read normalizes them again.

// marshalUsageRecord returns the JSON a usage record is stored as, after
// checking that the JSON keeps every value exactly: each string, in the
// record and in the records it holds, is valid UTF-8 without U+0000, and
// each time is within years 0001 to 9999. JSON would replace invalid UTF-8
// with U+FFFD, so an identical record written again would no longer equal
// the stored one. Anything else is refused with ErrValidation.
func marshalUsageRecord(what string, record any) ([]byte, error) {
	if err := checkUsageValue(what, reflect.ValueOf(record)); err != nil {
		return nil, err
	}
	return json.Marshal(record)
}

// lowerRepository returns a usage record's repository lowercased, after
// checking it as marshalUsageRecord checks every string. Lowercasing replaces
// invalid UTF-8, so two different repositories could otherwise become one.
func lowerRepository(what, repository string) (string, error) {
	if err := checkUsageValue(what+".Repository", reflect.ValueOf(repository)); err != nil {
		return "", err
	}
	return strings.ToLower(repository), nil
}

func checkUsageValue(path string, value reflect.Value) error {
	switch {
	case value.Type() == timeType:
		if _, err := encodeTime(value.Interface().(time.Time)); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		return nil
	case value.Kind() == reflect.String:
		if s := value.String(); !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
			return storagev1.ValidationErrorf("%s is not valid UTF-8 without U+0000", path)
		}
		return nil
	case value.Kind() == reflect.Pointer:
		if value.IsNil() {
			return nil
		}
		return checkUsageValue(path, value.Elem())
	case value.Kind() == reflect.Struct:
		for i := range value.NumField() {
			field := value.Type().Field(i)
			if !field.IsExported() {
				continue
			}
			if err := checkUsageValue(path+"."+field.Name, value.Field(i)); err != nil {
				return err
			}
		}
		return nil
	case value.Kind() == reflect.Slice || value.Kind() == reflect.Array:
		for i := range value.Len() {
			if err := checkUsageValue(fmt.Sprintf("%s[%d]", path, i), value.Index(i)); err != nil {
				return err
			}
		}
		return nil
	case value.Kind() == reflect.Map:
		for iter := value.MapRange(); iter.Next(); {
			if err := checkUsageValue(path+" key", iter.Key()); err != nil {
				return err
			}
			if err := checkUsageValue(path+" value", iter.Value()); err != nil {
				return err
			}
		}
		return nil
	default:
		return nil
	}
}

// RegisterUsageWork implements storagev1.UsageStore. A work request is
// registered once; registering it again changes nothing. A zero start time
// gets the database clock.
func (s *Store) RegisterUsageWork(ctx context.Context, work storagev1.UsageWorkRequest) error {
	_, err := writeOperation(ctx, s, "RegisterUsageWork", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			work := work
			repository, err := lowerRepository("usage work", strings.TrimSpace(work.Repository))
			if err != nil {
				return noResult{}, err
			}
			work.Repository = repository
			if work.Namespace == "" || work.MonitorUID == "" || work.MonitorName == "" || work.Repository == "" ||
				work.Number <= 0 || (work.Kind != "issue" && work.Kind != "pull_request") {
				return noResult{}, storagev1.ValidationErrorf(
					"usage work requires a namespace, monitor identity, repository and issue or PR identity")
			}
			work.ID = storagev1.UsageWorkID(work.Namespace, work.MonitorUID, work.Repository, work.Kind, work.Number)
			if work.StartedAt.IsZero() {
				work.StartedAt = now
			}
			utcUsageTimes(&work)
			startedAt, err := encodeTime(work.StartedAt)
			if err != nil {
				return noResult{}, err
			}
			data, err := marshalUsageRecord("usage work", work)
			if err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO usage_work_requests (namespace, id, namespace_uid, monitor_uid,
					repository, kind, started_at, data)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (namespace, id) DO NOTHING`,
				work.Namespace, work.ID, work.NamespaceUID, work.MonitorUID, work.Repository, work.Kind, startedAt, string(data),
			); err != nil {
				return noResult{}, fmt.Errorf("register usage work: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// RegisterUsageTask implements storagev1.UsageStore. It merges a snapshot
// into the Task's retained row: identity, work ownership, namespace identity,
// start, access owners and privacy never change, and each distinct phase
// observation joins the phase history.
func (s *Store) RegisterUsageTask(ctx context.Context, task storagev1.UsageTask) error {
	_, err := writeOperation(ctx, s, "RegisterUsageTask", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			return noResult{}, registerUsageTask(ctx, tx, now, task)
		})
	return err
}

func registerUsageTask(ctx context.Context, tx pgx.Tx, now time.Time, task storagev1.UsageTask) error {
	utcUsageTimes(&task)
	repository, err := lowerRepository("usage task", task.Repository)
	if err != nil {
		return err
	}
	task.Repository = repository
	if task.Namespace == "" || task.TaskUID == "" || task.TaskName == "" {
		return storagev1.ValidationErrorf("usage task requires namespace, name and UID")
	}
	// Concurrent snapshots of one Task conflict at their upserts, and the
	// runner merges the one that failed again.
	existing, found, err := readUsageRecord[storagev1.UsageTask](ctx, tx,
		`SELECT data FROM usage_tasks WHERE namespace = $1 AND task_uid = $2`, task.Namespace, task.TaskUID)
	if err != nil {
		return err
	}
	if found {
		if err := mergeUsageTaskSnapshot(&task, existing); err != nil {
			return err
		}
	}
	if task.WorkID == "" && task.ParentTaskUID != "" {
		parent, found, err := readUsageRecord[storagev1.UsageTask](ctx, tx,
			`SELECT data FROM usage_tasks WHERE namespace = $1 AND task_uid = $2`, task.Namespace, task.ParentTaskUID)
		if err != nil {
			return err
		}
		if found {
			task.WorkID, task.Repository, task.PRNumber = parent.WorkID, parent.Repository, parent.PRNumber
			if task.NamespaceUID != "" && task.NamespaceUID != parent.NamespaceUID {
				return storagev1.ConflictErrorf("usage task namespace identity differs from parent")
			}
			task.NamespaceUID = parent.NamespaceUID
			task.Role = "delegated"
			if parent.GatewayOwner != nil {
				task.GatewayOwner = parent.GatewayOwner
			}
		}
	}
	if task.WorkID != "" {
		work, found, err := readUsageRecord[storagev1.UsageWorkRequest](ctx, tx,
			`SELECT data FROM usage_work_requests WHERE namespace = $1 AND id = $2`, task.Namespace, task.WorkID)
		if err != nil {
			return fmt.Errorf("load usage task work: %w", err)
		}
		if !found {
			return fmt.Errorf("%w: usage work %q in namespace %q", storagev1.ErrNotFound, task.WorkID, task.Namespace)
		}
		if task.Repository != "" && !strings.EqualFold(task.Repository, work.Repository) {
			return storagev1.ConflictErrorf("usage task repository differs from work request")
		}
		if task.NamespaceUID != "" && task.NamespaceUID != work.NamespaceUID {
			return storagev1.ConflictErrorf("usage task namespace identity differs from work")
		}
		task.NamespaceUID = work.NamespaceUID
		task.Repository = work.Repository
	}
	if task.StartedAt.IsZero() {
		task.StartedAt = now
	}
	recordUsageTaskPhase(&task, now)
	startedAt, err := encodeTime(task.StartedAt)
	if err != nil {
		return err
	}
	var lastPhaseAt *string
	if len(task.PhaseHistory) > 0 {
		last := task.PhaseHistory[len(task.PhaseHistory)-1].ObservedAt
		if lastPhaseAt, err = encodeOptionalTime(&last); err != nil {
			return err
		}
	}
	data, err := marshalUsageRecord("usage task", task)
	if err != nil {
		return err
	}
	// A merged snapshot keeps the stored name and start, so only the fields
	// a snapshot may fill in change.
	if _, err := tx.Exec(ctx, `INSERT INTO usage_tasks (namespace, task_uid, task_name, namespace_uid, work_id,
			repository, pr_number, session_name, phase, last_phase_at, started_at, data)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (namespace, task_uid) DO UPDATE SET namespace_uid = EXCLUDED.namespace_uid,
			work_id = EXCLUDED.work_id, repository = EXCLUDED.repository, pr_number = EXCLUDED.pr_number,
			session_name = EXCLUDED.session_name, phase = EXCLUDED.phase, last_phase_at = EXCLUDED.last_phase_at,
			data = EXCLUDED.data`,
		task.Namespace, task.TaskUID, task.TaskName, task.NamespaceUID, task.WorkID, task.Repository, task.PRNumber,
		task.SessionName, task.Phase, lastPhaseAt, startedAt, string(data),
	); err != nil {
		return fmt.Errorf("register usage task: %w", err)
	}
	return nil
}

// recordUsageTaskPhase adds the snapshot's phase to the history, recorded at
// now, the database clock of the write, and sets the Task's phase to the
// history's last.
func recordUsageTaskPhase(task *storagev1.UsageTask, now time.Time) {
	recordedAt := now.UTC()
	at := task.PhaseObservedAt
	if at.IsZero() {
		at = recordedAt
	}
	state := storagev1.UsageTaskPhase{Phase: task.Phase, ObservedAt: at.UTC(), RecordedAt: recordedAt, Attempt: task.PhaseAttempt}
	if !slices.ContainsFunc(task.PhaseHistory, func(existing storagev1.UsageTaskPhase) bool {
		return existing.Phase == state.Phase && existing.Attempt == state.Attempt && existing.ObservedAt.Equal(state.ObservedAt)
	}) {
		task.PhaseHistory = append(task.PhaseHistory, state)
	}
	// Snapshots arrive in any order. Distinct observations are all kept, so
	// a late one between two others cannot replace the newer state.
	slices.SortStableFunc(task.PhaseHistory, func(a, b storagev1.UsageTaskPhase) int {
		if order := cmp.Compare(a.ObservedAt.Unix(), b.ObservedAt.Unix()); order != 0 {
			return order
		}
		// Lifecycle timestamps have second precision. Within a second,
		// order by attempt and lifecycle, with terminal states last.
		aOrder, bOrder := usageTaskPhaseOrder(a), usageTaskPhaseOrder(b)
		if aOrder == usageTerminalPhaseOrder || bOrder == usageTerminalPhaseOrder {
			if order := cmp.Compare(aOrder, bOrder); order != 0 {
				return order
			}
		}
		if order := cmp.Compare(a.Attempt, b.Attempt); order != 0 {
			return order
		}
		if order := cmp.Compare(aOrder, bOrder); order != 0 {
			return order
		}
		return a.ObservedAt.Compare(b.ObservedAt)
	})
	task.Phase = task.PhaseHistory[len(task.PhaseHistory)-1].Phase
}

const usageTerminalPhaseOrder = 4

func usageTaskPhaseOrder(state storagev1.UsageTaskPhase) int {
	switch state.Phase {
	case "Pending":
		if state.Attempt > 0 {
			// Retrying Pending follows the attempt that just failed.
			return 3
		}
		return 0
	case "Running":
		return 1
	case "Finalizing":
		return 2
	case "Succeeded", "Failed", "Cancelled":
		return usageTerminalPhaseOrder
	default:
		return 0
	}
}

func mergeUsageTaskSnapshot(task *storagev1.UsageTask, existing storagev1.UsageTask) error {
	if existing.TaskName != task.TaskName || (task.WorkID != "" && existing.WorkID != "" && task.WorkID != existing.WorkID) {
		return storagev1.ConflictErrorf("usage task identity or work ownership changed")
	}
	if task.NamespaceUID != "" && task.NamespaceUID != existing.NamespaceUID {
		return storagev1.ConflictErrorf("usage task namespace identity changed")
	}
	task.NamespaceUID = existing.NamespaceUID
	task.PhaseHistory = existing.PhaseHistory
	if existing.GatewayOwner != nil {
		task.GatewayOwner = existing.GatewayOwner
	}
	if existing.Requester != nil {
		task.Requester = existing.Requester
	}
	// A Task once private stays so.
	task.AHPTurn = task.AHPTurn || existing.AHPTurn
	task.StartedAt = existing.StartedAt
	if task.WorkID == "" {
		task.WorkID = existing.WorkID
	}
	if task.Repository == "" {
		task.Repository = existing.Repository
	}
	if task.PRNumber == 0 {
		task.PRNumber = existing.PRNumber
	}
	if task.Role == "" {
		task.Role = existing.Role
	}
	if task.Runtime == "" {
		task.Runtime = existing.Runtime
	}
	if task.SessionName == "" {
		task.SessionName = existing.SessionName
	}
	return nil
}

// RecordUsage implements storagev1.UsageStore.
func (s *Store) RecordUsage(ctx context.Context, observation storagev1.UsageObservation) error {
	defer s.enterUsageGate(ctx, observation.Namespace)()
	_, err := writeOperation(ctx, s, "RecordUsage", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			return noResult{}, recordUsageObservation(ctx, tx, observation)
		})
	return err
}

// usageGates queue the writes of one process that may take the accounting
// sequence of one namespace. Under serializable isolation such writes cannot
// overlap: the one that reaches the namespace's counter row second waits for
// the first to commit and is then refused, because the row changed after its
// snapshot, and runs again from its start. A write therefore waits here for
// its turn before its transaction begins, holding no connection, and takes
// its snapshot only once the write before it has committed. The counter row
// still orders the writes of different processes.
//
// A write holds at most one gate, takes it before its transaction and
// nothing else after it but the pool and the database, so gates cannot
// deadlock.
var usageGates = struct {
	sync.Mutex
	gates map[usageGateKey]*usageGate
}{gates: map[usageGateKey]*usageGate{}}

// usageGateKey names a namespace of the dataset a Store serves.
type usageGateKey struct {
	store     *Store
	namespace string
}

// usageGate is the gate of one namespace: held is full while a write is
// past it, and writers counts the writes past it or waiting for it, so the
// gate is dropped with its last write.
type usageGate struct {
	held    chan struct{}
	writers int
}

// enterUsageGate waits for the turn of a write that may record a new usage
// observation in namespace, and returns the function that ends the turn,
// which the write calls once its transaction has ended. A write whose
// context ends while it waits goes on without a turn, and the transaction
// runner reports the context's end as it does for any write.
func (s *Store) enterUsageGate(ctx context.Context, namespace string) (leave func()) {
	key := usageGateKey{store: s, namespace: namespace}
	usageGates.Lock()
	gate := usageGates.gates[key]
	if gate == nil {
		gate = &usageGate{held: make(chan struct{}, 1)}
		usageGates.gates[key] = gate
	}
	gate.writers++
	usageGates.Unlock()

	entered := false
	select {
	case gate.held <- struct{}{}:
		entered = true
	case <-ctx.Done():
	}
	return func() {
		if entered {
			<-gate.held
		}
		usageGates.Lock()
		defer usageGates.Unlock()
		if gate.writers--; gate.writers == 0 {
			delete(usageGates.gates, key)
		}
	}
}

// recordUsageObservation records an observation in tx, as RecordUsage does.
func recordUsageObservation(ctx context.Context, tx pgx.Tx, observation storagev1.UsageObservation) error {
	recording, err := prepareUsageObservation(ctx, tx, observation, false)
	if err != nil || recording == nil {
		return err
	}
	if _, err := tx.Exec(ctx, usageRecordingStatement, recording.arguments()...); err != nil {
		return fmt.Errorf("record usage observation: %w", err)
	}
	return nil
}

// usageRecording is a new observation that passed every check, ready to be
// stored by usageRecordingStatement.
type usageRecording struct {
	observation storagev1.UsageObservation
	observedAt  string
	data        []byte
}

// usageRecordingStatement stores a new observation with the next accounting
// sequence of its namespace. It takes the sequence and inserts the
// observation in one statement, so the namespace's counter row is locked
// only from there to the commit, and a counter never advances without its
// observation. Sequences therefore have no gaps and follow the order
// observations commit, which is the order observations with equal times are
// read in.
const usageRecordingStatement = `WITH assigned AS (
		INSERT INTO usage_observation_seqs AS s (namespace, last_seq) VALUES ($1, 1)
		ON CONFLICT (namespace) DO UPDATE SET last_seq = s.last_seq + 1 RETURNING last_seq
	)
	INSERT INTO usage_observations (namespace, id, recorded_seq, namespace_uid, task_uid,
		counter_id, model, observed_at, data)
	SELECT $1, $2, assigned.last_seq, $3, $4, $5, $6, $7, $8 FROM assigned`

func (r *usageRecording) arguments() []any {
	return []any{r.observation.Namespace, r.observation.ID, r.observation.NamespaceUID, r.observation.TaskUID,
		r.observation.CounterID, r.observation.Model, r.observedAt, string(r.data)}
}

// prepareUsageObservation checks an observation and reads what decides its
// recording: the namespace identity of its Task and the observation already
// stored under its ID, in one statement. It returns the recording to store,
// or nil for an observation already recorded unchanged; reusing an ID for a
// different observation is a conflict. With keepFirstObservedAt, a retried
// report keeps the observation time already recorded under its ID, as in the
// SQLite engine, and is checked with that time.
//
// The caller stores the recording last in its transaction, with
// usageRecordingStatement.
func prepareUsageObservation(
	ctx context.Context, tx pgx.Tx, observation storagev1.UsageObservation, keepFirstObservedAt bool,
) (*usageRecording, error) {
	var taskNamespaceUID, storedData *string
	read := func() error {
		if err := tx.QueryRow(ctx, `SELECT
				(SELECT namespace_uid FROM usage_tasks WHERE namespace = $1 AND task_uid = $2 AND $2 <> ''),
				(SELECT data FROM usage_observations WHERE namespace = $1 AND id = $3)`,
			observation.Namespace, observation.TaskUID, observation.ID).Scan(&taskNamespaceUID, &storedData); err != nil {
			return fmt.Errorf("read usage record: %w", err)
		}
		return nil
	}
	var stored storagev1.UsageObservation
	decodeStored := func() error {
		if storedData == nil {
			return nil
		}
		return decodeUsageRecord(*storedData, &stored)
	}
	if keepFirstObservedAt {
		if err := read(); err != nil {
			return nil, err
		}
		if err := decodeStored(); err != nil {
			return nil, err
		}
		if storedData != nil {
			observation.ObservedAt = stored.ObservedAt
		}
	}
	if err := storagev1.ValidateUsageObservation(observation); err != nil {
		return nil, err
	}
	if !keepFirstObservedAt {
		if err := read(); err != nil {
			return nil, err
		}
	}
	if observation.TaskUID != "" && taskNamespaceUID != nil {
		if observation.NamespaceUID != "" && observation.NamespaceUID != *taskNamespaceUID {
			return nil, storagev1.ConflictErrorf("usage observation namespace identity differs from Task")
		}
		observation.NamespaceUID = *taskNamespaceUID
	}
	observation.ObservedAt = observation.ObservedAt.UTC()
	observedAt, err := encodeTime(observation.ObservedAt)
	if err != nil {
		return nil, err
	}
	data, err := marshalUsageRecord("usage observation", observation)
	if err != nil {
		return nil, err
	}
	if !keepFirstObservedAt {
		if err := decodeStored(); err != nil {
			return nil, err
		}
	}
	if storedData != nil {
		if !reflect.DeepEqual(stored, observation) {
			return nil, storagev1.ConflictErrorf("usage observation identity was reused")
		}
		return nil, nil
	}
	return &usageRecording{observation: observation, observedAt: observedAt, data: data}, nil
}

// LinkUsagePullRequest implements storagev1.UsageStore. A link is written
// once; only a created link replaces another, keeping its link time, and a
// created link is never downgraded.
func (s *Store) LinkUsagePullRequest(ctx context.Context, link storagev1.UsagePRLink) error {
	_, err := writeOperation(ctx, s, "LinkUsagePullRequest", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			return noResult{}, linkUsagePullRequest(ctx, tx, now, link)
		})
	return err
}

func linkUsagePullRequest(ctx context.Context, tx pgx.Tx, now time.Time, link storagev1.UsagePRLink) error {
	utcUsageTimes(&link)
	repository, err := lowerRepository("usage PR link", link.Repository)
	if err != nil {
		return err
	}
	link.Repository = repository
	if link.Namespace == "" || link.WorkID == "" || link.Repository == "" || link.Number <= 0 || link.EvidenceID == "" {
		return storagev1.ValidationErrorf("usage PR link requires work, repository, PR and publication evidence")
	}
	if link.Origin != storagev1.UsagePRCreated && link.Origin != storagev1.UsagePRAssisted &&
		link.Origin != storagev1.UsagePRReview {
		return storagev1.ValidationErrorf("unsupported PR relationship")
	}
	if link.LinkedAt.IsZero() {
		link.LinkedAt = now
	}
	work, found, err := readUsageRecord[storagev1.UsageWorkRequest](ctx, tx,
		`SELECT data FROM usage_work_requests WHERE namespace = $1 AND id = $2`, link.Namespace, link.WorkID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: usage work %q in namespace %q", storagev1.ErrNotFound, link.WorkID, link.Namespace)
	}
	if work.Repository != link.Repository {
		return storagev1.ConflictErrorf("PR and work repository differ")
	}
	link.NamespaceUID = work.NamespaceUID
	existing, found, err := readUsageRecord[storagev1.UsagePRLink](ctx, tx,
		`SELECT data FROM usage_pr_links WHERE namespace = $1 AND work_id = $2 AND repository = $3 AND number = $4`,
		link.Namespace, link.WorkID, link.Repository, link.Number)
	if err != nil {
		return err
	}
	if found {
		if existing.Origin == storagev1.UsagePRCreated || link.Origin != storagev1.UsagePRCreated {
			return nil
		}
		link.LinkedAt = existing.LinkedAt
	}
	linkedAt, err := encodeTime(link.LinkedAt)
	if err != nil {
		return err
	}
	data, err := marshalUsageRecord("usage PR link", link)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO usage_pr_links (namespace, work_id, repository, number, namespace_uid,
			linked_at, data)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (namespace, work_id, repository, number) DO UPDATE SET namespace_uid = EXCLUDED.namespace_uid,
			linked_at = EXCLUDED.linked_at, data = EXCLUDED.data`,
		link.Namespace, link.WorkID, link.Repository, link.Number, link.NamespaceUID, linkedAt, string(data),
	); err != nil {
		return fmt.Errorf("link usage pull request: %w", err)
	}
	return nil
}

// RecordUsagePullRequest implements storagev1.UsageStore. Observations are
// kept by their time; recording one again changes nothing.
func (s *Store) RecordUsagePullRequest(ctx context.Context, pr storagev1.UsagePullRequest) error {
	_, err := writeOperation(ctx, s, "RecordUsagePullRequest", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			pr := pr
			utcUsageTimes(&pr)
			repository, err := lowerRepository("usage PR observation", pr.Repository)
			if err != nil {
				return noResult{}, err
			}
			pr.Repository = repository
			if pr.Namespace == "" || pr.Repository == "" || pr.Number <= 0 || pr.ObservedAt.IsZero() {
				return noResult{}, storagev1.ValidationErrorf(
					"usage PR observation requires a namespace, repository, number and timestamp")
			}
			if pr.Ready && (pr.State != "open" || pr.HeadSHA == "" || pr.GitHubID == "") {
				return noResult{}, storagev1.ValidationErrorf("PR readiness requires an identified open PR and exact head")
			}
			if pr.State == "merged" && (pr.GitHubID == "" || pr.MergedAt == nil) {
				return noResult{}, storagev1.ValidationErrorf("merged PR requires GitHub identity and merge time")
			}
			observedAt, err := encodeTime(pr.ObservedAt)
			if err != nil {
				return noResult{}, err
			}
			mergedAt, err := encodeOptionalTime(pr.MergedAt)
			if err != nil {
				return noResult{}, err
			}
			closedAt, err := encodeOptionalTime(pr.ClosedAt)
			if err != nil {
				return noResult{}, err
			}
			if _, err := encodeOptionalTime(pr.CreatedAt); err != nil {
				return noResult{}, err
			}
			data, err := marshalUsageRecord("usage PR observation", pr)
			if err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO usage_pull_requests (namespace, namespace_uid, repository, number,
					observed_at, state, merged_at, closed_at, data)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT DO NOTHING`,
				pr.Namespace, pr.NamespaceUID, pr.Repository, pr.Number, observedAt, pr.State, mergedAt, closedAt, string(data),
			); err != nil {
				return noResult{}, fmt.Errorf("record usage pull request: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// PruneUsage implements storagev1.UsageStore. It expires whole, inactive
// work cohorts, never the early attempts of a retained one. A counter's
// observations stay while any of them belongs to a retained Task or is
// newer than the cutoff, so retention cannot turn an old total into new
// usage. The retention horizon only moves forward.
//
// A Task's last phase time and a pull request's merge, close and link times
// are compared at second precision, as the SQLite engine compares them: a
// time counts as recent when its whole second is at or after the cutoff's.
func (s *Store) PruneUsage(ctx context.Context, before time.Time) error {
	_, err := writeOperationLocking(ctx, s, "PruneUsage", usagePruneLock,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			return noResult{}, pruneUsage(ctx, tx, before)
		})
	return err
}

// usagePruneLock locks every table a prune reads against every other
// transaction, readers included. A prune reads them across every namespace,
// so under serializable isolation each usage write it overlaps with could
// refuse it, and a steady stream of recordings could refuse every attempt.
// A write that only reads them can refuse it too: a replay that finds its
// usage recorded reads the rows the prune deletes and then commits its
// operation receipt, which the prune's own receipt check may have read.
// Taken before the prune's snapshot, the lock lets the transactions in
// progress on these tables finish first and holds new ones until the prune
// commits, so none of them commits while the prune runs. It also orders two
// prunes. Reads of usage wait while a prune runs.
const usagePruneLock = `LOCK TABLE usage_observations, usage_pr_links, usage_pull_requests, usage_tasks,
	usage_work_requests IN ACCESS EXCLUSIVE MODE`

const usagePruneWorks = `DELETE FROM usage_work_requests w WHERE w.started_at < $1
	AND NOT EXISTS (SELECT 1 FROM usage_tasks t WHERE t.namespace = w.namespace AND t.namespace_uid = w.namespace_uid
		AND (t.work_id = w.id OR EXISTS (SELECT 1 FROM usage_pr_links l WHERE l.namespace = w.namespace AND l.work_id = w.id
			AND l.repository = t.repository AND l.number = t.pr_number))
		AND (t.phase NOT IN ('Succeeded', 'Failed', 'Cancelled') OR t.started_at >= $1 OR t.last_phase_at >= $2
			OR EXISTS (SELECT 1 FROM usage_observations o WHERE o.namespace = t.namespace AND o.task_uid = t.task_uid
				AND o.observed_at >= $1 AND o.namespace_uid = t.namespace_uid)))
	AND NOT EXISTS (SELECT 1 FROM usage_pr_links l
		LEFT JOIN usage_pull_requests p ON p.namespace = l.namespace AND p.namespace_uid = l.namespace_uid
			AND p.repository = l.repository AND p.number = l.number AND p.observed_at = (SELECT max(p2.observed_at)
				FROM usage_pull_requests p2 WHERE p2.namespace = l.namespace AND p2.namespace_uid = l.namespace_uid
					AND p2.repository = l.repository AND p2.number = l.number)
		WHERE l.namespace = w.namespace AND l.work_id = w.id
			AND (p.state = 'open' OR COALESCE(p.merged_at, p.closed_at) >= $2
				OR (COALESCE(p.state, 'unknown') NOT IN ('merged', 'closed', 'open')
					AND (p.observed_at >= $1 OR l.linked_at >= $2))))`

const usagePruneTasks = `DELETE FROM usage_tasks t WHERE t.started_at < $1
	AND t.phase IN ('Succeeded', 'Failed', 'Cancelled')
	AND COALESCE(t.last_phase_at < $2, $3)
	AND NOT EXISTS (SELECT 1 FROM usage_work_requests w WHERE w.namespace = t.namespace AND w.id = t.work_id
		AND w.namespace_uid = t.namespace_uid)
	AND NOT EXISTS (SELECT 1 FROM usage_pr_links l JOIN usage_work_requests w ON w.namespace = l.namespace AND w.id = l.work_id
		WHERE l.namespace = t.namespace AND l.repository = t.repository AND l.number = t.pr_number
			AND l.namespace_uid = t.namespace_uid)
	AND NOT EXISTS (SELECT 1 FROM usage_observations o WHERE o.namespace = t.namespace AND o.task_uid = t.task_uid
		AND o.observed_at >= $1 AND o.namespace_uid = t.namespace_uid)`

const usagePruneLinks = `DELETE FROM usage_pr_links l WHERE NOT EXISTS (SELECT 1 FROM usage_work_requests w
	WHERE w.namespace = l.namespace AND w.id = l.work_id AND w.namespace_uid = l.namespace_uid)`

const usagePrunePullRequests = `DELETE FROM usage_pull_requests p WHERE NOT EXISTS (SELECT 1 FROM usage_pr_links l
	WHERE l.namespace = p.namespace AND l.repository = p.repository AND l.number = p.number
		AND l.namespace_uid = p.namespace_uid)`

const usagePruneObservations = `DELETE FROM usage_observations o WHERE o.observed_at < $1
	AND NOT EXISTS (SELECT 1 FROM usage_tasks t WHERE t.namespace = o.namespace AND t.task_uid = o.task_uid
		AND t.namespace_uid = o.namespace_uid)
	AND NOT EXISTS (SELECT 1 FROM usage_observations kept
		JOIN usage_tasks t ON t.namespace = kept.namespace AND t.task_uid = kept.task_uid
		WHERE kept.namespace = o.namespace AND kept.counter_id = o.counter_id AND kept.namespace_uid = o.namespace_uid)
	AND NOT EXISTS (SELECT 1 FROM usage_observations newer WHERE newer.namespace = o.namespace
		AND newer.counter_id = o.counter_id AND newer.observed_at >= $1 AND newer.namespace_uid = o.namespace_uid)`

func pruneUsage(ctx context.Context, tx pgx.Tx, before time.Time) error {
	cutoff, err := encodeTime(before)
	if err != nil {
		return err
	}
	// The second the cutoff falls in: a time at or after its start is in or
	// after the cutoff's whole second.
	second := before.Unix()
	cutoffSecond, err := encodeTime(time.Unix(second, 0))
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, usagePruneWorks, cutoff, cutoffSecond); err != nil {
		return fmt.Errorf("prune usage work: %w", err)
	}
	// A Task without phase history counts as observed at the Unix epoch.
	if _, err := tx.Exec(ctx, usagePruneTasks, cutoff, cutoffSecond, second > 0); err != nil {
		return fmt.Errorf("prune usage tasks: %w", err)
	}
	if _, err := tx.Exec(ctx, usagePruneLinks); err != nil {
		return fmt.Errorf("prune usage PR links: %w", err)
	}
	if _, err := tx.Exec(ctx, usagePrunePullRequests); err != nil {
		return fmt.Errorf("prune usage PR observations: %w", err)
	}
	if _, err := tx.Exec(ctx, usagePruneObservations, cutoff); err != nil {
		return fmt.Errorf("prune usage observations: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO usage_retention AS r (retained_since) VALUES ($1)
		ON CONFLICT (singleton) DO UPDATE SET retained_since = GREATEST(r.retained_since, EXCLUDED.retained_since)`,
		cutoff); err != nil {
		return fmt.Errorf("record usage retention: %w", err)
	}
	return nil
}

// readUsageRecord reads one record's JSON with query and decodes it, in
// UTC. It reports false when no row matches.
func readUsageRecord[T any](ctx context.Context, tx pgx.Tx, query string, args ...any) (T, bool, error) {
	var value T
	var data string
	err := tx.QueryRow(ctx, query, args...).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return value, false, nil
	}
	if err != nil {
		return value, false, fmt.Errorf("read usage record: %w", err)
	}
	if err := decodeUsageRecord(data, &value); err != nil {
		return value, false, err
	}
	return value, true, nil
}

// decodeUsageRecord decodes a stored usage record into target, in UTC.
func decodeUsageRecord[T any](data string, target *T) error {
	return decodeEncodedUsageRecord([]byte(data), target)
}

// decodeEncodedUsageRecord decodes the bytes of a stored usage record into
// target, in UTC.
func decodeEncodedUsageRecord[T any](data []byte, target *T) error {
	if err := json.Unmarshal(data, target); err != nil {
		return fmt.Errorf("decode stored usage record: %w", err)
	}
	utcUsageTimes(target)
	return nil
}

// utcUsageTimes converts the times in a usage record to UTC.
func utcUsageTimes(record any) {
	switch r := record.(type) {
	case *storagev1.UsageWorkRequest:
		r.StartedAt = r.StartedAt.UTC()
	case *storagev1.UsageTask:
		r.StartedAt, r.PhaseObservedAt = r.StartedAt.UTC(), r.PhaseObservedAt.UTC()
		// The history may share its backing array with the caller's record.
		r.PhaseHistory = slices.Clone(r.PhaseHistory)
		for i := range r.PhaseHistory {
			r.PhaseHistory[i].ObservedAt = r.PhaseHistory[i].ObservedAt.UTC()
			r.PhaseHistory[i].RecordedAt = r.PhaseHistory[i].RecordedAt.UTC()
		}
	case *storagev1.UsageObservation:
		r.ObservedAt = r.ObservedAt.UTC()
	case *storagev1.UsagePRLink:
		r.LinkedAt = r.LinkedAt.UTC()
	case *storagev1.UsagePullRequest:
		r.CreatedAt, r.MergedAt, r.ClosedAt = utcTimePointer(r.CreatedAt), utcTimePointer(r.MergedAt), utcTimePointer(r.ClosedAt)
		r.ObservedAt = r.ObservedAt.UTC()
	}
}

func utcTimePointer(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	utc := t.UTC()
	return &utc
}
