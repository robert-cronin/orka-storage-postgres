package pgstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// latestSeqBatchSize bounds the streams one GetLatestExecutionEventSeqs
// statement reads.
const latestSeqBatchSize = 256

// appendedEvent is the result of a deduplicating append its receipt keeps:
// the persisted event and whether the call appended it.
type appendedEvent struct {
	Event    *storagev1.ExecutionEvent
	Appended bool
}

// AppendExecutionEvent implements storagev1.ExecutionEventStore.
func (s *Store) AppendExecutionEvent(
	ctx context.Context, event *storagev1.ExecutionEvent,
) (*storagev1.ExecutionEvent, error) {
	defer s.enterEventUsageGate(ctx, event)()
	result, err := writeOperation(ctx, s, "AppendExecutionEvent", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (appendedEvent, error) {
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return appendedEvent{}, err
			}
			return appendExecutionEvent(ctx, tx, now, event, "", nil)
		})
	if err != nil {
		return nil, err
	}
	return result.Event, nil
}

// AppendExecutionEventIfAbsent implements
// storagev1.DeduplicatingExecutionEventStore.
func (s *Store) AppendExecutionEventIfAbsent(
	ctx context.Context, event *storagev1.ExecutionEvent, dedupeKey string,
) (*storagev1.ExecutionEvent, bool, error) {
	defer s.enterEventUsageGate(ctx, event)()
	result, err := writeOperation(ctx, s, "AppendExecutionEventIfAbsent", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (appendedEvent, error) {
			key, err := storagev1.NormalizeExecutionEventDedupeKey(dedupeKey)
			if err != nil {
				return appendedEvent{}, err
			}
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return appendedEvent{}, err
			}
			return appendExecutionEvent(ctx, tx, now, event, key, nil)
		})
	if err != nil {
		return nil, false, err
	}
	return result.Event, result.Appended, nil
}

// AppendExecutionEventWithPlanIfAbsent implements
// storagev1.AtomicExecutionEventPlanStore.
func (s *Store) AppendExecutionEventWithPlanIfAbsent(
	ctx context.Context, event *storagev1.ExecutionEvent, dedupeKey string, plan *storagev1.PlanState,
) (*storagev1.ExecutionEvent, bool, error) {
	defer s.enterEventUsageGate(ctx, event)()
	result, err := writeOperation(ctx, s, "AppendExecutionEventWithPlanIfAbsent", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (appendedEvent, error) {
			key, err := storagev1.NormalizeExecutionEventDedupeKey(dedupeKey)
			if err != nil {
				return appendedEvent{}, err
			}
			if plan == nil {
				return appendedEvent{}, storagev1.ValidationErrorf("plan state is required")
			}
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return appendedEvent{}, err
			}
			return appendExecutionEvent(ctx, tx, now, event, key, plan)
		})
	if err != nil {
		return nil, false, err
	}
	return result.Event, result.Appended, nil
}

// AppendExecutionEventsIfAbsent implements
// storagev1.GroupedExecutionEventStore: every entry appends in order in one
// transaction, or none does.
func (s *Store) AppendExecutionEventsIfAbsent(
	ctx context.Context, appends []storagev1.ExecutionEventAppend,
) ([]storagev1.ExecutionEventAppendResult, error) {
	events := make([]*storagev1.ExecutionEvent, len(appends))
	for i, entry := range appends {
		events[i] = entry.Event
	}
	defer s.enterEventUsageGate(ctx, events...)()
	return writeOperation(ctx, s, "AppendExecutionEventsIfAbsent", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) ([]storagev1.ExecutionEventAppendResult, error) {
			keys := make([]string, len(appends))
			for i, entry := range appends {
				key, err := storagev1.NormalizeExecutionEventDedupeKey(entry.DedupeKey)
				if err != nil {
					return nil, err
				}
				keys[i] = key
			}
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return nil, err
			}
			results := make([]storagev1.ExecutionEventAppendResult, len(appends))
			for i, entry := range appends {
				appended, err := appendExecutionEvent(ctx, tx, now, entry.Event, keys[i], nil)
				if err != nil {
					return nil, err
				}
				results[i] = storagev1.ExecutionEventAppendResult{Event: appended.Event, Appended: appended.Appended}
			}
			return results, nil
		})
}

// enterEventUsageGate waits for the turn of an append whose events carry
// usage observations of one namespace, as enterUsageGate does, since it may
// take that namespace's accounting sequence. An append without usage waits
// for nothing. Neither does one with usage of several namespaces: a write
// holds one gate at most, and their counter rows order it.
func (s *Store) enterEventUsageGate(ctx context.Context, events ...*storagev1.ExecutionEvent) (leave func()) {
	namespace, found := "", false
	for _, event := range events {
		if event == nil || event.Usage == nil {
			continue
		}
		if found && event.Usage.Observation.Namespace != namespace {
			return func() {}
		}
		namespace, found = event.Usage.Observation.Namespace, true
	}
	if !found {
		return func() {}
	}
	return s.enterUsageGate(ctx, namespace)
}

// appendExecutionEvent appends event, or returns the event of its stream
// that dedupeKey names, after the caller has checked the Task data fence. A
// non-nil plan is stored with a new event. Every check and read comes first.
// The writes that take a sequence go last, in one round trip: the event with
// its stream and Session sequences, then the usage observation the event
// carries with its accounting sequence. Their counter rows are therefore
// held only from there to the commit.
func appendExecutionEvent(
	ctx context.Context, tx pgx.Tx, now time.Time,
	request *storagev1.ExecutionEvent, dedupeKey string, plan *storagev1.PlanState,
) (appendedEvent, error) {
	if request == nil {
		return appendedEvent{}, storagev1.ValidationErrorf("execution event is required")
	}
	event := cloneExecutionEvent(*request)
	if err := normalizeExecutionEvent(&event); err != nil {
		return appendedEvent{}, err
	}
	if event.CreatedAt.IsZero() {
		event.CreatedAt = now
	} else {
		event.CreatedAt = event.CreatedAt.UTC()
	}
	var planState storagev1.PlanState
	if plan != nil {
		planState = *plan
		if strings.TrimSpace(planState.Namespace) != event.Namespace || strings.TrimSpace(planState.TaskName) != event.TaskName {
			return appendedEvent{}, storagev1.ValidationErrorf("plan identity must match execution event task")
		}
	}
	createdAt, err := encodeTime(event.CreatedAt)
	if err != nil {
		return appendedEvent{}, err
	}
	truncation, err := encodeTruncation(event.Truncation)
	if err != nil {
		return appendedEvent{}, err
	}

	if dedupeKey != "" {
		existing, found, err := eventByDedupeKey(ctx, tx, event, dedupeKey)
		if err != nil {
			return appendedEvent{}, err
		}
		if found {
			if !sameExecutionEventIdentity(*existing, event) {
				return appendedEvent{}, fmt.Errorf("%w: execution event dedupe key %q names a different event in stream %s/%s",
					storagev1.ErrDuplicateMismatch, dedupeKey, event.StreamType, event.StreamID)
			}
			return appendedEvent{Event: existing}, nil
		}
	}
	if err := refuseSecondTerminalApproval(ctx, tx, event); err != nil {
		return appendedEvent{}, err
	}
	if plan != nil {
		if err := upsertPlan(ctx, tx, event.Namespace, event.TaskName, planState, now); err != nil {
			return appendedEvent{}, err
		}
	}
	recording, err := prepareExecutionEventUsage(ctx, tx, event.Usage)
	if err != nil {
		return appendedEvent{}, err
	}
	event.Usage = nil

	idPrefix := executionEventIDPrefix(event.Namespace, event.StreamType, event.StreamID)
	batch := &pgx.Batch{}
	batch.Queue(appendExecutionEventStatement,
		event.Namespace, event.StreamType, event.StreamID, event.SessionName, idPrefix,
		dedupeKey, event.Type, event.Severity, event.TaskName, event.AgentName, event.ToolName,
		event.ToolCallID, event.Summary, []byte(event.Content), event.ContentText, truncation, createdAt)
	if recording != nil {
		batch.Queue(usageRecordingStatement, recording.arguments()...)
	}
	results := tx.SendBatch(ctx, batch)
	if err := results.QueryRow().Scan(&event.Seq); err != nil {
		_ = results.Close()
		return appendedEvent{}, fmt.Errorf("append the execution event: %w", err)
	}
	if recording != nil {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return appendedEvent{}, fmt.Errorf("record usage observation: %w", err)
		}
	}
	if err := results.Close(); err != nil {
		return appendedEvent{}, fmt.Errorf("append the execution event: %w", err)
	}
	event.ID = idPrefix + strconv.FormatInt(event.Seq, 10)
	return appendedEvent{Event: &event, Appended: true}, nil
}

// appendExecutionEventStatement appends an event with the next sequence of
// its stream and, for an event of a Session, the Session's next sequence. It
// takes both sequences and inserts the event in one statement, and returns
// the stream sequence. $5 is the event ID without its sequence.
const appendExecutionEventStatement = `WITH stream AS (
		INSERT INTO execution_event_streams (namespace, stream_type, stream_id, last_seq)
		VALUES ($1, $2, $3, 1)
		ON CONFLICT (namespace, stream_type, stream_id) DO UPDATE SET last_seq = execution_event_streams.last_seq + 1
		RETURNING last_seq
	), session AS (
		INSERT INTO execution_event_session_sequences (namespace, session_name, latest_seq)
		SELECT $1, $4::text, 1 WHERE $4::text <> ''
		ON CONFLICT (namespace, session_name) DO UPDATE
			SET latest_seq = execution_event_session_sequences.latest_seq + 1
		RETURNING latest_seq
	)
	INSERT INTO execution_events (id, namespace, stream_type, stream_id, seq, session_seq,
		dedupe_key, type, severity, task_name, session_name, agent_name, tool_name, tool_call_id, summary,
		content_json, content_text, truncation_json, created_at)
	SELECT $5::text || stream.last_seq::text, $1, $2, $3, stream.last_seq, COALESCE((SELECT latest_seq FROM session), 0),
		$6, $7, $8, $9, $4::text, $10, $11, $12, $13, $14, $15, $16, $17
	FROM stream
	RETURNING seq`

// executionEventIDPrefix returns the ID of a stream's events without their
// sequence: the stream's namespace, type and ID, each followed by a slash,
// as in the SQLite engine. An event's ID is the prefix and its sequence. A
// slash or percent sign inside a part is percent-encoded, so two streams
// never share an ID, which keys the event in the dataset. Parts without
// either, such as Kubernetes names, give the SQLite engine's IDs.
func executionEventIDPrefix(namespace, streamType, streamID string) string {
	return eventIDPart.Replace(namespace) + "/" + eventIDPart.Replace(streamType) + "/" + eventIDPart.Replace(streamID) + "/"
}

// eventIDPart percent-encodes the characters that would make a joined event
// ID ambiguous.
var eventIDPart = strings.NewReplacer("%", "%25", "/", "%2F")

// prepareExecutionEventUsage checks the usage observation a new event
// carries, as RecordUsage would, and returns the recording to store with the
// event, or nil when there is none. With KeepFirstObservedAt, a retried
// report keeps the observation time already recorded under its ID, as in the
// SQLite engine.
func prepareExecutionEventUsage(
	ctx context.Context, tx pgx.Tx, usage *storagev1.ExecutionEventUsage,
) (*usageRecording, error) {
	if usage == nil {
		return nil, nil
	}
	return prepareUsageObservation(ctx, tx, usage.Observation, usage.KeepFirstObservedAt)
}

// sameExecutionEventIdentity reports whether a request with a stored event's
// dedupe key belongs to that event's Task, Session and tool call. A field
// left empty on either side matches.
func sameExecutionEventIdentity(stored, requested storagev1.ExecutionEvent) bool {
	same := func(a, b string) bool { return a == "" || b == "" || a == b }
	return same(stored.TaskName, requested.TaskName) &&
		same(stored.SessionName, requested.SessionName) &&
		same(stored.ToolCallID, requested.ToolCallID)
}

const executionEventColumns = `id, namespace, stream_type, stream_id, seq, type, severity, task_name, session_name,
	agent_name, tool_name, tool_call_id, summary, content_json, content_text, truncation_json, created_at`

func eventByDedupeKey(
	ctx context.Context, tx pgx.Tx, event storagev1.ExecutionEvent, dedupeKey string,
) (*storagev1.ExecutionEvent, bool, error) {
	rows, err := tx.Query(ctx, `SELECT `+executionEventColumns+` FROM execution_events
		WHERE namespace = $1 AND stream_type = $2 AND stream_id = $3 AND dedupe_key = $4 AND dedupe_key <> ''`,
		event.Namespace, event.StreamType, event.StreamID, dedupeKey)
	if err != nil {
		return nil, false, fmt.Errorf("read the execution event of a dedupe key: %w", err)
	}
	events, err := scanExecutionEvents(rows)
	if err != nil || len(events) == 0 {
		return nil, false, err
	}
	return &events[0], true, nil
}

// refuseSecondTerminalApproval refuses a terminal approval event for an
// approval that already has one in the stream.
func refuseSecondTerminalApproval(ctx context.Context, tx pgx.Tx, event storagev1.ExecutionEvent) error {
	if !storagev1.IsTerminalApprovalExecutionEventType(event.Type) {
		return nil
	}
	approvalID := storagev1.ApprovalIDFromExecutionEvent(event)
	if approvalID == "" {
		return nil
	}
	rows, err := tx.Query(ctx, `SELECT type, tool_call_id, content_json FROM execution_events
		WHERE namespace = $1 AND stream_type = $2 AND stream_id = $3 AND type = ANY($4)
		ORDER BY seq`,
		event.Namespace, event.StreamType, event.StreamID, []string{
			storagev1.ExecutionEventTypeApprovalApproved, storagev1.ExecutionEventTypeApprovalDeclined,
			storagev1.ExecutionEventTypeApprovalExpired, storagev1.ExecutionEventTypeApprovalCancelled,
		})
	if err != nil {
		return fmt.Errorf("read terminal approval events: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var candidate storagev1.ExecutionEvent
		var content []byte
		if err := rows.Scan(&candidate.Type, &candidate.ToolCallID, &content); err != nil {
			return fmt.Errorf("read a terminal approval event: %w", err)
		}
		candidate.Content = content
		if storagev1.ApprovalIDFromExecutionEvent(candidate) == approvalID {
			return storagev1.TerminalApprovalConflict(candidate.Type, approvalID)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read terminal approval events: %w", err)
	}
	return nil
}

// ListExecutionEvents implements storagev1.ExecutionEventStore: events in
// stream sequence order. It checks the Task data fence ctx carries first.
func (s *Store) ListExecutionEvents(
	ctx context.Context, filter storagev1.ExecutionEventFilter,
) ([]storagev1.ExecutionEvent, error) {
	var listed []storagev1.ExecutionEvent
	err := s.read(ctx, "ListExecutionEvents", func(ctx context.Context, tx pgx.Tx) error {
		listed = nil
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		filter := filter.Normalized()
		if err := filter.Validate(); err != nil {
			return err
		}
		where := []string{"seq > $1"}
		args := []any{filter.AfterSeq}
		add := func(condition string, value any) {
			args = append(args, value)
			where = append(where, fmt.Sprintf(condition, len(args)))
		}
		if filter.Namespace != "" {
			add("namespace = $%d", filter.Namespace)
		}
		if filter.StreamType != "" {
			add("stream_type = $%d", filter.StreamType)
		}
		if filter.StreamID != "" {
			add("stream_id = $%d", filter.StreamID)
		}
		if filter.TaskName != "" {
			add("task_name = $%d", filter.TaskName)
		}
		if filter.SessionName != "" {
			add("session_name = $%d", filter.SessionName)
		}
		if len(filter.EventTypes) > 0 {
			add("type = ANY($%d)", filter.EventTypes)
		}
		args = append(args, filter.Limit)
		rows, err := tx.Query(ctx, `SELECT `+executionEventColumns+` FROM execution_events
			WHERE `+strings.Join(where, " AND ")+`
			ORDER BY namespace, stream_type, stream_id, seq
			LIMIT $`+fmt.Sprint(len(args)), args...)
		if err != nil {
			return fmt.Errorf("list execution events: %w", err)
		}
		listed, err = scanExecutionEvents(rows)
		return err
	})
	if err != nil {
		return nil, err
	}
	return listed, nil
}

// ListSessionExecutionEvents implements storagev1.ExecutionEventStore: a
// Session's events across its Tasks in Session sequence order, and the
// Session's latest sequence, read from one snapshot.
func (s *Store) ListSessionExecutionEvents(
	ctx context.Context, filter storagev1.SessionExecutionEventFilter,
) ([]storagev1.SessionExecutionEvent, int64, error) {
	filter = filter.Normalized()
	if err := filter.Validate(); err != nil {
		return nil, 0, err
	}
	var listed []storagev1.SessionExecutionEvent
	var latest int64
	err := s.read(ctx, "ListSessionExecutionEvents", func(ctx context.Context, tx pgx.Tx) error {
		listed = []storagev1.SessionExecutionEvent{}
		args := []any{filter.Namespace, filter.SessionName, filter.AfterSeq, filter.Limit}
		typed := ""
		if len(filter.EventTypes) > 0 {
			args = append(args, filter.EventTypes)
			typed = " AND type = ANY($5)"
		}
		// The latest sequence and the page go to the database together, and
		// are read from the one snapshot of this transaction.
		batch := &pgx.Batch{}
		batch.Queue(`SELECT greatest(
				(SELECT coalesce(max(session_seq), 0) FROM execution_events WHERE namespace = $1 AND session_name = $2),
				(SELECT coalesce(max(latest_seq), 0) FROM execution_event_session_sequences
					WHERE namespace = $1 AND session_name = $2))`,
			filter.Namespace, filter.SessionName)
		batch.Queue(`SELECT session_seq, `+executionEventColumns+` FROM execution_events
			WHERE namespace = $1 AND session_name = $2 AND session_seq > $3`+typed+`
			ORDER BY session_seq
			LIMIT $4`, args...)
		results := tx.SendBatch(ctx, batch)
		defer func() { _ = results.Close() }()
		if err := results.QueryRow().Scan(&latest); err != nil {
			return fmt.Errorf("read the latest session execution event sequence: %w", err)
		}
		rows, err := results.Query()
		if err != nil {
			return fmt.Errorf("list session execution events: %w", err)
		}
		defer rows.Close()
		var sessionSeq int64
		scanner := newExecutionEventScanner(&sessionSeq)
		for rows.Next() {
			event, err := scanner.scan(rows)
			if err != nil {
				return err
			}
			listed = append(listed, storagev1.SessionExecutionEvent{ExecutionEvent: event, SessionSeq: sessionSeq, TaskSeq: event.Seq})
			latest = max(latest, sessionSeq)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("list session execution events: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return listed, latest, nil
}

// GetLatestExecutionEventSeq implements storagev1.ExecutionEventStore: the
// latest sequence of a stream, or zero when it is empty.
func (s *Store) GetLatestExecutionEventSeq(ctx context.Context, namespace, streamType, streamID string) (int64, error) {
	filter := storagev1.ExecutionEventFilter{Namespace: namespace, StreamType: streamType, StreamID: streamID}.Normalized()
	if err := filter.Validate(); err != nil {
		return 0, err
	}
	var seq int64
	err := s.read(ctx, "GetLatestExecutionEventSeq", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT coalesce(max(seq), 0) FROM execution_events
			WHERE namespace = $1 AND stream_type = $2 AND stream_id = $3`,
			filter.Namespace, filter.StreamType, filter.StreamID).Scan(&seq); err != nil {
			return fmt.Errorf("read the latest execution event sequence: %w", err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return seq, nil
}

// GetLatestExecutionEventSeqs implements storagev1.ExecutionEventStore: the
// latest sequence of each requested stream, by trimmed stream ID, read in
// bounded batches from one snapshot.
func (s *Store) GetLatestExecutionEventSeqs(
	ctx context.Context, namespace, streamType string, streamIDs []string,
) (map[string]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	filter := storagev1.ExecutionEventFilter{Namespace: namespace, StreamType: streamType}.Normalized()
	if err := filter.Validate(); err != nil {
		return nil, err
	}
	requested := make([]string, 0, len(streamIDs))
	seen := make(map[string]bool, len(streamIDs))
	for _, streamID := range streamIDs {
		streamID = strings.TrimSpace(streamID)
		if !seen[streamID] {
			seen[streamID] = true
			requested = append(requested, streamID)
		}
	}
	sequences := make(map[string]int64, len(requested))
	err := s.read(ctx, "GetLatestExecutionEventSeqs", func(ctx context.Context, tx pgx.Tx) error {
		for _, streamID := range requested {
			sequences[streamID] = 0
		}
		for start := 0; start < len(requested); start += latestSeqBatchSize {
			batch := requested[start:min(start+latestSeqBatchSize, len(requested))]
			if err := readLatestSeqBatch(ctx, tx, filter.Namespace, filter.StreamType, batch, sequences); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return sequences, nil
}

// readLatestSeqBatch reads the head of each stream in batch through the
// stream's primary key, without scanning its history.
func readLatestSeqBatch(
	ctx context.Context, tx pgx.Tx, namespace, streamType string, batch []string, sequences map[string]int64,
) error {
	rows, err := tx.Query(ctx, `SELECT requested.stream_id, coalesce((
			SELECT seq FROM execution_events
			WHERE namespace = $1 AND stream_type = $2 AND stream_id = requested.stream_id COLLATE "C"
			ORDER BY seq DESC LIMIT 1), 0)
		FROM unnest($3::text[]) AS requested(stream_id)`, namespace, streamType, batch)
	if err != nil {
		return fmt.Errorf("read the latest execution event sequences: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var streamID string
		var seq int64
		if err := rows.Scan(&streamID, &seq); err != nil {
			return fmt.Errorf("read a latest execution event sequence: %w", err)
		}
		sequences[streamID] = seq
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the latest execution event sequences: %w", err)
	}
	return nil
}

// DeleteExecutionEvents implements storagev1.ExecutionEventStore: every
// event of one stream, and its sequence counter, so a new stream of the same
// name starts again at 1. Session sequences are kept.
func (s *Store) DeleteExecutionEvents(ctx context.Context, namespace, streamType, streamID string) error {
	_, err := writeOperation(ctx, s, "DeleteExecutionEvents", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			filter := storagev1.ExecutionEventFilter{Namespace: namespace, StreamType: streamType, StreamID: streamID}.Normalized()
			if err := filter.Validate(); err != nil {
				return noResult{}, err
			}
			taskName := ""
			if filter.StreamType == storagev1.ExecutionEventStreamTypeTask {
				taskName = filter.StreamID
			}
			if err := deleteTaskData(ctx, tx, filter.Namespace, taskName,
				`DELETE FROM execution_events WHERE namespace = $1 AND stream_type = $2 AND stream_id = $3`,
				filter.Namespace, filter.StreamType, filter.StreamID); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM execution_event_streams
				WHERE namespace = $1 AND stream_type = $2 AND stream_id = $3`,
				filter.Namespace, filter.StreamType, filter.StreamID); err != nil {
				return noResult{}, fmt.Errorf("delete the execution event stream: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// detachSessionExecutionEvents removes a deleted Session's events from its
// timeline, keeping them in their streams, and deletes its sequence counter.
func detachSessionExecutionEvents(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	if _, err := tx.Exec(ctx, `UPDATE execution_events SET session_name = '', session_seq = 0
		WHERE namespace = $1 AND session_name = $2`, namespace, name); err != nil {
		return fmt.Errorf("detach the execution events of session %s/%s: %w", namespace, name, err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM execution_event_session_sequences WHERE namespace = $1 AND session_name = $2`,
		namespace, name); err != nil {
		return fmt.Errorf("delete the execution event sequence of session %s/%s: %w", namespace, name, err)
	}
	return nil
}

func scanExecutionEvents(rows pgx.Rows) ([]storagev1.ExecutionEvent, error) {
	defer rows.Close()
	var events []storagev1.ExecutionEvent
	scanner := newExecutionEventScanner()
	for rows.Next() {
		event, err := scanner.scan(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read execution events: %w", err)
	}
	return events, nil
}

// executionEventScanner reads the events of a result in
// executionEventColumns order, after any leading columns, into one set of
// destinations that it builds once for all rows.
type executionEventScanner struct {
	event      storagev1.ExecutionEvent
	content    []byte
	truncation *string
	createdAt  string
	dest       []any
}

// newExecutionEventScanner returns a scanner whose rows begin with the
// columns that leading receives.
func newExecutionEventScanner(leading ...any) *executionEventScanner {
	s := &executionEventScanner{}
	s.dest = append(append(make([]any, 0, len(leading)+17), leading...),
		&s.event.ID, &s.event.Namespace, &s.event.StreamType, &s.event.StreamID, &s.event.Seq, &s.event.Type,
		&s.event.Severity, &s.event.TaskName, &s.event.SessionName, &s.event.AgentName, &s.event.ToolName,
		&s.event.ToolCallID, &s.event.Summary, &s.content, &s.event.ContentText, &s.truncation, &s.createdAt)
	return s
}

// scan reads the event of the row that rows is on.
func (s *executionEventScanner) scan(rows pgx.Rows) (storagev1.ExecutionEvent, error) {
	// An event keeps the content it was read with, so the next row must not
	// be read into the same bytes.
	s.event, s.content, s.truncation = storagev1.ExecutionEvent{}, nil, nil
	if err := rows.Scan(s.dest...); err != nil {
		return storagev1.ExecutionEvent{}, fmt.Errorf("read an execution event: %w", err)
	}
	event := s.event
	if len(s.content) > 0 {
		event.Content = s.content
	}
	if s.truncation != nil && strings.TrimSpace(*s.truncation) != "" {
		var decoded storagev1.ExecutionEventTruncation
		if err := json.Unmarshal([]byte(*s.truncation), &decoded); err != nil {
			return storagev1.ExecutionEvent{}, fmt.Errorf("decode execution event truncation metadata: %w", err)
		}
		event.Truncation = &decoded
	}
	var err error
	if event.CreatedAt, err = decodeTime(s.createdAt); err != nil {
		return storagev1.ExecutionEvent{}, err
	}
	return event, nil
}

// normalizeExecutionEvent trims an event's identifiers, applies the default
// stream type and severity, and refuses what the contract does not accept.
// Content that is only whitespace is no content.
func normalizeExecutionEvent(event *storagev1.ExecutionEvent) error {
	event.Namespace = strings.TrimSpace(event.Namespace)
	event.StreamType = strings.TrimSpace(event.StreamType)
	if event.StreamType == "" {
		event.StreamType = storagev1.ExecutionEventStreamTypeTask
	}
	event.StreamID = strings.TrimSpace(event.StreamID)
	event.Type = strings.TrimSpace(event.Type)
	event.Severity = storagev1.NormalizeExecutionEventSeverity(event.Severity)
	event.TaskName = strings.TrimSpace(event.TaskName)
	event.SessionName = strings.TrimSpace(event.SessionName)
	event.AgentName = strings.TrimSpace(event.AgentName)
	event.ToolName = strings.TrimSpace(event.ToolName)
	event.ToolCallID = strings.TrimSpace(event.ToolCallID)
	if event.Namespace == "" {
		return storagev1.ValidationErrorf("execution event namespace is required")
	}
	if !storagev1.IsValidExecutionEventStreamType(event.StreamType) {
		return storagev1.ValidationErrorf("unsupported execution event stream type %q", event.StreamType)
	}
	if event.StreamID == "" {
		return storagev1.ValidationErrorf("execution event stream id is required")
	}
	if !storagev1.IsValidExecutionEventType(event.Type) {
		return storagev1.ValidationErrorf("unsupported execution event type %q", event.Type)
	}
	event.Content = bytes.TrimSpace(event.Content)
	if len(event.Content) == 0 {
		event.Content = nil
	} else if !json.Valid(event.Content) {
		return storagev1.ValidationErrorf("invalid execution event payload: content is not valid JSON")
	}
	return nil
}

// cloneExecutionEvent copies an event so normalizing it leaves the caller's
// unchanged.
func cloneExecutionEvent(event storagev1.ExecutionEvent) storagev1.ExecutionEvent {
	if event.Content != nil {
		event.Content = append(json.RawMessage(nil), event.Content...)
	}
	if event.Truncation != nil {
		truncation := *event.Truncation
		event.Truncation = &truncation
	}
	return event
}

// encodeTruncation returns the stored form of truncation metadata: nil for
// none.
func encodeTruncation(truncation *storagev1.ExecutionEventTruncation) (*string, error) {
	if truncation == nil || truncation.Empty() {
		return nil, nil
	}
	data, err := json.Marshal(truncation)
	if err != nil {
		return nil, fmt.Errorf("encode execution event truncation metadata: %w", err)
	}
	encoded := string(data)
	return &encoded, nil
}
