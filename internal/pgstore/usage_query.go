package pgstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// usageReportQuery selects one namespace's report records: whole work
// cohorts and the separate activity-period Tasks first, then every
// observation of the counters they touched, since counter history, including
// earlier Tasks', is needed for cumulative deltas and access checks. Model
// matching is conservative here; the report applies it to the final
// measurements. Pull request state needs only the latest observation at asOf
// plus historical merge evidence.
//
// The period's bounds are index conditions: a missing bound is the empty
// string, below every orka_time, or "~", above every one, since an orka_time
// starts with a digit. A report of a week therefore reads that week's Tasks
// and observations, not the namespace's history up to asOf. The
// observations of the period that belong to no Task are found by looking
// each Task up once, not once for every observation of it.
//
// record_limit, when not NULL, is one more than the records the caller can
// still take. Each kind's selection stops there, which leaves the caller
// enough rows to refuse the selection as too large. Rows are a kind and its
// record, and come in kind order, and each kind in its report order: works
// and Tasks by start, observations by time and then accounting order, links
// by work, and pull request observations by time and then number as text.
const usageReportQuery = `WITH
selection AS (
	SELECT $1::text COLLATE "C" AS namespace, $2::text COLLATE "C" AS namespace_uid, $3::text COLLATE "C" AS as_of,
		COALESCE($4::text COLLATE "C", '') AS from_at, COALESCE($5::text COLLATE "C", '~') AS until_at,
		$6::text COLLATE "C" AS repository,
		$7::text COLLATE "C" AS kind, $8::text COLLATE "C" AS model, $9::text COLLATE "C" AS work_id,
		$10::bigint AS record_limit
),
candidate_works AS (
	SELECT w.id FROM usage_work_requests w, selection f
	WHERE w.namespace = f.namespace AND w.started_at <= f.as_of
		AND (f.namespace_uid IS NULL OR w.namespace_uid = f.namespace_uid)
		AND (f.work_id = '' OR w.id = f.work_id)
		AND w.started_at >= f.from_at AND w.started_at < f.until_at
		AND (f.repository = '' OR w.repository = f.repository)
		AND (f.kind = '' OR w.kind = f.kind)
),
work_tasks AS (
	SELECT w.id AS work_id, t.task_uid FROM candidate_works w CROSS JOIN selection f
	JOIN usage_tasks t ON t.namespace = f.namespace AND t.work_id = w.id
	WHERE t.started_at <= f.as_of AND (f.namespace_uid IS NULL OR t.namespace_uid = f.namespace_uid)
	UNION
	SELECT w.id, t.task_uid FROM candidate_works w CROSS JOIN selection f
	JOIN usage_pr_links l ON l.namespace = f.namespace AND l.work_id = w.id
	JOIN usage_tasks t ON t.namespace = f.namespace AND t.repository = l.repository AND t.pr_number = l.number
		AND t.namespace_uid = l.namespace_uid
	WHERE t.started_at <= f.as_of AND l.linked_at <= f.as_of
		AND (f.namespace_uid IS NULL OR l.namespace_uid = f.namespace_uid)
),
selected_works AS (
	SELECT w.id FROM candidate_works w, selection f
	WHERE f.model = '' OR EXISTS (
		SELECT 1 FROM work_tasks t JOIN usage_observations o ON o.namespace = f.namespace AND o.task_uid = t.task_uid
		WHERE t.work_id = w.id AND o.observed_at <= f.as_of AND o.model = f.model
			AND (f.namespace_uid IS NULL OR o.namespace_uid = f.namespace_uid))
	LIMIT (SELECT record_limit FROM selection)
),
selected_tasks AS (
	SELECT task_uid FROM work_tasks WHERE work_id IN (SELECT id FROM selected_works)
	UNION
	SELECT t.task_uid FROM usage_tasks t CROSS JOIN selection f
	LEFT JOIN usage_work_requests w ON w.namespace = t.namespace AND w.id = t.work_id AND w.namespace_uid = t.namespace_uid
	WHERE f.work_id = '' AND t.namespace = f.namespace AND t.started_at <= f.as_of
		AND (f.namespace_uid IS NULL OR t.namespace_uid = f.namespace_uid)
		AND t.started_at >= f.from_at AND t.started_at < f.until_at
		AND (f.repository = '' OR t.repository = f.repository)
		AND (f.kind = '' OR COALESCE(w.kind, CASE WHEN t.pr_number > 0 THEN 'pull_request' ELSE '' END) = f.kind)
		AND (f.model = '' OR EXISTS (SELECT 1 FROM usage_observations o
			WHERE o.namespace = t.namespace AND o.task_uid = t.task_uid AND o.observed_at <= f.as_of
				AND (f.namespace_uid IS NULL OR o.namespace_uid = f.namespace_uid) AND o.model = f.model))
),
period_observations AS (
	SELECT o.task_uid, o.namespace_uid, o.counter_id FROM usage_observations o, selection f
	WHERE f.work_id = '' AND f.repository = '' AND f.kind = '' AND o.namespace = f.namespace AND o.observed_at <= f.as_of
		AND (f.namespace_uid IS NULL OR o.namespace_uid = f.namespace_uid)
		AND o.observed_at >= f.from_at AND o.observed_at < f.until_at
		AND (f.model = '' OR o.model = f.model)
),
selected_counters AS (
	SELECT o.counter_id FROM usage_observations o, selection f
	WHERE o.namespace = f.namespace AND o.observed_at <= f.as_of AND o.task_uid IN (SELECT task_uid FROM selected_tasks)
		AND (f.namespace_uid IS NULL OR o.namespace_uid = f.namespace_uid)
	UNION
	SELECT p.counter_id FROM period_observations p
	WHERE (p.task_uid, p.namespace_uid) IN (
		SELECT d.task_uid, d.namespace_uid
		FROM (SELECT DISTINCT task_uid, namespace_uid FROM period_observations) d, selection f
		WHERE NOT EXISTS (SELECT 1 FROM usage_tasks t WHERE t.namespace = f.namespace AND t.task_uid = d.task_uid
			AND t.started_at <= f.as_of AND t.namespace_uid = d.namespace_uid))
),
selected_observations AS MATERIALIZED (
	SELECT o.* FROM usage_observations o, selection f
	WHERE o.namespace = f.namespace AND o.observed_at <= f.as_of AND o.counter_id IN (SELECT counter_id FROM selected_counters)
		AND (f.namespace_uid IS NULL OR o.namespace_uid = f.namespace_uid)
	LIMIT (SELECT record_limit FROM selection)
),
retained_tasks AS MATERIALIZED (
	SELECT t.* FROM (SELECT task_uid FROM selected_tasks UNION SELECT task_uid FROM selected_observations) ids
	CROSS JOIN selection f
	JOIN usage_tasks t ON t.namespace = f.namespace AND t.task_uid = ids.task_uid
	WHERE t.started_at <= f.as_of AND (f.namespace_uid IS NULL OR t.namespace_uid = f.namespace_uid)
	LIMIT (SELECT record_limit FROM selection)
)
SELECT kind, data FROM (
SELECT 'work'::text COLLATE "C" AS kind, w.data, w.started_at::text COLLATE "C" AS ord_time, w.id AS ord_key,
	''::text COLLATE "C" AS ord_tie, 0::bigint AS ord_seq
FROM usage_work_requests w, selection f
WHERE w.namespace = f.namespace AND w.started_at <= f.as_of
	AND (f.namespace_uid IS NULL OR w.namespace_uid = f.namespace_uid)
	AND (w.id IN (SELECT id FROM selected_works) OR w.id IN (SELECT work_id FROM retained_tasks))
UNION ALL SELECT 'task', data, started_at::text, task_uid, '', 0 FROM retained_tasks
UNION ALL SELECT 'observation', data, observed_at::text, '', '', recorded_seq FROM selected_observations
UNION ALL SELECT 'link', l.data, '', l.work_id, l.repository, l.number FROM usage_pr_links l, selection f
WHERE l.namespace = f.namespace AND l.work_id IN (SELECT id FROM selected_works) AND l.linked_at <= f.as_of
	AND (f.namespace_uid IS NULL OR l.namespace_uid = f.namespace_uid)
UNION ALL SELECT 'pr', p.data, p.observed_at::text, p.number::text COLLATE "C", p.repository, 0
FROM usage_pull_requests p, selection f
WHERE p.namespace = f.namespace AND p.observed_at <= f.as_of AND (f.namespace_uid IS NULL OR p.namespace_uid = f.namespace_uid)
	AND (p.merged_at IS NOT NULL OR p.observed_at = (SELECT max(latest.observed_at) FROM usage_pull_requests latest
		WHERE latest.namespace = p.namespace AND latest.namespace_uid = p.namespace_uid
			AND latest.repository = p.repository AND latest.number = p.number AND latest.observed_at <= f.as_of))
	AND (p.repository, p.number) IN (SELECT l.repository, l.number FROM usage_pr_links l
		WHERE l.namespace = f.namespace AND l.work_id IN (SELECT id FROM selected_works) AND l.linked_at <= f.as_of
			AND l.namespace_uid = p.namespace_uid)
) records
ORDER BY kind, ord_time, ord_key, ord_tie, ord_seq
LIMIT (SELECT record_limit FROM selection)`

// LoadUsage implements storagev1.UsageStore: the report records of each
// namespace, in the filter's order, read from one snapshot. A zero AsOf is
// the database clock.
func (s *Store) LoadUsage(ctx context.Context, filter storagev1.UsageFilter) (storagev1.UsageData, error) {
	if len(filter.Namespaces) == 0 {
		return storagev1.UsageData{}, storagev1.ValidationErrorf("usage report requires explicit namespaces")
	}
	from, err := encodeUsageBound(filter.From)
	if err != nil {
		return storagev1.UsageData{}, err
	}
	until, err := encodeUsageBound(filter.Until)
	if err != nil {
		return storagev1.UsageData{}, err
	}
	var data storagev1.UsageData
	err = s.read(ctx, "LoadUsage", func(ctx context.Context, tx pgx.Tx) error {
		asOf := filter.AsOf
		if asOf.IsZero() {
			if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&asOf); err != nil {
				return fmt.Errorf("read the database clock: %w", err)
			}
		}
		encodedAsOf, err := encodeTime(asOf)
		if err != nil {
			return err
		}
		var result storagev1.UsageData
		for _, namespace := range filter.Namespaces {
			if namespace == "" {
				return storagev1.ValidationErrorf("usage report namespace must not be empty")
			}
			if filter.NamespaceUIDs != nil && filter.NamespaceUIDs[namespace] == "" {
				return storagev1.ValidationErrorf("usage report requires a verified namespace UID")
			}
			if err := loadUsageNamespace(ctx, tx, namespace, filter, encodedAsOf, from, until, &result); err != nil {
				return err
			}
		}
		var since string
		switch err := tx.QueryRow(ctx, `SELECT retained_since FROM usage_retention`).Scan(&since); {
		case err == nil:
			at, err := decodeTime(since)
			if err != nil {
				return err
			}
			result.RetainedSince = &at
		case !errors.Is(err, pgx.ErrNoRows):
			return fmt.Errorf("read usage retention: %w", err)
		}
		data = result
		return nil
	})
	if err != nil {
		return storagev1.UsageData{}, err
	}
	return data, nil
}

// encodeUsageBound encodes a report period bound, nil when it is zero.
func encodeUsageBound(t time.Time) (*string, error) {
	if t.IsZero() {
		return nil, nil
	}
	return encodeOptionalTime(&t)
}

func loadUsageNamespace(ctx context.Context, tx pgx.Tx, namespace string, filter storagev1.UsageFilter,
	asOf string, from, until *string, result *storagev1.UsageData,
) error {
	var namespaceUID *string
	if filter.NamespaceUIDs != nil {
		uid := filter.NamespaceUIDs[namespace]
		namespaceUID = &uid
	}
	loaded := len(result.Works) + len(result.Tasks) + len(result.Observations) + len(result.Links) + len(result.PullRequests)
	var limit *int64
	if filter.MaxRecords > 0 {
		remaining := int64(filter.MaxRecords-loaded) + 1
		limit = &remaining
	}
	rows, err := tx.Query(ctx, usageReportQuery, namespace, namespaceUID, asOf, from, until,
		strings.ToLower(filter.Repository), filter.Kind, filter.Model, filter.WorkID, limit)
	if err != nil {
		return fmt.Errorf("load usage of namespace %q: %w", namespace, err)
	}
	defer rows.Close()
	for rows.Next() {
		loaded++
		if filter.MaxRecords > 0 && loaded > filter.MaxRecords {
			return storagev1.ErrUsageSelectionTooLarge
		}
		// Both columns are text, which a row holds as its bytes until the
		// next row is read, so a record is decoded where it lies.
		raw := rows.RawValues()
		switch string(raw[0]) {
		case "work":
			err = appendEncodedUsageRecord(&result.Works, raw[1])
		case "task":
			err = appendEncodedUsageRecord(&result.Tasks, raw[1])
		case "observation":
			err = appendEncodedUsageRecord(&result.Observations, raw[1])
		case "link":
			err = appendEncodedUsageRecord(&result.Links, raw[1])
		case "pr":
			err = appendEncodedUsageRecord(&result.PullRequests, raw[1])
		}
		if err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("load usage of namespace %q: %w", namespace, err)
	}
	return nil
}

// appendEncodedUsageRecord decodes the bytes of a stored usage record and
// appends it to values.
func appendEncodedUsageRecord[T any](values *[]T, data []byte) error {
	var value T
	if err := decodeEncodedUsageRecord(data, &value); err != nil {
		return err
	}
	*values = append(*values, value)
	return nil
}

func appendUsageRecord[T any](values *[]T, data string) error {
	var value T
	if err := decodeUsageRecord(data, &value); err != nil {
		return err
	}
	*values = append(*values, value)
	return nil
}

// readUsageRecords returns the decoded records query selects, never nil.
func readUsageRecords[T any](ctx context.Context, tx pgx.Tx, query string, args ...any) ([]T, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read usage records: %w", err)
	}
	defer rows.Close()
	result := []T{}
	for rows.Next() {
		var data string
		if err := rows.Scan(&data); err != nil {
			return nil, fmt.Errorf("read usage records: %w", err)
		}
		if err := appendUsageRecord(&result, data); err != nil {
			return nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read usage records: %w", err)
	}
	return result, nil
}

// usageUnobserved is the latest observation time of a pull request never
// observed: the Unix epoch, as the SQLite engine counts it.
const usageUnobserved = "1970-01-01T00:00:00.000000000Z"

// ListUsagePullRequestLinks implements storagev1.UsageStore: up to limit of
// a monitor's linked pull requests not known to be merged and last observed
// before the cutoff, least recently observed first. A pull request linked
// from several works is listed once, with the link of the first work by ID.
func (s *Store) ListUsagePullRequestLinks(
	ctx context.Context, namespace, monitorUID string, before time.Time, limit int,
) ([]storagev1.UsagePRLink, error) {
	if limit <= 0 || limit > 100 {
		return nil, storagev1.ValidationErrorf("usage outcome refresh limit must be between 1 and 100")
	}
	cutoff, err := encodeTime(before)
	if err != nil {
		return nil, err
	}
	var links []storagev1.UsagePRLink
	err = s.read(ctx, "ListUsagePullRequestLinks", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		links, err = readUsageRecords[storagev1.UsagePRLink](ctx, tx, usagePullRequestRefreshQuery,
			namespace, monitorUID, cutoff, limit, usageUnobserved)
		return err
	})
	if err != nil {
		return nil, err
	}
	return links, nil
}

// usagePullRequestRefreshQuery groups a monitor's links by pull request,
// keeping only the lowest work ID, finds each pull request's latest
// observation through the observations' key, and reads the representative
// link once for each pull request within the limit. Neither the links nor the
// observation history are copied per pull request.
const usagePullRequestRefreshQuery = `WITH linked AS (
	SELECT l.namespace_uid, l.repository, l.number, min(l.work_id) AS work_id
	FROM usage_pr_links l
	JOIN usage_work_requests w ON w.namespace = l.namespace AND w.id = l.work_id AND w.namespace_uid = l.namespace_uid
	WHERE l.namespace = $1 AND w.monitor_uid = $2
	GROUP BY l.namespace_uid, l.repository, l.number
),
refresh AS (
	SELECT g.*, COALESCE((SELECT max(p.observed_at) FROM usage_pull_requests p
		WHERE p.namespace = $1 AND p.namespace_uid = g.namespace_uid AND p.repository = g.repository
			AND p.number = g.number), $5) AS last_observed
	FROM linked g
	WHERE NOT EXISTS (SELECT 1 FROM usage_pull_requests merged WHERE merged.namespace = $1
		AND merged.namespace_uid = g.namespace_uid AND merged.repository = g.repository
		AND merged.number = g.number AND merged.state = 'merged')
)
SELECT l.data FROM refresh g
JOIN usage_pr_links l ON l.namespace = $1 AND l.work_id = g.work_id AND l.repository = g.repository AND l.number = g.number
WHERE g.last_observed < $3
ORDER BY g.last_observed, g.repository, g.number, g.namespace_uid
LIMIT $4`

// ListTaskCounterObservations implements
// storagev1.TaskUsageObservationReader.
func (s *Store) ListTaskCounterObservations(ctx context.Context, namespace, taskUID string) ([]storagev1.UsageObservation, error) {
	var observations []storagev1.UsageObservation
	err := s.read(ctx, "ListTaskCounterObservations", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		observations, err = taskCounterObservations(ctx, tx, namespace, taskUID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return observations, nil
}

// taskCounterObservations reads every observation of the counters a Task
// has observed, in accounting order: by observed time, then in the order
// the observations committed.
func taskCounterObservations(ctx context.Context, tx pgx.Tx, namespace, taskUID string) ([]storagev1.UsageObservation, error) {
	return readUsageRecords[storagev1.UsageObservation](ctx, tx, `SELECT data FROM usage_observations
		WHERE namespace = $1 AND counter_id IN (
			SELECT counter_id FROM usage_observations WHERE namespace = $1 AND task_uid = $2)
		ORDER BY observed_at, recorded_seq`, namespace, taskUID)
}

// usageSpace holds every character unicode.IsSpace reports, for SQL's btrim
// to remove what strings.TrimSpace does.
var usageSpace = func() string {
	var space strings.Builder
	write := func(lo, hi, stride uint32) {
		for r := lo; r <= hi; r += stride {
			if unicode.IsSpace(rune(r)) {
				space.WriteRune(rune(r))
			}
		}
	}
	// unicode.IsSpace is the Latin-1 spaces and the White_Space property.
	write(0, unicode.MaxLatin1, 1)
	for _, r := range unicode.White_Space.R16 {
		write(uint32(r.Lo), uint32(r.Hi), uint32(r.Stride))
	}
	for _, r := range unicode.White_Space.R32 {
		write(r.Lo, r.Hi, r.Stride)
	}
	return space.String()
}()

// ListUsageTasksInSessions implements storagev1.UsageStore. Session names
// compare without surrounding space of any kind: SQL trims every character
// strings.TrimSpace does, so only rows of a wanted session are read, and the
// comparison is made again on the decoded value. A Task that started after a
// non-zero startedBy is left out before it is read, so it uses none of the
// limit; started_at is the start recorded when the row was first written,
// which later snapshots keep.
func (s *Store) ListUsageTasksInSessions(
	ctx context.Context, namespace, namespaceUID string, sessions []string, startedBy time.Time, limit int,
) ([]storagev1.UsageTask, error) {
	wanted := map[string]bool{}
	for _, session := range sessions {
		wanted[session] = true
	}
	var cutOff *string
	if !startedBy.IsZero() {
		encoded, err := encodeTime(startedBy)
		if err != nil {
			return nil, err
		}
		cutOff = &encoded
	}
	var tasks []storagev1.UsageTask
	err := s.read(ctx, "ListUsageTasksInSessions", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT data FROM usage_tasks
			WHERE namespace = $1 AND ($2::text IS NULL OR started_at <= $2)
				AND ($3 = '' OR namespace_uid = $3)
				AND btrim(session_name, $4) = ANY ($5::text[])
			ORDER BY task_uid`, namespace, cutOff, namespaceUID, usageSpace, sessions)
		if err != nil {
			return fmt.Errorf("list usage tasks in sessions: %w", err)
		}
		defer rows.Close()
		var found []storagev1.UsageTask
		for rows.Next() {
			var data string
			if err := rows.Scan(&data); err != nil {
				return fmt.Errorf("list usage tasks in sessions: %w", err)
			}
			var task storagev1.UsageTask
			if err := decodeUsageRecord(data, &task); err != nil {
				return err
			}
			if !wanted[strings.TrimSpace(task.SessionName)] {
				continue
			}
			if !startedBy.IsZero() && task.StartedAt.After(startedBy) {
				continue
			}
			if len(found) == limit {
				return storagev1.ErrUsageSelectionTooLarge
			}
			found = append(found, task)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("list usage tasks in sessions: %w", err)
		}
		tasks = found
		return nil
	})
	if err != nil {
		return nil, err
	}
	return tasks, nil
}
