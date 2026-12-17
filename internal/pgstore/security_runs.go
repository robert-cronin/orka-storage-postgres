package pgstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const scanRunColumns = `id, namespace, repository_scan, task_name, mode, phase, started_at, completed_at,
	base_commit, head_commit, commit_count, slice_count, reviewed_slice_count, skipped_slice_count,
	accepted_findings, dropped_findings, scanner_policy_version, policy_digest, idempotency_key,
	summary, error_message, repository_scan_uid, repository_scan_generation, cancellation_version, cancellation_pending`

func scanRun(row rowScanner) (storagev1.ScanRun, error) {
	var r storagev1.ScanRun
	err := row.Scan(&r.ID, &r.Namespace, &r.RepositoryScan, &r.TaskName, &r.Mode, &r.Phase,
		timeColumn{&r.StartedAt}, optionalTimeColumn{&r.CompletedAt}, &r.BaseCommit, &r.HeadCommit,
		&r.CommitCount, &r.SliceCount, &r.ReviewedSliceCount, &r.SkippedSliceCount, &r.AcceptedFindings,
		&r.DroppedFindings, &r.ScannerPolicyVersion, &r.PolicyDigest, &r.IdempotencyKey, &r.Summary,
		&r.ErrorMessage, &r.RepositoryScanUID, &r.RepositoryScanGeneration, &r.CancellationVersion, &r.CancellationPending)
	return r, err
}

func (s *Store) CreateScanRun(ctx context.Context, run *storagev1.ScanRun) error {
	if run == nil {
		return storagev1.ValidationErrorf("CreateScanRun requires a run")
	}
	request := *run
	if request.ID == "" || request.Namespace == "" || request.RepositoryScan == "" {
		return storagev1.ValidationErrorf("scan run id, namespace, and RepositoryScan are required")
	}
	if request.Phase == "" {
		return storagev1.ValidationErrorf("scan run phase is required")
	}
	now, err := writeOperation(
		ctx,
		s,
		"CreateScanRun",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (time.Time, error) {
			started := request.StartedAt
			if started.IsZero() {
				started = now
			}
			var times timeArgs
			startedText, completedText := times.at(started), times.optional(request.CompletedAt)
			if times.err != nil {
				return time.Time{}, times.err
			}
			_, err := tx.Exec(ctx, `INSERT INTO security_scan_runs
			(id, namespace, repository_scan, task_name, mode, phase, base_commit, head_commit, commit_count,
			 slice_count, reviewed_slice_count, skipped_slice_count, accepted_findings, dropped_findings,
			 scanner_policy_version, policy_digest, idempotency_key, summary, error_message, started_at, completed_at,
			 repository_scan_uid, repository_scan_generation)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)`,
				request.ID, request.Namespace, request.RepositoryScan, request.TaskName, request.Mode, request.Phase,
				request.BaseCommit, request.HeadCommit, request.CommitCount, request.SliceCount, request.ReviewedSliceCount,
				request.SkippedSliceCount, request.AcceptedFindings, request.DroppedFindings, request.ScannerPolicyVersion,
				request.PolicyDigest, request.IdempotencyKey, request.Summary, request.ErrorMessage, startedText,
				completedText, request.RepositoryScanUID, request.RepositoryScanGeneration)
			if err != nil {
				if conflict := conflictOnUnique(err, "active scan run"); conflict != err {
					return time.Time{}, conflict
				}
				return time.Time{}, fmt.Errorf("create scan run: %w", err)
			}
			return started.UTC(), nil
		},
	)
	if err != nil {
		return err
	}
	run.StartedAt = now
	if run.CompletedAt != nil {
		completed := run.CompletedAt.UTC()
		run.CompletedAt = &completed
	}
	return nil
}

func (s *Store) UpdateScanRun(ctx context.Context, run *storagev1.ScanRun) error {
	if run == nil {
		return storagev1.ValidationErrorf("UpdateScanRun requires a run")
	}
	request := *run
	_, err := writeOperation(ctx, s, "UpdateScanRun", nil, func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
		var times timeArgs
		completedAt := times.optional(request.CompletedAt)
		if times.err != nil {
			return noResult{}, times.err
		}
		tag, err := tx.Exec(ctx, `UPDATE security_scan_runs SET task_name=$1, mode=$2, phase=$3,
			base_commit=$4, head_commit=$5, commit_count=$6, slice_count=$7, reviewed_slice_count=$8,
			skipped_slice_count=$9, accepted_findings=$10, dropped_findings=$11, scanner_policy_version=$12,
			policy_digest=$13, idempotency_key=$14, summary=$15, error_message=$16, completed_at=$17
			WHERE namespace=$18 AND id=$19 AND repository_scan=$20 AND repository_scan_uid=$21
			AND repository_scan_generation=$22 AND cancellation_version=0
			AND ($3 NOT IN ('pending','running') OR (
			 phase IN ('pending','running') AND NOT EXISTS (
			   SELECT 1 FROM security_scan_runs other WHERE other.namespace=security_scan_runs.namespace
			   AND other.repository_scan=security_scan_runs.repository_scan AND other.id<>security_scan_runs.id
			   AND other.phase IN ('pending','running')) AND NOT EXISTS (
			   SELECT 1 FROM security_scan_runs newer WHERE newer.namespace=security_scan_runs.namespace
			   AND newer.repository_scan=security_scan_runs.repository_scan
			   AND newer.admission_seq>security_scan_runs.admission_seq)))`,
			request.TaskName, request.Mode, request.Phase, request.BaseCommit, request.HeadCommit, request.CommitCount,
			request.SliceCount, request.ReviewedSliceCount, request.SkippedSliceCount, request.AcceptedFindings,
			request.DroppedFindings, request.ScannerPolicyVersion, request.PolicyDigest, request.IdempotencyKey,
			request.Summary, request.ErrorMessage, completedAt, request.Namespace, request.ID,
			request.RepositoryScan, request.RepositoryScanUID, request.RepositoryScanGeneration)
		if err != nil {
			return noResult{}, fmt.Errorf("update scan run: %w", err)
		}
		if tag.RowsAffected() == 1 {
			return noResult{}, nil
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM security_scan_runs WHERE namespace=$1 AND id=$2)`,
			request.Namespace, request.ID).Scan(&exists); err != nil {
			return noResult{}, err
		}
		if !exists {
			return noResult{}, storagev1.ErrNotFound
		}
		return noResult{}, fmt.Errorf(
			"%w: scan run identity changed, cancellation was requested, or a newer run was admitted",
			storagev1.ErrConflict,
		)
	})
	return err
}

func (s *Store) GetScanRun(ctx context.Context, namespace, id string) (*storagev1.ScanRun, error) {
	var value storagev1.ScanRun
	err := s.read(ctx, "GetScanRun", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		value, err = scanRun(
			tx.QueryRow(ctx, `SELECT `+scanRunColumns+` FROM security_scan_runs WHERE namespace=$1 AND id=$2`, namespace, id),
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return &value, nil
}

// ListScanRuns implements storagev1.SecurityStore: the most recently admitted
// run first, a page after the cursor's admission. A run does not carry its
// admission sequence, so a page reads it as a trailing column.
func (s *Store) ListScanRuns(
	ctx context.Context,
	namespace, repositoryScan string,
	limit int,
	cursor string,
) ([]storagev1.ScanRun, string, error) {
	before, err := decodeScanRunCursor(cursor)
	if err != nil {
		return nil, "", err
	}
	if limit <= 0 {
		limit = 20
	}
	query := `SELECT ` + scanRunColumns + `, admission_seq FROM security_scan_runs
		WHERE namespace=$1 AND repository_scan=$2`
	args := []any{namespace, repositoryScan, limit}
	if before > 0 {
		query += ` AND admission_seq < $4`
		args = append(args, before)
	}
	query += ` ORDER BY admission_seq DESC LIMIT $3`
	var values []storagev1.ScanRun
	var last int64
	err = s.read(ctx, "ListScanRuns", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("list scan runs: %w", err)
		}
		defer rows.Close()
		values = nil
		row := trailingColumns{row: rows, more: []any{&last}}
		for rows.Next() {
			v, err := scanRun(row)
			if err != nil {
				return err
			}
			if values == nil {
				values = make([]storagev1.ScanRun, 0, min(limit, maxPagePresize))
			}
			values = append(values, v)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, "", err
	}
	if len(values) < limit {
		return values, "", nil
	}
	return values, encodeKeysetCursor(strconv.FormatInt(last, 10), ""), nil
}

// decodeScanRunCursor returns the admission sequence a page of scan runs
// starts before, or 0 for the first page.
func decodeScanRunCursor(cursor string) (int64, error) {
	if cursor == "" {
		return 0, nil
	}
	sequence, rest, err := decodeCursorParts(cursor)
	if err != nil {
		return 0, err
	}
	before, err := strconv.ParseInt(sequence, 10, 64)
	if err != nil || before < 1 || rest != "" {
		return 0, invalidCursor()
	}
	return before, nil
}

func (s *Store) ListActiveScanRuns(ctx context.Context, namespace, repositoryScan string) ([]storagev1.ScanRun, error) {
	return s.listScanRuns(ctx, namespace, repositoryScan, `phase IN ('pending','running')`)
}

func (s *Store) ListScanRunsPendingCancellation(
	ctx context.Context,
	namespace, repositoryScan string,
) ([]storagev1.ScanRun, error) {
	return s.listScanRuns(ctx, namespace, repositoryScan, `cancellation_pending`)
}

// listScanRuns reads every run of a RepositoryScan that predicate holds
// for, the most recently admitted first.
func (s *Store) listScanRuns(ctx context.Context, namespace, repositoryScan, predicate string) ([]storagev1.ScanRun, error) {
	query := `SELECT ` + scanRunColumns + ` FROM security_scan_runs WHERE namespace=$1 AND repository_scan=$2 AND ` +
		predicate + ` ORDER BY admission_seq DESC`
	var values []storagev1.ScanRun
	err := s.read(ctx, "ListScanRuns", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, namespace, repositoryScan)
		if err != nil {
			return fmt.Errorf("list scan runs: %w", err)
		}
		defer rows.Close()
		values = nil
		for rows.Next() {
			v, err := scanRun(rows)
			if err != nil {
				return err
			}
			values = append(values, v)
		}
		return rows.Err()
	})
	return values, err
}

func (s *Store) RequestScanRunCancellation(ctx context.Context, run *storagev1.ScanRun, reason string) error {
	if run == nil {
		return storagev1.ValidationErrorf("RequestScanRunCancellation requires a run")
	}
	request := *run
	version, err := writeOperation(
		ctx,
		s,
		"RequestScanRunCancellation",
		nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (int64, error) {
			var version int64
			err := tx.QueryRow(ctx, `UPDATE security_scan_runs SET cancellation_version=cancellation_version+1,
			cancellation_pending=true,
			error_message=CASE WHEN phase IN ('pending','running') AND cancellation_version=0 THEN $1 ELSE error_message END,
			summary=CASE WHEN phase IN ('pending','running') AND cancellation_version=0 THEN $1 ELSE summary END
			WHERE namespace=$2 AND id=$3 AND repository_scan=$4 AND repository_scan_uid=$5
			AND repository_scan_generation=$6 RETURNING cancellation_version`, reason, request.Namespace, request.ID,
				request.RepositoryScan, request.RepositoryScanUID, request.RepositoryScanGeneration).Scan(&version)
			if errors.Is(err, pgx.ErrNoRows) {
				var exists bool
				if err := tx.QueryRow(ctx, `SELECT EXISTS(
					SELECT 1 FROM security_scan_runs WHERE namespace=$1 AND id=$2
				)`, request.Namespace, request.ID).Scan(&exists); err != nil {
					return 0, err
				}
				if !exists {
					return 0, storagev1.ErrNotFound
				}
				return 0, fmt.Errorf("%w: scan run identity changed before cancellation", storagev1.ErrConflict)
			}
			return version, err
		},
	)
	if err == nil {
		run.CancellationVersion = version
		run.CancellationPending = true
	}
	return err
}

func (s *Store) CompleteScanRunCancellation(ctx context.Context, run *storagev1.ScanRun) error {
	if run == nil {
		return storagev1.ValidationErrorf("CompleteScanRunCancellation requires a run")
	}
	request := *run
	completed, err := writeOperation(
		ctx,
		s,
		"CompleteScanRunCancellation",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (storagev1.ScanRun, error) {
			storedNow, err := encodeTime(now)
			if err != nil {
				return storagev1.ScanRun{}, err
			}
			updated, err := scanRun(tx.QueryRow(ctx, `UPDATE security_scan_runs SET cancellation_pending=false,
			phase=CASE WHEN phase IN ('pending','running') THEN 'failed' ELSE phase END,
			completed_at=CASE WHEN phase IN ('pending','running') THEN $1 ELSE completed_at END
			WHERE namespace=$2 AND id=$3 AND repository_scan=$4 AND repository_scan_uid=$5
			AND repository_scan_generation=$6 AND cancellation_version=$7 AND cancellation_version>0
			RETURNING `+scanRunColumns,
				storedNow, request.Namespace, request.ID, request.RepositoryScan, request.RepositoryScanUID,
				request.RepositoryScanGeneration, request.CancellationVersion))
			if errors.Is(err, pgx.ErrNoRows) {
				var exists bool
				if err := tx.QueryRow(ctx, `SELECT EXISTS(
					SELECT 1 FROM security_scan_runs WHERE namespace=$1 AND id=$2
				)`, request.Namespace, request.ID).Scan(&exists); err != nil {
					return storagev1.ScanRun{}, err
				}
				if !exists {
					return storagev1.ScanRun{}, storagev1.ErrNotFound
				}
				return storagev1.ScanRun{}, fmt.Errorf("%w: scan run cancellation changed during cleanup", storagev1.ErrConflict)
			}
			if err != nil {
				return storagev1.ScanRun{}, err
			}
			return updated, nil
		},
	)
	if err == nil {
		*run = completed
	}
	return err
}
