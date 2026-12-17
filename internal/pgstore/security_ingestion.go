package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const securityPending = "pending"

func validateIngestionIdentity(i storagev1.ScanTaskIdentity) error {
	if strings.TrimSpace(i.Namespace) == "" || strings.TrimSpace(i.RepositoryScan) == "" ||
		strings.TrimSpace(i.ScanRunID) == "" || strings.TrimSpace(i.TaskName) == "" ||
		strings.TrimSpace(i.TaskUID) == "" || strings.TrimSpace(i.Stage) == "" {
		return storagev1.ValidationErrorf("scan task ingestion identity is incomplete")
	}
	return nil
}

func (s *Store) GetScanTaskIngestion(ctx context.Context, i storagev1.ScanTaskIdentity) (*storagev1.ScanTaskIngestion, error) {
	if err := validateIngestionIdentity(i); err != nil {
		return nil, err
	}
	var value storagev1.ScanTaskIngestion
	err := s.read(ctx, "GetScanTaskIngestion", func(ctx context.Context, tx pgx.Tx) error {
		var at, idsJSON, repositoryScan, stage, sliceID string
		err := tx.QueryRow(ctx, `SELECT repository_scan,stage,slice_id,finding_ids_json,dropped_findings_json,completed,ingested_at
			FROM security_scan_task_ingestions WHERE namespace=$1 AND scan_run_id=$2
			AND task_name=$3 AND task_uid=$4`, i.Namespace, i.ScanRunID, i.TaskName, i.TaskUID).Scan(
			&repositoryScan, &stage, &sliceID, &idsJSON,
			&value.DroppedFindingsJSON, &value.Completed, &at)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return err
		}
		if repositoryScan != i.RepositoryScan || stage != i.Stage || sliceID != i.SliceID {
			return storagev1.ErrConflict
		}
		value.ScanTaskIdentity = i
		if err = json.Unmarshal([]byte(idsJSON), &value.FindingIDs); err != nil {
			return fmt.Errorf("decode ingestion finding IDs: %w", err)
		}
		value.IngestedAt, err = decodeTime(at)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &value, nil
}

func (s *Store) CompleteScanTaskIngestion(ctx context.Context, i storagev1.ScanTaskIdentity) error {
	if err := validateIngestionIdentity(i); err != nil {
		return err
	}
	_, err := writeOperation(
		ctx,
		s,
		"CompleteScanTaskIngestion",
		nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			tag, err := tx.Exec(
				ctx,
				`UPDATE security_scan_task_ingestions SET completed=true WHERE namespace=$1 AND repository_scan=$2
    AND scan_run_id=$3 AND task_name=$4 AND task_uid=$5 AND stage=$6 AND slice_id=$7`,
				i.Namespace,
				i.RepositoryScan,
				i.ScanRunID,
				i.TaskName,
				i.TaskUID,
				i.Stage,
				i.SliceID,
			)
			if err != nil {
				return noResult{}, err
			}
			if tag.RowsAffected() == 0 {
				return noResult{}, storagev1.ErrNotFound
			}
			return noResult{}, nil
		},
	)
	return err
}

func operationCount(step storagev1.ScanIngestionStep) int {
	return boolInt(step.GetScanRun != nil) + boolInt(step.GetReviewSlice != nil) + boolInt(step.GetLatestThreatModel != nil) +
		boolInt(step.GetFinding != nil) + boolInt(step.ListFindings != nil) + boolInt(step.UpsertReviewSlice != nil) +
		boolInt(step.UpdateReviewSliceStatus != nil) + boolInt(step.SaveThreatModel != nil) + boolInt(step.UpsertFinding != nil) +
		boolInt(
			step.UpsertObservedFinding != nil,
		) + boolInt(step.MarkFindingDuplicate != nil) + boolInt(step.CreateDroppedFinding != nil)
}
func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func validateIngestionSteps(namespace, repo string, steps []storagev1.ScanIngestionStep, commit bool) error {
	for n, step := range steps {
		if operationCount(step) != 1 {
			return storagev1.ValidationErrorf("scan ingestion step %d must contain exactly one operation", n)
		}
		if commit && step.IsRead() != (step.Expect != nil) {
			return storagev1.ValidationErrorf("scan ingestion step %d must have an expectation exactly when it is a read", n)
		}
		if step.Expect != nil && !step.IsRead() {
			return storagev1.ValidationErrorf("scan ingestion step %d cannot attach an expectation to a write", n)
		}
		var ns, scan string
		requiresScan := true
		check := func(gotNS, gotScan string) error {
			if gotNS != namespace || (requiresScan && gotScan != repo) {
				return storagev1.ValidationErrorf("scan ingestion step %d escapes its namespace or RepositoryScan", n)
			}
			return nil
		}
		switch {
		case step.GetScanRun != nil:
			ns = step.GetScanRun.Namespace
			requiresScan = false
		case step.GetReviewSlice != nil:
			ns, scan = step.GetReviewSlice.Namespace, step.GetReviewSlice.RepositoryScan
		case step.GetLatestThreatModel != nil:
			ns, scan = step.GetLatestThreatModel.Namespace, step.GetLatestThreatModel.RepositoryScan
		case step.GetFinding != nil:
			ns = step.GetFinding.Namespace
			requiresScan = false
		case step.ListFindings != nil:
			ns, scan = step.ListFindings.Namespace, step.ListFindings.RepositoryScan
		case step.UpsertReviewSlice != nil:
			ns, scan = step.UpsertReviewSlice.Namespace, step.UpsertReviewSlice.RepositoryScan
		case step.UpdateReviewSliceStatus != nil:
			ns, scan = step.UpdateReviewSliceStatus.Namespace, step.UpdateReviewSliceStatus.RepositoryScan
		case step.SaveThreatModel != nil:
			ns, scan = step.SaveThreatModel.Namespace, step.SaveThreatModel.RepositoryScan
		case step.UpsertFinding != nil:
			ns, scan = step.UpsertFinding.Namespace, step.UpsertFinding.RepositoryScan
		case step.UpsertObservedFinding != nil:
			ns, scan = step.UpsertObservedFinding.Namespace, step.UpsertObservedFinding.RepositoryScan
		case step.MarkFindingDuplicate != nil:
			ns = step.MarkFindingDuplicate.Namespace
			requiresScan = false // the write resolves both IDs and verifies they belong to repo.
		case step.CreateDroppedFinding != nil:
			ns, scan = step.CreateDroppedFinding.Namespace, step.CreateDroppedFinding.RepositoryScan
		}
		if err := check(ns, scan); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) PreviewScanTaskIngestion(
	ctx context.Context,
	preview storagev1.ScanIngestionPreview,
) ([]storagev1.ScanIngestionReadResult, error) {
	if preview.Namespace == "" || preview.RepositoryScan == "" {
		return nil, storagev1.ValidationErrorf("preview namespace and RepositoryScan are required")
	}
	if err := validateIngestionSteps(preview.Namespace, preview.RepositoryScan, preview.Steps, false); err != nil {
		return nil, err
	}
	for attempt, delay := 1, firstRetryDelay; ; attempt++ {
		results, err := s.previewScanTaskIngestionAttempt(ctx, preview)
		if err == nil {
			return results, nil
		}
		if !retryable(err) {
			return nil, classify(ctx, err)
		}
		s.retries.Add(1)
		if attempt == maxAttempts {
			return nil, fmt.Errorf("%w: preview transaction conflicted %d times: %w", storagev1.ErrUnavailable, attempt, err)
		}
		timer := time.NewTimer(delay/2 + rand.N(delay/2+1))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("%w: %w", storagev1.ErrUnavailable, ctx.Err())
		case <-timer.C:
		}
		delay = min(2*delay, maxRetryDelay)
	}
}

func (s *Store) previewScanTaskIngestionAttempt(
	ctx context.Context,
	preview storagev1.ScanIngestionPreview,
) ([]storagev1.ScanIngestionReadResult, error) {
	conn, err := s.main.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadWrite})
	if err != nil {
		return nil, err
	}
	record, err := readDataset(ctx, tx)
	if err == nil {
		err = record.requireCompatible()
	}
	var results []storagev1.ScanIngestionReadResult
	if err == nil {
		results, err = runIngestionSteps(ctx, tx, preview.RepositoryScan, preview.At, preview.Steps, false)
	}
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackDeadline)
	rbErr := tx.Rollback(rollbackCtx)
	cancel()
	if err != nil {
		return nil, err
	}
	if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
		return nil, rbErr
	}
	return results, nil
}

func (s *Store) CommitScanTaskIngestion(ctx context.Context, c storagev1.ScanTaskIngestionCommit) (bool, error) {
	prepared, err := prepareScanTaskIngestionCommit(c)
	if err != nil {
		return false, err
	}
	return writeOperation(
		ctx,
		s,
		"CommitScanTaskIngestion",
		nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (bool, error) {
			return commitScanTaskIngestionTx(ctx, tx, prepared)
		},
	)
}

func prepareScanTaskIngestionCommit(c storagev1.ScanTaskIngestionCommit) (storagev1.ScanTaskIngestionCommit, error) {
	i := c.Ingestion
	if err := validateIngestionIdentity(i.ScanTaskIdentity); err != nil {
		return storagev1.ScanTaskIngestionCommit{}, err
	}
	if i.Namespace != c.ExpectedRun.Namespace || i.Namespace != c.Run.Namespace ||
		i.RepositoryScan != c.ExpectedRun.RepositoryScan ||
		i.RepositoryScan != c.Run.RepositoryScan ||
		i.ScanRunID != c.ExpectedRun.ID ||
		i.ScanRunID != c.Run.ID ||
		c.ExpectedRun.RepositoryScanUID != c.Run.RepositoryScanUID ||
		c.ExpectedRun.RepositoryScanGeneration != c.Run.RepositoryScanGeneration {
		return storagev1.ScanTaskIngestionCommit{}, storagev1.ValidationErrorf("ingestion and scan run identities do not match")
	}
	if err := validateIngestionSteps(i.Namespace, i.RepositoryScan, c.Steps, true); err != nil {
		return storagev1.ScanTaskIngestionCommit{}, err
	}
	c.Ingestion.FindingIDs = append([]string(nil), i.FindingIDs...)
	if c.Ingestion.FindingIDs == nil {
		c.Ingestion.FindingIDs = []string{}
	}
	return c, nil
}

func commitScanTaskIngestionTx(
	ctx context.Context,
	tx pgx.Tx,
	c storagev1.ScanTaskIngestionCommit,
) (bool, error) {
	i := c.Ingestion
	existing, err := scanTaskIngestionExists(ctx, tx, i)
	if err != nil || existing {
		return false, err
	}
	current, active, err := lockActiveScanRunForIngestion(ctx, tx, i)
	if err != nil || !active {
		return false, err
	}
	if !storagev1.ScanRunsEqual(current, c.ExpectedRun) {
		return false, storagev1.ErrPreconditionFailed
	}
	if _, err = runIngestionSteps(ctx, tx, i.RepositoryScan, c.At, c.Steps, true); err != nil {
		return false, err
	}
	if err := writeScanRunInTx(ctx, tx, c.Run); err != nil {
		return false, err
	}
	ingestedAt := i.IngestedAt
	if ingestedAt.IsZero() {
		ingestedAt = c.At
	}
	if err := insertIngestion(ctx, tx, i, ingestedAt); err != nil {
		if conflict := conflictOnUnique(err, "scan task ingestion"); conflict != err {
			return false, conflict
		}
		return false, err
	}
	return true, nil
}

func scanTaskIngestionExists(ctx context.Context, tx pgx.Tx, i storagev1.ScanTaskIngestion) (bool, error) {
	var stored storagev1.ScanTaskIdentity
	err := tx.QueryRow(ctx, `SELECT repository_scan,stage,slice_id
		FROM security_scan_task_ingestions
		WHERE namespace=$1 AND scan_run_id=$2 AND task_name=$3 AND task_uid=$4`,
		i.Namespace, i.ScanRunID, i.TaskName, i.TaskUID).
		Scan(&stored.RepositoryScan, &stored.Stage, &stored.SliceID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if stored.RepositoryScan != i.RepositoryScan || stored.Stage != i.Stage || stored.SliceID != i.SliceID {
		return false, storagev1.ErrConflict
	}
	return true, nil
}

func lockActiveScanRunForIngestion(
	ctx context.Context,
	tx pgx.Tx,
	i storagev1.ScanTaskIngestion,
) (storagev1.ScanRun, bool, error) {
	current, err := scanRun(tx.QueryRow(
		ctx,
		`SELECT `+scanRunColumns+` FROM security_scan_runs WHERE namespace=$1 AND id=$2 FOR UPDATE`,
		i.Namespace,
		i.ScanRunID,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return storagev1.ScanRun{}, false, storagev1.ErrNotFound
	}
	if err != nil {
		return storagev1.ScanRun{}, false, err
	}
	if current.RepositoryScan != i.RepositoryScan {
		return storagev1.ScanRun{}, false, storagev1.ValidationErrorf("scan run belongs to another RepositoryScan")
	}
	var superseded bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM security_scan_runs current
		JOIN security_scan_runs newer ON newer.namespace=current.namespace
		 AND newer.repository_scan=current.repository_scan
		 AND newer.admission_seq>current.admission_seq
		WHERE current.namespace=$1 AND current.id=$2
	)`, i.Namespace, i.ScanRunID).Scan(&superseded); err != nil {
		return storagev1.ScanRun{}, false, err
	}
	if superseded || current.CancellationPending || current.CancellationVersion > 0 ||
		current.Phase != securityPending && current.Phase != "running" {
		return current, false, nil
	}
	return current, true, nil
}

func insertIngestion(ctx context.Context, tx pgx.Tx, i storagev1.ScanTaskIngestion, at time.Time) error {
	ids, err := json.Marshal(i.FindingIDs)
	if err != nil {
		return storagev1.ValidationErrorf("encode ingestion finding IDs: %v", err)
	}
	stamp, err := encodeTime(at)
	if err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO
    security_scan_task_ingestions(namespace,repository_scan,scan_run_id,task_name,task_uid,stage,
    slice_id,finding_ids_json,dropped_findings_json,completed,ingested_at) VALUES($1,$2,$3,$4,$5,$6,$7,
    $8,$9,$10,$11)`,
		i.Namespace,
		i.RepositoryScan,
		i.ScanRunID,
		i.TaskName,
		i.TaskUID,
		i.Stage,
		i.SliceID,
		string(ids),
		i.DroppedFindingsJSON,
		i.Completed,
		stamp,
	)
	return err
}

func writeScanRunInTx(ctx context.Context, tx pgx.Tx, r storagev1.ScanRun) error {
	var times timeArgs
	started := times.at(r.StartedAt)
	completed := times.optional(r.CompletedAt)
	if times.err != nil {
		return times.err
	}
	tag, err := tx.Exec(
		ctx,
		`UPDATE security_scan_runs SET
    task_name=$1,mode=$2,phase=$3,started_at=$4,completed_at=$5,base_commit=$6,head_commit=$7,
    commit_count=$8,slice_count=$9,reviewed_slice_count=$10,skipped_slice_count=$11,
    accepted_findings=$12,dropped_findings=$13,scanner_policy_version=$14,policy_digest=$15,
    idempotency_key=$16,summary=$17,error_message=$18 WHERE namespace=$19 AND id=$20 AND
	    repository_scan=$21 AND repository_scan_uid=$22 AND repository_scan_generation=$23
	    AND cancellation_version=0`,
		r.TaskName,
		r.Mode,
		r.Phase,
		started,
		completed,
		r.BaseCommit,
		r.HeadCommit,
		r.CommitCount,
		r.SliceCount,
		r.ReviewedSliceCount,
		r.SkippedSliceCount,
		r.AcceptedFindings,
		r.DroppedFindings,
		r.ScannerPolicyVersion,
		r.PolicyDigest,
		r.IdempotencyKey,
		r.Summary,
		r.ErrorMessage,
		r.Namespace,
		r.ID,
		r.RepositoryScan,
		r.RepositoryScanUID,
		r.RepositoryScanGeneration,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return storagev1.ErrPreconditionFailed
	}
	return nil
}

func runIngestionSteps(
	ctx context.Context,
	tx pgx.Tx,
	repo string,
	at time.Time,
	steps []storagev1.ScanIngestionStep,
	checkExpectations bool,
) ([]storagev1.ScanIngestionReadResult, error) {
	results := make([]storagev1.ScanIngestionReadResult, len(steps))
	for i, step := range steps {
		var err error
		if step.IsRead() {
			results[i], err = readIngestionStep(ctx, tx, repo, step)
			if err == nil && checkExpectations && step.Expect != nil && !storagev1.ScanIngestionReadsEqual(results[i], *step.Expect) {
				return nil, fmt.Errorf("scan ingestion step %d: %w", i, storagev1.ErrPreconditionFailed)
			}
		} else {
			if d := step.MarkFindingDuplicate; d != nil {
				if err = ensureFindingRepository(ctx, tx, d.Namespace, d.ID, repo); err == nil {
					err = ensureFindingRepository(ctx, tx, d.Namespace, d.CanonicalID, repo)
				}
			}
			if err == nil {
				err = writeIngestionStep(ctx, tx, step, at.Add(time.Duration(i)*time.Nanosecond))
			}
		}
		if err != nil {
			return nil, fmt.Errorf("scan ingestion step %d: %w", i, err)
		}
	}
	return results, nil
}

func ensureFindingRepository(ctx context.Context, tx pgx.Tx, namespace, id, repositoryScan string) error {
	var actual string
	err := tx.QueryRow(ctx,
		`SELECT repository_scan FROM security_findings WHERE namespace=$1 AND id=$2`, namespace, id,
	).Scan(&actual)
	if errors.Is(err, pgx.ErrNoRows) {
		return storagev1.ErrNotFound
	}
	if err != nil {
		return err
	}
	if actual != repositoryScan {
		return storagev1.ValidationErrorf("scan ingestion cannot modify a finding from another RepositoryScan")
	}
	return nil
}

func readIngestionStep(
	ctx context.Context,
	tx pgx.Tx,
	repo string,
	st storagev1.ScanIngestionStep,
) (storagev1.ScanIngestionReadResult, error) {
	r := storagev1.ScanIngestionReadResult{}
	switch {
	case st.GetScanRun != nil:
		v, e := scanRun(
			tx.QueryRow(
				ctx,
				`SELECT `+scanRunColumns+` FROM security_scan_runs WHERE namespace=$1 AND id=$2`,
				st.GetScanRun.Namespace,
				st.GetScanRun.ID,
			),
		)
		if errors.Is(e, pgx.ErrNoRows) {
			r.NotFound = true
			return r, nil
		}
		if e != nil {
			return r, e
		}
		if v.RepositoryScan != repo {
			return r, storagev1.ValidationErrorf("scan ingestion cannot read a run from another RepositoryScan")
		}
		r.ScanRun = &v
	case st.GetReviewSlice != nil:
		v, e := scanReviewSlice(
			tx.QueryRow(
				ctx,
				`SELECT `+reviewSliceColumns+` FROM security_review_slices WHERE namespace=$1 AND repository_scan=$2 AND id=$3`,
				st.GetReviewSlice.Namespace,
				st.GetReviewSlice.RepositoryScan,
				st.GetReviewSlice.ID,
			),
		)
		if errors.Is(e, pgx.ErrNoRows) {
			r.NotFound = true
			return r, nil
		}
		if e != nil {
			return r, e
		}
		r.ReviewSlice = &v
	case st.GetLatestThreatModel != nil:
		v, e := scanThreatModel(
			tx.QueryRow(
				ctx,
				`SELECT `+threatModelColumns+` FROM security_threat_models WHERE namespace=$1 AND repository_scan=$2 ORDER BY version DESC LIMIT 1`,
				st.GetLatestThreatModel.Namespace,
				st.GetLatestThreatModel.RepositoryScan,
			),
		)
		if errors.Is(e, pgx.ErrNoRows) {
			r.NotFound = true
			return r, nil
		}
		if e != nil {
			return r, e
		}
		r.ThreatModel = &v
	case st.GetFinding != nil:
		v, e := scanFinding(
			tx.QueryRow(
				ctx,
				`SELECT `+findingColumns+` FROM security_findings WHERE namespace=$1 AND id=$2`,
				st.GetFinding.Namespace,
				st.GetFinding.ID,
			),
		)
		if errors.Is(e, pgx.ErrNoRows) {
			r.NotFound = true
			return r, nil
		}
		if e != nil {
			return r, e
		}
		if v.RepositoryScan != repo {
			return r, storagev1.ValidationErrorf("scan ingestion cannot read a finding from another RepositoryScan")
		}
		r.Finding = &v
	case st.ListFindings != nil:
		f := *st.ListFindings
		var err error
		r.Findings, r.NextCursor, err = listFindingsTx(ctx, tx, f)
		return r, err
	}
	return r, nil
}

func writeIngestionStep(ctx context.Context, tx pgx.Tx, st storagev1.ScanIngestionStep, at time.Time) error {
	switch {
	case st.UpdateReviewSliceStatus != nil:
		u := st.UpdateReviewSliceStatus
		stamp, e := encodeTime(at)
		if e != nil {
			return e
		}
		tag, e := tx.Exec(
			ctx,
			`UPDATE security_review_slices SET status=$1,last_reviewed_at=CASE WHEN $1 IN
    ('reviewed','completed') THEN $2 ELSE last_reviewed_at END,updated_at=$2 WHERE namespace=$3 AND
    repository_scan=$4 AND id=$5 AND last_scan_run_id=$6`,
			u.Status,
			stamp,
			u.Namespace,
			u.RepositoryScan,
			u.ID,
			u.LastScanRunID,
		)
		if e != nil {
			return e
		}
		if tag.RowsAffected() == 0 {
			return storagev1.ErrNotFound
		}
		return nil
	case st.CreateDroppedFinding != nil:
		_, err := insertDroppedFindingTx(ctx, tx, *st.CreateDroppedFinding, at)
		return err
	case st.MarkFindingDuplicate != nil:
		d := st.MarkFindingDuplicate
		return markFindingDuplicateTx(ctx, tx, d.Namespace, d.ID, d.CanonicalID, at)
	case st.UpsertReviewSlice != nil:
		slice := *st.UpsertReviewSlice
		if slice.ID == "" || slice.Namespace == "" || slice.RepositoryScan == "" {
			return storagev1.ValidationErrorf("review slice id, namespace, and RepositoryScan are required")
		}
		if slice.Kind == "" {
			slice.Kind = "unknown"
		}
		if slice.Confidence == "" {
			slice.Confidence = "medium"
		}
		if slice.Status == "" {
			slice.Status = securityPending
		}
		if slice.CreatedAt.IsZero() {
			slice.CreatedAt = at
		}
		slice.UpdatedAt = at
		data := make([]string, 8)
		vals := []any{
			slice.Entrypoints,
			slice.OwnedFiles,
			slice.ContextFiles,
			slice.Tests,
			slice.Tags,
			slice.TrustBoundaries,
			slice.ChangedFiles,
			slice.ChangedLineRanges,
		}
		for i, v := range vals {
			b, e := json.Marshal(v)
			if e != nil {
				return e
			}
			data[i] = string(b)
		}
		created, e := encodeTime(slice.CreatedAt)
		if e != nil {
			return e
		}
		updated, e := encodeTime(at)
		if e != nil {
			return e
		}
		reviewed, e := encodeOptionalTime(slice.LastReviewedAt)
		if e != nil {
			return e
		}
		_, e = tx.Exec(
			ctx,
			`INSERT INTO
    security_review_slices(id,namespace,repository_scan,source,title,summary,kind,confidence,status,
    entrypoints_json,owned_files_json,context_files_json,tests_json,tags_json,trust_boundaries_json,
    changed_files_json,changed_line_ranges_json,review_context_json,review_context_hash,last_scan_run_id,
    last_reviewed_at,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,
    $16,$17,$18,$19,$20,$21,$22,$23) ON CONFLICT(namespace,repository_scan,id) DO UPDATE SET
    source=EXCLUDED.source,title=EXCLUDED.title,summary=EXCLUDED.summary,kind=EXCLUDED.kind,
    confidence=EXCLUDED.confidence,status=EXCLUDED.status,entrypoints_json=EXCLUDED.entrypoints_json,
    owned_files_json=EXCLUDED.owned_files_json,context_files_json=EXCLUDED.context_files_json,
    tests_json=EXCLUDED.tests_json,tags_json=EXCLUDED.tags_json,
    trust_boundaries_json=EXCLUDED.trust_boundaries_json,changed_files_json=EXCLUDED.changed_files_json,
    changed_line_ranges_json=EXCLUDED.changed_line_ranges_json,
    review_context_json=EXCLUDED.review_context_json,review_context_hash=EXCLUDED.review_context_hash,
    last_scan_run_id=EXCLUDED.last_scan_run_id,last_reviewed_at=COALESCE(EXCLUDED.last_reviewed_at,
    security_review_slices.last_reviewed_at),updated_at=EXCLUDED.updated_at`,
			slice.ID,
			slice.Namespace,
			slice.RepositoryScan,
			slice.Source,
			slice.Title,
			slice.Summary,
			slice.Kind,
			slice.Confidence,
			slice.Status,
			data[0],
			data[1],
			data[2],
			data[3],
			data[4],
			data[5],
			data[6],
			data[7],
			slice.ReviewContextJSON,
			slice.ReviewContextHash,
			slice.LastScanRunID,
			reviewed,
			created,
			updated,
		)
		return e
	case st.SaveThreatModel != nil:
		m := *st.SaveThreatModel
		var latest int64
		e := tx.QueryRow(ctx, `SELECT COALESCE(MAX(version),0) FROM security_threat_models WHERE namespace=$1 AND
    repository_scan=$2`, m.Namespace, m.RepositoryScan).
			Scan(&latest)
		if e != nil {
			return e
		}
		version := m.Version
		if version == 0 {
			version = latest + 1
		}
		created := m.CreatedAt
		if created.IsZero() {
			created = at
		}
		createdText, e := encodeTime(created)
		if e != nil {
			return e
		}
		stamp, e := encodeTime(at)
		if e != nil {
			return e
		}
		if _, e = tx.Exec(
			ctx,
			`DELETE FROM security_threat_models WHERE namespace=$1 AND repository_scan=$2`,
			m.Namespace,
			m.RepositoryScan,
		); e != nil {
			return e
		}
		_, e = tx.Exec(
			ctx,
			`INSERT INTO
    security_threat_models(namespace,repository_scan,version,content,source,generated_by_scan,
    created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
			m.Namespace,
			m.RepositoryScan,
			version,
			m.Content,
			m.Source,
			m.GeneratedByScan,
			createdText,
			stamp,
		)
		return e
	case st.UpsertFinding != nil:
		_, err := upsertFindingTx(ctx, tx, *st.UpsertFinding, at, false)
		return err
	case st.UpsertObservedFinding != nil:
		_, err := upsertFindingTx(ctx, tx, *st.UpsertObservedFinding, at, true)
		return err
	default:
		return storagev1.ValidationErrorf("unsupported scan ingestion write")
	}
}

// The Recommended order of findings ranks severity, then validation, then
// confidence, each highest first, before update time and ID. A page reads
// the three ranks of each finding as trailing columns, so its cursor holds
// exactly what the order compared.
const (
	findingSeverityRank = `CASE severity WHEN 'critical' THEN 4 WHEN 'high' THEN 3 WHEN 'medium' THEN 2 WHEN 'low'
    THEN 1 ELSE 0 END`
	findingValidationRank = `CASE validation_status WHEN 'validated' THEN 3 WHEN 'unvalidated' THEN 2
    WHEN 'skipped' THEN 1 ELSE 0 END`
	findingConfidenceRank = `CASE confidence WHEN 'high' THEN 3 WHEN 'medium' THEN 2 WHEN
    'low' THEN 1 ELSE 0 END`
)

// findingRanks are a finding's ranks in the Recommended order.
type findingRanks struct{ severity, validation, confidence int32 }

// encodeRecommendedCursor returns the cursor of the page after a finding in
// the Recommended order. Its first part is the three ranks, one digit each,
// which no orka_time is: the cursor of one order is refused in the other.
func encodeRecommendedCursor(ranks findingRanks, last *storagev1.Finding) (string, error) {
	updatedAt, err := encodeTime(last.UpdatedAt)
	if err != nil {
		return "", err
	}
	rest, err := json.Marshal([2]string{updatedAt, last.ID})
	if err != nil {
		return "", fmt.Errorf("encode a findings cursor: %w", err)
	}
	return encodeKeysetCursor(fmt.Sprintf("%d%d%d", ranks.severity, ranks.validation, ranks.confidence), string(rest)), nil
}

// decodeRecommendedCursor reads what encodeRecommendedCursor wrote: the
// ranks, update time and ID a page starts after.
func decodeRecommendedCursor(cursor string) (findingRanks, *pageKey, error) {
	first, rest, err := decodeCursorParts(cursor)
	if err != nil {
		return findingRanks{}, nil, err
	}
	var key []string
	if len(first) != 3 || json.Unmarshal([]byte(rest), &key) != nil || len(key) != 2 {
		return findingRanks{}, nil, invalidCursor()
	}
	for _, digit := range []byte(first) {
		if digit < '0' || digit > '4' {
			return findingRanks{}, nil, invalidCursor()
		}
	}
	if _, err := decodeTime(key[0]); err != nil {
		return findingRanks{}, nil, invalidCursor()
	}
	ranks := findingRanks{severity: int32(first[0] - '0'), validation: int32(first[1] - '0'), confidence: int32(first[2] - '0')}
	return ranks, &pageKey{at: key[0], ties: key[1:]}, nil
}

// listFindingsTx reads a page of findings: most recently updated first and
// then by ID descending, or in the Recommended order. The page starts after
// the cursor's sort key.
func listFindingsTx(ctx context.Context, tx pgx.Tx, f storagev1.FindingFilter) ([]storagev1.Finding, string, error) {
	var after *pageKey
	var afterRanks findingRanks
	var e error
	switch {
	case f.Cursor == "":
	case f.Recommended:
		afterRanks, after, e = decodeRecommendedCursor(f.Cursor)
	default:
		after, e = decodePageCursor(f.Cursor, 1)
	}
	if e != nil {
		return nil, "", e
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	conditions := []string{"namespace=$1"}
	args := []any{f.Namespace}
	filters := []struct{ column, value string }{
		{"repository_scan", f.RepositoryScan},
		{"scan_run_id", f.ScanRunID},
		{"slice_id", f.SliceID},
		{"category", f.Category},
		{"severity", f.Severity},
		{"validation_status", f.ValidationStatus},
		{"state", f.State},
		{"file_path", f.FilePath},
	}
	for _, v := range filters {
		if v.value != "" {
			args = append(args, v.value)
			conditions = append(conditions, fmt.Sprintf("%s=$%d", v.column, len(args)))
		}
	}
	if f.FilePath != "" {
		// A path is unbounded text, so an index holds only its first
		// characters. Equal paths have equal first characters: this condition
		// keeps the same findings and lets that index find them. The path is
		// the last of the filters, so it is the argument just added.
		conditions = append(conditions, fmt.Sprintf("left(file_path, 256)=left($%d, 256)", len(args)))
	}
	if !f.IncludeDuplicates {
		conditions = append(conditions, "duplicate_of=''")
	}
	columns := findingColumns
	order := ` ORDER BY updated_at DESC,id DESC`
	if f.Recommended {
		conditions = append(conditions,
			"validation_status<>'failed' AND state NOT IN ('dismissed','suppressed','false_positive','fixed','resolved')",
		)
		columns += `,` + findingSeverityRank + `,` + findingValidationRank + `,` + findingConfidenceRank
		order = ` ORDER BY ` + findingSeverityRank + ` DESC, ` + findingValidationRank + ` DESC, ` +
			findingConfidenceRank + ` DESC,updated_at DESC,id DESC`
	}
	switch {
	case after == nil:
	case f.Recommended:
		args = append(args, afterRanks.severity, afterRanks.validation, afterRanks.confidence, after.at, after.ties[0])
		n := len(args)
		conditions = append(conditions, fmt.Sprintf(`(%s,%s,%s,updated_at,id) < ($%d::integer,$%d::integer,$%d::integer,$%d,$%d)`,
			findingSeverityRank, findingValidationRank, findingConfidenceRank, n-4, n-3, n-2, n-1, n))
	default:
		args = append(args, after.at, after.ties[0])
		conditions = append(conditions, fmt.Sprintf(`(updated_at,id) < ($%d,$%d)`, len(args)-1, len(args)))
	}
	args = append(args, limit)
	query := `SELECT ` + columns + ` FROM security_findings WHERE ` + strings.Join(conditions, " AND ")
	query += order + fmt.Sprintf(` LIMIT $%d`, len(args))
	rows, e := tx.Query(ctx, query, args...)
	if e != nil {
		return nil, "", e
	}
	defer rows.Close()
	var values []storagev1.Finding
	var ranks findingRanks
	var row rowScanner = rows
	if f.Recommended {
		row = trailingColumns{row: rows, more: []any{&ranks.severity, &ranks.validation, &ranks.confidence}}
	}
	for rows.Next() {
		v, err := scanFinding(row)
		if err != nil {
			return nil, "", err
		}
		if values == nil {
			values = make([]storagev1.Finding, 0, min(limit, maxPagePresize))
		}
		values = append(values, v)
	}
	if e = rows.Err(); e != nil {
		return nil, "", e
	}
	if len(values) < limit {
		return values, "", nil
	}
	last := &values[limit-1]
	next := ""
	if f.Recommended {
		next, e = encodeRecommendedCursor(ranks, last)
	} else {
		next, e = encodePageCursor(last.UpdatedAt, last.ID)
	}
	if e != nil {
		return nil, "", e
	}
	return values, next, nil
}
