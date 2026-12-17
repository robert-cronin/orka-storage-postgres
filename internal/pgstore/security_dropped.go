package pgstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

func droppedFindingID(d storagev1.DroppedFinding, identityAt time.Time) (string, error) {
	identity := struct {
		Namespace      string    `json:"namespace"`
		RepositoryScan string    `json:"repositoryScan"`
		ScanRunID      string    `json:"scanRunID"`
		TaskName       string    `json:"taskName"`
		SliceID        string    `json:"sliceID"`
		Reason         string    `json:"reason"`
		Layer          string    `json:"layer"`
		SampleJSON     string    `json:"sampleJSON"`
		IdentityAt     time.Time `json:"identityAt"`
	}{d.Namespace, d.RepositoryScan, d.ScanRunID, d.TaskName, d.SliceID, d.Reason, d.Layer, d.SampleJSON, identityAt.UTC()}
	encoded, err := json.Marshal(identity)
	if err != nil {
		return "", fmt.Errorf("encode dropped finding identity: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return "drop_" + hex.EncodeToString(sum[:]), nil
}

func (s *Store) CreateDroppedFinding(ctx context.Context, d *storagev1.DroppedFinding) error {
	if d == nil {
		return storagev1.ValidationErrorf("CreateDroppedFinding requires a record")
	}
	req := *d
	stored, err := writeOperation(
		ctx,
		s,
		"CreateDroppedFinding",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (storagev1.DroppedFinding, error) {
			return insertDroppedFindingTx(ctx, tx, req, now)
		},
	)
	if err == nil {
		*d = stored
	}
	return err
}

func insertDroppedFindingTx(
	ctx context.Context,
	tx pgx.Tx,
	d storagev1.DroppedFinding,
	at time.Time,
) (storagev1.DroppedFinding, error) {
	if d.Namespace == "" || d.RepositoryScan == "" || d.ScanRunID == "" || d.TaskName == "" || d.Reason == "" {
		return storagev1.DroppedFinding{}, storagev1.ValidationErrorf(
			"dropped finding namespace, RepositoryScan, run, Task, and reason are required",
		)
	}
	created := d.CreatedAt
	if created.IsZero() {
		created = at
	}
	created = created.UTC()
	if d.ID == "" {
		var err error
		// Use the per-step ingestion time for identity so repeated diagnostics
		// with the same caller-supplied CreatedAt remain distinct. Keep CreatedAt
		// unchanged for the persisted record and its user-visible chronology.
		d.ID, err = droppedFindingID(d, at)
		if err != nil {
			return storagev1.DroppedFinding{}, err
		}
	}
	var times timeArgs
	stamp := times.at(created)
	if times.err != nil {
		return storagev1.DroppedFinding{}, times.err
	}
	_, err := tx.Exec(
		ctx,
		`INSERT INTO security_dropped_findings
    (id,namespace,repository_scan,scan_run_id,task_name,slice_id,reason,layer,sample_json,created_at)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(namespace,id) DO NOTHING`,
		d.ID,
		d.Namespace,
		d.RepositoryScan,
		d.ScanRunID,
		d.TaskName,
		d.SliceID,
		d.Reason,
		d.Layer,
		d.SampleJSON,
		stamp,
	)
	if err != nil {
		return storagev1.DroppedFinding{}, fmt.Errorf("create dropped finding: %w", err)
	}
	var stored storagev1.DroppedFinding
	err = tx.QueryRow(
		ctx,
		`SELECT id,namespace,repository_scan,scan_run_id,task_name,slice_id,reason,layer,sample_json,created_at
		FROM security_dropped_findings WHERE id=$1 AND namespace=$2 AND repository_scan=$3`,
		d.ID,
		d.Namespace,
		d.RepositoryScan,
	).Scan(
		&stored.ID,
		&stored.Namespace,
		&stored.RepositoryScan,
		&stored.ScanRunID,
		&stored.TaskName,
		&stored.SliceID,
		&stored.Reason,
		&stored.Layer,
		&stored.SampleJSON,
		timeColumn{&stored.CreatedAt},
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.DroppedFinding{}, storagev1.ErrConflict
		}
		return storagev1.DroppedFinding{}, fmt.Errorf("read dropped finding after insert: %w", err)
	}
	return stored, nil
}

// ListDroppedFindings implements storagev1.SecurityStore: newest first, then
// by ID descending, a page after the cursor's creation time and ID.
func (s *Store) ListDroppedFindings(
	ctx context.Context,
	f storagev1.DroppedFindingFilter,
) ([]storagev1.DroppedFinding, string, error) {
	after, err := decodePageCursor(f.Cursor, 1)
	if err != nil {
		return nil, "", err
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
		{"layer", f.Layer},
		{"reason", f.Reason},
	}
	for _, filter := range filters {
		if filter.value != "" {
			args = append(args, filter.value)
			conditions = append(conditions, fmt.Sprintf("%s=$%d", filter.column, len(args)))
		}
	}
	if f.ReasonContains != "" {
		contains := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(f.ReasonContains)
		args = append(args, "%"+contains+"%")
		conditions = append(conditions, fmt.Sprintf(`reason ILIKE $%d ESCAPE E'\\'`, len(args)))
	}
	if after != nil {
		args = append(args, after.at, after.ties[0])
		conditions = append(conditions, fmt.Sprintf("(created_at,id) < ($%d,$%d)", len(args)-1, len(args)))
	}
	args = append(args, limit)
	query := `SELECT id,namespace,repository_scan,scan_run_id,task_name,slice_id,reason,layer,sample_json,created_at
		FROM security_dropped_findings WHERE ` + strings.Join(conditions, " AND ")
	query += fmt.Sprintf(` ORDER BY created_at DESC,id DESC LIMIT $%d`, len(args))
	var values []storagev1.DroppedFinding
	err = s.read(ctx, "ListDroppedFindings", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		values = nil
		var d storagev1.DroppedFinding
		_, err = pgx.ForEachRow(rows, []any{
			&d.ID, &d.Namespace, &d.RepositoryScan, &d.ScanRunID, &d.TaskName,
			&d.SliceID, &d.Reason, &d.Layer, &d.SampleJSON, timeColumn{&d.CreatedAt},
		}, func() error {
			if values == nil {
				values = make([]storagev1.DroppedFinding, 0, min(limit, maxPagePresize))
			}
			values = append(values, d)
			return nil
		})
		return err
	})
	if err != nil {
		return nil, "", err
	}
	if len(values) < limit {
		return values, "", nil
	}
	last := values[limit-1]
	next, err := encodePageCursor(last.CreatedAt, last.ID)
	if err != nil {
		return nil, "", err
	}
	return values, next, nil
}
