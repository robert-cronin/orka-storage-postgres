package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const reviewSliceColumns = `id, namespace, repository_scan, source, title, summary, kind, confidence, status,
	entrypoints_json, owned_files_json, context_files_json, tests_json, tags_json, trust_boundaries_json,
	changed_files_json, changed_line_ranges_json, review_context_json, review_context_hash,
	last_scan_run_id, last_reviewed_at, created_at, updated_at`

func scanReviewSlice(row rowScanner) (storagev1.ReviewSlice, error) {
	var r storagev1.ReviewSlice
	var entrypoints, owned, contextFiles, tests, tags, boundaries, changed, ranges string
	err := row.Scan(&r.ID, &r.Namespace, &r.RepositoryScan, &r.Source, &r.Title, &r.Summary, &r.Kind,
		&r.Confidence, &r.Status, &entrypoints, &owned, &contextFiles, &tests, &tags, &boundaries,
		&changed, &ranges, &r.ReviewContextJSON, &r.ReviewContextHash, &r.LastScanRunID,
		optionalTimeColumn{&r.LastReviewedAt}, timeColumn{&r.CreatedAt}, timeColumn{&r.UpdatedAt})
	if err != nil {
		return r, err
	}
	r.SchemaVersion = 1
	for _, pair := range []struct {
		data string
		out  any
	}{{entrypoints, &r.Entrypoints}, {owned, &r.OwnedFiles}, {contextFiles, &r.ContextFiles},
		{tests, &r.Tests}, {tags, &r.Tags}, {boundaries, &r.TrustBoundaries}, {changed, &r.ChangedFiles}, {ranges, &r.ChangedLineRanges}} {
		if err := json.Unmarshal([]byte(pair.data), pair.out); err != nil {
			return r, fmt.Errorf("decode review slice JSON: %w", err)
		}
	}
	return r, nil
}

func (s *Store) UpsertReviewSlice(ctx context.Context, slice *storagev1.ReviewSlice) error {
	if slice == nil {
		return storagev1.ValidationErrorf("UpsertReviewSlice requires a slice")
	}
	request := *slice
	if request.ID == "" || request.Namespace == "" || request.RepositoryScan == "" {
		return storagev1.ValidationErrorf("review slice id, namespace, and RepositoryScan are required")
	}
	if request.SchemaVersion == 0 {
		request.SchemaVersion = 1
	}
	if request.Kind == "" {
		request.Kind = "unknown"
	}
	if request.Confidence == "" {
		request.Confidence = "medium"
	}
	if request.Status == "" {
		request.Status = securityPending
	}
	jsonValues := make([]string, 8)
	inputs := []any{request.Entrypoints, request.OwnedFiles, request.ContextFiles, request.Tests,
		request.Tags, request.TrustBoundaries, request.ChangedFiles, request.ChangedLineRanges}
	for i, value := range inputs {
		data, err := json.Marshal(value)
		if err != nil {
			return storagev1.ValidationErrorf("review slice contains invalid JSON data: %v", err)
		}
		jsonValues[i] = string(data)
	}
	stored, err := writeOperation(
		ctx,
		s,
		"UpsertReviewSlice",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (storagev1.ReviewSlice, error) {
			var times timeArgs
			created, reviewed, updated := request.CreatedAt, request.LastReviewedAt, now
			if created.IsZero() {
				created = now
			}
			createdText, reviewedText, updatedText := times.at(created), times.optional(reviewed), times.at(updated)
			if times.err != nil {
				return storagev1.ReviewSlice{}, times.err
			}
			var persistedCreated, persistedUpdated time.Time
			err := tx.QueryRow(
				ctx,
				`INSERT INTO security_review_slices
			(id,namespace,repository_scan,source,title,summary,kind,confidence,status,entrypoints_json,
			 owned_files_json,context_files_json,tests_json,tags_json,trust_boundaries_json,changed_files_json,
			 changed_line_ranges_json,review_context_json,review_context_hash,last_scan_run_id,last_reviewed_at,created_at,updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)
			ON CONFLICT (namespace,repository_scan,id) DO UPDATE SET source=EXCLUDED.source,title=EXCLUDED.title,
			 summary=EXCLUDED.summary,kind=EXCLUDED.kind,confidence=EXCLUDED.confidence,status=EXCLUDED.status,
			 entrypoints_json=EXCLUDED.entrypoints_json,owned_files_json=EXCLUDED.owned_files_json,
			 context_files_json=EXCLUDED.context_files_json,tests_json=EXCLUDED.tests_json,tags_json=EXCLUDED.tags_json,
			 trust_boundaries_json=EXCLUDED.trust_boundaries_json,changed_files_json=EXCLUDED.changed_files_json,
			 changed_line_ranges_json=EXCLUDED.changed_line_ranges_json,review_context_json=EXCLUDED.review_context_json,
			 review_context_hash=EXCLUDED.review_context_hash,last_scan_run_id=EXCLUDED.last_scan_run_id,
			 last_reviewed_at=COALESCE(EXCLUDED.last_reviewed_at,security_review_slices.last_reviewed_at),
			 updated_at=EXCLUDED.updated_at RETURNING created_at,updated_at`,
				request.ID,
				request.Namespace,
				request.RepositoryScan,
				request.Source,
				request.Title,
				request.Summary,
				request.Kind,
				request.Confidence,
				request.Status,
				jsonValues[0],
				jsonValues[1],
				jsonValues[2],
				jsonValues[3],
				jsonValues[4],
				jsonValues[5],
				jsonValues[6],
				jsonValues[7],
				request.ReviewContextJSON,
				request.ReviewContextHash,
				request.LastScanRunID,
				reviewedText,
				createdText,
				updatedText,
			).
				Scan(timeColumn{&persistedCreated}, timeColumn{&persistedUpdated})
			if err != nil {
				return storagev1.ReviewSlice{}, fmt.Errorf("upsert review slice: %w", err)
			}
			stored := request
			stored.CreatedAt = persistedCreated
			stored.UpdatedAt = persistedUpdated
			return stored, nil
		},
	)
	if err != nil {
		return err
	}
	*slice = stored
	return nil
}

func (s *Store) GetReviewSlice(ctx context.Context, namespace, repositoryScan, id string) (*storagev1.ReviewSlice, error) {
	var value storagev1.ReviewSlice
	err := s.read(ctx, "GetReviewSlice", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		value, err = scanReviewSlice(tx.QueryRow(ctx, `SELECT `+reviewSliceColumns+` FROM security_review_slices
			WHERE namespace=$1 AND repository_scan=$2 AND id=$3`, namespace, repositoryScan, id))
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

// ListReviewSlices implements storagev1.SecurityStore: most recently updated
// first, then by ID descending, a page after the cursor's update time and ID.
func (s *Store) ListReviewSlices(
	ctx context.Context,
	filter storagev1.ReviewSliceFilter,
) ([]storagev1.ReviewSlice, string, error) {
	after, err := decodePageCursor(filter.Cursor, 1)
	if err != nil {
		return nil, "", err
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	query := `SELECT ` + reviewSliceColumns + ` FROM security_review_slices WHERE namespace=$1 AND repository_scan=$2`
	args := []any{filter.Namespace, filter.RepositoryScan}
	if filter.Status != "" {
		args = append(args, filter.Status)
		query += fmt.Sprintf(` AND status=$%d`, len(args))
	}
	if filter.LastScanRunID != "" {
		args = append(args, filter.LastScanRunID)
		query += fmt.Sprintf(` AND last_scan_run_id=$%d`, len(args))
	}
	if after != nil {
		args = append(args, after.at, after.ties[0])
		query += fmt.Sprintf(` AND (updated_at,id) < ($%d,$%d)`, len(args)-1, len(args))
	}
	args = append(args, limit)
	query += fmt.Sprintf(` ORDER BY updated_at DESC,id DESC LIMIT $%d`, len(args))
	var values []storagev1.ReviewSlice
	err = s.read(ctx, "ListReviewSlices", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		values = nil
		for rows.Next() {
			v, err := scanReviewSlice(rows)
			if err != nil {
				return err
			}
			if values == nil {
				values = make([]storagev1.ReviewSlice, 0, min(limit, maxPagePresize))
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
	last := &values[limit-1]
	next, err := encodePageCursor(last.UpdatedAt, last.ID)
	if err != nil {
		return nil, "", err
	}
	return values, next, nil
}

func (s *Store) UpdateReviewSliceStatus(ctx context.Context, namespace, repositoryScan, id, lastScanRunID, status string) error {
	_, err := writeOperation(
		ctx,
		s,
		"UpdateReviewSliceStatus",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			var times timeArgs
			stored := times.at(now)
			if times.err != nil {
				return noResult{}, times.err
			}
			tag, err := tx.Exec(ctx, `UPDATE security_review_slices SET status=$1,
			last_reviewed_at=CASE WHEN $1 IN ('reviewed','completed') THEN $2 ELSE last_reviewed_at END,updated_at=$2
			WHERE namespace=$3 AND repository_scan=$4 AND id=$5 AND last_scan_run_id=$6`,
				status, stored, namespace, repositoryScan, id, lastScanRunID,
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
