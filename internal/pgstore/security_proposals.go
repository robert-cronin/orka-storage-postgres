package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const proposalColumns = `id,namespace,repository_scan,finding_id,task_name,branch,diff_artifact,summary_artifact,status,
    reason,pr_number,pr_url,publication_evidence_json,created_at,updated_at`

func scanPatchProposal(row rowScanner) (storagev1.PatchProposal, error) {
	var p storagev1.PatchProposal
	var evidence string
	err := row.Scan(
		&p.ID,
		&p.Namespace,
		&p.RepositoryScan,
		&p.FindingID,
		&p.TaskName,
		&p.Branch,
		&p.DiffArtifact,
		&p.SummaryArtifact,
		&p.Status,
		&p.Reason,
		&p.PRNumber,
		&p.PRURL,
		&evidence,
		timeColumn{&p.CreatedAt},
		timeColumn{&p.UpdatedAt},
	)
	if err != nil {
		return p, err
	}
	if strings.TrimSpace(evidence) != "" {
		var v storagev1.PatchPublicationEvidence
		if err := json.Unmarshal([]byte(evidence), &v); err != nil {
			return p, fmt.Errorf("decode patch publication evidence: %w", err)
		}
		p.PublicationEvidence = &v
	}
	return p, nil
}

func (s *Store) CreatePatchProposal(ctx context.Context, p *storagev1.PatchProposal) error {
	if p == nil || p.ID == "" || p.Namespace == "" || p.RepositoryScan == "" || p.FindingID == "" {
		return storagev1.ValidationErrorf("patch proposal ID, namespace, RepositoryScan, and finding ID are required")
	}
	if p.PublicationEvidence != nil {
		return storagev1.ValidationErrorf("publication evidence must be bound with BindPatchProposalPublicationEvidence")
	}
	req := *p
	now, err := writeOperation(
		ctx,
		s,
		"CreatePatchProposal",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (time.Time, error) {
			created := req.CreatedAt
			if created.IsZero() {
				created = now
			}
			var t timeArgs
			createdText, updatedText := t.at(created), t.at(now)
			if t.err != nil {
				return time.Time{}, t.err
			}
			_, err := tx.Exec(
				ctx,
				`INSERT INTO security_patch_proposals
    (id,namespace,repository_scan,finding_id,task_name,branch,diff_artifact,summary_artifact,status,
    reason,pr_number,pr_url,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,
    $14)`,
				req.ID,
				req.Namespace,
				req.RepositoryScan,
				req.FindingID,
				req.TaskName,
				req.Branch,
				req.DiffArtifact,
				req.SummaryArtifact,
				req.Status,
				req.Reason,
				req.PRNumber,
				req.PRURL,
				createdText,
				updatedText,
			)
			if err != nil {
				return time.Time{}, conflictOnUnique(err, "patch proposal")
			}
			return now, nil
		},
	)
	if err == nil {
		p.CreatedAt = req.CreatedAt
		if p.CreatedAt.IsZero() {
			p.CreatedAt = now
		}
		p.UpdatedAt = now
	}
	return err
}

func proposalProjectionEqual(a, b *storagev1.PatchProposal) bool {
	return a != nil && b != nil && a.TaskName == b.TaskName && a.Branch == b.Branch && a.DiffArtifact == b.DiffArtifact &&
		a.SummaryArtifact == b.SummaryArtifact &&
		a.Status == b.Status &&
		a.Reason == b.Reason &&
		a.PRURL == b.PRURL &&
		reflect.DeepEqual(a.PRNumber, b.PRNumber)
}

func (s *Store) UpdatePatchProposal(ctx context.Context, p *storagev1.PatchProposal) error {
	if p == nil || strings.TrimSpace(p.Namespace) == "" || strings.TrimSpace(p.ID) == "" {
		return storagev1.ValidationErrorf("patch proposal namespace and ID are required")
	}
	if p.PublicationEvidence != nil {
		return storagev1.ValidationErrorf("publication evidence must be bound with BindPatchProposalPublicationEvidence")
	}
	req := *p
	_, err := writeOperation(
		ctx,
		s,
		"UpdatePatchProposal",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			var t timeArgs
			stamp := t.at(now)
			if t.err != nil {
				return noResult{}, t.err
			}
			tag, err := tx.Exec(
				ctx,
				`UPDATE security_patch_proposals SET
    task_name=$1,branch=$2,diff_artifact=$3,summary_artifact=$4,status=$5,reason=$6,pr_number=$7,
    pr_url=$8,updated_at=$9 WHERE namespace=$10 AND id=$11 AND publication_evidence_json=''`,
				req.TaskName,
				req.Branch,
				req.DiffArtifact,
				req.SummaryArtifact,
				req.Status,
				req.Reason,
				req.PRNumber,
				req.PRURL,
				stamp,
				req.Namespace,
				req.ID,
			)
			if err != nil {
				return noResult{}, err
			}
			if tag.RowsAffected() == 1 {
				return noResult{}, nil
			}
			stored, err := scanPatchProposal(
				tx.QueryRow(
					ctx,
					`SELECT `+proposalColumns+` FROM security_patch_proposals WHERE namespace=$1 AND id=$2`,
					req.Namespace,
					req.ID,
				),
			)
			if errors.Is(err, pgx.ErrNoRows) {
				return noResult{}, storagev1.ErrNotFound
			}
			if err != nil {
				return noResult{}, err
			}
			if stored.PublicationEvidence != nil && proposalProjectionEqual(&stored, &req) {
				return noResult{}, nil
			}
			return noResult{}, fmt.Errorf(
				"%w: patch proposal changed or publication projection is immutable",
				storagev1.ErrConflict,
			)
		},
	)
	return err
}

func publicationEvidenceJSON(p *storagev1.PatchProposal) (string, error) {
	if p == nil || p.PublicationEvidence == nil {
		return "", storagev1.ValidationErrorf("patch proposal publication evidence is required")
	}
	if p.Status != "pr_opened" || p.PRNumber == nil || *p.PRNumber < 1 || strings.TrimSpace(p.PRURL) == "" {
		return "", storagev1.ValidationErrorf("patch proposal publication projections are incomplete")
	}
	e := p.PublicationEvidence
	if err := validatePublicationEvidence(e); err != nil {
		return "", err
	}
	if err := publicationEvidenceMatchesProposal(p, e); err != nil {
		return "", err
	}
	b, err := json.Marshal(e)
	return string(b), err
}

func validatePublicationEvidence(e *storagev1.PatchPublicationEvidence) error {
	if err := validatePublicationIdentifiers(e); err != nil {
		return err
	}
	if err := validatePublicationDigestsAndSHAs(e); err != nil {
		return err
	}
	if err := validatePublicationRefs(e); err != nil {
		return err
	}
	if e.PRIntent.PublicationGeneration < 1 {
		return storagev1.ValidationErrorf("patch publication generation must be positive")
	}
	return nil
}

func validatePublicationIdentifiers(e *storagev1.PatchPublicationEvidence) error {
	for field, value := range map[string]string{
		"publication ID":        e.PublicationID,
		"source repository ID":  e.SourceRepositoryID,
		"target repository ID":  e.TargetRepositoryID,
		"source ref":            e.SourceRef,
		"pull request forge ID": e.PRReceipt.ForgeID,
		"pull request URL":      e.PRReceipt.URL,
	} {
		if err := storagev1.ValidateControlIdentifier("patch publication "+field, value); err != nil {
			return err
		}
	}
	for field, value := range map[string]string{
		"artifact digest":         e.ArtifactDigest,
		"pull request intent key": e.PRReceipt.IntentKey,
	} {
		if err := storagev1.ValidateCanonicalDigest("patch publication "+field, value); err != nil {
			return err
		}
	}
	return nil
}

func validatePublicationDigestsAndSHAs(e *storagev1.PatchPublicationEvidence) error {
	for field, value := range map[string]string{
		"source baseline SHA":            e.SourceBaselineSHA,
		"expected commit SHA":            e.ExpectedCommitSHA,
		"verified remote SHA":            e.VerifiedRemoteSHA,
		"pull request expected head SHA": e.PRIntent.ExpectedHeadSHA,
		"pull request receipt head SHA":  e.PRReceipt.HeadSHA,
	} {
		if err := storagev1.ValidateGitObjectID("patch publication "+field, value); err != nil {
			return err
		}
	}
	return nil
}

func validatePublicationRefs(e *storagev1.PatchPublicationEvidence) error {
	for field, value := range map[string]string{
		"target ref":            e.TargetRef,
		"pull request base ref": e.PRIntent.BaseRef,
		"pull request head ref": e.PRIntent.HeadRef,
	} {
		if err := storagev1.ValidateFullBranchRef(value); err != nil {
			return fmt.Errorf("patch publication %s: %w", field, err)
		}
	}
	if err := storagev1.ValidateGitObjectID("patch publication source ref", e.SourceRef); err != nil {
		return err
	} else if e.SourceRef != e.SourceBaselineSHA {
		return storagev1.ValidationErrorf("patch publication source ref does not match its baseline SHA")
	}
	return nil
}

func publicationEvidenceMatchesProposal(p *storagev1.PatchProposal, e *storagev1.PatchPublicationEvidence) error {
	if e.PRReceipt.State != "Open" || e.PRReceipt.Number != *p.PRNumber || e.PRReceipt.URL != p.PRURL ||
		e.PRIntent.BaseRepositoryID != e.SourceRepositoryID ||
		e.TargetRepositoryID != e.PRIntent.HeadRepositoryID ||
		e.TargetRef != e.PRIntent.HeadRef ||
		e.ExpectedCommitSHA != e.VerifiedRemoteSHA ||
		e.ExpectedCommitSHA != e.PRIntent.ExpectedHeadSHA ||
		e.ExpectedCommitSHA != e.PRReceipt.HeadSHA ||
		strings.TrimPrefix(e.TargetRef, "refs/heads/") != p.Branch {
		return storagev1.ValidationErrorf("patch publication evidence does not match its projections")
	}
	return nil
}

func (s *Store) BindPatchProposalPublicationEvidence(ctx context.Context, p *storagev1.PatchProposal) error {
	encoded, err := publicationEvidenceJSON(p)
	if err != nil {
		return err
	}
	req := *p
	_, err = writeOperation(
		ctx,
		s,
		"BindPatchProposalPublicationEvidence",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			var t timeArgs
			stamp := t.at(now)
			if t.err != nil {
				return noResult{}, t.err
			}
			tag, err := tx.Exec(
				ctx,
				`UPDATE security_patch_proposals SET
    branch=$1,diff_artifact=$2,summary_artifact=$3,status=$4,reason=$5,pr_number=$6,pr_url=$7,
    publication_evidence_json=$8,updated_at=$9 WHERE namespace=$10 AND id=$11 AND
    publication_evidence_json=''`,
				req.Branch,
				req.DiffArtifact,
				req.SummaryArtifact,
				req.Status,
				req.Reason,
				req.PRNumber,
				req.PRURL,
				encoded,
				stamp,
				req.Namespace,
				req.ID,
			)
			if err != nil {
				return noResult{}, err
			}
			if tag.RowsAffected() == 1 {
				return noResult{}, nil
			}
			stored, err := scanPatchProposal(
				tx.QueryRow(
					ctx,
					`SELECT `+proposalColumns+` FROM security_patch_proposals WHERE namespace=$1 AND id=$2`,
					req.Namespace,
					req.ID,
				),
			)
			if errors.Is(err, pgx.ErrNoRows) {
				return noResult{}, storagev1.ErrNotFound
			}
			if err != nil {
				return noResult{}, err
			}
			if stored.PublicationEvidence != nil && proposalProjectionEqual(&stored, &req) &&
				reflect.DeepEqual(stored.PublicationEvidence, req.PublicationEvidence) {
				return noResult{}, nil
			}
			return noResult{}, fmt.Errorf("%w: patch publication binding is immutable", storagev1.ErrConflict)
		},
	)
	return err
}

// ListPatchProposals implements storagev1.SecurityStore: the proposals of a
// finding's canonical finding and of every duplicate of it, newest first.
// The canonical finding is the one findingID duplicates, or findingID itself.
// One statement resolves it and reads the proposals by their finding IDs, so
// the scan of security_patch_proposals_finding is bounded by those IDs.
func (s *Store) ListPatchProposals(ctx context.Context, namespace, findingID string) ([]storagev1.PatchProposal, error) {
	duplicates := `SELECT id FROM security_findings
		WHERE namespace=$1 AND duplicate_of=(SELECT id FROM canonical)`
	if findingID != "" {
		// The canonical ID of a finding with an ID is not empty, so the
		// duplicates are among the findings that duplicate anything.
		duplicates += ` AND duplicate_of<>''`
	}
	query := `WITH canonical AS MATERIALIZED (
			SELECT COALESCE(NULLIF((SELECT duplicate_of FROM security_findings WHERE namespace=$1 AND id=$2), ''), $2) AS id)
		SELECT ` + proposalColumns + ` FROM security_patch_proposals
		WHERE namespace=$1 AND finding_id = ANY(ARRAY(SELECT id FROM canonical) || ARRAY(` + duplicates + `))
		ORDER BY created_at DESC,id DESC`
	var values []storagev1.PatchProposal
	err := s.read(ctx, "ListPatchProposals", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, namespace, findingID)
		if err != nil {
			return err
		}
		defer rows.Close()
		values = nil
		for rows.Next() {
			p, err := scanPatchProposal(rows)
			if err != nil {
				return err
			}
			values = append(values, p)
		}
		return rows.Err()
	})
	return values, err
}
