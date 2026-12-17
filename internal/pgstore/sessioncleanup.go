package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// gatewaySessionCleanupOperationPrefix starts the operation ID of a Gateway
// retention cleanup, as Orka names it. Its completion keeps reserving the
// Session's name.
const gatewaySessionCleanupOperationPrefix = "gateway-retention-v1-"

// gatewaySessionCleanupOperation returns the operation ID and digest Orka
// gives the retention cleanup of one Gateway Session.
func gatewaySessionCleanupOperation(namespace, sessionName, sessionUID, gatewayUID, bindingUID string) (string, string) {
	encoded, _ := json.Marshal([]string{
		"orka.gateway.session-retention.v1", namespace, sessionName, sessionUID, gatewayUID, bindingUID,
	})
	digest := storagev1.CanonicalBytesDigest(encoded)
	return gatewaySessionCleanupOperationPrefix + strings.TrimPrefix(digest, "sha256:"), digest
}

// Names of the Session fields control identifiers validate.
const (
	fieldSessionNamespace = "session namespace"
	fieldSessionName      = "session name"
)

// namedValue is a request field and its name, checked in order.
type namedValue struct{ name, value string }

func validateControlIdentifiers(values ...namedValue) error {
	for _, v := range values {
		if err := storagev1.ValidateControlIdentifier(v.name, v.value); err != nil {
			return err
		}
	}
	return nil
}

// requireUntrimmed refuses a Session namespace or name with surrounding
// whitespace.
func requireUntrimmed(namespace, name string) error {
	if namespace != strings.TrimSpace(namespace) {
		return storagev1.ValidationErrorf("session namespace must not contain surrounding whitespace")
	}
	if name != strings.TrimSpace(name) {
		return storagev1.ValidationErrorf("session name must not contain surrounding whitespace")
	}
	return nil
}

// normalizedCleanupIntent returns intent with its fields trimmed, after
// validating it as the SQLite engine does. The result shares nothing with
// intent that normalizing changes.
//
//nolint:gocyclo // The plan validates each of its independent fences in one place.
func normalizedCleanupIntent(intent storagev1.SessionCleanupIntent) (storagev1.SessionCleanupIntent, error) {
	if err := requireUntrimmed(intent.Namespace, intent.SessionName); err != nil {
		return intent, err
	}
	intent.BranchClaims = slices.Clone(intent.BranchClaims)
	intent.SessionUID = strings.TrimSpace(intent.SessionUID)
	intent.ControlObjectUID = strings.TrimSpace(intent.ControlObjectUID)
	intent.ControlRequestDigest = strings.TrimSpace(intent.ControlRequestDigest)
	intent.LeaseName = strings.TrimSpace(intent.LeaseName)
	intent.LeaseObjectUID = strings.TrimSpace(intent.LeaseObjectUID)
	intent.OperationID = strings.TrimSpace(intent.OperationID)
	intent.OperationDigest = strings.TrimSpace(intent.OperationDigest)
	if err := validateControlIdentifiers(namedValue{fieldSessionNamespace, intent.Namespace},
		namedValue{fieldSessionName, intent.SessionName},
		namedValue{"session cleanup operation ID", intent.OperationID}); err != nil {
		return intent, err
	}
	if err := storagev1.ValidateCanonicalDigest("session cleanup operation digest", intent.OperationDigest); err != nil {
		return intent, err
	}
	if intent.PreparedAt.IsZero() {
		return intent, storagev1.ValidationErrorf("session cleanup preparation time is required")
	}
	intent.PreparedAt = intent.PreparedAt.UTC()
	if err := validateGatewayCleanupProof(intent); err != nil {
		return intent, err
	}
	if intent.SessionUID == "" {
		if intent.ControlObjectUID != "" || intent.ControlRequestDigest != "" || intent.ExpectedControlVersion != 0 ||
			intent.ExpectedLeaseGeneration != 0 || intent.LeaseName != "" || intent.LeaseObjectUID != "" ||
			len(intent.BranchClaims) != 0 || intent.ExpectedVerifiedBaseline != nil {
			return intent, storagev1.ValidationErrorf("transcript-only session cleanup must not carry Kubernetes control fences")
		}
		return intent, nil
	}
	if err := storagev1.ValidateControlIdentifier("session UID", intent.SessionUID); err != nil {
		return intent, err
	}
	if intent.ControlRequestDigest == "" {
		if intent.ControlObjectUID != "" || intent.ExpectedControlVersion != 0 ||
			intent.ExpectedControlLastOperationID != "" || intent.ExpectedControlLastDigest != "" ||
			intent.ExpectedVerifiedBaseline != nil {
			return intent, storagev1.ValidationErrorf("UID-only session cleanup must not carry RuntimeSessionControl fences")
		}
	} else {
		if err := storagev1.ValidateCanonicalDigest("session control request digest", intent.ControlRequestDigest); err != nil {
			return intent, err
		}
		if intent.ExpectedControlVersion < 1 {
			return intent, storagev1.ValidationErrorf("session cleanup control version must be at least one")
		}
	}
	if intent.LeaseName == "" {
		if intent.LeaseObjectUID != "" || intent.ExpectedLeaseGeneration != 0 {
			return intent, storagev1.ValidationErrorf("session cleanup Lease fence is incomplete")
		}
	} else {
		// A Session cancelled before its first runtime admission still owns
		// an empty generation-zero Lease.
		if intent.ExpectedLeaseGeneration < 0 {
			return intent, storagev1.ValidationErrorf("session cleanup Lease generation must not be negative")
		}
		if err := storagev1.ValidateControlIdentifier("session Lease name", intent.LeaseName); err != nil {
			return intent, err
		}
	}
	for i := range intent.BranchClaims {
		if err := normalizeCleanupBranchClaim(&intent.BranchClaims[i], intent.SessionUID); err != nil {
			return intent, err
		}
	}
	return intent, nil
}

func normalizeCleanupBranchClaim(claim *storagev1.SessionCleanupBranchClaim, sessionUID string) error {
	claim.ID = strings.TrimSpace(claim.ID)
	claim.ExpectedRepositoryID = strings.TrimSpace(claim.ExpectedRepositoryID)
	claim.ExpectedRef = strings.TrimSpace(claim.ExpectedRef)
	claim.ExpectedOwnerUID = strings.TrimSpace(claim.ExpectedOwnerUID)
	claim.ExpectedRequestDigest = strings.TrimSpace(claim.ExpectedRequestDigest)
	claim.ExpectedBlockedReason = strings.TrimSpace(claim.ExpectedBlockedReason)
	claim.ExpectedPublicationID = strings.TrimSpace(claim.ExpectedPublicationID)
	if claim.ExpectedOwnerUID != sessionUID {
		return storagev1.ValidationErrorf("session cleanup branch claim owner does not match Session UID")
	}
	if claim.ExpectedAvailability != storagev1.BranchClaimAvailable {
		return storagev1.ValidationErrorf("session cleanup branch claim has unsupported availability %q", claim.ExpectedAvailability)
	}
	if claim.ExpectedBlockedReason != "" || claim.ExpectedPublicationID != "" {
		return storagev1.ValidationErrorf("available session cleanup branch claim carries blocked state")
	}
	if claim.ExpectedVersion < 1 || claim.ExpectedGeneration < 1 {
		return storagev1.ValidationErrorf("session cleanup branch claim version and generation must be at least one")
	}
	if err := validateControlIdentifiers(namedValue{"branch claim ID", claim.ID},
		namedValue{"publication repository ID", claim.ExpectedRepositoryID}); err != nil {
		return err
	}
	if err := storagev1.ValidateFullBranchRef(claim.ExpectedRef); err != nil {
		return err
	}
	if err := claim.ExpectedLastVerified.Validate("session cleanup branch baseline"); err != nil {
		return err
	}
	return storagev1.ValidateCanonicalDigest("session cleanup branch request digest", claim.ExpectedRequestDigest)
}

// validateGatewayCleanupProof checks the ownership proof of a Gateway
// retention cleanup, which only such a cleanup carries.
func validateGatewayCleanupProof(intent storagev1.SessionCleanupIntent) error {
	proof := intent.Gateway
	if proof == nil {
		if strings.HasPrefix(intent.OperationID, gatewaySessionCleanupOperationPrefix) {
			return storagev1.ValidationErrorf("Gateway cleanup operation requires its ownership proof")
		}
		return nil
	}
	for _, field := range []namedValue{{"Gateway UID", proof.GatewayUID}, {"GatewayBinding UID", proof.BindingUID}} {
		if err := storagev1.ValidateControlIdentifier(field.name, field.value); err != nil {
			return err
		}
		if strings.Contains(field.value, "/") {
			return storagev1.ValidationErrorf("%s must not contain a slash", field.name)
		}
	}
	if proof.CreatedAt.IsZero() || proof.TerminalCutoff.IsZero() || !proof.CreatedAt.Before(proof.TerminalCutoff) ||
		proof.TerminalCutoff.After(intent.PreparedAt) {
		return storagev1.ValidationErrorf("Gateway cleanup requires an elapsed retention boundary and exact creation time")
	}
	operationID, operationDigest := gatewaySessionCleanupOperation(intent.Namespace, intent.SessionName, intent.SessionUID,
		proof.GatewayUID, proof.BindingUID)
	if intent.OperationID != operationID || intent.OperationDigest != operationDigest {
		return storagev1.ConflictErrorf("Gateway cleanup operation does not match its ownership proof")
	}
	return nil
}

// checkCleanupEligibility decides whether the Session guard describes, read
// with lockSession, may be cleaned up under intent. It reports a transient
// Task lock that has expired at the plan's preparation time, which the
// cleanup reclaims.
//
// Every Session turn must be finalized under the plan's Session UID, and a
// Session whose Kubernetes identity was never bound needs a turn to prove
// it. A Session with pending Gateway events waits for them.
func checkCleanupEligibility(
	ctx context.Context, tx pgx.Tx, intent storagev1.SessionCleanupIntent, guard sessionGuard, exists bool,
) (reclaimLock bool, err error) {
	if !exists {
		if intent.SessionUID != "" && intent.Gateway == nil {
			// A Session already gone still waits for its pending Gateway
			// events.
			return false, requireNoPendingGatewayEvents(ctx, tx, intent.Namespace, intent.SessionName)
		}
		return false, storagev1.ErrNotFound
	}
	needsTurnIdentityProof := false
	if intent.SessionUID != "" {
		if guard.controlSessionUID == "" {
			needsTurnIdentityProof = true
		} else if guard.controlSessionUID != intent.SessionUID {
			return false, storagev1.ConflictErrorf("session %s/%s transcript is not bound to Kubernetes Session UID %q",
				intent.Namespace, intent.SessionName, intent.SessionUID)
		}
	} else if guard.controlSessionUID != "" {
		return false, storagev1.ConflictErrorf("session %s/%s has Kubernetes cleanup identity %q but no control plan",
			intent.Namespace, intent.SessionName, guard.controlSessionUID)
	}
	if guard.sessionType == storagev1.SessionTypeGateway {
		if err := checkGatewayCleanupEligibility(ctx, tx, intent, guard); err != nil {
			return false, err
		}
	} else if intent.Gateway != nil {
		return false, storagev1.ConflictErrorf("Gateway cleanup cannot reclaim a different Session type")
	}
	// The plan's preparation time is the time of the request; a provider
	// never judges a lease on its own clock.
	if guard.chatTurnLive(intent.PreparedAt) || guard.taskLockLive(intent.PreparedAt) {
		return false, storagev1.ConflictErrorf("session %s/%s is locked or has an active chat turn",
			intent.Namespace, intent.SessionName)
	}
	if err := requireNoPendingGatewayEvents(ctx, tx, intent.Namespace, intent.SessionName); err != nil {
		return false, err
	}
	turns, err := checkCleanupTurns(ctx, tx, intent)
	if err != nil {
		return false, err
	}
	if needsTurnIdentityProof && turns == 0 {
		return false, storagev1.ConflictErrorf("legacy session %s/%s has no SessionTurn proof for Kubernetes Session UID %q",
			intent.Namespace, intent.SessionName, intent.SessionUID)
	}
	if err := requireSettledTurnProjections(ctx, tx, intent.Namespace, intent.SessionName); err != nil {
		return false, err
	}
	if err := requireArchivableTurns(ctx, tx, intent); err != nil {
		return false, err
	}
	return guard.activeTask != "", nil
}

// checkGatewayCleanupEligibility checks the owner, retention boundary and
// activity of a Gateway Session. Its retention cleanup reclaims only an
// empty transcript: no message but the identity anchor, no Gateway event or
// delivery, and no turn that is open or finalized at or after the boundary.
func checkGatewayCleanupEligibility(
	ctx context.Context, tx pgx.Tx, intent storagev1.SessionCleanupIntent, guard sessionGuard,
) error {
	proof := intent.Gateway
	if proof == nil {
		return storagev1.ErrGatewayOwnedSession
	}
	cutoff, err := encodeTime(proof.TerminalCutoff)
	if err != nil {
		return err
	}
	var createdAt, updatedAt, ownerRef string
	var retained bool
	if err := tx.QueryRow(ctx, `SELECT created_at, updated_at, owner_ref,
			EXISTS (SELECT 1 FROM session_messages WHERE namespace = $1 AND session_name = $2 AND source_type <> $3)
			OR EXISTS (SELECT 1 FROM gateway_events WHERE namespace = $1 AND session_name = $2)
			OR EXISTS (SELECT 1 FROM gateway_deliveries WHERE namespace = $1 AND session_name = $2)
			OR EXISTS (SELECT 1 FROM session_turns WHERE namespace = $1 AND session_name = $2
				AND (state <> $4 OR finalized_at IS NULL OR finalized_at >= $5 OR updated_at >= $5))
		FROM sessions WHERE namespace = $1 AND name = $2`,
		intent.Namespace, intent.SessionName, storagev1.SessionSoulAnchorSource, string(storagev1.SessionTurnFinalized),
		cutoff).Scan(&createdAt, &updatedAt, &ownerRef, &retained); err != nil {
		return fmt.Errorf("read gateway session %s/%s: %w", intent.Namespace, intent.SessionName, err)
	}
	created, err := decodeTime(createdAt)
	if err != nil {
		return err
	}
	updated, err := decodeTime(updatedAt)
	if err != nil {
		return err
	}
	if guard.ownerType != gatewayOwner || ownerRef != proof.GatewayUID+"/"+proof.BindingUID ||
		!created.Equal(proof.CreatedAt) || !updated.Before(proof.TerminalCutoff) ||
		guard.activeTask != "" || guard.activeTaskUID != "" || guard.chatTurnID != "" {
		return storagev1.ConflictErrorf("Gateway session owner, identity, activity, or retention boundary changed")
	}
	if retained {
		return storagev1.ConflictErrorf("Gateway session still has retained history, events, replies, or turns")
	}
	return nil
}

// readCleanupIntent reads the plan of a Session's pending cleanup.
func readCleanupIntent(ctx context.Context, tx pgx.Tx, namespace, name string) (*storagev1.SessionCleanupIntent, error) {
	var plan []byte
	err := tx.QueryRow(ctx, `SELECT plan FROM session_cleanup_intents WHERE namespace = $1 AND session_name = $2`,
		namespace, name).Scan(&plan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read the cleanup intent of session %s/%s: %w", namespace, name, err)
	}
	var intent storagev1.SessionCleanupIntent
	if err := json.Unmarshal(plan, &intent); err != nil {
		return nil, fmt.Errorf("decode the cleanup intent of session %s/%s: %w", namespace, name, err)
	}
	return &intent, nil
}

// readCleanupCompletion reads the tombstone of a Session's completed cleanup.
func readCleanupCompletion(ctx context.Context, tx pgx.Tx, namespace, name string) (*storagev1.SessionCleanupCompletion, error) {
	completion := &storagev1.SessionCleanupCompletion{}
	var completedAt string
	err := tx.QueryRow(ctx, `SELECT namespace, session_name, session_uid, operation_id, operation_digest, completed_at
		FROM session_cleanup_completions WHERE namespace = $1 AND session_name = $2`, namespace, name).Scan(
		&completion.Namespace, &completion.SessionName, &completion.SessionUID, &completion.OperationID,
		&completion.OperationDigest, &completedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read the cleanup completion of session %s/%s: %w", namespace, name, err)
	}
	if completion.CompletedAt, err = decodeTime(completedAt); err != nil {
		return nil, err
	}
	return completion, nil
}

// GetSessionCleanupIntent implements storagev1.SessionCleanupPersistenceStore.
func (s *Store) GetSessionCleanupIntent(ctx context.Context, namespace, sessionName string) (*storagev1.SessionCleanupIntent, error) {
	var intent *storagev1.SessionCleanupIntent
	err := s.read(ctx, "GetSessionCleanupIntent", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		intent, err = readCleanupIntent(ctx, tx, namespace, sessionName)
		return err
	})
	return intent, err
}

// ListSessionCleanupIntents implements
// storagev1.SessionCleanupPersistenceStore: every pending plan, normalized,
// in namespace and Session name order.
func (s *Store) ListSessionCleanupIntents(ctx context.Context) ([]storagev1.SessionCleanupIntent, error) {
	var intents []storagev1.SessionCleanupIntent
	err := s.read(ctx, "ListSessionCleanupIntents", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT plan FROM session_cleanup_intents ORDER BY namespace, session_name`)
		if err != nil {
			return fmt.Errorf("list session cleanup intents: %w", err)
		}
		plans, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
		if err != nil {
			return fmt.Errorf("list session cleanup intents: %w", err)
		}
		intents = make([]storagev1.SessionCleanupIntent, 0, len(plans))
		for _, plan := range plans {
			var intent storagev1.SessionCleanupIntent
			if err := json.Unmarshal(plan, &intent); err != nil {
				return fmt.Errorf("decode a session cleanup intent: %w", err)
			}
			if intent, err = normalizedCleanupIntent(intent); err != nil {
				return err
			}
			intents = append(intents, intent)
		}
		return nil
	})
	return intents, err
}

// GetSessionCleanupCompletion implements
// storagev1.SessionCleanupPersistenceStore.
func (s *Store) GetSessionCleanupCompletion(
	ctx context.Context, namespace, sessionName string,
) (*storagev1.SessionCleanupCompletion, error) {
	var completion *storagev1.SessionCleanupCompletion
	err := s.read(ctx, "GetSessionCleanupCompletion", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		completion, err = readCleanupCompletion(ctx, tx, namespace, sessionName)
		return err
	})
	return completion, err
}

// HasSessionCleanupFenceForUID implements
// storagev1.SessionCleanupPersistenceStore: a Session UID with a pending or
// completed cleanup is fenced. Both are read from one snapshot, as a
// completion replaces the intent in one commit. Each lookup names a
// non-empty UID, which a cached plan needs to use the indexes of non-empty
// UIDs.
func (s *Store) HasSessionCleanupFenceForUID(ctx context.Context, sessionUID string) (bool, error) {
	sessionUID = strings.TrimSpace(sessionUID)
	if sessionUID == "" {
		return false, nil
	}
	var fenced bool
	err := s.read(ctx, "HasSessionCleanupFenceForUID", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT
				EXISTS (SELECT 1 FROM session_cleanup_completions WHERE session_uid = $1 AND session_uid <> '') OR
				EXISTS (SELECT 1 FROM session_cleanup_intents WHERE session_uid = $1 AND session_uid <> '')`,
			sessionUID).Scan(&fenced); err != nil {
			return fmt.Errorf("read the cleanup fence of session UID %q: %w", sessionUID, err)
		}
		return nil
	})
	return fenced, err
}

// GetSessionCleanupIdentity implements
// storagev1.SessionCleanupPersistenceStore: the Kubernetes Session UID bound
// to the transcript, or empty.
func (s *Store) GetSessionCleanupIdentity(ctx context.Context, namespace, sessionName string) (string, error) {
	var sessionUID string
	err := s.read(ctx, "GetSessionCleanupIdentity", func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT control_session_uid FROM sessions WHERE namespace = $1 AND name = $2`,
			namespace, sessionName).Scan(&sessionUID)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read the cleanup identity of session %s/%s: %w", namespace, sessionName, err)
		}
		return nil
	})
	return sessionUID, err
}

// BindSessionCleanupIdentity implements
// storagev1.SessionCleanupPersistenceStore: it binds a Kubernetes Session
// UID to the transcript once. Binding the same UID again is accepted;
// another UID, a pending cleanup or a completed one is refused.
func (s *Store) BindSessionCleanupIdentity(ctx context.Context, namespace, sessionName, sessionUID string) error {
	_, err := writeOperation(ctx, s, "BindSessionCleanupIdentity", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := requireUntrimmed(namespace, sessionName); err != nil {
				return noResult{}, err
			}
			uid := strings.TrimSpace(sessionUID)
			if err := validateControlIdentifiers(namedValue{fieldSessionNamespace, namespace},
				namedValue{fieldSessionName, sessionName}, namedValue{"session UID", uid}); err != nil {
				return noResult{}, err
			}
			guard, err := lockSession(ctx, tx, namespace, sessionName)
			if err != nil {
				return noResult{}, err
			}
			var completed bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_cleanup_completions
				WHERE namespace = $1 AND session_name = $2)`, namespace, sessionName).Scan(&completed); err != nil {
				return noResult{}, fmt.Errorf("read the cleanup completion of session %s/%s: %w", namespace, sessionName, err)
			}
			if (guard.controlSessionUID != "" && guard.controlSessionUID != uid) || guard.cleanupPending || completed {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s has a different cleanup identity or deletion fence",
					namespace, sessionName)
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions SET control_session_uid = $3 WHERE namespace = $1 AND name = $2`,
				namespace, sessionName, uid); err != nil {
				return noResult{}, fmt.Errorf("bind the cleanup identity of session %s/%s: %w", namespace, sessionName, err)
			}
			return noResult{}, nil
		})
	return err
}

// HasSessionCleanupIntent implements
// storagev1.SessionCleanupPersistenceStore.
func (s *Store) HasSessionCleanupIntent(ctx context.Context, namespace, sessionName string) (bool, error) {
	var pending bool
	err := s.read(ctx, "HasSessionCleanupIntent", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		pending, err = cleanupIntentExists(ctx, tx, strings.TrimSpace(namespace), strings.TrimSpace(sessionName))
		return err
	})
	return pending, err
}

// PrepareSessionCleanup implements storagev1.SessionCleanupPersistenceStore:
// it records the cleanup plan of a quiescent Session, judged at the plan's
// preparation time, and reclaims a transient Task lock expired then. The
// plan already recorded for the same operation is returned again; a
// cleanup that completed is not prepared again.
//
// Preparing locks the Session's row, as every write the plan refuses does,
// and updates it with the plan: a write that reached the row before the
// plan committed, and so did not see it, fails with a serialization failure
// and runs again.
func (s *Store) PrepareSessionCleanup(
	ctx context.Context, request storagev1.SessionCleanupIntent,
) (*storagev1.SessionCleanupIntent, error) {
	return writeOperation(ctx, s, "PrepareSessionCleanup", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (*storagev1.SessionCleanupIntent, error) {
			intent, err := normalizedCleanupIntent(request)
			if err != nil {
				return nil, err
			}
			guard, err := lockSession(ctx, tx, intent.Namespace, intent.SessionName)
			exists := err == nil
			if err != nil && !errors.Is(err, storagev1.ErrNotFound) {
				return nil, err
			}
			existing, err := readCleanupIntent(ctx, tx, intent.Namespace, intent.SessionName)
			if err == nil {
				if existing.Gateway != nil && intent.Gateway == nil {
					return nil, storagev1.ErrGatewayOwnedSession
				}
				if existing.OperationID != intent.OperationID || existing.OperationDigest != intent.OperationDigest {
					return nil, storagev1.ConflictErrorf("session cleanup intent for %s/%s belongs to a different operation",
						intent.Namespace, intent.SessionName)
				}
				return existing, nil
			}
			if !errors.Is(err, storagev1.ErrNotFound) {
				return nil, err
			}
			// A completed cleanup is final: preparing it again would let a
			// second completion repeat its effects. A name reused since keeps
			// no completion, as CreateSession and AcquireChatTurn remove it.
			if _, err := readCleanupCompletion(ctx, tx, intent.Namespace, intent.SessionName); err == nil {
				return nil, storagev1.ConflictErrorf("session %s/%s cleanup already completed", intent.Namespace, intent.SessionName)
			} else if !errors.Is(err, storagev1.ErrNotFound) {
				return nil, err
			}
			reclaimLock, err := checkCleanupEligibility(ctx, tx, intent, guard, exists)
			if err != nil {
				return nil, err
			}
			plan, err := json.Marshal(intent)
			if err != nil {
				return nil, fmt.Errorf("encode the cleanup intent of session %s/%s: %w", intent.Namespace, intent.SessionName, err)
			}
			preparedAt, err := encodeTime(intent.PreparedAt)
			if err != nil {
				return nil, err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO session_cleanup_intents
					(namespace, session_name, session_uid, operation_id, operation_digest, plan, created_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7)`,
				intent.Namespace, intent.SessionName, intent.SessionUID, intent.OperationID, intent.OperationDigest,
				plan, preparedAt); err != nil {
				return nil, fmt.Errorf("record the cleanup intent of session %s/%s: %w", intent.Namespace, intent.SessionName, err)
			}
			// The update is the plan's mark on the Session row, made even when
			// no expired lock is reclaimed: a write waiting for the row behind
			// it, even one that would change nothing, fails with a
			// serialization failure and runs again under the plan.
			if exists {
				if _, err := tx.Exec(ctx, `UPDATE sessions SET
						active_task = CASE WHEN $3 THEN '' ELSE active_task END,
						active_task_uid = CASE WHEN $3 THEN '' ELSE active_task_uid END,
						active_task_expires_at = CASE WHEN $3 THEN NULL ELSE active_task_expires_at END
					WHERE namespace = $1 AND name = $2`, intent.Namespace, intent.SessionName, reclaimLock); err != nil {
					return nil, fmt.Errorf("fence session %s/%s for cleanup: %w", intent.Namespace, intent.SessionName, err)
				}
			}
			return &intent, nil
		})
}

// CompleteSessionCleanup implements
// storagev1.SessionCleanupPersistenceStore: under the exact pending plan, it
// deletes the Session and its transcript, replaces the plan with a
// completion tombstone and advances the namespace's Task data cleanup
// generation, in one transaction. Completing an already completed cleanup
// with the same operation succeeds.
//
// It archives each of the Session's turns as a turn cleanup receipt with
// its settled terminal projection, then deletes the projections and the
// turns. The SQLite engine also deletes the Session's control record; the
// layer that adds that record adds that step. The eligibility check
// refuses a Session whose turns' projections have not settled. The
// Session's native state goes with it, and a name deleted with native
// state stays reserved, as DeleteSession leaves it. The Session's execution
// events leave its timeline, as DeleteSession detaches them.
func (s *Store) CompleteSessionCleanup(ctx context.Context, request storagev1.CompleteSessionCleanupRequest) error {
	_, err := writeOperation(ctx, s, "CompleteSessionCleanup", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			if err := requireUntrimmed(request.Namespace, request.SessionName); err != nil {
				return noResult{}, err
			}
			namespace, name := request.Namespace, request.SessionName
			operationID := strings.TrimSpace(request.OperationID)
			operationDigest := strings.TrimSpace(request.OperationDigest)
			if err := validateControlIdentifiers(namedValue{fieldSessionNamespace, namespace},
				namedValue{fieldSessionName, name}, namedValue{"session cleanup operation ID", operationID}); err != nil {
				return noResult{}, err
			}
			if err := storagev1.ValidateCanonicalDigest("session cleanup operation digest", operationDigest); err != nil {
				return noResult{}, err
			}
			guard, err := lockSession(ctx, tx, namespace, name)
			exists := err == nil
			if err != nil && !errors.Is(err, storagev1.ErrNotFound) {
				return noResult{}, err
			}
			intent, err := readCleanupIntent(ctx, tx, namespace, name)
			if errors.Is(err, storagev1.ErrNotFound) {
				return noResult{}, matchCleanupCompletion(ctx, tx, namespace, name, operationID, operationDigest)
			}
			if err != nil {
				return noResult{}, err
			}
			if intent.OperationID != operationID || intent.OperationDigest != operationDigest {
				return noResult{}, storagev1.ConflictErrorf("session cleanup completion does not match the durable intent")
			}
			if !exists && intent.SessionUID == "" {
				return noResult{}, storagev1.ErrNotFound
			}
			if _, err := checkCleanupEligibility(ctx, tx, *intent, guard, exists); err != nil {
				return noResult{}, err
			}
			if err := archiveCleanupTurns(ctx, tx, *intent); err != nil {
				return noResult{}, err
			}
			if err := deleteTurnProjections(ctx, tx, namespace, name); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM session_turns WHERE namespace = $1 AND session_name = $2`,
				namespace, name); err != nil {
				return noResult{}, fmt.Errorf("delete the turns of session %s/%s: %w", namespace, name, err)
			}
			if err := recordCleanupCompletion(ctx, tx, *intent, now); err != nil {
				return noResult{}, err
			}
			if err := advanceTaskDataCleanup(ctx, tx, namespace); err != nil {
				return noResult{}, err
			}
			if err := deleteNativeSession(ctx, tx, namespace, name); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM sessions WHERE namespace = $1 AND name = $2`, namespace, name); err != nil {
				return noResult{}, fmt.Errorf("delete session %s/%s: %w", namespace, name, err)
			}
			if err := detachSessionExecutionEvents(ctx, tx, namespace, name); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM session_cleanup_intents WHERE namespace = $1 AND session_name = $2`,
				namespace, name); err != nil {
				return noResult{}, fmt.Errorf("remove the cleanup intent of session %s/%s: %w", namespace, name, err)
			}
			return noResult{}, nil
		})
	return err
}

// matchCleanupCompletion answers a completion that finds no pending plan:
// success when the cleanup completed under the same operation, ErrConflict
// otherwise.
func matchCleanupCompletion(ctx context.Context, tx pgx.Tx, namespace, name, operationID, operationDigest string) error {
	completion, err := readCleanupCompletion(ctx, tx, namespace, name)
	switch {
	case err == nil && completion.OperationID == operationID && completion.OperationDigest == operationDigest:
		return nil
	case err == nil:
		return storagev1.ConflictErrorf("session cleanup completion belongs to a different operation")
	case errors.Is(err, storagev1.ErrNotFound):
		return storagev1.ConflictErrorf("session %s/%s has no durable cleanup intent or completion receipt", namespace, name)
	default:
		return err
	}
}

// recordCleanupCompletion records the tombstone of intent's cleanup. A
// tombstone of another operation for the Session, or of another Session for
// its UID, is a conflict. The UID lookup names a non-empty UID, which a
// cached plan needs to use the index of non-empty UIDs.
func recordCleanupCompletion(ctx context.Context, tx pgx.Tx, intent storagev1.SessionCleanupIntent, now time.Time) error {
	if intent.SessionUID != "" {
		var taken bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_cleanup_completions
			WHERE session_uid = $1 AND session_uid <> '' AND (namespace, session_name) <> ($2, $3))`,
			intent.SessionUID, intent.Namespace, intent.SessionName).Scan(&taken); err != nil {
			return fmt.Errorf("read the cleanup completion of session UID %q: %w", intent.SessionUID, err)
		}
		if taken {
			return storagev1.ConflictErrorf("session UID %q was deleted with another Session", intent.SessionUID)
		}
	}
	completedAt, err := encodeTime(now)
	if err != nil {
		return err
	}
	recorded, err := tx.Exec(ctx, `INSERT INTO session_cleanup_completions AS completion
			(namespace, session_name, session_uid, operation_id, operation_digest, completed_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (namespace, session_name) DO UPDATE SET completed_at = EXCLUDED.completed_at
		WHERE completion.session_uid = EXCLUDED.session_uid AND completion.operation_id = EXCLUDED.operation_id
			AND completion.operation_digest = EXCLUDED.operation_digest`,
		intent.Namespace, intent.SessionName, intent.SessionUID, intent.OperationID, intent.OperationDigest, completedAt)
	if err != nil {
		return fmt.Errorf("record the cleanup completion of session %s/%s: %w", intent.Namespace, intent.SessionName, err)
	}
	if recorded.RowsAffected() != 1 {
		return storagev1.ConflictErrorf("session cleanup completion belongs to a different operation")
	}
	return nil
}

// ListSessionCleanupTurns implements
// storagev1.SessionCleanupPersistenceStore: the finalized turns of a Session
// under its exact pending plan, without their user prompts or terminal
// content.
func (s *Store) ListSessionCleanupTurns(ctx context.Context, request storagev1.SessionCleanupIntent) ([]storagev1.SessionTurn, error) {
	intent, err := normalizedCleanupIntent(request)
	if err != nil {
		return nil, err
	}
	var turns []storagev1.SessionTurn
	err = s.read(ctx, "ListSessionCleanupTurns", func(ctx context.Context, tx pgx.Tx) error {
		current, err := readCleanupIntent(ctx, tx, intent.Namespace, intent.SessionName)
		if err != nil {
			return err
		}
		if current.SessionUID != intent.SessionUID || current.OperationID != intent.OperationID ||
			current.OperationDigest != intent.OperationDigest {
			return storagev1.ConflictErrorf("Session cleanup turn lookup does not match its durable intent")
		}
		listed, err := listCleanupTurns(ctx, tx, *current)
		turns = listed
		return err
	})
	if err != nil {
		return nil, err
	}
	return turns, nil
}

// GetSessionTurnCleanupReceipt implements
// storagev1.SessionTurnCleanupReceiptStore: the archived evidence of a turn
// of a Session whose cleanup completed, only while the Session is gone.
//
// No Session turn of the receipt, nor an outbox projection of that turn,
// may remain. The SQLite engine also requires that no Session control
// record remains for it; the layer that adds that record adds that
// condition.
func (s *Store) GetSessionTurnCleanupReceipt(
	ctx context.Context, namespace, sessionName, promptAttemptID string,
) (*storagev1.SessionTurnCleanupReceipt, error) {
	if err := validateControlIdentifiers(namedValue{fieldSessionNamespace, namespace}, namedValue{fieldSessionName, sessionName},
		namedValue{"prompt attempt ID", promptAttemptID}); err != nil {
		return nil, err
	}
	var encoded []byte
	var digest, turnID, sessionUID, operationID, operationDigest string
	err := s.read(ctx, "GetSessionTurnCleanupReceipt", func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT receipt.receipt, receipt.receipt_digest, receipt.session_uid, receipt.turn_id,
				completion.operation_id, completion.operation_digest
			FROM session_turn_cleanup_receipts AS receipt
			JOIN session_cleanup_completions AS completion
				ON completion.namespace = receipt.namespace AND completion.session_name = receipt.session_name
				AND completion.session_uid = receipt.session_uid
			WHERE receipt.namespace = $1 AND receipt.session_name = $2 AND receipt.prompt_attempt_id = $3
				AND NOT EXISTS (SELECT 1 FROM sessions WHERE namespace = $1 AND name = $2)
				AND NOT EXISTS (SELECT 1 FROM session_turns WHERE id = receipt.turn_id)
				AND NOT EXISTS (SELECT 1 FROM outbox_projections
					WHERE aggregate_kind = $4 AND aggregate_id = receipt.turn_id)
				AND NOT EXISTS (SELECT 1 FROM session_cleanup_intents WHERE namespace = $1 AND session_name = $2)`,
			namespace, sessionName, promptAttemptID, sessionTurnAggregateKind).
			Scan(&encoded, &digest, &sessionUID, &turnID, &operationID, &operationDigest)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read Session turn cleanup receipt: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if storagev1.CanonicalBytesDigest(encoded) != digest {
		return nil, storagev1.ConflictErrorf("Session turn cleanup receipt digest does not match its content")
	}
	var receipt storagev1.SessionTurnCleanupReceipt
	if err := json.Unmarshal(encoded, &receipt); err != nil {
		return nil, storagev1.ConflictErrorf("Session turn cleanup receipt is malformed")
	}
	if receipt.Key.SessionUID != sessionUID || receipt.OperationID != operationID || receipt.OperationDigest != operationDigest ||
		receipt.PromptAttemptID != promptAttemptID {
		return nil, storagev1.ConflictErrorf("Session turn cleanup receipt does not match its completed deletion")
	}
	if err := receipt.Validate(namespace, sessionName, turnID); err != nil {
		return nil, err
	}
	return &receipt, nil
}
