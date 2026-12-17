package pgstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// Session turns record one use of a Session's mutation lease, from the open
// turn Orka creates to its finalization, which appends the turn's terminal
// transcript messages with the IDs Orka assigned. Orka validates the
// Kubernetes-owned Session controls before it calls these methods; the
// adapter stores only the turns.

const (
	sessionTurnAggregateKind     = "SessionTurn"
	sessionTurnRoleAssistant     = "assistant"
	sessionTurnRoleOutcomeMarker = "system"
	// maxControlTextBytes bounds a turn's user prompt and terminal content,
	// as the SQLite engine bounds them.
	maxControlTextBytes = 4 << 20
)

// validateControlText refuses text over maxControlTextBytes or not UTF-8.
func validateControlText(field, value string) error {
	if len(value) > maxControlTextBytes {
		return storagev1.ValidationErrorf("%s exceeds %d bytes", field, maxControlTextBytes)
	}
	if !utf8.ValidString(value) {
		return storagev1.ValidationErrorf("%s must be valid UTF-8", field)
	}
	return nil
}

// controlTime returns value in UTC, or now, the database clock, when it is
// zero.
func controlTime(value, now time.Time) time.Time {
	if value.IsZero() {
		return now.UTC()
	}
	return value.UTC()
}

const sessionTurnColumns = `id, session_uid, lease_generation, task_uid, attempt, prompt_id, prompt_attempt_id,
	request_digest, user_prompt, state, terminal_kind, terminal_content, finalization_digest, publication_id,
	publication_receipt, projection_id, projection_kind, projection_digest, projection_available_at,
	controller_epoch_name, controller_epoch, version, created_at, finalized_at, updated_at,
	(SELECT capture_digest FROM native_session_finalizations WHERE turn_id = session_turns.id)`

// readSessionTurn returns the turn id, or ErrNotFound.
func readSessionTurn(ctx context.Context, tx pgx.Tx, id string) (storagev1.SessionTurn, error) {
	var turn storagev1.SessionTurn
	var receipt []byte
	var createdAt, updatedAt string
	var finalizedAt, projectionAvailableAt, nativeDigest *string
	err := tx.QueryRow(ctx, `SELECT `+sessionTurnColumns+` FROM session_turns WHERE id = $1`, id).Scan(
		&turn.ID, &turn.Key.SessionUID, &turn.Key.LeaseGeneration, &turn.Key.TaskUID, &turn.Key.Attempt,
		&turn.Key.PromptID, &turn.PromptAttemptID, &turn.RequestDigest, &turn.UserPrompt, &turn.State,
		&turn.TerminalKind, &turn.TerminalContent, &turn.FinalizationDigest, &turn.PublicationID, &receipt,
		&turn.ProjectionID, &turn.ProjectionKind, &turn.ProjectionDigest, &projectionAvailableAt,
		&turn.ControllerEpochName, &turn.ControllerEpoch, &turn.Version, &createdAt, &finalizedAt, &updatedAt,
		&nativeDigest)
	if errors.Is(err, pgx.ErrNoRows) {
		return storagev1.SessionTurn{}, storagev1.ErrNotFound
	}
	if err != nil {
		return storagev1.SessionTurn{}, fmt.Errorf("read session turn %q: %w", id, err)
	}
	if receipt != nil {
		turn.PublicationReceipt = &storagev1.PublicationReceipt{}
		if err := json.Unmarshal(receipt, turn.PublicationReceipt); err != nil {
			return storagev1.SessionTurn{}, fmt.Errorf("decode the publication receipt of session turn %q: %w", id, err)
		}
	}
	if turn.CreatedAt, err = decodeTime(createdAt); err != nil {
		return storagev1.SessionTurn{}, err
	}
	if turn.UpdatedAt, err = decodeTime(updatedAt); err != nil {
		return storagev1.SessionTurn{}, err
	}
	if turn.FinalizedAt, err = decodeOptionalTime(finalizedAt); err != nil {
		return storagev1.SessionTurn{}, err
	}
	if projectionAvailableAt != nil {
		if turn.ProjectionAvailableAt, err = decodeTime(*projectionAvailableAt); err != nil {
			return storagev1.SessionTurn{}, err
		}
	}
	if nativeDigest != nil {
		turn.NativeSessionDigest = *nativeDigest
	}
	return turn, nil
}

// requireSessionTurnBinding requires turn to belong to the named Session.
func requireSessionTurnBinding(turn storagev1.SessionTurn, binding sessionTurnBinding, namespace, name string) error {
	if binding.namespace != namespace || binding.name != name {
		return storagev1.ConflictErrorf("session turn %q is bound to %s/%s, not %s/%s",
			turn.ID, binding.namespace, binding.name, namespace, name)
	}
	return nil
}

// sessionTurnBinding is the Session a turn belongs to.
type sessionTurnBinding struct {
	namespace string
	name      string
}

func readSessionTurnBinding(ctx context.Context, tx pgx.Tx, id string) (sessionTurnBinding, error) {
	var binding sessionTurnBinding
	err := tx.QueryRow(ctx, `SELECT namespace, session_name FROM session_turns WHERE id = $1`, id).
		Scan(&binding.namespace, &binding.name)
	if errors.Is(err, pgx.ErrNoRows) {
		return sessionTurnBinding{}, storagev1.ErrNotFound
	}
	if err != nil {
		return sessionTurnBinding{}, fmt.Errorf("read the session of turn %q: %w", id, err)
	}
	return binding, nil
}

// requireSessionUIDBinding requires that turns of sessionUID belong only to
// the named Session.
func requireSessionUIDBinding(ctx context.Context, tx pgx.Tx, sessionUID, namespace, name string) error {
	var binding sessionTurnBinding
	err := tx.QueryRow(ctx, `SELECT namespace, session_name FROM session_turns WHERE session_uid = $1 LIMIT 1`,
		sessionUID).Scan(&binding.namespace, &binding.name)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the turns of session UID %q: %w", sessionUID, err)
	}
	if binding.namespace != namespace || binding.name != name {
		return storagev1.ConflictErrorf("session UID %q is already bound to %s/%s", sessionUID, binding.namespace, binding.name)
	}
	return nil
}

// normalizeSessionTurnForCreate validates a new open turn, as Orka's
// NormalizeSessionTurnForCreate does, with now, the database clock, for a
// missing creation time.
func normalizeSessionTurnForCreate(
	turn storagev1.SessionTurn, fence storagev1.ControllerEpochFence, now time.Time,
) (storagev1.SessionTurn, error) {
	turn.Key.SessionUID = strings.TrimSpace(turn.Key.SessionUID)
	turn.Key.TaskUID = strings.TrimSpace(turn.Key.TaskUID)
	turn.Key.PromptID = strings.TrimSpace(turn.Key.PromptID)
	canonicalID, err := turn.Key.CanonicalID()
	if err != nil {
		return storagev1.SessionTurn{}, err
	}
	turn.ID = strings.TrimSpace(turn.ID)
	if turn.ID == "" {
		turn.ID = canonicalID
	}
	if turn.ID != canonicalID {
		return storagev1.SessionTurn{}, storagev1.ValidationErrorf("session turn ID must equal canonical ID %q", canonicalID)
	}
	turn.PromptAttemptID = strings.TrimSpace(turn.PromptAttemptID)
	if err := storagev1.ValidateControlIdentifier("prompt attempt ID", turn.PromptAttemptID); err != nil {
		return storagev1.SessionTurn{}, err
	}
	if err := storagev1.ValidateCanonicalDigest("session turn request digest", turn.RequestDigest); err != nil {
		return storagev1.SessionTurn{}, err
	}
	if strings.TrimSpace(turn.UserPrompt) == "" {
		return storagev1.SessionTurn{}, storagev1.ValidationErrorf("session turn user prompt is required")
	}
	if err := validateControlText("session turn user prompt", turn.UserPrompt); err != nil {
		return storagev1.SessionTurn{}, err
	}
	if turn.State == "" {
		turn.State = storagev1.SessionTurnOpen
	}
	if turn.State != storagev1.SessionTurnOpen || turn.TerminalKind != "" || turn.TerminalContent != "" ||
		turn.FinalizationDigest != "" || turn.NativeSessionDigest != "" || turn.PublicationID != "" ||
		turn.PublicationReceipt != nil || turn.FinalizedAt != nil || turn.ProjectionID != "" ||
		turn.ProjectionKind != "" || turn.ProjectionDigest != "" || !turn.ProjectionAvailableAt.IsZero() {
		return storagev1.SessionTurn{}, storagev1.ValidationErrorf("new session turn must be open and must not contain finalization data")
	}
	fence, err = storagev1.NormalizeEpochFence(fence)
	if err != nil {
		return storagev1.SessionTurn{}, err
	}
	if turn.Version != 0 && turn.Version != 1 {
		return storagev1.SessionTurn{}, storagev1.ValidationErrorf("new session turn version must be zero or one")
	}
	turn.CreatedAt = controlTime(turn.CreatedAt, now)
	turn.UpdatedAt = controlTime(turn.UpdatedAt, turn.CreatedAt)
	turn.ControllerEpochName = fence.Name
	turn.ControllerEpoch = fence.Epoch
	turn.Version = 1
	return turn, nil
}

func sameSessionTurnCreation(a, b storagev1.SessionTurn) bool {
	return a.ID == b.ID && a.Key == b.Key && a.PromptAttemptID == b.PromptAttemptID &&
		a.RequestDigest == b.RequestDigest && a.UserPrompt == b.UserPrompt
}

// CreateSessionTurnRecord implements storagev1.SessionTurnRecordStore. A
// repeated create with the same immutable input returns the stored turn. The
// turn is created while its Session's row is locked, so it is ordered with
// the Session's deletion.
func (s *Store) CreateSessionTurnRecord(
	ctx context.Context, request storagev1.CreateSessionTurnRecordRequest,
) (*storagev1.SessionTurn, error) {
	return writeOperation(ctx, s, "CreateSessionTurnRecord", &request.Fence,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (*storagev1.SessionTurn, error) {
			namespace, name := strings.TrimSpace(request.Namespace), strings.TrimSpace(request.SessionName)
			if err := storagev1.ValidateControlIdentifier("session namespace", namespace); err != nil {
				return nil, err
			}
			if err := storagev1.ValidateControlIdentifier("session name", name); err != nil {
				return nil, err
			}
			turn, err := normalizeSessionTurnForCreate(request.Turn, request.Fence, now)
			if err != nil {
				return nil, err
			}
			existing, err := readSessionTurn(ctx, tx, turn.ID)
			switch {
			case err == nil:
				if !sameSessionTurnCreation(existing, turn) {
					return nil, storagev1.ConflictErrorf("session turn %q was reused with different prompt input or request digest", turn.ID)
				}
				binding, err := readSessionTurnBinding(ctx, tx, turn.ID)
				if err != nil {
					return nil, err
				}
				if err := requireSessionTurnBinding(existing, binding, namespace, name); err != nil {
					return nil, err
				}
				return &existing, nil
			case !errors.Is(err, storagev1.ErrNotFound):
				return nil, err
			}
			guard, err := lockSession(ctx, tx, namespace, name)
			if err != nil {
				return nil, err
			}
			// A turn created behind a cleanup plan would leave it unable to
			// complete, and the plan refuses the Session's deletion.
			if guard.cleanupPending {
				return nil, storagev1.ConflictErrorf("session %s/%s is being deleted", namespace, name)
			}
			if err := requireSessionUIDBinding(ctx, tx, turn.Key.SessionUID, namespace, name); err != nil {
				return nil, err
			}
			createdAt, err := encodeTime(turn.CreatedAt)
			if err != nil {
				return nil, err
			}
			updatedAt, err := encodeTime(turn.UpdatedAt)
			if err != nil {
				return nil, err
			}
			inserted, err := tx.Exec(ctx, `INSERT INTO session_turns (id, namespace, session_name, session_uid,
					lease_generation, task_uid, attempt, prompt_id, prompt_attempt_id, request_digest, user_prompt, state,
					controller_epoch_name, controller_epoch, version, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, 1, $15, $16)
				ON CONFLICT DO NOTHING`,
				turn.ID, namespace, name, turn.Key.SessionUID, turn.Key.LeaseGeneration, turn.Key.TaskUID,
				turn.Key.Attempt, turn.Key.PromptID, turn.PromptAttemptID, turn.RequestDigest, turn.UserPrompt,
				string(storagev1.SessionTurnOpen), turn.ControllerEpochName, turn.ControllerEpoch, createdAt, updatedAt)
			if err != nil {
				return nil, fmt.Errorf("create session turn %q: %w", turn.ID, err)
			}
			if inserted.RowsAffected() != 1 {
				return nil, storagev1.ConflictErrorf("session turn %q was created concurrently", turn.ID)
			}
			return &turn, nil
		})
}

// GetSessionTurn implements storagev1.SessionTurnRecordStore.
func (s *Store) GetSessionTurn(ctx context.Context, id string) (*storagev1.SessionTurn, error) {
	id = strings.TrimSpace(id)
	if err := storagev1.ValidateControlIdentifier("session turn ID", id); err != nil {
		return nil, err
	}
	var turn *storagev1.SessionTurn
	err := s.read(ctx, "GetSessionTurn", func(ctx context.Context, tx pgx.Tx) error {
		read, err := readSessionTurn(ctx, tx, id)
		if err != nil {
			return err
		}
		turn = &read
		return nil
	})
	if err != nil {
		return nil, err
	}
	return turn, nil
}

// ReadSessionTurnFinalizationBasis implements
// storagev1.SessionTurnRecordStore: the turn, the Session's transcript
// boundary and its stored native record, from one snapshot.
func (s *Store) ReadSessionTurnFinalizationBasis(
	ctx context.Context, turnID, namespace, name string,
) (*storagev1.SessionTurnFinalizationBasis, error) {
	turnID, namespace, name = strings.TrimSpace(turnID), strings.TrimSpace(namespace), strings.TrimSpace(name)
	var basis *storagev1.SessionTurnFinalizationBasis
	err := s.read(ctx, "ReadSessionTurnFinalizationBasis", func(ctx context.Context, tx pgx.Tx) error {
		turn, err := readSessionTurn(ctx, tx, turnID)
		if err != nil {
			return err
		}
		read := &storagev1.SessionTurnFinalizationBasis{Turn: turn}
		if read.MessageCount, read.LastMessageID, err = transcriptBoundary(ctx, tx, namespace, name); err != nil {
			return err
		}
		read.NativeSession, err = readSealedNativeSession(ctx, tx, namespace, name)
		if errors.Is(err, storagev1.ErrNotFound) {
			read.NativeSession, err = nil, nil
		}
		if err != nil {
			return err
		}
		basis = read
		return nil
	})
	if err != nil {
		return nil, err
	}
	return basis, nil
}

// transcriptBoundary returns the Session's message count and the ID of its
// last message.
func transcriptBoundary(ctx context.Context, tx pgx.Tx, namespace, name string) (int, string, error) {
	var count int64
	err := tx.QueryRow(ctx, `SELECT message_count FROM sessions WHERE namespace = $1 AND name = $2`,
		namespace, name).Scan(&count)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, "", storagev1.ErrNotFound
	}
	if err != nil {
		return 0, "", fmt.Errorf("read session %s/%s: %w", namespace, name, err)
	}
	lastID, err := lastSessionMessageID(ctx, tx, namespace, name, count)
	if err != nil {
		return 0, "", err
	}
	return int(count), lastID, nil
}

// normalizeSealedFinalization validates a finalization as the SQLite engine
// does, with now, the database clock, for a missing finalization time. It
// returns the terminal projection normalized for enqueueing, created at the
// finalization time.
//
//nolint:gocyclo // One validation step per field of the request, in the SQLite engine's order.
func normalizeSealedFinalization(
	request storagev1.SealedSessionTurnFinalization, now time.Time,
) (storagev1.SealedSessionTurnFinalization, storagev1.OutboxProjection, error) {
	fail := func(err error) (storagev1.SealedSessionTurnFinalization, storagev1.OutboxProjection, error) {
		return storagev1.SealedSessionTurnFinalization{}, storagev1.OutboxProjection{}, err
	}
	if err := request.Key.Validate(); err != nil {
		return fail(err)
	}
	request.Namespace = strings.TrimSpace(request.Namespace)
	request.SessionName = strings.TrimSpace(request.SessionName)
	if err := storagev1.ValidateControlIdentifier("session namespace", request.Namespace); err != nil {
		return fail(err)
	}
	if err := storagev1.ValidateControlIdentifier("session name", request.SessionName); err != nil {
		return fail(err)
	}
	fence, err := storagev1.NormalizeEpochFence(request.Fence)
	if err != nil {
		return fail(err)
	}
	request.Fence = fence
	if request.ExpectedTurnVersion < 1 {
		return fail(storagev1.ValidationErrorf("expected turn version must be at least 1"))
	}
	if err := storagev1.ValidateCanonicalDigest("session turn finalization digest", request.FinalizationDigest); err != nil {
		return fail(err)
	}
	switch request.TerminalKind {
	case storagev1.SessionTurnAssistantResult:
	case storagev1.SessionTurnOutcomeMarker:
		if strings.TrimSpace(request.TerminalContent) == "" {
			return fail(storagev1.ValidationErrorf("outcome-marker finalization requires explicit marker content"))
		}
	default:
		return fail(storagev1.ValidationErrorf("unsupported session turn terminal kind %q", request.TerminalKind))
	}
	if request.SkipTranscriptAppend && request.SkipUserPromptAppend {
		return fail(storagev1.ValidationErrorf("session turn cannot combine full transcript suppression with user-prompt-only suppression"))
	}
	if err := validateSealedNativeFinalization(request); err != nil {
		return fail(err)
	}
	if err := validateFinalizationMessageIDs(request); err != nil {
		return fail(err)
	}
	if request.InputTokens < 0 || request.OutputTokens < 0 ||
		request.InputTokens > storagev1.MaxUsageTokenCount || request.OutputTokens > storagev1.MaxUsageTokenCount {
		return fail(storagev1.ValidationErrorf("session turn token usage is out of range"))
	}
	if err := validateControlText("session turn terminal content", request.TerminalContent); err != nil {
		return fail(err)
	}
	request.PublicationID = strings.TrimSpace(request.PublicationID)
	if request.PublicationID != "" {
		if err := storagev1.ValidateControlIdentifier("publication ID", request.PublicationID); err != nil {
			return fail(err)
		}
		if request.PublicationReceipt == nil || request.PublicationReceipt.PublicationID != request.PublicationID {
			return fail(storagev1.ValidationErrorf("publication finalization requires the matching receipt snapshot"))
		}
	} else if request.PublicationReceipt != nil {
		return fail(storagev1.ValidationErrorf("publication receipt requires a publication ID"))
	}
	request.FinalizedAt = controlTime(request.FinalizedAt, now)
	projection, err := normalizeOutboxProjection(request.Projection, request.Fence, request.FinalizedAt)
	if err != nil {
		return fail(err)
	}
	turnID, err := request.Key.CanonicalID()
	if err != nil {
		return fail(err)
	}
	if projection.AggregateKind != sessionTurnAggregateKind || projection.AggregateID != turnID {
		return fail(storagev1.ValidationErrorf("finalization projection must target SessionTurn aggregate %q", turnID))
	}
	return request, projection, nil
}

// validateFinalizationMessageIDs requires an ID for each message a
// finalization appends and none for a message it leaves out.
func validateFinalizationMessageIDs(request storagev1.SealedSessionTurnFinalization) error {
	if request.SkipTranscriptAppend {
		if request.UserMessageID != "" || request.TerminalMessageID != "" {
			return storagev1.ValidationErrorf("a finalization that leaves the transcript unchanged must not carry message IDs")
		}
		return nil
	}
	if err := storagev1.ValidateControlIdentifier("terminal message ID", request.TerminalMessageID); err != nil {
		return err
	}
	if request.TerminalMessageID == reservedSoulAnchorID || request.UserMessageID == reservedSoulAnchorID {
		return storagev1.ValidationErrorf("Session identity anchors are reserved for retention maintenance")
	}
	if request.SkipUserPromptAppend {
		if request.UserMessageID != "" {
			return storagev1.ValidationErrorf("a finalization that skips the user prompt must not carry its message ID")
		}
		return nil
	}
	if err := storagev1.ValidateControlIdentifier("user message ID", request.UserMessageID); err != nil {
		return err
	}
	if request.UserMessageID == request.TerminalMessageID {
		return storagev1.ValidationErrorf("finalization message IDs must differ")
	}
	return nil
}

// validateSealedNativeFinalization admits sealed native state on exactly two
// terminal shapes: a fresh capture committed with an assistant result, or
// the Session's stored checkpoint carried across an outcome marker.
func validateSealedNativeFinalization(request storagev1.SealedSessionTurnFinalization) error {
	native := request.NativeSession
	if native == nil {
		return nil
	}
	if err := storagev1.ValidateCanonicalDigest("native capture digest", request.NativeSessionDigest); err != nil {
		return err
	}
	if request.SkipTranscriptAppend {
		return storagev1.ValidationErrorf("native state cannot bind to a finalization that leaves the transcript unchanged")
	}
	if native.Carried && request.TerminalKind != storagev1.SessionTurnOutcomeMarker {
		return storagev1.ValidationErrorf("carried native checkpoint requires an outcome-marker finalization")
	}
	if !native.Carried && request.TerminalKind != storagev1.SessionTurnAssistantResult {
		return storagev1.ValidationErrorf("native capture requires canonical assistant-result finalization")
	}
	if native.Carried {
		if err := storagev1.ValidateCanonicalDigest("carried native record digest", native.ExpectedRecordDigest); err != nil {
			return err
		}
	}
	// A message stored before transcript messages carried IDs has none, so
	// a nonempty transcript may end without a last message ID.
	if native.ExpectedMessageCount < 0 || (native.ExpectedMessageCount == 0 && native.ExpectedLastMessageID != "") {
		return storagev1.ValidationErrorf("expected transcript boundary is incomplete")
	}
	return native.Record.Validate()
}

// finalizationMatches reports whether a finalized turn records the
// finalization request, so a repeated request returns it.
func finalizationMatches(
	turn storagev1.SessionTurn, request storagev1.SealedSessionTurnFinalization, projection storagev1.OutboxProjection,
) bool {
	return turn.FinalizationDigest == request.FinalizationDigest && turn.TerminalKind == request.TerminalKind &&
		turn.NativeSessionDigest == request.NativeSessionDigest && turn.TerminalContent == request.TerminalContent &&
		turn.PublicationID == request.PublicationID && samePublicationReceipt(turn.PublicationReceipt, request.PublicationReceipt) &&
		turn.ProjectionID == projection.ID && turn.ProjectionKind == projection.ProjectionKind &&
		turn.ProjectionDigest == projection.PayloadDigest && turn.ProjectionAvailableAt.Equal(projection.InitialAvailableAt)
}

// samePublicationReceipt compares receipts as they are stored, as JSON: a
// receipt read back has no monotonic clock reading, and its times are in
// the location their JSON names.
func samePublicationReceipt(stored, requested *storagev1.PublicationReceipt) bool {
	a, errA := json.Marshal(stored)
	b, errB := json.Marshal(requested)
	return errA == nil && errB == nil && bytes.Equal(a, b)
}

// CommitSealedSessionTurnFinalization implements
// storagev1.SessionTurnRecordStore. In one transaction, holding the
// Session's row, it appends the turn's transcript messages with Orka's IDs,
// adds the turn's token usage, releases the turn's Task lock, commits the
// optional sealed native state at the boundary it covers and finalizes the
// turn. A repeated finalization with the same terminal data returns the
// finalized turn.
func (s *Store) CommitSealedSessionTurnFinalization(
	ctx context.Context, finalization storagev1.SealedSessionTurnFinalization,
) (*storagev1.SessionTurn, error) {
	return writeOperation(ctx, s, "CommitSealedSessionTurnFinalization", &finalization.Fence,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (*storagev1.SessionTurn, error) {
			request, projection, err := normalizeSealedFinalization(finalization, now)
			if err != nil {
				return nil, err
			}
			turnID, err := request.Key.CanonicalID()
			if err != nil {
				return nil, err
			}
			turn, err := readSessionTurn(ctx, tx, turnID)
			if err != nil {
				return nil, err
			}
			binding, err := readSessionTurnBinding(ctx, tx, turnID)
			if err != nil {
				return nil, err
			}
			if err := requireSessionTurnBinding(turn, binding, request.Namespace, request.SessionName); err != nil {
				return nil, err
			}
			if turn.State == storagev1.SessionTurnFinalized {
				// A repeat that leaves both times to the database clock
				// gets a later clock reading; the stored ones stand.
				if finalization.FinalizedAt.IsZero() && finalization.Projection.AvailableAt.IsZero() {
					projection.InitialAvailableAt = turn.ProjectionAvailableAt
				}
				if finalizationMatches(turn, request, projection) {
					if err := restoreTurnProjection(ctx, tx, turn, projection); err != nil {
						return nil, err
					}
					return &turn, nil
				}
				return nil, storagev1.ConflictErrorf("session turn %q was finalized with different terminal data, receipt, or digest", turn.ID)
			}
			if request.NativeSessionDigest != "" && request.NativeSession == nil {
				return nil, storagev1.ValidationErrorf("session turn %q native state is required to finalize it", turn.ID)
			}
			if turn.Key != request.Key {
				return nil, storagev1.ConflictErrorf("session turn %q key does not match finalization request", turn.ID)
			}
			if turn.Version != request.ExpectedTurnVersion {
				return nil, storagev1.ConflictErrorf("session turn %q is version %d, expected %d",
					turn.ID, turn.Version, request.ExpectedTurnVersion)
			}
			guard, err := lockSession(ctx, tx, request.Namespace, request.SessionName)
			if err != nil {
				return nil, err
			}
			if native := request.NativeSession; native != nil {
				lastID, err := lastSessionMessageID(ctx, tx, request.Namespace, request.SessionName, guard.messageCount)
				if err != nil {
					return nil, err
				}
				if int(guard.messageCount) != native.ExpectedMessageCount || lastID != native.ExpectedLastMessageID {
					return nil, storagev1.ConflictErrorf("session %s/%s transcript changed after its native state was sealed",
						request.Namespace, request.SessionName)
				}
			}
			appended := 0
			if !request.SkipTranscriptAppend {
				if appended, err = appendTurnTranscript(ctx, tx, request, turn.UserPrompt); err != nil {
					return nil, err
				}
			}
			if err := finalizeSessionTranscript(ctx, tx, request, appended); err != nil {
				return nil, err
			}
			if err := commitSealedNativeFinalization(ctx, tx, turn.ID, request); err != nil {
				return nil, err
			}
			if err := finalizeTurnRecord(ctx, tx, turn.ID, request, projection); err != nil {
				return nil, err
			}
			// The projection waits, unclaimable, for the controller to
			// activate it once the finalization is published.
			deferred := projection
			deferred.AvailableAt = deferredSessionTurnProjectionTime
			if _, err := enqueueOutboxProjection(ctx, tx, deferred, true); err != nil {
				return nil, err
			}
			turn.State = storagev1.SessionTurnFinalized
			turn.TerminalKind = request.TerminalKind
			turn.TerminalContent = request.TerminalContent
			turn.FinalizationDigest = request.FinalizationDigest
			turn.NativeSessionDigest = request.NativeSessionDigest
			turn.PublicationID = request.PublicationID
			if request.PublicationReceipt != nil {
				receipt := *request.PublicationReceipt
				turn.PublicationReceipt = &receipt
			}
			turn.ProjectionID = projection.ID
			turn.ProjectionKind = projection.ProjectionKind
			turn.ProjectionDigest = projection.PayloadDigest
			turn.ProjectionAvailableAt = projection.InitialAvailableAt
			turn.ControllerEpochName = request.Fence.Name
			turn.ControllerEpoch = request.Fence.Epoch
			turn.Version++
			finalizedAt := request.FinalizedAt
			turn.FinalizedAt = &finalizedAt
			turn.UpdatedAt = request.FinalizedAt
			return &turn, nil
		})
}

// appendTurnTranscript appends the user prompt, unless the request skips
// it, and the terminal message, with the IDs Orka assigned. A message ID or
// order already in the transcript is ErrConflict. The caller holds the
// Session's row.
func appendTurnTranscript(
	ctx context.Context, tx pgx.Tx, request storagev1.SealedSessionTurnFinalization, userPrompt string,
) (int, error) {
	createdAt, err := encodeTime(request.FinalizedAt)
	if err != nil {
		return 0, err
	}
	terminalRole := sessionTurnRoleAssistant
	if request.TerminalKind == storagev1.SessionTurnOutcomeMarker {
		terminalRole = sessionTurnRoleOutcomeMarker
	}
	type message struct{ id, role, content string }
	messages := []message{{request.TerminalMessageID, terminalRole, request.TerminalContent}}
	if request.UserMessageID != "" {
		messages = []message{{request.UserMessageID, "user", userPrompt}, messages[0]}
	}
	// Both messages go in one round trip, each as its own statement, so the
	// second takes its order after the first.
	batch := &pgx.Batch{}
	for _, msg := range messages {
		batch.Queue(`INSERT INTO session_messages (namespace, session_name, message_id, sort_order,
				role, content, metadata_json, created_at)
			SELECT $1, $2, $3, COALESCE(max(sort_order), 0) + 2, $4, $5, '{}', $6
			FROM session_messages WHERE namespace = $1 AND session_name = $2
			ON CONFLICT DO NOTHING`,
			request.Namespace, request.SessionName, msg.id, msg.role, msg.content, createdAt)
	}
	results := tx.SendBatch(ctx, batch)
	for _, msg := range messages {
		inserted, err := results.Exec()
		if err != nil {
			_ = results.Close()
			return 0, fmt.Errorf("append to session %s/%s: %w", request.Namespace, request.SessionName, err)
		}
		if inserted.RowsAffected() != 1 {
			_ = results.Close()
			return 0, storagev1.ConflictErrorf("session %s/%s already has transcript message %q",
				request.Namespace, request.SessionName, msg.id)
		}
	}
	if err := results.Close(); err != nil {
		return 0, fmt.Errorf("append to session %s/%s: %w", request.Namespace, request.SessionName, err)
	}
	return len(messages), nil
}

// finalizeSessionTranscript counts the appended messages and the turn's
// token usage once, and releases the Task lock only for the turn's Task UID.
// A gateway Session's lock is released by the gateway projection instead.
func finalizeSessionTranscript(ctx context.Context, tx pgx.Tx, request storagev1.SealedSessionTurnFinalization, appended int) error {
	updatedAt, err := encodeTime(request.FinalizedAt)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE sessions SET message_count = message_count + $3, input_tokens = input_tokens + $4,
			output_tokens = output_tokens + $5, updated_at = $6
		WHERE namespace = $1 AND name = $2`, request.Namespace, request.SessionName, appended,
		request.InputTokens, request.OutputTokens, updatedAt); err != nil {
		return fmt.Errorf("finalize the transcript of session %s/%s: %w", request.Namespace, request.SessionName, err)
	}
	taskUID := request.Key.TaskUID
	if _, err := tx.Exec(ctx, `UPDATE sessions SET active_task = '', active_task_uid = '', active_task_expires_at = NULL
		WHERE namespace = $1 AND name = $2 AND session_type <> $3
			AND (active_task_uid = $4 OR (active_task_uid = '' AND active_task = $4))`,
		request.Namespace, request.SessionName, storagev1.SessionTypeGateway, taskUID); err != nil {
		return fmt.Errorf("release the lock of session %s/%s: %w", request.Namespace, request.SessionName, err)
	}
	return nil
}

// restoreTurnProjection enqueues again, deferred, the terminal projection of
// a finalized turn that has none: a turn finalized before this adapter
// stored outbox projections. The projection is created at the turn's
// finalization, with the availability the turn recorded. A projection
// already stored under its ID is left as it is if it is the turn's, and is
// ErrConflict otherwise.
func restoreTurnProjection(
	ctx context.Context, tx pgx.Tx, turn storagev1.SessionTurn, projection storagev1.OutboxProjection,
) error {
	if turn.FinalizedAt == nil {
		return nil
	}
	projection.CreatedAt = *turn.FinalizedAt
	projection.UpdatedAt = *turn.FinalizedAt
	projection.InitialAvailableAt = turn.ProjectionAvailableAt
	projection.AvailableAt = deferredSessionTurnProjectionTime
	_, err := enqueueOutboxProjection(ctx, tx, projection, true)
	return err
}

// finalizeTurnRecord moves the open turn at the expected version to
// Finalized.
func finalizeTurnRecord(
	ctx context.Context, tx pgx.Tx, turnID string, request storagev1.SealedSessionTurnFinalization,
	projection storagev1.OutboxProjection,
) error {
	var receipt []byte
	if request.PublicationReceipt != nil {
		encoded, err := json.Marshal(request.PublicationReceipt)
		if err != nil {
			return fmt.Errorf("encode the publication receipt of session turn %q: %w", turnID, err)
		}
		receipt = encoded
	}
	finalizedAt, err := encodeTime(request.FinalizedAt)
	if err != nil {
		return err
	}
	availableAt, err := encodeTime(projection.InitialAvailableAt)
	if err != nil {
		return err
	}
	updated, err := tx.Exec(ctx, `UPDATE session_turns
		SET state = $3, terminal_kind = $4, terminal_content = $5, finalization_digest = $6, publication_id = $7,
			publication_receipt = $8, projection_id = $9, projection_kind = $10, projection_digest = $11,
			projection_available_at = $12, controller_epoch_name = $13, controller_epoch = $14,
			version = version + 1, finalized_at = $15, updated_at = $15
		WHERE id = $1 AND version = $2 AND state = 'Open'`,
		turnID, request.ExpectedTurnVersion, string(storagev1.SessionTurnFinalized), string(request.TerminalKind),
		request.TerminalContent, request.FinalizationDigest, request.PublicationID, receipt, projection.ID,
		projection.ProjectionKind, projection.PayloadDigest, availableAt, request.Fence.Name, request.Fence.Epoch, finalizedAt)
	if err != nil {
		return fmt.Errorf("finalize session turn %q: %w", turnID, err)
	}
	if updated.RowsAffected() != 1 {
		return storagev1.ConflictErrorf("stale session turn finalization mutation")
	}
	return nil
}
