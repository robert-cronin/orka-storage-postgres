package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// sessionGuard is the part of a Session row that lease decisions read. A
// write reads it with lockSession, which holds the row until the write
// commits.
type sessionGuard struct {
	sessionType string
	// ownerType is gatewayOwner for a Session a Gateway event's admission
	// created.
	ownerType           string
	activeTask          string
	activeTaskUID       string
	activeTaskExpiresAt *time.Time
	chatTurnID          string
	chatTurnExpiresAt   *time.Time
	messageCount        int64
	controlSessionUID   string
	// cleanupPending reports a cleanup intent for the Session.
	cleanupPending bool
}

// taskLockLive reports whether a Task holds the lock at now: a durable lock,
// or a transient one that has not expired.
func (g sessionGuard) taskLockLive(now time.Time) bool {
	return g.activeTask != "" && (g.activeTaskExpiresAt == nil || g.activeTaskExpiresAt.After(now))
}

// chatTurnLive reports whether a chat turn holds a reservation at now.
func (g sessionGuard) chatTurnLive(now time.Time) bool {
	return g.chatTurnID != "" && g.chatTurnExpiresAt != nil && g.chatTurnExpiresAt.After(now)
}

// lockSession reads a Session's guard and locks its row until the
// transaction ends, so writes to one Session take effect one at a time.
func lockSession(ctx context.Context, tx pgx.Tx, namespace, name string) (sessionGuard, error) {
	var guard sessionGuard
	var taskExpiresAt, turnExpiresAt *string
	err := tx.QueryRow(ctx, `SELECT session_type, owner_type, active_task, active_task_uid, active_task_expires_at,
			chat_turn_id, chat_turn_expires_at, message_count, control_session_uid,
			EXISTS (SELECT 1 FROM session_cleanup_intents AS intent
				WHERE intent.namespace = session.namespace AND intent.session_name = session.name)
		FROM sessions AS session WHERE namespace = $1 AND name = $2 FOR NO KEY UPDATE OF session`, namespace, name).Scan(
		&guard.sessionType, &guard.ownerType, &guard.activeTask, &guard.activeTaskUID, &taskExpiresAt,
		&guard.chatTurnID, &turnExpiresAt, &guard.messageCount, &guard.controlSessionUID, &guard.cleanupPending)
	if errors.Is(err, pgx.ErrNoRows) {
		return sessionGuard{}, storagev1.ErrNotFound
	}
	if err != nil {
		return sessionGuard{}, fmt.Errorf("lock session %s/%s: %w", namespace, name, err)
	}
	if guard.activeTaskExpiresAt, err = decodeOptionalTime(taskExpiresAt); err != nil {
		return sessionGuard{}, err
	}
	if guard.chatTurnExpiresAt, err = decodeOptionalTime(turnExpiresAt); err != nil {
		return sessionGuard{}, err
	}
	return guard, nil
}

// requireRequestTime refuses a lease decision without the time of the
// request: a provider never judges a lease on its own clock.
func requireRequestTime(what string, now time.Time) error {
	if now.IsZero() {
		return storagev1.ValidationErrorf("%s requires the request time", what)
	}
	return nil
}

// CreateSession implements storagev1.SessionStore.
func (s *Store) CreateSession(ctx context.Context, session *storagev1.SessionRecord) error {
	_, err := writeOperation(ctx, s, "CreateSession", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if session == nil {
				return noResult{}, storagev1.ValidationErrorf("session is required")
			}
			if err := ensureNativeSessionNameAvailable(ctx, tx, session.Namespace, session.Name); err != nil {
				return noResult{}, err
			}
			createdAt, err := encodeTime(session.CreatedAt.UTC())
			if err != nil {
				return noResult{}, err
			}
			updatedAt, err := encodeTime(session.UpdatedAt.UTC())
			if err != nil {
				return noResult{}, err
			}
			reserved, err := sessionNameReserved(ctx, tx, session.Namespace, session.Name)
			if err != nil {
				return noResult{}, err
			}
			if reserved {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s is being deleted or its Kubernetes identity was deleted",
					session.Namespace, session.Name)
			}
			created, err := tx.Exec(ctx, `INSERT INTO sessions (namespace, name, session_type, active_task, active_task_uid,
					message_count, input_tokens, output_tokens, cancelled, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
				ON CONFLICT (namespace, name) DO NOTHING`,
				session.Namespace, session.Name, session.SessionType, session.ActiveTask, session.ActiveTaskUID,
				session.MessageCount, session.InputTokens, session.OutputTokens, session.Cancelled, createdAt, updatedAt)
			if err != nil {
				return noResult{}, fmt.Errorf("create session %s/%s: %w", session.Namespace, session.Name, err)
			}
			if created.RowsAffected() != 1 {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s exists", session.Namespace, session.Name)
			}
			return noResult{}, nil
		})
	return err
}

const sessionColumns = `namespace, name, session_type, active_task, active_task_uid, message_count,
	input_tokens, output_tokens, cancelled, created_at, updated_at`

// GetSession implements storagev1.SessionStore: the Session and its
// transcript, read from one snapshot so the message count matches the
// messages.
func (s *Store) GetSession(ctx context.Context, namespace, name string) (*storagev1.SessionRecord, error) {
	var session *storagev1.SessionRecord
	err := s.read(ctx, "GetSession", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		session = &storagev1.SessionRecord{}
		var createdAt, updatedAt string
		err := tx.QueryRow(ctx, `SELECT `+sessionColumns+` FROM sessions WHERE namespace = $1 AND name = $2`,
			namespace, name).Scan(&session.Namespace, &session.Name, &session.SessionType, &session.ActiveTask,
			&session.ActiveTaskUID, &session.MessageCount, &session.InputTokens, &session.OutputTokens,
			&session.Cancelled, &createdAt, &updatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read session %s/%s: %w", namespace, name, err)
		}
		if session.CreatedAt, err = decodeTime(createdAt); err != nil {
			return err
		}
		if session.UpdatedAt, err = decodeTime(updatedAt); err != nil {
			return err
		}
		session.Messages, err = loadTranscript(ctx, tx, namespace, name, 0, 0)
		return err
	})
	if err != nil {
		return nil, err
	}
	return session, nil
}

// GetSessionType implements storagev1.SessionStore.
func (s *Store) GetSessionType(ctx context.Context, namespace, name string) (string, error) {
	var sessionType string
	err := s.read(ctx, "GetSessionType", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `SELECT session_type FROM sessions WHERE namespace = $1 AND name = $2`,
			namespace, name).Scan(&sessionType)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read the type of session %s/%s: %w", namespace, name, err)
		}
		return nil
	})
	return sessionType, err
}

// GetSessionCreatedAt implements storagev1.SessionStore.
func (s *Store) GetSessionCreatedAt(ctx context.Context, namespace, name string) (time.Time, error) {
	var createdAt time.Time
	err := s.read(ctx, "GetSessionCreatedAt", func(ctx context.Context, tx pgx.Tx) error {
		var stored string
		err := tx.QueryRow(ctx, `SELECT created_at FROM sessions WHERE namespace = $1 AND name = $2`,
			namespace, name).Scan(&stored)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read the creation time of session %s/%s: %w", namespace, name, err)
		}
		createdAt, err = decodeTime(stored)
		return err
	})
	return createdAt, err
}

const sessionMetadataColumns = `name, session_type, message_count, input_tokens, output_tokens,
	created_at, updated_at, active_task, active_task_uid`

// ListSessions implements storagev1.SessionStore, in name order.
func (s *Store) ListSessions(ctx context.Context, namespace string) ([]storagev1.SessionMetadata, error) {
	var sessions []storagev1.SessionMetadata
	err := s.read(ctx, "ListSessions", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+sessionMetadataColumns+` FROM sessions
			WHERE namespace = $1 ORDER BY name`, namespace)
		if err != nil {
			return fmt.Errorf("list sessions: %w", err)
		}
		sessions, err = scanSessionMetadata(rows)
		return err
	})
	return sessions, err
}

// The first page of sessions and a page after a cursor are two statements.
// A cursor page bounds its scan of sessions_page by the cursor's creation
// time and leaves the name to decide among the sessions created at that
// time, which a condition that also holds without a cursor cannot do.
const (
	sessionsFirstPageSQL = `SELECT ` + sessionMetadataColumns + ` FROM sessions
		WHERE namespace = $1 AND ($2 = '' OR session_type <> $2)
		ORDER BY created_at DESC, name
		LIMIT $3`
	sessionsNextPageSQL = `SELECT ` + sessionMetadataColumns + ` FROM sessions
		WHERE namespace = $1 AND ($2 = '' OR session_type <> $2)
			AND created_at <= $3 AND (created_at < $3 OR name > $4)
		ORDER BY created_at DESC, name
		LIMIT $5`
)

// ListSessionsPage implements storagev1.SessionStore: newest first, by
// creation time and then name, after the cursor.
func (s *Store) ListSessionsPage(
	ctx context.Context, namespace string, after *storagev1.SessionPageCursor, limit int, excludeType string,
) ([]storagev1.SessionMetadata, bool, error) {
	if limit <= 0 {
		return nil, false, nil
	}
	query, args := sessionsFirstPageSQL, []any{namespace, excludeType, int64(limit) + 1}
	if after != nil {
		afterCreatedAt, err := encodeTime(after.CreatedAt.UTC())
		if err != nil {
			return nil, false, err
		}
		query, args = sessionsNextPageSQL, []any{namespace, excludeType, afterCreatedAt, after.Name, int64(limit) + 1}
	}
	var sessions []storagev1.SessionMetadata
	err := s.read(ctx, "ListSessionsPage", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("list a page of sessions: %w", err)
		}
		sessions, err = scanSessionMetadata(rows)
		return err
	})
	if err != nil {
		return nil, false, err
	}
	if len(sessions) > limit {
		return sessions[:limit], true, nil
	}
	return sessions, false, nil
}

func scanSessionMetadata(rows pgx.Rows) ([]storagev1.SessionMetadata, error) {
	defer rows.Close()
	var sessions []storagev1.SessionMetadata
	for rows.Next() {
		var m storagev1.SessionMetadata
		var createdAt, updatedAt string
		if err := rows.Scan(&m.Name, &m.SessionType, &m.MessageCount, &m.InputTokens, &m.OutputTokens,
			&createdAt, &updatedAt, &m.ActiveTask, &m.ActiveTaskUID); err != nil {
			return nil, fmt.Errorf("read a session: %w", err)
		}
		var err error
		if m.CreatedAt, err = decodeTime(createdAt); err != nil {
			return nil, err
		}
		if m.UpdatedAt, err = decodeTime(updatedAt); err != nil {
			return nil, err
		}
		sessions = append(sessions, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	return sessions, nil
}

// DeleteSession implements storagev1.SessionStore. A chat turn reservation
// or Task lock live at now keeps the Session. Deleting a Session advances
// its namespace's Task data cleanup generation, as the SQLite engine does,
// even when the Session is already gone.
func (s *Store) DeleteSession(ctx context.Context, namespace, name string, now time.Time) error {
	_, err := writeOperation(ctx, s, "DeleteSession", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := requireRequestTime("session deletion", now); err != nil {
				return noResult{}, err
			}
			guard, err := lockSession(ctx, tx, namespace, name)
			exists := err == nil
			if err != nil && !errors.Is(err, storagev1.ErrNotFound) {
				return noResult{}, err
			}
			if exists && (guard.chatTurnLive(now) || guard.taskLockLive(now)) {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s is locked or has an active chat turn", namespace, name)
			}
			// A pending cleanup refuses the deletion even of a Session already
			// gone: the cleanup completes it.
			if pending, err := cleanupIntentExists(ctx, tx, namespace, name); err != nil {
				return noResult{}, err
			} else if pending {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s is being deleted", namespace, name)
			}
			if err := requireNoPendingGatewayEvents(ctx, tx, namespace, name); err != nil {
				if exists && guard.sessionType == storagev1.SessionTypeGateway {
					return noResult{}, errors.Join(err, storagev1.ErrGatewayOwnedSession)
				}
				return noResult{}, err
			}
			if exists && guard.sessionType == storagev1.SessionTypeGateway {
				return noResult{}, storagev1.ErrGatewayOwnedSession
			}
			if exists {
				if err := requireSettledSessionTurns(ctx, tx, namespace, name); err != nil {
					return noResult{}, err
				}
				if err := requireSettledTurnProjections(ctx, tx, namespace, name); err != nil {
					return noResult{}, err
				}
			}
			if err := advanceTaskDataCleanup(ctx, tx, namespace); err != nil {
				return noResult{}, err
			}
			// The Session's execution events stay with their Tasks' streams
			// but leave its timeline, even when the Session is already gone.
			if err := detachSessionExecutionEvents(ctx, tx, namespace, name); err != nil {
				return noResult{}, err
			}
			if !exists {
				return noResult{}, nil
			}
			if err := deleteTurnProjections(ctx, tx, namespace, name); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM session_turns WHERE namespace = $1 AND session_name = $2`,
				namespace, name); err != nil {
				return noResult{}, fmt.Errorf("delete the turns of session %s/%s: %w", namespace, name, err)
			}
			if err := deleteNativeSession(ctx, tx, namespace, name); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM sessions WHERE namespace = $1 AND name = $2`, namespace, name); err != nil {
				return noResult{}, fmt.Errorf("delete session %s/%s: %w", namespace, name, err)
			}
			return noResult{}, nil
		})
	return err
}

// requireNoPendingGatewayEvents refuses to remove a Session that still has
// Gateway events to dispatch or answer, even one already gone.
func requireNoPendingGatewayEvents(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	var pending bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM gateway_events
		WHERE namespace = $1 AND session_name = $2 AND state = ANY($3))`,
		namespace, name, gatewayPendingStates).Scan(&pending); err != nil {
		return fmt.Errorf("read the gateway events of session %s/%s: %w", namespace, name, err)
	}
	if pending {
		return storagev1.ConflictErrorf("session %s/%s has pending Gateway events", namespace, name)
	}
	return nil
}

// requireSettledSessionTurns refuses to delete a Session with an open
// SessionTurn, which recovery still needs, or with a publication-backed
// turn, whose continuation may still own a branch claim the Session's
// deletion cannot release.
func requireSettledSessionTurns(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	var open, published bool
	if err := tx.QueryRow(ctx, `SELECT
			EXISTS (SELECT 1 FROM session_turns WHERE namespace = $1 AND session_name = $2 AND state <> $3),
			EXISTS (SELECT 1 FROM session_turns WHERE namespace = $1 AND session_name = $2 AND publication_id <> '')`,
		namespace, name, string(storagev1.SessionTurnFinalized)).Scan(&open, &published); err != nil {
		return fmt.Errorf("read the turns of session %s/%s: %w", namespace, name, err)
	}
	if open {
		return storagev1.ConflictErrorf("session %s/%s has an open turn", namespace, name)
	}
	if published {
		return storagev1.ConflictErrorf("session %s/%s has a publication-backed turn", namespace, name)
	}
	return nil
}

// AcquireLock implements storagev1.SessionStore. The lock's owner may take
// it again; a transient lock or chat turn reservation that has expired at
// now is reclaimed.
func (s *Store) AcquireLock(ctx context.Context, namespace, name, taskName, taskUID string, now time.Time) error {
	_, err := writeOperation(ctx, s, "AcquireLock", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := requireRequestTime("session lock acquisition", now); err != nil {
				return noResult{}, err
			}
			guard, err := lockSession(ctx, tx, namespace, name)
			if err != nil {
				return noResult{}, err
			}
			if err := rejectLegacyNativeSession(ctx, tx, namespace, name); err != nil {
				return noResult{}, err
			}
			if guard.ownerType == gatewayOwner {
				if err := requireGatewayTaskOwner(ctx, tx, namespace, name, taskName, taskUID); err != nil {
					return noResult{}, err
				}
			}
			if guard.cleanupPending {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s is being deleted", namespace, name)
			}
			owner := guard.activeTask == taskName && (guard.activeTaskUID == "" || guard.activeTaskUID == taskUID)
			if (guard.taskLockLive(now) && !owner) || guard.chatTurnLive(now) {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s is already locked or has an active chat turn", namespace, name)
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions SET active_task = $3, active_task_uid = $4, active_task_expires_at = NULL,
					chat_turn_id = '', chat_turn_expires_at = NULL
				WHERE namespace = $1 AND name = $2`, namespace, name, taskName, taskUID); err != nil {
				return noResult{}, fmt.Errorf("lock session %s/%s: %w", namespace, name, err)
			}
			return noResult{}, nil
		})
	return err
}

// requireGatewayTaskOwner refuses the lock of a Gateway-owned Session to a
// Task incarnation that the Session's latest event for the Task did not
// create. While the event's dispatcher has yet to link the Task, the lock
// is ErrNotReady.
func requireGatewayTaskOwner(ctx context.Context, tx pgx.Tx, namespace, name, taskName, taskUID string) error {
	if taskUID == "" {
		return storagev1.ValidationErrorf("gateway-owned session %s/%s requires an admitted Task identity", namespace, name)
	}
	var state, storedUID string
	err := tx.QueryRow(ctx, `SELECT state, task_uid FROM gateway_events
		WHERE namespace = $1 AND session_name = $2 AND task_name = $3
		ORDER BY created_at DESC, id DESC LIMIT 1`, namespace, name, taskName).Scan(&state, &storedUID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read the gateway event of task %s/%s: %w", namespace, taskName, err)
	}
	if err == nil && storagev1.GatewayEventState(state) == storagev1.GatewayEventDispatching && storedUID == "" {
		return fmt.Errorf("%w: gateway Task ownership linkage is pending", storagev1.ErrNotReady)
	}
	if err != nil || storagev1.GatewayEventState(state) != storagev1.GatewayEventTaskCreated || storedUID != taskUID {
		return storagev1.ValidationErrorf("task %s/%s is not the admitted owner of gateway session %s/%s",
			namespace, taskName, namespace, name)
	}
	return nil
}

// ReleaseLock implements storagev1.SessionStore: it clears the lock only for
// the Task incarnation that holds it.
func (s *Store) ReleaseLock(ctx context.Context, namespace, name, taskName, taskUID string) error {
	_, err := writeOperation(ctx, s, "ReleaseLock", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if _, err := tx.Exec(ctx, `UPDATE sessions SET active_task = '', active_task_uid = '', active_task_expires_at = NULL
				WHERE namespace = $1 AND name = $2 AND active_task = $3 AND active_task_uid = $4`,
				namespace, name, taskName, taskUID); err != nil {
				return noResult{}, fmt.Errorf("unlock session %s/%s: %w", namespace, name, err)
			}
			return noResult{}, nil
		})
	return err
}

// IsLocked implements storagev1.SessionStore. It is a write: it clears a
// transient Task lock that has expired at now.
func (s *Store) IsLocked(ctx context.Context, namespace, name, currentTask, currentTaskUID string, now time.Time) (bool, error) {
	return writeOperation(ctx, s, "IsLocked", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (bool, error) {
			if err := requireRequestTime("session lock check", now); err != nil {
				return false, err
			}
			guard, err := lockSession(ctx, tx, namespace, name)
			if err != nil {
				return false, err
			}
			if guard.chatTurnLive(now) {
				return true, nil
			}
			if guard.activeTask == "" {
				return false, nil
			}
			if guard.taskLockLive(now) {
				return guard.activeTask != currentTask || (guard.activeTaskUID != "" && guard.activeTaskUID != currentTaskUID), nil
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions SET active_task = '', active_task_uid = '', active_task_expires_at = NULL
				WHERE namespace = $1 AND name = $2`, namespace, name); err != nil {
				return false, fmt.Errorf("clear the expired lock of session %s/%s: %w", namespace, name, err)
			}
			return false, nil
		})
}

// UpdateTokenCounts implements storagev1.SessionStore. A missing Session is
// not an error, as in the SQLite engine.
func (s *Store) UpdateTokenCounts(ctx context.Context, namespace, name string, inputTokens, outputTokens int) error {
	_, err := writeOperation(ctx, s, "UpdateTokenCounts", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			updatedAt, err := encodeTime(now)
			if err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions
				SET input_tokens = input_tokens + $3, output_tokens = output_tokens + $4, updated_at = $5
				WHERE namespace = $1 AND name = $2`, namespace, name, inputTokens, outputTokens, updatedAt); err != nil {
				return noResult{}, fmt.Errorf("count the tokens of session %s/%s: %w", namespace, name, err)
			}
			return noResult{}, nil
		})
	return err
}

// verifySessionOwner requires owner to hold the Session's lock at owner.Now
// and the Session not to be pending cleanup. An unlocked Session has no
// owner, so a write that names none is refused too.
func verifySessionOwner(guard sessionGuard, owner storagev1.SessionOwnerWrite) error {
	if guard.activeTask == "" || guard.activeTask != owner.OwnerName || guard.activeTaskUID != owner.OwnerUID ||
		(guard.activeTaskExpiresAt != nil && !guard.activeTaskExpiresAt.After(owner.Now)) || guard.cleanupPending {
		return storagev1.FencedErrorf("session %s/%s lock owner changed or expired", owner.Namespace, owner.Name)
	}
	return nil
}

// UpdateTokenCountsWithLock implements storagev1.FencedSessionWriteStore.
func (s *Store) UpdateTokenCountsWithLock(
	ctx context.Context, owner storagev1.SessionOwnerWrite, inputTokens, outputTokens int,
) error {
	_, err := writeOperation(ctx, s, "UpdateTokenCountsWithLock", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := requireRequestTime("session owner write", owner.Now); err != nil {
				return noResult{}, err
			}
			guard, err := lockSession(ctx, tx, owner.Namespace, owner.Name)
			if errors.Is(err, storagev1.ErrNotFound) {
				return noResult{}, storagev1.FencedErrorf("session %s/%s lock owner changed or expired", owner.Namespace, owner.Name)
			}
			if err != nil {
				return noResult{}, err
			}
			if err := verifySessionOwner(guard, owner); err != nil {
				return noResult{}, err
			}
			updatedAt, err := encodeTime(owner.Now.UTC())
			if err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions
				SET input_tokens = input_tokens + $3, output_tokens = output_tokens + $4, updated_at = $5
				WHERE namespace = $1 AND name = $2`,
				owner.Namespace, owner.Name, inputTokens, outputTokens, updatedAt); err != nil {
				return noResult{}, fmt.Errorf("count the tokens of session %s/%s: %w", owner.Namespace, owner.Name, err)
			}
			return noResult{}, nil
		})
	return err
}

// ReleaseLockWithTokenUsage implements storagev1.FencedSessionWriteStore: it
// releases the owner's lock and adds the owner's token usage while that lock
// is still live at owner.Now and the Session is not pending cleanup. A replay after the release matches no lock and
// counts nothing.
func (s *Store) ReleaseLockWithTokenUsage(
	ctx context.Context, owner storagev1.SessionOwnerWrite, inputTokens, outputTokens int,
) error {
	_, err := writeOperation(ctx, s, "ReleaseLockWithTokenUsage", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := requireRequestTime("session owner write", owner.Now); err != nil {
				return noResult{}, err
			}
			guard, err := lockSession(ctx, tx, owner.Namespace, owner.Name)
			if errors.Is(err, storagev1.ErrNotFound) {
				return noResult{}, nil
			}
			if err != nil {
				return noResult{}, err
			}
			if guard.activeTask == "" || guard.activeTask != owner.OwnerName || guard.activeTaskUID != owner.OwnerUID {
				return noResult{}, nil
			}
			// The lock's own usage counts only while the lock is live. The
			// decision is this attempt's: a rerun decides again.
			input, output := inputTokens, outputTokens
			if (guard.activeTaskExpiresAt != nil && !guard.activeTaskExpiresAt.After(owner.Now)) || guard.cleanupPending {
				input, output = 0, 0
			}
			updatedAt, err := encodeTime(owner.Now.UTC())
			if err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions
				SET input_tokens = input_tokens + $3, output_tokens = output_tokens + $4, updated_at = $5,
					active_task = '', active_task_uid = '', active_task_expires_at = NULL
				WHERE namespace = $1 AND name = $2`,
				owner.Namespace, owner.Name, input, output, updatedAt); err != nil {
				return noResult{}, fmt.Errorf("unlock session %s/%s: %w", owner.Namespace, owner.Name, err)
			}
			return noResult{}, nil
		})
	return err
}

// cleanupIntentExists reports whether a cleanup intent is pending for the
// Session.
func cleanupIntentExists(ctx context.Context, tx pgx.Tx, namespace, name string) (bool, error) {
	var pending bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_cleanup_intents
		WHERE namespace = $1 AND session_name = $2)`, namespace, name).Scan(&pending); err != nil {
		return false, fmt.Errorf("read the cleanup intent of session %s/%s: %w", namespace, name, err)
	}
	return pending, nil
}

// sessionNameReserved reports whether a new Session may not take a name: a
// cleanup of the name is pending, or a completed cleanup reserves it. The
// completion of a transcript-only cleanup other than a Gateway retention
// cleanup does not reserve the name, and is removed so the name is reused.
func sessionNameReserved(ctx context.Context, tx pgx.Tx, namespace, name string) (bool, error) {
	pending, err := cleanupIntentExists(ctx, tx, namespace, name)
	if err != nil || pending {
		return pending, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM session_cleanup_completions
		WHERE namespace = $1 AND session_name = $2 AND session_uid = '' AND NOT starts_with(operation_id, $3)`,
		namespace, name, gatewaySessionCleanupOperationPrefix); err != nil {
		return false, fmt.Errorf("release the name of session %s/%s: %w", namespace, name, err)
	}
	var reserved bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_cleanup_completions
		WHERE namespace = $1 AND session_name = $2)`, namespace, name).Scan(&reserved); err != nil {
		return false, fmt.Errorf("read the cleanup completion of session %s/%s: %w", namespace, name, err)
	}
	return reserved, nil
}
