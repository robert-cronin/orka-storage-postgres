package pgstore_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// requestTime is the controller clock the Session tests' requests carry.
var requestTime = time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

// inBackground runs write on its own goroutine and returns its outcome.
func inBackground(write func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- write() }()
	return done
}

// createSession creates a Task Session named name in namespace.
func createSession(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, name string) {
	t.Helper()
	require.NoError(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
		Namespace: namespace, Name: name, SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
	}))
}

// holdReceipts makes every write that commits a receipt wait at its receipt
// until release, so a test can start another write behind it.
func holdReceipts(t *testing.T, store *pgstore.Store) (release func()) {
	t.Helper()
	return holdLock(t, store, `LOCK TABLE operation_receipts IN EXCLUSIVE MODE`)
}

// Once a Task has released its Session lock, a write under that lock cannot
// commit: a write that reaches the Session behind the release is refused.
func TestOwnerWriteBehindAReleaseIsFenced(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "locked")
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"),
		namespace, "locked", "task-a", "uid-a", requestTime))

	releaseCtx := writeContext(t, store, epoch, "ReleaseLock")
	appendCtx := writeContext(t, store, epoch, "AppendMessagesWithLock")
	owner := storagev1.SessionOwnerWrite{Namespace: namespace, Name: "locked", OwnerName: "task-a", OwnerUID: "uid-a", Now: requestTime}
	release := holdReceipts(t, store)
	unlocked := inBackground(func() error {
		return store.ReleaseLock(releaseCtx, namespace, "locked", "task-a", "uid-a")
	})
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	appended := inBackground(func() error {
		return store.AppendMessagesWithLock(appendCtx, owner, []storagev1.SessionMessage{{ID: "late", Role: "user", Content: "late"}})
	})
	waitUntilBlockedOrDone(t, store, "session", func() bool { return len(appended) > 0 })
	release()

	require.NoError(t, <-unlocked)
	require.ErrorIs(t, <-appended, storagev1.ErrFenced)
	session, err := store.GetSession(t.Context(), namespace, "locked")
	require.NoError(t, err)
	require.Empty(t, session.Messages)
}

// Once a newer chat turn has taken a Session whose reservation expired, the
// older turn cannot commit, even with a request time before its expiry.
func TestCommitBehindANewerTurnIsRefused(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	chat := &storagev1.SessionRecord{Namespace: namespace, Name: "chat", SessionType: storagev1.SessionTypeChat}
	_, err := store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
		Session: chat, TurnID: "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
	})
	require.NoError(t, err)

	acquireCtx := writeContext(t, store, epoch, "AcquireChatTurn")
	commitCtx := writeContext(t, store, epoch, "CommitSessionTurn")
	release := holdReceipts(t, store)
	acquired := inBackground(func() error {
		_, err := store.AcquireChatTurn(acquireCtx, storagev1.AcquireChatTurnRequest{
			Session: chat, TurnID: "turn-2", Now: requestTime.Add(time.Minute), ExpiresAt: requestTime.Add(2 * time.Minute),
		})
		return err
	})
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	committed := inBackground(func() error {
		return store.CommitSessionTurn(commitCtx, storagev1.CommitSessionTurnRequest{
			Session: chat, TurnID: "turn-1", Now: requestTime.Add(30 * time.Second),
			Messages: []storagev1.SessionMessage{{ID: "late", Role: "user", Content: "late"}},
		})
	})
	waitUntilBlockedOrDone(t, store, "session", func() bool { return len(committed) > 0 })
	release()

	require.NoError(t, <-acquired)
	require.ErrorIs(t, <-committed, storagev1.ErrConflict)
	session, err := store.GetSession(t.Context(), namespace, "chat")
	require.NoError(t, err)
	require.Empty(t, session.Messages)
}

// An append that reaches a Session behind its deletion finds it gone.
func TestAppendBehindADeleteIsNotFound(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "doomed")

	deleteCtx := writeContext(t, store, epoch, "DeleteSession")
	appendCtx := writeContext(t, store, epoch, "AppendMessages")
	release := holdReceipts(t, store)
	deleted := inBackground(func() error { return store.DeleteSession(deleteCtx, namespace, "doomed", requestTime) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	appended := inBackground(func() error {
		return store.AppendMessages(appendCtx, namespace, "doomed", []storagev1.SessionMessage{{ID: "late", Role: "user", Content: "late"}})
	})
	waitUntilBlockedOrDone(t, store, "session", func() bool { return len(appended) > 0 })
	release()

	require.NoError(t, <-deleted)
	require.ErrorIs(t, <-appended, storagev1.ErrNotFound)
}

// Concurrent appends to one Session wait for each other on its row, so each
// takes its own order after the messages before it.
func TestConcurrentAppendsAllCommit(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "busy")
	const writers = 16
	results := make([]<-chan error, writers)
	for i := range writers {
		ctx := writeContext(t, store, epoch, "AppendMessages")
		msg := storagev1.SessionMessage{ID: fmt.Sprintf("m%d", i), Role: "user", Content: "hello"}
		results[i] = inBackground(func() error {
			return store.AppendMessages(ctx, namespace, "busy", []storagev1.SessionMessage{msg})
		})
	}
	for i := range writers {
		require.NoError(t, <-results[i])
	}
	session, err := store.GetSession(t.Context(), namespace, "busy")
	require.NoError(t, err)
	require.Equal(t, writers, session.MessageCount)
	orders := make(map[int64]bool, writers)
	for _, msg := range session.Messages {
		orders[msg.Order] = true
	}
	require.Len(t, orders, writers)
}

// A message whose explicit order another message holds is refused with
// ErrConflict, and nothing of its append is stored.
func TestAnOrderTakenByAnotherMessageConflicts(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "ordered")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "ordered",
		[]storagev1.SessionMessage{{ID: "first", Order: 4, Role: "user", Content: "first"}}))
	err := store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "ordered",
		[]storagev1.SessionMessage{{ID: "new", Role: "user", Content: "new"}, {ID: "second", Order: 4, Role: "user", Content: "second"}})
	require.ErrorIs(t, err, storagev1.ErrConflict)
	session, err := store.GetSession(t.Context(), namespace, "ordered")
	require.NoError(t, err)
	require.Equal(t, 1, session.MessageCount)
	require.Len(t, session.Messages, 1)
}

// Search has no LIKE escape character, as in the SQLite engine: a backslash
// in a term matches a backslash.
func TestSearchTreatsABackslashLiterally(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "paths")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "paths",
		[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: `saved to C:\temp`}}))
	hits, err := store.SearchTranscript(t.Context(), storagev1.TranscriptSearchFilter{Namespace: namespace, Query: `c:\temp`})
	require.NoError(t, err)
	require.Len(t, hits, 1)
}

// The Session identity anchor is written only by retention maintenance.
func TestAppendRefusesTheIdentityAnchor(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "anchored")
	for _, msg := range []storagev1.SessionMessage{
		{ID: "orka:soul-context", Role: "system", Content: "anchor"},
		{ID: "m1", Role: "system", Content: "anchor", SourceType: storagev1.SessionSoulAnchorSource},
	} {
		err := store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "anchored",
			[]storagev1.SessionMessage{msg})
		require.ErrorIs(t, err, storagev1.ErrValidation)
	}
}

// Message metadata that jsonb cannot parse, U+0000, or that JSON cannot
// keep exactly, invalid UTF-8, is refused before it is stored. The Session
// identity reads parse every message's metadata as jsonb, so one stored
// value holding U+0000 would make them fail for the whole Session.
func TestAppendRefusesMetadataItCannotKeep(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "tagged")
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"),
		namespace, "tagged", "task-a", "uid-a", requestTime))
	for _, metadata := range []map[string]string{
		{"note": "bad\x00"}, {"bad\x00": "note"}, {"note": "bad\xff"}, {"bad\xff": "note"},
	} {
		err := store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "tagged",
			[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "hello", Metadata: metadata}})
		require.ErrorIs(t, err, storagev1.ErrValidation)
	}
	session, err := store.GetSession(t.Context(), namespace, "tagged")
	require.NoError(t, err)
	require.Empty(t, session.Messages)
	_, err = store.ReadSessionSoul(t.Context(), namespace, "tagged", "task-a", "uid-a")
	require.NoError(t, err)
}

// A rerun of ReleaseLockWithTokenUsage counts the tokens when the lock is
// live on the rerun, even though the first attempt found it expired: one
// attempt's decision does not leak into the next.
func TestReleaseWithTokenUsageDecidesAgainOnARerun(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "rerun")
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"),
		namespace, "rerun", "task-a", "uid-a", requestTime))
	expired, err := datasetConn(t, store).Exec(t.Context(), `UPDATE sessions SET active_task_expires_at = $1 WHERE name = 'rerun'`,
		"2030-01-02T03:03:05.000000000Z")
	require.NoError(t, err)
	require.EqualValues(t, 1, expired.RowsAffected())

	// The other transaction holds the receipts, so the first attempt stops at
	// its receipt after it has decided on the expired lock. The other
	// transaction then makes the lock live again; the two wait for each
	// other. The other transaction checks for a deadlock only after a minute,
	// so the first attempt's check finds it and the first attempt is the
	// victim, however the two sessions are scheduled.
	other, err := datasetConn(t, store).Begin(t.Context())
	require.NoError(t, err)
	_, err = other.Exec(t.Context(), `SET LOCAL deadlock_timeout = '60s'`)
	require.NoError(t, err)
	_, err = other.Exec(t.Context(), `LOCK TABLE operation_receipts IN EXCLUSIVE MODE`)
	require.NoError(t, err)
	ctx := writeContext(t, store, epoch, "ReleaseLockWithTokenUsage")
	owner := storagev1.SessionOwnerWrite{Namespace: namespace, Name: "rerun", OwnerName: "task-a", OwnerUID: "uid-a", Now: requestTime}
	released := inBackground(func() error { return store.ReleaseLockWithTokenUsage(ctx, owner, 5, 7) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	retriesBefore := store.Retries()
	_, err = other.Exec(t.Context(), `UPDATE sessions SET active_task_expires_at = NULL WHERE name = 'rerun'`)
	require.NoError(t, err)
	require.NoError(t, other.Commit(t.Context()))

	require.NoError(t, <-released)
	require.Greater(t, store.Retries(), retriesBefore, "the first attempt ran again")
	session, err := store.GetSession(t.Context(), namespace, "rerun")
	require.NoError(t, err)
	require.Equal(t, 5, session.InputTokens)
	require.Equal(t, 7, session.OutputTokens)
	require.Empty(t, session.ActiveTask)
}

// An explicit order beyond 32 bits loads like any other.
func TestTranscriptOrdersBeyondThirtyTwoBitsLoad(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "long")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "long",
		[]storagev1.SessionMessage{{ID: "far", Order: 1 << 40, Role: "user", Content: "far"}}))
	through, err := store.LoadTranscriptThrough(t.Context(), namespace, "long", "far", 0)
	require.NoError(t, err)
	require.Len(t, through, 1)
	require.EqualValues(t, 1<<40, through[0].Order)
}

// Search folds ASCII letters only, as the SQLite engine does: an upper-case
// ASCII letter matches its lower case, a non-ASCII one does not.
func TestSearchFoldsASCIIOnly(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "folding")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "folding",
		[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "RIVERS near the ÉCOLE"}}))
	hits, err := store.SearchTranscript(t.Context(), storagev1.TranscriptSearchFilter{Namespace: namespace, Query: "rivers"})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	hits, err = store.SearchTranscript(t.Context(), storagev1.TranscriptSearchFilter{Namespace: namespace, Query: "école"})
	require.NoError(t, err)
	require.Empty(t, hits)
}

// A search of a whole namespace returns its newest matches, newest first and
// by ID among equal times, whatever share of the messages match, and leaves
// out the gateway's Sessions. It finds them by reading the messages in that
// order, so it reads no further than the last of them, also in the plan a
// connection keeps for any arguments.
func TestANamespaceSearchReturnsItsNewestMatches(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	sessions := []string{"one", "two", "three", "gateway"}
	for _, name := range sessions {
		sessionType := "task"
		if name == "gateway" {
			sessionType = storagev1.SessionTypeGateway
		}
		require.NoError(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
			Namespace: namespace, Name: name, SessionType: sessionType, CreatedAt: requestTime, UpdatedAt: requestTime,
		}))
	}
	const perSession = 1000
	appended := map[string][]storagev1.SessionMessage{}
	for i := range perSession {
		for at, name := range sessions {
			content := "Deploy"
			if i%50 == at {
				content += " QUORUM"
			}
			if i == 7 {
				content += " zebrafish"
			}
			// Eight messages share each time, two of each Session.
			appended[name] = append(appended[name], storagev1.SessionMessage{
				ID: fmt.Sprintf("%s-%d", name, i), Role: []string{"user", "assistant"}[i%2], Content: content,
				Timestamp: requestTime.Add(time.Duration(i/2) * time.Second),
			})
		}
	}
	for _, name := range sessions {
		require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, name, appended[name]))
	}
	conn := datasetConn(t, store)
	_, err := conn.Exec(t.Context(), `ANALYZE session_messages, sessions`)
	require.NoError(t, err)

	for name, filter := range map[string]storagev1.TranscriptSearchFilter{
		"common":          {Query: "deploy", Limit: 10},
		"sparse":          {Query: "quorum", Limit: 10},
		"sparse, all":     {Query: "quorum", Limit: 50},
		"rare":            {Query: "zebrafish", Limit: 10},
		"missing":         {Query: "xylophone", Limit: 10},
		"two terms":       {Query: "deploy quorum", Limit: 5},
		"one role":        {Query: "quorum", Roles: []string{"assistant"}, Limit: 10},
		"one Session out": {Query: "quorum", ExcludeSessionName: "two", Limit: 10},
	} {
		filter.Namespace = namespace
		rows, err := conn.Query(t.Context(), `SELECT m.id FROM session_messages m JOIN sessions s USING (namespace)
			WHERE s.name = m.session_name AND s.session_type <> 'gateway' AND m.session_name <> $1
				AND ($2::text[] IS NULL OR m.role = ANY($2))
				AND NOT EXISTS (SELECT 1 FROM unnest($3::text[]) term WHERE strpos(lower(m.content), term) = 0)
			ORDER BY m.created_at DESC, m.id DESC LIMIT $4`,
			filter.ExcludeSessionName, filter.Roles, strings.Fields(filter.Query), filter.Limit)
		require.NoError(t, err)
		want, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		require.NoError(t, err)
		hits, err := store.SearchTranscript(t.Context(), filter)
		require.NoError(t, err)
		got := []int64{}
		for _, hit := range hits {
			got = append(got, hit.MessageID)
		}
		require.Equal(t, want, got, name)

		query, args := pgstore.TranscriptSearchQueryForTest(filter)
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			_, err := conn.Exec(t.Context(), `SET plan_cache_mode = `+mode)
			require.NoError(t, err)
			rows, err := conn.Query(t.Context(), `EXPLAIN (COSTS OFF) `+query, args...)
			require.NoError(t, err)
			lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			plan := strings.Join(lines, "\n")
			require.Contains(t, plan, "Index Scan using session_messages_search", "%s, %s", name, mode)
			require.NotContains(t, plan, "Sort", "%s, %s", name, mode)
		}
	}
}

// A write that names no lock owner is no owner's write: the fenced writes
// refuse it whether or not the Session is locked, and a release with token
// usage finds no lock to release and counts nothing.
func TestFencedWritesNeedALockOwner(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "unlocked")
	createSession(t, store, epoch, "locked")
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"),
		namespace, "locked", "task-a", "uid-a", requestTime))

	for _, name := range []string{"unlocked", "locked"} {
		nobody := storagev1.SessionOwnerWrite{Namespace: namespace, Name: name, Now: requestTime}
		require.ErrorIs(t, store.AppendMessagesWithLock(writeContext(t, store, epoch, "AppendMessagesWithLock"), nobody,
			[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "unowned"}}), storagev1.ErrFenced, name)
		require.ErrorIs(t, store.UpdateTokenCountsWithLock(writeContext(t, store, epoch, "UpdateTokenCountsWithLock"),
			nobody, 1, 1), storagev1.ErrFenced, name)
		for range 2 {
			require.NoError(t, store.ReleaseLockWithTokenUsage(writeContext(t, store, epoch, "ReleaseLockWithTokenUsage"),
				nobody, 5, 7), name)
		}
		session, err := store.GetSession(t.Context(), namespace, name)
		require.NoError(t, err)
		require.Empty(t, session.Messages, name)
		require.Zero(t, session.InputTokens, name)
		require.Zero(t, session.OutputTokens, name)
	}
	session, err := store.GetSession(t.Context(), namespace, "locked")
	require.NoError(t, err)
	require.Equal(t, "task-a", session.ActiveTask, "a release that names no owner keeps the lock")
}

// A snippet is cut around the match even when lowercasing changes the byte
// width of the text before it.
func TestSnippetsFindTheMatchAfterWideningLetters(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "wide")
	content := strings.Repeat("Ⱥ", 300) + " needle " + strings.Repeat("x", 600)
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "wide",
		[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: content}}))
	hits, err := store.SearchTranscript(t.Context(), storagev1.TranscriptSearchFilter{Namespace: namespace, Query: "needle"})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	require.Contains(t, hits[0].Snippet, "needle")
}

// A chat turn's release that removes the empty Session it created deletes
// Task data, so it advances the namespace's cleanup generation; a release
// that only clears the reservation does not.
func TestReleasingAnEmptyChatSessionAdvancesTheCleanupGeneration(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	reserve := func(name string) {
		t.Helper()
		_, err := store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
			Session: &storagev1.SessionRecord{Namespace: namespace, Name: name, SessionType: storagev1.SessionTypeChat},
			TurnID:  "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
		})
		require.NoError(t, err)
	}
	release := func(name string) {
		t.Helper()
		require.NoError(t, store.ReleaseChatTurn(writeContext(t, store, epoch, "ReleaseChatTurn"), namespace, name, "turn-1", true))
	}

	reserve("kept")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "kept",
		[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "history"}}))
	fence, _, err := store.ResolveTaskDataFence(t.Context(), namespace, "")
	require.NoError(t, err)
	release("kept")
	require.NoError(t, store.CheckTaskDataFence(t.Context(), fence), "clearing a reservation deletes nothing")

	reserve("empty")
	release("empty")
	_, err = store.GetSession(t.Context(), namespace, "empty")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	require.ErrorIs(t, store.CheckTaskDataFence(t.Context(), fence), storagev1.ErrTaskDataCleanupChanged)
}

// A fenced append to a Session that no longer exists is fenced, as its
// owner no longer holds the lock; an unfenced append finds no Session.
func TestOwnerAppendToAMissingSessionIsFenced(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	owner := storagev1.SessionOwnerWrite{Namespace: namespace, Name: "gone", OwnerName: "task-a", OwnerUID: "uid-a", Now: requestTime}
	messages := []storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "late"}}
	require.ErrorIs(t, store.AppendMessagesWithLock(writeContext(t, store, epoch, "AppendMessagesWithLock"), owner, messages),
		storagev1.ErrFenced)
	require.ErrorIs(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "gone", messages),
		storagev1.ErrNotFound)
}
