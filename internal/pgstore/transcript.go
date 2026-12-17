package pgstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// reservedSoulAnchorID is the stable ID of a Session's identity anchor
// message, which only retention maintenance writes.
const reservedSoulAnchorID = "orka:soul-context"

// AppendMessages implements storagev1.SessionStore. A message with a stable
// ID that is already stored is accepted when it matches and refused with
// ErrDuplicateMismatch when it does not.
func (s *Store) AppendMessages(ctx context.Context, namespace, name string, messages []storagev1.SessionMessage) error {
	_, err := writeOperation(ctx, s, "AppendMessages", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			return noResult{}, appendSessionMessages(ctx, tx, namespace, name, nil, messages, now)
		})
	return err
}

// AppendMessagesWithLock implements storagev1.FencedSessionWriteStore: the
// owner must hold the Session's lock at owner.Now.
func (s *Store) AppendMessagesWithLock(
	ctx context.Context, owner storagev1.SessionOwnerWrite, messages []storagev1.SessionMessage,
) error {
	_, err := writeOperation(ctx, s, "AppendMessagesWithLock", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			if err := requireRequestTime("session owner write", owner.Now); err != nil {
				return noResult{}, err
			}
			return noResult{}, appendSessionMessages(ctx, tx, owner.Namespace, owner.Name, &owner, messages, now)
		})
	return err
}

// appendSessionMessages appends messages to a Session, while owner holds its
// lock when owner names one. now, the database clock, times the messages
// that carry no time and the Session's update.
func appendSessionMessages(
	ctx context.Context, tx pgx.Tx, namespace, name string, owner *storagev1.SessionOwnerWrite,
	messages []storagev1.SessionMessage, now time.Time,
) error {
	guard, err := lockSession(ctx, tx, namespace, name)
	if owner != nil && errors.Is(err, storagev1.ErrNotFound) {
		// A Session that is gone has no lock for the owner to hold.
		return storagev1.FencedErrorf("session %s/%s lock owner changed or expired", namespace, name)
	}
	if err != nil {
		return err
	}
	if err := rejectLegacyNativeSession(ctx, tx, namespace, name); err != nil {
		return err
	}
	// A Gateway Session's transcript grows only through its events.
	if guard.ownerType == gatewayOwner {
		return storagev1.ConflictErrorf("session %s/%s is owned by a Gateway", namespace, name)
	}
	if owner != nil {
		if err := verifySessionOwner(guard, *owner); err != nil {
			return err
		}
	}
	if guard.cleanupPending {
		return storagev1.ConflictErrorf("session %s/%s is being deleted", namespace, name)
	}
	inserted, err := insertSessionMessages(ctx, tx, namespace, name, messages, now)
	if err != nil || inserted == 0 {
		return err
	}
	updatedAt, err := encodeTime(now)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE sessions SET message_count = message_count + $3, updated_at = $4
		WHERE namespace = $1 AND name = $2`, namespace, name, inserted, updatedAt); err != nil {
		return fmt.Errorf("count the messages of session %s/%s: %w", namespace, name, err)
	}
	return nil
}

// encodedMessage is a message as session_messages stores it.
type encodedMessage struct {
	id         string
	order      int64
	input      *string
	toolCalls  *string
	metadata   string
	createdAt  string
	name       *string
	toolCallID *string
}

func encodeSessionMessage(msg storagev1.SessionMessage, now time.Time) (encodedMessage, error) {
	if msg.SourceType == storagev1.SessionSoulAnchorSource || msg.ID == reservedSoulAnchorID {
		return encodedMessage{}, storagev1.ValidationErrorf("Session identity anchors are reserved for retention maintenance")
	}
	encoded := encodedMessage{id: msg.ID, order: msg.Order, metadata: "{}",
		name: nilIfEmpty(msg.Name), toolCallID: nilIfEmpty(msg.ToolCallID)}
	if msg.Input != nil {
		data, err := json.Marshal(msg.Input)
		if err != nil {
			return encodedMessage{}, storagev1.ValidationErrorf("encode message input: %v", err)
		}
		input := string(data)
		encoded.input = &input
	}
	if msg.ToolCalls != nil {
		data, err := json.Marshal(msg.ToolCalls)
		if err != nil {
			return encodedMessage{}, storagev1.ValidationErrorf("encode message tool calls: %v", err)
		}
		toolCalls := string(data)
		encoded.toolCalls = &toolCalls
	}
	if len(msg.Metadata) > 0 {
		// The Session identity reads parse metadata as jsonb, which cannot
		// hold U+0000, and JSON encoding would replace invalid UTF-8.
		for key, value := range msg.Metadata {
			for _, s := range [2]string{key, value} {
				if !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
					return encodedMessage{}, storagev1.ValidationErrorf("message metadata is not valid UTF-8 without U+0000")
				}
			}
		}
		data, err := json.Marshal(msg.Metadata)
		if err != nil {
			return encodedMessage{}, storagev1.ValidationErrorf("encode message metadata: %v", err)
		}
		encoded.metadata = string(data)
	}
	created := msg.Timestamp.UTC()
	if msg.Timestamp.IsZero() {
		created = now
	}
	var err error
	if encoded.createdAt, err = encodeTime(created); err != nil {
		return encodedMessage{}, err
	}
	if encoded.id == "" {
		var random [16]byte
		if _, err := rand.Read(random[:]); err != nil {
			return encodedMessage{}, fmt.Errorf("generate a session message ID: %w", err)
		}
		encoded.id = "local:" + hex.EncodeToString(random[:])
	}
	return encoded, nil
}

// insertSessionMessageStatement inserts one message unless its ID or its
// order is already in the transcript, and returns one row for an inserted
// message, the stored message for an ID already there, and no row for an
// order that another message holds. A message without an order ($4 not
// positive) takes the next even order after the transcript's last, which
// includes the messages the statements before it inserted.
const insertSessionMessageStatement = `WITH inserted AS (
		INSERT INTO session_messages (namespace, session_name, message_id, sort_order, role,
			content, name, input, tool_calls, tool_call_id, source_type, source_ref, metadata_json, created_at)
		SELECT $1, $2, $3, CASE WHEN $4::bigint > 0 THEN $4::bigint ELSE COALESCE(max(sort_order), 0) + 2 END,
			$5, $6, $7, $8, $9, $10, $11, $12, $13, $14
		FROM session_messages WHERE namespace = $1 AND session_name = $2
		ON CONFLICT DO NOTHING
		RETURNING sort_order
	)
	SELECT true, sort_order, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
		NULL::text, NULL::text, NULL::text
	FROM inserted
	UNION ALL
	SELECT false, sort_order, role, content, name, input, tool_calls, tool_call_id, source_type, source_ref,
		metadata_json, created_at::text
	FROM session_messages
	WHERE namespace = $1 AND session_name = $2 AND message_id = $3 AND NOT EXISTS (SELECT 1 FROM inserted)`

// insertSessionMessages inserts the messages not already stored and returns
// how many it inserted. A message without an order takes the next even
// order after the transcript's last. The caller holds the Session's row.
//
// The messages go to the database in one round trip, each as its own
// statement, and are judged in order: a message stored already is accepted
// when the stored one matches it.
func insertSessionMessages(
	ctx context.Context, tx pgx.Tx, namespace, name string, messages []storagev1.SessionMessage, now time.Time,
) (int, error) {
	if len(messages) == 0 {
		return 0, nil
	}
	// A message that cannot be encoded is refused after the messages before
	// it have been judged, as when each was sent on its own.
	var encodeErr error
	encoded := make([]encodedMessage, 0, len(messages))
	batch := &pgx.Batch{}
	for _, msg := range messages {
		next, err := encodeSessionMessage(msg, now)
		if err != nil {
			encodeErr = err
			break
		}
		encoded = append(encoded, next)
		batch.Queue(insertSessionMessageStatement,
			namespace, name, next.id, next.order, msg.Role, msg.Content, next.name, next.input,
			next.toolCalls, next.toolCallID, msg.SourceType, msg.SourceRef, next.metadata, next.createdAt)
	}
	inserted := 0
	if len(encoded) > 0 {
		results := tx.SendBatch(ctx, batch)
		for i := range encoded {
			added, err := readInsertedSessionMessage(results, namespace, name, messages[i], encoded[i])
			if err != nil {
				_ = results.Close()
				return 0, err
			}
			if added {
				inserted++
			}
		}
		if err := results.Close(); err != nil {
			return 0, fmt.Errorf("append to session %s/%s: %w", namespace, name, err)
		}
	}
	if encodeErr != nil {
		return 0, encodeErr
	}
	return inserted, nil
}

// readInsertedSessionMessage reads the next result of a batch of
// insertSessionMessageStatement and reports whether it inserted msg. A
// message that the insert found stored already is accepted when the stored
// one matches it: it is ErrDuplicateMismatch when its ID holds other
// content, and ErrConflict when its order belongs to another message.
func readInsertedSessionMessage(
	results pgx.BatchResults, namespace, name string, msg storagev1.SessionMessage, encoded encodedMessage,
) (bool, error) {
	var inserted bool
	var order int64
	var role, content, sourceType, sourceRef, metadata, createdAt *string
	var storedName, input, toolCalls, toolCallID *string
	err := results.QueryRow().Scan(&inserted, &order, &role, &content, &storedName, &input, &toolCalls, &toolCallID,
		&sourceType, &sourceRef, &metadata, &createdAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, storagev1.ConflictErrorf("transcript order %d of session %s/%s holds another message", encoded.order, namespace, name)
	}
	if err != nil {
		return false, fmt.Errorf("append to session %s/%s: %w", namespace, name, err)
	}
	if inserted {
		return true, nil
	}
	matches := (msg.Order <= 0 || order == msg.Order) && equalOptional(role, &msg.Role) && equalOptional(content, &msg.Content) &&
		equalOptional(storedName, encoded.name) && equalOptional(input, encoded.input) &&
		equalOptional(toolCalls, encoded.toolCalls) && equalOptional(toolCallID, encoded.toolCallID) &&
		equalOptional(sourceType, &msg.SourceType) && equalOptional(sourceRef, &msg.SourceRef) &&
		equalOptional(metadata, &encoded.metadata) &&
		(msg.Timestamp.IsZero() || equalOptional(createdAt, &encoded.createdAt))
	if !matches {
		return false, fmt.Errorf("%w: session message %q of session %s/%s was stored with other content",
			storagev1.ErrDuplicateMismatch, encoded.id, namespace, name)
	}
	return false, nil
}

func equalOptional(stored, want *string) bool {
	if want == nil {
		return stored == nil
	}
	return stored != nil && *stored == *want
}

func nilIfEmpty(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// LoadTranscript implements storagev1.SessionStore: the latest maxMessages
// messages, or all of them for zero, in logical order.
func (s *Store) LoadTranscript(ctx context.Context, namespace, name string, maxMessages int) ([]storagev1.SessionMessage, error) {
	var messages []storagev1.SessionMessage
	err := s.read(ctx, "LoadTranscript", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		var err error
		messages, err = loadTranscript(ctx, tx, namespace, name, 0, maxMessages)
		return err
	})
	return messages, err
}

// LoadTranscriptThrough implements storagev1.SessionStore: as LoadTranscript,
// ending at the message with ID throughMessageID.
func (s *Store) LoadTranscriptThrough(
	ctx context.Context, namespace, name, throughMessageID string, maxMessages int,
) ([]storagev1.SessionMessage, error) {
	var messages []storagev1.SessionMessage
	err := s.read(ctx, "LoadTranscriptThrough", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		var throughOrder int64
		// The hidden identity anchor is no transcript message, so it is no
		// cutoff either.
		err := tx.QueryRow(ctx, `SELECT sort_order FROM session_messages
			WHERE namespace = $1 AND session_name = $2 AND message_id = $3 AND source_type <> $4`,
			namespace, name, throughMessageID, storagev1.SessionSoulAnchorSource).Scan(&throughOrder)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read message %q of session %s/%s: %w", throughMessageID, namespace, name, err)
		}
		messages, err = loadTranscript(ctx, tx, namespace, name, throughOrder, maxMessages)
		return err
	})
	return messages, err
}

const sessionMessageColumns = `message_id, sort_order, role, content, name, input, tool_calls, tool_call_id,
	source_type, source_ref, metadata_json, created_at`

// loadTranscript reads a Session's transcript in logical order, through
// throughOrder when it is positive, keeping the latest maxMessages when that
// is positive. The Session's identity anchor is left out.
func loadTranscript(
	ctx context.Context, tx pgx.Tx, namespace, name string, throughOrder int64, maxMessages int,
) ([]storagev1.SessionMessage, error) {
	query := `SELECT ` + sessionMessageColumns + ` FROM session_messages
		WHERE namespace = $1 AND session_name = $2 AND source_type <> $3 AND ($4::bigint <= 0 OR sort_order <= $4::bigint)
		ORDER BY sort_order`
	args := []any{namespace, name, storagev1.SessionSoulAnchorSource, throughOrder}
	if maxMessages > 0 {
		query = `SELECT ` + sessionMessageColumns + ` FROM (
			SELECT ` + sessionMessageColumns + ` FROM session_messages
			WHERE namespace = $1 AND session_name = $2 AND source_type <> $3 AND ($4::bigint <= 0 OR sort_order <= $4::bigint)
			ORDER BY sort_order DESC LIMIT $5) AS latest
			ORDER BY sort_order`
		args = append(args, maxMessages)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read the transcript of session %s/%s: %w", namespace, name, err)
	}
	defer rows.Close()
	var messages []storagev1.SessionMessage
	for rows.Next() {
		msg, err := scanSessionMessage(rows)
		if err != nil {
			return nil, err
		}
		messages = append(messages, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the transcript of session %s/%s: %w", namespace, name, err)
	}
	return messages, nil
}

func scanSessionMessage(rows pgx.Rows) (storagev1.SessionMessage, error) {
	var msg storagev1.SessionMessage
	var name, input, toolCalls, toolCallID *string
	var metadata, createdAt string
	if err := rows.Scan(&msg.ID, &msg.Order, &msg.Role, &msg.Content, &name, &input, &toolCalls, &toolCallID,
		&msg.SourceType, &msg.SourceRef, &metadata, &createdAt); err != nil {
		return msg, fmt.Errorf("read a session message: %w", err)
	}
	if name != nil {
		msg.Name = *name
	}
	if toolCallID != nil {
		msg.ToolCallID = *toolCallID
	}
	if input != nil && *input != "" {
		if err := json.Unmarshal([]byte(*input), &msg.Input); err != nil {
			return msg, fmt.Errorf("decode the input of session message %q: %w", msg.ID, err)
		}
	}
	if toolCalls != nil && *toolCalls != "" {
		decoder := json.NewDecoder(strings.NewReader(*toolCalls))
		decoder.UseNumber()
		if err := decoder.Decode(&msg.ToolCalls); err != nil {
			return msg, fmt.Errorf("decode the tool calls of session message %q: %w", msg.ID, err)
		}
	}
	if metadata != "" && metadata != "{}" {
		if err := json.Unmarshal([]byte(metadata), &msg.Metadata); err != nil {
			return msg, fmt.Errorf("decode the metadata of session message %q: %w", msg.ID, err)
		}
	}
	var err error
	msg.Timestamp, err = decodeTime(createdAt)
	return msg, err
}

// Transcript search limits, as in the SQLite engine.
const (
	defaultTranscriptLimit      = 10
	maxTranscriptLimit          = 50
	defaultTranscriptSnippetLen = 360
	maxTranscriptSnippetLen     = 1000
)

// SearchTranscript implements storagev1.SessionStore. Every term of the
// query must occur in a message's content, compared after lowercasing ASCII
// letters, as the SQLite engine compares them.
func (s *Store) SearchTranscript(
	ctx context.Context, filter storagev1.TranscriptSearchFilter,
) ([]storagev1.TranscriptSearchResult, error) {
	if strings.TrimSpace(filter.Namespace) == "" {
		return nil, storagev1.ValidationErrorf("namespace is required")
	}
	query, args := transcriptSearchQuery(filter)
	searchTerm := strings.TrimSpace(filter.Query)
	snippetTerm := searchTerm
	if terms := transcriptSearchTerms(searchTerm); len(terms) > 0 {
		snippetTerm = terms[0]
	}
	snippetLen := boundedLimit(filter.MaxSnippetLength, defaultTranscriptSnippetLen, maxTranscriptSnippetLen)
	var results []storagev1.TranscriptSearchResult
	err := s.read(ctx, "SearchTranscript", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		results = nil
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("search transcripts: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var result storagev1.TranscriptSearchResult
			var content, createdAt string
			if err := rows.Scan(&result.MessageID, &result.StableMessageID, &result.SessionName, &result.Role,
				&result.Name, &content, &createdAt); err != nil {
				return fmt.Errorf("read a transcript search result: %w", err)
			}
			if result.CreatedAt, err = decodeTime(createdAt); err != nil {
				return err
			}
			result.Snippet = buildSnippet(content, snippetTerm, snippetLen)
			results = append(results, result)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("search transcripts: %w", err)
		}
		return nil
	})
	return results, err
}

// transcriptSearchQuery builds the search. History bounds limit each named
// Session to its latest messages through a message, ranked over the whole
// logical history before any other filter; bounds on one Session intersect.
func transcriptSearchQuery(filter storagev1.TranscriptSearchFilter) (string, []any) {
	var query strings.Builder
	args := []any{filter.Namespace, storagev1.SessionTypeGateway}
	arg := func(value any) string {
		args = append(args, value)
		return fmt.Sprintf("$%d", len(args))
	}
	bounded := len(filter.HistoryBounds) > 0
	if bounded {
		names := make([]string, len(filter.HistoryBounds))
		limits := make([]int64, len(filter.HistoryBounds))
		through := make([]string, len(filter.HistoryBounds))
		for i, bound := range filter.HistoryBounds {
			names[i], limits[i], through[i] = bound.SessionName, int64(bound.MaxMessages), bound.ThroughMessageID
		}
		query.WriteString(`WITH bounds AS (
				SELECT bound_id, session_name, max_messages, through_message_id
				FROM unnest(` + arg(names) + `::text[], ` + arg(limits) + `::bigint[], ` + arg(through) + `::text[])
					WITH ORDINALITY AS bound (session_name, max_messages, through_message_id, bound_id)
			), bounded_history AS (
				SELECT bound.bound_id, history.id,
					row_number() OVER (PARTITION BY bound.bound_id ORDER BY history.sort_order DESC, history.id DESC) AS position
				FROM bounds AS bound
				JOIN session_messages AS history
					ON history.namespace = $1 AND history.session_name = bound.session_name COLLATE "C"
				WHERE bound.through_message_id = '' OR history.sort_order <= (
					SELECT cutoff.sort_order FROM session_messages AS cutoff
					WHERE cutoff.namespace = history.namespace AND cutoff.session_name = history.session_name
						AND cutoff.message_id = bound.through_message_id COLLATE "C")
			) `)
	}
	source := transcriptSearchNewestFirst
	if bounded || filter.SessionName != "" || len(compactStrings(filter.SessionNames)) > 0 {
		source = transcriptSearchOfSessions
	}
	query.WriteString(`SELECT message.id, message.message_id, message.session_name, message.role,
			COALESCE(message.name, '') AS name, message.content, message.created_at
		FROM ` + source + ` AND message.content <> ''`)
	if bounded {
		query.WriteString(` AND NOT EXISTS (
			SELECT 1 FROM bounds AS bound
			WHERE bound.session_name = message.session_name COLLATE "C" AND NOT EXISTS (
				SELECT 1 FROM bounded_history AS permitted
				WHERE permitted.bound_id = bound.bound_id AND permitted.id = message.id
					AND (bound.max_messages <= 0 OR permitted.position <= bound.max_messages)))`)
	}
	for _, term := range transcriptSearchTerms(strings.TrimSpace(filter.Query)) {
		// The SQLite engine's LIKE has no escape character; neither does this
		// one.
		query.WriteString(` AND lower(message.content) LIKE ` + arg("%"+strings.ToLower(term)+"%") + ` ESCAPE ''`)
	}
	if filter.SessionName != "" {
		query.WriteString(` AND message.session_name = ` + arg(filter.SessionName))
	}
	if names := compactStrings(filter.SessionNames); len(names) > 0 {
		query.WriteString(` AND message.session_name = ANY(` + arg(names) + `::text[])`)
	}
	if filter.ExcludeSessionName != "" {
		query.WriteString(` AND message.session_name <> ` + arg(filter.ExcludeSessionName))
	}
	if roles := compactStrings(filter.Roles); len(roles) > 0 {
		query.WriteString(` AND message.role = ANY(` + arg(roles) + `::text[])`)
	}
	query.WriteString(` ORDER BY message.created_at DESC, message.id DESC LIMIT ` +
		arg(boundedLimit(filter.Limit, defaultTranscriptLimit, maxTranscriptLimit)))
	return query.String(), args
}

// Where a search reads its messages, with the conditions every search has:
// the namespace, $1, and no Session of the gateway's type, $2.
const (
	// transcriptSearchOfSessions is for a search that names its Sessions,
	// which finds their messages by the Session.
	transcriptSearchOfSessions = `session_messages AS message
		JOIN sessions AS session ON session.namespace = message.namespace AND session.name = message.session_name
		WHERE message.namespace = $1 AND session.session_type <> $2`
	// transcriptSearchNewestFirst is for a search of the whole namespace. It
	// reads the messages in the order of the results, which is the order of
	// the index session_messages_search, so it ends at the last result and
	// reads every message only for a term with fewer matches than the limit.
	// PostgreSQL cannot estimate how many messages match a term, and given the
	// choice it reads and sorts them all. The inner LIMIT, which is no limit,
	// takes the choice away: conditions stay outside it, and a limit of
	// unknown size is planned for its first rows, from the index. The
	// Session's type is looked up for each match, not joined, because a join
	// may lose the order.
	transcriptSearchNewestFirst = `(SELECT * FROM session_messages WHERE namespace = $1
			ORDER BY created_at DESC, id DESC LIMIT (SELECT 9223372036854775807)) AS message
		WHERE (SELECT session.session_type FROM sessions AS session
			WHERE session.namespace = message.namespace AND session.name = message.session_name) <> $2`
)

// transcriptSearchTerms splits a query into terms at whitespace, keeping a
// quoted phrase whole.
func transcriptSearchTerms(query string) []string {
	var terms []string
	var b strings.Builder
	inQuote := rune(0)
	flush := func() {
		if term := strings.TrimSpace(b.String()); term != "" {
			terms = append(terms, term)
		}
		b.Reset()
	}
	for _, r := range query {
		if inQuote != 0 {
			if r == inQuote {
				flush()
				inQuote = 0
				continue
			}
			b.WriteRune(r)
			continue
		}
		switch {
		case r == '\'' || r == '"':
			flush()
			inQuote = r
		case unicode.IsSpace(r):
			flush()
		default:
			b.WriteRune(r)
		}
	}
	flush()
	return compactStrings(terms)
}

// compactStrings trims values and drops empty ones and repeats that differ
// only in case.
func compactStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		key := strings.ToLower(value)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, value)
	}
	return out
}

func boundedLimit(limit, def, maximum int) int {
	if limit <= 0 {
		return def
	}
	return min(limit, maximum)
}

// buildSnippet returns content with its whitespace collapsed, cut to maxLen
// runes around the first occurrence of term, as the SQLite engine cuts it,
// except that it finds the occurrence by rune rather than by byte, which
// differ when lowercasing changes a letter's byte width.
func buildSnippet(content, term string, maxLen int) string {
	content = strings.Join(strings.Fields(content), " ")
	length := utf8.RuneCountInString(content)
	if maxLen <= 0 || length <= maxLen {
		return content
	}
	idx := -1
	lowerContent := strings.ToLower(content)
	term = strings.ToLower(strings.TrimSpace(term))
	if term != "" {
		idx = strings.Index(lowerContent, term)
		if idx < 0 {
			for token := range strings.FieldsSeq(term) {
				if len(token) < 3 {
					continue
				}
				if idx = strings.Index(lowerContent, token); idx >= 0 {
					break
				}
			}
		}
	}
	if idx < 0 {
		return content[:runeOffset(content, maxLen)] + "…"
	}
	// strings.ToLower maps each rune to one rune, perhaps of another byte width,
	// so the match starts at the same rune in content as in lowerContent.
	center := utf8.RuneCountInString(lowerContent[:idx])
	start := max(center-maxLen/3, 0)
	end := start + maxLen
	if end > length {
		end = length
		start = max(end-maxLen, 0)
	}
	from := runeOffset(content, start)
	snippet := content[from : from+runeOffset(content[from:], end-start)]
	if start > 0 {
		snippet = "…" + snippet
	}
	if end < length {
		snippet += "…"
	}
	return snippet
}

// runeOffset returns the offset in s of its rune at index, or the length of
// s when it has no more than index runes.
func runeOffset(s string, index int) int {
	for offset := range s {
		if index == 0 {
			return offset
		}
		index--
	}
	return len(s)
}
