package pgstore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// Repository monitor lists page by key: the cursor is the sort key of the
// page's last record, so a page deep in a list costs what the first one
// does. The SQLite engine's cursor is a row offset. Either is opaque to a
// caller, and neither engine reads the other's.
const (
	defaultMonitorPage = 20
	maxMonitorPage     = 200
	// maxPagePresize bounds the room a list makes for a page before it has
	// read a row, whatever limit the caller asked for.
	maxPagePresize = 256
)

func monitorPageLimit(limit int) int {
	if limit <= 0 {
		return defaultMonitorPage
	}
	return min(limit, maxMonitorPage)
}

func invalidCursor() error { return storagev1.ValidationErrorf("invalid cursor") }

// pageKey is the sort key a page starts after: the time its list orders by,
// as an orka_time, and what breaks the ties of records with that time.
type pageKey struct {
	at   string
	ties []string
}

// encodePageCursor returns the cursor of the page after a record with this
// sort key. Several tie-breakers travel as one JSON array.
func encodePageCursor(at time.Time, ties ...string) (string, error) {
	encodedAt, err := encodeTime(at)
	if err != nil {
		return "", err
	}
	if len(ties) == 1 {
		return encodeKeysetCursor(encodedAt, ties[0]), nil
	}
	packed, err := json.Marshal(ties)
	if err != nil {
		return "", fmt.Errorf("encode a page cursor: %w", err)
	}
	return encodeKeysetCursor(encodedAt, string(packed)), nil
}

// decodePageCursor reads a cursor of a list with this many tie-breakers. It
// returns nil for the first page, and ErrValidation for anything
// encodePageCursor did not produce for such a list: an offset of the SQLite
// engine, or the cursor of a list ordered by other keys.
func decodePageCursor(cursor string, ties int) (*pageKey, error) {
	if cursor == "" {
		return nil, nil
	}
	at, rest, err := decodeCursorParts(cursor)
	if err != nil {
		return nil, err
	}
	if _, err := decodeTime(at); err != nil {
		return nil, invalidCursor()
	}
	key := &pageKey{at: at, ties: []string{rest}}
	if ties != 1 {
		key.ties = nil
		if err := json.Unmarshal([]byte(rest), &key.ties); err != nil || len(key.ties) != ties {
			return nil, invalidCursor()
		}
	}
	return key, nil
}

// decodeCursorParts reads the two parts encodeKeysetCursor wrote, and
// refuses anything else with ErrValidation.
func decodeCursorParts(cursor string) (string, string, error) {
	encoded, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", "", invalidCursor()
	}
	var parts []string
	if err := json.Unmarshal(encoded, &parts); err != nil || len(parts) != 2 {
		return "", "", invalidCursor()
	}
	return parts[0], parts[1], nil
}

// keysetColumn is one column of a list's order.
type keysetColumn struct {
	name string
	desc bool
}

// parseKeysetOrder reads an ORDER BY list of plain columns, each ascending
// or marked DESC.
func parseKeysetOrder(orderBy string) ([]keysetColumn, error) {
	var columns []keysetColumn
	for part := range strings.SplitSeq(orderBy, ",") {
		name, desc := strings.CutSuffix(strings.TrimSpace(part), " DESC")
		if name == "" || strings.Trim(name, "abcdefghijklmnopqrstuvwxyz_") != "" {
			return nil, fmt.Errorf("order %q is not a list of columns", orderBy)
		}
		columns = append(columns, keysetColumn{name: name, desc: desc})
	}
	if len(columns) < 2 {
		return nil, fmt.Errorf("order %q has no tie-breaker", orderBy)
	}
	return columns, nil
}

// keysetCondition returns the condition that keeps the rows after the key
// bound to placeholders, in the order of columns. Columns of one direction
// compare as a row, which bounds the scan of an index in that order. Where
// the direction changes, the column before the change bounds the scan and
// the rest decide among the rows that tie on it.
func keysetCondition(columns []keysetColumn, placeholders []string) string {
	op := ">"
	if columns[0].desc {
		op = "<"
	}
	first := columns[0].name
	if len(columns) == 1 {
		return first + " " + op + " " + placeholders[0]
	}
	oneDirection := true
	names := make([]string, len(columns))
	for i, column := range columns {
		names[i] = column.name
		oneDirection = oneDirection && column.desc == columns[0].desc
	}
	if oneDirection {
		return "(" + strings.Join(names, ", ") + ") " + op + " (" + strings.Join(placeholders, ", ") + ")"
	}
	return first + " " + op + "= " + placeholders[0] + " AND (" + first + " " + op + " " + placeholders[0] +
		" OR " + keysetCondition(columns[1:], placeholders[1:]) + ")"
}

// monitorPageKey returns the sort key of a listed monitor record: the time
// its list orders by, then what breaks ties, in the list's order.
func monitorPageKey(record any) (time.Time, []string, bool) {
	switch r := record.(type) {
	case *storagev1.MonitorRun:
		return r.StartedAt, []string{r.ID}, true
	case *storagev1.MonitorItem:
		return r.UpdatedAt, []string{r.ItemKey, r.MonitorName, r.Kind}, true
	case *storagev1.WorkAction:
		return r.UpdatedAt, []string{r.ID}, true
	case *storagev1.ImplementationJob:
		return r.UpdatedAt, []string{r.ID}, true
	case *storagev1.ReviewPublishRecord:
		return r.UpdatedAt, []string{r.ID}, true
	case *storagev1.RepairJob:
		return r.UpdatedAt, []string{r.ID}, true
	case *storagev1.ActionRecord:
		return r.CreatedAt, []string{r.ID}, true
	case *storagev1.ReviewRecord:
		return r.CreatedAt, []string{r.ID}, true
	case *storagev1.CommandEvent:
		return r.CreatedAt, []string{r.ID}, true
	case *storagev1.GitHubMutationRecord:
		return r.CreatedAt, []string{r.ID}, true
	case *storagev1.MonitorEvent:
		return r.CreatedAt, []string{r.ID}, true
	}
	return time.Time{}, nil, false
}

// trailingColumns scans a row whose select list ends in columns the
// record's own scan does not read, such as a sort key the record does not
// carry.
type trailingColumns struct {
	row  rowScanner
	more []any
}

func (t trailingColumns) Scan(dest ...any) error {
	return t.row.Scan(append(slices.Clip(dest), t.more...)...)
}

// monitorQuery builds one SELECT over a monitor table and its arguments.
type monitorQuery struct {
	sql  strings.Builder
	args []any
}

// newMonitorQuery starts a query of the rows of one namespace.
func newMonitorQuery(selectSQL, namespace string) *monitorQuery {
	q := &monitorQuery{}
	q.sql.WriteString(selectSQL)
	q.sql.WriteString(" WHERE monitor_namespace = " + q.arg(namespace))
	return q
}

// arg adds an argument and returns its placeholder.
func (q *monitorQuery) arg(value any) string {
	q.args = append(q.args, value)
	return "$" + strconv.Itoa(len(q.args))
}

// monitorFilter adds an equality condition unless value is its zero value.
func monitorFilter[T comparable](q *monitorQuery, column string, value T) {
	var zero T
	if value == zero {
		return
	}
	q.sql.WriteString(" AND " + column + " = " + q.arg(value))
}

// rowScanner is a pgx.Row or pgx.Rows.
type rowScanner interface {
	Scan(dest ...any) error
}

// readMonitorRecord reads the one row q selects, or ErrNotFound.
func readMonitorRecord[T any](ctx context.Context, s *Store, method string, scan func(rowScanner) (T, error),
	query string, args ...any,
) (*T, error) {
	var value T
	err := s.read(ctx, method, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		value, err = scan(tx.QueryRow(ctx, query, args...))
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

// readMonitorPage reads the page of q after cursor in orderBy order, a time
// column and then the columns that break its ties, and returns the cursor of
// the next page, or "" after a short page.
func readMonitorPage[T any](ctx context.Context, s *Store, method string, q *monitorQuery, orderBy, cursor string,
	limit int, scan func(rowScanner) (T, error),
) ([]T, string, error) {
	order, err := parseKeysetOrder(orderBy)
	if err != nil {
		return nil, "", fmt.Errorf("%s: %w", method, err)
	}
	after, err := decodePageCursor(cursor, len(order)-1)
	if err != nil {
		return nil, "", err
	}
	limit = monitorPageLimit(limit)
	if after != nil {
		placeholders := make([]string, 0, len(order))
		placeholders = append(placeholders, q.arg(after.at))
		for _, tie := range after.ties {
			placeholders = append(placeholders, q.arg(tie))
		}
		q.sql.WriteString(" AND " + keysetCondition(order, placeholders))
	}
	q.sql.WriteString(" ORDER BY " + orderBy + " LIMIT " + q.arg(int64(limit)))
	var values []T
	err = s.read(ctx, method, func(ctx context.Context, tx pgx.Tx) error {
		values = nil
		rows, err := tx.Query(ctx, q.sql.String(), q.args...)
		if err != nil {
			return fmt.Errorf("%s: %w", method, err)
		}
		defer rows.Close()
		for rows.Next() {
			value, err := scan(rows)
			if err != nil {
				return fmt.Errorf("%s: %w", method, err)
			}
			if values == nil {
				values = make([]T, 0, min(limit, maxPagePresize))
			}
			values = append(values, value)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, "", err
	}
	if len(values) < limit {
		return values, "", nil
	}
	at, ties, ok := monitorPageKey(&values[limit-1])
	if !ok || len(ties) != len(order)-1 {
		return nil, "", fmt.Errorf("%s: a %T has no sort key for order %q", method, values[limit-1], orderBy)
	}
	next, err := encodePageCursor(at, ties...)
	if err != nil {
		return nil, "", fmt.Errorf("%s: %w", method, err)
	}
	return values, next, nil
}

// timeColumn scans an orka_time into a time.Time.
type timeColumn struct{ t *time.Time }

func (c timeColumn) Scan(src any) error {
	text, err := columnText(src)
	if err != nil {
		return err
	}
	*c.t, err = decodeTime(text)
	return err
}

// optionalTimeColumn scans a nullable orka_time into a *time.Time.
type optionalTimeColumn struct{ t **time.Time }

func (c optionalTimeColumn) Scan(src any) error {
	if src == nil {
		*c.t = nil
		return nil
	}
	text, err := columnText(src)
	if err != nil {
		return err
	}
	t, err := decodeTime(text)
	if err != nil {
		return err
	}
	*c.t = &t
	return nil
}

func columnText(src any) (string, error) {
	switch value := src.(type) {
	case string:
		return value, nil
	case []byte:
		return string(value), nil
	default:
		return "", fmt.Errorf("an orka_time column holds %T", src)
	}
}

// timeArgs encodes the times of one statement, keeping the first error.
type timeArgs struct{ err error }

func (a *timeArgs) at(t time.Time) string {
	encoded, err := encodeTime(t)
	if err != nil && a.err == nil {
		a.err = err
	}
	return encoded
}

func (a *timeArgs) optional(t *time.Time) *string {
	encoded, err := encodeOptionalTime(t)
	if err != nil && a.err == nil {
		a.err = err
	}
	return encoded
}

// conflictOnUnique reports a unique violation of a record's own keys as
// ErrConflict. Every other error passes through unchanged, so a
// serialization failure is still retried.
func conflictOnUnique(err error, what string) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == codeUniqueViolation &&
		pgErr.ConstraintName != "operation_receipts_pkey" {
		return storagev1.ConflictErrorf("%s: %s", what, pgErr.ConstraintName)
	}
	return err
}

// insertRecord runs an INSERT ... ON CONFLICT DO NOTHING and refuses with
// ErrConflict a record that one of its table's keys already holds.
func insertRecord(ctx context.Context, tx pgx.Tx, what, statement string, args ...any) error {
	tag, err := tx.Exec(ctx, statement+` ON CONFLICT DO NOTHING`, args...)
	if err != nil {
		return fmt.Errorf("create %s: %w", what, err)
	}
	if tag.RowsAffected() != 1 {
		return storagev1.ConflictErrorf("%s conflicts with a stored one", what)
	}
	return nil
}

// updateRecord runs an UPDATE of one record and returns ErrNotFound when it
// matched none, if mustExist.
func updateRecord(ctx context.Context, tx pgx.Tx, what string, mustExist bool, statement string, args ...any) error {
	tag, err := tx.Exec(ctx, statement, args...)
	if err != nil {
		if conflict := conflictOnUnique(err, what); conflict != err {
			return conflict
		}
		return fmt.Errorf("update %s: %w", what, err)
	}
	if mustExist && tag.RowsAffected() == 0 {
		return storagev1.ErrNotFound
	}
	return nil
}

// writeRecord runs a write of one record that fills defaults and times into
// the record its caller passed. prepare validates a copy of the record and
// fills what follows from the request alone; fill sets what follows from the
// write's database time. The receipt keeps only that time, so a replay
// writes back what the original write did without keeping the record's
// content. body stores the prepared record; it may run more than once.
func writeRecord[T any](ctx context.Context, s *Store, method string, record *T, prepare func(*T) error,
	fill func(*T, time.Time), body func(context.Context, pgx.Tx, *T) error,
) error {
	if record == nil {
		return storagev1.ValidationErrorf("%s requires a record", method)
	}
	request := *record
	now, err := writeOperation(ctx, s, method, nil, func(ctx context.Context, tx pgx.Tx, now time.Time) (time.Time, error) {
		prepared := request
		if err := prepare(&prepared); err != nil {
			return time.Time{}, err
		}
		fill(&prepared, now)
		return now, body(ctx, tx, &prepared)
	})
	if err != nil {
		return err
	}
	if err := prepare(record); err != nil {
		return err
	}
	fill(record, now)
	return nil
}

// noPreparation is the prepare step of a record that needs none.
func noPreparation[T any](*T) error { return nil }
