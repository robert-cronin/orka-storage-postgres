package pgstore

import (
	"encoding/base64"
	"maps"
	"strings"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

var cursorTime = time.Date(2030, 1, 2, 3, 4, 5, 678, time.UTC)

func rawCursor(json string) string { return base64.RawURLEncoding.EncodeToString([]byte(json)) }

// malformedCursors are refused by every keyset list: the suite's two, the
// row offsets the SQLite engine and this adapter's earlier builds issued,
// and cursors that decode but hold no sort key.
var malformedCursors = map[string]string{
	"the suite's text":          "not-a-cursor",
	"the suite's number":        "-1",
	"an offset":                 "40",
	"a deep offset":             "2450",
	"an offset of five digits":  "12345",
	"padding":                   "WyJhIiwiYiJd==",
	"not JSON":                  rawCursor(`hello`),
	"an object":                 rawCursor(`{"at":"x"}`),
	"a number":                  rawCursor(`40`),
	"null":                      rawCursor(`null`),
	"one part":                  rawCursor(`["2030-01-02T03:04:05.000000678Z"]`),
	"three parts":               rawCursor(`["2030-01-02T03:04:05.000000678Z","a","b"]`),
	"a number for a part":       rawCursor(`["2030-01-02T03:04:05.000000678Z",7]`),
	"no time":                   rawCursor(`["","a"]`),
	"a time of another layout":  rawCursor(`["2030-01-02T03:04:05Z","a"]`),
	"a time that is not a date": rawCursor(`["2030-02-30T03:04:05.000000678Z","a"]`),
	"a scan run cursor":         encodeKeysetCursor("17", ""),
	"a sealed record cursor":    encodeKeysetCursor("task-uid", "digest"),
}

func TestPageCursorRoundTrips(t *testing.T) {
	cursor, err := encodePageCursor(cursorTime, "id-1")
	require.NoError(t, err)
	require.Equal(t, encodeKeysetCursor("2030-01-02T03:04:05.000000678Z", "id-1"), cursor,
		"a time and one tie-breaker are the two parts of a keyset cursor")
	key, err := decodePageCursor(cursor, 1)
	require.NoError(t, err)
	require.Equal(t, &pageKey{at: "2030-01-02T03:04:05.000000678Z", ties: []string{"id-1"}}, key)

	for _, ties := range [][]string{{""}, {`["a","b","c"]`}, {"a", "b", "c"}, {"", "", ""}, {`quo"te`, "<&>", "é\U0001F600"}} {
		cursor, err := encodePageCursor(cursorTime, ties...)
		require.NoError(t, err)
		key, err := decodePageCursor(cursor, len(ties))
		require.NoError(t, err)
		require.Equal(t, ties, key.ties)
		require.Equal(t, "2030-01-02T03:04:05.000000678Z", key.at)
	}

	first, err := decodePageCursor("", 1)
	require.NoError(t, err)
	require.Nil(t, first, "no cursor is the first page")
	_, err = encodePageCursor(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), "id")
	require.ErrorIs(t, err, storagev1.ErrValidation)
}

func TestMalformedPageCursorsAreValidationErrors(t *testing.T) {
	for name, cursor := range malformedCursors {
		for _, ties := range []int{1, 3} {
			_, err := decodePageCursor(cursor, ties)
			require.ErrorIs(t, err, storagev1.ErrValidation, "%s, read with %d tie-breakers", name, ties)
		}
	}
	one, err := encodePageCursor(cursorTime, "id-1")
	require.NoError(t, err)
	_, err = decodePageCursor(one, 3)
	require.ErrorIs(t, err, storagev1.ErrValidation, "a list with three tie-breakers refuses the cursor of a list with one")
	two, err := encodePageCursor(cursorTime, "a", "b")
	require.NoError(t, err)
	_, err = decodePageCursor(two, 3)
	require.ErrorIs(t, err, storagev1.ErrValidation)
}

func TestScanRunCursor(t *testing.T) {
	before, err := decodeScanRunCursor("")
	require.NoError(t, err)
	require.Zero(t, before)
	before, err = decodeScanRunCursor(encodeKeysetCursor("17", ""))
	require.NoError(t, err)
	require.Equal(t, int64(17), before)

	refused := map[string]string{
		"a sequence of zero":      encodeKeysetCursor("0", ""),
		"a negative sequence":     rawCursor(`["-3",""]`),
		"a sequence out of range": encodeKeysetCursor("9223372036854775808", ""),
		"a second part":           encodeKeysetCursor("17", "x"),
	}
	timeCursor, err := encodePageCursor(cursorTime, "id-1")
	require.NoError(t, err)
	refused["a time cursor"] = timeCursor
	for name, cursor := range malformedCursors {
		if name != "a scan run cursor" {
			refused[name] = cursor
		}
	}
	for name, cursor := range refused {
		_, err := decodeScanRunCursor(cursor)
		require.ErrorIs(t, err, storagev1.ErrValidation, name)
	}
}

func TestRecommendedCursor(t *testing.T) {
	last := &storagev1.Finding{ID: "finding-1", UpdatedAt: cursorTime}
	cursor, err := encodeRecommendedCursor(findingRanks{severity: 4, validation: 0, confidence: 3}, last)
	require.NoError(t, err)
	ranks, key, err := decodeRecommendedCursor(cursor)
	require.NoError(t, err)
	require.Equal(t, findingRanks{severity: 4, validation: 0, confidence: 3}, ranks)
	require.Equal(t, &pageKey{at: "2030-01-02T03:04:05.000000678Z", ties: []string{"finding-1"}}, key)

	_, err = decodePageCursor(cursor, 1)
	require.ErrorIs(t, err, storagev1.ErrValidation, "the update-time order refuses a Recommended cursor")
	byTime, err := encodePageCursor(cursorTime, "finding-1")
	require.NoError(t, err)
	refused := map[string]string{
		"an update-time cursor": byTime,
		"two ranks":             encodeKeysetCursor("43", `["2030-01-02T03:04:05.000000678Z","a"]`),
		"a rank above four":     encodeKeysetCursor("453", `["2030-01-02T03:04:05.000000678Z","a"]`),
		"a rank that is a sign": encodeKeysetCursor("4-3", `["2030-01-02T03:04:05.000000678Z","a"]`),
		"no ID":                 encodeKeysetCursor("433", `["2030-01-02T03:04:05.000000678Z"]`),
		"no time":               encodeKeysetCursor("433", `["yesterday","a"]`),
		"a second part of text": encodeKeysetCursor("433", "finding-1"),
	}
	maps.Copy(refused, malformedCursors)
	for name, cursor := range refused {
		_, _, err := decodeRecommendedCursor(cursor)
		require.ErrorIs(t, err, storagev1.ErrValidation, name)
	}
}

// Every order a monitor list pages in has a condition that bounds an index
// scan: a row comparison in one direction, or a bound on the time with the
// tie-breakers deciding among its ties.
func TestKeysetConditions(t *testing.T) {
	for orderBy, want := range map[string]string{
		"created_at DESC, id DESC": "(created_at, id) < ($2, $3)",
		"updated_at DESC, id DESC": "(updated_at, id) < ($2, $3)",
		"started_at DESC, id DESC": "(started_at, id) < ($2, $3)",
		"started_at, id":           "(started_at, id) > ($2, $3)",
		"updated_at DESC, item_key, monitor_name, kind": "updated_at <= $2 AND (updated_at < $2 OR " +
			"(item_key, monitor_name, kind) > ($3, $4, $5))",
		"a, b DESC, c": "a >= $2 AND (a > $2 OR b <= $3 AND (b < $3 OR c > $4))",
	} {
		order, err := parseKeysetOrder(orderBy)
		require.NoError(t, err, orderBy)
		placeholders := make([]string, len(order))
		for i := range order {
			placeholders[i] = "$" + string(rune('2'+i))
		}
		require.Equal(t, want, keysetCondition(order, placeholders), orderBy)
	}
	for _, orderBy := range []string{"", "created_at DESC", "created_at DESC,", "lower(name), id", "created_at desc, id",
		"created_at ASC, id", "created_at DESC NULLS LAST, id", "a; DROP TABLE b, id"} {
		_, err := parseKeysetOrder(orderBy)
		require.Error(t, err, orderBy)
	}
}

// A listed monitor record's sort key is the time its list orders by and its
// tie-breakers, in order.
func TestMonitorPageKeys(t *testing.T) {
	created, updated, started := cursorTime, cursorTime.Add(time.Hour), cursorTime.Add(2*time.Hour)
	for _, c := range []struct {
		record any
		at     time.Time
		ties   []string
	}{
		{&storagev1.MonitorRun{ID: "id", StartedAt: started}, started, []string{"id"}},
		{&storagev1.MonitorItem{ItemKey: "key", MonitorName: "monitor", Kind: "kind", UpdatedAt: updated, LastSeenAt: created},
			updated, []string{"key", "monitor", "kind"}},
		{&storagev1.WorkAction{ID: "id", CreatedAt: created, UpdatedAt: updated}, updated, []string{"id"}},
		{&storagev1.ImplementationJob{ID: "id", CreatedAt: created, UpdatedAt: updated}, updated, []string{"id"}},
		{&storagev1.ReviewPublishRecord{ID: "id", CreatedAt: created, UpdatedAt: updated}, updated, []string{"id"}},
		{&storagev1.RepairJob{ID: "id", CreatedAt: created, UpdatedAt: updated}, updated, []string{"id"}},
		{&storagev1.ActionRecord{ID: "id", CreatedAt: created}, created, []string{"id"}},
		{&storagev1.ReviewRecord{ID: "id", CreatedAt: created}, created, []string{"id"}},
		{&storagev1.CommandEvent{ID: "id", CreatedAt: created}, created, []string{"id"}},
		{&storagev1.GitHubMutationRecord{ID: "id", CreatedAt: created}, created, []string{"id"}},
		{&storagev1.MonitorEvent{ID: "id", CreatedAt: created}, created, []string{"id"}},
	} {
		at, ties, ok := monitorPageKey(c.record)
		require.True(t, ok, "%T", c.record)
		require.Equal(t, c.at, at, "%T", c.record)
		require.Equal(t, c.ties, ties, "%T", c.record)
	}
	_, _, ok := monitorPageKey(&storagev1.RepositoryMonitorRecord{})
	require.False(t, ok)
	_, _, ok = monitorPageKey(storagev1.MonitorEvent{})
	require.False(t, ok, "a record is keyed through its pointer")
}

func TestTrailingColumnsLeaveTheRecordScanAlone(t *testing.T) {
	var a, b, extra int
	dest := make([]any, 2, 8)
	dest[0], dest[1] = &a, &b
	row := scanFunc(func(got ...any) error {
		require.Len(t, got, 3)
		*got[0].(*int), *got[1].(*int), *got[2].(*int) = 1, 2, 3
		return nil
	})
	require.NoError(t, trailingColumns{row: row, more: []any{&extra}}.Scan(dest...))
	require.Equal(t, []int{1, 2, 3}, []int{a, b, extra})
	require.Nil(t, dest[:3][2], "the caller's destinations are not written past their length")
}

type scanFunc func(dest ...any) error

func (f scanFunc) Scan(dest ...any) error { return f(dest...) }

func TestMalformedCursorNamesAreDistinct(t *testing.T) {
	seen := map[string]string{}
	for name, cursor := range malformedCursors {
		require.NotEmpty(t, cursor, name)
		if other, ok := seen[cursor]; ok {
			t.Fatalf("%s and %s are one cursor", name, other)
		}
		seen[cursor] = name
		require.False(t, strings.ContainsRune(cursor, ' '), name)
	}
}
