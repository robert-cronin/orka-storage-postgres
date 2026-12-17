package pgstore

import (
	"context"
	"io"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

func TestTimeRoundTripsExactly(t *testing.T) {
	for _, value := range []time.Time{
		{},
		time.Date(2026, time.March, 4, 5, 6, 7, 123456789, time.FixedZone("AEST", 10*60*60)),
		time.Date(1, time.January, 1, 0, 0, 0, 1, time.UTC),
		time.Date(9999, time.December, 31, 23, 59, 59, 999999999, time.UTC),
		time.Date(1677, time.September, 21, 0, 12, 43, 145224191, time.UTC),
	} {
		encoded, err := encodeTime(value)
		require.NoError(t, err)
		require.Len(t, encoded, len(timeLayout))
		decoded, err := decodeTime(encoded)
		require.NoError(t, err)
		require.True(t, value.Equal(decoded), "%s became %s", value, decoded)
		require.Equal(t, time.UTC, decoded.Location())
	}
}

func TestTimeTextOrderIsTimeOrder(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	times := make([]time.Time, 500)
	for i := range times {
		times[i] = time.Unix(random.Int64N(200_000_000_000)-62_135_596_800, random.Int64N(1_000_000_000)).
			In(time.FixedZone("offset", (random.IntN(27)-13)*3600))
	}
	encoded := make([]string, len(times))
	for i, value := range times {
		var err error
		encoded[i], err = encodeTime(value)
		require.NoError(t, err)
	}
	byTime := slices.Clone(times)
	slices.SortFunc(byTime, func(a, b time.Time) int { return a.Compare(b) })
	slices.Sort(encoded)
	for i, value := range byTime {
		decoded, err := decodeTime(encoded[i])
		require.NoError(t, err)
		require.True(t, value.Equal(decoded), "position %d", i)
	}
}

func TestTimeOutsideTheContractRangeIsRefused(t *testing.T) {
	for _, value := range []time.Time{
		time.Date(0, time.December, 31, 23, 59, 59, 0, time.UTC),
		time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC),
	} {
		_, err := encodeTime(value)
		require.ErrorIs(t, err, storagev1.ErrValidation)
	}
	_, err := decodeTime("2026-03-04 05:06:07Z")
	require.Error(t, err)
}

func TestDurabilityFollowsTheServerSettings(t *testing.T) {
	var (
		fsync    = storagev1.DurabilityLocalFsync
		sync     = storagev1.DurabilitySynchronousReplicated
		buffered = storagev1.DurabilityLocalBuffered
	)
	settings := func(fsync, fullPageWrites, syncCommit string) server {
		return server{fsync: fsync, fullPageWrites: fullPageWrites, syncCommit: syncCommit, syncStandbys: "standby"}
	}
	noStandby := settings("on", "on", "on")
	noStandby.syncStandbys = ""
	for _, c := range []struct {
		server   server
		declared storagev1.DurabilityClass
		want     storagev1.DurabilityClass
	}{
		{settings("on", "on", "on"), fsync, fsync},
		{settings("on", "on", "on"), sync, sync},
		{settings("on", "on", "remote_apply"), sync, sync},
		{settings("on", "on", "on"), buffered, buffered},
		{settings("off", "on", "on"), fsync, buffered},
		{settings("off", "on", "on"), sync, buffered},
		{settings("on", "on", "off"), fsync, buffered},
		{settings("on", "on", "local"), sync, fsync},
		{settings("on", "on", "remote_write"), sync, fsync},
		// Without full-page writes a crash can tear a data page that the
		// write-ahead log cannot repair.
		{settings("on", "off", "on"), sync, buffered},
		{settings("on", "off", "on"), fsync, buffered},
		// Without a synchronous standby, a commit waits for the local flush
		// only.
		{noStandby, sync, fsync},
		{noStandby, fsync, fsync},
	} {
		require.Equal(t, c.want, c.server.durability(c.declared), "%+v declared %s", c.server, c.declared)
	}
}

func TestUnportedMethodsAreIncompatible(t *testing.T) {
	require.False(t, Complete())
	missing := UnimplementedMethods()
	require.Contains(t, missing, "GetSealedConnectorCompletion")
	require.True(t, slices.IsSorted(missing))
	missing[0] = "changed"
	require.NotEqual(t, "changed", UnimplementedMethods()[0], "callers get a copy")
	var store Store
	_, err := store.GetSealedConnectorCompletion(t.Context(), "completion-1")
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
	require.ErrorContains(t, err, "GetSealedConnectorCompletion")
}

// sentError is an error the driver reports for a request it sent.
type sentError struct{}

func (sentError) Error() string     { return "connection reset after the request was sent" }
func (sentError) SafeToRetry() bool { return false }

// unsentError is an error the driver reports for a request it never sent.
type unsentError struct{}

func (unsentError) Error() string     { return "dial failed" }
func (unsentError) SafeToRetry() bool { return true }

func TestErrorsMapToContractErrors(t *testing.T) {
	ctx := t.Context()
	pgError := func(code, constraint string) error { return &pgconn.PgError{Code: code, ConstraintName: constraint} }

	require.True(t, retryable(pgError(codeSerializationFailure, "")))
	require.True(t, retryable(pgError(codeDeadlockDetected, "")))
	require.True(t, retryable(commitError{err: pgError(codeSerializationFailure, "")}))
	require.True(t, retryable(pgError(codeUniqueViolation, "operation_receipts_pkey")))
	require.False(t, retryable(pgError(codeUniqueViolation, "other_pkey")))
	require.False(t, retryable(io.EOF))

	for _, c := range []struct {
		err  error
		want error
	}{
		{storagev1.ErrFenced, storagev1.ErrFenced},
		{pgError(codeUntranslatable, ""), storagev1.ErrValidation},
		{pgError(codeNotInRepertoire, ""), storagev1.ErrValidation},
		{pgError(codeUndefinedTable, ""), storagev1.ErrIncompatible},
		{pgError("28P01", ""), storagev1.ErrUnavailable},
		{pgError("57P01", ""), storagev1.ErrUnavailable},
		{pgError("08006", ""), storagev1.ErrUnavailable},
		{pgError("53300", ""), storagev1.ErrUnavailable},
		// A connection that reaches a server in recovery, such as a former
		// primary after a failover.
		{pgError("25006", ""), storagev1.ErrUnavailable},
		{io.ErrUnexpectedEOF, storagev1.ErrUnavailable},
	} {
		require.ErrorIs(t, classify(ctx, c.err), c.want, "%v", c.err)
	}
	require.NotErrorIs(t, classify(ctx, pgError("23514", "")), storagev1.ErrUnavailable,
		"a statement the server refused is not reported as unavailable")
	require.NotErrorIs(t, classify(ctx, pgError("28P01", "")), storagev1.ErrUnauthenticated,
		"a refused database login is the adapter's credential, not the caller's")

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, classify(cancelled, pgError("57014", "")), storagev1.ErrUnavailable)

	require.ErrorIs(t, classifyCommit(ctx, sentError{}), storagev1.ErrOutcomeUnknown)
	require.ErrorIs(t, classifyCommit(ctx, unsentError{}), storagev1.ErrUnavailable)
	require.NotErrorIs(t, classifyCommit(ctx, unsentError{}), storagev1.ErrOutcomeUnknown)
}

// Only a refusal reported with severity ERROR proves that COMMIT rolled the
// transaction back. A FATAL can follow a commit record already made durable,
// as when the backend is terminated during a synchronous-replication wait.
func TestCommitErrorsThatMayHaveCommittedAreUnknown(t *testing.T) {
	ctx := t.Context()
	severe := func(code, severity, unlocalized string) error {
		return &pgconn.PgError{Code: code, Severity: severity, SeverityUnlocalized: unlocalized}
	}
	for _, err := range []error{
		severe("57P01", "FATAL", "FATAL"),
		severe("57P02", "FATAL", ""),
		severe("XX000", "PANIC", "PANIC"),
		severe("57P01", "", ""),
		// A localized server reports its own word for ERROR; only the
		// unlocalized severity is trusted.
		severe("57P01", "FEHLER", "FATAL"),
		commitError{err: severe(codeSerializationFailure, "FATAL", "FATAL")},
	} {
		require.False(t, commitRefused(err), "%v", err)
		require.ErrorIs(t, classifyCommit(ctx, err), storagev1.ErrOutcomeUnknown, "%v", err)
	}
	for _, err := range []error{
		severe(codeSerializationFailure, "ERROR", "ERROR"),
		severe("23505", "FEHLER", "ERROR"),
		severe("57P01", "ERROR", ""),
	} {
		require.True(t, commitRefused(err), "%v", err)
		require.NotErrorIs(t, classifyCommit(ctx, err), storagev1.ErrOutcomeUnknown, "%v", err)
	}
	require.ErrorIs(t, classifyCommit(ctx, severe("57P01", "ERROR", "ERROR")), storagev1.ErrUnavailable)
}

// Every read method of the catalog has one pool: control calls the control
// pool, interactive reads and GetResult the read pool, and the main pool the
// rest, which are the reads Orka makes before each fenced write and the other
// bulk and the background reads.
func TestEveryReadMethodHasItsPool(t *testing.T) {
	main, reads, control := new(pgxpool.Pool), new(pgxpool.Pool), new(pgxpool.Pool)
	store, err := New(Config{Main: main, Read: reads, Control: control})
	require.NoError(t, err)
	for method := range writePathReads {
		info, ok := storagev1.LookupMethod(method)
		require.True(t, ok, "%s is a contract method", method)
		require.Equal(t, storagev1.MethodRead, info.Kind, method)
		require.Equal(t, storagev1.CallInteractive, info.Class, method)
	}
	onReadPool := 0
	for method, info := range storagev1.Methods() {
		if info.Kind != storagev1.MethodRead {
			continue
		}
		want := main
		switch {
		case info.Class == storagev1.CallControl:
			want = control
		case info.Class == storagev1.CallInteractive && !writePathReads[method], method == "GetResult":
			want = reads
			onReadPool++
		}
		require.Same(t, want, store.readPool(method), "%s, a %s read", method, info.Class)
	}
	require.Positive(t, onReadPool)
	for method, want := range map[string]*pgxpool.Pool{
		"ListSessionsPage": reads, "LoadUsage": reads, "ListFindings": reads, "SearchTranscript": reads, "GetResult": reads,
		"ResolveTaskDataFence": main, "CheckTaskDataFence": main, "CheckTaskJobAuthority": main,
		"GetArtifact": main, "ExportRecords": main, "Describe": control, "not a method": main,
	} {
		require.Same(t, want, store.readPool(method), method)
	}

	shared, err := New(Config{Main: main, Control: control})
	require.NoError(t, err)
	require.Same(t, main, shared.readPool("ListSessionsPage"), "without a read pool the main pool serves the read")
	require.Same(t, control, shared.readPool("Describe"))
}
