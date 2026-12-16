package pgstore_test

// A performance harness for the PostgreSQL provider. It is not part of the
// normal suite: every test here skips unless ORKA_PERF=1.
//
//	ORKA_PERF=1 ORKA_PERF_KEEP=1 ORKA_PERF_SCALE=0.05 \
//	  go test ./internal/pgstore -run 'TestPerf' -count=1 -v -timeout 30m
//
// TestPerfSeed seeds a dataset through the provider's own write methods,
// TestPerfDashboard times dashboard reads on it, TestPerfConcurrentTasks runs
// concurrent Task lifecycles against a Store with a bounded main pool, and
// TestPerfExplain prints EXPLAIN (ANALYZE, BUFFERS) plans of the provider's
// statements or of any SQL; perfExplain is the helper for a statement of a
// test's own. Run without -race: the detector's overhead would be what is
// measured.
//
// Every schema the harness creates is named perf_..., and it drops no other.
// Without ORKA_PERF_KEEP the seeded schema is dropped when the test ends.
//
// Knobs, all optional:
//
//	ORKA_PERF_SCALE               dataset size; 1 is 2,000 Tasks and 50,000 findings (default 1)
//	ORKA_PERF_KEEP                1 keeps the seeded schema, perf_seed_s<scale>, and reuses it
//	ORKA_PERF_SCHEMA              the seeded schema's name instead; must start with perf_
//	ORKA_PERF_SEED_WORKERS        goroutines that seed (default 8)
//	ORKA_PERF_SEED_PER_NAMESPACE  of them, how many seed Tasks of one namespace at once (default 2)
//	ORKA_PERF_SEED_SYNC           1 makes the seed wait for each commit's flush, as serving pools do
//	ORKA_PERF_OPID                operation IDs: v7, time ordered as Orka's storage client makes
//	                              them (default), or random
//	ORKA_PERF_ITERATIONS          timed iterations of each dashboard read (default 50)
//	ORKA_PERF_WARMUP              untimed iterations before them (default 6)
//	ORKA_PERF_EXPLAIN             1 makes TestPerfDashboard print every read's plans
//	ORKA_PERF_CONCURRENCY         goroutines of TestPerfConcurrentTasks, a comma list (default 64)
//	ORKA_PERF_MAXCONNS            main pool size (default 16)
//	ORKA_PERF_DURATION            the measured window of each concurrency level (default 10s)
//	ORKA_PERF_NAMESPACES          namespaces the concurrent Tasks share (default 4)
//	ORKA_PERF_EMPTY               1 runs TestPerfConcurrentTasks on an empty dataset
//	ORKA_PERF_EXPLAIN_SQL         SQL for TestPerfExplain, literals inline
//	ORKA_PERF_EXPLAIN_READ        dashboard reads TestPerfExplain explains: parts of their names, split by ";"
//	ORKA_PERF_EXPLAIN_WRITES      1 makes TestPerfExplain explain one Task lifecycle's statements

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	mrand "math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// perfSeedVersion changes when the seeded data's shape does, so a kept
// schema seeded by an older harness is seeded again.
const perfSeedVersion = 2

const (
	perfSchemaPrefix = "perf_"
	perfInstallation = "perf-installation"
	perfHolder       = "perf-holder"
	perfMainRepo     = "repo-00"
	perfCallTimeout  = 2 * time.Minute
	// A write the provider gives up on with ErrUnavailable is sent again, the
	// same envelope, as Orka's storage client does: after 50ms, doubling to
	// 2s, for 30s.
	perfRetryHorizon = 30 * time.Second
	perfRetryInitial = 50 * time.Millisecond
	perfRetryMaximum = 2 * time.Second
	perfSeedWindow   = 30 * 24 * time.Hour
	// perfCommonTerm is in most seeded messages, perfSparseTerm in about one
	// in a hundred, perfRareTerm in a handful and perfMissingTerm in none.
	perfCommonTerm  = "deploy"
	perfSparseTerm  = "quorum"
	perfRareTerm    = "zebrafish"
	perfMissingTerm = "xylophonequartz"
)

// perfConfig is the harness configuration, read from the environment.
type perfConfig struct {
	scale         float64
	keep          bool
	schema        string
	seedWorkers   int
	seedPerNS     int
	seedSync      bool
	randomOpIDs   bool
	iterations    int
	warmup        int
	explain       bool
	concurrency   []int
	maxConns      int32
	duration      time.Duration
	namespaces    int
	empty         bool
	explainSQL    string
	explainReads  []string
	explainWrites bool
}

// perfLoadConfig skips t unless the harness is enabled, and reads its
// configuration.
func perfLoadConfig(t *testing.T) perfConfig {
	t.Helper()
	if os.Getenv("ORKA_PERF") != "1" {
		t.Skip("set ORKA_PERF=1 to run the performance harness")
	}
	cfg := perfConfig{
		scale:         perfEnvFloat(t, "ORKA_PERF_SCALE", 1),
		keep:          os.Getenv("ORKA_PERF_KEEP") == "1",
		schema:        os.Getenv("ORKA_PERF_SCHEMA"),
		seedWorkers:   perfEnvInt(t, "ORKA_PERF_SEED_WORKERS", 8),
		seedPerNS:     perfEnvInt(t, "ORKA_PERF_SEED_PER_NAMESPACE", 2),
		seedSync:      os.Getenv("ORKA_PERF_SEED_SYNC") == "1",
		iterations:    perfEnvInt(t, "ORKA_PERF_ITERATIONS", 50),
		warmup:        perfEnvInt(t, "ORKA_PERF_WARMUP", 6),
		explain:       os.Getenv("ORKA_PERF_EXPLAIN") == "1",
		maxConns:      int32(perfEnvInt(t, "ORKA_PERF_MAXCONNS", 16)),
		namespaces:    perfEnvInt(t, "ORKA_PERF_NAMESPACES", 4),
		empty:         os.Getenv("ORKA_PERF_EMPTY") == "1",
		explainSQL:    strings.TrimSpace(os.Getenv("ORKA_PERF_EXPLAIN_SQL")),
		explainWrites: os.Getenv("ORKA_PERF_EXPLAIN_WRITES") == "1",
		duration:      10 * time.Second,
	}
	if raw := os.Getenv("ORKA_PERF_DURATION"); raw != "" {
		duration, err := time.ParseDuration(raw)
		if err != nil || duration <= 0 {
			t.Fatalf("ORKA_PERF_DURATION %q is not a positive duration", raw)
		}
		cfg.duration = duration
	}
	for part := range strings.SplitSeq(cmp.Or(os.Getenv("ORKA_PERF_CONCURRENCY"), "64"), ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || n < 1 {
			t.Fatalf("ORKA_PERF_CONCURRENCY has %q, not a positive integer", part)
		}
		cfg.concurrency = append(cfg.concurrency, n)
	}
	for part := range strings.SplitSeq(os.Getenv("ORKA_PERF_EXPLAIN_READ"), ";") {
		if part = strings.TrimSpace(part); part != "" {
			cfg.explainReads = append(cfg.explainReads, strings.ToLower(part))
		}
	}
	if cfg.scale <= 0 {
		t.Fatalf("ORKA_PERF_SCALE must be positive")
	}
	switch mode := cmp.Or(os.Getenv("ORKA_PERF_OPID"), "v7"); mode {
	case "v7":
	case "random":
		cfg.randomOpIDs = true
	default:
		t.Fatalf("ORKA_PERF_OPID %q is neither v7 nor random", mode)
	}
	if cfg.schema != "" && !strings.HasPrefix(cfg.schema, perfSchemaPrefix) {
		t.Fatalf("ORKA_PERF_SCHEMA %q must start with %s", cfg.schema, perfSchemaPrefix)
	}
	return cfg
}

func perfEnvInt(t *testing.T, name string, def int) int {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		t.Fatalf("%s %q is not a positive integer", name, raw)
	}
	return n
}

func perfEnvFloat(t *testing.T, name string, def float64) float64 {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		t.Fatalf("%s %q is not a number", name, raw)
	}
	return f
}

// perfSizes are the record counts of a seeded dataset.
type perfSizes struct {
	Tasks         int `json:"tasks"`
	Namespaces    int `json:"namespaces"`
	Works         int `json:"worksPerNamespace"`
	Repos         int `json:"repos"`
	ScanRuns      int `json:"scanRuns"`
	Findings      int `json:"findings"`
	Slices        int `json:"slices"`
	Dropped       int `json:"dropped"`
	Monitors      int `json:"monitors"`
	MonitorRuns   int `json:"monitorRuns"`
	MonitorItems  int `json:"monitorItems"`
	WorkActions   int `json:"workActions"`
	ActionRecords int `json:"actionRecords"`
	ReviewRecords int `json:"reviewRecords"`
	MonitorEvents int `json:"monitorEvents"`
}

// perfSizesFor scales the reference dataset: 2,000 Tasks, each with its
// Session, 50 execution events, 20 transcript messages, 20 usage
// observations and a result; 50,000 security findings over 1,500 scan runs;
// and the records of ten repository monitors.
func perfSizesFor(scale float64) perfSizes {
	scaled := func(n, floor int) int { return max(floor, int(math.Round(float64(n)*scale))) }
	return perfSizes{
		Tasks: scaled(2000, 10), Namespaces: 8, Works: 10, Repos: 5,
		ScanRuns: scaled(1500, 25), Findings: scaled(50000, 100), Slices: scaled(500, 10), Dropped: scaled(3000, 10),
		Monitors: 10, MonitorRuns: scaled(2000, 20), MonitorItems: scaled(3000, 20), WorkActions: scaled(2000, 20),
		ActionRecords: scaled(2000, 20), ReviewRecords: scaled(1000, 10), MonitorEvents: scaled(10000, 50),
	}
}

// perfMix is the write mix of one Task lifecycle.
type perfMix struct {
	// cycles is the number of model requests: each appends two execution
	// events and records one usage observation, every second one appends two
	// transcript messages, and every seventh one a grouped pair of tool call
	// events.
	cycles int
}

var perfDefaultMix = perfMix{cycles: 20}

func (m perfMix) toolPairs() int {
	pairs := 0
	for i := range m.cycles {
		if i%7 == 3 {
			pairs++
		}
	}
	return pairs
}

func (m perfMix) events() int   { return 4 + 2*m.cycles + 2*m.toolPairs() }
func (m perfMix) messages() int { return 2 * (m.cycles / 2) }
func (m perfMix) usage() int    { return m.cycles }

// writes is the number of write transactions of one lifecycle.
func (m perfMix) writes() int { return 12 + 2*m.cycles + m.cycles/2 + m.toolPairs() + m.cycles/2 }

// perfSeedMeta is what the seeded schema's comment records, so a later run
// can tell a complete seed of the same shape from anything else.
type perfSeedMeta struct {
	Version   int       `json:"version"`
	Scale     float64   `json:"scale"`
	Complete  bool      `json:"complete"`
	Base      time.Time `json:"base"`
	SeededAt  time.Time `json:"seededAt"`
	SeedTime  string    `json:"seedTime"`
	Sizes     perfSizes `json:"sizes"`
	Lifecycle string    `json:"lifecycle"`
}

// perfDataset is a dataset the harness works on.
type perfDataset struct {
	dsn     string
	schema  string
	store   *pgstore.Store
	writer  *perfWriter
	capture *perfCapture
	sizes   perfSizes
	meta    perfSeedMeta
	reused  bool
}

// perfRunID names this process's records apart from an earlier run's.
var perfRunID = func() string {
	var b [5]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}()

// perfOpenStore opens a provider over schema whose main pool holds maxConns
// connections, named appName in pg_stat_activity and traced by capture.
func perfOpenStore(
	t *testing.T, dsn, schema string, maxConns int32, appName string, capture *perfCapture, more ...func(*pgxpool.Config),
) (*pgstore.Store, *pgxpool.Pool) {
	t.Helper()
	configure := append([]func(*pgxpool.Config){func(config *pgxpool.Config) {
		config.ConnConfig.RuntimeParams["application_name"] = appName
		config.ConnConfig.Tracer = capture
	}}, more...)
	main := pgtest.Pool(t, dsn, schema, maxConns, configure...)
	control := pgtest.Pool(t, dsn, schema, 2, configure...)
	store, err := pgstore.New(pgstore.Config{Main: main, Control: control})
	if err != nil {
		t.Fatalf("open the provider: %v", err)
	}
	return store, main
}

// perfDropSchema drops a schema this harness created.
func perfDropSchema(t *testing.T, dsn, schema string) {
	t.Helper()
	if !strings.HasPrefix(schema, perfSchemaPrefix) {
		t.Fatalf("refusing to drop schema %q: it is not the harness's", schema)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Errorf("connect to drop schema %s: %v", schema, err)
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
		t.Errorf("drop schema %s: %v", schema, err)
	}
}

// perfReadMeta returns whether schema exists and what its comment records.
func perfReadMeta(t *testing.T, conn *pgx.Conn, schema string) (bool, perfSeedMeta) {
	t.Helper()
	var comment *string
	err := conn.QueryRow(t.Context(), `SELECT obj_description(oid, 'pg_namespace') FROM pg_namespace WHERE nspname = $1`,
		schema).Scan(&comment)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, perfSeedMeta{}
	}
	if err != nil {
		t.Fatalf("look for schema %s: %v", schema, err)
	}
	var meta perfSeedMeta
	if comment != nil {
		_ = json.Unmarshal([]byte(*comment), &meta)
	}
	return true, meta
}

// perfEmptyDataset migrates a new schema, dropped when the test ends, and
// opens a provider over it under a controller epoch.
func perfEmptyDataset(t *testing.T, maxConns int32, randomOpIDs bool) *perfDataset {
	t.Helper()
	dsn := pgtest.DSN(t)
	schema := perfSchemaPrefix + "empty_" + perfRunID + "_" + strconv.FormatInt(time.Now().UnixNano()%1e6, 10)
	t.Cleanup(func() { perfDropSchema(t, dsn, schema) })
	if err := pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema); err != nil {
		t.Fatalf("migrate %s: %v", schema, err)
	}
	return perfOpenDataset(t, dsn, schema, maxConns, perfSizes{}, randomOpIDs)
}

// perfOpenDataset opens a provider over a migrated schema and holds its
// controller epoch.
func perfOpenDataset(t *testing.T, dsn, schema string, maxConns int32, sizes perfSizes, randomOpIDs bool) *perfDataset {
	t.Helper()
	d := &perfDataset{dsn: dsn, schema: schema, sizes: sizes, capture: perfNewCapture()}
	d.store, _ = perfOpenStore(t, dsn, schema, maxConns, "orka-perf-"+perfRunID, d.capture)
	d.writer = perfNewWriter(t, d.store, perfLiveOperationIDs(randomOpIDs))
	return d
}

// perfSeededDataset returns the seeded dataset: the kept one when its seed
// is complete and of this scale, and otherwise a newly seeded one, which is
// dropped when the test ends unless ORKA_PERF_KEEP=1.
func perfSeededDataset(t *testing.T, cfg perfConfig) *perfDataset {
	t.Helper()
	dsn := pgtest.DSN(t)
	schema := cfg.schema
	if schema == "" {
		schema = perfSchemaPrefix + perfRunID
		if cfg.keep {
			schema = perfSchemaPrefix + "seed_s" + strings.ReplaceAll(strconv.FormatFloat(cfg.scale, 'g', -1, 64), ".", "_")
		}
	}
	sizes := perfSizesFor(cfg.scale)
	// One process at a time decides whether the schema is seeded and seeds
	// it; another that wants the same schema waits and then reuses it.
	admin := pgtest.Conn(t, dsn)
	const seedLock = `hashtextextended('orka-perf-seed:' || $1, 0)`
	if _, err := admin.Exec(t.Context(), `SELECT pg_advisory_lock(`+seedLock+`)`, schema); err != nil {
		t.Fatalf("take the seed lock of %s: %v", schema, err)
	}
	defer func() {
		if _, err := admin.Exec(context.WithoutCancel(t.Context()), `SELECT pg_advisory_unlock(`+seedLock+`)`, schema); err != nil {
			t.Errorf("release the seed lock of %s: %v", schema, err)
		}
	}()
	exists, meta := perfReadMeta(t, admin, schema)
	reusable := exists && meta.Complete && meta.Version == perfSeedVersion && meta.Scale == cfg.scale && meta.Sizes == sizes
	if exists && !reusable {
		t.Logf("schema %s holds no complete seed of scale %g at harness version %d: seeding it again", schema, cfg.scale, perfSeedVersion)
		perfDropSchema(t, dsn, schema)
	}
	if !cfg.keep {
		t.Cleanup(func() { perfDropSchema(t, dsn, schema) })
	}
	if !reusable {
		if err := pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema); err != nil {
			t.Fatalf("migrate %s: %v", schema, err)
		}
	}
	d := perfOpenDataset(t, dsn, schema, cfg.maxConns, sizes, cfg.randomOpIDs)
	if reusable {
		d.meta, d.reused = meta, true
		t.Logf("reusing schema %s, seeded %s in %s", schema, meta.SeededAt.Format(time.RFC3339), meta.SeedTime)
		return d
	}
	d.meta = perfSeed(t, d, cfg)
	return d
}

// perfWriter builds the write envelopes of one controller epoch without a
// round trip: the tests' writeContext describes the dataset for every write.
type perfWriter struct {
	store       *pgstore.Store
	datasetID   string
	fence       storagev1.ControllerEpochFence
	digests     sync.Map
	sequence    atomic.Uint64
	operationID func() string
}

// perfNewWriter takes epoch 1 of the dataset, or confirms it on a kept
// dataset: advancing to the epoch already held, by the same holder, changes
// nothing.
func perfNewWriter(t *testing.T, store *pgstore.Store, operationID func() string) *perfWriter {
	t.Helper()
	info, err := store.Describe(t.Context())
	if err != nil {
		t.Fatalf("describe the dataset: %v", err)
	}
	now := time.Now().UTC()
	fence := storagev1.ControllerEpochFence{Name: storagev1.DefaultControllerEpochName, Epoch: 1, HolderID: perfHolder}
	if _, err := store.AdvanceControllerEpoch(t.Context(), storagev1.AdvanceControllerEpochRequest{
		DatasetID: info.DatasetID, InstallationID: perfInstallation,
		Epoch: storagev1.ControllerEpoch{
			Name: fence.Name, Epoch: fence.Epoch, HolderID: fence.HolderID,
			RequestDigest: storagev1.CanonicalBytesDigest([]byte(perfHolder)), Version: 1, AcquiredAt: now, UpdatedAt: now,
		},
	}); err != nil {
		t.Fatalf("advance the controller epoch: %v", err)
	}
	w := &perfWriter{store: store, datasetID: info.DatasetID, fence: fence, operationID: operationID}
	// Result replacement orders by sequence, so a later run starts above an
	// earlier one.
	w.sequence.Store(uint64(now.UnixNano()))
	return w
}

// envelope returns a new envelope for one call of method.
func (w *perfWriter) envelope(method string) storagev1.WriteEnvelope {
	digest, ok := w.digests.Load(method)
	if !ok {
		computed, err := storagev1.RequestDigest(method)
		if err != nil {
			panic(fmt.Sprintf("request digest of %s: %v", method, err))
		}
		digest, _ = w.digests.LoadOrStore(method, computed)
	}
	return storagev1.WriteEnvelope{
		DatasetID: w.datasetID, Fence: w.fence, OperationID: w.operationID(), RequestDigest: digest.(string),
		IssuedAt: time.Now().UTC(), Sequence: w.sequence.Add(1),
	}
}

// perfOperationID returns an operation ID shaped as Orka's storage client
// makes them: a version 7 UUID, whose leading 48 bits are a time in
// milliseconds, here at. IDs issued together sort together, so their
// receipts land on the same page of the receipts' index. With random set the
// ID is a random UUID, which has no such order.
func perfOperationID(at time.Time, random bool) string {
	var b [16]byte
	hi, lo := mrand.Uint64(), mrand.Uint64()
	for i := range 8 {
		b[i], b[8+i] = byte(hi>>(8*i)), byte(lo>>(8*i))
	}
	b[6] = b[6]&0x0f | 0x40
	if !random {
		ms := uint64(at.UnixMilli())
		for i := range 6 {
			b[i] = byte(ms >> (8 * (5 - i)))
		}
		// The fraction of the millisecond orders IDs within it.
		fraction := uint64(at.Nanosecond()%int(time.Millisecond)) * 4096 / uint64(time.Millisecond)
		b[6], b[7] = 0x70|byte(fraction>>8), byte(fraction)
	}
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// perfLiveOperationIDs issues the IDs of writes made now.
func perfLiveOperationIDs(random bool) func() string {
	return func() string { return perfOperationID(time.Now(), random) }
}

// perfSeedOperationIDs issues the IDs of seeded writes: each as if issued at
// some moment of the seeded history, which starts at base. The seeded
// receipts then look like that history's, every live ID sorts after them all,
// and seeding workers do not all insert into the index's last page.
func perfSeedOperationIDs(base time.Time, random bool) func() string {
	return func() string {
		return perfOperationID(base.Add(time.Duration(mrand.Int64N(int64(perfSeedWindow)))), random)
	}
}

// perfLabelKey carries the name of the call a statement belongs to.
type perfLabelKey struct{}

// perfRecorder collects call latencies by name. It is used by one goroutine;
// workers merge theirs when they finish.
type perfRecorder struct {
	samples  map[string][]time.Duration
	failed   map[string]int
	resent   map[string]int
	firstErr map[string]error
	order    []string
	// window is when the measured window ends, and inWindow the calls that
	// succeeded before then.
	window   time.Time
	inWindow int
}

func perfNewRecorder() *perfRecorder {
	return &perfRecorder{samples: map[string][]time.Duration{}, failed: map[string]int{}, resent: map[string]int{},
		firstErr: map[string]error{}}
}

func (r *perfRecorder) seen(name string) {
	if _, ok := r.samples[name]; !ok {
		r.samples[name] = nil
		r.order = append(r.order, name)
	}
}

// time runs fn as one call named name. A failed call counts as failed and
// adds no sample.
func (r *perfRecorder) time(name string, fn func() error) error {
	r.seen(name)
	start := time.Now()
	err := fn()
	end := time.Now()
	if err != nil {
		r.failed[name]++
		if r.firstErr[name] == nil {
			r.firstErr[name] = err
		}
		return fmt.Errorf("%s: %w", name, err)
	}
	r.samples[name] = append(r.samples[name], end.Sub(start))
	if end.Before(r.window) {
		r.inWindow++
	}
	return nil
}

func (r *perfRecorder) merge(other *perfRecorder) {
	for _, name := range other.order {
		r.seen(name)
		r.samples[name] = append(r.samples[name], other.samples[name]...)
		r.failed[name] += other.failed[name]
		r.resent[name] += other.resent[name]
		if r.firstErr[name] == nil {
			r.firstErr[name] = other.firstErr[name]
		}
	}
	r.inWindow += other.inWindow
}

// calls returns how many calls succeeded, how many failed and how many
// times a call was sent again.
func (r *perfRecorder) calls() (ok, failed, resent int) {
	for _, name := range r.order {
		ok += len(r.samples[name])
		failed += r.failed[name]
		resent += r.resent[name]
	}
	return ok, failed, resent
}

// perfSummary is the distribution of a set of latencies.
type perfSummary struct {
	n                        int
	mean, p50, p95, p99, max time.Duration
}

func perfSummarize(samples []time.Duration) perfSummary {
	if len(samples) == 0 {
		return perfSummary{}
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	at := func(q float64) time.Duration {
		return sorted[min(len(sorted)-1, max(0, int(math.Ceil(q*float64(len(sorted))))-1))]
	}
	var total time.Duration
	for _, sample := range sorted {
		total += sample
	}
	return perfSummary{n: len(sorted), mean: total / time.Duration(len(sorted)), p50: at(0.50), p95: at(0.95), p99: at(0.99),
		max: sorted[len(sorted)-1]}
}

// perfMS formats a duration in milliseconds.
func perfMS(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 2, 64)
}

// perfTable renders rows under header, aligned.
func perfTable(header string, rows []string) string {
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, header)
	for _, row := range rows {
		_, _ = fmt.Fprintln(w, row)
	}
	_ = w.Flush()
	return b.String()
}

// perfLatencyTable renders the latency distribution of every recorded name.
// A call's latency runs from its first attempt to its success, so it holds
// the provider's own retries and every time the call was sent again.
func perfLatencyTable(r *perfRecorder) string {
	rows := make([]string, 0, len(r.order))
	for _, name := range r.order {
		s := perfSummarize(r.samples[name])
		rows = append(rows, fmt.Sprintf("%s\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s", name, s.n, r.failed[name], r.resent[name],
			perfMS(s.mean), perfMS(s.p50), perfMS(s.p95), perfMS(s.p99), perfMS(s.max)))
	}
	return perfTable("method\tok\tfailed\tsent again\tmean ms\tp50 ms\tp95 ms\tp99 ms\tmax ms", rows)
}

// perfErrorKinds renders the first error of every name that failed.
func perfErrorKinds(r *perfRecorder) string {
	var b strings.Builder
	for _, name := range r.order {
		if err := r.firstErr[name]; err != nil {
			fmt.Fprintf(&b, "  %s: %d failed, first: %v\n", name, r.failed[name], err)
		}
	}
	return b.String()
}

var perfWords = strings.Fields(`deploy rollback pipeline kubernetes controller reconcile session transcript latency postgres
	serializable retry fence epoch lease gateway artifact review finding monitor repository pull request merge branch commit
	worker agent tool result token usage budget plan approval sandbox workspace checkpoint cleanup receipt outbox projection`)

// perfText returns words words chosen by seed. The first is always
// perfCommonTerm, so most text matches it.
func perfText(seed, words int) string {
	var b strings.Builder
	b.WriteString(perfCommonTerm)
	state := uint64(seed)*2654435761 + 1
	for range words - 1 {
		state = state*6364136223846793005 + 1442695040888963407
		b.WriteByte(' ')
		b.WriteString(perfWords[(state>>33)%uint64(len(perfWords))])
	}
	return b.String()
}

// perfTask is one Task whose lifecycle the harness writes.
type perfTask struct {
	index      int
	namespace  string
	name       string
	uid        string
	session    string
	at         time.Time
	model      string
	workID     string
	repository string
	// turn makes the Task run under a Session turn record, finalized with
	// CommitSealedSessionTurnFinalization, instead of releasing its lock.
	turn bool
}

func perfNamespace(i int) string { return fmt.Sprintf("perf-ns-%02d", i) }

// perfSpread returns id behind a hash of it. Kubernetes UIDs and generated
// names are random, so records written together are not neighbours in an
// index; names that count up would be.
func perfSpread(id string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return fmt.Sprintf("%08x-%s", h.Sum32(), id)
}

// perfSeedTask is the i-th seeded Task: every second one is in the first
// namespace, so its lists page deep, and the rest are spread over the others.
func perfSeedTask(sizes perfSizes, base time.Time, i int) perfTask {
	ns := 0
	if i%2 == 1 {
		ns = 1 + (i/2)%(sizes.Namespaces-1)
	}
	id := perfSpread(fmt.Sprintf("seed-%06d", i))
	task := perfTask{
		index: i, namespace: perfNamespace(ns), name: "task-" + id, uid: "uid-" + id, session: "sess-" + id, model: "model-a",
		turn: i%4 == 0, at: base.Add(time.Duration(i) * perfSeedWindow / time.Duration(sizes.Tasks)),
	}
	if i%5 == 1 {
		task.model = "model-b"
	}
	if i%5 == 0 {
		work := perfWork(task.namespace, (i/5)%sizes.Works, base)
		task.workID, task.repository = work.ID, work.Repository
	}
	return task
}

// perfWork is the k-th usage work request of namespace.
func perfWork(namespace string, k int, base time.Time) storagev1.UsageWorkRequest {
	work := storagev1.UsageWorkRequest{
		Namespace: namespace, MonitorName: "monitor-00", MonitorUID: "monitor-00-uid", Repository: "perf/repo-" + strconv.Itoa(k%3),
		Kind: "issue", Number: int64(100 + k), StartedAt: base,
	}
	work.ID = storagev1.UsageWorkID(work.Namespace, work.MonitorUID, work.Repository, work.Kind, work.Number)
	return work
}

// perfEvent is an execution event of task's stream.
func perfEvent(task perfTask, typ string, step int) *storagev1.ExecutionEvent {
	content, _ := json.Marshal(map[string]any{"step": step, "attempt": 1, "detail": perfText(task.index*131+step, 24)})
	return &storagev1.ExecutionEvent{
		Namespace: task.namespace, StreamType: storagev1.ExecutionEventStreamTypeTask, StreamID: task.name,
		TaskName: task.name, SessionName: task.session, AgentName: "perf-agent", Type: typ,
		Severity: storagev1.ExecutionEventSeverityInfo, Summary: typ + " " + strconv.Itoa(step), Content: content,
		ContentText: perfText(task.index*17+step, 12), CreatedAt: task.at.Add(time.Duration(step) * time.Second),
	}
}

// perfObservation is the cumulative usage of task after cycle.
func perfObservation(task perfTask, mix perfMix, cycle int) storagev1.UsageObservation {
	input, output, cached := int64(1500*(cycle+1)), int64(220*(cycle+1)), int64(900*(cycle+1))
	status := "running"
	if cycle == mix.cycles-1 {
		status = storagev1.UsageStatusCompleted
	}
	return storagev1.UsageObservation{
		ID: fmt.Sprintf("%s-obs-%03d", task.uid, cycle), Namespace: task.namespace, TaskUID: task.uid, TaskName: task.name,
		SessionName: task.session, AttemptID: task.uid + "-attempt-1", CounterID: task.uid + "/" + task.model,
		Scope: storagev1.UsageScopeAttempt, Source: storagev1.UsageSourceAgent, Provider: "perf", Model: task.model,
		InputTokens: &input, OutputTokens: &output, CachedInputTokens: &cached, Status: status,
		Complete: cycle == mix.cycles-1, ObservedAt: task.at.Add(time.Duration(2*cycle+2) * time.Second),
	}
}

// perfMessages are the two transcript messages task appends after cycle.
func perfMessages(task perfTask, cycle int) []storagev1.SessionMessage {
	at := task.at.Add(time.Duration(2*cycle+2) * time.Second)
	assistant := perfText(task.index*977+cycle, 60)
	switch {
	case task.index%997 == 0 && cycle == 3:
		assistant += " " + perfRareTerm
	case (task.index*31+cycle)%50 == 7:
		assistant += " " + perfSparseTerm
	}
	return []storagev1.SessionMessage{
		{ID: fmt.Sprintf("%s-m%03d-a", task.uid, cycle), Role: "assistant", Content: assistant, Timestamp: at,
			ToolCalls: []map[string]any{{"id": fmt.Sprintf("call-%d", cycle), "name": "shell", "arguments": map[string]any{"cmd": "make test"}}}},
		{ID: fmt.Sprintf("%s-m%03d-t", task.uid, cycle), Role: "tool", Name: "shell", ToolCallID: fmt.Sprintf("call-%d", cycle),
			Content: perfText(task.index*389+cycle, 90), Timestamp: at.Add(time.Second)},
	}
}

// runTask writes one Task lifecycle through the provider, as the Task
// controller and the Task's worker write it between them: the Task data
// registration, usage registration, the Session and its lock, then the
// worker's events, usage and transcript under the Task data fence, the
// result, and the release of the lock. It stops at the first failed write.
func (w *perfWriter) runTask(ctx context.Context, rec *perfRecorder, task perfTask, mix perfMix) error {
	store := w.store
	call := func(method string, fn func(ctx context.Context) error) error {
		return w.call(ctx, rec, method, method, fn)
	}
	usageTask := func(phase string, at time.Time) error {
		return call("RegisterUsageTask", func(ctx context.Context) error {
			return store.RegisterUsageTask(ctx, storagev1.UsageTask{
				Namespace: task.namespace, TaskUID: task.uid, TaskName: task.name, SessionName: task.session,
				WorkID: task.workID, Repository: task.repository, Phase: phase, Runtime: "perf", StartedAt: task.at,
				PhaseObservedAt: at,
			})
		})
	}

	var fence storagev1.TaskDataFence
	if err := call("RegisterTaskDataFence", func(ctx context.Context) (err error) {
		fence, _, err = store.RegisterTaskDataFence(ctx, task.namespace, task.name)
		return err
	}); err != nil {
		return err
	}
	fenced := func(ctx context.Context) context.Context { return storagev1.WithTaskDataFence(ctx, fence) }
	appendEvent := func(label, typ string, step int, usage *storagev1.ExecutionEventUsage) error {
		return w.call(ctx, rec, label, "AppendExecutionEvent", func(ctx context.Context) error {
			event := perfEvent(task, typ, step)
			event.Usage = usage
			_, err := store.AppendExecutionEvent(fenced(ctx), event)
			return err
		})
	}
	appendOnce := func(typ, key string, step int) error {
		return call("AppendExecutionEventIfAbsent", func(ctx context.Context) error {
			_, _, err := store.AppendExecutionEventIfAbsent(ctx, perfEvent(task, typ, step), key)
			return err
		})
	}

	if err := usageTask("Pending", task.at); err != nil {
		return err
	}
	if err := appendOnce(storagev1.ExecutionEventTypeTaskCreated, "created", 0); err != nil {
		return err
	}
	if err := call("CreateSession", func(ctx context.Context) error {
		return store.CreateSession(ctx, &storagev1.SessionRecord{
			Namespace: task.namespace, Name: task.session, SessionType: "task", CreatedAt: task.at, UpdatedAt: task.at,
		})
	}); err != nil {
		return err
	}
	if err := call("AcquireLock", func(ctx context.Context) error {
		return store.AcquireLock(ctx, task.namespace, task.session, task.name, task.uid, task.at)
	}); err != nil {
		return err
	}
	turnKey := storagev1.SessionTurnKey{SessionUID: task.session + "-uid", LeaseGeneration: 1, TaskUID: task.uid, Attempt: 1,
		PromptID: "prompt-1"}
	if task.turn {
		if err := call("CreateSessionTurnRecord", func(ctx context.Context) error {
			_, err := store.CreateSessionTurnRecord(ctx, storagev1.CreateSessionTurnRecordRequest{
				Namespace: task.namespace, SessionName: task.session, Fence: w.fence,
				Turn: storagev1.SessionTurn{
					Key: turnKey, PromptAttemptID: task.uid + "-attempt-1",
					RequestDigest: storagev1.CanonicalBytesDigest([]byte(task.uid + " turn")),
					UserPrompt:    perfText(task.index*7, 40), CreatedAt: task.at, UpdatedAt: task.at,
				},
			})
			return err
		}); err != nil {
			return err
		}
	}
	if err := usageTask("Running", task.at.Add(time.Second)); err != nil {
		return err
	}
	if err := appendEvent("AppendExecutionEvent", storagev1.ExecutionEventTypeTaskStarted, 1, nil); err != nil {
		return err
	}

	owner := func(at time.Time) storagev1.SessionOwnerWrite {
		return storagev1.SessionOwnerWrite{Namespace: task.namespace, Name: task.session, OwnerName: task.name, OwnerUID: task.uid, Now: at}
	}
	appends := mix.cycles / 2
	for cycle := range mix.cycles {
		step := 2*cycle + 2
		if err := appendEvent("AppendExecutionEvent", storagev1.ExecutionEventTypeModelRequestStarted, step, nil); err != nil {
			return err
		}
		observation := perfObservation(task, mix, cycle)
		if cycle%2 == 0 {
			// The worker's usage report rides on the event that completes the
			// request, in the append's transaction.
			if err := appendEvent("AppendExecutionEvent+usage", storagev1.ExecutionEventTypeModelRequestCompleted, step+1,
				&storagev1.ExecutionEventUsage{Observation: observation}); err != nil {
				return err
			}
		} else {
			if err := appendEvent("AppendExecutionEvent", storagev1.ExecutionEventTypeModelRequestCompleted, step+1, nil); err != nil {
				return err
			}
			if err := call("RecordUsage", func(ctx context.Context) error { return store.RecordUsage(ctx, observation) }); err != nil {
				return err
			}
		}
		if cycle%7 == 3 {
			if err := call("AppendExecutionEventsIfAbsent", func(ctx context.Context) error {
				started := perfEvent(task, storagev1.ExecutionEventTypeToolCallStarted, step)
				completed := perfEvent(task, storagev1.ExecutionEventTypeToolCallCompleted, step+1)
				started.ToolName, started.ToolCallID = "shell", fmt.Sprintf("call-%d", cycle)
				completed.ToolName, completed.ToolCallID = started.ToolName, started.ToolCallID
				_, err := store.AppendExecutionEventsIfAbsent(fenced(ctx), []storagev1.ExecutionEventAppend{
					{Event: started, DedupeKey: fmt.Sprintf("tool-%d-started", cycle)},
					{Event: completed, DedupeKey: fmt.Sprintf("tool-%d-completed", cycle)},
				})
				return err
			}); err != nil {
				return err
			}
		}
		// A turn's finalization appends the last two messages itself.
		if cycle%2 == 1 && (!task.turn || cycle/2 < appends-1) {
			if err := call("AppendMessagesWithLock", func(ctx context.Context) error {
				messages := perfMessages(task, cycle)
				return store.AppendMessagesWithLock(ctx, owner(messages[0].Timestamp), messages)
			}); err != nil {
				return err
			}
		}
	}

	done := task.at.Add(time.Duration(2*mix.cycles+4) * time.Second)
	if err := call("SaveResult", func(ctx context.Context) error {
		result, _ := json.Marshal(map[string]any{"task": task.name, "phase": "Succeeded", "output": perfText(task.index*53, 280)})
		return store.SaveResult(fenced(ctx), task.namespace, task.name, result)
	}); err != nil {
		return err
	}
	if err := appendEvent("AppendExecutionEvent", storagev1.ExecutionEventTypeResultSubmitted, 2*mix.cycles+2, nil); err != nil {
		return err
	}
	if err := appendOnce(storagev1.ExecutionEventTypeTaskSucceeded, "terminal", 2*mix.cycles+3); err != nil {
		return err
	}
	input, output := 1500*mix.cycles, 220*mix.cycles
	if task.turn {
		if err := call("CommitSealedSessionTurnFinalization", func(ctx context.Context) error {
			turnID, err := turnKey.CanonicalID()
			if err != nil {
				return err
			}
			payload := []byte(`{"phase":"Succeeded"}`)
			_, err = store.CommitSealedSessionTurnFinalization(ctx, storagev1.SealedSessionTurnFinalization{
				Key: turnKey, Namespace: task.namespace, SessionName: task.session, Fence: w.fence, ExpectedTurnVersion: 1,
				FinalizationDigest: storagev1.CanonicalBytesDigest([]byte(task.uid + " finalization")),
				TerminalKind:       storagev1.SessionTurnAssistantResult, TerminalContent: perfText(task.index*61, 80),
				Projection: storagev1.OutboxProjection{
					ID:            storagev1.CanonicalControlID("outbox", turnID, "TaskTerminalStatus"),
					AggregateKind: "SessionTurn", AggregateID: turnID, ProjectionKind: "TaskTerminalStatus",
					Payload: payload, PayloadDigest: storagev1.CanonicalBytesDigest(payload),
				},
				FinalizedAt: done, UserMessageID: task.uid + "-user", TerminalMessageID: task.uid + "-terminal",
				InputTokens: int64(input), OutputTokens: int64(output),
			})
			return err
		}); err != nil {
			return err
		}
	} else if err := call("ReleaseLockWithTokenUsage", func(ctx context.Context) error {
		return store.ReleaseLockWithTokenUsage(ctx, owner(done), input, output)
	}); err != nil {
		return err
	}
	return usageTask("Succeeded", done)
}

// call runs one provider write of method, timed under label, with its own
// envelope. A write the provider gives up on as unavailable, which is what
// it reports when a transaction keeps conflicting, is sent again with the
// same envelope until the retry horizon, as Orka's storage client does.
func (w *perfWriter) call(
	ctx context.Context, rec *perfRecorder, label, method string, fn func(ctx context.Context) error,
) error {
	return rec.time(label, func() error {
		envelope := w.envelope(method)
		labelled := context.WithValue(ctx, perfLabelKey{}, label)
		horizon := time.Now().Add(perfRetryHorizon)
		for retry := 0; ; retry++ {
			callCtx, cancel := context.WithTimeout(labelled, perfCallTimeout)
			err := fn(storagev1.WithWriteEnvelope(callCtx, envelope))
			cancel()
			if err == nil || !errors.Is(err, storagev1.ErrUnavailable) {
				return err
			}
			wait := min(perfRetryInitial<<min(retry, 10), perfRetryMaximum)
			wait -= time.Duration(mrand.Int64N(int64(wait)/5 + 1))
			if ctx.Err() != nil || !time.Now().Add(wait).Before(horizon) {
				return err
			}
			rec.resent[label]++
			time.Sleep(wait)
		}
	})
}

// perfRange is one queue of the indexes below n.
func perfRange(n int) [][]int {
	queue := make([]int, n)
	for i := range queue {
		queue[i] = i
	}
	return [][]int{queue}
}

// perfParallel runs fn for every index of every queue, each goroutine with
// its own recorder: up to perQueue goroutines work on a queue and up to
// workers run fn at once. It returns the merged recorder, how many indexes
// failed and the first error. A failed index does not stop the others.
func perfParallel(workers, perQueue int, queues [][]int, fn func(rec *perfRecorder, i int) error) (*perfRecorder, int, error) {
	var (
		mu       sync.Mutex
		merged   = perfNewRecorder()
		failures int
		firstErr error
		wg       sync.WaitGroup
		running  = make(chan struct{}, max(workers, 1))
	)
	for _, queue := range queues {
		var next atomic.Int64
		for range min(max(perQueue, 1), len(queue)) {
			wg.Go(func() {
				rec := perfNewRecorder()
				failed := 0
				var workerErr error
				for {
					at := int(next.Add(1)) - 1
					if at >= len(queue) {
						break
					}
					running <- struct{}{}
					err := fn(rec, queue[at])
					<-running
					if err != nil {
						failed++
						if workerErr == nil {
							workerErr = err
						}
					}
				}
				mu.Lock()
				defer mu.Unlock()
				merged.merge(rec)
				failures += failed
				if firstErr == nil {
					firstErr = workerErr
				}
			})
		}
	}
	wg.Wait()
	return merged, failures, firstErr
}

// perfSeed fills the dataset through the provider's write methods, so every
// record is one the provider accepted and every write left its operation
// receipt, then analyzes the tables and marks the schema complete.
func perfSeed(t *testing.T, d *perfDataset, cfg perfConfig) perfSeedMeta {
	t.Helper()
	sizes, mix := d.sizes, perfDefaultMix
	started := time.Now()
	base := started.UTC().Add(-perfSeedWindow).Truncate(time.Second)
	// Seeding uses a pool of its own, so the measured pool starts unused. Its
	// commits do not wait for the WAL flush unless asked to: a seed that stops
	// halfway is seeded again, so nothing depends on each commit lasting.
	capture := perfNewCapture()
	store, _ := perfOpenStore(t, d.dsn, d.schema, int32(cfg.seedWorkers), "orka-perf-seed-"+perfRunID, capture,
		func(config *pgxpool.Config) {
			if !cfg.seedSync {
				config.ConnConfig.RuntimeParams["synchronous_commit"] = "off"
			}
		})
	w := perfNewWriter(t, store, perfSeedOperationIDs(base, cfg.randomOpIDs))
	ctx := t.Context()
	all := perfNewRecorder()
	var report []string
	phase := func(name string, records int, run func() (*perfRecorder, int, error)) {
		t.Helper()
		phaseStart, retries := time.Now(), store.Retries()
		rec, failures, err := run()
		if err != nil {
			t.Fatalf("seed %s: %d failed, first: %v", name, failures, err)
		}
		all.merge(rec)
		elapsed := time.Since(phaseStart)
		ok, _, resent := rec.calls()
		report = append(report, fmt.Sprintf("%s\t%d\t%d\t%.1f\t%.0f\t%d\t%d", name, records, ok, elapsed.Seconds(),
			float64(ok)/elapsed.Seconds(), store.Retries()-retries, resent))
	}
	write := func(rec *perfRecorder, method string, fn func(ctx context.Context) error) error {
		return w.call(ctx, rec, method, method, fn)
	}

	phase("usage work requests", sizes.Namespaces*sizes.Works, func() (*perfRecorder, int, error) {
		return perfParallel(cfg.seedWorkers, 1, perfRange(sizes.Namespaces*sizes.Works), func(rec *perfRecorder, i int) error {
			return write(rec, "RegisterUsageWork", func(ctx context.Context) error {
				return store.RegisterUsageWork(ctx, perfWork(perfNamespace(i/sizes.Works), i%sizes.Works, base))
			})
		})
	})
	// Usage observations take a sequence of their namespace, so Tasks of one
	// namespace written together make each other's transactions run again:
	// each namespace is a queue that few workers share.
	byNamespace := map[string][]int{}
	for i := range sizes.Tasks {
		namespace := perfSeedTask(sizes, base, i).namespace
		byNamespace[namespace] = append(byNamespace[namespace], i)
	}
	queues := make([][]int, 0, len(byNamespace))
	for i := range sizes.Namespaces {
		queues = append(queues, byNamespace[perfNamespace(i)])
	}
	phase("task lifecycles", sizes.Tasks, func() (*perfRecorder, int, error) {
		return perfParallel(cfg.seedWorkers, cfg.seedPerNS, queues, func(rec *perfRecorder, i int) error {
			return w.runTask(ctx, rec, perfSeedTask(sizes, base, i), mix)
		})
	})
	perfSeedSecurity(sizes, base, cfg.seedWorkers, store, write, phase)
	perfSeedMonitors(sizes, base, cfg.seedWorkers, store, write, phase)

	analyzeStart := time.Now()
	perfAnalyze(t, d)
	report = append(report, fmt.Sprintf("ANALYZE\t\t\t%.1f\t\t\t", time.Since(analyzeStart).Seconds()))

	meta := perfSeedMeta{
		Version: perfSeedVersion, Scale: cfg.scale, Complete: true, Base: base, SeededAt: time.Now().UTC().Truncate(time.Second),
		SeedTime: time.Since(started).Round(100 * time.Millisecond).String(), Sizes: sizes,
		Lifecycle: fmt.Sprintf("%d writes: %d events, %d messages, %d usage observations", mix.writes(), mix.events(),
			mix.messages(), mix.usage()),
	}
	encoded, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pgtest.Conn(t, d.dsn).Exec(ctx, `COMMENT ON SCHEMA `+pgx.Identifier{d.schema}.Sanitize()+` IS `+
		perfQuote(string(encoded))); err != nil {
		t.Fatalf("mark schema %s seeded: %v", d.schema, err)
	}
	t.Logf("seeded schema %s at scale %g in %s: %d workers, %d a namespace, commits flushed %t (each Task lifecycle: %s)\n%s\n"+
		"seed write latency:\n%s\nserialization failures and deadlocks while seeding:\n%s",
		d.schema, cfg.scale, meta.SeedTime, cfg.seedWorkers, cfg.seedPerNS, cfg.seedSync, meta.Lifecycle,
		perfTable("phase\trecords\twrites\tseconds\twrites/s\tprovider retries\tsent again", report), perfLatencyTable(all),
		capture.failureTables(8))
	return meta
}

// perfSeedPhase runs one phase of the seed and reports it.
type perfSeedPhase func(name string, records int, run func() (*perfRecorder, int, error))

// perfSeedWrite runs one provider write of the seed.
type perfSeedWrite func(rec *perfRecorder, method string, fn func(ctx context.Context) error) error

// perfRepo is the i-th record's RepositoryScan: three in five belong to the
// first, so its lists page deep.
func perfRepo(sizes perfSizes, i int) string {
	if i%5 < 3 {
		return perfMainRepo
	}
	return fmt.Sprintf("repo-%02d", 1+i%(sizes.Repos-1))
}

// perfScanRunID is the ID of the k-th scan run seeded for a RepositoryScan.
func perfScanRunID(repo string, k int) string { return fmt.Sprintf("run-%s-%05d", repo, k) }

// perfSeedSecurity seeds scan runs in a terminal phase, since a
// RepositoryScan has one active run at most, then review slices, findings
// and dropped findings, all in the first namespace.
func perfSeedSecurity(
	sizes perfSizes, base time.Time, workers int, store *pgstore.Store, write perfSeedWrite, phase perfSeedPhase,
) {
	namespace := perfNamespace(0)
	spread := func(i, n int) time.Time { return base.Add(time.Duration(i) * perfSeedWindow / time.Duration(n)) }
	runsOf := map[string]int{}
	runRepo := make([]string, sizes.ScanRuns)
	runOrdinal := make([]int, sizes.ScanRuns)
	for i := range sizes.ScanRuns {
		runRepo[i] = perfRepo(sizes, i)
		runOrdinal[i] = runsOf[runRepo[i]]
		runsOf[runRepo[i]]++
	}
	// Runs of one RepositoryScan are admitted in order, as scans are.
	phase("scan runs", sizes.ScanRuns, func() (*perfRecorder, int, error) {
		return perfParallel(1, 1, perfRange(sizes.ScanRuns), func(rec *perfRecorder, i int) error {
			startedAt := spread(i, sizes.ScanRuns)
			completedAt := startedAt.Add(20 * time.Minute)
			return write(rec, "CreateScanRun", func(ctx context.Context) error {
				return store.CreateScanRun(ctx, &storagev1.ScanRun{
					ID: perfScanRunID(runRepo[i], runOrdinal[i]), Namespace: namespace, RepositoryScan: runRepo[i],
					TaskName: fmt.Sprintf("scan-task-%05d", i), Mode: []string{"full", "incremental"}[min(i%4, 1)],
					Phase: []string{"succeeded", "succeeded", "succeeded", "failed"}[i%4], StartedAt: startedAt,
					CompletedAt: &completedAt, BaseCommit: fmt.Sprintf("%040x", i), HeadCommit: fmt.Sprintf("%040x", i+1),
					CommitCount: 1 + i%20, SliceCount: 12, ReviewedSliceCount: 10, SkippedSliceCount: 2,
					AcceptedFindings: i % 40, DroppedFindings: i % 7, ScannerPolicyVersion: "v3", Summary: perfText(i, 30),
					RepositoryScanUID: runRepo[i] + "-uid", RepositoryScanGeneration: 1,
				})
			})
		})
	})
	phase("review slices", sizes.Slices, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.Slices), func(rec *perfRecorder, i int) error {
			repo := perfRepo(sizes, i)
			return write(rec, "UpsertReviewSlice", func(ctx context.Context) error {
				return store.UpsertReviewSlice(ctx, &storagev1.ReviewSlice{
					ID: fmt.Sprintf("slice-%04d", i), Namespace: namespace, RepositoryScan: repo, Source: "planner",
					Title: "slice " + perfText(i, 6), Summary: perfText(i*3, 40), Kind: "service",
					OwnedFiles: []storagev1.ReviewSliceFile{{Path: fmt.Sprintf("internal/pkg%d/handler.go", i), Reason: "entrypoint"}},
					Tags:       []string{"auth", "http"}, Confidence: []string{"high", "medium", "low"}[i%3],
					Status: []string{"reviewed", "pending", "reviewed", "skipped"}[i%4], LastScanRunID: perfScanRunID(repo, 0),
				})
			})
		})
	})
	phase("findings", sizes.Findings, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.Findings), func(rec *perfRecorder, i int) error {
			return write(rec, "UpsertFinding", func(ctx context.Context) error {
				finding := perfFinding(sizes, namespace, runsOf, i)
				return store.UpsertFinding(ctx, &finding)
			})
		})
	})
	phase("dropped findings", sizes.Dropped, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.Dropped), func(rec *perfRecorder, i int) error {
			repo := perfRepo(sizes, i)
			return write(rec, "CreateDroppedFinding", func(ctx context.Context) error {
				return store.CreateDroppedFinding(ctx, &storagev1.DroppedFinding{
					ID: fmt.Sprintf("dropped-%06d", i), Namespace: namespace, RepositoryScan: repo,
					ScanRunID: perfScanRunID(repo, i%runsOf[repo]), TaskName: fmt.Sprintf("scan-task-%05d", i%sizes.ScanRuns),
					SliceID: fmt.Sprintf("slice-%04d", i%sizes.Slices), Reason: []string{"duplicate", "low confidence", "out of scope"}[i%3],
					Layer: []string{"schema", "dedupe", "triage"}[i%3], SampleJSON: `{"title":"` + perfText(i, 8) + `"}`,
				})
			})
		})
	})
}

// perfFinding is the i-th seeded finding.
func perfFinding(sizes perfSizes, namespace string, runsOf map[string]int, i int) storagev1.Finding {
	repo := perfRepo(sizes, i)
	finding := storagev1.Finding{
		ID: fmt.Sprintf("finding-%07d", i), Namespace: namespace, RepositoryScan: repo,
		ScanRunID: perfScanRunID(repo, i%runsOf[repo]), ScanTaskName: fmt.Sprintf("scan-task-%05d", i%sizes.ScanRuns),
		SliceID: fmt.Sprintf("slice-%04d", i%sizes.Slices), Fingerprint: fmt.Sprintf("fp-%07d", i),
		TargetKey: fmt.Sprintf("target-%07d", i), Title: "finding " + perfText(i, 8),
		Category:         []string{"injection", "authz", "secrets", "crypto", "ssrf", "deserialization"}[i%6],
		Summary:          perfText(i*5, 50),
		Severity:         []string{"critical", "high", "high", "medium", "medium", "medium", "low", "low"}[i%8],
		Confidence:       []string{"high", "medium", "low"}[i%3],
		ValidationStatus: []string{"validated", "unvalidated", "unvalidated", "pending", "failed", "skipped"}[i%6],
		State:            []string{"open", "open", "open", "open", "patch_pending", "pr_open", "fixed", "open", "open", "resolved"}[i%10],
		FilePath:         fmt.Sprintf("internal/pkg%d/file%d.go", i%200, i%17), Line: 1 + i%900,
		CommitSHA: fmt.Sprintf("%040x", i%5000), RootCause: perfText(i*7, 60), Reproduction: perfText(i*11, 60),
		Remediation: perfText(i*13, 50), SuggestedAction: "patch", MinimumFixScope: "function",
		Evidence: []storagev1.FindingEvidenceRef{{Kind: "code", Path: fmt.Sprintf("internal/pkg%d/file%d.go", i%200, i%17),
			StartLine: 1 + i%900, EndLine: 5 + i%900, Quote: perfText(i, 12)}},
		ValidationJSON: `{"checked":true}`,
	}
	if i%33 == 5 {
		finding.State = "dismissed"
		finding.DecisionAt = time.Now().UTC().Add(-time.Hour)
	}
	if i%29 == 11 && i >= sizes.Repos {
		// A duplicate names an earlier finding of its RepositoryScan.
		for j := i - 1; j >= 0; j-- {
			if perfRepo(sizes, j) == repo && j%29 != 11 {
				finding.DuplicateOf = fmt.Sprintf("finding-%07d", j)
				break
			}
		}
	}
	return finding
}

// perfSeedMonitors seeds ten repository monitors of the first namespace and
// their runs, in terminal phases since a monitor has one running run at
// most, items, work actions, action and review records and events.
func perfSeedMonitors(
	sizes perfSizes, base time.Time, workers int, store *pgstore.Store, write perfSeedWrite, phase perfSeedPhase,
) {
	namespace := perfNamespace(0)
	monitor := func(i int) string { return fmt.Sprintf("monitor-%02d", i%sizes.Monitors) }
	spread := func(i, n int) time.Time { return base.Add(time.Duration(i) * perfSeedWindow / time.Duration(n)) }
	runID := func(i int) string { return fmt.Sprintf("mrun-%06d", i%sizes.MonitorRuns) }
	kind := func(i int) string { return []string{"pull_request", "pull_request", "issue"}[i%3] }
	seedTask := func(i int) string { return perfSeedTask(sizes, base, i%sizes.Tasks).name }
	phase("repository monitors", sizes.Monitors, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.Monitors), func(rec *perfRecorder, i int) error {
			return write(rec, "UpsertRepositoryMonitor", func(ctx context.Context) error {
				return store.UpsertRepositoryMonitor(ctx, &storagev1.RepositoryMonitorRecord{
					Namespace: namespace, Name: monitor(i), UID: monitor(i) + "-uid",
					RepoURL: "https://github.com/perf/" + monitor(i), Owner: "perf", Repository: monitor(i), Branch: "main", Generation: 1,
				})
			})
		})
	})
	phase("monitor runs", sizes.MonitorRuns, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.MonitorRuns), func(rec *perfRecorder, i int) error {
			startedAt := spread(i, sizes.MonitorRuns)
			completedAt := startedAt.Add(3 * time.Minute)
			return write(rec, "CreateMonitorRun", func(ctx context.Context) error {
				return store.CreateMonitorRun(ctx, &storagev1.MonitorRun{
					ID: runID(i), MonitorNamespace: namespace, MonitorName: monitor(i),
					Trigger: []string{"schedule", "webhook", "manual"}[i%3], TargetKind: kind(i), TargetNumber: int64(1 + i%500),
					TargetSHA: fmt.Sprintf("%040x", i), Phase: []string{"succeeded", "succeeded", "failed", "skipped"}[i%4],
					StartedAt: startedAt, CompletedAt: &completedAt, SelectedCount: i % 9, CreatedTaskCount: i % 4, SkippedCount: i % 3,
				})
			})
		})
	})
	phase("monitor items", sizes.MonitorItems, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.MonitorItems), func(rec *perfRecorder, i int) error {
			return write(rec, "UpsertMonitorItem", func(ctx context.Context) error {
				return store.UpsertMonitorItem(ctx, &storagev1.MonitorItem{
					MonitorNamespace: namespace, MonitorName: monitor(i), Kind: kind(i), Number: int64(1 + i),
					Title: "item " + perfText(i, 8), Body: perfText(i*3, 80), HTMLURL: fmt.Sprintf("https://github.com/perf/r/pull/%d", 1+i),
					Author: fmt.Sprintf("user-%d", i%40), State: []string{"open", "open", "closed"}[i%3], LabelsJSON: `["orka","review"]`,
					SnapshotDigest: fmt.Sprintf("%064x", i), GitHubUpdatedAt: spread(i, sizes.MonitorItems), WorkflowPhase: "reviewed",
					BaseBranch: "main", HeadBranch: fmt.Sprintf("feature-%d", i), HeadSHA: fmt.Sprintf("%040x", i),
					CIState: []string{"success", "failure", "pending"}[i%3], LastVerdict: []string{"approve", "request_changes", ""}[i%3],
					RepairState: []string{"", "queued", "done"}[i%3], AutomergeState: []string{"", "eligible"}[i%2],
				})
			})
		})
	})
	phase("work actions", sizes.WorkActions, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.WorkActions), func(rec *perfRecorder, i int) error {
			return write(rec, "CreateWorkAction", func(ctx context.Context) error {
				status := []string{storagev1.WorkActionStatusSucceeded, storagev1.WorkActionStatusSucceeded,
					storagev1.WorkActionStatusFailed, storagev1.WorkActionStatusQueued, storagev1.WorkActionStatusCancelled}[i%5]
				return store.CreateWorkAction(ctx, &storagev1.WorkAction{
					ID: fmt.Sprintf("action-%06d", i), MonitorNamespace: namespace, MonitorName: monitor(i), RunID: runID(i),
					MonitorGeneration: 1, TargetKind: kind(i), TargetNumber: int64(1 + i%500), TargetSHA: fmt.Sprintf("%040x", i),
					Intent: "review", DesiredAction: []string{"review", "repair", "implement"}[i%3],
					DedupeKey: fmt.Sprintf("dedupe-%06d", i), Status: status, Phase: "done", Attempt: 1 + i%3,
					TaskName: seedTask(i), CreatedAt: spread(i, sizes.WorkActions),
				})
			})
		})
	})
	phase("action records", sizes.ActionRecords, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.ActionRecords), func(rec *perfRecorder, i int) error {
			return write(rec, "CreateActionRecord", func(ctx context.Context) error {
				return store.CreateActionRecord(ctx, &storagev1.ActionRecord{
					ID: fmt.Sprintf("record-%06d", i), MonitorNamespace: namespace, MonitorName: monitor(i), Kind: kind(i),
					Number: int64(1 + i%500), ActionKind: []string{"review", "repair", "triage"}[i%3], HeadSHA: fmt.Sprintf("%040x", i),
					TaskName: seedTask(i), WorkActionID: fmt.Sprintf("action-%06d", i%sizes.WorkActions),
					MonitorGeneration: 1, Verdict: []string{"approve", "request_changes"}[i%2], Confidence: "high",
					Summary: perfText(i, 40), PayloadJSON: `{"notes":"` + perfText(i*3, 60) + `"}`, CreatedAt: spread(i, sizes.ActionRecords),
				})
			})
		})
	})
	phase("review records", sizes.ReviewRecords, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.ReviewRecords), func(rec *perfRecorder, i int) error {
			return write(rec, "CreateReviewRecord", func(ctx context.Context) error {
				return store.CreateReviewRecord(ctx, &storagev1.ReviewRecord{
					ID: fmt.Sprintf("review-%06d", i), MonitorNamespace: namespace, MonitorName: monitor(i), Kind: "pull_request",
					Number: int64(1 + i%500), HeadSHA: fmt.Sprintf("%040x", i), TaskName: seedTask(i),
					TaskNamespace: namespace, Verdict: []string{"approve", "request_changes", "comment"}[i%3], Confidence: "medium",
					Repairable: i%2 == 0, FindingsJSON: `[{"title":"` + perfText(i, 8) + `"}]`, Summary: perfText(i*7, 80),
					RenderedComment: perfText(i*9, 120), CreatedAt: spread(i, sizes.ReviewRecords),
				})
			})
		})
	})
	phase("monitor events", sizes.MonitorEvents, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.MonitorEvents), func(rec *perfRecorder, i int) error {
			return write(rec, "CreateMonitorEvent", func(ctx context.Context) error {
				return store.CreateMonitorEvent(ctx, &storagev1.MonitorEvent{
					ID: fmt.Sprintf("mevent-%07d", i), MonitorNamespace: namespace, MonitorName: monitor(i), RunID: runID(i),
					ItemKind: kind(i), ItemNumber: int64(1 + i%500), ItemSHA: fmt.Sprintf("%040x", i%1000),
					EventType: []string{"selected", "skipped", "task_created", "review_published", "error"}[i%5], Actor: "orka",
					Summary: perfText(i, 20), MetadataJSON: `{"attempt":1}`, CreatedAt: spread(i, sizes.MonitorEvents),
				})
			})
		})
	})
}

// perfConn opens a connection of its own on the dataset's schema, with the
// session settings the provider's pools use.
func perfConn(t testing.TB, d *perfDataset) *pgx.Conn {
	t.Helper()
	config, err := pgx.ParseConfig(d.dsn)
	if err != nil {
		t.Fatalf("parse %s: %v", pgtest.DSNEnv, err)
	}
	if err := pgstore.ConfigureSession(config, d.schema); err != nil {
		t.Fatal(err)
	}
	config.RuntimeParams["application_name"] = "orka-perf-tools-" + perfRunID
	conn, err := pgx.ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatalf("connect to the test database: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// perfAnalyze analyzes every table of the dataset's schema, so the planner
// sees the seeded data and not the empty tables autovacuum may have last
// seen.
func perfAnalyze(t *testing.T, d *perfDataset) {
	t.Helper()
	conn := perfConn(t, d)
	rows, err := conn.Query(t.Context(), `SELECT c.relname FROM pg_class c
		WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = $1) AND c.relkind = 'r' ORDER BY 1`, d.schema)
	if err != nil {
		t.Fatalf("list the tables of %s: %v", d.schema, err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("list the tables of %s: %v", d.schema, err)
	}
	for _, table := range tables {
		if _, err := conn.Exec(t.Context(), `ANALYZE `+pgx.Identifier{d.schema, table}.Sanitize()); err != nil {
			t.Fatalf("analyze %s: %v", table, err)
		}
	}
}

// perfTableSizes renders the row estimates and sizes of the dataset's
// largest tables.
func perfTableSizes(t *testing.T, d *perfDataset) string {
	t.Helper()
	rows, err := perfConn(t, d).Query(t.Context(), `SELECT c.relname, c.reltuples::bigint,
			pg_size_pretty(pg_table_size(c.oid)), pg_size_pretty(pg_indexes_size(c.oid)), pg_total_relation_size(c.oid)
		FROM pg_class c
		WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = $1) AND c.relkind = 'r' AND c.reltuples > 0
		ORDER BY 5 DESC LIMIT 22`, d.schema)
	if err != nil {
		t.Fatalf("read table sizes: %v", err)
	}
	defer rows.Close()
	var lines []string
	var total int64
	for rows.Next() {
		var name, table, indexes string
		var tuples, bytes int64
		if err := rows.Scan(&name, &tuples, &table, &indexes, &bytes); err != nil {
			t.Fatalf("read table sizes: %v", err)
		}
		total += bytes
		lines = append(lines, fmt.Sprintf("%s\t%d\t%s\t%s", name, tuples, table, indexes))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read table sizes: %v", err)
	}
	return perfTable("table\trows\ttable size\tindex size", lines) + fmt.Sprintf("total of these: %.1f MiB\n", float64(total)/(1<<20))
}

// TestPerfSeed seeds the dataset, or reuses the kept one, and reports its
// size. It reads a sample of each family back through the provider, so a
// seed the provider cannot serve fails here.
func TestPerfSeed(t *testing.T) {
	cfg := perfLoadConfig(t)
	d := perfSeededDataset(t, cfg)
	ctx := t.Context()
	sample := perfSeedTask(d.sizes, d.meta.Base, 0)
	mix := perfDefaultMix

	session, err := d.store.GetSession(ctx, sample.namespace, sample.session)
	if err != nil {
		t.Fatalf("read a seeded session: %v", err)
	}
	if session.MessageCount != mix.messages() || len(session.Messages) != mix.messages() || session.ActiveTask != "" {
		t.Errorf("seeded session has %d messages (count %d) and lock %q, want %d and none",
			len(session.Messages), session.MessageCount, session.ActiveTask, mix.messages())
	}
	events, err := d.store.ListExecutionEvents(ctx, storagev1.ExecutionEventFilter{Namespace: sample.namespace, StreamID: sample.name})
	if err != nil || len(events) != mix.events() {
		t.Errorf("seeded Task has %d execution events (%v), want %d", len(events), err, mix.events())
	}
	observations, err := d.store.ListTaskCounterObservations(ctx, sample.namespace, sample.uid)
	if err != nil || len(observations) != mix.usage() {
		t.Errorf("seeded Task has %d usage observations (%v), want %d", len(observations), err, mix.usage())
	}
	if _, err := d.store.GetResult(ctx, sample.namespace, sample.name); err != nil {
		t.Errorf("read a seeded result: %v", err)
	}
	counts, err := d.store.GetFindingCounts(ctx, perfNamespace(0), perfMainRepo)
	if err != nil || counts.Total == 0 {
		t.Errorf("seeded findings: %+v (%v)", counts, err)
	}
	runs, _, err := d.store.ListMonitorRuns(ctx, storagev1.MonitorRunFilter{Namespace: perfNamespace(0), Limit: 5})
	if err != nil || len(runs) == 0 {
		t.Errorf("seeded monitor runs: %d (%v)", len(runs), err)
	}
	var receipts int64
	if err := perfConn(t, d).QueryRow(ctx, `SELECT count(*) FROM operation_receipts`).Scan(&receipts); err != nil {
		t.Fatalf("count operation receipts: %v", err)
	}
	t.Logf("dataset %s (scale %g, reused %t): %d Tasks in %d namespaces, %d operation receipts\n%s",
		d.schema, cfg.scale, d.reused, d.sizes.Tasks, d.sizes.Namespaces, receipts, perfTableSizes(t, d))
	if unimplemented := pgstore.UnimplementedMethods(); len(unimplemented) > 0 {
		t.Logf("%d contract methods are not implemented and return ErrIncompatible; the harness calls none of them:\n  %s",
			len(unimplemented), strings.Join(unimplemented, ", "))
	}
}

// perfStatement is one statement the provider ran, with its arguments.
type perfStatement struct {
	sql  string
	args []any
}

// perfFailure is a statement that failed with a serialization failure or a
// deadlock, which the provider answers by running the transaction again.
type perfFailure struct {
	label, statement, reason string
}

// perfCapture is a pgx tracer of a provider's pools. It counts the
// serialization failures and deadlocks by the call and the statement they
// hit, and, while on, records each statement sent, whether on its own or in
// a batch, with its arguments.
type perfCapture struct {
	on         atomic.Bool
	mu         sync.Mutex
	statements []perfStatement
	failures   map[perfFailure]int
}

func perfNewCapture() *perfCapture { return &perfCapture{failures: map[perfFailure]int{}} }

// perfSQLKey carries a statement from the start of its trace to the end.
type perfSQLKey struct{}

func (c *perfCapture) add(sql string, args []any) {
	if !c.on.Load() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.statements = append(c.statements, perfStatement{sql: sql, args: slices.Clone(args)})
}

var perfDigits = regexp.MustCompile(`[0-9]+`)

// failed counts err when it is a serialization failure or a deadlock.
func (c *perfCapture) failed(ctx context.Context, sql string, err error) {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || (pgErr.Code != "40001" && pgErr.Code != "40P01") {
		return
	}
	reason := pgErr.Message
	if detail := strings.TrimPrefix(pgErr.Detail, "Reason code: "); pgErr.Code == "40001" && detail != "" {
		reason = strings.TrimSuffix(detail, ".")
	}
	statement := strings.Join(strings.Fields(sql), " ")
	if len(statement) > 64 {
		statement = statement[:64]
	}
	label, _ := ctx.Value(perfLabelKey{}).(string)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failures[perfFailure{label: label, statement: statement, reason: perfDigits.ReplaceAllString(reason, "N")}]++
}

func (c *perfCapture) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	c.add(data.SQL, data.Args)
	return context.WithValue(ctx, perfSQLKey{}, data.SQL)
}

func (c *perfCapture) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err != nil {
		sql, _ := ctx.Value(perfSQLKey{}).(string)
		c.failed(ctx, sql, data.Err)
	}
}

func (c *perfCapture) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	for _, queued := range data.Batch.QueuedQueries {
		c.add(queued.SQL, queued.Arguments)
	}
	return ctx
}

func (c *perfCapture) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	if data.Err != nil {
		c.failed(ctx, data.SQL, data.Err)
	}
}

func (c *perfCapture) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// failureTables renders the failures counted so far, by call and by
// statement and reason, most frequent first.
func (c *perfCapture) failureTables(top int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.failures) == 0 {
		return "  none\n"
	}
	byLabel, byStatement := map[string]int{}, map[string]int{}
	for failure, n := range c.failures {
		byLabel[failure.label] += n
		byStatement[failure.statement+"\t"+failure.reason] += n
	}
	render := func(header string, counts map[string]int) string {
		keys := make([]string, 0, len(counts))
		for key := range counts {
			keys = append(keys, key)
		}
		slices.SortFunc(keys, func(a, b string) int { return cmp.Or(cmp.Compare(counts[b], counts[a]), cmp.Compare(a, b)) })
		rows := make([]string, 0, top)
		for _, key := range keys[:min(len(keys), top)] {
			rows = append(rows, fmt.Sprintf("%d\t%s", counts[key], key))
		}
		return perfTable(header, rows)
	}
	return render("failures\tcall", byLabel) + render("failures\tstatement\treason", byStatement)
}

// record returns the statements fn made the provider run, without the
// transaction control and the dataset row read that every call makes.
func (c *perfCapture) record(fn func()) []perfStatement {
	c.mu.Lock()
	c.statements = nil
	c.mu.Unlock()
	c.on.Store(true)
	fn()
	c.on.Store(false)
	c.mu.Lock()
	defer c.mu.Unlock()
	var kept []perfStatement
	for _, statement := range c.statements {
		lower := strings.ToLower(strings.TrimSpace(statement.sql))
		if strings.HasPrefix(lower, "begin") || strings.HasPrefix(lower, "commit") || strings.HasPrefix(lower, "rollback") ||
			strings.HasPrefix(lower, "select dataset_id, origin, state") {
			continue
		}
		kept = append(kept, statement)
	}
	return kept
}

// perfQuote returns value as an SQL string literal.
func perfQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// perfLiteral returns arg, an argument the provider passed to pgx, as an SQL
// literal.
func perfLiteral(arg any) (string, error) {
	switch v := arg.(type) {
	case nil:
		return "NULL", nil
	case string:
		return perfQuote(v), nil
	case *string:
		if v == nil {
			return "NULL", nil
		}
		return perfQuote(*v), nil
	case []byte:
		if v == nil {
			return "NULL", nil
		}
		return `'\x` + hex.EncodeToString(v) + `'::bytea`, nil
	case json.RawMessage:
		return perfLiteral([]byte(v))
	case bool:
		return strconv.FormatBool(v), nil
	case int:
		return strconv.Itoa(v), nil
	case int32:
		return strconv.FormatInt(int64(v), 10), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case *int:
		if v == nil {
			return "NULL", nil
		}
		return strconv.Itoa(*v), nil
	case *int64:
		if v == nil {
			return "NULL", nil
		}
		return strconv.FormatInt(*v, 10), nil
	case time.Time:
		return perfQuote(v.UTC().Format(time.RFC3339Nano)) + "::timestamptz", nil
	case []string:
		quoted := make([]string, len(v))
		for i, element := range v {
			quoted[i] = perfQuote(element)
		}
		return "ARRAY[" + strings.Join(quoted, ", ") + "]::text[]", nil
	case []int64:
		elements := make([]string, len(v))
		for i, element := range v {
			elements[i] = strconv.FormatInt(element, 10)
		}
		return "ARRAY[" + strings.Join(elements, ", ") + "]::bigint[]", nil
	default:
		return "", fmt.Errorf("no SQL literal for an argument of type %T", arg)
	}
}

// perfPlanMode says how PostgreSQL plans an explained statement. pgx
// prepares and caches every statement the provider runs, so on a long-lived
// pool connection a statement is planned as a prepared statement is: for its
// argument values the first five times, and from then on with the generic
// plan, made without them, whenever PostgreSQL estimates that one no dearer.
type perfPlanMode struct {
	setting string
	// warm is how many times the statement is planned before the plan that
	// is reported.
	warm int
	// analyze runs the statement, for the plan's timings and buffers.
	analyze bool
}

var (
	perfCustomPlan  = perfPlanMode{setting: "force_custom_plan", analyze: true}
	perfGenericPlan = perfPlanMode{setting: "force_generic_plan", analyze: true}
	// perfSettledPlan is the plan of the sixth execution, which is the one
	// a cached statement keeps.
	perfSettledPlan = perfPlanMode{setting: "auto", warm: 5}
)

// perfExplainPlan explains sql with args on the dataset, in a transaction it
// rolls back, and returns the plan: with EXPLAIN (ANALYZE, BUFFERS) when the
// mode runs the statement. The statement is prepared and executed with its
// arguments as literals, so it is planned as a pool connection's cached
// statement is.
func perfExplainPlan(t testing.TB, d *perfDataset, mode perfPlanMode, sql string, args ...any) (string, error) {
	t.Helper()
	literals := make([]string, len(args))
	for i, arg := range args {
		literal, err := perfLiteral(arg)
		if err != nil {
			return "", fmt.Errorf("argument $%d: %w", i+1, err)
		}
		literals[i] = literal
	}
	ctx := t.Context()
	conn := perfConn(t, d)
	defer func() { _ = conn.Close(context.Background()) }()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	simple := pgx.QueryExecModeSimpleProtocol
	if _, err := tx.Exec(ctx, `SET LOCAL plan_cache_mode = `+mode.setting, simple); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `PREPARE perf_explained AS `+sql, simple); err != nil {
		return "", fmt.Errorf("prepare: %w", err)
	}
	execute := ` EXECUTE perf_explained`
	if len(literals) > 0 {
		execute += `(` + strings.Join(literals, ", ") + `)`
	}
	for range mode.warm {
		if _, err := tx.Exec(ctx, `EXPLAIN`+execute, simple); err != nil {
			return "", err
		}
	}
	options := ``
	if mode.analyze {
		options = ` (ANALYZE, BUFFERS)`
	}
	rows, err := tx.Query(ctx, `EXPLAIN`+options+execute, simple)
	if err != nil {
		return "", err
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", err
	}
	return strings.Join(lines, "\n"), nil
}

// perfExplain prints the EXPLAIN (ANALYZE, BUFFERS) plan of sql with args on
// the dataset: the plan for those argument values and, when its shape
// differs, the generic plan and which of the two a cached statement keeps.
// Nothing the statement writes is kept. It reports whether the statement
// could be explained, and prints why when it could not.
func perfExplain(t testing.TB, d *perfDataset, title, sql string, args ...any) bool {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "EXPLAIN %s\n  %s\n", title, strings.Join(strings.Fields(sql), " "))
	if len(args) > 0 {
		fmt.Fprintf(&b, "  args: %s\n", perfArgs(args))
	}
	custom, err := perfExplainPlan(t, d, perfCustomPlan, sql, args...)
	if err != nil {
		fmt.Fprintf(&b, "  not explained: %v\n", err)
		t.Log(b.String())
		return false
	}
	fmt.Fprintf(&b, "-- plan for these arguments\n%s\n", custom)
	if len(args) > 0 {
		generic, err := perfExplainPlan(t, d, perfGenericPlan, sql, args...)
		switch {
		case err != nil:
			fmt.Fprintf(&b, "-- generic plan not explained: %v\n", err)
		case perfPlanShape(generic) == perfPlanShape(custom):
			fmt.Fprintf(&b, "-- generic plan: same shape (%s)\n", perfPlanTime(generic))
		default:
			keeps := "the plan for its arguments"
			if settled, err := perfExplainPlan(t, d, perfSettledPlan, sql, args...); err != nil {
				keeps = "not determined: " + err.Error()
			} else if perfPlanShape(settled) == perfPlanShape(generic) {
				keeps = "THE GENERIC PLAN"
			}
			fmt.Fprintf(&b, "-- generic plan DIFFERS; from its sixth execution a cached statement keeps: %s\n%s\n", keeps, generic)
		}
	}
	t.Log(b.String())
	return true
}

// perfArgs renders a statement's arguments, long ones cut.
func perfArgs(args []any) string {
	parts := make([]string, len(args))
	for i, arg := range args {
		literal, err := perfLiteral(arg)
		if err != nil {
			literal = fmt.Sprintf("%v", arg)
		}
		if len(literal) > 80 {
			literal = literal[:77] + "..."
		}
		parts[i] = fmt.Sprintf("$%d=%s", i+1, literal)
	}
	return strings.Join(parts, " ")
}

var perfPlanNumbers = regexp.MustCompile(`\s+\((cost|actual|never executed)[^)]*\)`)

// perfPlanShape reduces a plan to its nodes: which scans and joins run on
// which relations and indexes, without costs, timings or conditions.
func perfPlanShape(plan string) string {
	var nodes []string
	for i, line := range strings.Split(plan, "\n") {
		trimmed := strings.TrimSpace(line)
		if i == 0 || strings.HasPrefix(trimmed, "->") {
			nodes = append(nodes, perfPlanNumbers.ReplaceAllString(line, ""))
		}
	}
	return strings.Join(nodes, "\n")
}

// perfPlanTime returns a plan's execution time line.
func perfPlanTime(plan string) string {
	for line := range strings.SplitSeq(plan, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "Execution Time") {
			return strings.TrimSpace(line)
		}
	}
	return "no execution time"
}

// perfExplainStatements explains each distinct statement of statements.
func perfExplainStatements(t *testing.T, d *perfDataset, title string, statements []perfStatement) {
	t.Helper()
	seen := map[string]bool{}
	for _, statement := range statements {
		// A SELECT of no table, such as the read of the database clock, has no
		// plan worth printing.
		lower := strings.ToLower(statement.sql)
		if seen[statement.sql] || strings.HasPrefix(strings.TrimSpace(lower), "select") && !strings.Contains(lower, "from") {
			continue
		}
		seen[statement.sql] = true
		perfExplain(t, d, title, statement.sql, statement.args...)
	}
}

// perfRead is one dashboard read: it returns how many records it read.
type perfRead struct {
	name string
	run  func(ctx context.Context) (int, error)
}

func perfLen[T any](items []T, err error) (int, error) { return len(items), err }

func perfLenPage[T, X any](items []T, _ X, err error) (int, error) { return len(items), err }

// perfDeepPageNumber is how deep the deep page of each list is.
const perfDeepPageNumber = 50

// perfDeepPage returns the deep page of a list of total records, limit a
// page, or the last page of a shorter list, and that page's offset.
func perfDeepPage(total, limit int) (page, offset int) {
	page = max(1, min(perfDeepPageNumber, (total+limit-1)/limit))
	return page, (page - 1) * limit
}

// perfCount counts the rows of a dataset query.
func perfCount(t *testing.T, conn *pgx.Conn, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := conn.QueryRow(t.Context(), `SELECT count(*) FROM `+sql, args...).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", sql, err)
	}
	return n
}

// perfDashboardReads are the reads a dashboard makes of the seeded dataset:
// lists at their first page and about fifty pages deep, a Task's event
// stream, a Session's transcript, usage reports, transcript searches and the
// security and repository monitor lists.
func perfDashboardReads(t *testing.T, d *perfDataset) []perfRead {
	t.Helper()
	store, sizes := d.store, d.sizes
	ns := perfNamespace(0)
	conn := perfConn(t, d)
	// A Task in the middle of the first namespace's history.
	var task perfTask
	for i := sizes.Tasks / 2; ; i++ {
		if task = perfSeedTask(sizes, d.meta.Base, i%sizes.Tasks); task.namespace == ns && !task.turn {
			break
		}
	}
	var streams, sessions []string
	for i := 0; len(streams) < 50 && i < sizes.Tasks; i++ {
		if other := perfSeedTask(sizes, d.meta.Base, i); other.namespace == ns {
			streams = append(streams, other.name)
			if len(sessions) < 20 {
				sessions = append(sessions, other.session)
			}
		}
	}

	const sessionLimit = 20
	sessionPage, _ := perfDeepPage(perfCount(t, conn, `sessions WHERE namespace = $1`, ns), sessionLimit)
	// Sessions page by key, so the deep page's cursor comes from walking to
	// it, outside the timed read.
	var sessionCursor *storagev1.SessionPageCursor
	for range sessionPage - 1 {
		page, more, err := store.ListSessionsPage(t.Context(), ns, sessionCursor, sessionLimit, "")
		if err != nil {
			t.Fatalf("walk the session pages: %v", err)
		}
		if !more || len(page) == 0 {
			break
		}
		last := page[len(page)-1]
		sessionCursor = &storagev1.SessionPageCursor{CreatedAt: last.CreatedAt, Name: last.Name}
	}

	offsetCursor := func(offset int) string {
		if offset == 0 {
			return ""
		}
		return strconv.Itoa(offset)
	}
	const findingLimit = 50
	findingPage, findingOffset := perfDeepPage(perfCount(t, conn,
		`security_findings WHERE namespace = $1 AND repository_scan = $2 AND duplicate_of = ''`, ns, perfMainRepo), findingLimit)
	recommendedPage, recommendedOffset := perfDeepPage(perfCount(t, conn, `security_findings WHERE namespace = $1
		AND repository_scan = $2 AND duplicate_of = '' AND validation_status <> 'failed'
		AND state NOT IN ('dismissed','suppressed','false_positive','fixed','resolved')`, ns, perfMainRepo), findingLimit)
	const runLimit = 20
	runPage, runOffset := perfDeepPage(perfCount(t, conn,
		`security_scan_runs WHERE namespace = $1 AND repository_scan = $2`, ns, perfMainRepo), runLimit)
	const monitorLimit = 20
	deepMonitor := func(table string) (int, string) {
		page, offset := perfDeepPage(perfCount(t, conn, table+` WHERE monitor_namespace = $1`, ns), monitorLimit)
		return page, offsetCursor(offset)
	}
	monitorRunPage, monitorRunCursor := deepMonitor("monitor_runs")
	monitorItemPage, monitorItemCursor := deepMonitor("monitor_items")
	workActionPage, workActionCursor := deepMonitor("work_actions")
	monitorEventPage, monitorEventCursor := deepMonitor("monitor_events")
	// The seeded history ends when the dataset was seeded, however long ago.
	seededUntil := d.meta.Base.Add(perfSeedWindow)

	search := func(filter storagev1.TranscriptSearchFilter) func(ctx context.Context) (int, error) {
		filter.Namespace = ns
		return func(ctx context.Context) (int, error) { return perfLen(store.SearchTranscript(ctx, filter)) }
	}
	usage := func(filter storagev1.UsageFilter) func(ctx context.Context) (int, error) {
		filter.Namespaces = []string{ns}
		return func(ctx context.Context) (int, error) {
			data, err := store.LoadUsage(ctx, filter)
			return len(data.Tasks) + len(data.Observations) + len(data.Works), err
		}
	}
	findings := func(filter storagev1.FindingFilter) func(ctx context.Context) (int, error) {
		filter.Namespace, filter.Limit = ns, findingLimit
		return func(ctx context.Context) (int, error) { return perfLenPage(store.ListFindings(ctx, filter)) }
	}
	return []perfRead{
		{"ListSessions (whole namespace)", func(ctx context.Context) (int, error) {
			return perfLen(store.ListSessions(ctx, ns))
		}},
		{"ListSessionsPage page 1", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListSessionsPage(ctx, ns, nil, sessionLimit, ""))
		}},
		{"ListSessionsPage page 1, no gateway", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListSessionsPage(ctx, ns, nil, sessionLimit, storagev1.SessionTypeGateway))
		}},
		{fmt.Sprintf("ListSessionsPage page %d (deep)", sessionPage), func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListSessionsPage(ctx, ns, sessionCursor, sessionLimit, ""))
		}},
		{"GetSession (with transcript)", func(ctx context.Context) (int, error) {
			session, err := store.GetSession(ctx, ns, task.session)
			if err != nil {
				return 0, err
			}
			return len(session.Messages), nil
		}},
		{"LoadTranscript (all)", func(ctx context.Context) (int, error) {
			return perfLen(store.LoadTranscript(ctx, ns, task.session, 0))
		}},
		{"LoadTranscript (last 10)", func(ctx context.Context) (int, error) {
			return perfLen(store.LoadTranscript(ctx, ns, task.session, 10))
		}},
		{"ListExecutionEvents (task stream)", func(ctx context.Context) (int, error) {
			return perfLen(store.ListExecutionEvents(ctx, storagev1.ExecutionEventFilter{Namespace: ns, StreamID: task.name}))
		}},
		{"ListExecutionEvents (tail after seq 40)", func(ctx context.Context) (int, error) {
			return perfLen(store.ListExecutionEvents(ctx, storagev1.ExecutionEventFilter{Namespace: ns, StreamID: task.name, AfterSeq: 40}))
		}},
		{"ListExecutionEvents (by type)", func(ctx context.Context) (int, error) {
			return perfLen(store.ListExecutionEvents(ctx, storagev1.ExecutionEventFilter{Namespace: ns, StreamID: task.name,
				EventTypes: []string{storagev1.ExecutionEventTypeToolCallStarted, storagev1.ExecutionEventTypeToolCallCompleted}}))
		}},
		{"ListExecutionEvents (by task name)", func(ctx context.Context) (int, error) {
			return perfLen(store.ListExecutionEvents(ctx, storagev1.ExecutionEventFilter{Namespace: ns, TaskName: task.name}))
		}},
		{"ListSessionExecutionEvents", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListSessionExecutionEvents(ctx,
				storagev1.SessionExecutionEventFilter{Namespace: ns, SessionName: task.session}))
		}},
		{fmt.Sprintf("GetLatestExecutionEventSeqs (%d streams)", len(streams)), func(ctx context.Context) (int, error) {
			seqs, err := store.GetLatestExecutionEventSeqs(ctx, ns, storagev1.ExecutionEventStreamTypeTask, streams)
			return len(seqs), err
		}},
		{"GetResult", func(ctx context.Context) (int, error) {
			_, err := store.GetResult(ctx, ns, task.name)
			return 1, err
		}},
		{"LoadUsage (namespace, all time)", usage(storagev1.UsageFilter{})},
		{"LoadUsage (namespace, last 7 days)", usage(storagev1.UsageFilter{
			From: seededUntil.Add(-7 * 24 * time.Hour), Until: seededUntil})},
		{"LoadUsage (namespace, one model)", usage(storagev1.UsageFilter{Model: "model-b"})},
		{"LoadUsage (namespace, one repository)", usage(storagev1.UsageFilter{Repository: "perf/repo-0"})},
		{"ListTaskCounterObservations", func(ctx context.Context) (int, error) {
			return perfLen(store.ListTaskCounterObservations(ctx, ns, task.uid))
		}},
		{fmt.Sprintf("ListUsageTasksInSessions (%d sessions)", len(sessions)), func(ctx context.Context) (int, error) {
			return perfLen(store.ListUsageTasksInSessions(ctx, ns, "", sessions, time.Time{}, 100))
		}},
		{"SearchTranscript common term", search(storagev1.TranscriptSearchFilter{Query: perfCommonTerm})},
		{"SearchTranscript sparse term (1 in 100)", search(storagev1.TranscriptSearchFilter{Query: perfSparseTerm})},
		{"SearchTranscript rare term", search(storagev1.TranscriptSearchFilter{Query: perfRareTerm})},
		{"SearchTranscript missing term", search(storagev1.TranscriptSearchFilter{Query: perfMissingTerm})},
		{"SearchTranscript two terms, one role", search(storagev1.TranscriptSearchFilter{
			Query: perfCommonTerm + " rollback", Roles: []string{"assistant"}, Limit: 50})},
		{"SearchTranscript missing term, one session", search(storagev1.TranscriptSearchFilter{
			Query: perfMissingTerm, SessionName: task.session})},
		{"ListFindings repo page 1", findings(storagev1.FindingFilter{RepositoryScan: perfMainRepo})},
		{fmt.Sprintf("ListFindings repo page %d (deep)", findingPage), findings(storagev1.FindingFilter{
			RepositoryScan: perfMainRepo, Cursor: offsetCursor(findingOffset)})},
		{"ListFindings repo, high and open", findings(storagev1.FindingFilter{
			RepositoryScan: perfMainRepo, Severity: "high", State: "open"})},
		{"ListFindings repo, one slice", findings(storagev1.FindingFilter{RepositoryScan: perfMainRepo, SliceID: "slice-0000"})},
		{"ListFindings repo, recommended page 1", findings(storagev1.FindingFilter{RepositoryScan: perfMainRepo, Recommended: true})},
		{fmt.Sprintf("ListFindings repo, recommended page %d (deep)", recommendedPage), findings(storagev1.FindingFilter{
			RepositoryScan: perfMainRepo, Recommended: true, Cursor: offsetCursor(recommendedOffset)})},
		{"ListFindings namespace page 1", findings(storagev1.FindingFilter{})},
		{"GetFindingCounts", func(ctx context.Context) (int, error) {
			counts, err := store.GetFindingCounts(ctx, ns, perfMainRepo)
			return int(counts.Total), err
		}},
		{"ListScanRuns page 1", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListScanRuns(ctx, ns, perfMainRepo, runLimit, ""))
		}},
		{fmt.Sprintf("ListScanRuns page %d (deep)", runPage), func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListScanRuns(ctx, ns, perfMainRepo, runLimit, offsetCursor(runOffset)))
		}},
		{"ListReviewSlices", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListReviewSlices(ctx, storagev1.ReviewSliceFilter{Namespace: ns, RepositoryScan: perfMainRepo}))
		}},
		{"ListDroppedFindings (one run)", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListDroppedFindings(ctx, storagev1.DroppedFindingFilter{
				Namespace: ns, RepositoryScan: perfMainRepo, ScanRunID: perfScanRunID(perfMainRepo, 0)}))
		}},
		{"ListDroppedFindings (reason contains)", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListDroppedFindings(ctx, storagev1.DroppedFindingFilter{
				Namespace: ns, RepositoryScan: perfMainRepo, ReasonContains: "confidence"}))
		}},
		{"ListMonitorRuns page 1", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorRuns(ctx, storagev1.MonitorRunFilter{Namespace: ns, Limit: monitorLimit}))
		}},
		{fmt.Sprintf("ListMonitorRuns page %d (deep)", monitorRunPage), func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorRuns(ctx,
				storagev1.MonitorRunFilter{Namespace: ns, Limit: monitorLimit, Cursor: monitorRunCursor}))
		}},
		{"ListMonitorRuns one monitor", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorRuns(ctx,
				storagev1.MonitorRunFilter{Namespace: ns, MonitorName: "monitor-03", Limit: monitorLimit}))
		}},
		{"ListMonitorItems page 1", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorItems(ctx, storagev1.MonitorItemFilter{Namespace: ns, Limit: monitorLimit}))
		}},
		{fmt.Sprintf("ListMonitorItems page %d (deep)", monitorItemPage), func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorItems(ctx,
				storagev1.MonitorItemFilter{Namespace: ns, Limit: monitorLimit, Cursor: monitorItemCursor}))
		}},
		{"ListMonitorItems open pull requests", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorItems(ctx, storagev1.MonitorItemFilter{
				Namespace: ns, MonitorName: "monitor-03", Kind: "pull_request", State: "open", Limit: monitorLimit}))
		}},
		{"ListWorkActions page 1", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListWorkActions(ctx, storagev1.WorkActionFilter{Namespace: ns, Limit: monitorLimit}))
		}},
		{fmt.Sprintf("ListWorkActions page %d (deep)", workActionPage), func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListWorkActions(ctx,
				storagev1.WorkActionFilter{Namespace: ns, Limit: monitorLimit, Cursor: workActionCursor}))
		}},
		{"ListWorkActions queued", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListWorkActions(ctx,
				storagev1.WorkActionFilter{Namespace: ns, Status: storagev1.WorkActionStatusQueued, Limit: monitorLimit}))
		}},
		{"ListActionRecords page 1", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListActionRecords(ctx, storagev1.ActionRecordFilter{Namespace: ns, Limit: monitorLimit}))
		}},
		{"ListReviewRecords page 1", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListReviewRecords(ctx, storagev1.ReviewRecordFilter{Namespace: ns, Limit: monitorLimit}))
		}},
		{"ListMonitorEvents page 1", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorEvents(ctx, storagev1.MonitorEventFilter{Namespace: ns, Limit: monitorLimit}))
		}},
		{fmt.Sprintf("ListMonitorEvents page %d (deep)", monitorEventPage), func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorEvents(ctx,
				storagev1.MonitorEventFilter{Namespace: ns, Limit: monitorLimit, Cursor: monitorEventCursor}))
		}},
		{"ListMonitorEvents one run", func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListMonitorEvents(ctx,
				storagev1.MonitorEventFilter{Namespace: ns, RunID: "mrun-000003", Limit: monitorLimit}))
		}},
		{"Describe", func(ctx context.Context) (int, error) {
			_, err := store.Describe(ctx)
			return 1, err
		}},
		{"HealthCheck", func(ctx context.Context) (int, error) { return 1, store.HealthCheck(ctx) }},
	}
}

// TestPerfDashboard times each dashboard read on the seeded dataset: after
// the warm-up iterations, which also take each cached statement past the
// executions PostgreSQL plans for its arguments, it reports the latency
// distribution of the timed ones and how many records the read returned.
func TestPerfDashboard(t *testing.T) {
	cfg := perfLoadConfig(t)
	d := perfSeededDataset(t, cfg)
	reads := perfDashboardReads(t, d)
	rows := make([]string, 0, len(reads))
	var empty []string
	for _, read := range reads {
		samples := make([]time.Duration, 0, cfg.iterations)
		records := 0
		for i := range cfg.warmup + cfg.iterations {
			ctx, cancel := context.WithTimeout(t.Context(), perfCallTimeout)
			start := time.Now()
			n, err := read.run(ctx)
			elapsed := time.Since(start)
			cancel()
			if err != nil {
				t.Errorf("%s: %v", read.name, err)
				break
			}
			if records = n; i >= cfg.warmup {
				samples = append(samples, elapsed)
			}
		}
		s := perfSummarize(samples)
		note := ""
		if records == 0 {
			note = "returned nothing"
			empty = append(empty, read.name)
		}
		rows = append(rows, fmt.Sprintf("%s\t%d\t%s\t%s\t%s\t%s\t%s", read.name, records, perfMS(s.p50), perfMS(s.p95),
			perfMS(s.p99), perfMS(s.max), note))
	}
	t.Logf("dashboard reads on %s (scale %g, %d Tasks, %d findings): %d timed iterations after %d warm-up, one reader,"+
		" main pool of %d\n%s", d.schema, cfg.scale, d.sizes.Tasks, d.sizes.Findings, cfg.iterations, cfg.warmup, cfg.maxConns,
		perfTable("read\trecords\tp50 ms\tp95 ms\tp99 ms\tmax ms\t", rows))
	if len(empty) > 0 {
		t.Logf("reads that returned nothing, expected only of the missing-term searches: %s", strings.Join(empty, "; "))
	}
	if cfg.explain {
		perfExplainReads(t, d, reads, nil)
	}
}

// perfExplainReads explains the statements of each read whose name contains
// one of parts, or of every read for no parts.
func perfExplainReads(t *testing.T, d *perfDataset, reads []perfRead, parts []string) {
	t.Helper()
	for _, read := range reads {
		lower := strings.ToLower(read.name)
		if len(parts) > 0 && !slices.ContainsFunc(parts, func(part string) bool { return strings.Contains(lower, part) }) {
			continue
		}
		statements := d.capture.record(func() {
			if _, err := read.run(t.Context()); err != nil {
				t.Errorf("%s: %v", read.name, err)
			}
		})
		perfExplainStatements(t, d, read.name, statements)
	}
}

// TestPerfExplain prints EXPLAIN (ANALYZE, BUFFERS) plans on the seeded
// dataset: of ORKA_PERF_EXPLAIN_SQL when it is set, of one Task lifecycle's
// statements with ORKA_PERF_EXPLAIN_WRITES=1, and otherwise of the dashboard
// reads ORKA_PERF_EXPLAIN_READ names, or of all of them.
func TestPerfExplain(t *testing.T) {
	cfg := perfLoadConfig(t)
	d := perfSeededDataset(t, cfg)
	switch {
	case cfg.explainSQL != "":
		if !perfExplain(t, d, "ORKA_PERF_EXPLAIN_SQL", cfg.explainSQL) {
			t.Errorf("ORKA_PERF_EXPLAIN_SQL could not be explained")
		}
	case cfg.explainWrites:
		task := perfLiveTask("explain", "perf-live-explain", 0, 0)
		var runErr error
		statements := d.capture.record(func() { runErr = d.writer.runTask(t.Context(), perfNewRecorder(), task, perfDefaultMix) })
		if runErr != nil {
			t.Fatalf("run a Task lifecycle: %v", runErr)
		}
		// The lifecycle committed, so an insert explained again conflicts and
		// is reported as not explained; its reads and upserts are explained.
		perfExplainStatements(t, d, "task lifecycle", statements)
	default:
		perfExplainReads(t, d, perfDashboardReads(t, d), cfg.explainReads)
	}
}

// perfLiveTask is a Task of a concurrency run, named apart from every other
// run's.
func perfLiveTask(level, namespace string, worker, i int) perfTask {
	id := perfSpread(fmt.Sprintf("live-%s-%s-w%03d-%05d", perfRunID, level, worker, i))
	return perfTask{
		index: worker*100003 + i, namespace: namespace, name: "task-" + id, uid: "uid-" + id, session: "sess-" + id,
		at: time.Now().UTC().Truncate(time.Microsecond), model: "model-a", turn: i%4 == 0,
	}
}

// perfWaitSampler samples what the backends of one application wait for.
type perfWaitSampler struct {
	counts  map[string]int
	samples int
	stop    chan struct{}
	done    chan struct{}
}

// perfSampleWaits polls pg_stat_activity for the backends named appName
// until the returned sampler is stopped.
func perfSampleWaits(t *testing.T, d *perfDataset, appName string) *perfWaitSampler {
	t.Helper()
	conn := perfConn(t, d)
	s := &perfWaitSampler{counts: map[string]int{}, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-ticker.C:
			}
			rows, err := conn.Query(context.Background(), `SELECT state || ' / ' || coalesce(wait_event_type || ':' || wait_event, 'running')
					|| CASE WHEN wait_event_type = 'Lock' THEN ' / ' || left(regexp_replace(query, '\s+', ' ', 'g'), 70) ELSE '' END
				FROM pg_stat_activity WHERE application_name = $1 AND state <> 'idle'`, appName)
			if err != nil {
				return
			}
			waits, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return
			}
			s.samples++
			for _, wait := range waits {
				s.counts[wait]++
			}
		}
	}()
	return s
}

// report stops the sampler and renders the most common states as the mean
// number of backends in each.
func (s *perfWaitSampler) report() string {
	close(s.stop)
	<-s.done
	if s.samples == 0 {
		return "  no samples\n"
	}
	keys := make([]string, 0, len(s.counts))
	for key := range s.counts {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b string) int { return cmp.Or(cmp.Compare(s.counts[b], s.counts[a]), cmp.Compare(a, b)) })
	var b strings.Builder
	for _, key := range keys[:min(len(keys), 10)] {
		fmt.Fprintf(&b, "  %6.2f  %s\n", float64(s.counts[key])/float64(s.samples), key)
	}
	return b.String()
}

// perfLevelResult is the outcome of one concurrency level.
type perfLevelResult struct {
	goroutines, maxConns   int
	lifecycles, failed     int
	writes, windowWrites   int
	failedWrites, resent   int
	window                 time.Duration
	lifecycle              perfSummary
	retries                int64
	acquires, emptyAcquire int64
	acquireWait            time.Duration
}

// TestPerfConcurrentTasks runs Task lifecycles from N goroutines against a
// Store whose main pool holds ORKA_PERF_MAXCONNS connections, for
// ORKA_PERF_DURATION a level, and reports throughput, the latency of each
// write method, the transactions the Store ran again after a serialization
// failure or deadlock and the statements those hit, how the pool's acquires
// went and what the backends waited for. The Tasks share
// ORKA_PERF_NAMESPACES namespaces: usage observations take a per-namespace
// sequence, so fewer namespaces means more contention. It runs on the seeded
// dataset, or on an empty one with ORKA_PERF_EMPTY=1.
//
// Throughput is what committed inside the window. Each goroutine then
// finishes the lifecycle it is in, so every level completes lifecycles
// however long one takes; those count in the latencies and not in the
// throughput.
func TestPerfConcurrentTasks(t *testing.T) {
	cfg := perfLoadConfig(t)
	var d *perfDataset
	if cfg.empty {
		d = perfEmptyDataset(t, 2, cfg.randomOpIDs)
	} else {
		d = perfSeededDataset(t, cfg)
	}
	var maxConnections int
	if err := perfConn(t, d).QueryRow(t.Context(), `SELECT current_setting('max_connections')::int`).Scan(&maxConnections); err != nil {
		t.Fatalf("read max_connections: %v", err)
	}
	if int(cfg.maxConns)+16 > maxConnections {
		t.Fatalf("a main pool of %d does not fit the server's max_connections of %d", cfg.maxConns, maxConnections)
	}
	mix := perfDefaultMix
	var results []perfLevelResult
	for _, goroutines := range cfg.concurrency {
		t.Run(fmt.Sprintf("goroutines=%d", goroutines), func(t *testing.T) {
			results = append(results, perfRunLevel(t, cfg, d, mix, goroutines))
		})
	}
	rows := make([]string, 0, len(results))
	for _, r := range results {
		writesPerSecond := float64(r.windowWrites) / r.window.Seconds()
		rows = append(rows, fmt.Sprintf("%d\t%d\t%.1f\t%.0f\t%d\t%d\t%s\t%s\t%d\t%.2f\t%d\t%.0f%%\t%s",
			r.goroutines, r.maxConns, writesPerSecond/float64(mix.writes()), writesPerSecond, r.lifecycles, r.failed,
			perfMS(r.lifecycle.p50), perfMS(r.lifecycle.p99), r.retries, float64(r.retries)/float64(max(r.writes, 1)), r.resent,
			100*float64(r.emptyAcquire)/float64(max(r.acquires, 1)), perfMS(r.acquireWait/time.Duration(max(r.acquires, 1)))))
	}
	t.Logf("concurrent Task lifecycles on %s (empty %t), %d namespaces, a window of %s a level, %s operation IDs; each"+
		" lifecycle is %d writes (%d events, %d messages, %d usage observations)\n%s", d.schema, cfg.empty, cfg.namespaces,
		cfg.duration, map[bool]string{false: "time-ordered", true: "random"}[cfg.randomOpIDs], mix.writes(), mix.events(),
		mix.messages(), mix.usage(),
		perfTable("goroutines\tmaxconns\tlifecycles/s\twrites/s\tlifecycles done\tfailed\tlifecycle p50 ms\tp99 ms\t"+
			"provider retries\tper write\twrites sent again\tacquires that waited\tmean acquire ms", rows))
	if !cfg.empty && cfg.keep {
		t.Logf("these lifecycles stay in the kept schema %s, in namespaces perf-live-%s-*: it grows with every run."+
			" Drop it to seed it again, or run with ORKA_PERF_EMPTY=1 to leave it alone.", d.schema, perfRunID)
	}
}

// perfRunLevel runs one concurrency level on a Store of its own.
func perfRunLevel(t *testing.T, cfg perfConfig, d *perfDataset, mix perfMix, goroutines int) perfLevelResult {
	t.Helper()
	level := fmt.Sprintf("c%d", goroutines)
	appName := fmt.Sprintf("orka-perf-%s-%s", perfRunID, level)
	capture := perfNewCapture()
	store, pool := perfOpenStore(t, d.dsn, d.schema, cfg.maxConns, appName, capture)
	w := perfNewWriter(t, store, perfLiveOperationIDs(cfg.randomOpIDs))
	// Open the pool's connections before the clock starts.
	warm := make([]*pgxpool.Conn, 0, cfg.maxConns)
	for range cfg.maxConns {
		conn, err := pool.Acquire(t.Context())
		if err != nil {
			t.Fatalf("open the main pool: %v", err)
		}
		warm = append(warm, conn)
	}
	for _, conn := range warm {
		conn.Release()
	}

	namespaces := make([]string, cfg.namespaces)
	for i := range namespaces {
		namespaces[i] = fmt.Sprintf("perf-live-%s-%s-%02d", perfRunID, level, i)
	}
	before, retriesBefore := pool.Stat(), store.Retries()
	sampler := perfSampleWaits(t, d, appName)
	ctx := t.Context()
	var (
		mu         sync.Mutex
		merged     = perfNewRecorder()
		lifecycles []time.Duration
		failed     int
		firstErr   error
		wg         sync.WaitGroup
	)
	start := time.Now()
	deadline := start.Add(cfg.duration)
	// The pool's counters, the Store's and the backends' waits are read as
	// the window ends, before the goroutines thin out.
	var windowRetries int64
	var windowStat *pgxpool.Stat
	var waits string
	windowDone := make(chan struct{})
	go func() {
		defer close(windowDone)
		time.Sleep(time.Until(deadline))
		windowRetries, windowStat = store.Retries(), pool.Stat()
		waits = sampler.report()
	}()
	for worker := range goroutines {
		wg.Go(func() {
			rec := perfNewRecorder()
			rec.window = deadline
			var durations []time.Duration
			var workerFailed int
			var workerErr error
			for i := 0; i == 0 || time.Now().Before(deadline); i++ {
				task := perfLiveTask(level, namespaces[worker%len(namespaces)], worker, i)
				taskStart := time.Now()
				if err := w.runTask(ctx, rec, task, mix); err != nil {
					workerFailed++
					if workerErr == nil {
						workerErr = err
					}
					continue
				}
				durations = append(durations, time.Since(taskStart))
			}
			mu.Lock()
			defer mu.Unlock()
			merged.merge(rec)
			lifecycles = append(lifecycles, durations...)
			failed += workerFailed
			if firstErr == nil {
				firstErr = workerErr
			}
		})
	}
	wg.Wait()
	<-windowDone
	elapsed := time.Since(start)

	writes, failedWrites, resent := merged.calls()
	result := perfLevelResult{
		goroutines: goroutines, maxConns: int(cfg.maxConns), lifecycles: len(lifecycles), failed: failed, writes: writes,
		windowWrites: merged.inWindow, failedWrites: failedWrites, resent: resent, window: cfg.duration,
		lifecycle: perfSummarize(lifecycles), retries: store.Retries() - retriesBefore,
		acquires:     windowStat.AcquireCount() - before.AcquireCount(),
		emptyAcquire: windowStat.EmptyAcquireCount() - before.EmptyAcquireCount(),
		acquireWait:  windowStat.AcquireDuration() - before.AcquireDuration(),
	}
	writesPerSecond := float64(result.windowWrites) / cfg.duration.Seconds()
	var b strings.Builder
	fmt.Fprintf(&b, "%d goroutines, main pool of %d, %d namespaces, on %s: a window of %s, then %.1fs for the lifecycles"+
		" in flight\n", goroutines, cfg.maxConns, cfg.namespaces, d.schema, cfg.duration, (elapsed - cfg.duration).Seconds())
	fmt.Fprintf(&b, "throughput in the window: %.0f writes/s (%d committed), which is %.1f lifecycles/s at %d writes each\n",
		writesPerSecond, result.windowWrites, writesPerSecond/float64(mix.writes()), mix.writes())
	fmt.Fprintf(&b, "over the whole run: %d lifecycles completed, %d failed; %d writes committed, %d failed, %d sent again"+
		" after the provider gave up on them as unavailable\n", result.lifecycles, failed, writes, failedWrites, resent)
	fmt.Fprintf(&b, "lifecycle latency: p50 %s ms, p95 %s ms, p99 %s ms, max %s ms\n", perfMS(result.lifecycle.p50),
		perfMS(result.lifecycle.p95), perfMS(result.lifecycle.p99), perfMS(result.lifecycle.max))
	fmt.Fprintf(&b, "Store.Retries(): %d transactions run again, %.2f per committed write (%d of them in the window)\n",
		result.retries, float64(result.retries)/float64(max(writes, 1)), windowRetries-retriesBefore)
	fmt.Fprintf(&b, "pool.Stat() over the window: AcquireCount %d, EmptyAcquireCount %d (%.0f%% waited for a connection),"+
		" AcquireDuration %s (mean %s ms), EmptyAcquireWaitTime %s, CanceledAcquireCount %d, TotalConns %d of MaxConns %d\n",
		result.acquires, result.emptyAcquire, 100*float64(result.emptyAcquire)/float64(max(result.acquires, 1)),
		result.acquireWait.Round(time.Millisecond), perfMS(result.acquireWait/time.Duration(max(result.acquires, 1))),
		(windowStat.EmptyAcquireWaitTime() - before.EmptyAcquireWaitTime()).Round(time.Millisecond),
		windowStat.CanceledAcquireCount()-before.CanceledAcquireCount(), windowStat.TotalConns(), windowStat.MaxConns())
	fmt.Fprintf(&b, "write latency by method over the whole run, pool wait and retries included:\n%s", perfLatencyTable(merged))
	fmt.Fprintf(&b, "serialization failures and deadlocks, each answered by running the transaction again:\n%s",
		capture.failureTables(12))
	fmt.Fprintf(&b, "mean backends by state / wait event in the window, of %d (Lock waits with their statement):\n%s",
		cfg.maxConns, waits)
	if failedWrites > 0 {
		fmt.Fprintf(&b, "failed writes:\n%s", perfErrorKinds(merged))
	}
	t.Log(b.String())
	if result.lifecycles == 0 {
		t.Errorf("no Task lifecycle completed; first error: %v", firstErr)
	}
	return result
}
