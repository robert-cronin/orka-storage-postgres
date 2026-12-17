package pgstore_test

// A performance harness for the PostgreSQL provider. It is not part of the
// normal suite: every test here skips unless ORKA_PERF=1.
//
//	ORKA_PERF=1 ORKA_PERF_KEEP=1 ORKA_PERF_SCALE=0.05 \
//	  go test ./internal/pgstore -run 'TestPerf' -count=1 -v -timeout 30m
//
// TestPerfSeed seeds a dataset through the provider's own write methods,
// TestPerfDashboard times dashboard reads on it, TestPerfConcurrentTasks runs
// concurrent Task lifecycles against a Store with a bounded main pool,
// TestPerfMixed runs them with dashboard readers on the same Store, and
// TestPerfExplain prints EXPLAIN (ANALYZE, BUFFERS) plans of the provider's
// statements or of any SQL; perfExplain is the helper for a statement of a
// test's own. Run without -race: the detector's overhead would be what is
// measured.
//
// Every schema the harness creates is named perf_..., and it drops no other.
// Without ORKA_PERF_KEEP the seeded schema is dropped when the test ends.
//
// Beside its tables each test prints every row on a line of its own that
// starts "PERFCSV,", for a script that compares two runs: see perfCSVTable.
// The harness calls only the provider's contract methods and follows the
// cursors a list returns, so one harness measures the provider before and
// after a change to how it stores or pages its records.
//
// Knobs, all optional:
//
//	ORKA_PERF_LABEL               the run's name in its PERFCSV rows, such as before or after (default run)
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
//	ORKA_PERF_DEEP_ROWS           how many records come before a list's deep page (default 5000)
//	ORKA_PERF_WALK_ITERATIONS     timed walks from a list's first page to its deep page (default 5)
//	ORKA_PERF_READS               the dashboard reads to make: parts of their names, split by ";" (default all)
//	ORKA_PERF_EXPLAIN             1 makes TestPerfDashboard print every read's plans
//	ORKA_PERF_CONCURRENCY         goroutines running Task lifecycles, a comma list of levels (default 64)
//	ORKA_PERF_MAXCONNS            main pool size (default 16)
//	ORKA_PERF_READ_MAXCONNS       read pool size; 0 serves every read from the main pool (default 8)
//	ORKA_PERF_DURATION            the measured window of each concurrency level (default 10s)
//	ORKA_PERF_NAMESPACES          namespaces the concurrent Tasks share (default 4)
//	ORKA_PERF_FENCE_READS         share of a worker's fenced writes that resolve and check the Task data
//	                              fence first, as Orka does before each: 0 to 1 (default 1)
//	ORKA_PERF_CLEANUP             0 leaves out the Job revocation and the deletion of the Task's data that
//	                              end each concurrent lifecycle (default 1)
//	ORKA_PERF_READERS             goroutines of TestPerfMixed that repeat dashboard reads (default 4)
//	ORKA_PERF_READ_EVERY          how often each reader starts a read; 0, the default, starts one as the last
//	                              ends, so a provider that reads faster is also asked for more
//	ORKA_PERF_IDLE                how long they read before the Tasks start, for the idle latency; 0 skips
//	                              it (default 5s)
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
const perfSeedVersion = 3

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
	scale          float64
	keep           bool
	schema         string
	seedWorkers    int
	seedPerNS      int
	seedSync       bool
	randomOpIDs    bool
	iterations     int
	warmup         int
	deepRows       int
	walkIterations int
	reads          []string
	explain        bool
	concurrency    []int
	maxConns       int32
	readConns      int32
	duration       time.Duration
	namespaces     int
	fenceReads     float64
	cleanup        bool
	readers        int
	readEvery      time.Duration
	idle           time.Duration
	empty          bool
	explainSQL     string
	explainReads   []string
	explainWrites  bool
}

// lifecycle is the Task lifecycle the concurrency levels run.
func (c perfConfig) lifecycle() perfLifecycle {
	return perfLifecycle{mix: perfDefaultMix, fenceReads: c.fenceReads, cleanup: c.cleanup}
}

// perfLoadConfig skips t unless the harness is enabled, and reads its
// configuration.
func perfLoadConfig(t *testing.T) perfConfig {
	t.Helper()
	if os.Getenv("ORKA_PERF") != "1" {
		t.Skip("set ORKA_PERF=1 to run the performance harness")
	}
	cfg := perfConfig{
		scale:          perfEnvFloat(t, "ORKA_PERF_SCALE", 1),
		keep:           os.Getenv("ORKA_PERF_KEEP") == "1",
		schema:         os.Getenv("ORKA_PERF_SCHEMA"),
		seedWorkers:    perfEnvInt(t, "ORKA_PERF_SEED_WORKERS", 8),
		seedPerNS:      perfEnvInt(t, "ORKA_PERF_SEED_PER_NAMESPACE", 2),
		seedSync:       os.Getenv("ORKA_PERF_SEED_SYNC") == "1",
		iterations:     perfEnvInt(t, "ORKA_PERF_ITERATIONS", 50),
		warmup:         perfEnvInt(t, "ORKA_PERF_WARMUP", 6),
		deepRows:       perfEnvInt(t, "ORKA_PERF_DEEP_ROWS", 5000),
		walkIterations: perfEnvInt(t, "ORKA_PERF_WALK_ITERATIONS", 5),
		reads:          perfEnvParts("ORKA_PERF_READS"),
		explain:        os.Getenv("ORKA_PERF_EXPLAIN") == "1",
		maxConns:       int32(perfEnvInt(t, "ORKA_PERF_MAXCONNS", 16)),
		readConns:      8,
		duration:       perfEnvDuration(t, "ORKA_PERF_DURATION", 10*time.Second),
		namespaces:     perfEnvInt(t, "ORKA_PERF_NAMESPACES", 4),
		fenceReads:     perfEnvFloat(t, "ORKA_PERF_FENCE_READS", 1),
		cleanup:        os.Getenv("ORKA_PERF_CLEANUP") != "0",
		readers:        perfEnvInt(t, "ORKA_PERF_READERS", 4),
		readEvery:      perfEnvDuration(t, "ORKA_PERF_READ_EVERY", 0),
		idle:           perfEnvDuration(t, "ORKA_PERF_IDLE", 5*time.Second),
		empty:          os.Getenv("ORKA_PERF_EMPTY") == "1",
		explainSQL:     strings.TrimSpace(os.Getenv("ORKA_PERF_EXPLAIN_SQL")),
		explainReads:   perfEnvParts("ORKA_PERF_EXPLAIN_READ"),
		explainWrites:  os.Getenv("ORKA_PERF_EXPLAIN_WRITES") == "1",
	}
	if cfg.duration == 0 {
		t.Fatalf("ORKA_PERF_DURATION must be positive")
	}
	// Zero is a size the read pool may have: none.
	if raw := os.Getenv("ORKA_PERF_READ_MAXCONNS"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || n < 0 {
			t.Fatalf("ORKA_PERF_READ_MAXCONNS %q is not a non-negative integer", raw)
		}
		cfg.readConns = int32(n)
	}
	if cfg.fenceReads < 0 || cfg.fenceReads > 1 {
		t.Fatalf("ORKA_PERF_FENCE_READS must be between 0 and 1")
	}
	for part := range strings.SplitSeq(cmp.Or(os.Getenv("ORKA_PERF_CONCURRENCY"), "64"), ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || n < 1 {
			t.Fatalf("ORKA_PERF_CONCURRENCY has %q, not a positive integer", part)
		}
		cfg.concurrency = append(cfg.concurrency, n)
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

func perfEnvDuration(t *testing.T, name string, def time.Duration) time.Duration {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	duration, err := time.ParseDuration(raw)
	if err != nil || duration < 0 {
		t.Fatalf("%s %q is not a duration", name, raw)
	}
	return duration
}

// perfEnvParts returns the parts of a variable that names things by parts of
// their names, split by ";", in lower case.
func perfEnvParts(name string) []string {
	var parts []string
	for part := range strings.SplitSeq(os.Getenv(name), ";") {
		if part = strings.TrimSpace(part); part != "" {
			parts = append(parts, strings.ToLower(part))
		}
	}
	return parts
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
	Proposals     int `json:"proposals"`
	GatewayEvents int `json:"gatewayEvents"`
}

// perfSizesFor scales the reference dataset: 2,000 Tasks, each with its
// Session, 50 execution events, 20 transcript messages, 20 usage
// observations and a result; 50,000 security findings over 1,500 scan runs
// and 1,500 patch proposals; the records of ten repository monitors, 30,000
// events among them; and 5,000 Gateway events.
func perfSizesFor(scale float64) perfSizes {
	scaled := func(n, floor int) int { return max(floor, int(math.Round(float64(n)*scale))) }
	return perfSizes{
		Tasks: scaled(2000, 10), Namespaces: 8, Works: 10, Repos: 5,
		ScanRuns: scaled(1500, 25), Findings: scaled(50000, 100), Slices: scaled(500, 10), Dropped: scaled(3000, 10),
		Monitors: 10, MonitorRuns: scaled(2000, 20), MonitorItems: scaled(3000, 20), WorkActions: scaled(8000, 40),
		ActionRecords: scaled(2000, 20), ReviewRecords: scaled(1000, 10), MonitorEvents: scaled(30000, 150),
		Proposals: scaled(1500, 30), GatewayEvents: scaled(5000, 100),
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

// fencedWrites is how many of them the Task's worker makes under a Task
// data fence: its events and its result.
func (m perfMix) fencedWrites() int { return 3 + 2*m.cycles + m.toolPairs() }

// perfCleanupWrites is the number of write transactions of a lifecycle's
// cleanup.
const perfCleanupWrites = 8

// perfLifecycle is one Task lifecycle: its write mix and what goes around
// it.
type perfLifecycle struct {
	mix perfMix
	// fenceReads is the share of the worker's fenced writes before which the
	// Task data fence is resolved and checked, two read transactions. Orka's
	// API server does so before every write a worker asks for, which is 1.
	fenceReads float64
	// cleanup ends the lifecycle as the Task controller ends and deletes a
	// Task: it revokes the Task's Job and deletes the Task's data.
	cleanup bool
}

// perfSeedLifecycle is the lifecycle of a seeded Task. It keeps its data,
// which the dashboard reads, and reads its fences once.
var perfSeedLifecycle = perfLifecycle{mix: perfDefaultMix}

// writes is the number of write transactions of one lifecycle.
func (l perfLifecycle) writes() int {
	if l.cleanup {
		return l.mix.writes() + perfCleanupWrites
	}
	return l.mix.writes()
}

func (l perfLifecycle) describe() string {
	cleanup := "no cleanup"
	if l.cleanup {
		cleanup = fmt.Sprintf("%d of them its cleanup", perfCleanupWrites)
	}
	return fmt.Sprintf("%d writes (%d events, %d messages, %d usage observations; %s), with two fence reads before %.0f%% of"+
		" the worker's %d fenced writes", l.writes(), l.mix.events(), l.mix.messages(), l.mix.usage(), cleanup, 100*l.fenceReads,
		l.mix.fencedWrites())
}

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

// perfPools are the pools of a provider the harness opened: read is main
// when the provider has no read pool.
type perfPools struct {
	main, read *pgxpool.Pool
}

// each returns the pools, each once.
func (p perfPools) each() []*pgxpool.Pool {
	if p.read == p.main {
		return []*pgxpool.Pool{p.main}
	}
	return []*pgxpool.Pool{p.main, p.read}
}

// perfOpenStore opens a provider over schema as the adapter does: a main
// pool of maxConns connections, a read pool of readConns unless that is
// zero, and a control pool, all named appName in pg_stat_activity and traced
// by capture.
func perfOpenStore(
	t *testing.T, dsn, schema string, maxConns, readConns int32, appName string, capture *perfCapture,
	more ...func(*pgxpool.Config),
) (*pgstore.Store, perfPools) {
	t.Helper()
	configure := append([]func(*pgxpool.Config){func(config *pgxpool.Config) {
		config.ConnConfig.RuntimeParams["application_name"] = appName
		config.ConnConfig.Tracer = capture
	}}, more...)
	pools := perfPools{main: pgtest.Pool(t, dsn, schema, maxConns, configure...)}
	pools.read = pools.main
	config := pgstore.Config{Main: pools.main, Control: pgtest.Pool(t, dsn, schema, 2, configure...)}
	if readConns > 0 {
		pools.read = pgtest.Pool(t, dsn, schema, readConns, configure...)
		config.Read = pools.read
	}
	store, err := pgstore.New(config)
	if err != nil {
		t.Fatalf("open the provider: %v", err)
	}
	return store, pools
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
func perfEmptyDataset(t *testing.T, maxConns, readConns int32, randomOpIDs bool) *perfDataset {
	t.Helper()
	dsn := pgtest.DSN(t)
	schema := perfSchemaPrefix + "empty_" + perfRunID + "_" + strconv.FormatInt(time.Now().UnixNano()%1e6, 10)
	t.Cleanup(func() { perfDropSchema(t, dsn, schema) })
	if err := pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema); err != nil {
		t.Fatalf("migrate %s: %v", schema, err)
	}
	return perfOpenDataset(t, dsn, schema, maxConns, readConns, perfSizes{}, randomOpIDs)
}

// perfOpenDataset opens a provider over a migrated schema and holds its
// controller epoch.
func perfOpenDataset(
	t *testing.T, dsn, schema string, maxConns, readConns int32, sizes perfSizes, randomOpIDs bool,
) *perfDataset {
	t.Helper()
	d := &perfDataset{dsn: dsn, schema: schema, sizes: sizes, capture: perfNewCapture()}
	d.store, _ = perfOpenStore(t, dsn, schema, maxConns, readConns, "orka-perf-"+perfRunID, d.capture)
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
	// A kept schema was migrated by the build that seeded it. Migrating it
	// again applies the schema files this build has added and refuses a schema
	// whose applied files differ from this build's, which would otherwise be
	// measured without the indexes this build's statements were written for.
	if err := pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema); err != nil {
		if reusable {
			t.Fatalf("this build cannot use the kept schema %s: %v\ndrop it, or name another with ORKA_PERF_SCHEMA, to seed"+
				" one this build migrates", schema, err)
		}
		t.Fatalf("migrate %s: %v", schema, err)
	}
	d := perfOpenDataset(t, dsn, schema, cfg.maxConns, cfg.readConns, sizes, cfg.randomOpIDs)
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

// perfCallKind tells the provider's reads from its writes: write throughput
// and retries per write count writes only.
type perfCallKind bool

const (
	perfWriteCall perfCallKind = false
	perfReadCall  perfCallKind = true
)

func (k perfCallKind) String() string {
	if k == perfReadCall {
		return "read"
	}
	return "write"
}

// perfRecorder collects call latencies by name. It is used by one goroutine;
// workers merge theirs when they finish.
type perfRecorder struct {
	samples map[string][]time.Duration
	// waits holds, for the names timed with timeAcquires, how long each
	// sampled call waited for a connection: waits[name][i] is part of
	// samples[name][i].
	waits  map[string][]time.Duration
	kinds  map[string]perfCallKind
	failed map[string]int
	resent map[string]int
	// refused counts the calls a cleanup in the namespace refused with
	// ErrTaskDataCleanupChanged: the caller resolves its fence and calls again.
	refused  map[string]int
	firstErr map[string]error
	order    []string
	// window is when the measured window ends, and inWindow and readsInWindow
	// the writes and the reads that succeeded before then.
	window        time.Time
	inWindow      int
	readsInWindow int
}

func perfNewRecorder() *perfRecorder {
	return &perfRecorder{samples: map[string][]time.Duration{}, waits: map[string][]time.Duration{},
		kinds: map[string]perfCallKind{}, failed: map[string]int{}, resent: map[string]int{}, refused: map[string]int{},
		firstErr: map[string]error{}}
}

func (r *perfRecorder) seen(name string, kind perfCallKind) {
	if _, ok := r.samples[name]; !ok {
		r.samples[name] = nil
		r.kinds[name] = kind
		r.order = append(r.order, name)
	}
}

// fail counts one failed call of name.
func (r *perfRecorder) fail(name string, err error) {
	r.failed[name]++
	if r.firstErr[name] == nil {
		r.firstErr[name] = err
	}
}

// time runs fn as one call named name. A failed call counts as failed, or as
// refused when a cleanup refused it, and adds no sample.
func (r *perfRecorder) time(kind perfCallKind, name string, fn func() error) error {
	r.seen(name, kind)
	start := time.Now()
	err := fn()
	end := time.Now()
	if err != nil {
		if errors.Is(err, storagev1.ErrTaskDataCleanupChanged) {
			r.refused[name]++
		} else {
			r.fail(name, err)
		}
		return fmt.Errorf("%s: %w", name, err)
	}
	r.samples[name] = append(r.samples[name], end.Sub(start))
	if end.Before(r.window) {
		if kind == perfReadCall {
			r.readsInWindow++
		} else {
			r.inWindow++
		}
	}
	return nil
}

// timeAcquires is time for a call that takes the context fn gives it to the
// provider: it also records how long the call waited for a connection, over
// every attempt of its transaction, which the pools' tracer measures.
func (r *perfRecorder) timeAcquires(
	ctx context.Context, kind perfCallKind, name string, fn func(ctx context.Context) error,
) error {
	acquire := &perfAcquire{}
	err := r.time(kind, name, func() error { return fn(context.WithValue(ctx, perfAcquireKey{}, acquire)) })
	if err == nil {
		r.waits[name] = append(r.waits[name], acquire.waited)
	}
	return err
}

// split returns, for the calls of the names timed with timeAcquires, or of
// name alone when it is not empty, how long each waited for a connection
// and how long it took after that.
func (r *perfRecorder) split(name string) (waits, rest []time.Duration) {
	for _, each := range r.order {
		if name != "" && each != name {
			continue
		}
		for i, wait := range r.waits[each] {
			waits = append(waits, wait)
			rest = append(rest, r.samples[each][i]-wait)
		}
	}
	return waits, rest
}

func (r *perfRecorder) merge(other *perfRecorder) {
	for _, name := range other.order {
		r.seen(name, other.kinds[name])
		r.samples[name] = append(r.samples[name], other.samples[name]...)
		if waits := other.waits[name]; len(waits) > 0 {
			r.waits[name] = append(r.waits[name], waits...)
		}
		r.failed[name] += other.failed[name]
		r.resent[name] += other.resent[name]
		r.refused[name] += other.refused[name]
		if r.firstErr[name] == nil {
			r.firstErr[name] = other.firstErr[name]
		}
	}
	r.inWindow += other.inWindow
	r.readsInWindow += other.readsInWindow
}

// perfCalls are the totals of one kind of call.
type perfCalls struct {
	ok, failed, resent, refused int
}

// calls returns how many calls of kind succeeded, how many failed, how many
// times one was sent again and how many times a cleanup refused one.
func (r *perfRecorder) calls(kind perfCallKind) perfCalls {
	var total perfCalls
	for _, name := range r.order {
		if r.kinds[name] != kind {
			continue
		}
		total.ok += len(r.samples[name])
		total.failed += r.failed[name]
		total.resent += r.resent[name]
		total.refused += r.refused[name]
	}
	return total
}

// all returns every sample of the calls of kind.
func (r *perfRecorder) all(kind perfCallKind) []time.Duration {
	var samples []time.Duration
	for _, name := range r.order {
		if r.kinds[name] == kind {
			samples = append(samples, r.samples[name]...)
		}
	}
	return samples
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

// perfLabel names this run in every machine-readable row: ORKA_PERF_LABEL,
// such as before or after.
var perfLabel = perfCSVField(cmp.Or(os.Getenv("ORKA_PERF_LABEL"), "run"))

// perfCSVTable is one machine-readable result table. Each of its rows is
// printed on a line of its own: "PERFCSV," then the table's name, the run's
// label and the row's fields, after one line that starts "#PERFCSV," and
// names the columns. The lines go to standard output, where t.Log would
// indent them, so go test shows them with -v. A row names what it measured
// and never the schema or the run, so two runs' rows match line for line.
type perfCSVTable struct {
	name    string
	columns string
	header  sync.Once
}

var (
	perfSeedPhaseCSV = &perfCSVTable{name: "seed_phase",
		columns: "scale,phase,records,writes,seconds,writes_per_s,provider_retries,resent"}
	perfTableCSV  = &perfCSVTable{name: "table", columns: "scale,table,rows,table_bytes,index_bytes"}
	perfMethodCSV = &perfCSVTable{name: "method",
		columns: "test,level,method,kind,ok,failed,resent,refused,mean_ms,p50_ms,p95_ms,p99_ms,max_ms"}
	perfDashboardCSV = &perfCSVTable{name: "dashboard",
		columns: "scale,read,records,calls,iterations,p50_ms,p95_ms,p99_ms,max_ms,mean_ms,note"}
	perfLevelCSV = &perfCSVTable{name: "level",
		columns: "test,scale,dataset,goroutines,readers,maxconns,namespaces,window_s,fence_read_share,cleanup,lifecycle_writes," +
			"writes_per_s,lifecycles_per_s,lifecycles_done,lifecycles_failed,lifecycle_p50_ms,lifecycle_p95_ms,lifecycle_p99_ms," +
			"cleanup_p50_ms,cleanup_p99_ms,writes,failed_writes,resent,refused,fence_reads,provider_retries,retries_per_write," +
			"acquires,acquires_waited_pct,mean_acquire_ms,reads_per_s,reads,failed_reads,read_p50_ms,read_p95_ms,read_p99_ms," +
			"idle_read_p50_ms,idle_read_p95_ms,idle_read_p99_ms"}
	perfMixedReadCSV = &perfCSVTable{name: "mixed_read",
		columns: "scale,goroutines,readers,read,n,failed,p50_ms,p95_ms,p99_ms,max_ms,idle_n,idle_p50_ms,idle_p95_ms," +
			"wait_p50_ms,wait_p95_ms,wait_p99_ms,after_wait_p50_ms,after_wait_p95_ms,after_wait_p99_ms"}
	perfExplainCSV = &perfCSVTable{name: "explain", columns: "title,statement,execution_ms,generic_plan"}
)

// perfCSVField renders one field of a row: a duration in milliseconds, and
// no comma or line break, which would split it.
func perfCSVField(field any) string {
	var text string
	switch v := field.(type) {
	case time.Duration:
		text = perfMS(v)
	case float64:
		text = strconv.FormatFloat(v, 'f', 2, 64)
	default:
		text = fmt.Sprint(v)
	}
	return strings.Join(strings.Fields(strings.ReplaceAll(text, ",", ";")), " ")
}

// row prints one row of the table.
func (c *perfCSVTable) row(fields ...any) {
	if want := strings.Count(c.columns, ",") + 1; len(fields) != want {
		panic(fmt.Sprintf("a %s row has %d fields, its header %d", c.name, len(fields), want))
	}
	c.header.Do(func() { fmt.Printf("#PERFCSV,%s,label,%s\n", c.name, c.columns) })
	parts := make([]string, len(fields))
	for i, field := range fields {
		parts[i] = perfCSVField(field)
	}
	fmt.Printf("PERFCSV,%s,%s,%s\n", c.name, perfLabel, strings.Join(parts, ","))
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

// perfLatencyTable renders the latency distribution of every recorded name,
// and prints each as a row of the method table, for test at level. A call's
// latency runs from its first attempt to its success, so it holds the
// provider's own retries and every time the call was sent again.
func perfLatencyTable(r *perfRecorder, test string, level any) string {
	rows := make([]string, 0, len(r.order))
	for _, name := range r.order {
		s := perfSummarize(r.samples[name])
		rows = append(rows, fmt.Sprintf("%s\t%s\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s", name, r.kinds[name], s.n, r.failed[name],
			r.resent[name], r.refused[name], perfMS(s.mean), perfMS(s.p50), perfMS(s.p95), perfMS(s.p99), perfMS(s.max)))
		perfMethodCSV.row(test, level, name, r.kinds[name], s.n, r.failed[name], r.resent[name], r.refused[name], s.mean, s.p50,
			s.p95, s.p99, s.max)
	}
	return perfTable("method\tkind\tok\tfailed\tsent again\trefused\tmean ms\tp50 ms\tp95 ms\tp99 ms\tmax ms", rows)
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

// job is the identity of the Job that runs the Task: its worker's writes
// name it in their fence, and the Task's end revokes it.
func (task perfTask) job() storagev1.TaskJobIdentity {
	return storagev1.TaskJobIdentity{Namespace: task.namespace, TaskUID: task.uid, JobUID: "job-" + task.uid}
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

// perfAccess makes the writes of one Task's worker as Orka's API server
// makes a worker's request (withTaskDataAccess in Orka's storage client): it
// resolves the Task data fence of the write's scope, which registers a
// Task's own fence the first time, names the Task's Job in the fence, checks
// it, and writes under it. Resolving and checking are two read transactions.
// A check or a write that a cleanup in the namespace refuses with
// ErrTaskDataCleanupChanged starts over from the resolve.
type perfAccess struct {
	w    *perfWriter
	rec  *perfRecorder
	task perfTask
	// share is the share of the writes that resolve and check their fence
	// first, spread evenly over the lifecycle. The others write under the
	// fence their scope resolved last.
	share  float64
	writes int
	fences map[string]storagev1.TaskDataFence
}

// write runs one provider write of method, timed under label, under the Task
// data fence of the namespace, or of the Task when taskName names it.
func (a *perfAccess) write(
	ctx context.Context, label, method, taskName string, fn func(ctx context.Context) error,
) error {
	fence, resolved := a.fences[taskName]
	a.writes++
	fresh := !resolved || math.Floor(float64(a.writes)*a.share) > math.Floor(float64(a.writes-1)*a.share)
	horizon := time.Now().Add(perfRetryHorizon)
	for refused := 0; ; refused++ {
		var err error
		if fresh {
			if fence, err = a.resolve(ctx, taskName); err == nil {
				a.fences[taskName] = fence
			}
		}
		if err == nil {
			err = a.w.call(ctx, a.rec, label, method, func(ctx context.Context) error {
				return fn(storagev1.WithTaskDataFence(ctx, fence))
			})
		}
		if err == nil || !errors.Is(err, storagev1.ErrTaskDataCleanupChanged) {
			return err
		}
		// The API server tries three times before it tells the worker to send
		// the request again, which the worker does after a wait.
		fresh = true
		if refused%3 == 2 {
			wait := perfBackoff(refused / 3)
			if ctx.Err() != nil || !time.Now().Add(wait).Before(horizon) {
				a.rec.fail(label, err)
				return err
			}
			time.Sleep(wait)
		}
	}
}

// resolve returns the current fence of the namespace, or of the Task when
// taskName names it, checked with the Task's Job in it.
func (a *perfAccess) resolve(ctx context.Context, taskName string) (storagev1.TaskDataFence, error) {
	store, namespace := a.w.store, a.task.namespace
	var fence storagev1.TaskDataFence
	var registered bool
	if err := perfReadCallOf(ctx, a.rec, "ResolveTaskDataFence", func(ctx context.Context) (err error) {
		fence, registered, err = store.ResolveTaskDataFence(ctx, namespace, taskName)
		return err
	}); err != nil {
		return fence, err
	}
	if taskName != "" && !registered {
		if err := a.w.call(ctx, a.rec, "RegisterTaskDataFence", "RegisterTaskDataFence", func(ctx context.Context) (err error) {
			fence, _, err = store.RegisterTaskDataFence(ctx, namespace, taskName)
			return err
		}); err != nil {
			return fence, err
		}
	}
	fence.Jobs = []storagev1.TaskJobIdentity{a.task.job()}
	return fence, perfReadCallOf(ctx, a.rec, "CheckTaskDataFence", func(ctx context.Context) error {
		return store.CheckTaskDataFence(ctx, fence)
	})
}

// runTask writes one Task lifecycle through the provider, as the Task
// controller and the Task's worker write it between them: usage
// registration, the Session and its lock, then the worker's events and
// result under Task data fences, usage and transcript, and the release of
// the lock. It stops at the first failed write.
//
// The worker's writes go through perfAccess: an execution event under the
// fence of the Task's namespace, as Orka's API server appends a worker's
// events, and the result under the Task's own fence, whose first use
// registers it.
func (w *perfWriter) runTask(ctx context.Context, rec *perfRecorder, task perfTask, lc perfLifecycle) error {
	store, mix := w.store, lc.mix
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
	access := &perfAccess{w: w, rec: rec, task: task, share: lc.fenceReads, fences: map[string]storagev1.TaskDataFence{}}
	appendEvent := func(label, typ string, step int, usage *storagev1.ExecutionEventUsage) error {
		return access.write(ctx, label, "AppendExecutionEvent", "", func(ctx context.Context) error {
			event := perfEvent(task, typ, step)
			event.Usage = usage
			_, err := store.AppendExecutionEvent(ctx, event)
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
			if err := access.write(ctx, "AppendExecutionEventsIfAbsent", "AppendExecutionEventsIfAbsent", "",
				func(ctx context.Context) error {
					started := perfEvent(task, storagev1.ExecutionEventTypeToolCallStarted, step)
					completed := perfEvent(task, storagev1.ExecutionEventTypeToolCallCompleted, step+1)
					started.ToolName, started.ToolCallID = "shell", fmt.Sprintf("call-%d", cycle)
					completed.ToolName, completed.ToolCallID = started.ToolName, started.ToolCallID
					_, err := store.AppendExecutionEventsIfAbsent(ctx, []storagev1.ExecutionEventAppend{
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
	if err := access.write(ctx, "SaveResult", "SaveResult", task.name, func(ctx context.Context) error {
		result, _ := json.Marshal(map[string]any{"task": task.name, "phase": "Succeeded", "output": perfText(task.index*53, 280)})
		return store.SaveResult(ctx, task.namespace, task.name, result)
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

// cleanupTask ends and deletes a Task as the Task controller does: it
// revokes the Task's Job when the Task ends, and when the Task is deleted it
// deletes the Task's result, artifacts, plan, messages and execution events
// and then its Job revocations, which removes the Task data registration.
// Every step is a write transaction of its own, and all but the revocation
// advance the cleanup generation of the Task's namespace.
func (w *perfWriter) cleanupTask(ctx context.Context, rec *perfRecorder, task perfTask) error {
	store := w.store
	steps := []struct {
		method string
		run    func(ctx context.Context) error
	}{
		{"RevokeTaskJob", func(ctx context.Context) error { return store.RevokeTaskJob(ctx, task.job()) }},
		{"DeleteResult", func(ctx context.Context) error { return store.DeleteResult(ctx, task.namespace, task.name) }},
		{"DeleteArtifacts", func(ctx context.Context) error {
			return store.DeleteArtifacts(ctx, storagev1.ArtifactOwner{Namespace: task.namespace, TaskName: task.name, TaskUID: task.uid})
		}},
		{"DeletePlan", func(ctx context.Context) error { return store.DeletePlan(ctx, task.namespace, task.name) }},
		{"DeleteTaskMessages", func(ctx context.Context) error {
			return store.DeleteTaskMessages(ctx, task.namespace, task.name)
		}},
		{"DeleteParentMessages", func(ctx context.Context) error {
			return store.DeleteParentMessages(ctx, task.namespace, task.name)
		}},
		{"DeleteExecutionEvents", func(ctx context.Context) error {
			return store.DeleteExecutionEvents(ctx, task.namespace, storagev1.ExecutionEventStreamTypeTask, task.name)
		}},
		{"DeleteTaskJobRevocations", func(ctx context.Context) error {
			return store.DeleteTaskJobRevocations(ctx, task.namespace, task.name, task.uid)
		}},
	}
	if len(steps) != perfCleanupWrites {
		panic("perfCleanupWrites does not count the cleanup's writes")
	}
	for _, step := range steps {
		if err := w.call(ctx, rec, step.method, step.method, step.run); err != nil {
			return err
		}
	}
	return nil
}

// lifecycle runs task and then, when the lifecycle has one, its cleanup. It
// returns how long each took.
func (w *perfWriter) lifecycle(
	ctx context.Context, rec *perfRecorder, task perfTask, lc perfLifecycle,
) (run, cleanup time.Duration, err error) {
	start := time.Now()
	if err := w.runTask(ctx, rec, task, lc); err != nil {
		return 0, 0, err
	}
	run = time.Since(start)
	if !lc.cleanup {
		return run, 0, nil
	}
	if err := w.cleanupTask(ctx, rec, task); err != nil {
		return run, 0, err
	}
	return run, time.Since(start) - run, nil
}

// call runs one provider write of method, timed under label, with its own
// envelope: sent again, it is the same write.
func (w *perfWriter) call(
	ctx context.Context, rec *perfRecorder, label, method string, fn func(ctx context.Context) error,
) error {
	return rec.time(perfWriteCall, label, func() error {
		envelope := w.envelope(method)
		return perfSend(ctx, rec, label, func(ctx context.Context) error {
			return fn(storagev1.WithWriteEnvelope(ctx, envelope))
		})
	})
}

// perfReadCallOf runs one provider read, timed under the method's name.
func perfReadCallOf(ctx context.Context, rec *perfRecorder, method string, fn func(ctx context.Context) error) error {
	return rec.time(perfReadCall, method, func() error { return perfSend(ctx, rec, method, fn) })
}

// perfSend makes one provider call until the provider answers it. A call the
// provider gives up on as unavailable, which is what it reports when a
// transaction keeps conflicting, is sent again until the retry horizon, as
// Orka's storage client does.
func perfSend(ctx context.Context, rec *perfRecorder, label string, fn func(ctx context.Context) error) error {
	labelled := context.WithValue(ctx, perfLabelKey{}, label)
	horizon := time.Now().Add(perfRetryHorizon)
	for retry := 0; ; retry++ {
		callCtx, cancel := context.WithTimeout(labelled, perfCallTimeout)
		err := fn(callCtx)
		cancel()
		if err == nil || !errors.Is(err, storagev1.ErrUnavailable) {
			return err
		}
		wait := perfBackoff(retry)
		if ctx.Err() != nil || !time.Now().Add(wait).Before(horizon) {
			return err
		}
		rec.resent[label]++
		time.Sleep(wait)
	}
}

// perfBackoff is the wait before a call is sent again for the retry-th
// time: 50ms, doubling to 2s, less up to a fifth.
func perfBackoff(retry int) time.Duration {
	wait := min(perfRetryInitial<<min(retry, 10), perfRetryMaximum)
	return wait - time.Duration(mrand.Int64N(int64(wait)/5+1))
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
	sizes, mix := d.sizes, perfSeedLifecycle.mix
	started := time.Now()
	base := started.UTC().Add(-perfSeedWindow).Truncate(time.Second)
	// Seeding uses a pool of its own, so the measured pool starts unused. Its
	// commits do not wait for the WAL flush unless asked to: a seed that stops
	// halfway is seeded again, so nothing depends on each commit lasting.
	capture := perfNewCapture()
	store, _ := perfOpenStore(t, d.dsn, d.schema, int32(cfg.seedWorkers), 0, "orka-perf-seed-"+perfRunID, capture,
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
		writes := rec.calls(perfWriteCall)
		report = append(report, fmt.Sprintf("%s\t%d\t%d\t%.1f\t%.0f\t%d\t%d", name, records, writes.ok, elapsed.Seconds(),
			float64(writes.ok)/elapsed.Seconds(), store.Retries()-retries, writes.resent))
		perfSeedPhaseCSV.row(cfg.scale, name, records, writes.ok, elapsed.Seconds(), float64(writes.ok)/elapsed.Seconds(),
			store.Retries()-retries, writes.resent)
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
			return w.runTask(ctx, rec, perfSeedTask(sizes, base, i), perfSeedLifecycle)
		})
	})
	perfSeedSecurity(sizes, base, cfg.seedWorkers, store, write, phase)
	perfSeedMonitors(sizes, base, cfg.seedWorkers, store, write, phase)
	perfSeedGateway(sizes, base, store, write, phase)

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
		perfTable("phase\trecords\twrites\tseconds\twrites/s\tprovider retries\tsent again", report),
		perfLatencyTable(all, "seed", cfg.scale), capture.failureTables(8))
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

const (
	// The seeded finding 0 has many duplicates: every finding numbered
	// perfHubFirst more than a multiple of perfHubEvery, each of the first
	// RepositoryScan as it is.
	perfHubFirst = 50
	perfHubEvery = 250
	// One finding in perfSparseRunEvery is of the first RepositoryScan's
	// first scan run, which has no other: fewer than a page of them.
	perfSparseRunEvery = 2500
)

func perfFindingID(i int) string { return fmt.Sprintf("finding-%07d", i) }

// perfFindingPath is the file of the i-th seeded finding.
func perfFindingPath(i int) string { return fmt.Sprintf("internal/pkg%d/file%d.go", i%200, i%17) }

// perfFindingRun is the scan run of the i-th seeded finding.
func perfFindingRun(sizes perfSizes, runsOf map[string]int, i int) string {
	repo := perfRepo(sizes, i)
	runs := runsOf[repo]
	switch {
	case repo != perfMainRepo || runs < 2:
		return perfScanRunID(repo, i%runs)
	case i%perfSparseRunEvery == 0:
		return perfScanRunID(repo, 0)
	default:
		return perfScanRunID(repo, 1+i%(runs-1))
	}
}

// perfProposalFinding is the finding of the k-th seeded patch proposal. One
// proposal in ten is for finding 0 or, three times in four, one of its
// duplicates, so the proposals of that finding are those of many findings.
func perfProposalFinding(sizes perfSizes, k int) int {
	if k%10 != 0 {
		return (k * 37) % sizes.Findings
	}
	duplicates := (sizes.Findings-perfHubFirst-1)/perfHubEvery + 1
	if k/10%4 == 0 || sizes.Findings <= perfHubFirst {
		return 0
	}
	return perfHubFirst + perfHubEvery*(k/10%duplicates)
}

// perfSeedSecurity seeds scan runs in a terminal phase, since a
// RepositoryScan has one active run at most, then review slices, findings,
// dropped findings and patch proposals, all in the first namespace.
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
	phase("patch proposals", sizes.Proposals, func() (*perfRecorder, int, error) {
		return perfParallel(workers, workers, perfRange(sizes.Proposals), func(rec *perfRecorder, k int) error {
			finding := perfProposalFinding(sizes, k)
			return write(rec, "CreatePatchProposal", func(ctx context.Context) error {
				return store.CreatePatchProposal(ctx, &storagev1.PatchProposal{
					ID: fmt.Sprintf("proposal-%06d", k), Namespace: namespace, RepositoryScan: perfRepo(sizes, finding),
					FindingID: perfFindingID(finding), TaskName: fmt.Sprintf("patch-task-%06d", k),
					Branch: fmt.Sprintf("orka/fix-%06d", k), DiffArtifact: "patch.diff", SummaryArtifact: "summary.md",
					Status: []string{"proposed", "validated", "pr_open", "rejected"}[k%4], Reason: perfText(k, 12),
					CreatedAt: spread(k, sizes.Proposals),
				})
			})
		})
	})
}

// perfFinding is the i-th seeded finding.
func perfFinding(sizes perfSizes, namespace string, runsOf map[string]int, i int) storagev1.Finding {
	repo := perfRepo(sizes, i)
	finding := storagev1.Finding{
		ID: perfFindingID(i), Namespace: namespace, RepositoryScan: repo,
		ScanRunID: perfFindingRun(sizes, runsOf, i), ScanTaskName: fmt.Sprintf("scan-task-%05d", i%sizes.ScanRuns),
		SliceID: fmt.Sprintf("slice-%04d", i%sizes.Slices), Fingerprint: fmt.Sprintf("fp-%07d", i),
		TargetKey: fmt.Sprintf("target-%07d", i), Title: "finding " + perfText(i, 8),
		Category:         []string{"injection", "authz", "secrets", "crypto", "ssrf", "deserialization"}[i%6],
		Summary:          perfText(i*5, 50),
		Severity:         []string{"critical", "high", "high", "medium", "medium", "medium", "low", "low"}[i%8],
		Confidence:       []string{"high", "medium", "low"}[i%3],
		ValidationStatus: []string{"validated", "unvalidated", "unvalidated", "pending", "failed", "skipped"}[i%6],
		State:            []string{"open", "open", "open", "open", "patch_pending", "pr_open", "fixed", "open", "open", "resolved"}[i%10],
		FilePath:         perfFindingPath(i), Line: 1 + i%900,
		CommitSHA: fmt.Sprintf("%040x", i%5000), RootCause: perfText(i*7, 60), Reproduction: perfText(i*11, 60),
		Remediation: perfText(i*13, 50), SuggestedAction: "patch", MinimumFixScope: "function",
		Evidence: []storagev1.FindingEvidenceRef{{Kind: "code", Path: perfFindingPath(i),
			StartLine: 1 + i%900, EndLine: 5 + i%900, Quote: perfText(i, 12)}},
		ValidationJSON: `{"checked":true}`,
	}
	if i%33 == 5 {
		finding.State = "dismissed"
		finding.DecisionAt = time.Now().UTC().Add(-time.Hour)
	}
	switch {
	case i%perfHubEvery == perfHubFirst:
		finding.DuplicateOf = perfFindingID(0)
	case i%29 == 11 && i >= sizes.Repos:
		// A duplicate names an earlier finding of its RepositoryScan.
		for j := i - 1; j >= 0; j-- {
			if perfRepo(sizes, j) == repo && j%29 != 11 && j%perfHubEvery != perfHubFirst {
				finding.DuplicateOf = perfFindingID(j)
				break
			}
		}
	}
	return finding
}

// perfMonitorKind is the kind of the i-th seeded monitor record's item.
func perfMonitorKind(i int) string { return []string{"pull_request", "pull_request", "issue"}[i%3] }

// perfSeedMonitors seeds ten repository monitors of the first namespace and
// their runs, in terminal phases since a monitor has one running run at
// most, items, work actions, action and review records and events. A few
// work actions are blocked, and each run and each item has a few events:
// fewer than a page of each.
func perfSeedMonitors(
	sizes perfSizes, base time.Time, workers int, store *pgstore.Store, write perfSeedWrite, phase perfSeedPhase,
) {
	namespace := perfNamespace(0)
	monitor := func(i int) string { return fmt.Sprintf("monitor-%02d", i%sizes.Monitors) }
	spread := func(i, n int) time.Time { return base.Add(time.Duration(i) * perfSeedWindow / time.Duration(n)) }
	runID := func(i int) string { return fmt.Sprintf("mrun-%06d", i%sizes.MonitorRuns) }
	kind := perfMonitorKind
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
				blocked := ""
				if i%500 == 7 {
					status, blocked = storagev1.WorkActionStatusBlocked, "waiting for a maintainer"
				}
				return store.CreateWorkAction(ctx, &storagev1.WorkAction{
					ID: fmt.Sprintf("action-%06d", i), MonitorNamespace: namespace, MonitorName: monitor(i), RunID: runID(i),
					MonitorGeneration: 1, TargetKind: kind(i), TargetNumber: int64(1 + i%500), TargetSHA: fmt.Sprintf("%040x", i),
					Intent: "review", DesiredAction: []string{"review", "repair", "implement"}[i%3],
					DedupeKey: fmt.Sprintf("dedupe-%06d", i), Status: status, Phase: "done", Attempt: 1 + i%3,
					TaskName: seedTask(i), BlockedReason: blocked, CreatedAt: spread(i, sizes.WorkActions),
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
					ItemKind: kind(i), ItemNumber: int64(1 + i%sizes.MonitorItems), ItemSHA: fmt.Sprintf("%040x", i%1000),
					EventType: []string{"selected", "skipped", "task_created", "review_published", "error"}[i%5], Actor: "orka",
					Summary: perfText(i, 20), MetadataJSON: `{"attempt":1}`, CreatedAt: spread(i, sizes.MonitorEvents),
				})
			})
		})
	})
}

// perfGatewaySessions is how many Sessions the seeded Gateway events share.
const perfGatewaySessions = 200

func perfGatewaySession(i int) string {
	return fmt.Sprintf("gateway-session-%03d", i%perfGatewaySessions)
}

// perfGatewayEvent is the i-th seeded Gateway event of namespace. Most are
// in a terminal state; one in fifty waits in the queue, and one in three
// hundred, fewer than a page of them, is dead-lettered.
func perfGatewayEvent(sizes perfSizes, base time.Time, namespace string, i int) storagev1.GatewayEvent {
	at := base.Add(time.Duration(i) * perfSeedWindow / time.Duration(sizes.GatewayEvents))
	gateway := fmt.Sprintf("gateway-%02d", i%4)
	event := storagev1.GatewayEvent{
		ID: fmt.Sprintf("gev-%07d", i), Namespace: namespace, NamespaceUID: namespace + "-uid", GatewayUID: gateway + "-uid",
		GatewayGeneration: 1, GatewayName: gateway, BindingName: fmt.Sprintf("room-%02d", i%20),
		BindingUID: fmt.Sprintf("room-%02d-uid", i%20), ExternalEventID: fmt.Sprintf("external-%07d", i),
		ProtocolVersion: "orka.gateway.v1", EventType: "text", AccountID: "account", ContextID: fmt.Sprintf("context-%02d", i%20),
		SenderID: fmt.Sprintf("user-%d", i%40), Text: perfText(i, 20), ReplyTarget: fmt.Sprintf("context-%02d", i%20),
		SessionName: perfGatewaySession(i), TaskName: fmt.Sprintf("gateway-task-%07d", i),
		TranscriptOrder: int64(1 + i/perfGatewaySessions), ReceivedAt: at, NextAttemptAt: at, ExpiresAt: at.Add(24 * time.Hour),
		CreatedAt: at, UpdatedAt: at,
		State: []storagev1.GatewayEventState{storagev1.GatewayEventCompleted, storagev1.GatewayEventCompleted,
			storagev1.GatewayEventCompleted, storagev1.GatewayEventRejected, storagev1.GatewayEventExpired}[i%5],
	}
	switch {
	case i%50 == 49:
		event.State = storagev1.GatewayEventQueued
	case i%300 == 13:
		event.State = storagev1.GatewayEventDeadLettered
	case event.State == storagev1.GatewayEventExpired:
		// An expired event whose reply was delivered does not hold its
		// Session's queue.
		event.DeliveryID = fmt.Sprintf("delivery-%07d", i)
	}
	return event
}

// perfSeedGateway seeds the first namespace's Gateway events. None appends
// a message, so none creates a Session. They are admitted one at a time: an
// admission looks for the event another is storing, so admissions made
// together make each other's transactions run again.
func perfSeedGateway(sizes perfSizes, base time.Time, store *pgstore.Store, write perfSeedWrite, phase perfSeedPhase) {
	namespace := perfNamespace(0)
	phase("gateway events", sizes.GatewayEvents, func() (*perfRecorder, int, error) {
		return perfParallel(1, 1, perfRange(sizes.GatewayEvents), func(rec *perfRecorder, i int) error {
			return write(rec, "AdmitGatewayEvent", func(ctx context.Context) error {
				_, _, err := store.AdmitGatewayEvent(ctx,
					storagev1.GatewayEventAdmission{Event: perfGatewayEvent(sizes, base, namespace, i)})
				return err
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
// largest tables, and prints each as a row of the table table.
func perfTableSizes(t *testing.T, d *perfDataset, scale float64) string {
	t.Helper()
	rows, err := perfConn(t, d).Query(t.Context(), `SELECT c.relname, c.reltuples::bigint, pg_table_size(c.oid),
			pg_indexes_size(c.oid), pg_size_pretty(pg_table_size(c.oid)), pg_size_pretty(pg_indexes_size(c.oid))
		FROM pg_class c
		WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = $1) AND c.relkind = 'r' AND c.reltuples > 0
		ORDER BY pg_total_relation_size(c.oid) DESC LIMIT 26`, d.schema)
	if err != nil {
		t.Fatalf("read table sizes: %v", err)
	}
	defer rows.Close()
	var lines []string
	var total int64
	for rows.Next() {
		var name, table, indexes string
		var tuples, tableBytes, indexBytes int64
		if err := rows.Scan(&name, &tuples, &tableBytes, &indexBytes, &table, &indexes); err != nil {
			t.Fatalf("read table sizes: %v", err)
		}
		total += tableBytes + indexBytes
		lines = append(lines, fmt.Sprintf("%s\t%d\t%s\t%s", name, tuples, table, indexes))
		perfTableCSV.row(scale, name, tuples, tableBytes, indexBytes)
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
	mix := perfSeedLifecycle.mix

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
	proposals, err := d.store.ListPatchProposals(ctx, perfNamespace(0), perfFindingID(0))
	if err != nil || len(proposals) == 0 {
		t.Errorf("seeded patch proposals of the finding with duplicates: %d (%v)", len(proposals), err)
	}
	gatewayEvents, err := d.store.ListGatewayEvents(ctx, storagev1.GatewayEventFilter{Namespace: perfNamespace(0), Limit: 5})
	if err != nil || len(gatewayEvents) == 0 {
		t.Errorf("seeded gateway events: %d (%v)", len(gatewayEvents), err)
	}
	t.Logf("dataset %s (scale %g, reused %t): %d Tasks in %d namespaces\n%s",
		d.schema, cfg.scale, d.reused, d.sizes.Tasks, d.sizes.Namespaces, perfTableSizes(t, d, cfg.scale))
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

// perfAcquire is how long one call waited for connections. The tracer adds
// each acquire of a context that carries one, in the call's own goroutine.
type perfAcquire struct{ waited time.Duration }

type (
	perfAcquireKey      struct{}
	perfAcquireStartKey struct{}
)

// TraceAcquireStart and TraceAcquireEnd make perfCapture a pgxpool
// AcquireTracer: they time the acquires of the calls that ask for it.
func (c *perfCapture) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	if ctx.Value(perfAcquireKey{}) == nil {
		return ctx
	}
	return context.WithValue(ctx, perfAcquireStartKey{}, time.Now())
}

func (c *perfCapture) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireEndData) {
	if acquire, ok := ctx.Value(perfAcquireKey{}).(*perfAcquire); ok {
		if start, ok := ctx.Value(perfAcquireStartKey{}).(time.Time); ok {
			acquire.waited += time.Since(start)
		}
	}
}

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
	genericPlan := "none"
	if len(args) > 0 {
		generic, err := perfExplainPlan(t, d, perfGenericPlan, sql, args...)
		switch {
		case err != nil:
			genericPlan = "not explained"
			fmt.Fprintf(&b, "-- generic plan not explained: %v\n", err)
		case perfPlanShape(generic) == perfPlanShape(custom):
			genericPlan = "same shape"
			fmt.Fprintf(&b, "-- generic plan: same shape (%s)\n", perfPlanTime(generic))
		default:
			keeps := "the plan for its arguments"
			if settled, err := perfExplainPlan(t, d, perfSettledPlan, sql, args...); err != nil {
				keeps = "not determined: " + err.Error()
			} else if perfPlanShape(settled) == perfPlanShape(generic) {
				keeps = "THE GENERIC PLAN"
			}
			genericPlan = "differs; kept: " + keeps
			fmt.Fprintf(&b, "-- generic plan DIFFERS; from its sixth execution a cached statement keeps: %s\n%s\n", keeps, generic)
		}
	}
	t.Log(b.String())
	statement := strings.Join(strings.Fields(sql), " ")
	perfExplainCSV.row(title, statement[:min(len(statement), 96)],
		strings.TrimSuffix(strings.TrimPrefix(perfPlanTime(custom), "Execution Time: "), " ms"), genericPlan)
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

// perfReadDetail is what the dashboard's table says of a read beside its
// timings.
type perfReadDetail struct {
	// calls is how many provider calls one run makes, when more than one: the
	// pages of a walk.
	calls int
	// note says what the read reaches when its name does not.
	note string
}

// perfReadDetails holds the detail of each dashboard read that has one, by
// the read's name.
type perfReadDetails map[string]perfReadDetail

func perfLen[T any](items []T, err error) (int, error) { return len(items), err }

func perfLenPage[T, X any](items []T, _ X, err error) (int, error) { return len(items), err }

// perfPager reads one page of a list: the page at cursor, whose zero value
// is the first page's. It returns how many records the page holds and the
// cursor of the page after it, with more false when there is none. A cursor
// is whatever the list returned: the harness never makes one, so it reads
// the same pages however the provider encodes them.
type perfPager[C any] func(ctx context.Context, cursor C) (n int, next C, more bool, err error)

// perfCursorPager is the pager of a list that returns its next page's cursor
// as a string, empty after the last page.
func perfCursorPager[T any](list func(ctx context.Context, cursor string) ([]T, string, error)) perfPager[string] {
	return func(ctx context.Context, cursor string) (int, string, bool, error) {
		items, next, err := list(ctx, cursor)
		return len(items), next, next != "", err
	}
}

// perfFirstPage is the read of a list's first page.
func perfFirstPage[C any](name string, page perfPager[C]) perfRead {
	return perfRead{name: name, run: func(ctx context.Context) (int, error) {
		var first C
		n, _, _, err := page(ctx, first)
		return n, err
	}}
}

// perfDeepReads returns two reads of a paged list that holds limit records a
// page: its deep page alone, which is the page that ORKA_PERF_DEEP_ROWS
// records come before, or the list's last when it is shorter, and the walk
// from the first page to the deep one, following each page's cursor as a
// client does. The deep page's cursor comes from walking there once,
// untimed. It notes in details where the deep page is.
func perfDeepReads[C any](
	t *testing.T, cfg perfConfig, details perfReadDetails, name string, limit int, page perfPager[C],
) []perfRead {
	t.Helper()
	target := max(1, (cfg.deepRows+limit-1)/limit)
	var cursor, deep C
	pages, before, skipped := 1, 0, 0
	for number := 1; ; number++ {
		var (
			n    int
			next C
			more bool
		)
		if err := perfSend(t.Context(), perfNewRecorder(), name, func(ctx context.Context) (err error) {
			n, next, more, err = page(ctx, cursor)
			return err
		}); err != nil {
			t.Fatalf("walk the pages of %s: %v", name, err)
		}
		if n > 0 {
			deep, pages, before = cursor, number, skipped
		}
		if n == 0 || !more || number == target {
			break
		}
		cursor, skipped = next, skipped+n
	}
	note := fmt.Sprintf("page %d of %d records, after %d", pages, limit, before)
	deepPage, walk := name+" deep page", name+" walk to the deep page"
	details[deepPage] = perfReadDetail{note: note}
	details[walk] = perfReadDetail{calls: pages, note: note}
	return []perfRead{
		{name: deepPage, run: func(ctx context.Context) (int, error) {
			n, _, _, err := page(ctx, deep)
			return n, err
		}},
		{name: walk, run: func(ctx context.Context) (int, error) {
			var cursor C
			total := 0
			for range pages {
				n, next, more, err := page(ctx, cursor)
				if err != nil {
					return total, err
				}
				total += n
				if !more {
					break
				}
				cursor = next
			}
			return total, nil
		}},
	}
}

// perfSample is the seeded Task whose records the dashboard reads open, in
// the middle of the first namespace's history, and the first Tasks' streams
// and Sessions of that namespace, for the reads that take many.
func perfSample(d *perfDataset) (task perfTask, streams, sessions []string) {
	sizes, ns := d.sizes, perfNamespace(0)
	for i := sizes.Tasks / 2; ; i++ {
		if task = perfSeedTask(sizes, d.meta.Base, i%sizes.Tasks); task.namespace == ns && !task.turn {
			break
		}
	}
	for i := 0; len(streams) < 50 && i < sizes.Tasks; i++ {
		if other := perfSeedTask(sizes, d.meta.Base, i); other.namespace == ns {
			streams = append(streams, other.name)
			if len(sessions) < 20 {
				sessions = append(sessions, other.session)
			}
		}
	}
	return task, streams, sessions
}

// perfDashboardReads are the reads a dashboard makes of the seeded dataset
// through store: lists at their first page, at a page thousands of records
// deep and walked there page by page, lists filtered to a few records of a
// large namespace, a Task's event stream, a Session's transcript, usage
// reports, transcript searches and the security, repository monitor and
// Gateway lists. With ORKA_PERF_READS they are the reads it names. The
// details are those of the reads that have one.
func perfDashboardReads(t *testing.T, cfg perfConfig, d *perfDataset, store *pgstore.Store) ([]perfRead, perfReadDetails) {
	t.Helper()
	details := perfReadDetails{}
	reads := perfSessionReads(t, cfg, d, store, details)
	reads = append(reads, perfTaskReads(d, store, details)...)
	reads = append(reads, perfSecurityReads(t, cfg, d, store, details)...)
	reads = append(reads, perfMonitorReads(t, cfg, d, store, details)...)
	reads = append(reads, perfGatewayReads(t, cfg, store, details)...)
	reads = append(reads,
		perfRead{name: "Describe", run: func(ctx context.Context) (int, error) {
			_, err := store.Describe(ctx)
			return 1, err
		}},
		perfRead{name: "HealthCheck", run: func(ctx context.Context) (int, error) { return 1, store.HealthCheck(ctx) }},
	)
	seen := map[string]bool{}
	for _, read := range reads {
		if seen[read.name] {
			t.Fatalf("two dashboard reads are named %q", read.name)
		}
		seen[read.name] = true
	}
	if len(cfg.reads) == 0 {
		return reads, details
	}
	reads = slices.DeleteFunc(reads, func(read perfRead) bool { return !perfNamed(read.name, cfg.reads) })
	if len(reads) == 0 {
		t.Fatalf("ORKA_PERF_READS names no dashboard read")
	}
	return reads, details
}

// perfNamed reports whether name contains one of parts, which are lower
// case.
func perfNamed(name string, parts []string) bool {
	lower := strings.ToLower(name)
	return slices.ContainsFunc(parts, func(part string) bool { return strings.Contains(lower, part) })
}

// perfSessionReads are the reads of the first namespace's Sessions and
// transcripts.
func perfSessionReads(
	t *testing.T, cfg perfConfig, d *perfDataset, store *pgstore.Store, details perfReadDetails,
) []perfRead {
	t.Helper()
	ns := perfNamespace(0)
	task, _, _ := perfSample(d)
	const sessionLimit = 20
	// Sessions page by the key of a page's last record.
	sessionPages := func(ctx context.Context, cursor *storagev1.SessionPageCursor) (int, *storagev1.SessionPageCursor, bool, error) {
		page, more, err := store.ListSessionsPage(ctx, ns, cursor, sessionLimit, "")
		if err != nil || len(page) == 0 {
			return 0, nil, false, err
		}
		last := page[len(page)-1]
		return len(page), &storagev1.SessionPageCursor{CreatedAt: last.CreatedAt, Name: last.Name}, more, nil
	}
	search := func(name string, filter storagev1.TranscriptSearchFilter) perfRead {
		filter.Namespace = ns
		return perfRead{name: name, run: func(ctx context.Context) (int, error) { return perfLen(store.SearchTranscript(ctx, filter)) }}
	}
	reads := []perfRead{
		{name: "ListSessions (whole namespace)", run: func(ctx context.Context) (int, error) {
			return perfLen(store.ListSessions(ctx, ns))
		}},
		perfFirstPage("ListSessionsPage page 1", sessionPages),
		{name: "ListSessionsPage page 1, no gateway", run: func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListSessionsPage(ctx, ns, nil, sessionLimit, storagev1.SessionTypeGateway))
		}},
	}
	reads = append(reads, perfDeepReads(t, cfg, details, "ListSessionsPage", sessionLimit, sessionPages)...)
	return append(reads,
		perfRead{name: "GetSession (with transcript)", run: func(ctx context.Context) (int, error) {
			session, err := store.GetSession(ctx, ns, task.session)
			if err != nil {
				return 0, err
			}
			return len(session.Messages), nil
		}},
		perfRead{name: "LoadTranscript (all)", run: func(ctx context.Context) (int, error) {
			return perfLen(store.LoadTranscript(ctx, ns, task.session, 0))
		}},
		perfRead{name: "LoadTranscript (last 10)", run: func(ctx context.Context) (int, error) {
			return perfLen(store.LoadTranscript(ctx, ns, task.session, 10))
		}},
		search("SearchTranscript common term", storagev1.TranscriptSearchFilter{Query: perfCommonTerm}),
		search("SearchTranscript sparse term (1 in 100)", storagev1.TranscriptSearchFilter{Query: perfSparseTerm}),
		search("SearchTranscript rare term", storagev1.TranscriptSearchFilter{Query: perfRareTerm}),
		search("SearchTranscript missing term", storagev1.TranscriptSearchFilter{Query: perfMissingTerm}),
		search("SearchTranscript two terms, one role", storagev1.TranscriptSearchFilter{
			Query: perfCommonTerm + " rollback", Roles: []string{"assistant"}, Limit: 50}),
		search("SearchTranscript missing term, one session", storagev1.TranscriptSearchFilter{
			Query: perfMissingTerm, SessionName: task.session}),
	)
}

// perfTaskReads are the reads of one Task's events, result and usage, and
// the usage reports of the first namespace.
func perfTaskReads(d *perfDataset, store *pgstore.Store, details perfReadDetails) []perfRead {
	ns := perfNamespace(0)
	task, streams, sessions := perfSample(d)
	events := func(name string, filter storagev1.ExecutionEventFilter) perfRead {
		filter.Namespace = ns
		return perfRead{name: name, run: func(ctx context.Context) (int, error) { return perfLen(store.ListExecutionEvents(ctx, filter)) }}
	}
	// The seeded history ends when the dataset was seeded, however long ago.
	seededFrom, seededUntil := d.meta.Base, d.meta.Base.Add(perfSeedWindow)
	usage := func(name string, filter storagev1.UsageFilter) perfRead {
		if len(filter.Namespaces) == 0 {
			filter.Namespaces = []string{ns}
		}
		return perfRead{name: name, run: func(ctx context.Context) (int, error) {
			data, err := store.LoadUsage(ctx, filter)
			return len(data.Tasks) + len(data.Observations) + len(data.Works), err
		}}
	}
	// Every seeded namespace, and none of the namespaces a concurrency run
	// adds, so the report reads the same records after one.
	seeded := make([]string, d.sizes.Namespaces)
	for i := range seeded {
		seeded[i] = perfNamespace(i)
	}
	const manyStreams, manySessions = "GetLatestExecutionEventSeqs (many streams)", "ListUsageTasksInSessions (many sessions)"
	details[manyStreams] = perfReadDetail{note: fmt.Sprintf("%d streams", len(streams))}
	details[manySessions] = perfReadDetail{note: fmt.Sprintf("%d sessions", len(sessions))}
	return []perfRead{
		events("ListExecutionEvents (task stream)", storagev1.ExecutionEventFilter{StreamID: task.name}),
		events("ListExecutionEvents (tail after seq 40)", storagev1.ExecutionEventFilter{StreamID: task.name, AfterSeq: 40}),
		events("ListExecutionEvents (by type)", storagev1.ExecutionEventFilter{StreamID: task.name,
			EventTypes: []string{storagev1.ExecutionEventTypeToolCallStarted, storagev1.ExecutionEventTypeToolCallCompleted}}),
		events("ListExecutionEvents (by task name)", storagev1.ExecutionEventFilter{TaskName: task.name}),
		{name: "ListSessionExecutionEvents", run: func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListSessionExecutionEvents(ctx,
				storagev1.SessionExecutionEventFilter{Namespace: ns, SessionName: task.session}))
		}},
		{name: manyStreams, run: func(ctx context.Context) (int, error) {
			seqs, err := store.GetLatestExecutionEventSeqs(ctx, ns, storagev1.ExecutionEventStreamTypeTask, streams)
			return len(seqs), err
		}},
		{name: "GetResult", run: func(ctx context.Context) (int, error) {
			_, err := store.GetResult(ctx, ns, task.name)
			return 1, err
		}},
		usage("LoadUsage (namespace, all time)", storagev1.UsageFilter{}),
		usage("LoadUsage (namespace, last 7 days)", storagev1.UsageFilter{From: seededUntil.Add(-7 * 24 * time.Hour), Until: seededUntil}),
		usage("LoadUsage (namespace, whole seeded window)", storagev1.UsageFilter{From: seededFrom, Until: seededUntil}),
		usage("LoadUsage (every seeded namespace, whole seeded window)", storagev1.UsageFilter{
			Namespaces: seeded, From: seededFrom, Until: seededUntil}),
		usage("LoadUsage (namespace, one model)", storagev1.UsageFilter{Model: "model-b"}),
		usage("LoadUsage (namespace, one repository)", storagev1.UsageFilter{Repository: "perf/repo-0"}),
		{name: "ListTaskCounterObservations", run: func(ctx context.Context) (int, error) {
			return perfLen(store.ListTaskCounterObservations(ctx, ns, task.uid))
		}},
		{name: manySessions, run: func(ctx context.Context) (int, error) {
			return perfLen(store.ListUsageTasksInSessions(ctx, ns, "", sessions, time.Time{}, 100))
		}},
	}
}

// perfSecurityReads are the reads of the first namespace's findings, scan
// runs, review slices, dropped findings and patch proposals.
func perfSecurityReads(
	t *testing.T, cfg perfConfig, d *perfDataset, store *pgstore.Store, details perfReadDetails,
) []perfRead {
	t.Helper()
	ns := perfNamespace(0)
	const findingLimit, runLimit, droppedLimit = 50, 20, 20
	findings := func(filter storagev1.FindingFilter) perfPager[string] {
		filter.Namespace, filter.Limit = ns, findingLimit
		return perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.Finding, string, error) {
			page := filter
			page.Cursor = cursor
			return store.ListFindings(ctx, page)
		})
	}
	repo := findings(storagev1.FindingFilter{RepositoryScan: perfMainRepo})
	recommended := findings(storagev1.FindingFilter{RepositoryScan: perfMainRepo, Recommended: true})
	runs := perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.ScanRun, string, error) {
		return store.ListScanRuns(ctx, ns, perfMainRepo, runLimit, cursor)
	})
	dropped := perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.DroppedFinding, string, error) {
		return store.ListDroppedFindings(ctx, storagev1.DroppedFindingFilter{
			Namespace: ns, RepositoryScan: perfMainRepo, Limit: droppedLimit, Cursor: cursor})
	})
	proposals := func(name string, finding int) perfRead {
		return perfRead{name: name, run: func(ctx context.Context) (int, error) {
			return perfLen(store.ListPatchProposals(ctx, ns, perfFindingID(finding)))
		}}
	}

	reads := []perfRead{perfFirstPage("ListFindings repo page 1", repo)}
	reads = append(reads, perfDeepReads(t, cfg, details, "ListFindings repo", findingLimit, repo)...)
	reads = append(reads,
		perfFirstPage("ListFindings repo, high and open", findings(storagev1.FindingFilter{
			RepositoryScan: perfMainRepo, Severity: "high", State: "open"})),
		perfFirstPage("ListFindings repo, one slice", findings(storagev1.FindingFilter{
			RepositoryScan: perfMainRepo, SliceID: "slice-0000"})),
		// The filters below match fewer findings than a page holds, so the
		// list reads on until it has seen every finding of the RepositoryScan.
		perfFirstPage("ListFindings repo, one scan run (few)", findings(storagev1.FindingFilter{
			RepositoryScan: perfMainRepo, ScanRunID: perfScanRunID(perfMainRepo, 0)})),
		perfFirstPage("ListFindings repo, one file (few)", findings(storagev1.FindingFilter{
			RepositoryScan: perfMainRepo, FilePath: perfFindingPath(0)})),
		perfFirstPage("ListFindings repo, recommended page 1", recommended),
	)
	reads = append(reads, perfDeepReads(t, cfg, details, "ListFindings repo, recommended", findingLimit, recommended)...)
	reads = append(reads,
		perfFirstPage("ListFindings namespace page 1", findings(storagev1.FindingFilter{})),
		perfRead{name: "GetFindingCounts", run: func(ctx context.Context) (int, error) {
			counts, err := store.GetFindingCounts(ctx, ns, perfMainRepo)
			return int(counts.Total), err
		}},
		proposals("ListPatchProposals (finding with many duplicates)", 0),
		proposals("ListPatchProposals (a duplicate of that finding)", perfHubFirst),
		proposals("ListPatchProposals (finding without duplicates)", perfProposalFinding(d.sizes, 1)),
		perfFirstPage("ListScanRuns page 1", runs),
	)
	reads = append(reads, perfDeepReads(t, cfg, details, "ListScanRuns", runLimit, runs)...)
	reads = append(reads,
		perfRead{name: "ListReviewSlices", run: func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListReviewSlices(ctx, storagev1.ReviewSliceFilter{Namespace: ns, RepositoryScan: perfMainRepo}))
		}},
		perfFirstPage("ListDroppedFindings page 1", dropped),
	)
	reads = append(reads, perfDeepReads(t, cfg, details, "ListDroppedFindings", droppedLimit, dropped)...)
	return append(reads,
		perfRead{name: "ListDroppedFindings (one run)", run: func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListDroppedFindings(ctx, storagev1.DroppedFindingFilter{
				Namespace: ns, RepositoryScan: perfMainRepo, ScanRunID: perfScanRunID(perfMainRepo, 0)}))
		}},
		perfRead{name: "ListDroppedFindings (reason contains)", run: func(ctx context.Context) (int, error) {
			return perfLenPage(store.ListDroppedFindings(ctx, storagev1.DroppedFindingFilter{
				Namespace: ns, RepositoryScan: perfMainRepo, ReasonContains: "confidence"}))
		}},
	)
}

// perfMonitorReads are the reads of the first namespace's repository
// monitor records.
func perfMonitorReads(
	t *testing.T, cfg perfConfig, d *perfDataset, store *pgstore.Store, details perfReadDetails,
) []perfRead {
	t.Helper()
	ns := perfNamespace(0)
	const limit = 20
	runs := func(filter storagev1.MonitorRunFilter) perfPager[string] {
		filter.Namespace, filter.Limit = ns, limit
		return perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.MonitorRun, string, error) {
			page := filter
			page.Cursor = cursor
			return store.ListMonitorRuns(ctx, page)
		})
	}
	items := func(filter storagev1.MonitorItemFilter) perfPager[string] {
		filter.Namespace, filter.Limit = ns, limit
		return perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.MonitorItem, string, error) {
			page := filter
			page.Cursor = cursor
			return store.ListMonitorItems(ctx, page)
		})
	}
	actions := func(filter storagev1.WorkActionFilter) perfPager[string] {
		filter.Namespace, filter.Limit = ns, limit
		return perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.WorkAction, string, error) {
			page := filter
			page.Cursor = cursor
			return store.ListWorkActions(ctx, page)
		})
	}
	events := func(filter storagev1.MonitorEventFilter) perfPager[string] {
		filter.Namespace, filter.Limit = ns, limit
		return perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.MonitorEvent, string, error) {
			page := filter
			page.Cursor = cursor
			return store.ListMonitorEvents(ctx, page)
		})
	}
	actionRecords := perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.ActionRecord, string, error) {
		return store.ListActionRecords(ctx, storagev1.ActionRecordFilter{Namespace: ns, Limit: limit, Cursor: cursor})
	})
	reviewRecords := perfCursorPager(func(ctx context.Context, cursor string) ([]storagev1.ReviewRecord, string, error) {
		return store.ListReviewRecords(ctx, storagev1.ReviewRecordFilter{Namespace: ns, Limit: limit, Cursor: cursor})
	})
	// One seeded record's run, target and item: each filter below matches
	// fewer records than a page holds, among all of the namespace's.
	const one = 3
	oneRun := fmt.Sprintf("mrun-%06d", one)

	reads := []perfRead{perfFirstPage("ListMonitorRuns page 1", runs(storagev1.MonitorRunFilter{}))}
	reads = append(reads, perfDeepReads(t, cfg, details, "ListMonitorRuns", limit, runs(storagev1.MonitorRunFilter{}))...)
	reads = append(reads,
		perfFirstPage("ListMonitorRuns one monitor", runs(storagev1.MonitorRunFilter{MonitorName: "monitor-03"})),
		perfFirstPage("ListMonitorRuns one target (few)", runs(storagev1.MonitorRunFilter{
			TargetKind: perfMonitorKind(one), TargetNumber: int64(1 + one%500)})),
		perfFirstPage("ListMonitorItems page 1", items(storagev1.MonitorItemFilter{})),
	)
	reads = append(reads, perfDeepReads(t, cfg, details, "ListMonitorItems", limit, items(storagev1.MonitorItemFilter{}))...)
	reads = append(reads,
		perfFirstPage("ListMonitorItems open pull requests", items(storagev1.MonitorItemFilter{
			MonitorName: "monitor-03", Kind: "pull_request", State: "open"})),
		perfFirstPage("ListWorkActions page 1", actions(storagev1.WorkActionFilter{})),
	)
	reads = append(reads, perfDeepReads(t, cfg, details, "ListWorkActions", limit, actions(storagev1.WorkActionFilter{}))...)
	reads = append(reads,
		perfFirstPage("ListWorkActions queued", actions(storagev1.WorkActionFilter{Status: storagev1.WorkActionStatusQueued})),
		perfFirstPage("ListWorkActions blocked (few)", actions(storagev1.WorkActionFilter{Status: storagev1.WorkActionStatusBlocked})),
		perfFirstPage("ListWorkActions one run (few)", actions(storagev1.WorkActionFilter{RunID: oneRun})),
		perfFirstPage("ListActionRecords page 1", actionRecords),
	)
	reads = append(reads, perfDeepReads(t, cfg, details, "ListActionRecords", limit, actionRecords)...)
	reads = append(reads, perfFirstPage("ListReviewRecords page 1", reviewRecords))
	reads = append(reads, perfDeepReads(t, cfg, details, "ListReviewRecords", limit, reviewRecords)...)
	reads = append(reads, perfFirstPage("ListMonitorEvents page 1", events(storagev1.MonitorEventFilter{})))
	reads = append(reads, perfDeepReads(t, cfg, details, "ListMonitorEvents", limit, events(storagev1.MonitorEventFilter{}))...)
	return append(reads,
		perfFirstPage("ListMonitorEvents one run (few)", events(storagev1.MonitorEventFilter{RunID: oneRun})),
		perfFirstPage("ListMonitorEvents one item (few)", events(storagev1.MonitorEventFilter{
			ItemKind: perfMonitorKind(one), ItemNumber: int64(1 + one%d.sizes.MonitorItems)})),
	)
}

// perfGatewayCursor is the key of a page's last Gateway event, which the
// next page comes before.
type perfGatewayCursor struct {
	createdAt *time.Time
	id        string
}

// perfGatewayReads are the reads of the first namespace's Gateway events.
func perfGatewayReads(t *testing.T, cfg perfConfig, store *pgstore.Store, details perfReadDetails) []perfRead {
	t.Helper()
	ns := perfNamespace(0)
	const limit = 50
	list := func(name string, filter storagev1.GatewayEventFilter) perfRead {
		filter.Limit = limit
		return perfRead{name: name, run: func(ctx context.Context) (int, error) { return perfLen(store.ListGatewayEvents(ctx, filter)) }}
	}
	pages := func(ctx context.Context, cursor perfGatewayCursor) (int, perfGatewayCursor, bool, error) {
		events, err := store.ListGatewayEvents(ctx, storagev1.GatewayEventFilter{
			Namespace: ns, BeforeCreatedAt: cursor.createdAt, BeforeID: cursor.id, Limit: limit})
		if err != nil || len(events) == 0 {
			return 0, perfGatewayCursor{}, false, err
		}
		last := events[len(events)-1]
		return len(events), perfGatewayCursor{createdAt: &last.CreatedAt, id: last.ID}, len(events) == limit, nil
	}
	now := time.Now().UTC()
	reads := []perfRead{perfFirstPage("ListGatewayEvents page 1", pages)}
	reads = append(reads, perfDeepReads(t, cfg, details, "ListGatewayEvents", limit, pages)...)
	return append(reads,
		list("ListGatewayEvents dead-lettered (few)", storagev1.GatewayEventFilter{
			Namespace: ns, States: []storagev1.GatewayEventState{storagev1.GatewayEventDeadLettered}}),
		list("ListGatewayEvents one session", storagev1.GatewayEventFilter{Namespace: ns, SessionName: perfGatewaySession(0)}),
		// The dispatcher's scan for the events it may claim.
		list("ListGatewayEvents due, heads of their sessions", storagev1.GatewayEventFilter{
			States: []storagev1.GatewayEventState{storagev1.GatewayEventQueued}, DueBefore: &now, OrderByNextAttempt: true,
			SessionHeadOnly: true}),
		perfRead{name: "GetGatewayQueueStats", run: func(ctx context.Context) (int, error) {
			stats, err := store.GetGatewayQueueStats(ctx, ns)
			return stats.PendingEvents, err
		}},
	)
}

// perfLoadReads are the dashboard reads the readers of TestPerfMixed repeat
// while Tasks run: what an open dashboard polls, without the whole-namespace
// reads and the walks, so each read is repeated often enough for its
// distribution. With ORKA_PERF_READS they are the single-call reads it
// names.
func perfLoadReads(t *testing.T, cfg perfConfig, d *perfDataset, store *pgstore.Store) []perfRead {
	t.Helper()
	all, details := perfDashboardReads(t, cfg, d, store)
	all = slices.DeleteFunc(all, func(read perfRead) bool { return details[read.name].calls > 1 })
	if len(cfg.reads) > 0 {
		if len(all) == 0 {
			t.Fatalf("ORKA_PERF_READS names only walks, which the readers do not repeat")
		}
		return all
	}
	names := []string{
		"ListSessionsPage page 1", "ListSessionsPage deep page", "GetSession (with transcript)", "LoadTranscript (last 10)",
		"SearchTranscript sparse term (1 in 100)", "ListExecutionEvents (task stream)", "ListExecutionEvents (tail after seq 40)",
		"ListSessionExecutionEvents", "GetLatestExecutionEventSeqs (many streams)", "GetResult",
		"LoadUsage (namespace, last 7 days)", "ListTaskCounterObservations", "ListUsageTasksInSessions (many sessions)",
		"ListFindings repo page 1", "ListFindings repo deep page", "ListFindings repo, high and open",
		"ListFindings repo, one scan run (few)", "GetFindingCounts", "ListPatchProposals (finding with many duplicates)",
		"ListScanRuns page 1", "ListMonitorRuns page 1", "ListMonitorItems page 1", "ListWorkActions page 1",
		"ListWorkActions blocked (few)", "ListMonitorEvents page 1", "ListMonitorEvents deep page",
		"ListMonitorEvents one run (few)", "ListGatewayEvents page 1", "GetGatewayQueueStats",
	}
	reads := make([]perfRead, 0, len(names))
	for _, name := range names {
		at := slices.IndexFunc(all, func(read perfRead) bool { return read.name == name })
		if at < 0 {
			t.Fatalf("no dashboard read is named %q", name)
		}
		reads = append(reads, all[at])
	}
	return reads
}

// TestPerfDashboard times each dashboard read on the seeded dataset: after
// the warm-up iterations, which also take each cached statement past the
// executions PostgreSQL plans for its arguments, it reports the latency
// distribution of the timed ones and how many records the read returned. A
// walk, which makes one call a page, is timed ORKA_PERF_WALK_ITERATIONS
// times after one more walk.
func TestPerfDashboard(t *testing.T) {
	cfg := perfLoadConfig(t)
	d := perfSeededDataset(t, cfg)
	reads, details := perfDashboardReads(t, cfg, d, d.store)
	rows := make([]string, 0, len(reads))
	var empty []string
	for _, read := range reads {
		detail := details[read.name]
		warmup, iterations, calls := cfg.warmup, cfg.iterations, 1
		if detail.calls > 1 {
			warmup, iterations, calls = 1, cfg.walkIterations, detail.calls
		}
		samples := make([]time.Duration, 0, iterations)
		records := 0
		for i := range warmup + iterations {
			ctx, cancel := context.WithTimeout(t.Context(), perfCallTimeout)
			start := time.Now()
			n, err := read.run(ctx)
			elapsed := time.Since(start)
			cancel()
			if err != nil {
				t.Errorf("%s: %v", read.name, err)
				break
			}
			if records = n; i >= warmup {
				samples = append(samples, elapsed)
			}
		}
		s := perfSummarize(samples)
		note := detail.note
		if records == 0 {
			note = strings.TrimPrefix(note+"; returned nothing", "; ")
			empty = append(empty, read.name)
		}
		rows = append(rows, fmt.Sprintf("%s\t%d\t%d\t%s\t%s\t%s\t%s\t%s", read.name, records, calls, perfMS(s.p50), perfMS(s.p95),
			perfMS(s.p99), perfMS(s.max), note))
		perfDashboardCSV.row(cfg.scale, read.name, records, calls, s.n, s.p50, s.p95, s.p99, s.max, s.mean, note)
	}
	t.Logf("dashboard reads on %s (scale %g, %d Tasks, %d findings): %d timed iterations after %d warm-up, and %d of a walk,"+
		" one reader, main pool of %d\n%s", d.schema, cfg.scale, d.sizes.Tasks, d.sizes.Findings, cfg.iterations, cfg.warmup,
		cfg.walkIterations, cfg.maxConns, perfTable("read\trecords\tcalls\tp50 ms\tp95 ms\tp99 ms\tmax ms\t", rows))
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
		if len(parts) > 0 && !perfNamed(read.name, parts) {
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
		statements := d.capture.record(func() {
			_, _, runErr = d.writer.lifecycle(t.Context(), perfNewRecorder(), task, cfg.lifecycle())
		})
		if runErr != nil {
			t.Fatalf("run a Task lifecycle: %v", runErr)
		}
		// The lifecycle committed, so an insert explained again conflicts and
		// is reported as not explained; its reads and upserts are explained.
		perfExplainStatements(t, d, "task lifecycle", statements)
	default:
		reads, _ := perfDashboardReads(t, cfg, d, d.store)
		perfExplainReads(t, d, reads, cfg.explainReads)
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

// perfReaders are goroutines that repeat dashboard reads, as open
// dashboards do, on the Store the Task lifecycles write through.
type perfReaders struct {
	reads []perfRead
	n     int
	// every is how often a reader starts a read, 0 for as soon as the last
	// one ends.
	every time.Duration
}

// warm makes every read warmup times on each connection of the pool that
// serves it, so that no read in a window is the first to prepare its
// statements on a connection, or one of the first few, which PostgreSQL
// plans for their arguments. It learns which of pools serves a read from
// the pools' acquire counts around one call of it, while nothing else uses
// them.
func (r *perfReaders) warm(t *testing.T, pools []*pgxpool.Pool, warmup int) {
	t.Helper()
	served := make([][]perfRead, len(pools))
	for _, read := range r.reads {
		before := make([]int64, len(pools))
		for i, pool := range pools {
			before[i] = pool.Stat().AcquireCount()
		}
		if _, err := read.run(t.Context()); err != nil {
			t.Fatalf("%s: %v", read.name, err)
		}
		for i, pool := range pools {
			if pool.Stat().AcquireCount() > before[i] {
				served[i] = append(served[i], read)
			}
		}
	}
	for i, pool := range pools {
		perfWarmPool(t, pool, served[i], warmup)
	}
}

// perfWarmPool makes each of reads warmup times on every connection of
// pool. It holds every connection but one, which the reads then use.
func perfWarmPool(t *testing.T, pool *pgxpool.Pool, reads []perfRead, warmup int) {
	t.Helper()
	if len(reads) == 0 {
		return
	}
	ctx := t.Context()
	held := make([]*pgxpool.Conn, pool.Config().MaxConns)
	defer func() {
		for _, conn := range held {
			if conn != nil {
				conn.Release()
			}
		}
	}()
	for i := range held {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("hold the pool: %v", err)
		}
		held[i] = conn
	}
	for i := range held {
		held[i].Release()
		held[i] = nil
		for _, read := range reads {
			for range warmup {
				if _, err := read.run(ctx); err != nil {
					t.Fatalf("%s: %v", read.name, err)
				}
			}
		}
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("hold the pool: %v", err)
		}
		held[i] = conn
	}
}

// run has every reader repeat the reads in turn until the time, each from a
// read of its own so they do not move in step, and returns what they
// recorded. A paced reader whose read outlasts the pace starts the next at
// once and does not make up for those it missed.
func (r *perfReaders) run(ctx context.Context, until time.Time) *perfRecorder {
	var (
		mu     sync.Mutex
		merged = perfNewRecorder()
		wg     sync.WaitGroup
	)
	for reader := range r.n {
		wg.Go(func() {
			rec := perfNewRecorder()
			rec.window = until
			first := reader * len(r.reads) / r.n
			next := time.Now().Add(r.every * time.Duration(reader) / time.Duration(r.n))
			for i := first; ctx.Err() == nil && time.Now().Before(until); i++ {
				if r.every > 0 {
					time.Sleep(time.Until(next))
					next = next.Add(r.every)
					now := time.Now()
					if !now.Before(until) {
						break
					}
					if next.Before(now) {
						next = now
					}
				}
				read := r.reads[i%len(r.reads)]
				_ = rec.timeAcquires(ctx, perfReadCall, read.name, func(ctx context.Context) error {
					callCtx, cancel := context.WithTimeout(ctx, perfCallTimeout)
					defer cancel()
					_, err := read.run(callCtx)
					return err
				})
			}
			mu.Lock()
			defer mu.Unlock()
			merged.merge(rec)
		})
	}
	wg.Wait()
	return merged
}

// perfLevelResult is the outcome of one concurrency level.
type perfLevelResult struct {
	goroutines, readers, maxConns int
	lifecycles, failed            int
	window                        time.Duration
	// windowWrites and windowReads are the writes and the dashboard reads
	// that succeeded inside the window.
	windowWrites, windowReads int
	// writes and fenceReads are the lifecycles' calls over the whole run, and
	// reads the dashboard readers' while the lifecycles ran.
	writes, fenceReads, reads perfCalls
	lifecycle, cleanup        perfSummary
	// read is the latency of every dashboard read made under the load, and
	// idle of those made before it.
	read, idle             perfSummary
	retries                int64
	acquires, emptyAcquire int64
	acquireWait            time.Duration
}

func (r perfLevelResult) writesPerSecond() float64 {
	return float64(r.windowWrites) / r.window.Seconds()
}

// TestPerfConcurrentTasks runs Task lifecycles from N goroutines against a
// Store whose main pool holds ORKA_PERF_MAXCONNS connections, for
// ORKA_PERF_DURATION a level, and reports throughput, the latency of each
// method, the transactions the Store ran again after a serialization
// failure or deadlock and the statements those hit, the writes a cleanup
// refused, how the pool's acquires went and what the backends waited for.
// The Tasks share ORKA_PERF_NAMESPACES namespaces: usage observations take a
// per-namespace sequence and a Task's cleanup advances its namespace's
// cleanup generation, under which every worker of the namespace appends its
// events, so fewer namespaces means more contention. It runs on the seeded
// dataset, or on an empty one with ORKA_PERF_EMPTY=1.
//
// Throughput is what committed inside the window. Each goroutine then
// finishes the lifecycle it is in, so every level completes lifecycles
// however long one takes; those count in the latencies and not in the
// throughput. A window shorter than a lifecycle still measures writes a
// second and retries per write, and too few lifecycles for their
// percentiles.
func TestPerfConcurrentTasks(t *testing.T) { perfRunLevels(t, "concurrent", false) }

// TestPerfMixed is TestPerfConcurrentTasks with ORKA_PERF_READERS goroutines
// repeating dashboard reads of the seeded dataset on the same Store and
// pool: the dashboard while many Tasks run. Every connection of the pool
// first makes each read ORKA_PERF_WARMUP times; then the readers read for
// ORKA_PERF_IDLE with no Task running, and then through the window of each
// level, stopping when it ends. It reports what TestPerfConcurrentTasks does
// and the latency of the reads under the load next to their idle latency,
// each read's and all of them together.
func TestPerfMixed(t *testing.T) { perfRunLevels(t, "mixed", true) }

// perfRunLevels runs every concurrency level of test and reports them
// together.
func perfRunLevels(t *testing.T, test string, mixed bool) {
	cfg := perfLoadConfig(t)
	readers := 0
	if mixed {
		if cfg.empty {
			t.Fatalf("TestPerfMixed reads the seeded dataset: it does not run with ORKA_PERF_EMPTY=1")
		}
		readers = cfg.readers
	}
	var d *perfDataset
	if cfg.empty {
		d = perfEmptyDataset(t, 2, 0, cfg.randomOpIDs)
	} else {
		d = perfSeededDataset(t, cfg)
	}
	var maxConnections int
	if err := perfConn(t, d).QueryRow(t.Context(), `SELECT current_setting('max_connections')::int`).Scan(&maxConnections); err != nil {
		t.Fatalf("read max_connections: %v", err)
	}
	if int(cfg.maxConns+cfg.readConns)+16 > maxConnections {
		t.Fatalf("a main pool of %d and a read pool of %d do not fit the server's max_connections of %d", cfg.maxConns,
			cfg.readConns, maxConnections)
	}
	lc := cfg.lifecycle()
	var results []perfLevelResult
	for _, goroutines := range cfg.concurrency {
		t.Run(fmt.Sprintf("goroutines=%d", goroutines), func(t *testing.T) {
			results = append(results, perfRunLevel(t, cfg, d, lc, test, goroutines, readers))
		})
	}
	dataset := "seeded"
	if cfg.empty {
		dataset = "empty"
	}
	header := "goroutines\tmaxconns\tlifecycles/s\twrites/s\tlifecycles done\tfailed\tlifecycle p50 ms\tp99 ms\tcleanup p50 ms\t" +
		"provider retries\tper write\tsent again\trefused\tacquires that waited\tmean acquire ms"
	if mixed {
		header += "\treaders\treads/s\tread p50 ms\tp95 ms\tp99 ms\tidle p50 ms\tidle p95 ms"
	}
	rows := make([]string, 0, len(results))
	for _, r := range results {
		refused := r.writes.refused + r.fenceReads.refused
		perWrite := float64(r.retries) / float64(max(r.writes.ok, 1))
		waited := 100 * float64(r.emptyAcquire) / float64(max(r.acquires, 1))
		meanAcquire := r.acquireWait / time.Duration(max(r.acquires, 1))
		readsPerSecond := float64(r.windowReads) / r.window.Seconds()
		row := fmt.Sprintf("%d\t%d\t%.1f\t%.0f\t%d\t%d\t%s\t%s\t%s\t%d\t%.2f\t%d\t%d\t%.0f%%\t%s",
			r.goroutines, r.maxConns, r.writesPerSecond()/float64(lc.writes()), r.writesPerSecond(), r.lifecycles, r.failed,
			perfMS(r.lifecycle.p50), perfMS(r.lifecycle.p99), perfMS(r.cleanup.p50), r.retries, perWrite, r.writes.resent, refused,
			waited, perfMS(meanAcquire))
		if mixed {
			row += fmt.Sprintf("\t%d\t%.0f\t%s\t%s\t%s\t%s\t%s", r.readers, readsPerSecond, perfMS(r.read.p50), perfMS(r.read.p95),
				perfMS(r.read.p99), perfMS(r.idle.p50), perfMS(r.idle.p95))
		}
		rows = append(rows, row)
		perfLevelCSV.row(test, cfg.scale, dataset, r.goroutines, r.readers, r.maxConns, cfg.namespaces, r.window.Seconds(),
			lc.fenceReads, lc.cleanup, lc.writes(), r.writesPerSecond(), r.writesPerSecond()/float64(lc.writes()), r.lifecycles,
			r.failed, r.lifecycle.p50, r.lifecycle.p95, r.lifecycle.p99, r.cleanup.p50, r.cleanup.p99, r.writes.ok, r.writes.failed,
			r.writes.resent, refused, r.fenceReads.ok, r.retries, perWrite, r.acquires, waited, meanAcquire, readsPerSecond,
			r.reads.ok, r.reads.failed, r.read.p50, r.read.p95, r.read.p99, r.idle.p50, r.idle.p95, r.idle.p99)
	}
	t.Logf("%s Task lifecycles on %s (%s dataset), %d namespaces, a window of %s a level, %s operation IDs; each lifecycle is"+
		" %s\n%s", test, d.schema, dataset, cfg.namespaces, cfg.duration,
		map[bool]string{false: "time-ordered", true: "random"}[cfg.randomOpIDs], lc.describe(), perfTable(header, rows))
	if !cfg.empty && cfg.keep {
		t.Logf("these lifecycles stay in the kept schema %s, in namespaces perf-live-%s-*, but for what their cleanup deletes:"+
			" it grows with every run. Drop it to seed it again, or run with ORKA_PERF_EMPTY=1 to leave it alone.", d.schema, perfRunID)
	}
}

// perfRunLevel runs one concurrency level on a Store of its own, with
// readerCount dashboard readers on it when that is not zero.
func perfRunLevel(
	t *testing.T, cfg perfConfig, d *perfDataset, lc perfLifecycle, test string, goroutines, readerCount int,
) perfLevelResult {
	t.Helper()
	level := fmt.Sprintf("%c%d", test[0], goroutines)
	appName := fmt.Sprintf("orka-perf-%s-%s", perfRunID, level)
	capture := perfNewCapture()
	store, pools := perfOpenStore(t, d.dsn, d.schema, cfg.maxConns, cfg.readConns, appName, capture)
	pool := pools.main
	w := perfNewWriter(t, store, perfLiveOperationIDs(cfg.randomOpIDs))
	// Open the pools' connections before the clock starts.
	for _, pool := range pools.each() {
		warm := make([]*pgxpool.Conn, 0, pool.Config().MaxConns)
		for range pool.Config().MaxConns {
			conn, err := pool.Acquire(t.Context())
			if err != nil {
				t.Fatalf("open the pool: %v", err)
			}
			warm = append(warm, conn)
		}
		for _, conn := range warm {
			conn.Release()
		}
	}

	namespaces := make([]string, cfg.namespaces)
	for i := range namespaces {
		namespaces[i] = fmt.Sprintf("perf-live-%s-%s-%02d", perfRunID, level, i)
	}
	ctx := t.Context()
	// The readers read for the idle window before any Task starts, once
	// every connection has made each read.
	readers := &perfReaders{n: readerCount, every: cfg.readEvery}
	idleReads, loadReads := perfNewRecorder(), perfNewRecorder()
	if readerCount > 0 {
		readers.reads = perfLoadReads(t, cfg, d, store)
		readers.warm(t, pools.each(), cfg.warmup)
		if cfg.idle > 0 {
			idleReads = readers.run(ctx, time.Now().Add(cfg.idle))
		}
	}
	before, retriesBefore := pool.Stat(), store.Retries()
	readBefore := pools.read.Stat()
	sampler := perfSampleWaits(t, d, appName)
	var (
		mu         sync.Mutex
		merged     = perfNewRecorder()
		lifecycles []time.Duration
		cleanups   []time.Duration
		failed     int
		firstErr   error
		wg         sync.WaitGroup
	)
	start := time.Now()
	deadline := start.Add(cfg.duration)
	// The pool's counters, the Store's and the backends' waits are read as
	// the window ends, before the goroutines thin out.
	var windowRetries int64
	var windowStat, readStat *pgxpool.Stat
	var waits string
	windowDone := make(chan struct{})
	go func() {
		defer close(windowDone)
		time.Sleep(time.Until(deadline))
		windowRetries, windowStat, readStat = store.Retries(), pool.Stat(), pools.read.Stat()
		waits = sampler.report()
	}()
	// The readers stop when the window ends: they read under the full load
	// and not while the last lifecycles finish.
	readersDone := make(chan struct{})
	go func() {
		defer close(readersDone)
		if readerCount > 0 {
			loadReads = readers.run(ctx, deadline)
		}
	}()
	for worker := range goroutines {
		wg.Go(func() {
			rec := perfNewRecorder()
			rec.window = deadline
			var runs, ends []time.Duration
			var workerFailed int
			var workerErr error
			for i := 0; i == 0 || time.Now().Before(deadline); i++ {
				task := perfLiveTask(level, namespaces[worker%len(namespaces)], worker, i)
				run, cleanup, err := w.lifecycle(ctx, rec, task, lc)
				if err != nil {
					workerFailed++
					if workerErr == nil {
						workerErr = err
					}
					continue
				}
				runs = append(runs, run)
				if lc.cleanup {
					ends = append(ends, cleanup)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			merged.merge(rec)
			lifecycles = append(lifecycles, runs...)
			cleanups = append(cleanups, ends...)
			failed += workerFailed
			if firstErr == nil {
				firstErr = workerErr
			}
		})
	}
	wg.Wait()
	<-windowDone
	<-readersDone
	elapsed := time.Since(start)

	result := perfLevelResult{
		goroutines: goroutines, readers: readerCount, maxConns: int(cfg.maxConns), lifecycles: len(lifecycles), failed: failed,
		window: cfg.duration, windowWrites: merged.inWindow, windowReads: loadReads.readsInWindow,
		writes: merged.calls(perfWriteCall), fenceReads: merged.calls(perfReadCall), reads: loadReads.calls(perfReadCall),
		lifecycle: perfSummarize(lifecycles), cleanup: perfSummarize(cleanups),
		read: perfSummarize(loadReads.all(perfReadCall)), idle: perfSummarize(idleReads.all(perfReadCall)),
		retries:      store.Retries() - retriesBefore,
		acquires:     windowStat.AcquireCount() - before.AcquireCount(),
		emptyAcquire: windowStat.EmptyAcquireCount() - before.EmptyAcquireCount(),
		acquireWait:  windowStat.AcquireDuration() - before.AcquireDuration(),
	}
	writes, fenceReads := result.writes, result.fenceReads
	var b strings.Builder
	fmt.Fprintf(&b, "%d goroutines, %d dashboard readers, main pool of %d, read pool of %d, %d namespaces, on %s: a window of"+
		" %s, then %.1fs for the lifecycles in flight\n", goroutines, readerCount, cfg.maxConns, cfg.readConns, cfg.namespaces,
		d.schema, cfg.duration, (elapsed - cfg.duration).Seconds())
	fmt.Fprintf(&b, "each lifecycle is %s\n", lc.describe())
	fmt.Fprintf(&b, "throughput in the window: %.0f writes/s (%d committed), which is %.1f lifecycles/s at %d writes each;"+
		" %.0f fence reads/s beside them\n", result.writesPerSecond(), result.windowWrites,
		result.writesPerSecond()/float64(lc.writes()), lc.writes(), float64(merged.readsInWindow)/cfg.duration.Seconds())
	fmt.Fprintf(&b, "over the whole run: %d lifecycles completed, %d failed; %d writes committed, %d failed, %d sent again"+
		" after the provider gave up on them as unavailable; %d fence reads, %d failed\n", result.lifecycles, failed, writes.ok,
		writes.failed, writes.resent, fenceReads.ok, fenceReads.failed)
	fmt.Fprintf(&b, "refused by a cleanup in the namespace (ErrTaskDataCleanupChanged), each resolved again and repeated:"+
		" %d writes and %d fence checks\n", writes.refused, fenceReads.refused)
	fmt.Fprintf(&b, "lifecycle latency, to the Task's end: p50 %s ms, p95 %s ms, p99 %s ms, max %s ms; its cleanup after that:"+
		" p50 %s ms, p99 %s ms\n", perfMS(result.lifecycle.p50), perfMS(result.lifecycle.p95), perfMS(result.lifecycle.p99),
		perfMS(result.lifecycle.max), perfMS(result.cleanup.p50), perfMS(result.cleanup.p99))
	fmt.Fprintf(&b, "Store.Retries(): %d transactions run again, %.2f per committed write (%d of them in the window)\n",
		result.retries, float64(result.retries)/float64(max(writes.ok, 1)), windowRetries-retriesBefore)
	fmt.Fprintf(&b, "pool.Stat() over the window: AcquireCount %d, EmptyAcquireCount %d (%.0f%% waited for a connection),"+
		" AcquireDuration %s (mean %s ms), EmptyAcquireWaitTime %s, CanceledAcquireCount %d, TotalConns %d of MaxConns %d\n",
		result.acquires, result.emptyAcquire, 100*float64(result.emptyAcquire)/float64(max(result.acquires, 1)),
		result.acquireWait.Round(time.Millisecond), perfMS(result.acquireWait/time.Duration(max(result.acquires, 1))),
		(windowStat.EmptyAcquireWaitTime() - before.EmptyAcquireWaitTime()).Round(time.Millisecond),
		windowStat.CanceledAcquireCount()-before.CanceledAcquireCount(), windowStat.TotalConns(), windowStat.MaxConns())
	if pools.read != pools.main {
		acquires, empty := readStat.AcquireCount()-readBefore.AcquireCount(), readStat.EmptyAcquireCount()-readBefore.EmptyAcquireCount()
		wait := readStat.AcquireDuration() - readBefore.AcquireDuration()
		fmt.Fprintf(&b, "the read pool over the window: AcquireCount %d, EmptyAcquireCount %d (%.0f%% waited for a connection),"+
			" AcquireDuration %s (mean %s ms), TotalConns %d of MaxConns %d\n", acquires, empty,
			100*float64(empty)/float64(max(acquires, 1)), wait.Round(time.Millisecond), perfMS(wait/time.Duration(max(acquires, 1))),
			readStat.TotalConns(), readStat.MaxConns())
	}
	fmt.Fprintf(&b, "latency by method over the whole run, pool wait and retries included:\n%s",
		perfLatencyTable(merged, test, goroutines))
	if readerCount > 0 {
		b.WriteString(perfReadReport(cfg, result, readers.reads, idleReads, loadReads))
	}
	fmt.Fprintf(&b, "serialization failures and deadlocks, each answered by running the transaction again:\n%s",
		capture.failureTables(12))
	fmt.Fprintf(&b, "mean backends by state / wait event in the window, of %d (Lock waits with their statement):\n%s",
		cfg.maxConns, waits)
	if writes.failed+fenceReads.failed > 0 {
		fmt.Fprintf(&b, "failed calls:\n%s", perfErrorKinds(merged))
	}
	t.Log(b.String())
	if result.lifecycles == 0 {
		t.Errorf("no Task lifecycle completed; first error: %v", firstErr)
	}
	return result
}

// perfReadReport renders the dashboard reads of one mixed level: each
// read's latency under the load next to its latency before it, and how much
// of the latency under the load was waiting for a connection of the pool
// and how much came after it: the transaction, its retries and decoding.
func perfReadReport(cfg perfConfig, result perfLevelResult, reads []perfRead, idle, load *perfRecorder) string {
	rows := make([]string, 0, len(reads))
	for _, read := range reads {
		under, quiet := perfSummarize(load.samples[read.name]), perfSummarize(idle.samples[read.name])
		waits, rest := load.split(read.name)
		wait, after := perfSummarize(waits), perfSummarize(rest)
		rows = append(rows, fmt.Sprintf("%s\t%d\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s", read.name, under.n,
			load.failed[read.name], perfMS(under.p50), perfMS(under.p95), perfMS(under.p99), perfMS(under.max), perfMS(wait.p50),
			perfMS(wait.p99), perfMS(after.p50), perfMS(after.p99), quiet.n, perfMS(quiet.p50), perfMS(quiet.p95)))
		perfMixedReadCSV.row(cfg.scale, result.goroutines, result.readers, read.name, under.n, load.failed[read.name], under.p50,
			under.p95, under.p99, under.max, quiet.n, quiet.p50, quiet.p95, wait.p50, wait.p95, wait.p99, after.p50, after.p95,
			after.p99)
	}
	waits, rest := load.split("")
	wait, after := perfSummarize(waits), perfSummarize(rest)
	var b strings.Builder
	fmt.Fprintf(&b, "dashboard reads by %d readers on the same Store, in the window: %.0f reads/s, %d read, %d failed\n",
		result.readers, float64(result.windowReads)/result.window.Seconds(), result.reads.ok, result.reads.failed)
	fmt.Fprintf(&b, "all reads together under the load: p50 %s ms, p95 %s ms, p99 %s ms, max %s ms; idle for %s before it:"+
		" p50 %s ms, p95 %s ms, p99 %s ms (%d reads)\n", perfMS(result.read.p50), perfMS(result.read.p95), perfMS(result.read.p99),
		perfMS(result.read.max), cfg.idle, perfMS(result.idle.p50), perfMS(result.idle.p95), perfMS(result.idle.p99), result.idle.n)
	fmt.Fprintf(&b, "of that, waiting for a connection: mean %s ms, p50 %s ms, p95 %s ms, p99 %s ms, max %s ms; and after it:"+
		" mean %s ms, p50 %s ms, p95 %s ms, p99 %s ms\n", perfMS(wait.mean), perfMS(wait.p50), perfMS(wait.p95), perfMS(wait.p99),
		perfMS(wait.max), perfMS(after.mean), perfMS(after.p50), perfMS(after.p95), perfMS(after.p99))
	b.WriteString(perfTable("read\tunder load\tfailed\tp50 ms\tp95 ms\tp99 ms\tmax ms\twait p50 ms\twait p99 ms\t"+
		"after wait p50 ms\tafter wait p99 ms\tidle\tidle p50 ms\tidle p95 ms", rows))
	if result.reads.failed > 0 {
		fmt.Fprintf(&b, "failed reads:\n%s", perfErrorKinds(load))
	}
	return b.String()
}
