// Command orka-storage-postgres serves Orka's orka.storage.v1 contract from
// PostgreSQL as a separately deployed storage adapter.
//
// It migrates the dataset schema, opens its connection pools and serves both
// contract parts with Orka's adapterkit: TLS, client authentication, limits
// per call class, and health, readiness and metrics endpoints. While it
// serves, it prunes the dataset's expired operation receipts.
//
//	orka-storage-postgres [flags]          migrate (unless --migrate=off) and serve
//	orka-storage-postgres migrate [flags]  migrate and exit
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/wire"
	"github.com/orka-agents/orka/pkg/storage/v1/wire/adapterkit"

	"github.com/orka-agents/orka-storage-postgres/internal/pgconn"
	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// version is set at build time.
var version = "dev"

const (
	adapterName    = "orka-storage-postgres"
	serveCommand   = "serve"
	migrateCommand = "migrate"
	migrateAuto    = "auto"
	migrateOff     = "off"
	// databaseURLEnv holds the connection string when --database-url is
	// not given.
	databaseURLEnv = "ORKA_STORAGE_POSTGRES_DATABASE_URL"
)

// Defaults the flags derive from the main pool's size. Every admitted call
// holds one of the pool's connections while its transaction runs, and waits
// for one otherwise, so the limits follow the pool. The read pool adds none:
// its reads are interactive calls, which adapterkit admits with the writes.
const (
	defaultMaxConns        = 16
	defaultReadMaxConns    = 8
	defaultControlMaxConns = 2
	defaultMinConns        = 4
	// interactiveCallsPerConn is how many interactive calls are admitted for
	// each connection of the main pool: 128 for the default pool, which is
	// adapterkit's own default.
	interactiveCallsPerConn = 8
	// Bulk calls are admitted for the whole main pool, as adapterkit's own
	// default does for the default pool: SaveResult, GetResult and sealed
	// turn finalizations are on every Task's path, and Orka does not retry a
	// refused read, so a lower limit would refuse them under load.
	// Background calls are on no Task's path and get one eighth of the pool.
	backgroundCallEighths = 1
	// maxPoolConns bounds either pool's size.
	maxPoolConns = 1 << 16
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(ctx, os.Args[1:], os.Stderr, logger); err != nil {
		logger.Error("orka-storage-postgres stopped", "error", err)
		os.Exit(1)
	}
}

// listFlag collects a repeatable flag.
type listFlag []string

func (l *listFlag) String() string { return strings.Join(*l, ",") }

func (l *listFlag) Set(value string) error {
	*l = append(*l, value)
	return nil
}

type options struct {
	databaseURL     string
	schema          string
	auth            string
	passwordFile    string
	durability      string
	migrate         string
	maxConns        int
	readMaxConns    int
	controlMaxConns int
	minConns        int
	allowIncomplete bool

	maxInteractiveCalls int
	maxBulkCalls        int
	maxBackgroundCalls  int

	receiptPruneInterval time.Duration
	receiptPruneBatch    int
	metricsAddress       string

	address        string
	probeAddress   string
	certFile       string
	keyFile        string
	bearerTokenDir string
	saAudiences    listFlag
	saAccounts     listFlag
	clientCAFile   string
	clientURIs     listFlag
	clientDNSNames listFlag
	passwordHosts  listFlag
}

func parseOptions(args []string, output io.Writer) (command string, opts options, err error) {
	command = serveCommand
	if len(args) > 0 && args[0] == migrateCommand {
		command, args = migrateCommand, args[1:]
	}
	flags := flag.NewFlagSet(adapterName, flag.ContinueOnError)
	flags.SetOutput(output)
	// The environment is read after parsing, not as the flag's default, so
	// usage output never prints a connection string that may carry a secret.
	flags.StringVar(&opts.databaseURL, "database-url", "",
		"PostgreSQL connection string, without a password; --auth=entra needs sslmode=verify-full "+
			"(default $"+databaseURLEnv+")")
	flags.StringVar(&opts.schema, "schema", "orka", "schema that holds the dataset")
	flags.StringVar(&opts.auth, "auth", string(pgconn.AuthEntra), "how to sign in to PostgreSQL: entra or password")
	flags.StringVar(&opts.passwordFile, "password-file", "", "file holding the password, for --auth=password")
	flags.StringVar(&opts.durability, "durability", string(storagev1.DurabilityLocalFsync),
		"durability class the server supports: local-fsync; synchronous-replicated for a server with synchronous high "+
			"availability; local-buffered for a development server that does not sync its commits")
	flags.StringVar(&opts.migrate, "migrate", migrateAuto, "migrate the dataset schema before serving: auto or off")
	flags.IntVar(&opts.maxConns, "max-conns", defaultMaxConns, "connections in the main pool")
	flags.IntVar(&opts.readMaxConns, "read-max-conns", defaultReadMaxConns,
		"connections in the read pool, for the interactive reads no write waits for, such as lists, searches and reports; "+
			"0 serves them from the main pool")
	flags.IntVar(&opts.controlMaxConns, "control-max-conns", defaultControlMaxConns,
		"connections reserved for health and ownership calls")
	flags.IntVar(&opts.minConns, "min-conns", defaultMinConns,
		"connections each pool opens at start and keeps open, up to the pool's size; 0 keeps none")
	flags.IntVar(&opts.maxInteractiveCalls, "max-interactive-calls", 0,
		"interactive calls served at once; a call beyond the limit is refused as overloaded (default 8 x --max-conns)")
	flags.IntVar(&opts.maxBulkCalls, "max-bulk-calls", 0,
		"bulk calls served at once: results, artifacts and sealed records (default --max-conns)")
	flags.IntVar(&opts.maxBackgroundCalls, "max-background-calls", 0,
		"background calls served at once: maintenance, import and export (default 1/8 of --max-conns)")
	flags.DurationVar(&opts.receiptPruneInterval, "receipt-prune-interval", defaultReceiptPruneInterval,
		"how often the adapter prunes expired operation receipts; 0 turns pruning off")
	flags.IntVar(&opts.receiptPruneBatch, "receipt-prune-batch", defaultReceiptPruneBatch,
		"receipts one pruning transaction removes; above about 30 its predicate locks conflict with every write")
	flags.StringVar(&opts.metricsAddress, "metrics-address", "",
		"listen address for the adapter's connection pool, retry and pruning metrics, such as :9090; empty serves none")
	flags.BoolVar(&opts.allowIncomplete, "allow-incomplete", false,
		"serve although the adapter does not implement every contract method yet; for development only")
	flags.StringVar(&opts.address, "address", adapterkit.DefaultAddress, "storage listen address")
	flags.StringVar(&opts.probeAddress, "probe-address", adapterkit.DefaultProbeAddress, "health, readiness and metrics listen address")
	flags.StringVar(&opts.certFile, "tls-cert-file", "", "PEM serving certificate with its chain")
	flags.StringVar(&opts.keyFile, "tls-key-file", "", "PEM serving private key")
	flags.StringVar(&opts.bearerTokenDir, "bearer-token-dir", "", "directory of accepted client bearer tokens (files named token*)")
	flags.Var(&opts.saAudiences, "sa-token-audience",
		"audience a client's Kubernetes ServiceAccount token must carry; repeatable. With --sa-token-allowed-service-account, "+
			"the adapter verifies client tokens with the TokenReview API instead of --bearer-token-dir")
	flags.Var(&opts.saAccounts, "sa-token-allowed-service-account",
		"ServiceAccount, as system:serviceaccount:<namespace>:<name>, whose token a client may present; repeatable")
	flags.StringVar(&opts.clientCAFile, "client-ca-file", "", "PEM CA bundle for mTLS client certificates")
	flags.Var(&opts.clientURIs, "allowed-client-uri", "URI SAN an mTLS client may present; repeatable")
	flags.Var(&opts.clientDNSNames, "allowed-client-dns-name", "DNS SAN an mTLS client may present; repeatable")
	flags.Var(&opts.passwordHosts, "password-host",
		"host besides loopback addresses and Unix sockets that --auth=password may reach, such as a CI database; repeatable")
	if err := flags.Parse(args); err != nil {
		return "", options{}, err
	}
	if opts.databaseURL == "" {
		opts.databaseURL = os.Getenv(databaseURLEnv)
	}
	if flags.NArg() > 0 {
		return "", options{}, fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	switch {
	case opts.databaseURL == "":
		return "", options{}, errors.New("--database-url is required")
	case opts.migrate != migrateAuto && opts.migrate != migrateOff:
		return "", options{}, fmt.Errorf("--migrate must be auto or off, not %q", opts.migrate)
	case opts.maxConns < 1 || opts.controlMaxConns < 1:
		return "", options{}, errors.New("--max-conns and --control-max-conns must be at least 1")
	case opts.readMaxConns < 0:
		return "", options{}, errors.New("--read-max-conns must not be negative")
	case opts.minConns < 0:
		return "", options{}, errors.New("--min-conns must not be negative")
	case opts.maxInteractiveCalls < 0 || opts.maxBulkCalls < 0 || opts.maxBackgroundCalls < 0:
		return "", options{}, errors.New("--max-interactive-calls, --max-bulk-calls and --max-background-calls must not be negative")
	case opts.receiptPruneInterval < 0:
		return "", options{}, errors.New("--receipt-prune-interval must not be negative")
	case opts.receiptPruneBatch < 1:
		return "", options{}, errors.New("--receipt-prune-batch must be at least 1")
	}
	opts.maxConns = min(opts.maxConns, maxPoolConns)
	opts.readMaxConns = min(opts.readMaxConns, maxPoolConns)
	opts.controlMaxConns = min(opts.controlMaxConns, maxPoolConns)
	if opts.maxInteractiveCalls == 0 {
		opts.maxInteractiveCalls = interactiveCallsPerConn * opts.maxConns
	}
	// A limit of zero would reach adapterkit as unset, and it would put its
	// own default of 16 in its place.
	if opts.maxBulkCalls == 0 {
		opts.maxBulkCalls = opts.maxConns
	}
	if opts.maxBackgroundCalls == 0 {
		opts.maxBackgroundCalls = max(1, opts.maxConns*backgroundCallEighths/8)
	}
	switch storagev1.DurabilityClass(opts.durability) {
	case storagev1.DurabilityLocalFsync, storagev1.DurabilitySynchronousReplicated, storagev1.DurabilityLocalBuffered:
	default:
		return "", options{}, fmt.Errorf("--durability must be %s, %s or %s, not %q", storagev1.DurabilityLocalFsync,
			storagev1.DurabilitySynchronousReplicated, storagev1.DurabilityLocalBuffered, opts.durability)
	}
	return command, opts, nil
}

func run(ctx context.Context, args []string, output io.Writer, logger *slog.Logger) error {
	command, opts, err := parseOptions(args, output)
	if err != nil {
		return err
	}
	connOptions, err := connectionOptions(opts)
	if err != nil {
		return err
	}
	// A build that will not serve leaves the dataset as it is.
	if command == serveCommand && !pgstore.Complete() && !opts.allowIncomplete {
		return fmt.Errorf("this build implements the storage contract only in part (%d methods missing); "+
			"it serves only with --allow-incomplete", len(pgstore.UnimplementedMethods()))
	}
	if command == migrateCommand || opts.migrate == migrateAuto {
		if err := migrate(ctx, opts, connOptions); err != nil {
			return err
		}
		logger.Info("dataset schema is current", "schema", opts.schema, "version", pgstore.SchemaVersion())
	}
	if command == migrateCommand {
		return nil
	}
	mainPool, err := openPool(ctx, opts, connOptions, opts.maxConns)
	if err != nil {
		return err
	}
	defer mainPool.Close()
	controlPool, err := openPool(ctx, opts, connOptions, opts.controlMaxConns)
	if err != nil {
		return err
	}
	defer controlPool.Close()
	pools := []namedPool{{name: "main", pool: mainPool}, {name: "control", pool: controlPool}}
	// Without a read pool the Store serves every read from the main pool.
	var readPool *pgxpool.Pool
	if opts.readMaxConns > 0 {
		if readPool, err = openPool(ctx, opts, connOptions, opts.readMaxConns); err != nil {
			return err
		}
		defer readPool.Close()
		pools = append(pools, namedPool{name: "read", pool: readPool})
	}
	store, err := pgstore.New(pgstore.Config{
		Main: mainPool, Read: readPool, Control: controlPool, Durability: storagev1.DurabilityClass(opts.durability),
	})
	if err != nil {
		return err
	}
	info, err := store.Describe(ctx)
	if err != nil {
		return fmt.Errorf("describe the dataset: %w", err)
	}
	if string(info.Durability) != opts.durability {
		return fmt.Errorf("the server's settings support durability class %s, not the declared %s", info.Durability, opts.durability)
	}
	logger.Info("serving", "dataset", info.DatasetID, "schema", opts.schema, "durability", info.Durability,
		"incarnation", info.Incarnation, "version", version)
	// An incomplete build reports ready like a complete one: a client that
	// calls a method it does not implement gets ErrIncompatible, and the log
	// names those methods.
	if missing := pgstore.UnimplementedMethods(); len(missing) > 0 {
		logger.Warn("serving an incomplete build: the methods listed return ErrIncompatible",
			"missing", len(missing), "methods", missing)
	}
	// The background work stops, and is waited for, before the pools close.
	stopBackground, err := startBackground(ctx, opts, store, pools, logger)
	if err != nil {
		return err
	}
	defer stopBackground()
	return serve(ctx, opts, store, logger)
}

// descriptionMaxAge is how old a description of the dataset may be for the
// wire server to admit a read that names the dataset on it, instead of
// describing the Store first. The dataset changes under the adapter only by
// an operator's switch, which the controller's hold fences, and every
// transaction reads the dataset row again.
const descriptionMaxAge = 5 * time.Second

// readinessInterval is how often adapterkit checks readiness, which
// describes the Store first. It is well under descriptionMaxAge, so the
// description stays recent enough for every read and no read describes the
// Store itself: at adapterkit's own ten seconds the description went stale
// between checks, and each read that found it stale described the Store on
// the control pool before it ran.
const readinessInterval = 2 * time.Second

// startBackground starts what the adapter does besides serving calls: it
// prunes expired operation receipts and serves its own metrics, those of
// pools among them, as opts ask. The function it returns stops both and
// waits for them.
func startBackground(
	ctx context.Context, opts options, store *pgstore.Store, pools []namedPool, logger *slog.Logger,
) (stop func(), err error) {
	ctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	stop = func() {
		cancel()
		running.Wait()
	}
	pruner := newReceiptPruner(store, opts.receiptPruneInterval, opts.receiptPruneBatch, logger)
	if opts.metricsAddress != "" {
		listener, err := net.Listen("tcp", opts.metricsAddress)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("listen for metrics: %w", err)
		}
		source := metricsSource{retries: store.Retries, pruner: pruner, pools: pools}
		running.Go(func() { serveMetrics(ctx, listener, source, logger) })
	}
	if pruner.enabled() {
		running.Go(func() { pruner.run(ctx) })
	}
	return stop, nil
}

// callLimits returns how many calls of each class the wire server admits at
// once, as opts ask. A class opts leave at zero keeps adapterkit's default,
// as control calls always do.
func callLimits(opts options) wire.Limits {
	return wire.Limits{MaxConcurrent: map[storagev1.CallClass]int{
		storagev1.CallInteractive: opts.maxInteractiveCalls,
		storagev1.CallBulk:        opts.maxBulkCalls,
		storagev1.CallBackground:  opts.maxBackgroundCalls,
	}}
}

// concurrentStreams returns how many calls one client connection may have
// in flight: at least every call limits admit, so the calls of one class
// never wait at the client behind those of another, and the limits, not
// the connection, decide what is refused.
func concurrentStreams(limits wire.Limits) uint32 {
	total := 0
	for class, limit := range adapterkit.DefaultLimits().MaxConcurrent {
		if set := limits.MaxConcurrent[class]; set > 0 {
			limit = set
		}
		total += limit
	}
	return uint32(min(max(total, adapterkit.DefaultMaxConcurrentStreams), math.MaxUint32))
}

// provider is what the adapter serves: both parts of the contract, from
// one Store.
type provider interface {
	storagev1.StateProvider
	storagev1.ArtifactProvider
}

// serve serves store over the wire until ctx ends, as opts configure it.
func serve(ctx context.Context, opts options, store provider, logger *slog.Logger) error {
	limits := callLimits(opts)
	return adapterkit.Serve(ctx, adapterkit.Config{
		State:                 store,
		Artifacts:             store,
		AdapterName:           adapterName,
		AdapterVersion:        version,
		Address:               opts.address,
		ProbeAddress:          opts.probeAddress,
		CertFile:              opts.certFile,
		KeyFile:               opts.keyFile,
		BearerTokenDir:        opts.bearerTokenDir,
		ServiceAccountTokens:  serviceAccountTokens(opts),
		ClientCAFile:          opts.clientCAFile,
		AllowedClientURIs:     opts.clientURIs,
		AllowedClientDNSNames: opts.clientDNSNames,
		Limits:                limits,
		MaxConcurrentStreams:  concurrentStreams(limits),
		DescriptionMaxAge:     descriptionMaxAge,
		ReadinessInterval:     readinessInterval,
		Logger:                logger,
	})
}

// serviceAccountTokens returns the Kubernetes ServiceAccount token
// authentication the flags ask for, or nil when they ask for none.
// adapterkit validates it with the rest of its configuration.
func serviceAccountTokens(opts options) *adapterkit.ServiceAccountTokens {
	if len(opts.saAudiences) == 0 && len(opts.saAccounts) == 0 {
		return nil
	}
	return &adapterkit.ServiceAccountTokens{Audiences: opts.saAudiences, AllowedServiceAccounts: opts.saAccounts}
}

func connectionOptions(opts options) (pgconn.Options, error) {
	connOptions := pgconn.Options{
		Schema: opts.schema, ApplicationName: adapterName, Auth: pgconn.Auth(opts.auth), PasswordHosts: opts.passwordHosts,
	}
	switch connOptions.Auth {
	case pgconn.AuthEntra:
		if opts.passwordFile != "" {
			return pgconn.Options{}, errors.New("--password-file is only for --auth=password")
		}
		credential, err := newCredential()
		if err != nil {
			return pgconn.Options{}, fmt.Errorf("set up the Entra ID credential: %w", err)
		}
		connOptions.Tokens = pgconn.NewTokenSource(credential, pgconn.EntraScope)
	case pgconn.AuthPassword:
		if opts.passwordFile == "" {
			return pgconn.Options{}, errors.New("--auth=password needs --password-file")
		}
	default:
		return pgconn.Options{}, fmt.Errorf("--auth must be %s or %s, not %q", pgconn.AuthEntra, pgconn.AuthPassword, opts.auth)
	}
	return connOptions, nil
}

// newCredential returns the Entra ID credential: workload identity in
// Kubernetes, or another source DefaultAzureCredential finds.
var newCredential = func() (azcore.TokenCredential, error) { return azidentity.NewDefaultAzureCredential(nil) }

// setPassword sets the password from --password-file, when one is given.
// Otherwise it leaves the password the connection string, PGPASSWORD or a
// passfile supplied, so that Entra sign-in refuses it instead of dropping
// it.
func setPassword(opts options, password *string) error {
	if opts.passwordFile == "" {
		return nil
	}
	data, err := os.ReadFile(opts.passwordFile)
	if err != nil {
		return fmt.Errorf("read --password-file: %w", err)
	}
	*password = strings.TrimSpace(string(data))
	return nil
}

func migrate(ctx context.Context, opts options, connOptions pgconn.Options) error {
	config, err := pgx.ParseConfig(opts.databaseURL)
	if err != nil {
		return fmt.Errorf("parse --database-url: %w", err)
	}
	if err := setPassword(opts, &config.Password); err != nil {
		return err
	}
	if err := pgconn.ConfigureConn(ctx, config, connOptions); err != nil {
		return err
	}
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return fmt.Errorf("connect to migrate: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	return pgstore.Migrate(ctx, conn, opts.schema)
}

func openPool(ctx context.Context, opts options, connOptions pgconn.Options, maxConns int) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(opts.databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse --database-url: %w", err)
	}
	if err := setPassword(opts, &config.ConnConfig.Password); err != nil {
		return nil, err
	}
	connOptions.MaxConns = int32(min(maxConns, maxPoolConns))
	connOptions.MinConns = int32(min(opts.minConns, maxConns, maxPoolConns))
	if err := pgconn.Configure(config, connOptions); err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open the connection pool: %w", err)
	}
	return pool, nil
}
