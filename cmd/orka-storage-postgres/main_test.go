package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/wire/adapterkit"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// refusingCredential fails every token request, so no test signs in with
// whatever Azure identity the machine running it has.
type refusingCredential struct{ t *testing.T }

func (c refusingCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	c.t.Error("a test requested an Entra ID token")
	return azcore.AccessToken{}, errors.New("tests do not request Entra ID tokens")
}

// noTokens replaces the Entra ID credential with refusingCredential for the
// rest of the test.
func noTokens(t *testing.T) {
	t.Helper()
	previous := newCredential
	newCredential = func() (azcore.TokenCredential, error) { return refusingCredential{t: t}, nil }
	t.Cleanup(func() { newCredential = previous })
}

func TestOptionsAreValidated(t *testing.T) {
	noTokens(t)
	for name, args := range map[string][]string{
		"no database":        {},
		"unknown migrate":    {"--database-url", "postgres://localhost/orka", "--migrate", "sometimes"},
		"no connections":     {"--database-url", "postgres://localhost/orka", "--max-conns", "0"},
		"extra arguments":    {"--database-url", "postgres://localhost/orka", "serve"},
		"unknown flag":       {"--database-url", "postgres://localhost/orka", "--unknown"},
		"migrate, no flags":  {"migrate"},
		"unknown durability": {"--database-url", "postgres://localhost/orka", "--durability", "async-replicated"},
		"negative min conns": {"--database-url", "postgres://localhost/orka", "--min-conns", "-1"},
		"negative read pool": {"--database-url", "postgres://localhost/orka", "--read-max-conns", "-1"},
		"negative limit":     {"--database-url", "postgres://localhost/orka", "--max-bulk-calls", "-1"},
		"negative interval":  {"--database-url", "postgres://localhost/orka", "--receipt-prune-interval", "-1s"},
		"no prune batch":     {"--database-url", "postgres://localhost/orka", "--receipt-prune-batch", "0"},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := parseOptions(args, io.Discard)
			require.Error(t, err)
		})
	}
	command, opts, err := parseOptions([]string{"migrate", "--database-url", "postgres://localhost/orka", "--schema", "s"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "migrate", command)
	require.Equal(t, "s", opts.schema)
	require.Equal(t, "entra", opts.auth, "Entra ID is the default sign-in")
}

// The pools keep warm connections, interactive reads have a pool of their
// own, the call limits follow the main pool's size and leave half of it to
// interactive calls, receipts are pruned in batches small enough for their
// predicate locks to stay narrow, and the adapter's own metrics are off,
// unless the flags say otherwise.
func TestPoolLimitAndMaintenanceDefaults(t *testing.T) {
	parse := func(args ...string) options {
		t.Helper()
		_, opts, err := parseOptions(append([]string{"--database-url", "postgres://localhost/orka"}, args...), io.Discard)
		require.NoError(t, err)
		return opts
	}
	limitsOf := func(opts options) [3]int {
		limits := callLimits(opts).MaxConcurrent
		return [3]int{limits[storagev1.CallInteractive], limits[storagev1.CallBulk], limits[storagev1.CallBackground]}
	}

	opts := parse()
	require.Equal(t, 16, opts.maxConns)
	require.Equal(t, 8, opts.readMaxConns)
	require.Equal(t, 2, opts.controlMaxConns)
	require.Equal(t, 4, opts.minConns)
	require.Equal(t, [3]int{128, 16, 2}, limitsOf(opts), "interactive, bulk and background calls for a pool of 16")
	require.EqualValues(t, adapterkit.DefaultMaxConcurrentStreams, concurrentStreams(callLimits(opts)))
	require.Equal(t, time.Minute, opts.receiptPruneInterval)
	require.Equal(t, 25, opts.receiptPruneBatch)
	require.Empty(t, opts.metricsAddress)

	opts = parse("--max-conns", "64", "--read-max-conns", "32")
	require.Equal(t, 32, opts.readMaxConns)
	require.Equal(t, [3]int{512, 64, 8}, limitsOf(opts), "the limits follow the main pool, whatever the read pool's size")
	require.Zero(t, parse("--read-max-conns", "0").readMaxConns, "no read pool: the main pool serves its reads")
	require.EqualValues(t, 512+64+8+adapterkit.DefaultLimits().MaxConcurrent[storagev1.CallControl], concurrentStreams(callLimits(opts)),
		"one client connection carries every call the limits admit")
	for _, size := range []int{8, 16, 24, 32, 64, 128} {
		limits := limitsOf(parse("--max-conns", strconv.Itoa(size)))
		require.Equal(t, size, limits[1], "bulk calls are admitted for the whole pool of %d", size)
		require.Equal(t, size/8, limits[2], "background calls get an eighth of a pool of %d", size)
	}
	require.Equal(t, [3]int{8, 1, 1}, limitsOf(parse("--max-conns", "1")), "no limit derives to zero, which adapterkit reads as unset")

	opts = parse("--max-conns", "32", "--min-conns", "0", "--max-interactive-calls", "100", "--max-bulk-calls", "12",
		"--max-background-calls", "4", "--receipt-prune-interval", "0", "--receipt-prune-batch", "10", "--metrics-address", ":9090")
	require.Equal(t, [3]int{100, 12, 4}, limitsOf(opts), "a limit given is kept")
	require.Zero(t, opts.minConns)
	require.Zero(t, opts.receiptPruneInterval, "an interval of zero turns pruning off")
	require.False(t, newReceiptPruner(nil, opts.receiptPruneInterval, opts.receiptPruneBatch, discardLogger()).enabled())
	require.Equal(t, ":9090", opts.metricsAddress)

	require.Empty(t, callLimits(options{}).MaxConcurrent[storagev1.CallControl], "control calls keep adapterkit's limit")
	require.EqualValues(t, adapterkit.DefaultMaxConcurrentStreams, concurrentStreams(callLimits(options{})))
}

// The connection string comes from the environment when the flag is not
// given, and a flag error never prints it, since it might carry a secret.
func TestTheDatabaseURLFromTheEnvironmentIsNeverPrinted(t *testing.T) {
	const fromEnv = "postgres://adapter@localhost/orka?application_name=from-env"
	t.Setenv(databaseURLEnv, fromEnv)
	_, opts, err := parseOptions(nil, io.Discard)
	require.NoError(t, err)
	require.Equal(t, fromEnv, opts.databaseURL)
	_, opts, err = parseOptions([]string{"--database-url", "postgres://adapter@localhost/flag"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "postgres://adapter@localhost/flag", opts.databaseURL, "the flag wins over the environment")

	var usage strings.Builder
	_, _, err = parseOptions([]string{"--unknown"}, &usage)
	require.Error(t, err)
	require.NotContains(t, usage.String(), "from-env")
}

func TestPasswordAuthenticationNeedsAFile(t *testing.T) {
	_, err := connectionOptions(options{schema: "orka", auth: "password"})
	require.ErrorContains(t, err, "--password-file")
	_, err = connectionOptions(options{schema: "orka", auth: "entra", passwordFile: "/secret"})
	require.ErrorContains(t, err, "--password-file is only for --auth=password")
	_, err = connectionOptions(options{schema: "orka", auth: "token"})
	require.Error(t, err)
}

// An adapter that does not implement the whole contract refuses to serve
// unless told otherwise, before it migrates or opens any connection.
func TestAnIncompleteAdapterDoesNotServe(t *testing.T) {
	password := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(password, []byte("secret\n"), 0o600))
	for _, migrate := range []string{"auto", "off"} {
		err := run(t.Context(), []string{
			"--database-url", "postgres://adapter@127.0.0.1:1/orka", "--auth", "password", "--password-file", password,
			"--migrate", migrate,
		}, io.Discard, slog.New(slog.DiscardHandler))
		require.ErrorContains(t, err, "--allow-incomplete", "--migrate=%s", migrate)
	}
}

// An incomplete build served with --allow-incomplete reports ready once its
// dataset is ready, so clients can call the methods it implements; the
// others return ErrIncompatible. Its startup log names those methods.
func TestAnIncompleteBuildServesReady(t *testing.T) {
	require.False(t, pgstore.Complete())
	probeAddress := freeAddress(t)
	args := append(serveArgs(t), "--probe-address", probeAddress, "--bearer-token-dir", bearerTokenDir(t))
	probe := "http://" + probeAddress + "/readyz"

	var logs lockedBuffer
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx, args, io.Discard, slog.New(slog.NewJSONHandler(&logs, nil))) }()

	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for status := 0; status != http.StatusOK; status = readyStatus(client, probe) {
		select {
		case err := <-done:
			t.Fatalf("the adapter stopped before it was ready: %v\n%s", err, logs.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the adapter never reported ready; /readyz answered %d\n%s", status, logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Minute):
		t.Fatal("the adapter did not stop")
	}

	var warned bool
	for line := range strings.Lines(logs.String()) {
		var record struct {
			Msg     string
			Missing int
			Methods []string
		}
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		if strings.HasPrefix(record.Msg, "serving an incomplete build") {
			warned = true
			require.Equal(t, pgstore.UnimplementedMethods(), record.Methods)
			require.Equal(t, len(record.Methods), record.Missing)
		}
	}
	require.True(t, warned, "the startup log names the methods the build does not implement:\n%s", logs.String())
}

// Kubernetes ServiceAccount token authentication reaches adapterkit from
// the two --sa-token flags, which go together and exclude a bearer token
// directory. With both set outside a Pod, adapterkit accepts the
// configuration and stops only where it looks for the Kubernetes API server.
func TestServiceAccountTokenFlags(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	base := append(serveArgs(t), "--probe-address", freeAddress(t))
	audience := []string{"--sa-token-audience", "orka.ai/storage/postgres"}
	account := []string{"--sa-token-allowed-service-account", "system:serviceaccount:orka:orka"}
	for _, c := range []struct {
		name string
		args [][]string
		want string
	}{
		{"both", [][]string{audience, account}, "configure ServiceAccount token review: the Kubernetes API server is unknown"},
		{"audience only", [][]string{audience}, "requires at least one allowed ServiceAccount"},
		{"account only", [][]string{account}, "requires at least one audience"},
		{"with bearer tokens", [][]string{audience, account, {"--bearer-token-dir", bearerTokenDir(t)}}, "set only one"},
		{"malformed account", [][]string{audience, {"--sa-token-allowed-service-account", "orka"}},
			`allowed ServiceAccount "orka" is not of the form`},
	} {
		t.Run(c.name, func(t *testing.T) {
			args := slices.Concat(append([][]string{base}, c.args...)...)
			// A configuration adapterkit accepted would serve until the
			// context ends, and then return nil.
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			err := run(ctx, args, io.Discard, slog.New(slog.DiscardHandler))
			require.ErrorContains(t, err, c.want)
		})
	}
}

// serveArgs returns the arguments that serve an incomplete build from a new
// schema of the test database over TLS, without client authentication or a
// probe address.
func serveArgs(t *testing.T) []string {
	t.Helper()
	dsn := pgtest.DSN(t)
	config, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	dir := t.TempDir()
	password := filepath.Join(dir, "password")
	require.NoError(t, os.WriteFile(password, []byte(config.Password), 0o600))
	certFile, keyFile := writeServingCertificate(t, dir)
	return []string{
		"--database-url", dsn, "--schema", pgtest.NewSchema(t, dsn), "--auth", "password",
		"--password-file", password, "--password-host", config.Host, "--durability", "local-buffered",
		"--allow-incomplete", "--address", freeAddress(t), "--tls-cert-file", certFile, "--tls-key-file", keyFile,
	}
}

// bearerTokenDir returns a directory holding one client bearer token.
func bearerTokenDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("client-token\n"), 0o600))
	return dir
}

// readyStatus returns the status /readyz answers, or 0 when it cannot be
// reached.
func readyStatus(client *http.Client, url string) int {
	response, err := client.Get(url)
	if err != nil {
		return 0
	}
	_ = response.Body.Close()
	return response.StatusCode
}

// freeAddress returns a loopback address with a port nothing listens on.
func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

// writeServingCertificate writes a self-signed serving certificate for
// 127.0.0.1 and its key to dir.
func writeServingCertificate(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "orka-storage-postgres test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certFile, keyFile
}

// lockedBuffer is a log destination the adapter writes while the test reads.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Under Entra sign-in, a password from the connection string's environment
// is refused, not dropped, on the migration connection and on the pools,
// before any token is requested or connection made.
func TestEntraSignInRefusesAPassword(t *testing.T) {
	noTokens(t)
	t.Setenv("PGPASSWORD", "placeholder")
	dsn := "postgres://adapter@127.0.0.1:1/orka?sslmode=verify-full"
	logger := slog.New(slog.DiscardHandler)
	err := run(t.Context(), []string{"migrate", "--database-url", dsn}, io.Discard, logger)
	require.ErrorContains(t, err, "takes no password")
	err = run(t.Context(), []string{"--database-url", dsn, "--migrate", "off", "--allow-incomplete"}, io.Discard, logger)
	require.ErrorContains(t, err, "takes no password")
}
