package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/wire"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// describeCounter is a Store that counts its Describe calls.
type describeCounter struct {
	*pgstore.Store
	describes atomic.Int32
	// forCalls counts the Describe calls made while serving a storage call:
	// their context carries the call's metadata, and the readiness check's
	// carries none.
	forCalls atomic.Int32
}

func (s *describeCounter) Describe(ctx context.Context) (storagev1.ProviderInfo, error) {
	s.describes.Add(1)
	if _, ok := metadata.FromIncomingContext(ctx); ok {
		s.forCalls.Add(1)
	}
	return s.Store.Describe(ctx)
}

// heldArtifacts is a Store whose GetArtifact reports that it began and then
// waits to be released.
type heldArtifacts struct {
	*pgstore.Store
	began   chan struct{}
	release chan struct{}
}

func (s *heldArtifacts) GetArtifact(ctx context.Context, key storagev1.ArtifactKey) ([]byte, string, error) {
	s.began <- struct{}{}
	<-s.release
	return s.Store.GetArtifact(ctx, key)
}

// bearerToken sends token as each call's bearer token.
type bearerToken string

func (b bearerToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

func (bearerToken) RequireTransportSecurity() bool { return true }

// newStore returns a Store over a new dataset of the test database.
func newStore(t *testing.T) *pgstore.Store {
	t.Helper()
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema))
	store, err := pgstore.New(pgstore.Config{
		Main: pgtest.Pool(t, dsn, schema, 4), Control: pgtest.Pool(t, dsn, schema, 2),
	})
	require.NoError(t, err)
	return store
}

// serveStore serves store as opts configure it, on addresses and with
// credentials of the test's own, until the test ends. It returns a client
// of the served dataset, once the adapter is ready.
func serveStore(t *testing.T, opts options, store provider) *wire.Client {
	t.Helper()
	dir := t.TempDir()
	certFile, keyFile := writeServingCertificate(t, dir)
	opts.address, opts.probeAddress, opts.certFile, opts.keyFile = freeAddress(t), freeAddress(t), certFile, keyFile
	opts.bearerTokenDir = bearerTokenDir(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, opts, store, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Minute):
			t.Error("the adapter did not stop")
		}
	})
	probe := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		return readyStatus(probe, "http://"+opts.probeAddress+"/readyz") == http.StatusOK
	}, 30*time.Second, 50*time.Millisecond, "the adapter reports ready")

	certificate, err := os.ReadFile(filepath.Clean(certFile))
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(certificate))
	conn, err := wire.Dial("passthrough:///"+opts.address, wire.DialConfig{
		TransportCredentials: credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}),
		PerRPCCredentials:    bearerToken("client-token"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	info, server, err := wire.NewClient(conn, wire.ClientConfig{}).DescribeServer(t.Context())
	require.NoError(t, err)
	return wire.NewClient(conn, wire.ClientConfig{
		Dataset: info.DatasetID, ServerRevision: int(server.ProtocolRevision), Limits: info.Limits,
	})
}

// The adapter gives adapterkit a description age and a shorter readiness
// interval. The wire server admits a read that names the dataset on a
// description younger than that age, and the readiness check renews the
// description more often than it ages, so no read describes the Store
// before it runs, however long after the last.
func TestReadsNeverDescribeTheStore(t *testing.T) {
	require.Equal(t, 5*time.Second, descriptionMaxAge)
	require.LessOrEqual(t, 2*readinessInterval, descriptionMaxAge,
		"the description is renewed at least twice within its age, so one slow readiness check does not let it lapse")
	counter := &describeCounter{Store: newStore(t)}
	client := serveStore(t, options{}, counter)

	forCalls, describes := counter.forCalls.Load(), counter.describes.Load()
	for until := time.Now().Add(descriptionMaxAge + readinessInterval); time.Now().Before(until); {
		_, err := client.ListArtifacts(t.Context(), storagev1.ArtifactOwner{Namespace: "tenant-a", TaskName: "task-1"})
		require.NoError(t, err)
		time.Sleep(200 * time.Millisecond)
	}
	require.Zero(t, counter.forCalls.Load()-forCalls, "no read described the Store, past the description age too")
	require.GreaterOrEqual(t, counter.describes.Load()-describes, int32(2), "the readiness check renewed the description")
}

// The class limits of the flags reach the wire server: a call beyond its
// class's limit is refused as overloaded, not queued, and the calls of
// another class are still served.
func TestCallLimitsComeFromTheOptions(t *testing.T) {
	held := &heldArtifacts{Store: newStore(t), began: make(chan struct{}), release: make(chan struct{})}
	client := serveStore(t, options{maxBulkCalls: 1}, held)
	key := storagev1.ArtifactKey{Owner: storagev1.ArtifactOwner{Namespace: "tenant-a", TaskName: "task-1"}, Filename: "report.txt"}

	first := make(chan error, 1)
	go func() {
		_, _, err := client.GetArtifact(t.Context(), key)
		first <- err
	}()
	select {
	case <-held.began:
	case <-time.After(30 * time.Second):
		t.Fatal("the first bulk call never reached the Store")
	}
	_, _, err := client.GetArtifact(t.Context(), key)
	require.ErrorIs(t, err, storagev1.ErrUnavailable)
	require.ErrorContains(t, err, "overloaded", "the second bulk call is refused while the first holds the only slot")
	_, err = client.ListArtifacts(t.Context(), key.Owner)
	require.NoError(t, err, "an interactive call is served while bulk calls are at their limit")

	close(held.release)
	select {
	case err := <-first:
		require.ErrorIs(t, err, storagev1.ErrNotFound)
	case <-time.After(30 * time.Second):
		t.Fatal("the first bulk call never returned")
	}
}
