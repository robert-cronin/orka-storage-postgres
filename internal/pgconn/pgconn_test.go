package pgconn

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// fakeCredential issues numbered tokens that expire after lifetime.
type fakeCredential struct {
	now      func() time.Time
	lifetime time.Duration
	issued   int
	scopes   []string
	err      error
}

func (c *fakeCredential) GetToken(_ context.Context, options policy.TokenRequestOptions) (azcore.AccessToken, error) {
	if c.err != nil {
		return azcore.AccessToken{}, c.err
	}
	c.issued++
	c.scopes = options.Scopes
	return azcore.AccessToken{Token: "token-" + string(rune('0'+c.issued)), ExpiresOn: c.now().Add(c.lifetime)}, nil
}

func TestTokenSourceRefreshesBeforeExpiry(t *testing.T) {
	now := time.Date(2026, time.November, 26, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	credential := &fakeCredential{now: clock, lifetime: time.Hour}
	tokens := NewTokenSource(credential, EntraScope)
	tokens.now = clock

	first, err := tokens.Token(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{EntraScope}, credential.scopes)
	now = now.Add(time.Hour - DefaultTokenRefresh - time.Second)
	cached, err := tokens.Token(t.Context())
	require.NoError(t, err)
	require.Equal(t, first, cached, "a token with more than the refresh margin left is reused")
	require.Equal(t, 1, credential.issued)

	now = now.Add(2 * time.Second)
	renewed, err := tokens.Token(t.Context())
	require.NoError(t, err)
	require.NotEqual(t, first, renewed, "a token within the refresh margin of expiry is replaced")
	require.Equal(t, 2, credential.issued)

	credential.err = errors.New("identity endpoint unavailable")
	now = now.Add(time.Hour)
	_, err = tokens.Token(t.Context())
	require.ErrorContains(t, err, "identity endpoint unavailable")
}

func parse(t *testing.T, dsn string) *pgxpool.Config {
	t.Helper()
	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	return config
}

// withPassword parses dsn and sets a password, as --password-file does.
func withPassword(t *testing.T, dsn string) *pgxpool.Config {
	t.Helper()
	config := parse(t, dsn)
	config.ConnConfig.Password = "placeholder"
	return config
}

func TestConfigureSetsTheSessionAndPool(t *testing.T) {
	config := withPassword(t, "postgres://adapter@localhost:5432/orka")
	require.NoError(t, Configure(config, Options{Schema: `odd"schema`, ApplicationName: "adapter", Auth: AuthPassword, MaxConns: 7}))
	params := config.ConnConfig.RuntimeParams
	require.Equal(t, `"odd""schema"`, params["search_path"])
	require.Equal(t, "serializable", params["default_transaction_isolation"])
	require.Equal(t, "on", params["synchronous_commit"])
	require.Equal(t, "adapter", params["application_name"])
	require.NotEmpty(t, params["idle_in_transaction_session_timeout"])
	require.EqualValues(t, 7, config.MaxConns)
	require.Zero(t, config.MinConns, "no connection is kept unless asked for")
	require.Equal(t, MaxConnLifetime, config.MaxConnLifetime)
	require.Nil(t, config.BeforeConnect)
}

// A pool keeps the connections it is asked to, but never more than it may
// open.
func TestConfigureKeepsMinConnsWithinThePool(t *testing.T) {
	for _, c := range []struct{ maxConns, minConns, want int32 }{
		{maxConns: 16, minConns: 4, want: 4},
		{maxConns: 2, minConns: 4, want: 2},
		{maxConns: 16, minConns: 0, want: 0},
		{maxConns: 16, minConns: -1, want: 0},
		{maxConns: 16, minConns: 16, want: 16},
	} {
		config := withPassword(t, "postgres://adapter@localhost:5432/orka")
		require.NoError(t, Configure(config, Options{Schema: "orka", Auth: AuthPassword, MaxConns: c.maxConns, MinConns: c.minConns}))
		require.Equal(t, c.want, config.MinConns, "max %d, min %d", c.maxConns, c.minConns)
	}
}

// The pool pings a connection before handing it out only when it has sat
// idle long enough that the server or the network may have dropped it, so a
// connection in steady use costs no round trip before its transaction.
func TestConfigurePingsOnlyLongIdleConnections(t *testing.T) {
	config := withPassword(t, "postgres://adapter@localhost:5432/orka")
	require.NoError(t, Configure(config, Options{Schema: "orka", Auth: AuthPassword}))
	require.NotNil(t, config.ShouldPing)
	for idle, want := range map[time.Duration]bool{
		0:                           false,
		2 * time.Second:             false,
		PingIdleAfter:               false,
		PingIdleAfter + time.Second: true,
		MaxConnIdleTime:             true,
	} {
		require.Equal(t, want, config.ShouldPing(t.Context(), pgxpool.ShouldPingParams{IdleDuration: idle}), "idle %s", idle)
	}
	require.Less(t, PingIdleAfter, MaxConnIdleTime, "a connection idle long enough to be closed is pinged first if it is used")
}

func TestPasswordAuthenticationToAzureIsRefused(t *testing.T) {
	for _, dsn := range []string{
		"postgres://adapter@server.postgres.database.azure.com:5432/orka",
		"postgres://adapter@SERVER.Postgres.Database.Azure.com.:5432/orka",
		"host=localhost,server.postgres.database.azure.com user=adapter dbname=orka",
	} {
		err := Configure(withPassword(t, dsn), Options{
			Schema: "orka", Auth: AuthPassword,
			PasswordHosts: []string{"server.postgres.database.azure.com", "SERVER.Postgres.Database.Azure.com."},
		})
		require.ErrorContains(t, err, "password authentication", dsn)
	}
}

// Password authentication fails closed: it reaches loopback addresses, Unix
// sockets and hosts the operator names, and nothing else, so a DNS alias or
// an address cannot carry a stored password to a managed server.
func TestPasswordAuthenticationReachesOnlyLocalAndNamedHosts(t *testing.T) {
	for _, dsn := range []string{
		"postgres://adapter@localhost/orka",
		"postgres://adapter@127.0.0.1:55432/orka",
		"postgres://adapter@[::1]/orka",
		"host=/var/run/postgresql user=adapter dbname=orka",
	} {
		require.NoError(t, Configure(withPassword(t, dsn), Options{Schema: "orka", Auth: AuthPassword}), dsn)
		require.NoError(t, ConfigureConn(t.Context(), withPassword(t, dsn).ConnConfig,
			Options{Schema: "orka", Auth: AuthPassword}), dsn)
	}
	for _, dsn := range []string{
		"postgres://adapter@orka-db/orka",
		"postgres://adapter@10.1.2.3/orka",
		"host=localhost,orka-db user=adapter dbname=orka",
	} {
		err := Configure(withPassword(t, dsn), Options{Schema: "orka", Auth: AuthPassword})
		require.ErrorContains(t, err, "--password-host", dsn)
		err = ConfigureConn(t.Context(), withPassword(t, dsn).ConnConfig, Options{Schema: "orka", Auth: AuthPassword})
		require.ErrorContains(t, err, "--password-host", dsn)
	}
	named := Options{Schema: "orka", Auth: AuthPassword, PasswordHosts: []string{"orka-db", "10.1.2.3"}}
	for _, dsn := range []string{
		"postgres://adapter@orka-db/orka",
		"postgres://adapter@ORKA-DB./orka",
		"postgres://adapter@10.1.2.3/orka",
		"host=localhost,orka-db user=adapter dbname=orka",
	} {
		require.NoError(t, Configure(withPassword(t, dsn), named), dsn)
	}
}

func TestEntraAuthenticationSetsTheTokenOnEachConnection(t *testing.T) {
	now := time.Now()
	credential := &fakeCredential{now: func() time.Time { return now }, lifetime: time.Hour}
	tokens := NewTokenSource(credential, EntraScope)

	err := Configure(withPassword(t, "postgres://adapter@server.postgres.database.azure.com/orka?sslmode=verify-full"),
		Options{Schema: "orka", Auth: AuthEntra, Tokens: tokens})
	require.ErrorContains(t, err, "takes no password")
	require.Error(t, Configure(parse(t, "postgres://adapter@localhost/orka"), Options{Schema: "orka", Auth: AuthEntra}))

	config := parse(t, "postgres://adapter@server.postgres.database.azure.com/orka?sslmode=verify-full")
	require.NoError(t, Configure(config, Options{Schema: "orka", Auth: AuthEntra, Tokens: tokens}))
	require.NotNil(t, config.BeforeConnect)
	connConfig := config.ConnConfig.Copy()
	require.NoError(t, config.BeforeConnect(t.Context(), connConfig))
	require.Equal(t, "token-1", connConfig.Password)
	require.Empty(t, config.ConnConfig.Password, "the token is set on each connection, not stored in the pool")

	single := parse(t, "postgres://adapter@server.postgres.database.azure.com/orka?sslmode=verify-full").ConnConfig
	require.NoError(t, ConfigureConn(t.Context(), single, Options{Schema: "orka", Auth: AuthEntra, Tokens: tokens}))
	require.Equal(t, "token-1", single.Password, "the cached token is reused")
}

// An access token is a bearer credential, so it goes only over TLS with a
// verified certificate and host name, to every host pgx may try.
func TestEntraAuthenticationNeedsVerifiedTLS(t *testing.T) {
	tokens := NewTokenSource(&fakeCredential{now: time.Now, lifetime: time.Hour}, EntraScope)
	options := Options{Schema: "orka", Auth: AuthEntra, Tokens: tokens}
	for _, dsn := range []string{
		"postgres://adapter@server.postgres.database.azure.com/orka",
		"postgres://adapter@server.postgres.database.azure.com/orka?sslmode=disable",
		"postgres://adapter@server.postgres.database.azure.com/orka?sslmode=allow",
		"postgres://adapter@server.postgres.database.azure.com/orka?sslmode=prefer",
		"postgres://adapter@server.postgres.database.azure.com/orka?sslmode=require",
		"postgres://adapter@server.postgres.database.azure.com/orka?sslmode=verify-ca",
	} {
		require.ErrorContains(t, Configure(parse(t, dsn), options), "verify-full", dsn)
		require.ErrorContains(t, ConfigureConn(t.Context(), parse(t, dsn).ConnConfig, options), "verify-full", dsn)
	}
	for _, dsn := range []string{
		"postgres://adapter@server.postgres.database.azure.com/orka?sslmode=verify-full",
		"host=a.postgres.database.azure.com,b.postgres.database.azure.com user=adapter dbname=orka sslmode=verify-full",
	} {
		require.NoError(t, Configure(parse(t, dsn), options), dsn)
		require.NoError(t, ConfigureConn(t.Context(), parse(t, dsn).ConnConfig, options), dsn)
	}
}

func TestUnknownAuthenticationIsRefused(t *testing.T) {
	require.Error(t, Configure(parse(t, "postgres://localhost/orka"), Options{Schema: "orka"}))
	require.Error(t, Configure(parse(t, "postgres://localhost/orka"), Options{Auth: AuthPassword}))
}
