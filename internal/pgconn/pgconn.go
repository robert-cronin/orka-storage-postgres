// Package pgconn configures the adapter's connections to PostgreSQL: the
// dataset schema, the session settings every transaction relies on, pool
// lifetimes, and authentication with Microsoft Entra ID tokens.
package pgconn

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// Auth selects how the adapter signs in to PostgreSQL.
type Auth string

const (
	// AuthEntra signs in with a Microsoft Entra ID access token as the
	// password of each new connection.
	AuthEntra Auth = "entra"
	// AuthPassword signs in with the password in the connection
	// configuration. It is for local and CI databases only.
	AuthPassword Auth = "password"
)

// EntraScope is the token scope of Azure Database for PostgreSQL.
const EntraScope = "https://ossrdbms-aad.database.windows.net/.default"

// azureHostSuffix is the host name suffix of Azure Database for PostgreSQL
// flexible servers.
const azureHostSuffix = ".postgres.database.azure.com"

// Pool lifetimes. A connection lives at most MaxConnLifetime plus jitter, so
// connections renew their Entra tokens and follow DNS after a failover.
const (
	MaxConnLifetime       = 45 * time.Minute
	MaxConnLifetimeJitter = 5 * time.Minute
	MaxConnIdleTime       = 5 * time.Minute
	HealthCheckPeriod     = 30 * time.Second
	// PingIdleAfter is how long a connection must have sat idle for the pool
	// to ping it before handing it out. pgxpool's own default is one second,
	// which costs a call that arrives every few seconds a round trip before
	// its transaction. A connection used more recently than this is handed
	// out as it is: if the server dropped it meanwhile, as in a failover,
	// the call that gets it fails as unavailable, once, and the pool
	// replaces the connection.
	PingIdleAfter = 30 * time.Second
)

// Options configures connections to one dataset.
type Options struct {
	// Schema is the dataset's schema.
	Schema string
	// ApplicationName identifies the adapter in pg_stat_activity.
	ApplicationName string
	// Auth selects how connections sign in.
	Auth Auth
	// Tokens provides Entra tokens when Auth is AuthEntra.
	Tokens *TokenSource
	// MaxConns bounds the pool. Zero keeps pgxpool's default.
	MaxConns int32
	// MinConns is how many connections the pool opens at once and keeps,
	// idle or not, so that a call after a quiet spell does not wait for a
	// new connection and its sign-in. It is capped at the pool's size. Zero
	// keeps none.
	MinConns int32
	// PasswordHosts are the hosts besides loopback addresses and Unix
	// sockets that AuthPassword may reach, such as a CI database's service
	// name.
	PasswordHosts []string
}

// Configure sets up config, parsed from the operator's connection string,
// for one dataset: its schema and session settings, pool lifetimes and
// authentication.
func Configure(config *pgxpool.Config, options Options) error {
	if options.Schema == "" {
		return errors.New("a dataset schema is required")
	}
	if err := configureAuth(config.ConnConfig, options); err != nil {
		return err
	}
	if options.Auth == AuthEntra {
		tokens := options.Tokens
		config.BeforeConnect = func(ctx context.Context, connConfig *pgx.ConnConfig) error {
			token, err := tokens.Token(ctx)
			if err != nil {
				return err
			}
			connConfig.Password = token
			return nil
		}
	}
	if err := pgstore.ConfigureSession(config.ConnConfig, options.Schema); err != nil {
		return err
	}
	if options.ApplicationName != "" {
		config.ConnConfig.RuntimeParams["application_name"] = options.ApplicationName
	}
	config.MaxConnLifetime = MaxConnLifetime
	config.MaxConnLifetimeJitter = MaxConnLifetimeJitter
	config.MaxConnIdleTime = MaxConnIdleTime
	config.HealthCheckPeriod = HealthCheckPeriod
	if options.MaxConns > 0 {
		config.MaxConns = options.MaxConns
	}
	config.MinConns = max(0, min(options.MinConns, config.MaxConns))
	config.ShouldPing = shouldPing
	return nil
}

// shouldPing reports whether the pool pings a connection before it hands it
// out: only one that sat idle longer than PingIdleAfter.
func shouldPing(_ context.Context, params pgxpool.ShouldPingParams) bool {
	return params.IdleDuration > PingIdleAfter
}

// ConfigureConn sets up a single connection, such as the migration
// session, for authentication. The schema is chosen by the migration.
func ConfigureConn(ctx context.Context, config *pgx.ConnConfig, options Options) error {
	if err := configureAuth(config, options); err != nil {
		return err
	}
	if options.ApplicationName != "" {
		config.RuntimeParams["application_name"] = options.ApplicationName
	}
	if options.Auth == AuthEntra {
		token, err := options.Tokens.Token(ctx)
		if err != nil {
			return err
		}
		config.Password = token
	}
	return nil
}

func configureAuth(config *pgx.ConnConfig, options Options) error {
	switch options.Auth {
	case AuthEntra:
		if options.Tokens == nil {
			return errors.New("entra authentication needs a token source")
		}
		if config.Password != "" {
			return errors.New("entra authentication takes no password; remove it from the connection string")
		}
		if host, ok := unverifiedHost(config); ok {
			return fmt.Errorf("entra authentication sends an access token as the password, so it needs sslmode=verify-full; "+
				"%s could be reached without a verified certificate", host)
		}
	case AuthPassword:
		if host := azureHost(config); host != "" {
			return fmt.Errorf("password authentication to %s is refused: an Azure Database for PostgreSQL server is reached with Entra ID", host)
		}
		if host, ok := unnamedHost(config, options.PasswordHosts); ok {
			return fmt.Errorf("password authentication to %s is refused: it reaches only loopback addresses, Unix sockets "+
				"and hosts named with --password-host", host)
		}
	default:
		return fmt.Errorf("unknown authentication %q; use %s or %s", options.Auth, AuthEntra, AuthPassword)
	}
	return nil
}

// unverifiedHost returns a host config may reach without TLS, or over TLS
// without verifying the server's certificate and host name. pgx sets
// InsecureSkipVerify for every sslmode but verify-full, and adds a fallback
// without TLS for allow and prefer.
func unverifiedHost(config *pgx.ConnConfig) (string, bool) {
	if config.TLSConfig == nil || config.TLSConfig.InsecureSkipVerify {
		return config.Host, true
	}
	for _, fallback := range config.Fallbacks {
		if fallback.TLSConfig == nil || fallback.TLSConfig.InsecureSkipVerify {
			return fallback.Host, true
		}
	}
	return "", false
}

// unnamedHost returns a host config may reach that is neither a loopback
// address, a Unix socket nor one of named. Names compare without case or a
// trailing dot.
func unnamedHost(config *pgx.ConnConfig, named []string) (string, bool) {
	allowed := make(map[string]bool, len(named))
	for _, name := range named {
		allowed[normalizeHost(name)] = true
	}
	for _, host := range configHosts(config) {
		if isLocalHost(host) || allowed[normalizeHost(host)] {
			continue
		}
		return host, true
	}
	return "", false
}

// isLocalHost reports whether host is a Unix socket directory or a loopback
// address.
func isLocalHost(host string) bool {
	if strings.HasPrefix(host, "/") || normalizeHost(host) == "localhost" {
		return true
	}
	address, err := netip.ParseAddr(host)
	return err == nil && address.IsLoopback()
}

func normalizeHost(host string) string {
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

// configHosts returns every host config may try.
func configHosts(config *pgx.ConnConfig) []string {
	hosts := make([]string, 0, 1+len(config.Fallbacks))
	hosts = append(hosts, config.Host)
	for _, fallback := range config.Fallbacks {
		hosts = append(hosts, fallback.Host)
	}
	return hosts
}

// azureHost returns the first Azure Database for PostgreSQL host config
// reaches, or "".
func azureHost(config *pgx.ConnConfig) string {
	for _, host := range configHosts(config) {
		if strings.HasSuffix(normalizeHost(host), azureHostSuffix) {
			return host
		}
	}
	return ""
}

// TokenSource caches an Entra access token and fetches a new one shortly
// before it expires.
type TokenSource struct {
	credential azcore.TokenCredential
	scope      string
	// refreshBefore is how long before expiry a token is replaced.
	refreshBefore time.Duration
	now           func() time.Time

	mu    sync.Mutex
	token azcore.AccessToken
}

// DefaultTokenRefresh is how long before expiry a token is replaced.
const DefaultTokenRefresh = 5 * time.Minute

// NewTokenSource returns a token source for scope.
func NewTokenSource(credential azcore.TokenCredential, scope string) *TokenSource {
	return &TokenSource{credential: credential, scope: scope, refreshBefore: DefaultTokenRefresh, now: time.Now}
}

// Token returns a token that stays valid for at least the refresh margin.
func (s *TokenSource) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token.Token != "" && s.now().Add(s.refreshBefore).Before(s.token.ExpiresOn) {
		return s.token.Token, nil
	}
	token, err := s.credential.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{s.scope}})
	if err != nil {
		return "", fmt.Errorf("get an Entra ID token for PostgreSQL: %w", err)
	}
	s.token = token
	return token.Token, nil
}
