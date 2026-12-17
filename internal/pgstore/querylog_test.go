package pgstore_test

import (
	"context"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// queryLog records each statement a pool runs without error and the row
// count its command tag reports: for a query, the rows the server sent.
type queryLog struct {
	mu      sync.Mutex
	entries []loggedQuery
}

type loggedQuery struct {
	sql  string
	rows int64
}

type loggedSQLKey struct{}

// trace sets log as a pool's tracer.
func (l *queryLog) trace(config *pgxpool.Config) { config.ConnConfig.Tracer = l }

func (l *queryLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, loggedSQLKey{}, data.SQL)
}

func (l *queryLog) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err != nil {
		return
	}
	sql, _ := ctx.Value(loggedSQLKey{}).(string)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, loggedQuery{sql: sql, rows: data.CommandTag.RowsAffected()})
}

// A transaction's first statements go out as a batch, with its BEGIN.

func (l *queryLog) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (l *queryLog) TraceBatchQuery(_ context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	if data.Err != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, loggedQuery{sql: data.SQL, rows: data.CommandTag.RowsAffected()})
}

func (l *queryLog) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// take returns the row counts of the statements logged since the last call
// whose text contains fragment, and clears the log.
func (l *queryLog) take(fragment string) []int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var rows []int64
	for _, entry := range l.entries {
		if strings.Contains(entry.sql, fragment) {
			rows = append(rows, entry.rows)
		}
	}
	l.entries = nil
	return rows
}
