package pgstore

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// ReadForTest runs fn as the Store runs a read method's function.
func ReadForTest(ctx context.Context, s *Store, fn func(context.Context, pgx.Tx) error) error {
	return s.read(ctx, "GetResult", fn)
}
