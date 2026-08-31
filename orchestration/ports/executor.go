package ports

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type DBExecutor interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}
