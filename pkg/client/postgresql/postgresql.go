package postgresql

import (
	"context"
	"fmt"
	"realtime-onchain/internal/configs"
	"realtime-onchain/pkg/logging"
	"realtime-onchain/pkg/utilits"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Client interface {
	Exec(ctx context.Context, sql string, arguments ...interface{}) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...interface{}) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...interface{}) pgx.Row
	Begin(ctx context.Context) (pgx.Tx, error)
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
	CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, r pgx.CopyFromSource) (int64, error)
}

func NewClient(ctx context.Context, maxAttempts int, sc configs.StorageConfig, logger *logging.Logger) (*pgxpool.Pool, error) {

	password := sc.Password

	dsn := fmt.Sprintf("postgresql://%s:%s@%s:%s/%s", sc.Username, password, sc.Host, sc.Port, sc.Database)

	var pool *pgxpool.Pool
	var err error

	err = utilits.DoWithTries(func() error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		pool, err = pgxpool.New(ctx, dsn)
		if err != nil {
			return fmt.Errorf("failed to connect to PostgreSQL: %w", err)
		}

		if err := pool.Ping(ctx); err != nil {
			return fmt.Errorf("failed to ping PostgreSQL: %w", err)
		}

		return nil
	}, maxAttempts, 5*time.Second)

	if err != nil {
		return nil, fmt.Errorf("all connection attempts failed: %w", err)
	}

	return pool, nil
}
