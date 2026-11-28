// Package db opens Postgres connections for the services.
package db

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Open connects to Postgres, waiting up to 30 seconds for it to start, and
// creates the service's tables. Every service calls it in main(), and the
// tests call it too, so tests always run against the real schema.
func Open(ctx context.Context, url, schema string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("read database url: %w", err)
	}

	deadline := time.Now().Add(30 * time.Second)
	for {
		err = pool.Ping(ctx)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			pool.Close()
			return nil, fmt.Errorf("database not reachable: %w", err)
		}
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}

	// Two programs can share a database (orders and cleanup do), so the lock
	// stops them from creating the same tables at the same moment.
	sql := "BEGIN; SELECT pg_advisory_xact_lock(4242);\n" + schema + "\nCOMMIT;"
	if _, err := pool.Exec(ctx, sql); err != nil {
		pool.Close()
		return nil, fmt.Errorf("create tables: %w", err)
	}
	return pool, nil
}
