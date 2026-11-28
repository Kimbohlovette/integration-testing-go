// Package cleanup is the nightly job that cancels orders nobody paid for.
// It's a second program of the orders service and uses the orders database.
package cleanup

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Kimbohlovette/integration-testing-go/internal/events"
)

// lockID is the Postgres advisory lock that lets only one copy of the job
// run at a time.
const lockID = 815_001

// Publisher sends events. *events.Publisher is the real one; tests use a fake.
type Publisher interface {
	Publish(ctx context.Context, e events.Event) error
}

// Job cancels unpaid orders older than MaxAge.
type Job struct {
	DB        *pgxpool.Pool
	Events    Publisher
	MaxAge    time.Duration // default 24 hours
	BatchSize int           // default 100
	Log       *slog.Logger

	// beforeBatch lets tests pause the job, or make it crash, between batches.
	beforeBatch func(batch int) error
}

// Result says what a run did.
type Result struct {
	Cancelled int
	Skipped   bool // another copy of the job was already running
}

// Run cancels every unpaid order created before now - MaxAge. The time is a
// parameter, so tests pick it instead of waiting for 2 a.m.
//
// It is safe to run twice, and safe to run two copies at once: the advisory
// lock lets only one of them work. Orders are cancelled in small batches,
// each committed on its own, so a crash halfway leaves no half-done orders
// and the next run picks up the rest.
func (j *Job) Run(ctx context.Context, now time.Time) (Result, error) {
	conn, err := j.DB.Acquire(ctx)
	if err != nil {
		return Result{}, err
	}
	defer conn.Release()

	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockID).Scan(&locked); err != nil {
		return Result{}, err
	}
	if !locked {
		j.log().Info("another copy of the job is running, skipping")
		return Result{Skipped: true}, nil
	}
	defer conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, lockID) //nolint:errcheck // the lock also ends with the connection

	maxAge, size := j.MaxAge, j.BatchSize
	if maxAge == 0 {
		maxAge = 24 * time.Hour
	}
	if size == 0 {
		size = 100
	}
	cutoff := now.Add(-maxAge)

	var res Result
	for batch := 1; ; batch++ {
		if j.beforeBatch != nil {
			if err := j.beforeBatch(batch); err != nil {
				return res, err
			}
		}
		rows, err := conn.Query(ctx, `
			UPDATE orders SET status = 'cancelled', cancelled_at = $2
			WHERE id IN (
				SELECT id FROM orders
				WHERE status = 'unpaid' AND created_at <= $1
				ORDER BY created_at
				LIMIT $3
				FOR UPDATE SKIP LOCKED)
			RETURNING id`, cutoff, now, size)
		if err != nil {
			return res, err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return res, err
		}
		for _, id := range ids {
			if err := j.Events.Publish(ctx, events.New(events.OrderCancelled, id, now)); err != nil {
				j.log().Error("publish order.cancelled", "order", id, "err", err)
			}
		}
		res.Cancelled += len(ids)
		if len(ids) < size {
			return res, nil
		}
	}
}

func (j *Job) log() *slog.Logger {
	if j.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return j.Log
}
