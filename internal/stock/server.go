// Package stock is the gRPC service that counts what the shop has in stock.
package stock

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	stockv1 "github.com/Kimbohlovette/integration-testing-go/gen/stock/v1"
)

// Schema creates the stock tables.
//
//go:embed schema.sql
var Schema string

// NewServer builds the gRPC server with all its interceptors. main() and the
// tests both call it, so the tests run exactly what production runs.
func NewServer(db *pgxpool.Pool, token string, log *slog.Logger) *grpc.Server {
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(
		recoverPanics(log),
		logCalls(log),
		requireToken(token),
	))
	stockv1.RegisterStockServiceServer(srv, &service{db: db})
	reflection.Register(srv) // lets you explore the service with grpcurl
	return srv
}

// SeedDemo adds a few items when they're missing, so the shop has something
// to sell when you run it with docker compose.
func SeedDemo(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, `
		INSERT INTO stock (item, available, description) VALUES
			('apple', 100, 'Red apples'),
			('banana', 100, 'Sweet bananas'),
			('plantain', 100, 'Ripe plantains'),
			('cocoa', 100, 'Cocoa beans, 1 kg bag')
		ON CONFLICT (item) DO NOTHING`)
	return err
}

type service struct {
	stockv1.UnimplementedStockServiceServer
	db *pgxpool.Pool
}

func (s *service) GetStock(ctx context.Context, req *stockv1.GetStockRequest) (*stockv1.GetStockResponse, error) {
	if req.GetItem() == "" {
		return nil, status.Error(codes.InvalidArgument, "item is required")
	}
	var available int32
	err := s.db.QueryRow(ctx, `SELECT available FROM stock WHERE item = $1`, req.GetItem()).Scan(&available)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Errorf(codes.NotFound, "unknown item %q", req.GetItem())
	}
	if err != nil {
		return nil, dbError(ctx, err)
	}
	return &stockv1.GetStockResponse{Item: req.GetItem(), Available: available}, nil
}

func (s *service) Reserve(ctx context.Context, req *stockv1.ReserveRequest) (*stockv1.ReserveResponse, error) {
	switch {
	case req.GetOrderId() == "":
		return nil, status.Error(codes.InvalidArgument, "order_id is required")
	case req.GetItem() == "":
		return nil, status.Error(codes.InvalidArgument, "item is required")
	case req.GetQuantity() < 1:
		return nil, status.Error(codes.InvalidArgument, "quantity must be at least 1")
	}

	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, dbError(ctx, err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck // nothing to do if rollback fails

	// Already reserved for this order? Then this is a retry: change nothing.
	var done bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM reservations WHERE order_id = $1)`, req.GetOrderId()).Scan(&done)
	if err != nil {
		return nil, dbError(ctx, err)
	}
	if done {
		return s.remaining(ctx, req.GetItem())
	}

	// This waits if another transaction holds the row. If the caller gives
	// up while we wait, ctx is cancelled and pgx cancels the query, so we
	// stop working instead of reserving for someone who's gone.
	var remaining int32
	err = tx.QueryRow(ctx, `
		UPDATE stock SET available = available - $2
		WHERE item = $1 AND available >= $2
		RETURNING available`, req.GetItem(), req.GetQuantity()).Scan(&remaining)
	if errors.Is(err, pgx.ErrNoRows) {
		resp, err := s.remaining(ctx, req.GetItem())
		if err != nil {
			return nil, err // unknown item
		}
		return nil, status.Errorf(codes.FailedPrecondition, "only %d %s left", resp.GetRemaining(), req.GetItem())
	}
	if err != nil {
		return nil, dbError(ctx, err)
	}

	_, err = tx.Exec(ctx, `INSERT INTO reservations (order_id, item, quantity) VALUES ($1, $2, $3)`,
		req.GetOrderId(), req.GetItem(), req.GetQuantity())
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		// The same order was reserved at the same moment by another call.
		// Our transaction rolls back, so the count is only taken once.
		return s.remaining(ctx, req.GetItem())
	}
	if err != nil {
		return nil, dbError(ctx, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, dbError(ctx, err)
	}
	return &stockv1.ReserveResponse{Remaining: remaining}, nil
}

func (s *service) ListStock(ctx context.Context, _ *stockv1.ListStockRequest) (*stockv1.ListStockResponse, error) {
	rows, err := s.db.Query(ctx, `SELECT item, available, description FROM stock ORDER BY item`)
	if err != nil {
		return nil, dbError(ctx, err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*stockv1.Item, error) {
		it := &stockv1.Item{}
		err := row.Scan(&it.Item, &it.Available, &it.Description)
		return it, err
	})
	if err != nil {
		return nil, dbError(ctx, err)
	}
	return &stockv1.ListStockResponse{Items: items}, nil
}

// remaining returns how many of an item are left, or NotFound.
func (s *service) remaining(ctx context.Context, item string) (*stockv1.ReserveResponse, error) {
	var available int32
	err := s.db.QueryRow(ctx, `SELECT available FROM stock WHERE item = $1`, item).Scan(&available)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Errorf(codes.NotFound, "unknown item %q", item)
	}
	if err != nil {
		return nil, dbError(ctx, err)
	}
	return &stockv1.ReserveResponse{Remaining: available}, nil
}

// dbError turns a database error into a gRPC status code, because callers
// decide what to do from the code:
//   - the caller gave up or ran out of time: say so;
//   - we couldn't reach Postgres, or it is shutting down: that may pass, so
//     the caller can try again later (Unavailable);
//   - Postgres answered with any other error: that's a bug on our side
//     (Internal), and retrying won't help.
func dbError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && !connectionProblem(pgErr) {
		return status.Errorf(codes.Internal, "database error: %s", pgErr.Message)
	}
	return status.Errorf(codes.Unavailable, "database unavailable: %v", err)
}

// connectionProblem reports errors Postgres sends when it is going away or
// can't take the connection: FATAL errors, class 08 (connection exception),
// 57P0x (shutting down) and 53300 (too many connections).
func connectionProblem(e *pgconn.PgError) bool {
	return e.Severity == "FATAL" ||
		strings.HasPrefix(e.Code, "08") ||
		strings.HasPrefix(e.Code, "57P") ||
		e.Code == "53300"
}
