package payments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Orders is what the worker needs from the orders service.
type Orders interface {
	MarkPaid(ctx context.Context, orderID string) error
}

// ErrOrderCancelled means the order was cancelled before the money came in.
var ErrOrderCancelled = errors.New("order was cancelled")

// OrdersClient calls the orders service over HTTP.
type OrdersClient struct {
	BaseURL string
	HTTP    *http.Client
}

// MarkPaid tells orders that an order is paid.
func (c OrdersClient) MarkPaid(ctx context.Context, orderID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.BaseURL+"/internal/orders/"+url.PathEscape(orderID)+"/paid", nil)
	if err != nil {
		return err
	}
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusConflict:
		return ErrOrderCancelled
	default:
		return fmt.Errorf("orders answered %s", resp.Status)
	}
}

// Worker applies saved webhook events, oldest first.
type Worker struct {
	DB     *pgxpool.Pool
	Orders Orders
	Every  time.Duration // how often to look for new events; default 500ms
	Log    *slog.Logger
}

// Run applies events until ctx is cancelled. When something fails (orders
// is down, say), the event stays unprocessed and is tried again later.
func (w *Worker) Run(ctx context.Context) {
	every := w.Every
	if every == 0 {
		every = 500 * time.Millisecond
	}
	for {
		n, err := w.ProcessNext(ctx)
		if err != nil && ctx.Err() == nil {
			w.log().Error("apply webhook event", "err", err)
		}
		if n == 0 || err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(every):
			}
		}
	}
}

// ProcessNext applies the oldest event that isn't processed yet. It returns
// 0 when there's nothing to do.
func (w *Worker) ProcessNext(ctx context.Context) (int, error) {
	tx, err := w.DB.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck // nothing to do if rollback fails

	var id, eventType, orderID string
	err = tx.QueryRow(ctx, `
		SELECT id, type, order_id FROM webhook_events
		WHERE processed_at IS NULL
		ORDER BY seq
		LIMIT 1
		FOR UPDATE SKIP LOCKED`).Scan(&id, &eventType, &orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	if err := w.apply(ctx, tx, eventType, orderID); err != nil {
		return 0, fmt.Errorf("event %s: %w", id, err)
	}
	if _, err := tx.Exec(ctx, `UPDATE webhook_events SET processed_at = now() WHERE id = $1`, id); err != nil {
		return 0, err
	}
	return 1, tx.Commit(ctx)
}

// rank puts payment states in order. A state only moves forward, so an
// older event that arrives late can't undo a newer one: "refunded" stays
// refunded even if "succeeded" shows up after it.
var rank = map[string]int{"": 0, "paid": 1, "refunded": 2}

func (w *Worker) apply(ctx context.Context, tx pgx.Tx, eventType, orderID string) error {
	next := map[string]string{PaymentSucceeded: "paid", PaymentRefunded: "refunded"}[eventType]

	var current string
	err := tx.QueryRow(ctx, `SELECT status FROM payments WHERE order_id = $1 FOR UPDATE`, orderID).Scan(&current)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if rank[next] <= rank[current] {
		return nil // nothing new: a duplicate, or an older event arriving late
	}

	if next == "paid" {
		err := w.Orders.MarkPaid(ctx, orderID)
		if errors.Is(err, ErrOrderCancelled) {
			w.log().Warn("payment for a cancelled order, refund it", "order", orderID)
		} else if err != nil {
			return fmt.Errorf("tell orders: %w", err)
		}
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO payments (order_id, status, updated_at) VALUES ($1, $2, now())
		ON CONFLICT (order_id) DO UPDATE SET status = excluded.status, updated_at = now()`,
		orderID, next)
	return err
}

func (w *Worker) log() *slog.Logger {
	if w.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return w.Log
}
