// Package orders is the HTTP service that takes orders. It asks stock to
// reserve the items, saves the order, and publishes an order.placed event.
package orders

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	stockv1 "github.com/Kimbohlovette/integration-testing-go/gen/stock/v1"
	"github.com/Kimbohlovette/integration-testing-go/internal/events"
)

// Schema creates the orders table.
//
//go:embed schema.sql
var Schema string

// Publisher sends events. *events.Publisher is the real one; tests use a fake.
type Publisher interface {
	Publish(ctx context.Context, e events.Event) error
}

// Config is everything the server needs.
type Config struct {
	DB     *pgxpool.Pool
	Stock  stockv1.StockServiceClient
	Events Publisher
	// StockTimeout is how long to wait for stock before giving up.
	// The default is 2 seconds.
	StockTimeout time.Duration
	Log          *slog.Logger
}

// Server handles the orders API.
type Server struct {
	cfg Config
}

// NewServer returns a server. main() and the tests both call it.
func NewServer(cfg Config) *Server {
	if cfg.StockTimeout == 0 {
		cfg.StockTimeout = 2 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	return &Server{cfg: cfg}
}

// Handler returns the HTTP routes.
//
// POST /orders and GET /orders/{id} come from customers through the gateway,
// which sets X-User-Id. POST /internal/orders/{id}/paid is called by the
// payments service; the gateway never lets it in from outside.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", s.placeOrder)
	mux.HandleFunc("GET /orders/{id}", s.getOrder)
	mux.HandleFunc("POST /internal/orders/{id}/paid", s.markPaid)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

// Order is what the API returns.
type Order struct {
	ID        string    `json:"id"`
	UserID    string    `json:"user_id"`
	Item      string    `json:"item"`
	Quantity  int       `json:"quantity"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// maxQuantity is the most of one item a customer can order at once.
const maxQuantity = 1000

func (s *Server) placeOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	userID := r.Header.Get("X-User-Id")
	if userID == "" {
		writeError(w, http.StatusUnauthorized, "missing user")
		return
	}
	var req struct {
		Item     string `json:"item"`
		Quantity int    `json:"quantity"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, `send JSON like {"item": "apple", "quantity": 1}`)
		return
	}
	// The upper limit also keeps the number inside stock's int32 field.
	if req.Item == "" || req.Quantity < 1 || req.Quantity > maxQuantity {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("send an item and a quantity from 1 to %d", maxQuantity))
		return
	}

	// The same request sent again (a double click, or a client retrying)
	// gets the same ID, so it finds the order it already made.
	id := orderID(userID, r.Header.Get("Idempotency-Key"))
	existing, err := s.find(ctx, id)
	if err == nil {
		writeJSON(w, http.StatusOK, existing)
		return
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		s.fail(w, "find order", err)
		return
	}

	// Never call another service without a deadline: if stock hangs, we
	// would hang with it.
	stockCtx, cancel := context.WithTimeout(ctx, s.cfg.StockTimeout)
	defer cancel()
	_, err = s.cfg.Stock.Reserve(stockCtx, &stockv1.ReserveRequest{
		OrderId:  id,
		Item:     req.Item,
		Quantity: int32(req.Quantity),
	})
	if err != nil {
		code, msg := stockErrorToHTTP(err)
		s.cfg.Log.Info("stock said no", "order", id, "code", status.Code(err).String())
		writeError(w, code, msg)
		return
	}

	o := Order{
		ID:        id,
		UserID:    userID,
		Item:      req.Item,
		Quantity:  req.Quantity,
		Status:    "unpaid",
		CreatedAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	_, err = s.cfg.DB.Exec(ctx, `
		INSERT INTO orders (id, user_id, item, quantity, status, created_at)
		VALUES ($1, $2, $3, $4, 'unpaid', $5)
		ON CONFLICT (id) DO NOTHING`,
		o.ID, o.UserID, o.Item, o.Quantity, o.CreatedAt)
	if err != nil {
		s.fail(w, "save order", err)
		return
	}

	e := events.New(events.OrderPlaced, o.ID, o.CreatedAt)
	e.Email = userID + "@example.com" // this demo shop has no user service
	e.Item, e.Quantity = o.Item, o.Quantity
	if err := s.cfg.Events.Publish(ctx, e); err != nil {
		// The order is saved; only the receipt email is at risk. A real
		// system would save the event in the same transaction as the order
		// (an "outbox" table) and publish it from there.
		s.cfg.Log.Error("publish order.placed", "order", o.ID, "err", err)
	}
	writeJSON(w, http.StatusCreated, o)
}

// stockErrorToHTTP decides what to tell the customer when stock says no.
// gRPC status codes are part of stock's API, so we look at them one by one.
func stockErrorToHTTP(err error) (int, string) {
	switch status.Code(err) {
	case codes.NotFound:
		return http.StatusNotFound, "unknown item"
	case codes.InvalidArgument:
		return http.StatusBadRequest, "invalid order"
	case codes.FailedPrecondition:
		return http.StatusConflict, "out of stock"
	case codes.Unavailable, codes.DeadlineExceeded:
		return http.StatusServiceUnavailable, "stock is not answering, please try again"
	default:
		return http.StatusInternalServerError, "something went wrong"
	}
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	o, err := s.find(r.Context(), r.PathValue("id"))
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && o.UserID != r.Header.Get("X-User-Id")) {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	if err != nil {
		s.fail(w, "find order", err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

// markPaid is called by the payments service. Calling it twice is fine.
func (s *Server) markPaid(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	_, err := s.cfg.DB.Exec(ctx, `
		UPDATE orders SET status = 'paid', paid_at = now()
		WHERE id = $1 AND status = 'unpaid'`, id)
	if err != nil {
		s.fail(w, "mark paid", err)
		return
	}
	o, err := s.find(ctx, id)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeError(w, http.StatusNotFound, "order not found")
	case err != nil:
		s.fail(w, "find order", err)
	case o.Status == "cancelled":
		writeError(w, http.StatusConflict, "order was cancelled")
	default:
		writeJSON(w, http.StatusOK, o)
	}
}

func (s *Server) find(ctx context.Context, id string) (Order, error) {
	var o Order
	err := s.cfg.DB.QueryRow(ctx, `
		SELECT id, user_id, item, quantity, status, created_at
		FROM orders WHERE id = $1`, id).
		Scan(&o.ID, &o.UserID, &o.Item, &o.Quantity, &o.Status, &o.CreatedAt)
	o.CreatedAt = o.CreatedAt.UTC()
	return o, err
}

func (s *Server) fail(w http.ResponseWriter, what string, err error) {
	s.cfg.Log.Error(what, "err", err)
	writeError(w, http.StatusInternalServerError, "something went wrong")
}

// orderID returns a random ID. When the client sent an Idempotency-Key, the
// ID comes from the user and the key instead, so a repeated request maps to
// the same order.
func orderID(userID, key string) string {
	if key == "" {
		return events.NewID("ord_")
	}
	sum := sha256.Sum256([]byte(userID + "\x00" + key))
	return "ord_" + hex.EncodeToString(sum[:8])
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
