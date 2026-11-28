// Package payments receives webhooks from the payment provider and tells the
// orders service when an order is paid.
package payments

import (
	_ "embed"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Schema creates the payments tables.
//
//go:embed schema.sql
var Schema string

// Event types we use. The provider sends others too; we ignore them.
const (
	PaymentSucceeded = "payment.succeeded"
	PaymentRefunded  = "payment.refunded"
)

// Event is what the provider sends.
type Event struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Created int64  `json:"created"`
	Data    struct {
		OrderID  string `json:"order_id"`
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
	} `json:"data"`
}

// Handler receives webhooks. It checks the signature, saves the event and
// answers right away. The Worker does the slow part later. Providers give up
// on slow endpoints (GitHub waits 10 seconds) and then send the event again.
type Handler struct {
	DB     *pgxpool.Pool
	Secret string
	Now    func() time.Time // for tests; time.Now when nil
	Log    *slog.Logger
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "cannot read body", http.StatusBadRequest)
		return
	}
	// Check the signature on the raw bytes, before parsing anything.
	if err := Verify(r.Header.Get(SignatureHeader), body, h.Secret, h.now()); err != nil {
		h.log().Warn("rejected webhook", "reason", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var e Event
	if err := json.Unmarshal(body, &e); err != nil || e.ID == "" || e.Data.OrderID == "" {
		http.Error(w, "cannot read event", http.StatusBadRequest)
		return
	}
	if e.Type != PaymentSucceeded && e.Type != PaymentRefunded {
		w.WriteHeader(http.StatusOK) // not for us; 200 so the provider doesn't resend it
		return
	}

	// If the provider sends the same event again, the primary key turns the
	// insert into a no-op and we still answer 200.
	_, err = h.DB.Exec(r.Context(), `
		INSERT INTO webhook_events (id, type, order_id, payload)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (id) DO NOTHING`,
		e.ID, e.Type, e.Data.OrderID, string(body))
	if err != nil {
		// A 500 makes the provider try again later, which is what we want.
		h.log().Error("save webhook event", "err", err)
		http.Error(w, "try again later", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h *Handler) log() *slog.Logger {
	if h.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.Log
}
