// Command payments runs the webhook handler and the worker that applies
// payment events.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/envvar"
	"github.com/Kimbohlovette/integration-testing-go/internal/payments"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "payments")
	if err := run(log); err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, envvar.Must("DATABASE_URL"), payments.Schema)
	if err != nil {
		return err
	}
	defer pool.Close()

	worker := &payments.Worker{
		DB:     pool,
		Orders: payments.OrdersClient{BaseURL: envvar.Must("ORDERS_URL")},
		Log:    log,
	}
	go worker.Run(ctx)

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/provider", &payments.Handler{DB: pool, Secret: envvar.Must("WEBHOOK_SECRET"), Log: log})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := &http.Server{
		Addr:              envvar.Or("LISTEN_ADDR", ":8083"),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	log.Info("listening", "addr", srv.Addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
