// Command notifications runs the consumer that sends receipt emails.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/envvar"
	"github.com/Kimbohlovette/integration-testing-go/internal/events"
	"github.com/Kimbohlovette/integration-testing-go/internal/notifications"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "notifications")
	if err := run(log); err != nil {
		// Exiting is on purpose: the message we failed on was not
		// acknowledged, so RabbitMQ gives it to us again after the restart.
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, envvar.Must("DATABASE_URL"), notifications.Schema)
	if err != nil {
		return err
	}
	defer pool.Close()

	rabbit, err := events.Dial(ctx, envvar.Must("AMQP_URL"))
	if err != nil {
		return err
	}
	defer rabbit.Close()

	topology := notifications.DefaultTopology()

	// Create our queue before we say we're ready. RabbitMQ drops messages
	// that no queue is bound to, so an order placed before this would never
	// get a receipt.
	ch, err := rabbit.Channel()
	if err != nil {
		return err
	}
	if err := topology.Declare(ch); err != nil {
		return err
	}
	_ = ch.Close()
	go serveHealth(envvar.Or("HEALTH_ADDR", ":8082"), log)

	c := &notifications.Consumer{
		Conn:     rabbit,
		DB:       pool,
		Mailer:   notifications.SMTPMailer{Addr: envvar.Must("SMTP_ADDR"), From: "shop@example.com"},
		Topology: topology,
		Log:      log,
	}
	log.Info("waiting for messages")
	return c.Run(ctx)
}

// serveHealth answers GET /healthz with 200. docker compose waits for it
// before it starts anything that sends orders.
func serveHealth(addr string, log *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		log.Error("health endpoint stopped", "err", err)
	}
}
