// Command orders runs the orders HTTP service.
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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	stockv1 "github.com/Kimbohlovette/integration-testing-go/gen/stock/v1"
	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/envvar"
	"github.com/Kimbohlovette/integration-testing-go/internal/events"
	"github.com/Kimbohlovette/integration-testing-go/internal/orders"
	"github.com/Kimbohlovette/integration-testing-go/internal/stock"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "orders")
	if err := run(log); err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, envvar.Must("DATABASE_URL"), orders.Schema)
	if err != nil {
		return err
	}
	defer pool.Close()

	conn, err := grpc.NewClient(envvar.Must("STOCK_ADDR"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(stock.Token(envvar.Must("STOCK_TOKEN"))),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	rabbit, err := events.Dial(ctx, envvar.Must("AMQP_URL"))
	if err != nil {
		return err
	}
	defer rabbit.Close()
	publisher, err := events.NewPublisher(rabbit, events.DefaultExchange)
	if err != nil {
		return err
	}

	srv := orders.NewServer(orders.Config{
		DB:     pool,
		Stock:  stockv1.NewStockServiceClient(conn),
		Events: publisher,
		Log:    log,
	})
	httpSrv := &http.Server{
		Addr:              envvar.Or("LISTEN_ADDR", ":8081"),
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		_ = httpSrv.Shutdown(context.Background())
	}()
	log.Info("listening", "addr", httpSrv.Addr)
	if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
