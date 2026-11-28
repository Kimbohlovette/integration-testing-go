// Command stock runs the stock gRPC service.
package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/envvar"
	"github.com/Kimbohlovette/integration-testing-go/internal/stock"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "stock")
	if err := run(log); err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, envvar.Must("DATABASE_URL"), stock.Schema)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := stock.SeedDemo(ctx, pool); err != nil {
		return err
	}

	lis, err := net.Listen("tcp", envvar.Or("LISTEN_ADDR", ":9090"))
	if err != nil {
		return err
	}
	srv := stock.NewServer(pool, envvar.Must("STOCK_TOKEN"), log)
	go func() {
		<-ctx.Done()
		srv.GracefulStop()
	}()
	log.Info("listening", "addr", lis.Addr().String())
	return srv.Serve(lis)
}
