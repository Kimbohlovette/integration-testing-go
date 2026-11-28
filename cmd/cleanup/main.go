// Command cleanup cancels orders that are still unpaid after 24 hours.
//
// With -once it runs one time and exits, for a Kubernetes CronJob (see
// deploy/cleanup-cronjob.yaml). Without it, it stays up and runs every day
// at -at in time zone -tz, which is how docker compose runs it.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Kimbohlovette/integration-testing-go/internal/cleanup"
	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/envvar"
	"github.com/Kimbohlovette/integration-testing-go/internal/events"
	"github.com/Kimbohlovette/integration-testing-go/internal/orders"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "cleanup")
	if err := run(log); err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	once := flag.Bool("once", false, "run one time and exit")
	at := flag.String("at", envvar.Or("CLEANUP_AT", "02:00"), "time of day to run, HH:MM")
	tz := flag.String("tz", envvar.Or("CLEANUP_TZ", "Africa/Douala"), "time zone for -at")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, envvar.Must("DATABASE_URL"), orders.Schema)
	if err != nil {
		return err
	}
	defer pool.Close()

	rabbit, err := events.Dial(ctx, envvar.Must("AMQP_URL"))
	if err != nil {
		return err
	}
	defer rabbit.Close()
	publisher, err := events.NewPublisher(rabbit, events.DefaultExchange)
	if err != nil {
		return err
	}

	job := &cleanup.Job{DB: pool, Events: publisher, Log: log}
	if *once {
		res, err := job.Run(ctx, time.Now())
		log.Info("done", "cancelled", res.Cancelled, "skipped", res.Skipped)
		return err
	}

	clock, err := cleanup.ParseClock(*at)
	if err != nil {
		return err
	}
	loc, err := time.LoadLocation(*tz)
	if err != nil {
		return err
	}
	for {
		next := cleanup.NextRun(time.Now(), clock, loc)
		log.Info("next run", "at", next.Format(time.RFC3339))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Until(next)):
		}
		res, err := job.Run(ctx, time.Now())
		if err != nil {
			log.Error("run failed", "err", err)
			continue
		}
		log.Info("done", "cancelled", res.Cancelled, "skipped", res.Skipped)
	}
}
