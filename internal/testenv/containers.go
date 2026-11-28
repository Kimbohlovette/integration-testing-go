// Package testenv starts the real dependencies the integration tests need,
// using Testcontainers. Each test binary shares one Postgres and one RabbitMQ
// container. Each test gets its own database or its own queue names, so tests
// don't see each other's data.
package testenv

import (
	"context"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"
)

const (
	postgresImage = "postgres:17-alpine"
	rabbitImage   = "rabbitmq:4-alpine"
)

var (
	pgOnce sync.Once
	pgURL  string
	pgErr  error

	rabbitOnce sync.Once
	rabbitURL  string
	rabbitErr  error
)

// NewDatabase returns the URL of a new, empty database. It's dropped when the
// test ends.
func NewDatabase(t *testing.T) string {
	t.Helper()
	pgOnce.Do(func() {
		pgURL, _, pgErr = runPostgres(context.Background())
	})
	if pgErr != nil {
		t.Fatalf("start postgres: %v", pgErr)
	}

	ctx := context.Background()
	name := "test_" + RandomName()
	admin, err := pgx.Connect(ctx, pgURL)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		admin, err := pgx.Connect(ctx, pgURL)
		if err != nil {
			return
		}
		defer admin.Close(ctx)
		_, _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})

	u, err := url.Parse(pgURL)
	if err != nil {
		t.Fatalf("parse postgres url: %v", err)
	}
	u.Path = "/" + name
	return u.String()
}

// StartPostgres starts a Postgres container for this test only, so the test
// can stop it. It returns the database URL and a function that stops the
// container.
func StartPostgres(t *testing.T) (dbURL string, stop func()) {
	t.Helper()
	ctx := context.Background()
	dbURL, ctr, err := runPostgres(ctx)
	if ctr != nil {
		testcontainers.CleanupContainer(t, ctr)
	}
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	return dbURL, func() {
		timeout := 10 * time.Second
		if err := ctr.Stop(ctx, &timeout); err != nil {
			t.Fatalf("stop postgres: %v", err)
		}
	}
}

// RabbitMQ returns the AMQP URL of a broker shared by the test binary.
func RabbitMQ(t *testing.T) string {
	t.Helper()
	rabbitOnce.Do(func() {
		ctx := context.Background()
		ctr, err := rabbitmq.Run(ctx, rabbitImage)
		if err != nil {
			rabbitErr = err
			return
		}
		rabbitURL, rabbitErr = ctr.AmqpURL(ctx)
	})
	if rabbitErr != nil {
		t.Fatalf("start rabbitmq: %v", rabbitErr)
	}
	return rabbitURL
}

func runPostgres(ctx context.Context) (string, *postgres.PostgresContainer, error) {
	ctr, err := postgres.Run(ctx, postgresImage,
		postgres.WithDatabase("test"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return "", ctr, err
	}
	dbURL, err := ctr.ConnectionString(ctx, "sslmode=disable")
	return dbURL, ctr, err
}
