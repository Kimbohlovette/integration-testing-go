package stock_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	stockv1 "github.com/Kimbohlovette/integration-testing-go/gen/stock/v1"
	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/stock"
	"github.com/Kimbohlovette/integration-testing-go/internal/testenv"
)

const token = "test-token"

type env struct {
	pool   *pgxpool.Pool
	lis    *bufconn.Listener
	client stockv1.StockServiceClient // sends the right token
}

// start runs the real stock server, built by stock.NewServer just like in
// main(), on bufconn: a real gRPC connection that lives in memory. Requests
// are really encoded, status codes and metadata really travel, and the
// interceptors really run. There's just no network port.
func start(t *testing.T, dbURL string) env {
	t.Helper()
	pool, err := db.Open(context.Background(), dbURL, stock.Schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	_, err = pool.Exec(context.Background(), `INSERT INTO stock (item, available) VALUES ('apple', 10), ('banana', 2)`)
	if err != nil {
		t.Fatal(err)
	}

	srv := stock.NewServer(pool, token, slog.New(slog.DiscardHandler))
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn := dial(t, lis, grpc.WithPerRPCCredentials(stock.Token(token)))
	return env{pool: pool, lis: lis, client: stockv1.NewStockServiceClient(conn)}
}

// dial connects to the in-memory listener. grpc.NewClient looks names up in
// DNS by default, so the target uses the "passthrough" scheme instead.
func dial(t *testing.T, lis *bufconn.Listener, opts ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	opts = append(opts,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	conn, err := grpc.NewClient("passthrough:///bufnet", opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// Callers decide what to do from the status code: retry, show "out of
// stock", or give up. So every error must carry the right one.
func TestErrorsHaveTheRightCode(t *testing.T) {
	e := start(t, testenv.NewDatabase(t))

	tests := []struct {
		name string
		call func(ctx context.Context) error
		want codes.Code
	}{
		{"unknown item", func(ctx context.Context) error {
			_, err := e.client.GetStock(ctx, &stockv1.GetStockRequest{Item: "mango"})
			return err
		}, codes.NotFound},
		{"no item", func(ctx context.Context) error {
			_, err := e.client.GetStock(ctx, &stockv1.GetStockRequest{})
			return err
		}, codes.InvalidArgument},
		{"quantity zero", func(ctx context.Context) error {
			_, err := e.client.Reserve(ctx, &stockv1.ReserveRequest{OrderId: "o1", Item: "apple", Quantity: 0})
			return err
		}, codes.InvalidArgument},
		{"not enough left", func(ctx context.Context) error {
			_, err := e.client.Reserve(ctx, &stockv1.ReserveRequest{OrderId: "o2", Item: "banana", Quantity: 5})
			return err
		}, codes.FailedPrecondition},
		{"enough left", func(ctx context.Context) error {
			_, err := e.client.Reserve(ctx, &stockv1.ReserveRequest{OrderId: "o3", Item: "apple", Quantity: 1})
			return err
		}, codes.OK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if got := status.Code(tt.call(ctx)); got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// When the database is down, stock must say Unavailable: callers retry on
// Unavailable, and they don't retry on most other codes.
func TestDatabaseDownIsUnavailable(t *testing.T) {
	dbURL, stopDatabase := testenv.StartPostgres(t)
	e := start(t, dbURL)

	stopDatabase()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := e.client.GetStock(ctx, &stockv1.GetStockRequest{Item: "apple"})
	if got := status.Code(err); got != codes.Unavailable {
		t.Fatalf("got %v (%v), want Unavailable", got, err)
	}
}

// When the caller's deadline passes, the server must stop, not finish the
// work for a caller who is gone.
func TestServerStopsWhenTheCallerGivesUp(t *testing.T) {
	e := start(t, testenv.NewDatabase(t))
	ctx := t.Context()

	// Another transaction holds the apple row, so Reserve has to wait.
	lock, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(ctx) }() // if the test fails early, don't keep the row locked
	if _, err := lock.Exec(ctx, `SELECT 1 FROM stock WHERE item = 'apple' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	callCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	_, err = e.client.Reserve(callCtx, &stockv1.ReserveRequest{OrderId: "too-slow", Item: "apple", Quantity: 1})
	if got := status.Code(err); got != codes.DeadlineExceeded {
		t.Fatalf("got %v, want DeadlineExceeded", got)
	}

	// Let go of the row. A server that kept working would reserve the apple
	// now, after the caller gave up.
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// One more reservation, and wait for it. It queues behind anything
	// still working on the apple row, so after it we can count.
	if _, err := e.client.Reserve(ctx, &stockv1.ReserveRequest{OrderId: "marker", Item: "apple", Quantity: 1}); err != nil {
		t.Fatal(err)
	}
	if got := available(t, e, "apple"); got != 9 {
		t.Fatalf("apples left: got %d, want 9 (the timed-out call must not reserve anything)", got)
	}
}

// DeadlineExceeded doesn't mean the work didn't happen, so callers retry.
// A retry with the same order ID must not take the items twice.
func TestReserveIsSafeToRetry(t *testing.T) {
	e := start(t, testenv.NewDatabase(t))
	ctx := t.Context()

	for range 2 {
		if _, err := e.client.Reserve(ctx, &stockv1.ReserveRequest{OrderId: "order-1", Item: "apple", Quantity: 3}); err != nil {
			t.Fatal(err)
		}
	}
	if got := available(t, e, "apple"); got != 7 {
		t.Fatalf("apples left: got %d, want 7", got)
	}
}

// The auth interceptor is wired in NewServer, the same function main()
// uses. A test that built its own server could forget it, and pass.
func TestCallsNeedTheToken(t *testing.T) {
	e := start(t, testenv.NewDatabase(t))
	ctx := t.Context()

	noToken := stockv1.NewStockServiceClient(dial(t, e.lis))
	wrongToken := stockv1.NewStockServiceClient(dial(t, e.lis, grpc.WithPerRPCCredentials(stock.Token("wrong"))))
	for name, client := range map[string]stockv1.StockServiceClient{"no token": noToken, "wrong token": wrongToken} {
		_, err := client.GetStock(ctx, &stockv1.GetStockRequest{Item: "apple"})
		if got := status.Code(err); got != codes.Unauthenticated {
			t.Errorf("%s: got %v, want Unauthenticated", name, got)
		}
	}

	if _, err := e.client.GetStock(ctx, &stockv1.GetStockRequest{Item: "apple"}); err != nil {
		t.Errorf("right token: %v", err)
	}
}

// The catalog page lists every item in one call, and grpc-go refuses to
// receive messages over 4 MB by default. Check that the biggest catalog we
// expect still fits, and show what happens past it.
func TestBiggestCatalogFitsInOneReply(t *testing.T) {
	const biggestCatalog = 20_000 // the most items we expect to sell

	e := start(t, testenv.NewDatabase(t))
	ctx := t.Context()

	addItems(t, e, 0, biggestCatalog)
	resp, err := e.client.ListStock(ctx, &stockv1.ListStockRequest{})
	if err != nil {
		t.Fatalf("ListStock with %d items: %v", biggestCatalog, err)
	}
	t.Logf("%d items, %.1f MB", len(resp.GetItems()), float64(proto.Size(resp))/(1<<20))

	t.Run("twice as many is over the limit", func(t *testing.T) {
		addItems(t, e, biggestCatalog, biggestCatalog)
		_, err := e.client.ListStock(ctx, &stockv1.ListStockRequest{})
		if got := status.Code(err); got != codes.ResourceExhausted {
			t.Fatalf("got %v, want ResourceExhausted", got)
		}
	})
}

func available(t *testing.T, e env, item string) int32 {
	t.Helper()
	resp, err := e.client.GetStock(t.Context(), &stockv1.GetStockRequest{Item: item})
	if err != nil {
		t.Fatal(err)
	}
	return resp.GetAvailable()
}

// addItems inserts n items, each with a 100-character description.
func addItems(t *testing.T, e env, from, n int) {
	t.Helper()
	description := strings.Repeat("x", 100)
	rows := make([][]any, n)
	for i := range rows {
		rows[i] = []any{fmt.Sprintf("item-%06d", from+i), int32(100), description}
	}
	_, err := e.pool.CopyFrom(t.Context(), pgx.Identifier{"stock"}, []string{"item", "available", "description"}, pgx.CopyFromRows(rows))
	if err != nil {
		t.Fatal(err)
	}
}
