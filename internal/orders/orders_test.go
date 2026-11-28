package orders_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	stockv1 "github.com/Kimbohlovette/integration-testing-go/gen/stock/v1"
	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/events"
	"github.com/Kimbohlovette/integration-testing-go/internal/orders"
	"github.com/Kimbohlovette/integration-testing-go/internal/stock"
	"github.com/Kimbohlovette/integration-testing-go/internal/testenv"
)

// fakePublisher records events instead of sending them to RabbitMQ. Event
// delivery has its own tests in the notifications package.
type fakePublisher struct {
	mu     sync.Mutex
	events []events.Event
}

func (p *fakePublisher) Publish(_ context.Context, e events.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, e)
	return nil
}

func (p *fakePublisher) all() []events.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]events.Event(nil), p.events...)
}

type shop struct {
	url       string
	pool      *pgxpool.Pool // the orders database
	stockPool *pgxpool.Pool // the stock database
	stock     stockv1.StockServiceClient
	events    *fakePublisher
}

// start runs orders with its real database, talking to the real stock
// service (with its own database) over an in-memory gRPC connection.
func start(t *testing.T, stockTimeout time.Duration) shop {
	t.Helper()
	ctx := context.Background()
	discard := slog.New(slog.DiscardHandler)

	stockPool, err := db.Open(ctx, testenv.NewDatabase(t), stock.Schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stockPool.Close)
	if _, err := stockPool.Exec(ctx, `INSERT INTO stock (item, available) VALUES ('apple', 10)`); err != nil {
		t.Fatal(err)
	}
	stockServer := stock.NewServer(stockPool, "test-token", discard)
	lis := bufconn.Listen(1 << 20)
	go func() { _ = stockServer.Serve(lis) }()
	t.Cleanup(stockServer.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(stock.Token("test-token")),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	stockClient := stockv1.NewStockServiceClient(conn)

	pool, err := db.Open(ctx, testenv.NewDatabase(t), orders.Schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	pub := &fakePublisher{}
	srv := orders.NewServer(orders.Config{
		DB:           pool,
		Stock:        stockClient,
		Events:       pub,
		StockTimeout: stockTimeout,
		Log:          discard,
	})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	return shop{url: ts.URL, pool: pool, stockPool: stockPool, stock: stockClient, events: pub}
}

// send makes a request as user-7 (the gateway sets X-User-Id in production)
// and returns the status code and the decoded JSON body.
func send(t *testing.T, method, url, body string, header map[string]string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-User-Id", "user-7")
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (s shop) apples(t *testing.T) int32 {
	t.Helper()
	resp, err := s.stock.GetStock(t.Context(), &stockv1.GetStockRequest{Item: "apple"})
	if err != nil {
		t.Fatal(err)
	}
	return resp.GetAvailable()
}

func TestPlaceOrder(t *testing.T) {
	s := start(t, 0)

	code, order := send(t, "POST", s.url+"/orders", `{"item": "apple", "quantity": 2}`, nil)
	if code != http.StatusCreated {
		t.Fatalf("status %d, want 201: %v", code, order)
	}
	id, _ := order["id"].(string)

	if got := s.apples(t); got != 8 {
		t.Errorf("apples left: got %d, want 8", got)
	}
	published := s.events.all()
	if len(published) != 1 || published[0].Type != events.OrderPlaced || published[0].OrderID != id {
		t.Errorf("published %+v, want one order.placed for %s", published, id)
	}

	if code, _ := send(t, "GET", s.url+"/orders/"+id, "", nil); code != http.StatusOK {
		t.Errorf("get own order: status %d, want 200", code)
	}
	if code, _ := send(t, "GET", s.url+"/orders/"+id, "", map[string]string{"X-User-Id": "user-8"}); code != http.StatusNotFound {
		t.Errorf("get someone else's order: status %d, want 404", code)
	}
}

// Stock answers with gRPC status codes. Orders must turn each one into the
// right answer for the customer, not lump them together. Bad input is
// caught by orders itself, before it calls stock.
func TestStockAnswersBecomeTheRightHTTPCodes(t *testing.T) {
	s := start(t, 0)

	tests := []struct {
		body string
		want int
	}{
		{`{"item": "mango", "quantity": 1}`, http.StatusNotFound},  // stock: NotFound
		{`{"item": "apple", "quantity": 50}`, http.StatusConflict}, // stock: FailedPrecondition
		{`{"item": "apple", "quantity": 0}`, http.StatusBadRequest},
		{`{"item": "apple", "quantity": 4294967297}`, http.StatusBadRequest}, // would be 1 as an int32
	}
	for _, tt := range tests {
		if code, body := send(t, "POST", s.url+"/orders", tt.body, nil); code != tt.want {
			t.Errorf("%s: status %d, want %d: %v", tt.body, code, tt.want, body)
		}
	}
}

// When stock is slow, orders gives up after its deadline and says so,
// instead of hanging with it.
func TestGivesUpWhenStockIsSlow(t *testing.T) {
	s := start(t, 300*time.Millisecond)
	ctx := t.Context()

	// Hold the apple row in the stock database, so Reserve has to wait.
	lock, err := s.stockPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(ctx) }()
	if _, err := lock.Exec(ctx, `SELECT 1 FROM stock WHERE item = 'apple' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	began := time.Now()
	code, _ := send(t, "POST", s.url+"/orders", `{"item": "apple", "quantity": 1}`, nil)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", code)
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("took %v; orders should give up after about 300ms", took)
	}

	var saved int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if saved != 0 {
		t.Errorf("%d orders saved, want 0", saved)
	}
}

// A double click sends the same request twice. With the same
// Idempotency-Key, it must create one order and take the apple once.
func TestSameIdempotencyKeyMakesOneOrder(t *testing.T) {
	s := start(t, 0)
	key := map[string]string{"Idempotency-Key": "click-1"}

	code1, first := send(t, "POST", s.url+"/orders", `{"item": "apple", "quantity": 1}`, key)
	code2, second := send(t, "POST", s.url+"/orders", `{"item": "apple", "quantity": 1}`, key)
	if code1 != http.StatusCreated || code2 != http.StatusOK {
		t.Fatalf("status codes %d and %d, want 201 then 200", code1, code2)
	}
	if first["id"] != second["id"] {
		t.Errorf("two different orders: %v and %v", first["id"], second["id"])
	}
	if got := s.apples(t); got != 9 {
		t.Errorf("apples left: got %d, want 9", got)
	}
}

// Payments may call this more than once for the same order.
func TestMarkPaidTwiceIsFine(t *testing.T) {
	s := start(t, 0)
	_, order := send(t, "POST", s.url+"/orders", `{"item": "apple", "quantity": 1}`, nil)
	id, _ := order["id"].(string)

	for range 2 {
		code, body := send(t, "POST", s.url+"/internal/orders/"+id+"/paid", "", nil)
		if code != http.StatusOK || body["status"] != "paid" {
			t.Fatalf("status %d, body %v; want 200 and paid", code, body)
		}
	}

	if _, err := s.pool.Exec(t.Context(), `UPDATE orders SET status = 'cancelled' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if code, _ := send(t, "POST", s.url+"/internal/orders/"+id+"/paid", "", nil); code != http.StatusConflict {
		t.Errorf("paying a cancelled order: status %d, want 409", code)
	}
}
