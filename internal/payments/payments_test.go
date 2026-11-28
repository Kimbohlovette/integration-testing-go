package payments_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/payments"
	"github.com/Kimbohlovette/integration-testing-go/internal/testenv"
)

const secret = "whsec_test_secret"

var client = &http.Client{Timeout: 10 * time.Second}

// The fixtures in testdata are webhook bodies as the provider sends them,
// spaces and line breaks included. With a real provider, record them from
// its test mode (for Stripe: stripe listen and stripe trigger).
const (
	fixtureEventID = "evt_8sKq2LmT4vXy"
	fixtureOrderID = "ord_5f2b9c1e7d3a8046"
)

// fakeOrders stands in for the orders service and counts MarkPaid calls.
type fakeOrders struct {
	mu    sync.Mutex
	paid  []string
	delay time.Duration // a slow orders service
}

func (f *fakeOrders) MarkPaid(ctx context.Context, orderID string) error {
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paid = append(f.paid, orderID)
	return nil
}

func (f *fakeOrders) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.paid)
}

type env struct {
	url    string
	pool   *pgxpool.Pool
	orders *fakeOrders
}

// setup runs the real webhook handler and the real worker against a real
// database. Only the orders service is fake.
func setup(t *testing.T, orders *fakeOrders) env {
	t.Helper()
	pool, err := db.Open(context.Background(), testenv.NewDatabase(t), payments.Schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/provider", &payments.Handler{DB: pool, Secret: secret})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	worker := &payments.Worker{DB: pool, Orders: orders, Every: 50 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go worker.Run(ctx)

	return env{url: srv.URL + "/webhooks/provider", pool: pool, orders: orders}
}

// fixture reads a recorded payload. Pairs of strings are replaced, to give
// each test its own IDs while keeping the provider's exact formatting.
func fixture(t *testing.T, name string, replace ...string) []byte {
	t.Helper()
	body, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return []byte(strings.NewReplacer(replace...).Replace(string(body)))
}

// send posts a webhook signed with key at the given time.
func (e env) send(t *testing.T, body []byte, key string, signedAt time.Time) int {
	t.Helper()
	req, err := http.NewRequest("POST", e.url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(payments.SignatureHeader, payments.Sign(body, key, signedAt))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// waitUntilProcessed waits until the worker has applied n events.
func (e env) waitUntilProcessed(t *testing.T, n int) {
	t.Helper()
	testenv.WaitFor(t, func() bool {
		var done int
		err := e.pool.QueryRow(context.Background(),
			`SELECT count(*) FROM webhook_events WHERE processed_at IS NOT NULL`).Scan(&done)
		if err != nil {
			t.Fatal(err)
		}
		return done == n
	})
}

func TestSignatureChecks(t *testing.T) {
	e := setup(t, &fakeOrders{})
	body := fixture(t, "payment_succeeded.json")
	now := time.Now()

	if code := e.send(t, body, secret, now); code != http.StatusOK {
		t.Errorf("good signature: status %d, want 200", code)
	}
	if code := e.send(t, body, "someone-elses-secret", now); code != http.StatusBadRequest {
		t.Errorf("wrong secret: status %d, want 400", code)
	}

	changed := bytes.Replace(body, []byte("12500"), []byte("99"), 1)
	req, _ := http.NewRequest("POST", e.url, bytes.NewReader(changed))
	req.Header.Set(payments.SignatureHeader, payments.Sign(body, secret, now)) // signed before the change
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("body changed after signing: status %d, want 400", resp.StatusCode)
	}

	resp, err = client.Post(e.url, "application/json", bytes.NewReader(body)) // no signature at all
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("no signature: status %d, want 400", resp.StatusCode)
	}
}

// Someone who captured a real webhook could send it again later. Refusing
// old signatures stops that.
func TestOldSignatureIsRejected(t *testing.T) {
	e := setup(t, &fakeOrders{})
	body := fixture(t, "payment_succeeded.json")

	if code := e.send(t, body, secret, time.Now().Add(-6*time.Minute)); code != http.StatusBadRequest {
		t.Errorf("signed 6 minutes ago: status %d, want 400", code)
	}
	if code := e.send(t, body, secret, time.Now().Add(-4*time.Minute)); code != http.StatusOK {
		t.Errorf("signed 4 minutes ago: status %d, want 200", code)
	}
}

// The signature covers the exact bytes the provider sent. A handler that
// parsed the JSON and encoded it again would get different bytes (no spaces,
// no line breaks) and reject a real webhook.
func TestSignatureIsCheckedOnTheRawBody(t *testing.T) {
	e := setup(t, &fakeOrders{})
	body := fixture(t, "payment_succeeded.json")

	var compact bytes.Buffer
	if err := json.Compact(&compact, body); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(compact.Bytes(), body) {
		t.Fatal("the fixture should keep the provider's spaces and line breaks")
	}

	if code := e.send(t, body, secret, time.Now()); code != http.StatusOK {
		t.Fatalf("status %d, want 200", code)
	}
}

// Providers resend events (Stripe for up to three days). The order must be
// marked paid once, whether the same event comes twice or the provider
// sends a second event about the same payment.
func TestSameEventTwiceMarksPaidOnce(t *testing.T) {
	e := setup(t, &fakeOrders{})
	body := fixture(t, "payment_succeeded.json")

	for _, signedAt := range []time.Time{time.Now(), time.Now().Add(time.Second)} { // a resend gets a new signature
		if code := e.send(t, body, secret, signedAt); code != http.StatusOK {
			t.Fatalf("status %d, want 200", code)
		}
	}
	other := fixture(t, "payment_succeeded.json", fixtureEventID, "evt_other_id")
	if code := e.send(t, other, secret, time.Now()); code != http.StatusOK {
		t.Fatalf("status %d, want 200", code)
	}

	e.waitUntilProcessed(t, 2) // two different event IDs were saved
	if n := e.orders.count(); n != 1 {
		t.Fatalf("orders was told %d times, want 1", n)
	}
}

// Providers don't promise any order. A refund that arrives before the
// payment must still leave the order refunded, not paid.
func TestEventsOutOfOrderEndInTheRightState(t *testing.T) {
	e := setup(t, &fakeOrders{})

	if code := e.send(t, fixture(t, "payment_refunded.json"), secret, time.Now()); code != http.StatusOK {
		t.Fatalf("refund: status %d", code)
	}
	if code := e.send(t, fixture(t, "payment_succeeded.json"), secret, time.Now()); code != http.StatusOK {
		t.Fatalf("payment: status %d", code)
	}
	e.waitUntilProcessed(t, 2)

	var status string
	err := e.pool.QueryRow(t.Context(), `SELECT status FROM payments WHERE order_id = $1`, fixtureOrderID).Scan(&status)
	if err != nil {
		t.Fatal(err)
	}
	if status != "refunded" {
		t.Fatalf("payment status %q, want refunded", status)
	}
	if n := e.orders.count(); n != 0 {
		t.Fatalf("orders was told the order is paid %d times, want 0", n)
	}
}

// The handler only saves the event. Telling orders happens later, so a slow
// orders service doesn't make the provider wait (and then resend).
func TestSlowWorkDoesNotSlowTheWebhook(t *testing.T) {
	e := setup(t, &fakeOrders{delay: 3 * time.Second})

	began := time.Now()
	if code := e.send(t, fixture(t, "payment_succeeded.json"), secret, time.Now()); code != http.StatusOK {
		t.Fatalf("status %d, want 200", code)
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("the webhook took %v to answer; it should answer right away", took)
	}

	testenv.WaitFor(t, func() bool { return e.orders.count() == 1 })
}
