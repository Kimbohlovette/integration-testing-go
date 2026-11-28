//go:build e2e

// Package e2e runs one happy path through the whole shop, started with
// docker compose (see the README). Keep tests like this few: they are slow,
// and they can fail for reasons that have nothing to do with your change.
// The integration tests next to each service do most of the work.
package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/Kimbohlovette/integration-testing-go/internal/events"
	"github.com/Kimbohlovette/integration-testing-go/internal/payments"
)

// These match docker-compose.yml.
const (
	gatewayURL    = "http://localhost:8080"
	mailpitURL    = "http://localhost:8025"
	jwtSecret     = "dev-jwt-secret-change-me"
	webhookSecret = "whsec_dev_change_me"
)

var client = &http.Client{Timeout: 10 * time.Second}

func TestOrderToReceiptToPaid(t *testing.T) {
	token := login(t, "user-7")

	// 1. A customer orders through the gateway.
	order := placeOrder(t, token, "apple", 1)
	t.Logf("placed %s", order)

	// 2. The receipt arrives: orders -> RabbitMQ -> notifications -> Mailpit.
	waitFor(t, 30*time.Second, func() bool { return mailpitHas(t, "Your order "+order+" is confirmed") })

	// 3. The payment provider calls our webhook, through the gateway.
	sendPaymentWebhook(t, order)

	// 4. payments tells orders, and the order is paid.
	waitFor(t, 30*time.Second, func() bool { return orderStatus(t, token, order) == "paid" })
}

func login(t *testing.T, user string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Subject:   user,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})
	s, err := tok.SignedString([]byte(jwtSecret))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// placeOrder tries again while orders answers 503: right after docker
// compose up, stock may still be starting. Trying again is safe because of
// the Idempotency-Key: the same key can't make two orders.
func placeOrder(t *testing.T, token, item string, quantity int) string {
	t.Helper()
	key := events.NewID("e2e_")
	body := fmt.Sprintf(`{"item": %q, "quantity": %d}`, item, quantity)
	var out struct {
		ID string `json:"id"`
	}
	for attempt := 1; ; attempt++ {
		req, _ := http.NewRequest("POST", gatewayURL+"/orders", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		code := do(t, req, &out)
		if code == http.StatusCreated || code == http.StatusOK {
			return out.ID
		}
		if code != http.StatusServiceUnavailable || attempt == 10 {
			t.Fatalf("place order: status %d", code)
		}
		time.Sleep(time.Second)
	}
}

func orderStatus(t *testing.T, token, id string) string {
	t.Helper()
	req, _ := http.NewRequest("GET", gatewayURL+"/orders/"+id, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	var out struct {
		Status string `json:"status"`
	}
	if code := do(t, req, &out); code != http.StatusOK {
		t.Fatalf("get order: status %d", code)
	}
	return out.Status
}

func sendPaymentWebhook(t *testing.T, orderID string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"id":      events.NewID("evt_"),
		"type":    payments.PaymentSucceeded,
		"created": time.Now().Unix(),
		"data":    map[string]any{"order_id": orderID, "amount": 12500, "currency": "XAF"},
	})
	req, _ := http.NewRequest("POST", gatewayURL+"/webhooks/provider", bytes.NewReader(body))
	req.Header.Set(payments.SignatureHeader, payments.Sign(body, webhookSecret, time.Now()))
	if code := do(t, req, nil); code != http.StatusOK {
		t.Fatalf("webhook: status %d", code)
	}
}

// mailpitHas asks Mailpit's API whether an email with this subject arrived.
func mailpitHas(t *testing.T, subject string) bool {
	t.Helper()
	req, _ := http.NewRequest("GET", mailpitURL+"/api/v1/messages", nil)
	var out struct {
		Messages []struct {
			Subject string `json:"Subject"`
		} `json:"messages"`
	}
	if code := do(t, req, &out); code != http.StatusOK {
		t.Fatalf("mailpit: status %d", code)
	}
	for _, m := range out.Messages {
		if m.Subject == subject {
			return true
		}
	}
	return false
}

func do(t *testing.T, req *http.Request, out any) int {
	t.Helper()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil && resp.StatusCode < 300 {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("waited %v and it still didn't happen", timeout)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
