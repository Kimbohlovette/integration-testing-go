package gateway_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/Kimbohlovette/integration-testing-go/internal/gateway"
)

const secret = "test-jwt-secret"

// upstream is a fake service behind the gateway. It records every request
// it gets, so tests can check what actually came through.
type upstream struct {
	*httptest.Server
	mu       sync.Mutex
	requests []*http.Request
	delay    time.Duration
}

func newUpstream(t *testing.T, delay time.Duration) *upstream {
	t.Helper()
	u := &upstream{delay: delay}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		u.requests = append(u.requests, r.Clone(context.Background()))
		u.mu.Unlock()
		if u.delay > 0 {
			select {
			case <-time.After(u.delay):
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(u.Close)
	return u
}

func (u *upstream) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.requests)
}

func (u *upstream) last() *http.Request {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.requests) == 0 {
		return &http.Request{Header: http.Header{}}
	}
	return u.requests[len(u.requests)-1]
}

// startGateway runs the real gateway with the real config file. Only the
// upstream addresses change, to point at the fakes.
func startGateway(t *testing.T, orders, payments *upstream) (string, gateway.Config) {
	t.Helper()
	t.Setenv("GATEWAY_JWT_SECRET", secret)
	cfg, err := gateway.LoadConfig("../../deploy/gateway.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Upstreams["orders"] = orders.URL
	cfg.Upstreams["payments"] = payments.URL
	srv := httptest.NewServer(gateway.New(cfg))
	t.Cleanup(srv.Close)
	return srv.URL, cfg
}

func token(t *testing.T, user, signingSecret string, expiresIn time.Duration) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Subject:   user,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(expiresIn)),
	})
	s, err := tok.SignedString([]byte(signingSecret))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func send(t *testing.T, method, url, bearer string, header map[string]string) int {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestRoutes(t *testing.T) {
	orders, payments := newUpstream(t, 0), newUpstream(t, 0)
	gw, _ := startGateway(t, orders, payments)
	user := token(t, "user-7", secret, time.Hour)

	t.Run("public route reaches the right service", func(t *testing.T) {
		code := send(t, "GET", gw+"/orders/42", user, map[string]string{"traceparent": "00-trace-span-01"})
		if code != http.StatusOK || orders.last().URL.Path != "/orders/42" {
			t.Fatalf("status %d, orders saw %q", code, orders.last().URL.Path)
		}
		if got := orders.last().Header.Get("traceparent"); got != "00-trace-span-01" {
			t.Errorf("trace header lost: got %q", got)
		}
	})

	t.Run("webhook route needs no login", func(t *testing.T) {
		if code := send(t, "POST", gw+"/webhooks/provider", "", nil); code != http.StatusOK || payments.count() != 1 {
			t.Fatalf("status %d, payments got %d requests", code, payments.count())
		}
	})

	blocked := map[string]string{
		"internal route":       gw + "/internal/orders/42/paid",
		"sneaky internal path": gw + "/orders/../internal/orders/42/paid",
		"unknown route":        gw + "/admin",
	}
	for name, url := range blocked {
		t.Run(name+" is not reachable", func(t *testing.T) {
			before := orders.count()
			if code := send(t, "POST", url, user, nil); code != http.StatusNotFound {
				t.Errorf("status %d, want 404", code)
			}
			if orders.count() != before {
				t.Errorf("orders got the request")
			}
		})
	}

	t.Run("wrong method", func(t *testing.T) {
		if code := send(t, "DELETE", gw+"/orders/42", user, nil); code != http.StatusMethodNotAllowed {
			t.Errorf("status %d, want 405", code)
		}
	})
}

func TestLogin(t *testing.T) {
	orders, payments := newUpstream(t, 0), newUpstream(t, 0)
	gw, _ := startGateway(t, orders, payments)

	bad := map[string]string{
		"no token":      "",
		"wrong secret":  token(t, "user-7", "not-the-secret", time.Hour),
		"expired token": token(t, "user-7", secret, -time.Minute),
		"garbage":       "not-a-jwt",
	}
	for name, tok := range bad {
		if code := send(t, "GET", gw+"/orders/42", tok, nil); code != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401", name, code)
		}
	}
	if orders.count() != 0 {
		t.Fatalf("orders got %d requests from users who aren't logged in", orders.count())
	}

	if code := send(t, "GET", gw+"/orders/42", token(t, "user-7", secret, time.Hour), nil); code != http.StatusOK {
		t.Fatalf("good token: status %d, want 200", code)
	}
	if got := orders.last().Header.Get("X-User-Id"); got != "user-7" {
		t.Errorf("orders saw X-User-Id %q, want user-7", got)
	}
	if got := orders.last().Header.Get("Authorization"); got != "" {
		t.Errorf("the token was passed on to orders: %q", got)
	}
}

// The gateway sets X-User-Id from the token. If it passed on a value sent by
// the client, anyone could act as anyone.
func TestClientCannotPickItsOwnUserID(t *testing.T) {
	orders, payments := newUpstream(t, 0), newUpstream(t, 0)
	gw, _ := startGateway(t, orders, payments)

	code := send(t, "GET", gw+"/orders/42", token(t, "user-7", secret, time.Hour),
		map[string]string{"X-User-Id": "admin"}) // the client tries to cheat
	if code != http.StatusOK {
		t.Fatalf("status %d, want 200", code)
	}
	if got := orders.last().Header.Get("X-User-Id"); got != "user-7" {
		t.Fatalf("orders saw X-User-Id %q, want user-7", got)
	}

	// On public routes there is no user, so the header must be gone.
	send(t, "POST", gw+"/webhooks/provider", "", map[string]string{"X-User-Id": "admin"})
	if got := payments.last().Header.Get("X-User-Id"); got != "" {
		t.Fatalf("payments saw X-User-Id %q, want none", got)
	}
}

// When orders is too slow, the gateway answers 504. It must not send a POST
// again: the first one may have worked, and a second one would make a
// second order. A GET is safe to repeat, so it gets one more try.
func TestSlowUpstreamRetriesOnlySafeMethods(t *testing.T) {
	orders, payments := newUpstream(t, 3*time.Second), newUpstream(t, 0)
	gw, cfg := startGateway(t, orders, payments)
	user := token(t, "user-7", secret, time.Hour)

	if code := send(t, "POST", gw+"/orders", user, nil); code != http.StatusGatewayTimeout {
		t.Fatalf("POST: status %d, want 504", code)
	}
	if got := orders.count(); got != 1 {
		t.Fatalf("POST was sent %d times, want 1", got)
	}

	if code := send(t, "GET", gw+"/orders/42", user, nil); code != http.StatusGatewayTimeout {
		t.Fatalf("GET: status %d, want 504", code)
	}
	if got := orders.count() - 1; got != cfg.Retry.Attempts {
		t.Fatalf("GET was sent %d times, want %d", got, cfg.Retry.Attempts)
	}
}

func TestRateLimit(t *testing.T) {
	orders, payments := newUpstream(t, 0), newUpstream(t, 0)
	gw, cfg := startGateway(t, orders, payments)
	user := token(t, "user-7", secret, time.Hour)

	limit := cfg.RateLimit.RequestsPerMinute
	for i := range limit {
		if code := send(t, "GET", gw+"/orders/42", user, nil); code != http.StatusOK {
			t.Fatalf("request %d: status %d, want 200", i+1, code)
		}
	}
	if code := send(t, "GET", gw+"/orders/42", user, nil); code != http.StatusTooManyRequests {
		t.Fatalf("request %d: status %d, want 429", limit+1, code)
	}

	// Another user has their own limit.
	if code := send(t, "GET", gw+"/orders/42", token(t, "user-8", secret, time.Hour), nil); code != http.StatusOK {
		t.Fatalf("other user: status %d, want 200", code)
	}
}
