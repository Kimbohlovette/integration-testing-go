// Package gateway is the API gateway: the only way in from the internet.
// It routes requests, checks users' tokens, applies a rate limit and
// forwards requests to the services behind it.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/time/rate"
)

// Gateway is an http.Handler.
type Gateway struct {
	cfg    Config
	client *http.Client

	mu       sync.Mutex
	limiters map[string]*rate.Limiter // one per user or IP; fine for a demo
}

// New returns a gateway for cfg. main() and the tests both call it with the
// same config file.
func New(cfg Config) *Gateway {
	return &Gateway{
		cfg: cfg,
		client: &http.Client{
			// Pass redirects back to the client instead of following them.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		limiters: map[string]*rate.Limiter{},
	}
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Clean the path first, so "/orders/../internal/x" can't sneak past the
	// blocked prefixes.
	p := path.Clean("/" + r.URL.Path)
	if p == "/healthz" {
		w.WriteHeader(http.StatusOK)
		return
	}
	for _, blocked := range g.cfg.BlockedPrefixes {
		if strings.HasPrefix(p+"/", blocked) || strings.HasPrefix(p, blocked) {
			writeError(w, http.StatusNotFound, "not found")
			return
		}
	}
	route, ok := g.match(p)
	if !ok {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	if !slices.Contains(route.Methods, r.Method) {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	// Never trust a user ID sent by the client. Only the gateway sets it.
	r.Header.Del(g.cfg.Auth.UserHeader)
	limitKey := "ip:" + clientIP(r)
	if !route.Public {
		user, err := g.userFromToken(r.Header.Get("Authorization"))
		if err != nil {
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		r.Header.Set(g.cfg.Auth.UserHeader, user)
		limitKey = "user:" + user
	}
	if !g.limiter(limitKey).Allow() {
		w.Header().Set("Retry-After", "60")
		writeError(w, http.StatusTooManyRequests, "too many requests")
		return
	}
	g.forward(w, r, route, p)
}

// match finds the route for a cleaned path.
func (g *Gateway) match(p string) (Route, bool) {
	for _, rt := range g.cfg.Routes {
		prefix := strings.TrimSuffix(rt.Prefix, "/")
		if p == prefix || strings.HasPrefix(p, prefix+"/") {
			return rt, true
		}
	}
	return Route{}, false
}

// userFromToken checks a "Bearer <JWT>" header and returns the user ID.
func (g *Gateway) userFromToken(header string) (string, error) {
	raw, ok := strings.CutPrefix(header, "Bearer ")
	if !ok {
		return "", errors.New("no bearer token")
	}
	claims := &jwt.RegisteredClaims{}
	_, err := jwt.ParseWithClaims(raw, claims,
		func(*jwt.Token) (any, error) { return []byte(g.cfg.Auth.Secret), nil },
		jwt.WithValidMethods([]string{"HS256"}),
		jwt.WithExpirationRequired(),
	)
	if err != nil {
		return "", err
	}
	if claims.Subject == "" {
		return "", errors.New("token has no subject")
	}
	return claims.Subject, nil
}

func (g *Gateway) limiter(key string) *rate.Limiter {
	g.mu.Lock()
	defer g.mu.Unlock()
	l, ok := g.limiters[key]
	if !ok {
		n := g.cfg.RateLimit.RequestsPerMinute
		l = rate.NewLimiter(rate.Every(time.Minute/time.Duration(n)), n)
		g.limiters[key] = l
	}
	return l
}

// forward sends the request to the route's upstream and copies the answer
// back. Only methods listed under retry are sent again after a failure: a
// retried POST could create a second order.
func (g *Gateway) forward(w http.ResponseWriter, r *http.Request, route Route, p string) {
	target := g.cfg.Upstreams[route.Upstream] + p
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}

	attempts := 1
	var body []byte
	if slices.Contains(g.cfg.Retry.Methods, r.Method) {
		attempts = g.cfg.Retry.Attempts
		var err error
		if body, err = io.ReadAll(r.Body); err != nil {
			writeError(w, http.StatusBadRequest, "cannot read body")
			return
		}
	}

	var lastErr error
	for i := 0; i < attempts; i++ {
		var reqBody io.Reader = r.Body
		length := r.ContentLength
		if attempts > 1 {
			reqBody = bytes.NewReader(body)
			length = int64(len(body))
		}
		done, err := g.try(w, r, target, reqBody, length)
		if done {
			return
		}
		lastErr = err
	}
	if errors.Is(lastErr, context.DeadlineExceeded) {
		writeError(w, http.StatusGatewayTimeout, "upstream timed out")
		return
	}
	writeError(w, http.StatusBadGateway, "upstream unreachable")
}

// try makes one attempt. done is true once an answer was sent to the client.
func (g *Gateway) try(w http.ResponseWriter, r *http.Request, target string, body io.Reader, length int64) (done bool, err error) {
	ctx, cancel := context.WithTimeout(r.Context(), g.cfg.UpstreamTimeout)
	defer cancel()

	out, err := http.NewRequestWithContext(ctx, r.Method, target, body)
	if err != nil {
		return false, err
	}
	out.ContentLength = length
	copyHeaders(out.Header, r.Header)
	out.Header.Del("Authorization") // services trust the user header, not the token
	out.Header.Set("X-Forwarded-For", clientIP(r))

	resp, err := g.client.Do(out)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
	return true, nil
}

// Hop-by-hop headers belong to one connection and are never forwarded.
var hopByHop = []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"}

func copyHeaders(dst, src http.Header) {
	for name, values := range src {
		if slices.Contains(hopByHop, http.CanonicalHeaderKey(name)) {
			continue
		}
		dst[name] = append([]string(nil), values...)
	}
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func writeError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
