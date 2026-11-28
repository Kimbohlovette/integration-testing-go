// Command devtools helps you try the shop by hand once docker compose is up.
//
//	go run ./cmd/devtools token user-7    print a login token for user-7
//	go run ./cmd/devtools pay ord_123     send a signed "payment succeeded" webhook for ord_123
//
// It uses the dev secrets from docker-compose.yml. Never use those secrets
// anywhere real.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/Kimbohlovette/integration-testing-go/internal/envvar"
	"github.com/Kimbohlovette/integration-testing-go/internal/events"
	"github.com/Kimbohlovette/integration-testing-go/internal/payments"
)

func main() {
	if len(os.Args) != 3 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "token":
		var tok string
		tok, err = token(os.Args[2])
		fmt.Println(tok)
	case "pay":
		err = pay(os.Args[2])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: devtools token USER_ID | devtools pay ORDER_ID")
	os.Exit(2)
}

// token makes a login token like the one a real login service would give
// the user. It's valid for one hour.
func token(user string) (string, error) {
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Subject:   user,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})
	return tok.SignedString([]byte(envvar.Or("GATEWAY_JWT_SECRET", "dev-jwt-secret-change-me")))
}

// pay sends the webhook the payment provider would send once the customer
// has paid, through the gateway.
func pay(orderID string) error {
	body, err := json.Marshal(map[string]any{
		"id":      events.NewID("evt_"),
		"type":    payments.PaymentSucceeded,
		"created": time.Now().Unix(),
		"data":    map[string]any{"order_id": orderID, "amount": 12500, "currency": "XAF"},
	})
	if err != nil {
		return err
	}
	url := envvar.Or("GATEWAY_URL", "http://localhost:8080") + "/webhooks/provider"
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	secret := envvar.Or("WEBHOOK_SECRET", "whsec_dev_change_me")
	req.Header.Set(payments.SignatureHeader, payments.Sign(body, secret, time.Now()))
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	fmt.Println("webhook answered", resp.Status)
	return nil
}
