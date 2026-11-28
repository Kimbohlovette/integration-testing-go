package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

// SignatureHeader carries "t=<unix seconds>,v1=<hex HMAC-SHA256>". The
// provider signs "<t>.<raw body>" with a secret only it and we know. Stripe
// uses the same scheme.
const SignatureHeader = "Pay-Signature"

// MaxAge is how old a signature may be. An older one is refused, so someone
// who captured a real webhook can't replay it later. Stripe's libraries also
// use 5 minutes.
const MaxAge = 5 * time.Minute

// Verify errors.
var (
	ErrNoSignature  = errors.New("missing or malformed signature header")
	ErrBadSignature = errors.New("signature does not match")
	ErrTooOld       = errors.New("signature is too old")
)

// Sign returns a signature header for body, the way the provider makes it.
// Tests use it to sign recorded webhook payloads.
func Sign(body []byte, secret string, at time.Time) string {
	ts := strconv.FormatInt(at.Unix(), 10)
	return "t=" + ts + ",v1=" + mac(secret, ts, body)
}

// Verify checks the header against the body. It needs the body exactly as it
// arrived: parsing the JSON and encoding it again changes the bytes, and the
// signature no longer matches.
func Verify(header string, body []byte, secret string, now time.Time) error {
	var ts string
	var sigs []string
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch k {
		case "t":
			ts = v
		case "v1":
			sigs = append(sigs, v)
		}
	}
	if ts == "" || len(sigs) == 0 {
		return ErrNoSignature
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return ErrNoSignature
	}

	want := []byte(mac(secret, ts, body))
	match := false
	for _, s := range sigs {
		if hmac.Equal([]byte(s), want) {
			match = true
		}
	}
	if !match {
		return ErrBadSignature
	}

	age := now.Sub(time.Unix(sec, 0))
	if age > MaxAge || age < -MaxAge {
		return ErrTooOld
	}
	return nil
}

func mac(secret, ts string, body []byte) string {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(ts))
	h.Write([]byte("."))
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}
