package testenv

import (
	"crypto/rand"
	"encoding/hex"
	"testing"
	"time"
)

// WaitFor checks cond every 50ms until it returns true. It fails the test if
// that takes longer than 10 seconds. Use it instead of time.Sleep: it's as
// fast as the system allows and doesn't guess a delay.
func WaitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("waited 10s and the condition is still false")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// RandomName returns 12 random lowercase hex characters, for unique names.
func RandomName() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
