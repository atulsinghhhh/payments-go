package webhook

import (
	"testing"
	"time"
)

func TestSignDeterministicAndKeyed(t *testing.T) {
	a := Sign("s", 100, []byte("x"))
	if a != Sign("s", 100, []byte("x")) {
		t.Fatal("not deterministic")
	}
	if a == Sign("other", 100, []byte("x")) || a == Sign("s", 101, []byte("x")) || a == Sign("s", 100, []byte("y")) {
		t.Fatal("signature must depend on secret, timestamp and body")
	}
}

func TestBackoffGrows(t *testing.T) {
	if Backoff(1) != 2*time.Second || Backoff(3) != 8*time.Second {
		t.Fatal("unexpected backoff")
	}
}
