package bank

import "testing"

func TestCardOutcome(t *testing.T) {
	if ok, _ := CardOutcome(50000, "4242"); !ok {
		t.Fatal("expected success")
	}
	if ok, r := CardOutcome(50000, "0002"); ok || r != "CARD_DECLINED" {
		t.Fatal("expected decline")
	}
	if ok, r := CardOutcome(50013, "4242"); ok || r != "INSUFFICIENT_FUNDS" {
		t.Fatal("expected insufficient funds")
	}
}
