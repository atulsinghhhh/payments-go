package payment

import "testing"

func TestCanTransition(t *testing.T) {
	cases := []struct {
		from, to Status
		ok       bool
	}{
		{Created, Pending, true},
		{Pending, Success, true},
		{Pending, Failed, true},
		{Success, Refunded, true},
		{Created, Success, false}, // must go through PENDING
		{Failed, Success, false},  // FAILED is final
		{Success, Failed, false},
		{Refunded, Success, false},
	}
	for _, c := range cases {
		if got := CanTransition(c.from, c.to); got != c.ok {
			t.Errorf("%s -> %s: got %v want %v", c.from, c.to, got, c.ok)
		}
	}
}

func TestPayoutTransitions(t *testing.T) {
	if !CanPayoutTransition(PayoutQueued, PayoutProcessing) || !CanPayoutTransition(PayoutProcessing, PayoutFailed) {
		t.Fatal("expected legal transitions")
	}
	if CanPayoutTransition(PayoutQueued, PayoutSuccess) || CanPayoutTransition(PayoutSuccess, PayoutFailed) {
		t.Fatal("illegal payout transition allowed")
	}
}
