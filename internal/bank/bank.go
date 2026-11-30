// Package bank is a deterministic fake acquirer / banking rail so demos and tests are repeatable.
package bank

import (
	"strings"
	"time"
)

// CardOutcome: card ending 0002 is declined; amounts ending in 13 paise hit "insufficient funds".
func CardOutcome(amountPaise int64, last4 string) (ok bool, reason string) {
	if last4 == "0002" {
		return false, "CARD_DECLINED"
	}
	if amountPaise%100 == 13 {
		return false, "INSUFFICIENT_FUNDS"
	}
	return true, ""
}

// PayoutOutcome: accounts ending 0000 are invalid. Simulates rail latency.
func PayoutOutcome(account string) (ok bool, reason string) {
	time.Sleep(150 * time.Millisecond)
	if strings.HasSuffix(account, "0000") {
		return false, "INVALID_ACCOUNT"
	}
	return true, ""
}
