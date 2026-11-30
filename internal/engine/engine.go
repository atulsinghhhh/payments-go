// Package engine holds the money-movement logic. HTTP handlers, the recovery sweeper and the
// payout workers all call into it, so every path shares the same idempotent steps.
package engine

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"

	"payments-go/internal/store"
)

type Engine struct {
	St          *store.Store
	EnableChaos bool // allows X-Simulate-Crash for the recovery demo
}

// Err carries an HTTP status so handlers stay thin.
type Err struct {
	Code int
	Msg  string
}

func (e *Err) Error() string { return e.Msg }

func fail(code int, f string, a ...any) *Err { return &Err{Code: code, Msg: fmt.Sprintf(f, a...)} }
func internal(err error) *Err {
	return &Err{Code: http.StatusInternalServerError, Msg: "internal error: " + err.Error()}
}

func NewID(prefix string) string {
	b := make([]byte, 8)
	rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

// Ledger account names.
const (
	AcctCustomerFunds = "customer_funds"
	AcctInTransit     = "payout_in_transit"
	AcctBankSettle    = "bank_settlement"
)

func MerchantAcct(m string) string { return "merchant:" + m }
