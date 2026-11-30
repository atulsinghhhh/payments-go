package engine

import (
	"fmt"
	"time"

	"payments-go/internal/payment"
	"payments-go/internal/store"
)

type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

type Report struct {
	MerchantID    string  `json:"merchant_id"`
	LedgerBalance int64   `json:"ledger_balance_paise"`
	BalanceRow    int64   `json:"cached_balance_paise"`
	Drift         int64   `json:"drift_paise"`
	Checks        []Check `json:"checks"`
	Healthy       bool    `json:"healthy"`
}

// Reconcile recomputes truth from the ledger and compares it with every derived view.
func (e *Engine) Reconcile(merchant string) (Report, error) {
	r := Report{MerchantID: merchant}
	lb, err := e.St.LedgerBalance(MerchantAcct(merchant))
	if err != nil {
		return r, err
	}
	bal, _, _, err := e.St.GetBalance(merchant)
	if err != nil {
		return r, err
	}
	r.LedgerBalance, r.BalanceRow, r.Drift = lb, bal, lb-bal
	r.Checks = append(r.Checks, Check{"cached balance equals ledger balance", r.Drift == 0,
		fmt.Sprintf("ledger=%d cached=%d drift=%d paise", lb, bal, r.Drift)})

	pays, err := e.St.ListPayments(merchant, 200)
	if err != nil {
		return r, err
	}
	var unbalanced, missingLedger, stuck int
	for _, p := range pays {
		switch payment.Status(p.Status) {
		case payment.Success, payment.Refunded:
			legs, _ := e.St.LedgerByTxn(p.PaymentID)
			if !balanced(legs, p.AmountPaise) {
				if len(legs) == 0 {
					missingLedger++
				} else {
					unbalanced++
				}
			}
			if payment.Status(p.Status) == payment.Refunded {
				if rl, _ := e.St.LedgerByTxn("refund:" + p.PaymentID); !balanced(rl, p.AmountPaise) {
					missingLedger++
				}
			}
		case payment.Pending, payment.Created:
			if time.Since(p.UpdatedAt) > 30*time.Second {
				stuck++
			}
		}
	}
	r.Checks = append(r.Checks,
		Check{"every SUCCESS/REFUNDED payment has a balanced ledger transaction", missingLedger == 0 && unbalanced == 0,
			fmt.Sprintf("%d payments checked, %d missing ledger, %d unbalanced", len(pays), missingLedger, unbalanced)},
		Check{"no payment stuck in CREATED/PENDING > 30s", stuck == 0, fmt.Sprintf("%d stuck", stuck)})

	pos, err := e.St.ListPayouts(merchant, 200)
	if err != nil {
		return r, err
	}
	stuckPO := 0
	for _, p := range pos {
		s := payment.Status(p.Status)
		if (s == payment.PayoutQueued || s == payment.PayoutProcessing) && time.Since(p.UpdatedAt) > 60*time.Second {
			stuckPO++
		}
	}
	r.Checks = append(r.Checks, Check{"no payout stuck in QUEUED/PROCESSING > 60s", stuckPO == 0, fmt.Sprintf("%d stuck of %d", stuckPO, len(pos))})

	r.Healthy = true
	for _, c := range r.Checks {
		r.Healthy = r.Healthy && c.OK
	}
	return r, nil
}

func balanced(legs []store.LedgerEntry, amount int64) bool {
	var d, c int64
	for _, l := range legs {
		if l.Direction == "DEBIT" {
			d += l.AmountPaise
		} else {
			c += l.AmountPaise
		}
	}
	return len(legs) >= 2 && d == c && d == amount
}

// RepairBalance resets the cached balance to the ledger value (the ledger is the source of truth).
func (e *Engine) RepairBalance(merchant string) (int64, error) {
	lb, err := e.St.LedgerBalance(MerchantAcct(merchant))
	if err != nil {
		return 0, err
	}
	return lb, e.St.SetBalance(merchant, lb)
}

type BankRow struct {
	PayoutID    string `json:"payout_id"`
	Status      string `json:"status"`
	AmountPaise int64  `json:"amount_paise"`
}

type BankDiff struct {
	PayoutID string `json:"payout_id"`
	Result   string `json:"result"` // MATCHED | STATUS_MISMATCH | AMOUNT_MISMATCH | UNKNOWN_PAYOUT | MISSING_IN_BANK_FILE
	Detail   string `json:"detail"`
}

// ReconcileBankFile compares the bank's settlement file with our payout records.
func (e *Engine) ReconcileBankFile(merchant string, rows []BankRow) ([]BankDiff, error) {
	var out []BankDiff
	seen := map[string]bool{}
	for _, row := range rows {
		seen[row.PayoutID] = true
		p, err := e.St.GetPayout(row.PayoutID)
		if err != nil || p.MerchantID != merchant {
			out = append(out, BankDiff{row.PayoutID, "UNKNOWN_PAYOUT", "bank reports a payout we have no record of"})
			continue
		}
		switch {
		case p.AmountPaise != row.AmountPaise:
			out = append(out, BankDiff{row.PayoutID, "AMOUNT_MISMATCH", fmt.Sprintf("ours=%d bank=%d paise", p.AmountPaise, row.AmountPaise)})
		case p.Status != row.Status:
			out = append(out, BankDiff{row.PayoutID, "STATUS_MISMATCH", fmt.Sprintf("ours=%s bank=%s", p.Status, row.Status)})
		default:
			out = append(out, BankDiff{row.PayoutID, "MATCHED", ""})
		}
	}
	mine, err := e.St.ListPayouts(merchant, 200)
	if err != nil {
		return nil, err
	}
	for _, p := range mine {
		if payment.Status(p.Status) == payment.PayoutSuccess && !seen[p.PayoutID] {
			out = append(out, BankDiff{p.PayoutID, "MISSING_IN_BANK_FILE", "we marked SUCCESS but the bank file has no entry"})
		}
	}
	return out, nil
}
