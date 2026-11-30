package engine

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"payments-go/internal/bank"
	"payments-go/internal/payment"
	"payments-go/internal/store"
)

type PayRequest struct {
	MerchantID  string
	OrderID     string
	AmountPaise int64
	CardLast4   string
	IdemKey     string
	SimCrash    bool
}

type PayResult struct {
	Payment  store.Payment
	Replayed bool
}

// StartPayment is the idempotent entry point. Flow:
//  1. claim the idempotency key (LWT) - duplicates replay the original result
//  2. lock the order ACTIVE->PAYING (LWT) - one live attempt per order
//  3. insert payment + pending marker, then Drive() through the state machine
func (e *Engine) StartPayment(r PayRequest) (*PayResult, *Err) {
	order, err := e.St.GetOrder(r.MerchantID, r.OrderID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, fail(404, "order not found")
	} else if err != nil {
		return nil, internal(err)
	}
	if order.AmountPaise != r.AmountPaise {
		return nil, fail(422, "amount does not match order")
	}

	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%s", r.OrderID, r.AmountPaise, r.CardLast4))))
	pid := NewID("pay")
	claimed, prevHash, prevPid, err := e.St.ClaimIdempotency(r.MerchantID, r.IdemKey, hash, pid)
	if err != nil {
		return nil, internal(err)
	}
	if !claimed {
		if prevHash != hash {
			return nil, fail(422, "Idempotency-Key reused with a different request")
		}
		p, ok := e.waitTerminal(prevPid)
		if !ok {
			return nil, fail(409, "original request still in progress")
		}
		return &PayResult{Payment: p, Replayed: true}, nil
	}

	locked, err := e.St.LockOrder(r.MerchantID, r.OrderID, pid)
	if err != nil {
		return nil, internal(err)
	}
	if !locked {
		_ = e.St.ReleaseIdempotency(r.MerchantID, r.IdemKey) // nothing happened; allow a clean retry
		return nil, fail(409, "order is not payable (already paid or a payment is in progress)")
	}

	now := time.Now()
	p := store.Payment{PaymentID: pid, MerchantID: r.MerchantID, OrderID: r.OrderID, AmountPaise: r.AmountPaise,
		Status: string(payment.Created), CardLast4: r.CardLast4, CreatedAt: now, UpdatedAt: now}
	if err := e.St.InsertPayment(p); err != nil {
		return nil, internal(err)
	}
	if err := e.St.AddPending("payment", pid, r.MerchantID); err != nil {
		return nil, internal(err)
	}

	if r.SimCrash && e.EnableChaos {
		// fault injection: die right after moving to PENDING. The sweeper must finish the job.
		_, _ = e.St.Transition(pid, string(payment.Created), string(payment.Pending), "")
		p.Status = string(payment.Pending)
		return &PayResult{Payment: p}, nil
	}
	final, derr := e.Drive(pid)
	if derr != nil {
		return nil, internal(derr)
	}
	return &PayResult{Payment: final}, nil
}

func (e *Engine) waitTerminal(pid string) (store.Payment, bool) {
	for i := 0; i < 30; i++ {
		p, err := e.St.GetPayment(pid)
		if err == nil && payment.Status(p.Status).Terminal() {
			return p, true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return store.Payment{}, false
}

// Drive advances a payment as far as it can. Every step is idempotent (CAS transitions, upsert
// ledger keys, IF NOT EXISTS outbox, deduped balance), so it is safe to call from the request
// path AND the sweeper concurrently or repeatedly after a crash.
func (e *Engine) Drive(pid string) (store.Payment, error) {
	p, err := e.St.GetPayment(pid)
	if err != nil {
		return p, err
	}
	if payment.Status(p.Status) == payment.Created {
		if _, err := e.St.Transition(pid, string(payment.Created), string(payment.Pending), ""); err != nil {
			return p, err
		}
		if p, err = e.St.GetPayment(pid); err != nil {
			return p, err
		}
	}
	if payment.Status(p.Status) == payment.Pending {
		ok, reason := bank.CardOutcome(p.AmountPaise, p.CardLast4)
		to := payment.Success
		if !ok {
			to = payment.Failed
		}
		if _, err := e.St.Transition(pid, string(payment.Pending), string(to), reason); err != nil {
			return p, err
		}
		if p, err = e.St.GetPayment(pid); err != nil {
			return p, err
		}
	}
	switch payment.Status(p.Status) {
	case payment.Success:
		err = e.completeSuccess(p)
	case payment.Failed:
		err = e.completeFailed(p)
	}
	if err != nil {
		return p, err
	}
	return p, nil
}

func event(typ string, p store.Payment) string {
	b, _ := json.Marshal(map[string]any{"event": typ, "payment_id": p.PaymentID, "order_id": p.OrderID,
		"amount_paise": p.AmountPaise, "status": p.Status, "failure_reason": p.FailureReason})
	return string(b)
}

func (e *Engine) completeSuccess(p store.Payment) error {
	legs := []store.LedgerEntry{
		{AccountID: AcctCustomerFunds, Direction: "DEBIT", AmountPaise: p.AmountPaise},
		{AccountID: MerchantAcct(p.MerchantID), Direction: "CREDIT", AmountPaise: p.AmountPaise},
	}
	if err := e.St.PostLedger(p.PaymentID, legs); err != nil {
		return err
	}
	if err := e.St.EnqueueOutbox("payment.success:"+p.PaymentID, p.MerchantID, "payment.success", event("payment.success", p)); err != nil {
		return err
	}
	if err := e.St.ApplyBalance(p.MerchantID, "pay:"+p.PaymentID, p.AmountPaise); err != nil {
		return err
	}
	if err := e.St.SetOrderStatus(p.MerchantID, p.OrderID, p.PaymentID, "PAID"); err != nil {
		return err
	}
	return e.St.DelPending("payment", p.PaymentID)
}

func (e *Engine) completeFailed(p store.Payment) error {
	if err := e.St.SetOrderStatus(p.MerchantID, p.OrderID, p.PaymentID, "ACTIVE"); err != nil { // order can be retried
		return err
	}
	if err := e.St.EnqueueOutbox("payment.failed:"+p.PaymentID, p.MerchantID, "payment.failed", event("payment.failed", p)); err != nil {
		return err
	}
	return e.St.DelPending("payment", p.PaymentID)
}

// Refund (full). Natural idempotency: the debit is deduped by txn id and SUCCESS->REFUNDED is a CAS.
func (e *Engine) Refund(merchant, pid string) (store.Payment, *Err) {
	p, err := e.St.GetPayment(pid)
	if err != nil || p.MerchantID != merchant {
		return p, fail(404, "payment not found")
	}
	switch payment.Status(p.Status) {
	case payment.Refunded:
		return p, nil // already refunded: same answer
	case payment.Success:
	default:
		return p, fail(409, "only SUCCESS payments can be refunded (status %s)", p.Status)
	}
	// reserve funds first (fail toward "merchant can't overspend")
	if err := e.St.ApplyBalance(merchant, "refund:"+pid, -p.AmountPaise); errors.Is(err, store.ErrInsufficient) {
		return p, fail(422, "merchant balance too low to refund; funds already paid out")
	} else if err != nil {
		return p, internal(err)
	}
	if _, err := e.St.Transition(pid, string(payment.Success), string(payment.Refunded), ""); err != nil {
		return p, internal(err)
	}
	legs := []store.LedgerEntry{
		{AccountID: MerchantAcct(merchant), Direction: "DEBIT", AmountPaise: p.AmountPaise},
		{AccountID: AcctCustomerFunds, Direction: "CREDIT", AmountPaise: p.AmountPaise},
	}
	if err := e.St.PostLedger("refund:"+pid, legs); err != nil {
		return p, internal(err)
	}
	p, _ = e.St.GetPayment(pid)
	if err := e.St.EnqueueOutbox("payment.refunded:"+pid, merchant, "payment.refunded", event("payment.refunded", p)); err != nil {
		return p, internal(err)
	}
	_ = e.St.SetOrderStatus(merchant, p.OrderID, pid, "REFUNDED")
	return p, nil
}

// SweepPayments finishes payments whose request died mid-flight. Runs in every instance; safe because Drive is idempotent.
func (e *Engine) SweepPayments(olderThan time.Duration) int {
	pend, err := e.St.ListPending("payment", olderThan)
	if err != nil {
		log.Printf("sweeper: %v", err)
		return 0
	}
	n := 0
	for _, w := range pend {
		if _, err := e.Drive(w.ID); err != nil {
			log.Printf("sweeper: drive %s: %v", w.ID, err)
			continue
		}
		log.Printf("sweeper: recovered payment %s", w.ID)
		n++
	}
	return n
}
