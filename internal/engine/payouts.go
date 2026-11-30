package engine

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"regexp"
	"sync"
	"time"

	"payments-go/internal/bank"
	"payments-go/internal/payment"
	"payments-go/internal/store"
)

var (
	ifscRe = regexp.MustCompile(`^[A-Z]{4}0[A-Z0-9]{6}$`)
	acctRe = regexp.MustCompile(`^[0-9]{9,18}$`)
)

func (e *Engine) AddBeneficiary(b store.Beneficiary) *Err {
	if b.BeneficiaryID == "" || b.Name == "" {
		return fail(400, "beneficiary_id and name required")
	}
	if !acctRe.MatchString(b.AccountNumber) {
		return fail(400, "account_number must be 9-18 digits")
	}
	if !ifscRe.MatchString(b.IFSC) {
		return fail(400, "ifsc must look like HDFC0001234")
	}
	ok, err := e.St.CreateBeneficiary(b)
	if err != nil {
		return internal(err)
	}
	if !ok {
		return fail(409, "beneficiary already exists")
	}
	return nil
}

type PayoutItem struct {
	TransferID    string `json:"transfer_id"`
	BeneficiaryID string `json:"beneficiary_id"`
	AmountPaise   int64  `json:"amount_paise"`
}

type PayoutResult struct {
	TransferID string        `json:"transfer_id"`
	Payout     *store.Payout `json:"payout,omitempty"`
	Error      string        `json:"error,omitempty"`
	Replayed   bool          `json:"replayed,omitempty"`
}

// SubmitPayouts accepts a batch; each item is independent (partial failure is normal) and
// idempotent on transfer_id, the same contract as real payout APIs.
func (e *Engine) SubmitPayouts(merchant string, items []PayoutItem) []PayoutResult {
	res := make([]PayoutResult, len(items))
	var wg sync.WaitGroup
	for i := range items {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res[i] = e.submitOne(merchant, items[i])
		}(i)
	}
	wg.Wait()
	return res
}

func (e *Engine) submitOne(merchant string, it PayoutItem) PayoutResult {
	r := PayoutResult{TransferID: it.TransferID}
	if it.TransferID == "" || it.AmountPaise <= 0 {
		r.Error = "transfer_id and positive amount_paise required"
		return r
	}
	if _, err := e.St.GetBeneficiary(merchant, it.BeneficiaryID); err != nil {
		r.Error = "beneficiary not found"
		return r
	}
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s|%d", it.BeneficiaryID, it.AmountPaise))))
	pid := NewID("po")
	claimed, prevHash, prevID, err := e.St.ClaimIdempotency(merchant, "payout:"+it.TransferID, hash, pid)
	if err != nil {
		r.Error = "store error"
		return r
	}
	if !claimed {
		if prevHash != hash {
			r.Error = "transfer_id reused with different details"
			return r
		}
		if p, err := e.St.GetPayout(prevID); err == nil {
			r.Payout, r.Replayed = &p, true
		} else {
			r.Error = "original request still in progress"
		}
		return r
	}

	now := time.Now()
	p := store.Payout{PayoutID: pid, MerchantID: merchant, TransferID: it.TransferID, BeneficiaryID: it.BeneficiaryID,
		AmountPaise: it.AmountPaise, Status: string(payment.PayoutQueued), CreatedAt: now, UpdatedAt: now}

	// reserve funds atomically against concurrent payouts/refunds (CAS on the balance row)
	if err := e.St.ApplyBalance(merchant, "payout:"+pid, -it.AmountPaise); err != nil {
		if errors.Is(err, store.ErrInsufficient) {
			p.Status, p.FailureReason = string(payment.PayoutFailed), "INSUFFICIENT_BALANCE"
			_ = e.St.InsertPayout(p)
			r.Payout = &p
			return r
		}
		r.Error = "store error"
		return r
	}
	if err := e.St.InsertPayout(p); err != nil {
		r.Error = "store error"
		return r
	}
	_ = e.St.AddPending("payout", pid, merchant)
	_ = e.St.PostLedger("payout:"+pid+":reserve", []store.LedgerEntry{
		{AccountID: MerchantAcct(merchant), Direction: "DEBIT", AmountPaise: it.AmountPaise},
		{AccountID: AcctInTransit, Direction: "CREDIT", AmountPaise: it.AmountPaise},
	})
	r.Payout = &p
	return r
}

// ProcessPayout moves one payout through the rail. Idempotent end-to-end, so a worker that dies
// mid-way is simply re-run by another worker after the visibility timeout.
func (e *Engine) ProcessPayout(id string) error {
	p, err := e.St.GetPayout(id)
	if err != nil {
		return err
	}
	if payment.Status(p.Status) == payment.PayoutQueued {
		if _, err := e.St.TransitionPayout(id, "QUEUED", "PROCESSING", ""); err != nil {
			return err
		}
		if p, err = e.St.GetPayout(id); err != nil {
			return err
		}
	}
	if payment.Status(p.Status) == payment.PayoutProcessing {
		ben, err := e.St.GetBeneficiary(p.MerchantID, p.BeneficiaryID)
		if err != nil {
			return err
		}
		ok, reason := bank.PayoutOutcome(ben.AccountNumber)
		to := "SUCCESS"
		if !ok {
			to = "FAILED"
		}
		if _, err := e.St.TransitionPayout(id, "PROCESSING", to, reason); err != nil {
			return err
		}
		if p, err = e.St.GetPayout(id); err != nil {
			return err
		}
	}
	switch payment.Status(p.Status) {
	case payment.PayoutSuccess:
		if err := e.St.PostLedger("payout:"+id+":settle", []store.LedgerEntry{
			{AccountID: AcctInTransit, Direction: "DEBIT", AmountPaise: p.AmountPaise},
			{AccountID: AcctBankSettle, Direction: "CREDIT", AmountPaise: p.AmountPaise},
		}); err != nil {
			return err
		}
	case payment.PayoutFailed:
		if err := e.St.PostLedger("payout:"+id+":reversal", []store.LedgerEntry{
			{AccountID: AcctInTransit, Direction: "DEBIT", AmountPaise: p.AmountPaise},
			{AccountID: MerchantAcct(p.MerchantID), Direction: "CREDIT", AmountPaise: p.AmountPaise},
		}); err != nil {
			return err
		}
		if err := e.St.ApplyBalance(p.MerchantID, "payout-reversal:"+id, p.AmountPaise); err != nil {
			return err
		}
	default:
		return nil
	}
	typ := "payout." + map[bool]string{true: "success", false: "failed"}[payment.Status(p.Status) == payment.PayoutSuccess]
	body := fmt.Sprintf(`{"event":%q,"payout_id":%q,"transfer_id":%q,"amount_paise":%d,"status":%q,"failure_reason":%q}`,
		typ, p.PayoutID, p.TransferID, p.AmountPaise, p.Status, p.FailureReason)
	if err := e.St.EnqueueOutbox(typ+":"+id, p.MerchantID, typ, body); err != nil {
		return err
	}
	return e.St.DelPending("payout", id)
}

// RunPayoutWorkers polls the pending-work table with a pool of workers. Multi-instance safe:
// the QUEUED->PROCESSING CAS decides who owns an item; stale PROCESSING items are retaken.
func (e *Engine) PayoutTick(workers int, staleAfter time.Duration) int {
	pend, err := e.St.ListPending("payout", 0)
	if err != nil {
		log.Printf("payout worker: %v", err)
		return 0
	}
	ch := make(chan string)
	var wg sync.WaitGroup
	var mu sync.Mutex
	done := 0
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range ch {
				if err := e.ProcessPayout(id); err != nil {
					log.Printf("payout %s: %v", id, err)
					continue
				}
				mu.Lock()
				done++
				mu.Unlock()
			}
		}()
	}
	for _, w := range pend {
		p, err := e.St.GetPayout(w.ID)
		if err != nil {
			continue
		}
		// skip fresh PROCESSING items another worker is plausibly still handling
		if payment.Status(p.Status) == payment.PayoutProcessing && time.Since(p.UpdatedAt) < staleAfter {
			continue
		}
		ch <- w.ID
	}
	close(ch)
	wg.Wait()
	return done
}
