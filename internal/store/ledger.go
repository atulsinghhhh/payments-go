package store

import (
	"math/rand"
	"time"

	"github.com/gocql/gocql"
)

type LedgerEntry struct {
	AccountID   string `json:"account_id"`
	Direction   string `json:"direction"`
	AmountPaise int64  `json:"amount_paise"`
}

// PostLedger writes all legs of one transaction in a single LOGGED batch. Keys are (txn_id, leg),
// so re-posting after a crash is an idempotent overwrite. Balance is enforced here, not trusted.
func (s *Store) PostLedger(txnID string, legs []LedgerEntry) error {
	var debit, credit int64
	for _, l := range legs {
		switch l.Direction {
		case "DEBIT":
			debit += l.AmountPaise
		case "CREDIT":
			credit += l.AmountPaise
		default:
			return errBad("bad direction " + l.Direction)
		}
	}
	if debit != credit || debit == 0 {
		return errBad("unbalanced txn " + txnID)
	}
	now := time.Now()
	b := s.s.NewBatch(gocql.LoggedBatch)
	for i, l := range legs {
		b.Query(`INSERT INTO payments.ledger_entries (account_id, txn_id, leg, direction, amount_paise, created_at) VALUES (?,?,?,?,?,?)`,
			l.AccountID, txnID, i, l.Direction, l.AmountPaise, now)
		b.Query(`INSERT INTO payments.ledger_by_txn (txn_id, leg, account_id, direction, amount_paise, created_at) VALUES (?,?,?,?,?,?)`,
			txnID, i, l.AccountID, l.Direction, l.AmountPaise, now)
	}
	return s.s.ExecuteBatch(b)
}

type errBad string

func (e errBad) Error() string { return string(e) }

func (s *Store) LedgerByTxn(txnID string) ([]LedgerEntry, error) {
	it := s.s.Query(`SELECT account_id, direction, amount_paise FROM payments.ledger_by_txn WHERE txn_id=?`, txnID).Iter()
	var out []LedgerEntry
	var e LedgerEntry
	for it.Scan(&e.AccountID, &e.Direction, &e.AmountPaise) {
		out = append(out, e)
	}
	return out, it.Close()
}

// LedgerBalance = credits - debits on an account (the source of truth for a merchant's money).
func (s *Store) LedgerBalance(account string) (int64, error) {
	it := s.s.Query(`SELECT direction, amount_paise FROM payments.ledger_entries WHERE account_id=?`, account).Iter()
	var bal, amt int64
	var dir string
	for it.Scan(&dir, &amt) {
		if dir == "CREDIT" {
			bal += amt
		} else {
			bal -= amt
		}
	}
	return bal, it.Close()
}

// ---------- spendable balance (optimistic CAS + dedupe markers) ----------

func (s *Store) GetBalance(merchant string) (avail, version int64, exists bool, err error) {
	err = s.s.Query(`SELECT available_paise, version FROM payments.merchant_balance WHERE merchant_id=?`, merchant).Scan(&avail, &version)
	if err == gocql.ErrNotFound {
		return 0, 0, false, nil
	}
	return avail, version, err == nil, err
}

// ApplyBalance applies delta exactly once per txnID. Crash windows fail toward "under-credit"
// for credits; reconciliation detects and repairs any drift against the ledger.
func (s *Store) ApplyBalance(merchant, txnID string, delta int64) error {
	applied, err := s.s.Query(`INSERT INTO payments.balance_applied (txn_id, merchant_id, delta_paise) VALUES (?,?,?) IF NOT EXISTS`,
		txnID, merchant, delta).MapScanCAS(map[string]interface{}{})
	if err != nil || !applied {
		return err // already applied (or error)
	}
	for i := 0; i < 50; i++ {
		avail, ver, exists, err := s.GetBalance(merchant)
		if err != nil {
			return err
		}
		if avail+delta < 0 {
			_ = s.s.Query(`DELETE FROM payments.balance_applied WHERE txn_id=?`, txnID).Exec()
			return ErrInsufficient
		}
		var ok bool
		if !exists {
			ok, err = s.s.Query(`INSERT INTO payments.merchant_balance (merchant_id, available_paise, version) VALUES (?,?,1) IF NOT EXISTS`,
				merchant, avail+delta).MapScanCAS(map[string]interface{}{})
		} else {
			ok, err = s.s.Query(`UPDATE payments.merchant_balance SET available_paise=?, version=? WHERE merchant_id=? IF version=?`,
				avail+delta, ver+1, merchant, ver).MapScanCAS(map[string]interface{}{})
		}
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		time.Sleep(time.Duration(rand.Intn(10)+1) * time.Millisecond) // contention backoff
	}
	return errBad("balance contention, retry")
}

// SetBalance overwrites the cached balance (used by reconciliation repair).
func (s *Store) SetBalance(merchant string, value int64) error {
	for i := 0; i < 20; i++ {
		_, ver, exists, err := s.GetBalance(merchant)
		if err != nil {
			return err
		}
		var ok bool
		if !exists {
			ok, err = s.s.Query(`INSERT INTO payments.merchant_balance (merchant_id, available_paise, version) VALUES (?,?,1) IF NOT EXISTS`,
				merchant, value).MapScanCAS(map[string]interface{}{})
		} else {
			ok, err = s.s.Query(`UPDATE payments.merchant_balance SET available_paise=?, version=? WHERE merchant_id=? IF version=?`,
				value, ver+1, merchant, ver).MapScanCAS(map[string]interface{}{})
		}
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
	}
	return errBad("balance contention")
}

// ---------- webhook outbox ----------

type Outbox struct {
	EventID       string    `json:"event_id"`
	MerchantID    string    `json:"merchant_id"`
	EventType     string    `json:"event_type"`
	Payload       string    `json:"payload"`
	Status        string    `json:"status"`
	Attempts      int       `json:"attempts"`
	NextAttemptAt time.Time `json:"next_attempt_at"`
	CreatedAt     time.Time `json:"created_at"`
	LastError     string    `json:"last_error,omitempty"`
}

// EnqueueOutbox is IF NOT EXISTS so a recovery re-drive never resets a delivered event.
func (s *Store) EnqueueOutbox(eventID, merchant, eventType, payload string) error {
	_, err := s.s.Query(`INSERT INTO payments.webhook_outbox (bucket, event_id, merchant_id, event_type, payload, attempts, next_attempt_at, status, created_at)
		VALUES (0,?,?,?,?,0,?,'PENDING',?) IF NOT EXISTS`, eventID, merchant, eventType, payload, time.Now(), time.Now()).MapScanCAS(map[string]interface{}{})
	return err
}

func (s *Store) scanOutbox(merchant string, onlyDue bool, limit int) ([]Outbox, error) {
	it := s.s.Query(`SELECT event_id, merchant_id, event_type, payload, attempts, next_attempt_at, status, created_at, last_error FROM payments.webhook_outbox WHERE bucket=0`).Iter()
	var out []Outbox
	var o Outbox
	var lastErr *string
	now := time.Now()
	for it.Scan(&o.EventID, &o.MerchantID, &o.EventType, &o.Payload, &o.Attempts, &o.NextAttemptAt, &o.Status, &o.CreatedAt, &lastErr) {
		if merchant != "" && o.MerchantID != merchant {
			continue
		}
		if onlyDue && !(o.Status == "PENDING" && !o.NextAttemptAt.After(now)) {
			continue
		}
		o.LastError = ""
		if lastErr != nil {
			o.LastError = *lastErr
		}
		out = append(out, o)
	}
	if err := it.Close(); err != nil {
		return nil, err
	}
	if !onlyDue {
		// newest first for the dashboard
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
		sortByCreatedDesc(out)
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) DueOutbox(limit int) ([]Outbox, error) { return s.scanOutbox("", true, limit) }
func (s *Store) ListOutbox(merchant string, limit int) ([]Outbox, error) {
	return s.scanOutbox(merchant, false, limit)
}

func (s *Store) MarkOutbox(eventID, status string, attempts int, next time.Time, lastErr string) error {
	return s.s.Query(`UPDATE payments.webhook_outbox SET status=?, attempts=?, next_attempt_at=?, last_error=? WHERE bucket=0 AND event_id=?`,
		status, attempts, next, lastErr, eventID).Exec()
}
