package store

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gocql/gocql"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrInsufficient = errors.New("insufficient balance")
)

type Store struct{ s *gocql.Session }

// Connect retries because Cassandra takes a while to boot in Docker.
func Connect(hosts []string) (*Store, error) {
	var lastErr error
	for i := 0; i < 60; i++ {
		c := gocql.NewCluster(hosts...)
		c.Consistency = gocql.Quorum
		c.Timeout = 10 * time.Second
		c.ConnectTimeout = 10 * time.Second
		sess, err := c.CreateSession()
		if err == nil {
			for _, stmt := range SchemaStmts {
				if err := sess.Query(stmt).Exec(); err != nil {
					return nil, fmt.Errorf("schema: %w", err)
				}
			}
			return &Store{s: sess}, nil
		}
		lastErr = err
		time.Sleep(3 * time.Second)
	}
	return nil, lastErr
}

func (s *Store) Close() { s.s.Close() }

func notFound(err error) error {
	if errors.Is(err, gocql.ErrNotFound) {
		return ErrNotFound
	}
	return err
}

// ---------- orders & checkout sessions ----------

type Order struct {
	MerchantID  string    `json:"merchant_id"`
	OrderID     string    `json:"order_id"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	SessionID   string    `json:"session_id"`
	PaymentID   string    `json:"payment_id,omitempty"`
	AmountPaise int64     `json:"amount_paise"`
	CreatedAt   time.Time `json:"created_at"`
}

func (s *Store) CreateOrder(o Order) (bool, error) {
	applied, err := s.s.Query(`INSERT INTO payments.orders (merchant_id, order_id, amount_paise, currency, status, session_id, created_at)
		VALUES (?,?,?,?,?,?,?) IF NOT EXISTS`,
		o.MerchantID, o.OrderID, o.AmountPaise, o.Currency, "ACTIVE", o.SessionID, time.Now()).MapScanCAS(map[string]interface{}{})
	if err != nil || !applied {
		return applied, err
	}
	return true, s.s.Query(`INSERT INTO payments.sessions (session_id, merchant_id, order_id) VALUES (?,?,?)`,
		o.SessionID, o.MerchantID, o.OrderID).Exec()
}

func (s *Store) GetOrder(merchant, orderID string) (Order, error) {
	o := Order{MerchantID: merchant, OrderID: orderID}
	var pid, sid *string
	err := s.s.Query(`SELECT amount_paise, currency, status, session_id, payment_id, created_at FROM payments.orders WHERE merchant_id=? AND order_id=?`,
		merchant, orderID).Scan(&o.AmountPaise, &o.Currency, &o.Status, &sid, &pid, &o.CreatedAt)
	if sid != nil {
		o.SessionID = *sid
	}
	if pid != nil {
		o.PaymentID = *pid
	}
	return o, notFound(err)
}

func (s *Store) GetSession(sid string) (merchant, orderID string, err error) {
	err = s.s.Query(`SELECT merchant_id, order_id FROM payments.sessions WHERE session_id=?`, sid).Scan(&merchant, &orderID)
	return merchant, orderID, notFound(err)
}

// LockOrder moves ACTIVE -> PAYING for exactly one payment attempt at a time.
func (s *Store) LockOrder(merchant, orderID, paymentID string) (bool, error) {
	return s.s.Query(`UPDATE payments.orders SET status='PAYING', payment_id=? WHERE merchant_id=? AND order_id=? IF status='ACTIVE'`,
		paymentID, merchant, orderID).MapScanCAS(map[string]interface{}{})
}

// SetOrderStatus only applies if this payment still owns the order.
func (s *Store) SetOrderStatus(merchant, orderID, paymentID, status string) error {
	_, err := s.s.Query(`UPDATE payments.orders SET status=? WHERE merchant_id=? AND order_id=? IF payment_id=?`,
		status, merchant, orderID, paymentID).MapScanCAS(map[string]interface{}{})
	return err
}

// ---------- idempotency ----------

// ClaimIdempotency is the single arbiter for "who owns this key": a Paxos-backed LWT.
func (s *Store) ClaimIdempotency(merchant, key, hash, resourceID string) (claimed bool, prevHash, prevResource string, err error) {
	prev := map[string]interface{}{}
	applied, err := s.s.Query(`INSERT INTO payments.idempotency (merchant_id, idem_key, request_hash, resource_id)
		VALUES (?,?,?,?) IF NOT EXISTS`, merchant, key, hash, resourceID).MapScanCAS(prev)
	if err != nil {
		return false, "", "", err
	}
	if applied {
		return true, "", "", nil
	}
	h, _ := prev["request_hash"].(string)
	r, _ := prev["resource_id"].(string)
	return false, h, r, nil
}

func (s *Store) ReleaseIdempotency(merchant, key string) error {
	return s.s.Query(`DELETE FROM payments.idempotency WHERE merchant_id=? AND idem_key=?`, merchant, key).Exec()
}

// ---------- payments ----------

type Payment struct {
	PaymentID     string    `json:"payment_id"`
	MerchantID    string    `json:"merchant_id"`
	OrderID       string    `json:"order_id"`
	Status        string    `json:"status"`
	FailureReason string    `json:"failure_reason,omitempty"`
	CardLast4     string    `json:"card_last4,omitempty"`
	AmountPaise   int64     `json:"amount_paise"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func (s *Store) InsertPayment(p Payment) error {
	b := s.s.NewBatch(gocql.LoggedBatch)
	b.Query(`INSERT INTO payments.payments (payment_id, merchant_id, order_id, amount_paise, status, card_last4, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?)`, p.PaymentID, p.MerchantID, p.OrderID, p.AmountPaise, p.Status, p.CardLast4, p.CreatedAt, p.UpdatedAt)
	b.Query(`INSERT INTO payments.payments_by_merchant (merchant_id, created_at, payment_id) VALUES (?,?,?)`,
		p.MerchantID, p.CreatedAt, p.PaymentID)
	return s.s.ExecuteBatch(b)
}

func (s *Store) GetPayment(id string) (Payment, error) {
	p := Payment{PaymentID: id}
	var reason, card *string
	err := s.s.Query(`SELECT merchant_id, order_id, amount_paise, status, failure_reason, card_last4, created_at, updated_at FROM payments.payments WHERE payment_id=?`, id).
		Scan(&p.MerchantID, &p.OrderID, &p.AmountPaise, &p.Status, &reason, &card, &p.CreatedAt, &p.UpdatedAt)
	if reason != nil {
		p.FailureReason = *reason
	}
	if card != nil {
		p.CardLast4 = *card
	}
	return p, notFound(err)
}

// ListPayments returns the merchant's most recent payments (ids from the by-merchant table, rows fetched concurrently).
func (s *Store) ListPayments(merchant string, limit int) ([]Payment, error) {
	it := s.s.Query(`SELECT payment_id FROM payments.payments_by_merchant WHERE merchant_id=? LIMIT ?`, merchant, limit).Iter()
	var ids []string
	var id string
	for it.Scan(&id) {
		ids = append(ids, id)
	}
	if err := it.Close(); err != nil {
		return nil, err
	}
	out := make([]Payment, len(ids))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i, id := range ids {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, id string) {
			defer wg.Done()
			defer func() { <-sem }()
			out[i], _ = s.GetPayment(id)
		}(i, id)
	}
	wg.Wait()
	return out, nil
}

// Transition is a compare-and-set on status: if another writer moved it first, applied=false.
func (s *Store) Transition(id, from, to, reason string) (bool, error) {
	applied, err := s.s.Query(`UPDATE payments.payments SET status=?, failure_reason=?, updated_at=? WHERE payment_id=? IF status=?`,
		to, reason, time.Now(), id, from).MapScanCAS(map[string]interface{}{})
	if err != nil || !applied {
		return applied, err
	}
	return true, s.s.Query(`INSERT INTO payments.payment_events (payment_id, event_id, from_status, to_status, reason) VALUES (?,?,?,?,?)`,
		id, gocql.TimeUUID(), from, to, reason).Exec()
}

type PaymentEvent struct {
	At     time.Time `json:"at"`
	From   string    `json:"from"`
	To     string    `json:"to"`
	Reason string    `json:"reason,omitempty"`
}

func (s *Store) PaymentEvents(id string) ([]PaymentEvent, error) {
	it := s.s.Query(`SELECT event_id, from_status, to_status, reason FROM payments.payment_events WHERE payment_id=?`, id).Iter()
	var out []PaymentEvent
	var u gocql.UUID
	var from, to string
	var reason *string
	for it.Scan(&u, &from, &to, &reason) {
		e := PaymentEvent{At: u.Time(), From: from, To: to}
		if reason != nil {
			e.Reason = *reason
		}
		out = append(out, e)
	}
	return out, it.Close()
}

// ---------- pending work markers (recovery sweeper) ----------

type Pending struct {
	Kind, ID, MerchantID string
	Since                time.Time
}

func (s *Store) AddPending(kind, id, merchant string) error {
	return s.s.Query(`INSERT INTO payments.pending_work (kind, id, merchant_id, since) VALUES (?,?,?,?)`, kind, id, merchant, time.Now()).Exec()
}

func (s *Store) DelPending(kind, id string) error {
	return s.s.Query(`DELETE FROM payments.pending_work WHERE kind=? AND id=?`, kind, id).Exec()
}

func (s *Store) ListPending(kind string, olderThan time.Duration) ([]Pending, error) {
	it := s.s.Query(`SELECT id, merchant_id, since FROM payments.pending_work WHERE kind=?`, kind).Iter()
	var out []Pending
	var p Pending
	cutoff := time.Now().Add(-olderThan)
	for it.Scan(&p.ID, &p.MerchantID, &p.Since) {
		if p.Since.Before(cutoff) {
			q := p
			q.Kind = kind
			out = append(out, q)
		}
	}
	return out, it.Close()
}

func (s *Store) CountPending(kind string) int {
	var n int
	_ = s.s.Query(`SELECT COUNT(*) FROM payments.pending_work WHERE kind=?`, kind).Scan(&n)
	return n
}
