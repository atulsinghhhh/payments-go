package store

import (
	"sync"
	"time"

	"github.com/gocql/gocql"
)

type Beneficiary struct {
	MerchantID    string    `json:"merchant_id"`
	BeneficiaryID string    `json:"beneficiary_id"`
	Name          string    `json:"name"`
	AccountNumber string    `json:"account_number"`
	IFSC          string    `json:"ifsc"`
	CreatedAt     time.Time `json:"created_at"`
}

func (s *Store) CreateBeneficiary(b Beneficiary) (bool, error) {
	return s.s.Query(`INSERT INTO payments.beneficiaries (merchant_id, beneficiary_id, name, account_number, ifsc, created_at) VALUES (?,?,?,?,?,?) IF NOT EXISTS`,
		b.MerchantID, b.BeneficiaryID, b.Name, b.AccountNumber, b.IFSC, time.Now()).MapScanCAS(map[string]interface{}{})
}

func (s *Store) GetBeneficiary(merchant, id string) (Beneficiary, error) {
	b := Beneficiary{MerchantID: merchant, BeneficiaryID: id}
	err := s.s.Query(`SELECT name, account_number, ifsc, created_at FROM payments.beneficiaries WHERE merchant_id=? AND beneficiary_id=?`, merchant, id).
		Scan(&b.Name, &b.AccountNumber, &b.IFSC, &b.CreatedAt)
	return b, notFound(err)
}

func (s *Store) ListBeneficiaries(merchant string) ([]Beneficiary, error) {
	it := s.s.Query(`SELECT beneficiary_id, name, account_number, ifsc, created_at FROM payments.beneficiaries WHERE merchant_id=?`, merchant).Iter()
	var out []Beneficiary
	b := Beneficiary{MerchantID: merchant}
	for it.Scan(&b.BeneficiaryID, &b.Name, &b.AccountNumber, &b.IFSC, &b.CreatedAt) {
		out = append(out, b)
	}
	return out, it.Close()
}

type Payout struct {
	PayoutID      string    `json:"payout_id"`
	MerchantID    string    `json:"merchant_id"`
	TransferID    string    `json:"transfer_id"`
	BeneficiaryID string    `json:"beneficiary_id"`
	Status        string    `json:"status"`
	FailureReason string    `json:"failure_reason,omitempty"`
	AmountPaise   int64     `json:"amount_paise"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func (s *Store) InsertPayout(p Payout) error {
	b := s.s.NewBatch(gocql.LoggedBatch)
	b.Query(`INSERT INTO payments.payouts (payout_id, merchant_id, transfer_id, beneficiary_id, amount_paise, status, failure_reason, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?)`, p.PayoutID, p.MerchantID, p.TransferID, p.BeneficiaryID, p.AmountPaise, p.Status, p.FailureReason, p.CreatedAt, p.UpdatedAt)
	b.Query(`INSERT INTO payments.payouts_by_merchant (merchant_id, created_at, payout_id) VALUES (?,?,?)`, p.MerchantID, p.CreatedAt, p.PayoutID)
	return s.s.ExecuteBatch(b)
}

func (s *Store) GetPayout(id string) (Payout, error) {
	p := Payout{PayoutID: id}
	var reason *string
	err := s.s.Query(`SELECT merchant_id, transfer_id, beneficiary_id, amount_paise, status, failure_reason, created_at, updated_at FROM payments.payouts WHERE payout_id=?`, id).
		Scan(&p.MerchantID, &p.TransferID, &p.BeneficiaryID, &p.AmountPaise, &p.Status, &reason, &p.CreatedAt, &p.UpdatedAt)
	if reason != nil {
		p.FailureReason = *reason
	}
	return p, notFound(err)
}

func (s *Store) TransitionPayout(id, from, to, reason string) (bool, error) {
	return s.s.Query(`UPDATE payments.payouts SET status=?, failure_reason=?, updated_at=? WHERE payout_id=? IF status=?`,
		to, reason, time.Now(), id, from).MapScanCAS(map[string]interface{}{})
}

func (s *Store) ListPayouts(merchant string, limit int) ([]Payout, error) {
	it := s.s.Query(`SELECT payout_id FROM payments.payouts_by_merchant WHERE merchant_id=? LIMIT ?`, merchant, limit).Iter()
	var ids []string
	var id string
	for it.Scan(&id) {
		ids = append(ids, id)
	}
	if err := it.Close(); err != nil {
		return nil, err
	}
	out := make([]Payout, len(ids))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i, id := range ids {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, id string) {
			defer wg.Done()
			defer func() { <-sem }()
			out[i], _ = s.GetPayout(id)
		}(i, id)
	}
	wg.Wait()
	return out, nil
}
