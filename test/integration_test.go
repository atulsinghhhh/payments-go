//go:build integration

// Run against a live server + Cassandra:  go test -tags integration ./test/ -v -count=1
package test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"
)

const base = "http://localhost:8080"

type resp struct {
	Code   int
	Body   map[string]any
	Replay bool
}

func call(t *testing.T, method, path string, hdr map[string]string, body any) resp {
	t.Helper()
	var rd *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req, _ := http.NewRequest(method, base+path, rd)
	req.Header.Set("x-api-key", "test_key_1")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	out := resp{Code: r.StatusCode, Replay: r.Header.Get("Idempotent-Replay") == "true"}
	_ = json.NewDecoder(r.Body).Decode(&out.Body)
	return out
}

func uniq(p string) string { return fmt.Sprintf("%s_%d", p, time.Now().UnixNano()) }

func newOrder(t *testing.T, paise int64) string {
	oid := uniq("ord")
	if r := call(t, "POST", "/v1/orders", nil, map[string]any{"order_id": oid, "amount_paise": paise}); r.Code != 201 {
		t.Fatalf("order: %d %v", r.Code, r.Body)
	}
	return oid
}

// pays an order successfully and returns payment id
func fund(t *testing.T, paise int64) string {
	oid := newOrder(t, paise)
	r := call(t, "POST", "/v1/payments", map[string]string{"Idempotency-Key": uniq("k")}, map[string]any{"order_id": oid, "amount_paise": paise, "card_last4": "4242"})
	if r.Code != 201 || r.Body["status"] != "SUCCESS" {
		t.Fatalf("fund: %d %v", r.Code, r.Body)
	}
	return r.Body["payment_id"].(string)
}

func available(t *testing.T) int64 {
	return int64(call(t, "GET", "/v1/overview", nil, nil).Body["available_paise"].(float64))
}

func TestConcurrentSameKeyChargesOnce(t *testing.T) {
	oid := newOrder(t, 50000)
	key := uniq("idem")
	before := available(t)
	var wg sync.WaitGroup
	ids := make(chan string, 100)
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := call(t, "POST", "/v1/payments", map[string]string{"Idempotency-Key": key}, map[string]any{"order_id": oid, "amount_paise": 50000, "card_last4": "4242"})
			if r.Code != 200 && r.Code != 201 {
				t.Errorf("unexpected %d %v", r.Code, r.Body)
				return
			}
			ids <- r.Body["payment_id"].(string)
		}()
	}
	wg.Wait()
	close(ids)
	set := map[string]bool{}
	for id := range ids {
		set[id] = true
	}
	if len(set) != 1 {
		t.Fatalf("want exactly 1 payment, got %d", len(set))
	}
	if got := available(t) - before; got != 50000 {
		t.Fatalf("merchant credited %d paise, want exactly 50000", got)
	}
}

func TestKeyReuseWithDifferentBodyRejected(t *testing.T) {
	oid := newOrder(t, 10000)
	key := uniq("idem")
	call(t, "POST", "/v1/payments", map[string]string{"Idempotency-Key": key}, map[string]any{"order_id": oid, "amount_paise": 10000, "card_last4": "4242"})
	r := call(t, "POST", "/v1/payments", map[string]string{"Idempotency-Key": key}, map[string]any{"order_id": oid, "amount_paise": 10000, "card_last4": "0002"})
	if r.Code != 422 {
		t.Fatalf("want 422, got %d", r.Code)
	}
}

func TestOrderCannotBePaidTwice(t *testing.T) {
	oid := newOrder(t, 20000)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, conflict := 0, 0
	for i := 0; i < 20; i++ { // different keys, same order
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := call(t, "POST", "/v1/payments", map[string]string{"Idempotency-Key": uniq("k")}, map[string]any{"order_id": oid, "amount_paise": 20000, "card_last4": "4242"})
			mu.Lock()
			defer mu.Unlock()
			if r.Code == 201 {
				ok++
			} else if r.Code == 409 {
				conflict++
			}
		}()
	}
	wg.Wait()
	if ok != 1 || conflict != 19 {
		t.Fatalf("want 1 success + 19 conflicts, got %d / %d", ok, conflict)
	}
}

func TestDeclinedPaymentReleasesOrderForRetry(t *testing.T) {
	oid := newOrder(t, 30000)
	r := call(t, "POST", "/v1/payments", map[string]string{"Idempotency-Key": uniq("k")}, map[string]any{"order_id": oid, "amount_paise": 30000, "card_last4": "0002"})
	if r.Body["status"] != "FAILED" {
		t.Fatalf("want FAILED, got %v", r.Body)
	}
	r = call(t, "POST", "/v1/payments", map[string]string{"Idempotency-Key": uniq("k")}, map[string]any{"order_id": oid, "amount_paise": 30000, "card_last4": "4242"})
	if r.Body["status"] != "SUCCESS" {
		t.Fatalf("retry after decline should succeed, got %v", r.Body)
	}
}

func TestRefundIsIdempotentAndMovesMoneyOnce(t *testing.T) {
	pid := fund(t, 70000)
	before := available(t)
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); call(t, "POST", "/v1/payments/"+pid+"/refund", nil, nil) }()
	}
	wg.Wait()
	if got := before - available(t); got != 70000 {
		t.Fatalf("refund debited %d paise, want exactly 70000", got)
	}
	led := call(t, "GET", "/v1/payments/"+pid+"/ledger", nil, nil)
	if n := len(led.Body["refund_entries"].([]any)); n != 2 {
		t.Fatalf("want 2 refund ledger legs, got %d", n)
	}
}

func setupBens(t *testing.T) {
	for _, b := range [][]string{{"ben_good", "Good Co", "123456781234", "HDFC0001234"}, {"ben_bad", "Closed Co", "111111110000", "SBIN0000001"}} {
		call(t, "POST", "/v1/beneficiaries", nil, map[string]any{"beneficiary_id": b[0], "name": b[1], "account_number": b[2], "ifsc": b[3]})
	}
}

func waitPayouts(t *testing.T, ids map[string]bool, d time.Duration) map[string]map[string]any {
	deadline := time.Now().Add(d)
	for {
		r := call(t, "GET", "/v1/payouts?limit=200", nil, nil)
		got := map[string]map[string]any{}
		settled := 0
		for _, x := range r.Body["payouts"].([]any) {
			p := x.(map[string]any)
			if ids[p["transfer_id"].(string)] {
				got[p["transfer_id"].(string)] = p
				if s := p["status"]; s == "SUCCESS" || s == "FAILED" {
					settled++
				}
			}
		}
		if settled == len(ids) {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("payouts not settled in time: %d/%d", settled, len(ids))
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func TestPayoutsSettleFailAndReverse(t *testing.T) {
	setupBens(t)
	fund(t, 100000)
	before := available(t)
	good, bad := uniq("tg"), uniq("tb")
	call(t, "POST", "/v1/payouts", nil, map[string]any{"payouts": []map[string]any{
		{"transfer_id": good, "beneficiary_id": "ben_good", "amount_paise": 30000},
		{"transfer_id": bad, "beneficiary_id": "ben_bad", "amount_paise": 20000},
	}})
	got := waitPayouts(t, map[string]bool{good: true, bad: true}, 30*time.Second)
	if got[good]["status"] != "SUCCESS" || got[bad]["status"] != "FAILED" {
		t.Fatalf("unexpected statuses: %v / %v", got[good]["status"], got[bad]["status"])
	}
	// only the successful payout permanently leaves the balance; the failed one is reversed
	time.Sleep(time.Second)
	if d := before - available(t); d != 30000 {
		t.Fatalf("balance fell by %d, want 30000 (failed payout must be reversed)", d)
	}
}

func TestPayoutIdempotentOnTransferID(t *testing.T) {
	setupBens(t)
	fund(t, 100000)
	before := available(t)
	tid := uniq("t")
	item := map[string]any{"transfer_id": tid, "beneficiary_id": "ben_good", "amount_paise": 10000}
	for i := 0; i < 5; i++ {
		call(t, "POST", "/v1/payouts", nil, map[string]any{"payouts": []any{item}})
	}
	waitPayouts(t, map[string]bool{tid: true}, 30*time.Second)
	time.Sleep(time.Second)
	if d := before - available(t); d != 10000 {
		t.Fatalf("5 identical submits debited %d, want 10000", d)
	}
}

func TestConcurrentPayoutsCannotOverspend(t *testing.T) {
	setupBens(t)
	fund(t, 100000)
	a := available(t)
	amt := a/2 + 1 // any two together exceed the balance
	var items []map[string]any
	for i := 0; i < 8; i++ {
		items = append(items, map[string]any{"transfer_id": uniq("o"), "beneficiary_id": "ben_good", "amount_paise": amt})
	}
	r := call(t, "POST", "/v1/payouts", nil, map[string]any{"payouts": items})
	accepted := 0
	for _, x := range r.Body["results"].([]any) {
		p, _ := x.(map[string]any)["payout"].(map[string]any)
		if p != nil && p["status"] != "FAILED" {
			accepted++
		}
	}
	if accepted != 1 {
		t.Fatalf("balance %d, each payout %d: want exactly 1 accepted, got %d", a, amt, accepted)
	}
}

// Fault injection: the request "dies" after PENDING; the sweeper must finish it with exactly one ledger posting.
func TestCrashRecoveredBySweeper(t *testing.T) {
	oid := newOrder(t, 45000)
	before := available(t)
	r := call(t, "POST", "/v1/payments", map[string]string{"Idempotency-Key": uniq("k"), "X-Simulate-Crash": "true"}, map[string]any{"order_id": oid, "amount_paise": 45000, "card_last4": "4242"})
	if r.Code != 202 || r.Body["status"] != "PENDING" {
		t.Fatalf("want 202 PENDING, got %d %v", r.Code, r.Body)
	}
	pid := r.Body["payment_id"].(string)
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		if call(t, "GET", "/v1/payments/"+pid, nil, nil).Body["status"] == "SUCCESS" {
			time.Sleep(500 * time.Millisecond)
			if got := available(t) - before; got != 45000 {
				t.Fatalf("recovered payment credited %d, want 45000", got)
			}
			led := call(t, "GET", "/v1/payments/"+pid+"/ledger", nil, nil)
			if n := len(led.Body["entries"].([]any)); n != 2 {
				t.Fatalf("want 2 ledger legs, got %d", n)
			}
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatal("sweeper did not recover the payment")
}

func TestReconcileDetectsAndRepairsDrift(t *testing.T) {
	fund(t, 10000)
	call(t, "POST", "/v1/reconcile/repair", nil, nil)
	if r := call(t, "GET", "/v1/reconcile", nil, nil); r.Body["drift_paise"].(float64) != 0 {
		t.Fatalf("expected no drift after repair: %v", r.Body)
	}
	call(t, "POST", "/v1/debug/corrupt-balance", nil, nil)
	if r := call(t, "GET", "/v1/reconcile", nil, nil); r.Body["healthy"] != false || r.Body["drift_paise"].(float64) == 0 {
		t.Fatalf("drift not detected: %v", r.Body)
	}
	call(t, "POST", "/v1/reconcile/repair", nil, nil)
	if r := call(t, "GET", "/v1/reconcile", nil, nil); r.Body["drift_paise"].(float64) != 0 {
		t.Fatalf("repair failed: %v", r.Body)
	}
}

func TestWebhooksDelivered(t *testing.T) {
	pid := fund(t, 12000)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		r := call(t, "GET", "/v1/webhooks", nil, nil)
		for _, x := range r.Body["webhooks"].([]any) {
			w := x.(map[string]any)
			if w["event_id"] == "payment.success:"+pid && w["status"] == "DELIVERED" {
				return
			}
		}
		time.Sleep(time.Second)
	}
	t.Fatal("webhook not delivered")
}
