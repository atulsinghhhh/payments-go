package api

import (
	"net/http"
	"strconv"

	"payments-go/internal/engine"
	"payments-go/internal/payment"
	"payments-go/internal/store"
)

func (h *Handler) createOrder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OrderID     string `json:"order_id"`
		AmountPaise int64  `json:"amount_paise"`
	}
	if err := decode(w, r, &req); err != nil || req.OrderID == "" || req.AmountPaise <= 0 || req.AmountPaise > 10_00_00_000_00 {
		writeErr(w, 400, "order_id and amount_paise (1..10 crore rupees) required")
		return
	}
	sid := engine.NewID("sess")
	ok, err := h.St.CreateOrder(store.Order{MerchantID: merchant(r), OrderID: req.OrderID, AmountPaise: req.AmountPaise, Currency: "INR", SessionID: sid})
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	if !ok {
		writeErr(w, 409, "order already exists")
		return
	}
	writeJSON(w, 201, map[string]any{"order_id": req.OrderID, "amount_paise": req.AmountPaise, "currency": "INR",
		"payment_session_id": sid, "checkout_url": "/?checkout=" + sid})
}

type payBody struct {
	OrderID     string `json:"order_id"`
	AmountPaise int64  `json:"amount_paise"`
	CardLast4   string `json:"card_last4"`
}

func (h *Handler) createPayment(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 128 {
		writeErr(w, 400, "Idempotency-Key header required (max 128 chars)")
		return
	}
	var b payBody
	if err := decode(w, r, &b); err != nil || b.OrderID == "" || b.AmountPaise <= 0 {
		writeErr(w, 400, "order_id and positive amount_paise required")
		return
	}
	h.pay(w, r, merchant(r), b, key)
}

func (h *Handler) pay(w http.ResponseWriter, r *http.Request, m string, b payBody, key string) {
	res, e := h.E.StartPayment(engine.PayRequest{MerchantID: m, OrderID: b.OrderID, AmountPaise: b.AmountPaise,
		CardLast4: b.CardLast4, IdemKey: key, SimCrash: r.Header.Get("X-Simulate-Crash") == "true"})
	if e != nil {
		writeEngineErr(w, e)
		return
	}
	if res.Replayed {
		w.Header().Set("Idempotent-Replay", "true")
		writeJSON(w, 200, res.Payment)
		return
	}
	code := 201
	if res.Payment.Status == string(payment.Pending) {
		code = 202 // accepted; the recovery sweeper will complete it
	}
	writeJSON(w, code, res.Payment)
}

func (h *Handler) owned(w http.ResponseWriter, r *http.Request) (store.Payment, bool) {
	p, err := h.St.GetPayment(r.PathValue("id"))
	if err != nil || p.MerchantID != merchant(r) { // never leak other merchants' payments
		writeErr(w, 404, "payment not found")
		return p, false
	}
	return p, true
}

func (h *Handler) getPayment(w http.ResponseWriter, r *http.Request) {
	if p, ok := h.owned(w, r); ok {
		writeJSON(w, 200, p)
	}
}

func (h *Handler) listPayments(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if n <= 0 || n > 200 {
		n = 50
	}
	ps, err := h.St.ListPayments(merchant(r), n)
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, map[string]any{"payments": ps})
}

func (h *Handler) getLedger(w http.ResponseWriter, r *http.Request) {
	p, ok := h.owned(w, r)
	if !ok {
		return
	}
	legs, _ := h.St.LedgerByTxn(p.PaymentID)
	refund, _ := h.St.LedgerByTxn("refund:" + p.PaymentID)
	writeJSON(w, 200, map[string]any{"payment_id": p.PaymentID, "entries": legs, "refund_entries": refund})
}

func (h *Handler) getEvents(w http.ResponseWriter, r *http.Request) {
	p, ok := h.owned(w, r)
	if !ok {
		return
	}
	ev, err := h.St.PaymentEvents(p.PaymentID)
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, map[string]any{"events": ev})
}

func (h *Handler) refund(w http.ResponseWriter, r *http.Request) {
	p, e := h.E.Refund(merchant(r), r.PathValue("id"))
	if e != nil {
		writeEngineErr(w, e)
		return
	}
	writeJSON(w, 200, p)
}

// ---- hosted checkout (public) ----

func (h *Handler) getSession(w http.ResponseWriter, r *http.Request) {
	m, oid, err := h.St.GetSession(r.PathValue("sid"))
	if err != nil {
		writeErr(w, 404, "session not found")
		return
	}
	o, err := h.St.GetOrder(m, oid)
	if err != nil {
		writeErr(w, 404, "order not found")
		return
	}
	writeJSON(w, 200, map[string]any{"order_id": o.OrderID, "amount_paise": o.AmountPaise, "currency": o.Currency, "status": o.Status, "merchant": m})
}

func (h *Handler) paySession(w http.ResponseWriter, r *http.Request) {
	m, oid, err := h.St.GetSession(r.PathValue("sid"))
	if err != nil {
		writeErr(w, 404, "session not found")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		writeErr(w, 400, "Idempotency-Key header required")
		return
	}
	var b struct {
		CardLast4 string `json:"card_last4"`
	}
	if err := decode(w, r, &b); err != nil {
		writeErr(w, 400, "bad body")
		return
	}
	o, err := h.St.GetOrder(m, oid)
	if err != nil {
		writeErr(w, 404, "order not found")
		return
	}
	h.pay(w, r, m, payBody{OrderID: oid, AmountPaise: o.AmountPaise, CardLast4: b.CardLast4}, key)
}
