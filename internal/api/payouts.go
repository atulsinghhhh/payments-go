package api

import (
	"net/http"
	"strconv"

	"payments-go/internal/engine"
	"payments-go/internal/store"
)

func (h *Handler) createBeneficiary(w http.ResponseWriter, r *http.Request) {
	var b store.Beneficiary
	if err := decode(w, r, &b); err != nil {
		writeErr(w, 400, "bad body")
		return
	}
	b.MerchantID = merchant(r)
	if e := h.E.AddBeneficiary(b); e != nil {
		writeEngineErr(w, e)
		return
	}
	writeJSON(w, 201, b)
}

func (h *Handler) listBeneficiaries(w http.ResponseWriter, r *http.Request) {
	bs, err := h.St.ListBeneficiaries(merchant(r))
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, map[string]any{"beneficiaries": bs})
}

func (h *Handler) createPayouts(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Payouts []engine.PayoutItem `json:"payouts"`
	}
	if err := decode(w, r, &req); err != nil || len(req.Payouts) == 0 || len(req.Payouts) > 100 {
		writeErr(w, 400, "payouts: 1..100 items required")
		return
	}
	writeJSON(w, 202, map[string]any{"results": h.E.SubmitPayouts(merchant(r), req.Payouts)})
}

func (h *Handler) listPayouts(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if n <= 0 || n > 200 {
		n = 50
	}
	ps, err := h.St.ListPayouts(merchant(r), n)
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, map[string]any{"payouts": ps})
}

func (h *Handler) listWebhooks(w http.ResponseWriter, r *http.Request) {
	o, err := h.St.ListOutbox(merchant(r), 50)
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, map[string]any{"webhooks": o})
}

func (h *Handler) overview(w http.ResponseWriter, r *http.Request) {
	m := merchant(r)
	bal, _, _, _ := h.St.GetBalance(m)
	ledger, _ := h.St.LedgerBalance(engine.MerchantAcct(m))
	ps, _ := h.St.ListPayments(m, 100)
	counts := map[string]int{}
	var volume int64
	for _, p := range ps {
		counts[p.Status]++
		if p.Status == "SUCCESS" {
			volume += p.AmountPaise
		}
	}
	pos, _ := h.St.ListPayouts(m, 100)
	pcounts := map[string]int{}
	for _, p := range pos {
		pcounts[p.Status]++
	}
	writeJSON(w, 200, map[string]any{
		"available_paise": bal, "ledger_paise": ledger, "success_volume_paise": volume,
		"payment_counts": counts, "payout_counts": pcounts,
		"pending_payments": h.St.CountPending("payment"), "pending_payouts": h.St.CountPending("payout"),
	})
}

func (h *Handler) reconcile(w http.ResponseWriter, r *http.Request) {
	rep, err := h.E.Reconcile(merchant(r))
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, rep)
}

func (h *Handler) bankFile(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Rows []engine.BankRow `json:"rows"`
	}
	if err := decode(w, r, &req); err != nil || len(req.Rows) == 0 {
		writeErr(w, 400, "rows required")
		return
	}
	d, err := h.E.ReconcileBankFile(merchant(r), req.Rows)
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, map[string]any{"results": d})
}

func (h *Handler) repair(w http.ResponseWriter, r *http.Request) {
	v, err := h.E.RepairBalance(merchant(r))
	if err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, map[string]any{"repaired_to_paise": v})
}

// demo only: skews the cached balance so reconciliation has something to find
func (h *Handler) corruptBalance(w http.ResponseWriter, r *http.Request) {
	if !h.E.EnableChaos {
		writeErr(w, 403, "chaos disabled")
		return
	}
	bal, _, _, _ := h.St.GetBalance(merchant(r))
	if err := h.St.SetBalance(merchant(r), bal+12345); err != nil {
		writeErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, map[string]any{"skewed_by_paise": 12345})
}
