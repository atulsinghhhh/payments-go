package api

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"sync/atomic"

	"payments-go/internal/engine"
	"payments-go/internal/store"
	"payments-go/internal/web"
)

type ctxKey struct{}

type Handler struct {
	E    *engine.Engine
	St   *store.Store
	Keys map[string]string // api key -> merchant id
	// sinkFail simulates a broken merchant endpoint so retries/backoff/DEAD are demonstrable
	sinkFail atomic.Bool
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", web.Handler())

	// merchant API (x-api-key)
	mux.HandleFunc("POST /v1/orders", h.auth(h.createOrder))
	mux.HandleFunc("POST /v1/payments", h.auth(h.createPayment))
	mux.HandleFunc("GET /v1/payments", h.auth(h.listPayments))
	mux.HandleFunc("GET /v1/payments/{id}", h.auth(h.getPayment))
	mux.HandleFunc("GET /v1/payments/{id}/ledger", h.auth(h.getLedger))
	mux.HandleFunc("GET /v1/payments/{id}/events", h.auth(h.getEvents))
	mux.HandleFunc("POST /v1/payments/{id}/refund", h.auth(h.refund))
	mux.HandleFunc("POST /v1/beneficiaries", h.auth(h.createBeneficiary))
	mux.HandleFunc("GET /v1/beneficiaries", h.auth(h.listBeneficiaries))
	mux.HandleFunc("POST /v1/payouts", h.auth(h.createPayouts))
	mux.HandleFunc("GET /v1/payouts", h.auth(h.listPayouts))
	mux.HandleFunc("GET /v1/webhooks", h.auth(h.listWebhooks))
	mux.HandleFunc("GET /v1/overview", h.auth(h.overview))
	mux.HandleFunc("GET /v1/reconcile", h.auth(h.reconcile))
	mux.HandleFunc("POST /v1/reconcile/bank-file", h.auth(h.bankFile))
	mux.HandleFunc("POST /v1/reconcile/repair", h.auth(h.repair))
	mux.HandleFunc("POST /v1/debug/corrupt-balance", h.auth(h.corruptBalance)) // demo: create drift to show reconcile

	// public hosted checkout (session token, no API key)
	mux.HandleFunc("GET /public/sessions/{sid}", h.getSession)
	mux.HandleFunc("POST /public/sessions/{sid}/pay", h.paySession)

	// demo webhook receiver
	mux.HandleFunc("POST /_debug/webhook-sink", h.sink)
	mux.HandleFunc("POST /_debug/sink-mode", func(w http.ResponseWriter, r *http.Request) {
		var b struct{ Fail bool }
		_ = json.NewDecoder(r.Body).Decode(&b)
		h.sinkFail.Store(b.Fail)
		writeJSON(w, 200, map[string]bool{"fail": b.Fail})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	return logRequests(mux)
}

func (h *Handler) sink(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if h.sinkFail.Load() {
		log.Printf("webhook sink: simulating failure for %s", r.Header.Get("X-Webhook-Id"))
		http.Error(w, "simulated outage", http.StatusServiceUnavailable)
		return
	}
	log.Printf("webhook received id=%s body=%s", r.Header.Get("X-Webhook-Id"), b)
	w.WriteHeader(http.StatusOK)
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.URL.Path) > 3 && r.URL.Path[:3] == "/v1" && r.Method != http.MethodGet {
			log.Printf("%s %s", r.Method, r.URL.Path)
		}
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		m, ok := h.Keys[r.Header.Get("x-api-key")]
		if !ok {
			writeErr(w, 401, "invalid api key")
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, m)))
	}
}

func merchant(r *http.Request) string { return r.Context().Value(ctxKey{}).(string) }

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeEngineErr(w http.ResponseWriter, e *engine.Err) { writeErr(w, e.Code, e.Msg) }

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}
