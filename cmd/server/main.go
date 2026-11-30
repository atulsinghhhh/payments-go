package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"payments-go/internal/api"
	"payments-go/internal/engine"
	"payments-go/internal/store"
	"payments-go/internal/webhook"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	st, err := store.Connect(strings.Split(env("CASSANDRA_HOSTS", "127.0.0.1"), ","))
	if err != nil {
		log.Fatalf("cassandra: %v", err)
	}
	defer st.Close()

	keys := map[string]string{}
	for _, kv := range strings.Split(env("MERCHANT_KEYS", "test_key_1:merchant_1"), ",") {
		if k, m, ok := strings.Cut(kv, ":"); ok {
			keys[k] = m
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go webhook.Run(ctx, st, env("WEBHOOK_URL", "http://localhost:8080/_debug/webhook-sink"), env("WEBHOOK_SECRET", "whsec_demo"))

	eng := &engine.Engine{St: st, EnableChaos: env("ENABLE_CHAOS", "1") == "1"}
	go background(ctx, eng)

	srv := &http.Server{Addr: ":8080", Handler: (&api.Handler{E: eng, St: st, Keys: keys}).Routes(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second}
	go func() {
		log.Println("listening on :8080")
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(sctx) // graceful: finish in-flight payments
}

// background runs the recovery sweeper and the payout worker pool. Every instance runs them;
// correctness comes from idempotent steps + CAS ownership, not from leader election.
func background(ctx context.Context, e *engine.Engine) {
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			e.SweepPayments(8 * time.Second)
			e.PayoutTick(8, 20*time.Second)
		}
	}
}
