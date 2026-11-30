// Package webhook delivers outbox events at-least-once, signed, with exponential backoff.
package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"

	"payments-go/internal/store"
)

const MaxAttempts = 5

func Sign(secret string, ts int64, body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(strconv.FormatInt(ts, 10) + "."))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}

// Backoff: 2s, 4s, 8s, 16s ...
func Backoff(attempt int) time.Duration { return time.Duration(1<<uint(attempt)) * time.Second }

func Run(ctx context.Context, st *store.Store, url, secret string) {
	client := &http.Client{Timeout: 5 * time.Second}
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		due, err := st.DueOutbox(50)
		if err != nil {
			log.Printf("outbox read: %v", err)
			continue
		}
		for _, ev := range due {
			attempts := ev.Attempts + 1
			derr := deliver(client, url, secret, ev)
			if derr == nil {
				_ = st.MarkOutbox(ev.EventID, "DELIVERED", attempts, time.Now(), "")
				continue
			}
			if attempts >= MaxAttempts {
				log.Printf("webhook %s -> DEAD after %d attempts: %v", ev.EventID, attempts, derr)
				_ = st.MarkOutbox(ev.EventID, "DEAD", attempts, time.Now(), derr.Error())
				continue
			}
			_ = st.MarkOutbox(ev.EventID, "PENDING", attempts, time.Now().Add(Backoff(attempts)), derr.Error())
		}
	}
}

func deliver(c *http.Client, url, secret string, ev store.Outbox) error {
	body := []byte(ev.Payload)
	ts := time.Now().Unix()
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Id", ev.EventID) // receiver dedupes on this (at-least-once)
	req.Header.Set("X-Webhook-Timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("X-Webhook-Signature", Sign(secret, ts, body))
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}
