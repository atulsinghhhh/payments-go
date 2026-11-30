// loadtest: N workers each doing create-order + pay for a fixed duration; prints throughput and latency percentiles.
//
//	go run ./cmd/loadtest -c 32 -d 20s
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080", "server base url")
	key := flag.String("key", "test_key_1", "api key")
	conc := flag.Int("c", 32, "concurrent workers")
	dur := flag.Duration("d", 20*time.Second, "duration")
	flag.Parse()

	client := &http.Client{Timeout: 30 * time.Second}
	post := func(path string, hdr map[string]string, body any) (int, error) {
		b, _ := json.Marshal(body)
		req, _ := http.NewRequest("POST", *url+path, bytes.NewReader(b))
		req.Header.Set("x-api-key", *key)
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		r, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		r.Body.Close()
		return r.StatusCode, nil
	}

	var (
		mu       sync.Mutex
		lat      []time.Duration
		ok, errs atomic.Int64
		seq      atomic.Int64
	)
	end := time.Now().Add(*dur)
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(end) {
				n := seq.Add(1)
				oid := fmt.Sprintf("lt_%d_%d", start.UnixNano(), n)
				if c, err := post("/v1/orders", nil, map[string]any{"order_id": oid, "amount_paise": 10000}); err != nil || c != 201 {
					errs.Add(1)
					continue
				}
				t0 := time.Now()
				c, err := post("/v1/payments", map[string]string{"Idempotency-Key": oid}, map[string]any{"order_id": oid, "amount_paise": 10000, "card_last4": "4242"})
				d := time.Since(t0)
				if err != nil || c != 201 {
					errs.Add(1)
					continue
				}
				ok.Add(1)
				mu.Lock()
				lat = append(lat, d)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	el := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p := func(q float64) time.Duration {
		if len(lat) == 0 {
			return 0
		}
		return lat[int(float64(len(lat)-1)*q)]
	}
	fmt.Printf("workers=%d duration=%s\npayments ok=%d errors=%d\nthroughput=%.1f payments/s\nlatency p50=%s p95=%s p99=%s max=%s\n",
		*conc, el.Round(time.Millisecond), ok.Load(), errs.Load(), float64(ok.Load())/el.Seconds(), p(.5), p(.95), p(.99), p(1))
}
