// loadgen: closed-loop HTTP load generator for Blnk Core benchmarks.
// Each worker sends one request, waits for the response, records latency.
// Output: JSON summary on stdout.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	url      = flag.String("url", "http://localhost:5001", "server base URL")
	scenario = flag.String("scenario", "spread", "spread|hot-in|hot-out|world-hot|split|bulk")
	conc     = flag.Int("c", 8, "concurrent workers")
	dur      = flag.Duration("d", 30*time.Second, "measurement duration")
	warm     = flag.Duration("warmup", 3*time.Second, "warmup excluded from measurement")
	balFile  = flag.String("balances", "balances.json", "JSON list of balance ids")
	hot      = flag.String("hot", "", "hot balance id (hot-in/hot-out)")
	tag      = flag.String("tag", "r", "reference prefix, unique per run")
	skipQ    = flag.Bool("skip-queue", true, "skip_queue value")
	legs     = flag.Int("legs", 4, "split destinations or bulk items")
	queued   = flag.Bool("bulk-queued", false, "bulk: use queue (skip_queue=false)")
	out      = flag.String("out", "", "write summary JSON here too")
	seed     = flag.Int64("seed", 1, "rng seed")
)

type result struct {
	lat    time.Duration
	code   int
	status string
	at     time.Time
}

func main() {
	flag.Parse()
	raw, err := os.ReadFile(*balFile)
	if err != nil {
		panic(err)
	}
	var bals []string
	if err := json.Unmarshal(raw, &bals); err != nil {
		panic(err)
	}
	tr := &http.Transport{MaxIdleConns: 1000, MaxIdleConnsPerHost: 1000, MaxConnsPerHost: 0}
	client := &http.Client{Transport: tr, Timeout: 120 * time.Second}

	start := time.Now()
	measureFrom := start.Add(*warm)
	end := measureFrom.Add(*dur)
	var counter int64
	var wg sync.WaitGroup
	results := make([][]result, *conc)
	errs := make([]map[string]int, *conc)
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(*seed + int64(w)*7919))
			errs[w] = map[string]int{}
			for {
				now := time.Now()
				if !now.Before(end) {
					return
				}
				n := atomic.AddInt64(&counter, 1)
				path, body := build(rng, bals, n)
				t0 := time.Now()
				resp, err := client.Post(*url+path, "application/json", bytes.NewReader(body))
				code := 0
				status := ""
				if err != nil {
					status = "ERR:" + err.Error()
				} else {
					b, _ := io.ReadAll(resp.Body)
					resp.Body.Close()
					code = resp.StatusCode
					var m map[string]interface{}
					if json.Unmarshal(b, &m) == nil {
						if s, ok := m["status"].(string); ok {
							status = s
						}
						if e, ok := m["error"].(string); ok && code >= 300 {
							status = e
						}
					}
				}
				t1 := time.Now()
				if t0.Before(measureFrom) {
					continue
				}
				results[w] = append(results[w], result{lat: t1.Sub(t0), code: code, status: status, at: t1})
				if code < 200 || code >= 300 {
					k := fmt.Sprintf("%d %s", code, status)
					if len(k) > 160 {
						k = k[:160]
					}
					errs[w][k]++
				}
			}
		}(w)
	}
	wg.Wait()
	finished := time.Now()

	var lats []float64
	codes := map[string]int{}
	statuses := map[string]int{}
	errors := map[string]int{}
	var last time.Time
	for w := range results {
		for _, r := range results[w] {
			lats = append(lats, float64(r.lat.Microseconds())/1000.0)
			codes[fmt.Sprint(r.code)]++
			statuses[r.status]++
			if r.at.After(last) {
				last = r.at
			}
		}
		for k, v := range errs[w] {
			errors[k] += v
		}
	}
	sort.Float64s(lats)
	pct := func(p float64) float64 {
		if len(lats) == 0 {
			return 0
		}
		i := int(float64(len(lats)-1) * p)
		return lats[i]
	}
	ok := 0
	for c, n := range codes {
		if strings.HasPrefix(c, "2") {
			ok += n
		}
	}
	secs := (*dur).Seconds()
	sum := map[string]interface{}{
		"scenario": *scenario, "concurrency": *conc, "skip_queue": *skipQ, "legs": *legs,
		"tag": *tag, "duration_s": secs, "requests": len(lats), "ok": ok,
		"req_per_s": float64(len(lats)) / secs, "ok_per_s": float64(ok) / secs,
		"p50_ms": pct(0.50), "p95_ms": pct(0.95), "p99_ms": pct(0.99), "max_ms": pct(1),
		"codes": codes, "statuses": statuses, "errors": errors,
		"measure_start_unix": float64(measureFrom.UnixNano()) / 1e9,
		"measure_end_unix":   float64(end.UnixNano()) / 1e9,
		"last_response_unix": float64(last.UnixNano()) / 1e9,
		"finished_unix":      float64(finished.UnixNano()) / 1e9,
	}
	b, _ := json.Marshal(sum)
	fmt.Println(string(b))
	if *out != "" {
		os.WriteFile(*out, b, 0644)
	}
}

func pick(rng *rand.Rand, bals []string) (string, string) {
	i := rng.Intn(len(bals))
	j := rng.Intn(len(bals) - 1)
	if j >= i {
		j++
	}
	return bals[i], bals[j]
}

func txn(ref, src, dst string, amount int) map[string]interface{} {
	return map[string]interface{}{
		"amount": amount, "precision": 100, "reference": ref, "description": "bench",
		"currency": "USD", "source": src, "destination": dst, "allow_overdraft": true,
	}
}

func build(rng *rand.Rand, bals []string, n int64) (string, []byte) {
	ref := fmt.Sprintf("%s-%d", *tag, n)
	switch *scenario {
	case "spread", "hot-in", "hot-out", "world-hot":
		var s, d string
		switch *scenario {
		case "spread":
			s, d = pick(rng, bals)
		case "hot-in":
			s, _ = pick(rng, bals)
			d = *hot
		case "hot-out":
			_, d = pick(rng, bals)
			s = *hot
		case "world-hot":
			s = "@world"
			d = *hot
		}
		t := txn(ref, s, d, 1)
		t["skip_queue"] = *skipQ
		b, _ := json.Marshal(t)
		return "/transactions", b
	case "split":
		s, _ := pick(rng, bals)
		t := txn(ref, s, "", 1)
		delete(t, "destination")
		var ds []map[string]interface{}
		used := map[string]bool{s: true}
		for len(ds) < *legs {
			x := bals[rng.Intn(len(bals))]
			if used[x] {
				continue
			}
			used[x] = true
			ds = append(ds, map[string]interface{}{"identifier": x, "distribution": "left"})
			if len(ds) < *legs {
				ds[len(ds)-1]["distribution"] = fmt.Sprintf("%d%%", 100/(*legs))
			}
		}
		t["destinations"] = ds
		t["skip_queue"] = *skipQ
		b, _ := json.Marshal(t)
		return "/transactions", b
	case "bulk", "bulk-hot":
		var items []map[string]interface{}
		for i := 0; i < *legs; i++ {
			s, d := pick(rng, bals)
			if *scenario == "bulk-hot" {
				s = *hot // every item debits the hot balance
			}
			items = append(items, txn(fmt.Sprintf("%s-%d", ref, i), s, d, 1))
		}
		b, _ := json.Marshal(map[string]interface{}{
			"atomic": true, "skip_queue": !*queued, "transactions": items,
		})
		return "/transactions/bulk", b
	}
	panic("unknown scenario")
}
