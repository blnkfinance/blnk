// setup: create a ledger and N balances, fund each with F minor units from @world (direct),
// write the balance ids to balances.json and the hot balance id to hot.txt.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

func post(url string, body interface{}) map[string]interface{} {
	b, _ := json.Marshal(body)
	var resp *http.Response
	var rb []byte
	for attempt := 0; ; attempt++ {
		var err error
		resp, err = http.Post(url, "application/json", bytes.NewReader(b))
		if err != nil {
			panic(err)
		}
		rb, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		// Fixture setup only: @world funding serializes on one lock; retry lock timeouts (423).
		if resp.StatusCode == 423 && attempt < 50 {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		break
	}
	if resp.StatusCode >= 300 {
		panic(fmt.Sprintf("%s -> %d %s", url, resp.StatusCode, rb))
	}
	var m map[string]interface{}
	json.Unmarshal(rb, &m)
	return m
}

func main() {
	url := flag.String("url", "http://localhost:5001", "")
	n := flag.Int("n", 2000, "balances")
	fund := flag.Int("fund", 100000000, "minor units to fund each balance")
	out := flag.String("out", "balances.json", "")
	hotOut := flag.String("hot-out", "hot.txt", "")
	flag.Parse()
	l := post(*url+"/ledgers", map[string]interface{}{"name": "bench"})
	lid := l["ledger_id"].(string)
	ids := make([]string, *n)
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i := 0; i < *n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			b := post(*url+"/balances", map[string]interface{}{"ledger_id": lid, "currency": "USD"})
			ids[i] = b["balance_id"].(string)
		}(i)
	}
	wg.Wait()
	hot := post(*url+"/balances", map[string]interface{}{"ledger_id": lid, "currency": "USD"})["balance_id"].(string)
	all := append(append([]string{}, ids...), hot)
	for i, id := range all {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, id string) {
			defer wg.Done()
			defer func() { <-sem }()
			post(*url+"/transactions", map[string]interface{}{
				"precise_amount": *fund, "precision": 100, "reference": fmt.Sprintf("fund-%s-%d", lid, i),
				"description": "fund", "currency": "USD", "source": "@world", "destination": id,
				"allow_overdraft": true, "skip_queue": true,
			})
		}(i, id)
	}
	wg.Wait()
	b, _ := json.Marshal(ids)
	os.WriteFile(*out, b, 0644)
	os.WriteFile(*hotOut, []byte(hot), 0644)
	fmt.Println(lid, len(ids), hot)
}
