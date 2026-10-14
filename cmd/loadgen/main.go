package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type allowReq struct {
	Key  string `json:"key"`
	Cost int64  `json:"cost"`
}

type stats struct {
	allowed int64
	limited int64
	errors  int64
}

func main() {
	var (
		targets    string
		mode       string
		duration   time.Duration
		workers    int
		keyCount   int
		hotKey     string
	)
	flag.StringVar(&targets, "targets", "http://localhost:8081,http://localhost:8082,http://localhost:8083", "comma-separated gatekeeper URLs")
	flag.StringVar(&mode, "mode", "unique", "unique | hot")
	flag.DurationVar(&duration, "duration", 30*time.Second, "test duration")
	flag.IntVar(&workers, "workers", 50, "concurrent workers")
	flag.IntVar(&keyCount, "keys", 100000, "number of unique keys")
	flag.StringVar(&hotKey, "hot-key", "hot:1", "key to hammer in hot mode")
	flag.Parse()

	urls := splitComma(targets)
	if len(urls) == 0 {
		fmt.Fprintln(os.Stderr, "no targets")
		os.Exit(1)
	}

	var (
		st      stats
		latency []time.Duration
		mu      sync.Mutex
	)

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        1000,
			MaxIdleConnsPerHost: 1000,
		},
	}

	deadline := time.Now().Add(duration)
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(id)))
			for time.Now().Before(deadline) {
				var key string
				if mode == "hot" {
					key = hotKey
				} else {
					key = fmt.Sprintf("key-%d", r.Intn(keyCount))
				}

				body, _ := json.Marshal(allowReq{Key: key, Cost: 1})
				url := urls[r.Intn(len(urls))]

				start := time.Now()
				resp, err := client.Post(url+"/v1/allow", "application/json", bytes.NewReader(body))
				elapsed := time.Since(start)

				mu.Lock()
				latency = append(latency, elapsed)
				mu.Unlock()

				if err != nil {
					atomic.AddInt64(&st.errors, 1)
					continue
				}
				switch resp.StatusCode {
				case http.StatusOK:
					atomic.AddInt64(&st.allowed, 1)
				case http.StatusTooManyRequests:
					atomic.AddInt64(&st.limited, 1)
				default:
					atomic.AddInt64(&st.errors, 1)
				}
				resp.Body.Close()
			}
		}(i)
	}
	wg.Wait()

	sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })
	p := func(q float64) time.Duration {
		if len(latency) == 0 {
			return 0
		}
		idx := int(q * float64(len(latency)-1))
		return latency[idx]
	}

	fmt.Printf("mode=%s workers=%d duration=%s\n", mode, workers, duration)
	fmt.Printf("allowed=%d limited=%d errors=%d\n",
		atomic.LoadInt64(&st.allowed),
		atomic.LoadInt64(&st.limited),
		atomic.LoadInt64(&st.errors))
	fmt.Printf("p50=%s p90=%s p99=%s p99.9=%s\n",
		p(0.50), p(0.90), p(0.99), p(0.999))
}

func splitComma(s string) []string {
	var out []string
	for _, part := range bytes.Split([]byte(s), []byte(",")) {
		p := string(bytes.TrimSpace(part))
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}