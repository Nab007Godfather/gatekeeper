// Command loadgen drives load against gatekeeper nodes and reports throughput
// and latency percentiles, measured both client-side and server-side.
//
// Three load models are supported:
//
//   - closed loop (-rate=0): -workers goroutines send back-to-back requests.
//   - open loop (-rate>0): arrivals are scheduled at a fixed rate and served by
//     a pool of -workers goroutines; arrivals that find the queue full are dropped.
//   - virtual clients (-rate>0 -clients=N): N independent clients, each with its
//     own key and its own paced schedule (rate/N per client, random phase).
//     A slow response delays only that client's next send, and the delay is
//     charged to latency (measured from the scheduled send time).
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type allowReq struct {
	Key  string `json:"key"`
	Cost int64  `json:"cost"`
}

type stats struct {
	allowed   int64
	limited   int64
	errors    int64
	offered   int64
	dropped   int64
	attempted int64
}

type requestJob struct {
	scheduled time.Time
}

// serverHistogram is the cumulative gatekeeper_request_seconds histogram,
// summed over all targets: upper bound (seconds) -> cumulative count.
type serverHistogram map[float64]float64

const serverMetric = "gatekeeper_request_seconds_bucket"

func main() {
	var (
		targets  string
		mode     string
		duration time.Duration
		workers  int
		clients  int
		keyCount int
		hotKey   string
		rate     float64
	)
	flag.StringVar(&targets, "targets", "http://localhost:8081,http://localhost:8082,http://localhost:8083", "comma-separated gatekeeper URLs")
	flag.StringVar(&mode, "mode", "unique", "unique | hot | fresh (every request uses a never-seen key)")
	flag.DurationVar(&duration, "duration", 30*time.Second, "test duration")
	flag.IntVar(&workers, "workers", 50, "concurrent workers (closed/open loop)")
	flag.IntVar(&clients, "clients", 0, "virtual clients, each with its own key and schedule; requires -rate > 0")
	flag.IntVar(&keyCount, "keys", 100000, "number of unique keys (unique mode, worker models)")
	flag.StringVar(&hotKey, "hot-key", "hot:1", "key to hammer in hot mode")
	flag.Float64Var(&rate, "rate", 0, "total offered request rate per second; 0 uses closed-loop workers")
	flag.Parse()

	if duration <= 0 || workers <= 0 || keyCount <= 0 || clients < 0 || rate < 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
		fmt.Fprintln(os.Stderr, "duration, workers, and keys must be positive; clients and rate must be zero or positive")
		os.Exit(2)
	}
	if clients > 0 && rate == 0 {
		fmt.Fprintln(os.Stderr, "-clients requires -rate > 0")
		os.Exit(2)
	}
	if mode != "unique" && mode != "hot" && mode != "fresh" {
		fmt.Fprintln(os.Stderr, "mode must be unique, hot or fresh")
		os.Exit(2)
	}

	urls := splitComma(targets)
	if len(urls) == 0 {
		fmt.Fprintln(os.Stderr, "no targets")
		os.Exit(1)
	}

	conns := workers
	if clients > conns {
		conns = clients
	}
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        conns * len(urls),
			MaxIdleConnsPerHost: conns,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	var st stats
	// Actual span from the first request sent to the last response received,
	// so accuracy checks use the real window rather than the nominal duration.
	var firstSend, lastRecv atomic.Int64
	firstSend.Store(math.MaxInt64)
	// update atomically replaces v with x while better(x, current) holds.
	update := func(v *atomic.Int64, x int64, better func(a, b int64) bool) {
		for {
			cur := v.Load()
			if !better(x, cur) || v.CompareAndSwap(cur, x) {
				return
			}
		}
	}
	noteWindow := func(sent, recv time.Time) {
		update(&firstSend, sent.UnixNano(), func(a, b int64) bool { return a < b })
		update(&lastRecv, recv.UnixNano(), func(a, b int64) bool { return a > b })
	}
	var errMu sync.Mutex
	errSamples := map[string]int{}
	noteErr := func(msg string) {
		atomic.AddInt64(&st.errors, 1)
		errMu.Lock()
		if len(errSamples) < 20 || errSamples[msg] > 0 {
			errSamples[msg]++
		}
		errMu.Unlock()
	}
	doRequest := func(r *rand.Rand, key string, scheduled time.Time) (time.Duration, bool) {
		body, err := json.Marshal(allowReq{Key: key, Cost: 1})
		if err != nil {
			noteErr("marshal: " + err.Error())
			return 0, false
		}
		url := urls[r.Intn(len(urls))]

		atomic.AddInt64(&st.attempted, 1)
		sent := time.Now()
		resp, err := client.Post(url+"/v1/allow", "application/json", bytes.NewReader(body))
		if err != nil {
			noteErr(err.Error())
			return time.Since(scheduled), true
		}
		_, readErr := io.Copy(io.Discard, resp.Body)
		closeErr := resp.Body.Close()
		lat := time.Since(scheduled)
		noteWindow(sent, time.Now())
		if readErr != nil || closeErr != nil {
			noteErr(fmt.Sprintf("read body: %v / close: %v", readErr, closeErr))
			return lat, true
		}
		switch resp.StatusCode {
		case http.StatusOK:
			atomic.AddInt64(&st.allowed, 1)
		case http.StatusTooManyRequests:
			atomic.AddInt64(&st.limited, 1)
		default:
			noteErr("HTTP " + resp.Status)
		}
		return lat, true
	}

	before, scrapeErr := scrapeServer(client, urls)
	if scrapeErr != nil {
		fmt.Fprintf(os.Stderr, "warning: server metrics unavailable, server-side percentiles skipped: %v\n", scrapeErr)
	}

	var latency []time.Duration
	var started time.Time
	switch {
	case clients > 0:
		latency, started = runClients(clients, rate, duration, mode, hotKey, &st, doRequest)
	default:
		latency, started = runWorkers(workers, rate, duration, mode, hotKey, keyCount, &st, doRequest)
	}
	elapsed := time.Since(started)

	sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })
	p := func(q float64) time.Duration {
		if len(latency) == 0 {
			return 0
		}
		return latency[int(q*float64(len(latency)-1))]
	}

	// Server-side percentiles: request handling time inside gatekeeper,
	// excluding client scheduling and network hops.
	srv := map[float64]float64{}
	if scrapeErr == nil {
		after, err := scrapeServer(client, urls)
		if err != nil {
			fmt.Fprintf(os.Stderr, "warning: server metrics unavailable after run: %v\n", err)
		} else {
			for _, q := range []float64{0.5, 0.9, 0.99, 0.999} {
				srv[q] = histogramQuantile(q, before, after)
			}
		}
	}

	allowed := atomic.LoadInt64(&st.allowed)
	limited := atomic.LoadInt64(&st.limited)
	errors := atomic.LoadInt64(&st.errors)
	offered := atomic.LoadInt64(&st.offered)
	attempted := atomic.LoadInt64(&st.attempted)
	dropped := atomic.LoadInt64(&st.dropped)
	completed := allowed + limited
	throughputWindow := elapsed
	if rate > 0 {
		throughputWindow = duration
	}
	throughput := float64(completed) / throughputWindow.Seconds()
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	srvMs := func(q float64) float64 {
		if v, ok := srv[q]; ok {
			return v * 1000
		}
		return math.NaN()
	}

	fmt.Printf("mode=%s workers=%d clients=%d duration=%s elapsed=%s\n", mode, workers, clients, duration, elapsed.Round(time.Millisecond))
	fmt.Printf("allowed=%d limited=%d errors=%d offered=%d attempted=%d dropped=%d\n",
		allowed, limited, errors, offered, attempted, dropped)
	fmt.Printf("throughput=%.2f req/s\n", throughput)
	if w := lastRecv.Load() - firstSend.Load(); w > 0 {
		fmt.Printf("window_s=%.4f\n", float64(w)/1e9)
	}
	fmt.Printf("client-side: p50=%s p90=%s p99=%s p99.9=%s\n", p(0.50), p(0.90), p(0.99), p(0.999))
	if len(srv) > 0 {
		fmt.Printf("server-side: p50=%.3fms p90=%.3fms p99=%.3fms p99.9=%.3fms\n",
			srvMs(0.5), srvMs(0.9), srvMs(0.99), srvMs(0.999))
	}
	fmt.Printf("result mode=%s clients=%d rate_rps=%.2f offered=%d attempted=%d dropped=%d completed=%d errors=%d throughput_rps=%.2f p50_ms=%.3f p90_ms=%.3f p99_ms=%.3f p999_ms=%.3f server_p50_ms=%.3f server_p99_ms=%.3f server_p999_ms=%.3f\n",
		mode, clients, rate, offered, attempted, dropped, completed, errors, throughput,
		ms(p(0.50)), ms(p(0.90)), ms(p(0.99)), ms(p(0.999)),
		srvMs(0.5), srvMs(0.99), srvMs(0.999))
	for msg, n := range errSamples {
		fmt.Printf("error x%d: %s\n", n, msg)
	}
	if errors > 0 {
		os.Exit(1)
	}
}

type requestFunc func(r *rand.Rand, key string, scheduled time.Time) (time.Duration, bool)

// runWorkers implements the closed-loop (rate == 0) and open-loop models.
func runWorkers(workers int, rate float64, duration time.Duration, mode, hotKey string, keyCount int,
	st *stats, do requestFunc) ([]time.Duration, time.Time) {
	var jobs chan requestJob
	if rate > 0 {
		jobs = make(chan requestJob, workers*2)
	}
	perWorker := make([][]time.Duration, workers)
	var started, deadline time.Time
	var wg, ready sync.WaitGroup
	ready.Add(workers)
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(id)))
			ready.Done()
			<-start
			var lats []time.Duration
			seq := 0
			one := func(scheduled time.Time) {
				key := hotKey
				switch mode {
				case "unique":
					key = "key-" + strconv.Itoa(r.Intn(keyCount))
				case "fresh":
					key = "fresh-w" + strconv.Itoa(id) + "-" + strconv.Itoa(seq)
					seq++
				}
				if lat, ok := do(r, key, scheduled); ok {
					lats = append(lats, lat)
				}
			}
			if rate > 0 {
				for job := range jobs {
					one(job.scheduled)
				}
			} else {
				for time.Now().Before(deadline) {
					one(time.Now())
				}
			}
			perWorker[id] = lats
		}(i)
	}

	ready.Wait()
	started = time.Now()
	deadline = started.Add(duration)
	close(start)

	if rate > 0 {
		for seq := int64(0); ; seq++ {
			scheduled := started.Add(time.Duration(float64(seq) * float64(time.Second) / rate))
			if !scheduled.Before(deadline) {
				break
			}
			if wait := time.Until(scheduled); wait > 0 {
				time.Sleep(wait)
			}
			atomic.AddInt64(&st.offered, 1)
			select {
			case jobs <- requestJob{scheduled: scheduled}:
			default:
				atomic.AddInt64(&st.dropped, 1)
			}
		}
		close(jobs)
	}
	wg.Wait()
	return flatten(perWorker), started
}

// runClients implements the virtual-client model: each client owns a key and
// sends at rate/clients with a random phase so clients do not fire in lockstep.
func runClients(clients int, rate float64, duration time.Duration, mode, hotKey string,
	st *stats, do requestFunc) ([]time.Duration, time.Time) {
	interval := time.Duration(float64(clients) * float64(time.Second) / rate)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	perClient := make([][]time.Duration, clients)
	var wg, ready sync.WaitGroup
	ready.Add(clients)
	start := make(chan struct{})
	var started time.Time

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(id) + 1))
			key := hotKey
			if mode == "unique" {
				key = "client-" + strconv.Itoa(id)
			}
			phase := time.Duration(r.Int63n(int64(interval)))
			ready.Done()
			<-start
			deadline := started.Add(duration)
			lats := make([]time.Duration, 0, int(duration/interval)+1)
			seq := 0
			for next := started.Add(phase); next.Before(deadline); next = next.Add(interval) {
				if wait := time.Until(next); wait > 0 {
					time.Sleep(wait)
				}
				atomic.AddInt64(&st.offered, 1)
				if mode == "fresh" {
					key = "fresh-" + strconv.Itoa(id) + "-" + strconv.Itoa(seq)
					seq++
				}
				if lat, ok := do(r, key, next); ok {
					lats = append(lats, lat)
				}
			}
			perClient[id] = lats
		}(i)
	}

	ready.Wait()
	started = time.Now()
	close(start)
	wg.Wait()
	return flatten(perClient), started
}

func flatten(parts [][]time.Duration) []time.Duration {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	out := make([]time.Duration, 0, n)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// scrapeServer sums the request-latency histogram across all targets.
func scrapeServer(c *http.Client, urls []string) (serverHistogram, error) {
	h := serverHistogram{}
	for _, u := range urls {
		resp, err := c.Get(u + "/metrics")
		if err != nil {
			return nil, err
		}
		err = parseHistogram(resp.Body, h)
		_ = resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", u, err)
		}
	}
	if len(h) == 0 {
		return nil, fmt.Errorf("no %s series found", serverMetric)
	}
	return h, nil
}

// parseHistogram adds lines like `name_bucket{le="0.001"} 42` into h.
func parseHistogram(r io.Reader, h serverHistogram) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, serverMetric+"{") {
			continue
		}
		i := strings.Index(line, `le="`)
		if i < 0 {
			continue
		}
		rest := line[i+4:]
		j := strings.IndexByte(rest, '"')
		if j < 0 {
			continue
		}
		le, err := strconv.ParseFloat(rest[:j], 64)
		if err != nil {
			le = math.Inf(1) // "+Inf"
		}
		fields := strings.Fields(rest[j:])
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return err
		}
		h[le] += v
	}
	return sc.Err()
}

// histogramQuantile estimates quantile q of the requests observed between two
// scrapes, interpolating linearly inside a bucket as Prometheus does.
func histogramQuantile(q float64, before, after serverHistogram) float64 {
	bounds := make([]float64, 0, len(after))
	for le := range after {
		bounds = append(bounds, le)
	}
	sort.Float64s(bounds)
	counts := make([]float64, len(bounds))
	for i, le := range bounds {
		counts[i] = after[le] - before[le]
	}
	if len(counts) == 0 || counts[len(counts)-1] <= 0 {
		return math.NaN()
	}
	rank := q * counts[len(counts)-1]
	prevBound, prevCount := 0.0, 0.0
	for i, le := range bounds {
		if counts[i] >= rank {
			if math.IsInf(le, 1) {
				return prevBound // above the highest finite bucket
			}
			if counts[i] == prevCount {
				return le
			}
			return prevBound + (le-prevBound)*(rank-prevCount)/(counts[i]-prevCount)
		}
		prevBound, prevCount = le, counts[i]
	}
	return math.NaN()
}

func splitComma(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}
