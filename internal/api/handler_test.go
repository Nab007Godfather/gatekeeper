package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Nab007Godfather/gatekeeper/internal/bucket"
	"github.com/Nab007Godfather/gatekeeper/internal/config"
	"github.com/Nab007Godfather/gatekeeper/internal/ring"
)

func newTestServer(t *testing.T) http.Handler {
	t.Helper()
	h, _ := newTestServerWithPolicy(t, config.FailOpen)
	return h
}

func newTestServerWithPolicy(t *testing.T, fp config.FailurePolicy) (http.Handler, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	t.Cleanup(mr.Close)

	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	r := ring.New(50)
	r.Add(mr.Addr())

	sharded := bucket.NewSharded(r, map[string]*bucket.Limiter{
		mr.Addr(): bucket.New(rdb),
	})

	h := &Handler{
		Limiter: sharded,
		Cfg: config.Config{
			FailurePolicy: fp,
			DefaultCap:    2,
			DefaultRefill: 0.0001,
			RedisTimeout:  200 * time.Millisecond,
		},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return h.Routes(), mr
}

func doRequest(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/allow", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestAllowThenDeny(t *testing.T) {
	h := newTestServer(t)

	for i := 0; i < 2; i++ {
		rec := doRequest(t, h, `{"key":"u1","cost":1}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("attempt %d: %d %s", i, rec.Code, rec.Body)
		}
	}

	rec := doRequest(t, h, `{"key":"u1","cost":1}`)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("missing Retry-After header")
	}

	var body allowResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Allowed {
		t.Fatalf("expected allowed=false")
	}
}

func TestBadJSON(t *testing.T) {
	h := newTestServer(t)
	rec := doRequest(t, h, `not json`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

func TestRejectsMultipleJSONValues(t *testing.T) {
	h := newTestServer(t)
	rec := doRequest(t, h, `{"key":"u1"} {"key":"u2"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

func TestRejectsCostAboveCapacity(t *testing.T) {
	h := newTestServer(t)
	rec := doRequest(t, h, `{"key":"u1","cost":3}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

func TestBodyTooLarge(t *testing.T) {
	h := newTestServer(t)
	huge := bytes.Repeat([]byte("a"), 8<<10)
	body := `{"key":"` + string(huge) + `"}`
	rec := doRequest(t, h, body)
	if rec.Code != http.StatusBadRequest && rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("want 400/413, got %d", rec.Code)
	}
}

func TestHealthz(t *testing.T) {
	h := newTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
}

func TestRedisDownFailOpen(t *testing.T) {
	h, mr := newTestServerWithPolicy(t, config.FailOpen)
	mr.Close()
	rec := doRequest(t, h, `{"key":"u1"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("fail-open: want 200, got %d %s", rec.Code, rec.Body)
	}
}

func TestRedisDownFailClosed(t *testing.T) {
	h, mr := newTestServerWithPolicy(t, config.FailClosed)
	mr.Close()
	rec := doRequest(t, h, `{"key":"u1"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("fail-closed: want 503, got %d %s", rec.Code, rec.Body)
	}
}

func TestEmptyKeyIsBadRequest(t *testing.T) {
	h := newTestServer(t)
	rec := doRequest(t, h, `{"key":""}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

// With the breaker open, requests for the dead shard skip Redis entirely but
// still get the configured failure policy.
func TestBreakerOpenAppliesFailurePolicy(t *testing.T) {
	for _, tc := range []struct {
		fp   config.FailurePolicy
		want int
	}{
		{config.FailOpen, http.StatusOK},
		{config.FailClosed, http.StatusServiceUnavailable},
	} {
		t.Run(string(tc.fp), func(t *testing.T) {
			mr := miniredis.RunT(t)
			addr := mr.Addr()
			rdb := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
			t.Cleanup(func() { _ = rdb.Close() })
			r := ring.New(50)
			r.Add(addr)
			sharded := bucket.NewSharded(r, map[string]*bucket.Limiter{addr: bucket.New(rdb)})
			sharded.Breakers = map[string]*bucket.Breaker{addr: bucket.NewBreaker(addr, 2, time.Minute)}
			h := (&Handler{
				Limiter: sharded,
				Cfg: config.Config{FailurePolicy: tc.fp, DefaultCap: 2, DefaultRefill: 1,
					RedisTimeout: 200 * time.Millisecond},
				Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}).Routes()

			mr.Close()
			for i := 0; i < 5; i++ {
				if rec := doRequest(t, h, `{"key":"u1"}`); rec.Code != tc.want {
					t.Fatalf("request %d: want %d, got %d %s", i, tc.want, rec.Code, rec.Body)
				}
			}
			if got := sharded.Breakers[addr].State(); got != bucket.BreakerOpen {
				t.Fatalf("breaker state = %v, want open", got)
			}
		})
	}
}
