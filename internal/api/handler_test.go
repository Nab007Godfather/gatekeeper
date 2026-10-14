package api

import (
	"bytes"
	"encoding/json"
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

// newTestServer wires a single-shard ShardedLimiter against miniredis.
func newTestServer(t *testing.T) http.Handler {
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
			FailurePolicy: config.FailOpen,
			DefaultCap:    2,
			DefaultRefill: 0.0001,
			DefaultTTL:    time.Minute,
		},
		Log: slog.Default(),
	}
	return h.Routes()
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