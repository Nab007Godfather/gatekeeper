// Package api exposes the rate limiter over HTTP.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Nab007Godfather/gatekeeper/internal/bucket"
	"github.com/Nab007Godfather/gatekeeper/internal/config"
	"github.com/Nab007Godfather/gatekeeper/internal/metrics"
)

type allowRequest struct {
	Key  string `json:"key"`
	Cost int64  `json:"cost"`
}

type allowResponse struct {
	Allowed      bool  `json:"allowed"`
	Remaining    int64 `json:"remaining"`
	RetryAfterMs int64 `json:"retry_after_ms"`
}

// Handler serves the HTTP API on top of a sharded limiter.
type Handler struct {
	Limiter *bucket.ShardedLimiter
	Cfg     config.Config
	Log     *slog.Logger
}

// Routes returns the API routes (/v1/allow, /healthz).
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/allow", h.allow)
	mux.HandleFunc("GET /healthz", h.health)
	return mux
}

func (h *Handler) allow(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		metrics.RequestLatency.Observe(time.Since(start).Seconds())
	}()

	// Body size guard.
	r.Body = http.MaxBytesReader(w, r.Body, 4<<10)

	var req allowRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		metrics.RequestsTotal.WithLabelValues("error").Inc()
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		metrics.RequestsTotal.WithLabelValues("error").Inc()
		http.Error(w, "request must contain exactly one json value", http.StatusBadRequest)
		return
	}
	if req.Cost == 0 {
		req.Cost = 1
	}
	if req.Cost < 1 || req.Cost > h.Cfg.DefaultCap {
		metrics.RequestsTotal.WithLabelValues("error").Inc()
		http.Error(w, "cost must be between 1 and capacity", http.StatusBadRequest)
		return
	}

	policy := bucket.Policy{
		Capacity:     h.Cfg.DefaultCap,
		RefillPerSec: h.Cfg.DefaultRefill,
	}

	ctx := r.Context()
	if h.Cfg.RedisTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, h.Cfg.RedisTimeout)
		defer cancel()
	}

	res, err := h.Limiter.Allow(ctx, req.Key, policy, req.Cost)
	if err != nil {
		if errors.Is(err, bucket.ErrInvalidRequest) {
			metrics.RequestsTotal.WithLabelValues("error").Inc()
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// An open breaker is counted by gatekeeper_breaker_rejected_total and
		// logged once when it opens; logging every fast-failed call would
		// flood the log while a shard is down.
		if !errors.Is(err, bucket.ErrShardUnavailable) {
			metrics.RedisErrorsTotal.Inc()
			h.Log.Error("redis error", "err", err, "key", req.Key)
		}
		if h.Cfg.FailurePolicy == config.FailClosed {
			metrics.RequestsTotal.WithLabelValues("error").Inc()
			http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
			return
		}
		metrics.FailOpenTotal.Inc()
		metrics.RequestsTotal.WithLabelValues("allowed").Inc()
		writeJSON(w, http.StatusOK, allowResponse{Allowed: true})
		return
	}

	if !res.Allowed {
		metrics.RequestsTotal.WithLabelValues("denied").Inc()
		if res.RetryAfterMs > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int((res.RetryAfterMs+999)/1000)))
		}
		writeJSON(w, http.StatusTooManyRequests, allowResponse{
			Allowed:      false,
			Remaining:    res.Remaining,
			RetryAfterMs: res.RetryAfterMs,
		})
		return
	}

	metrics.RequestsTotal.WithLabelValues("allowed").Inc()
	writeJSON(w, http.StatusOK, allowResponse{
		Allowed:      true,
		Remaining:    res.Remaining,
		RetryAfterMs: 0,
	})
}

func (h *Handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
		"time":   time.Now().UTC().Format(time.RFC3339),
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
