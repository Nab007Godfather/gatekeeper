// Command gatekeeper serves the rate-limit HTTP API backed by sharded Redis.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	_ "net/http/pprof" // exposes /debug/pprof/ on the pprof server below
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/Nab007Godfather/gatekeeper/internal/api"
	"github.com/Nab007Godfather/gatekeeper/internal/bucket"
	"github.com/Nab007Godfather/gatekeeper/internal/config"
	"github.com/Nab007Godfather/gatekeeper/internal/ring"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	cfg, err := config.FromEnv()
	if err != nil {
		logger.Error("config", "err", err)
		os.Exit(1)
	}

	// Build one Redis client per shard and register it on the ring.
	limiters := make(map[string]*bucket.Limiter, len(cfg.RedisAddrs))
	r := ring.New(200)
	for _, addr := range cfg.RedisAddrs {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}
		rdb := redis.NewClient(&redis.Options{
			Addr:         addr,
			PoolSize:     100,
			MinIdleConns: 10,
			// Honour the per-request deadline set by the handler so a slow
			// shard trips the failure policy instead of stalling for seconds.
			ContextTimeoutEnabled: true,
			DialTimeout:           time.Second,
		})
		// Ping with a short timeout so a bad shard fails fast.
		l := bucket.New(rdb)
		pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := rdb.Ping(pingCtx).Err(); err != nil {
			logger.Warn("redis ping failed", "addr", addr, "err", err)
		} else if err := l.Preload(pingCtx); err != nil {
			logger.Warn("lua script preload failed", "addr", addr, "err", err)
		}
		cancel()
		limiters[addr] = l
		r.Add(addr)
	}
	if len(limiters) == 0 {
		logger.Error("no redis shards configured")
		os.Exit(1)
	}

	sharded := bucket.NewSharded(r, limiters)
	sharded.Cache = bucket.NewDenyCache(cfg.DenyCacheSize)
	sharded.Breakers = make(map[string]*bucket.Breaker, len(limiters))
	for addr := range limiters {
		sharded.Breakers[addr] = bucket.NewBreaker(addr, cfg.BreakerThreshold, cfg.BreakerCooldown)
	}

	handler := &api.Handler{
		Limiter: sharded,
		Cfg:     cfg,
		Log:     logger,
	}

	mux := http.NewServeMux()
	mux.Handle("/", handler.Routes())
	mux.Handle("/metrics", promhttp.Handler())

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadTimeout:       cfg.ReadTimeout,
		ReadHeaderTimeout: cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       60 * time.Second,
	}

	// pprof server (localhost by default; PPROF_ADDR="" disables it).
	pprofSrv := &http.Server{
		Addr:              cfg.PprofAddr,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if cfg.PprofAddr != "" {
		go func() {
			if err := pprofSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Warn("pprof server", "err", err)
			}
		}()
	}

	// Graceful shutdown on SIGINT/SIGTERM. ListenAndServe returns as soon as
	// Shutdown starts, so main must wait on shutdownDone for draining to finish.
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh

		logger.Info("shutting down")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = pprofSrv.Shutdown(ctx)
		for _, l := range limiters {
			_ = l.Close()
		}
	}()

	logger.Info("gatekeeper listening",
		"addr", cfg.HTTPAddr,
		"shards", len(limiters),
		"failure_policy", cfg.FailurePolicy,
		"deny_cache_size", cfg.DenyCacheSize,
		"breaker_threshold", cfg.BreakerThreshold,
		"breaker_cooldown", cfg.BreakerCooldown,
	)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server", "err", err)
		os.Exit(1)
	}
	<-shutdownDone
	logger.Info("shutdown complete")
}
