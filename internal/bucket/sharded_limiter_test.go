package bucket

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Nab007Godfather/gatekeeper/internal/ring"
)

func TestShardedRoutesKeysToRingOwner(t *testing.T) {
	r := ring.New(100)
	limiters := map[string]*Limiter{}
	servers := map[string]*miniredis.Miniredis{}
	for i := 0; i < 3; i++ {
		mr := miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
		limiters[mr.Addr()] = New(rdb)
		servers[mr.Addr()] = mr
		r.Add(mr.Addr())
	}
	s := NewSharded(r, limiters)
	p := Policy{Capacity: 5, RefillPerSec: 1, TTL: time.Minute}
	ctx := context.Background()

	perShard := map[string]int{}
	for i := 0; i < 300; i++ {
		key := fmt.Sprintf("user:%d", i)
		if _, err := s.Allow(ctx, key, p, 1); err != nil {
			t.Fatal(err)
		}
		owner := r.Get(key)
		for addr, mr := range servers {
			if got, want := mr.Exists(key), addr == owner; got != want {
				t.Fatalf("key %s: exists on %s = %v, want %v", key, addr, got, want)
			}
		}
		perShard[owner]++
	}
	for addr := range servers {
		if perShard[addr] == 0 {
			t.Fatalf("shard %s received no keys", addr)
		}
	}
}

func TestShardedRejectsInvalidKeyBeforeRouting(t *testing.T) {
	s := NewSharded(ring.New(10), map[string]*Limiter{})
	_, err := s.Allow(context.Background(), "", Policy{Capacity: 1, RefillPerSec: 1, TTL: time.Minute}, 1)
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("want ErrInvalidRequest, got %v", err)
	}
}
