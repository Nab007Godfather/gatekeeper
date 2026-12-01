package ring

import (
	"fmt"
	"math"
	"testing"
)

func TestDeterministic(t *testing.T) {
	a, b := New(150), New(150)
	for _, n := range []string{"r1", "r2", "r3"} {
		a.Add(n)
		b.Add(n)
	}
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("key-%d", i)
		if a.Get(k) != b.Get(k) {
			t.Fatalf("mismatch for %s: %s vs %s", k, a.Get(k), b.Get(k))
		}
	}
}

func TestEvenSpread(t *testing.T) {
	r := New(200)
	nodes := []string{"r1", "r2", "r3"}
	for _, n := range nodes {
		r.Add(n)
	}
	counts := map[string]int{}
	const N = 100_000
	for i := 0; i < N; i++ {
		counts[r.Get(fmt.Sprintf("k-%d", i))]++
	}
	expected := float64(N) / float64(len(nodes))
	for _, n := range nodes {
		dev := math.Abs(float64(counts[n])-expected) / expected
		if dev > 0.10 {
			t.Fatalf("node %s spread off by %.2f%% (%d vs %.0f)", n, dev*100, counts[n], expected)
		}
	}
}

func TestAddNodeMovesOnlyItsKeys(t *testing.T) {
	r := New(200)
	for _, n := range []string{"r1", "r2", "r3"} {
		r.Add(n)
	}
	const N = 10_000
	before := make(map[string]string, N)
	for i := 0; i < N; i++ {
		k := fmt.Sprintf("k-%d", i)
		before[k] = r.Get(k)
	}
	r.Add("r4")

	moved := 0
	for k, oldNode := range before {
		newNode := r.Get(k)
		if newNode != oldNode {
			moved++
			if newNode != "r4" {
				t.Fatalf("key %s moved to %s (not the new node)", k, newNode)
			}
		}
	}
	ratio := float64(moved) / float64(N)
	if ratio < 0.15 || ratio > 0.40 {
		t.Fatalf("moved %.2f%% of keys, want ~25%%", ratio*100)
	}
}

func TestRemoveNodeMovesOnlyItsKeys(t *testing.T) {
	r := New(200)
	for _, n := range []string{"r1", "r2", "r3"} {
		r.Add(n)
	}
	const N = 10_000
	before := make(map[string]string, N)
	for i := 0; i < N; i++ {
		k := fmt.Sprintf("k-%d", i)
		before[k] = r.Get(k)
	}
	r.Remove("r3")

	for k, oldNode := range before {
		newNode := r.Get(k)
		if oldNode == "r3" {
			if newNode == "r3" {
				t.Fatalf("key %s still on removed node", k)
			}
		} else if newNode != oldNode {
			t.Fatalf("key %s moved %s -> %s but shouldn't have", k, oldNode, newNode)
		}
	}
}
