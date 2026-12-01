// Package ring implements a consistent hash ring with virtual nodes.
package ring

import (
	"fmt"
	"sort"
	"sync"

	"github.com/cespare/xxhash/v2"
)

// Ring is a consistent hash ring with virtual nodes.
type Ring struct {
	mu       sync.RWMutex
	replicas int
	vnodes   []uint64
	owner    map[uint64]string
	nodes    map[string]struct{}
}

// New creates a ring with the given number of virtual nodes per physical node.
func New(replicas int) *Ring {
	if replicas <= 0 {
		replicas = 150
	}
	return &Ring{
		replicas: replicas,
		owner:    make(map[uint64]string),
		nodes:    make(map[string]struct{}),
	}
}

func hashKey(s string) uint64 { return xxhash.Sum64String(s) }

// Add inserts a physical node and its virtual nodes.
func (r *Ring) Add(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.nodes[node]; ok {
		return
	}
	r.nodes[node] = struct{}{}
	for i := 0; i < r.replicas; i++ {
		h := hashKey(fmt.Sprintf("%s#%d", node, i))
		r.vnodes = append(r.vnodes, h)
		r.owner[h] = node
	}
	sort.Slice(r.vnodes, func(i, j int) bool { return r.vnodes[i] < r.vnodes[j] })
}

// Remove deletes a physical node and all of its virtual nodes.
func (r *Ring) Remove(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.nodes[node]; !ok {
		return
	}
	delete(r.nodes, node)
	filtered := r.vnodes[:0]
	for _, h := range r.vnodes {
		if r.owner[h] == node {
			delete(r.owner, h)
			continue
		}
		filtered = append(filtered, h)
	}
	r.vnodes = filtered
}

// Get returns the node responsible for key, or "" if the ring is empty.
func (r *Ring) Get(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.vnodes) == 0 {
		return ""
	}
	h := hashKey(key)
	idx := sort.Search(len(r.vnodes), func(i int) bool { return r.vnodes[i] >= h })
	if idx == len(r.vnodes) {
		idx = 0
	}
	return r.owner[r.vnodes[idx]]
}

// Nodes returns a copy of the physical node names.
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.nodes))
	for n := range r.nodes {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
