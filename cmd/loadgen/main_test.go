package main

import (
	"math"
	"strings"
	"testing"
)

func TestParseHistogramSumsTargets(t *testing.T) {
	text := `# HELP gatekeeper_request_seconds HTTP allow request latency.
gatekeeper_request_seconds_bucket{le="0.0001"} 10
gatekeeper_request_seconds_bucket{le="0.0002"} 90
gatekeeper_request_seconds_bucket{le="+Inf"} 100
gatekeeper_request_seconds_sum 0.01
`
	h := serverHistogram{}
	for i := 0; i < 2; i++ {
		if err := parseHistogram(strings.NewReader(text), h); err != nil {
			t.Fatal(err)
		}
	}
	if h[0.0001] != 20 || h[0.0002] != 180 || h[math.Inf(1)] != 200 {
		t.Fatalf("unexpected histogram: %v", h)
	}
}

func TestHistogramQuantileUsesDelta(t *testing.T) {
	before := serverHistogram{0.001: 1000, 0.002: 1000, math.Inf(1): 1000}
	// 100 new requests: 50 under 1ms, 50 between 1ms and 2ms.
	after := serverHistogram{0.001: 1050, 0.002: 1100, math.Inf(1): 1100}

	if got := histogramQuantile(0.5, before, after); math.Abs(got-0.001) > 1e-12 {
		t.Fatalf("p50 = %v, want 0.001", got)
	}
	if got := histogramQuantile(0.99, before, after); math.Abs(got-0.00198) > 1e-9 {
		t.Fatalf("p99 = %v, want 0.00198", got)
	}
	if got := histogramQuantile(0.99, after, after); !math.IsNaN(got) {
		t.Fatalf("no new requests should give NaN, got %v", got)
	}
}
