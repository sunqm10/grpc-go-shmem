/*
 *
 * Copyright 2026 gRPC authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package main

import "sort"

// maxSamples bounds the memory a single recorder can use. At 8 bytes per
// sample this caps one worker's buffer at 16 MiB. SHM at a 1-byte payload
// can retire tens of millions of operations in a 30-second window, so an
// unbounded slice is not an option.
const maxSamples = 2 << 20

// recorder accumulates per-operation latencies for one worker goroutine.
//
// Percentiles are computed from exact sorted samples, matching how
// benchmark/stats computes its own latency percentiles, rather than from
// bucketed histograms.
//
// When the buffer fills, it is decimated in place: every second sample is
// kept and the sampling stride doubles. This keeps the retained set evenly
// spread over the whole measurement window at every point in time, so the
// distribution is not biased toward the early part of the run the way a
// simple "stop recording when full" policy would be. The cost is that
// percentile estimates are drawn from a uniform subsample rather than the
// full population, which is accurate for p50/p90/p99 but will understate a
// rare extreme outlier.
type recorder struct {
	samples []int64 // nanoseconds
	stride  int64   // keep one sample every `stride` observations
	seen    int64   // observations since the last kept sample
}

func newRecorder() *recorder {
	return &recorder{samples: make([]int64, 0, 8192), stride: 1}
}

func (r *recorder) add(ns int64) {
	r.seen++
	if r.seen < r.stride {
		return
	}
	r.seen = 0
	r.samples = append(r.samples, ns)
	if len(r.samples) >= maxSamples {
		r.decimate()
	}
}

// decimate halves the retained sample set and doubles the stride.
func (r *recorder) decimate() {
	out := r.samples[:0]
	for i := 0; i < len(r.samples); i += 2 {
		out = append(out, r.samples[i])
	}
	r.samples = out
	r.stride *= 2
}

// latencyStats are the percentile fields of a result record, in microseconds.
type latencyStats struct {
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	Mean float64 `json:"mean"`
}

// summarize merges the per-worker recorders and computes percentiles.
//
// meanNs is passed in separately: it is computed from the exact total of all
// operations rather than from the retained subsample, so the reported mean is
// unaffected by decimation.
func summarize(recs []*recorder, meanNs float64) latencyStats {
	var all []int64
	for _, r := range recs {
		all = append(all, r.samples...)
	}
	if len(all) == 0 {
		return latencyStats{}
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })

	pick := func(q float64) float64 {
		// Nearest-rank percentile on the sorted sample.
		idx := int(q * float64(len(all)-1))
		if idx < 0 {
			idx = 0
		}
		if idx >= len(all) {
			idx = len(all) - 1
		}
		return float64(all[idx]) / 1000.0
	}
	return latencyStats{
		P50:  pick(0.50),
		P90:  pick(0.90),
		P99:  pick(0.99),
		Mean: meanNs / 1000.0,
	}
}

// median returns the median of xs, used to aggregate repetitions.
func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}
