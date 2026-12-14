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

// schemaVersion is fixed by the cross-language benchmark contract shared
// with the .NET implementation. Do not change it without changing both.
const schemaVersion = "grfc-g3-bench-v1"

// document is the top-level results.json object. One document is produced
// per (os, config arm) pair.
type document struct {
	Schema string `json:"schema"`
	Lang   string `json:"lang"`
	Commit string `json:"commit"`
	Dirty  bool   `json:"dirty"`
	// ImplDirty reports whether anything outside benchmark/ differs from
	// the cited commit. False means the measured transports are exactly
	// the snapshot named in Commit, even though Dirty is true because the
	// harness itself is not yet committed.
	ImplDirty    bool   `json:"impl_dirty"`
	Toolchain    string `json:"toolchain"`
	OS           string `json:"os"`
	Arch         string `json:"arch"`
	CPU          string `json:"cpu"`
	Cores        int    `json:"cores"`
	Threads      int    `json:"threads"`
	Arm          string `json:"arm"`
	ProcessModel string `json:"process_model"`

	// HostKind records whether the measurement ran on bare metal, a cloud
	// VM, or inside WSL2. Local-transport latency is dominated by
	// scheduler wake-up cost, which virtualisation changes materially, so
	// this must not be lost when the numbers are quoted.
	HostKind string `json:"host_kind,omitempty"`
	// HostNote is an operator-supplied free-text qualifier.
	HostNote string `json:"host_note,omitempty"`

	// ClockResolutionNs records the resolution of the clock used for
	// per-operation timing. Not part of the shared contract, but worth
	// carrying: on Windows the default Go monotonic clock is far too
	// coarse for these latencies and the suite substitutes QPC.
	ClockResolutionNs float64 `json:"clock_resolution_ns,omitempty"`

	Runs []run `json:"runs"`
}

// run is one matrix cell, aggregated across repetitions by median.
type run struct {
	Workload    string `json:"workload"`
	Transport   string `json:"transport"`
	PayloadByte int    `json:"payload_bytes"`
	Concurrency int    `json:"concurrency"`

	WarmupS     float64 `json:"warmup_s"`
	DurationS   float64 `json:"duration_s"`
	Repetitions int     `json:"repetitions"`

	Latency latencyStats `json:"latency_us"`

	ThroughputMBPerS float64 `json:"throughput_mb_per_s"`
	// ThroughputBothDirections records whether the throughput figure counts
	// bytes in both directions. It is always false here: these workloads are
	// symmetric (an N-byte request draws an N-byte response) and only the
	// response direction is counted, so the figure is the conservative one.
	ThroughputBothDirections bool `json:"throughput_counts_both_directions"`

	// CPUUsPerOp is the summed user+system CPU of the client and server
	// processes over the measurement window, divided by operations. It
	// therefore covers both sides of the RPC.
	CPUUsPerOp float64 `json:"cpu_us_per_op"`
	// RSSPeakMB is the larger of the client and server peak RSS.
	RSSPeakMB float64 `json:"rss_peak_mb"`

	RingBytes         uint64 `json:"ring_bytes"`
	StreamWindowBytes int64  `json:"stream_window_bytes"`
	MaxFrameBytes     int    `json:"max_frame_bytes"`

	// ShmImpl distinguishes the two implementations of the SHM transport
	// ("mono" or "plugin"). Empty for non-SHM transports. This is an
	// addition to the shared contract, not part of it; consumers that do
	// not know the field will ignore it.
	ShmImpl string `json:"shm_impl,omitempty"`

	// Ops is the total operations retired across the measurement window,
	// summed over repetitions. Reported for traceability.
	Ops int64 `json:"ops,omitempty"`
}

// cellResult is what a single `-role=cell` process prints: the measurement
// of one repetition of one matrix cell.
type cellResult struct {
	Ops          int64        `json:"ops"`
	ElapsedS     float64      `json:"elapsed_s"`
	Latency      latencyStats `json:"latency_us"`
	ThroughputMB float64      `json:"throughput_mb_per_s"`
	CPUUsPerOp   float64      `json:"cpu_us_per_op"`
	RSSPeakMB    float64      `json:"rss_peak_mb"`
	Err          string       `json:"err,omitempty"`
}
