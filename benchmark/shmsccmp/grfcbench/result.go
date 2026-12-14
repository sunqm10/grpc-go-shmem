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

// The results file. Field names, units and meanings follow the .NET
// implementation's results.json (grpc-dotnet-shm benchmark-shm,
// results/g3/<os>/official/<arm>/results.json) so the two languages can be
// compared cell by cell. Fields marked "Go addition" are new and do not
// change the meaning of any shared field.

const schemaVersion = "grfc-g3-bench-v1"

type document struct {
	Schema       string `json:"schema"`
	Lang         string `json:"lang"`
	Harness      string `json:"harness"`
	Commit       string `json:"commit"`
	Dirty        bool   `json:"dirty"`
	Toolchain    string `json:"toolchain"`
	OS           string `json:"os"`
	Arch         string `json:"arch"`
	CPU          string `json:"cpu"`
	Cores        int    `json:"cores"`
	Threads      int    `json:"threads"`
	Arm          string `json:"arm"`
	ProcessModel string `json:"process_model"`
	StartedUTC   string `json:"started_utc"`

	ConcurrencyModels                  map[string]string `json:"concurrency_models"`
	ClientsRingBytesAtHighConcurrency  int               `json:"clients_ring_bytes_at_high_concurrency"`
	HighConcurrencyRule                string            `json:"high_concurrency_rule"`
	MaxMessageBytes                    int               `json:"max_message_bytes"`
	Spin                               map[string]any    `json:"spin"`
	SystemCPUMethod                    string            `json:"system_cpu_method"`
	SHMProfile                         map[string]any    `json:"shm_profile"`

	Runs             []run         `json:"runs"`
	Complete         bool          `json:"complete"`
	BlocksStartedUTC []string      `json:"blocks_started_utc"`
	Skipped          []string      `json:"skipped"`
	Remeasured       []remeasureNote `json:"remeasured"`

	// Go additions.
	SHMImpl           string   `json:"shm_impl"`
	ImplDirty         bool     `json:"impl_dirty"`
	HostKind          string   `json:"host_kind,omitempty"`
	HostNote          string   `json:"host_note,omitempty"`
	ClockResolutionNs float64  `json:"clock_resolution_ns,omitempty"`
	LeftoverSegments  []string `json:"leftover_segments"`
}

type remeasureNote struct {
	UTC    string   `json:"utc"`
	Cells  []string `json:"cells"`
	Reason string   `json:"reason"`
}

type latencyStats struct {
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	Mean float64 `json:"mean"`
}

type connectStats struct {
	Mode        string  `json:"mode"`
	Connections int     `json:"connections"`
	TotalMs     float64 `json:"total_ms"`
	P50Ms       float64 `json:"p50_ms"`
	P99Ms       float64 `json:"p99_ms"`
	MaxMs       float64 `json:"max_ms"`
}

// run is one cell, median over repetitions.
type run struct {
	Workload         string `json:"workload"`
	Transport        string `json:"transport"`
	PayloadBytes     int    `json:"payload_bytes"`
	Concurrency      int    `json:"concurrency"`
	Arm              string `json:"arm"`
	ConcurrencyModel string `json:"concurrency_model"`
	Connections      int    `json:"connections"`
	SHMSingleStream  bool   `json:"shm_single_stream"`

	WarmupS     float64 `json:"warmup_s"`
	DurationS   float64 `json:"duration_s"`
	Repetitions int     `json:"repetitions"`

	Latency latencyStats `json:"latency_us"`

	ThroughputMBPerS         float64 `json:"throughput_mb_per_s"`
	ThroughputBothDirections bool    `json:"throughput_counts_both_directions"`
	RPS                      float64 `json:"rps"`

	CPUUsPerOp         *float64 `json:"cpu_us_per_op"`
	RSSPeakMB          *float64 `json:"rss_peak_mb"`
	SystemCPUPercent   float64  `json:"system_cpu_percent"`
	SystemCPUBusyCores float64  `json:"system_cpu_busy_cores"`

	RingBytes         uint64         `json:"ring_bytes"`
	StreamWindowBytes int            `json:"stream_window_bytes"`
	MaxFrameBytes     int            `json:"max_frame_bytes"`
	HTTP2             map[string]any `json:"http2"`
	Connect           connectStats   `json:"connect"`

	// Go additions.
	SHMImpl          string         `json:"shm_impl,omitempty"`
	Ops              int64          `json:"ops"`
	Wake             map[string]any `json:"wake,omitempty"`
	RepetitionsDetail []repSummary  `json:"repetitions_detail"`
}

// repSummary keeps each repetition's headline numbers next to the median.
type repSummary struct {
	P50   float64 `json:"p50_us"`
	P99   float64 `json:"p99_us"`
	RPS   float64 `json:"rps"`
	At    string  `json:"utc"`
	Block int     `json:"block"`
}

// cellResult is what one `-role=cell` process prints: one repetition of one
// transport of one cell.
type cellResult struct {
	Ops                int64          `json:"ops"`
	ElapsedS           float64        `json:"elapsed_s"`
	Latency            latencyStats   `json:"latency_us"`
	ThroughputMBPerS   float64        `json:"throughput_mb_per_s"`
	RPS                float64        `json:"rps"`
	CPUUsPerOp         float64        `json:"cpu_us_per_op"`
	RSSPeakMB          float64        `json:"rss_peak_mb"`
	SystemCPUPercent   float64        `json:"system_cpu_percent"`
	SystemCPUBusyCores float64        `json:"system_cpu_busy_cores"`
	Connect            connectStats   `json:"connect"`
	HTTP2              map[string]any `json:"http2"`
	StreamWindowBytes  int            `json:"stream_window_bytes"`
	MaxFrameBytes      int            `json:"max_frame_bytes"`
	Wake               map[string]any `json:"wake,omitempty"`
	FailedCalls        int64          `json:"failed_calls"`
	Err                string         `json:"err,omitempty"`
}
