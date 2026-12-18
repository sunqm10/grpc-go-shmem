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

	ConcurrencyModels                 map[string]string `json:"concurrency_models"`
	ClientsRingBytesAtHighConcurrency int               `json:"clients_ring_bytes_at_high_concurrency"`
	HighConcurrencyRule               string            `json:"high_concurrency_rule"`
	MaxMessageBytes                   int               `json:"max_message_bytes"`
	Spin                              map[string]any    `json:"spin"`
	SystemCPUMethod                   string            `json:"system_cpu_method"`
	SHMProfile                        map[string]any    `json:"shm_profile"`

	Runs             []run           `json:"runs"`
	Complete         bool            `json:"complete"`
	BlocksStartedUTC []string        `json:"blocks_started_utc"`
	Skipped          []string        `json:"skipped"`
	Remeasured       []remeasureNote `json:"remeasured"`

	// Round 4, shared with .NET: units, host quiescence, per-block baselines
	// and anchor cells.
	ThroughputUnit string         `json:"throughput_unit"`
	Quiescence     map[string]any `json:"quiescence"`
	Blocks         []blockNote    `json:"blocks"`

	// Go additions.
	SHMImpl           string   `json:"shm_impl"`
	ImplDirty         bool     `json:"impl_dirty"`
	HostKind          string   `json:"host_kind,omitempty"`
	HostNote          string   `json:"host_note,omitempty"`
	ClockResolutionNs float64  `json:"clock_resolution_ns,omitempty"`
	LeftoverSegments  []string `json:"leftover_segments"`
	BaseTag           string   `json:"base_tag"`
	CorePatched       bool     `json:"core_patched"`
	CorePatches       []string `json:"core_patches"`
}

// blockNote is one block's host check: the idle baseline sampled with no
// benchmark process running, and the anchor cell measured right after it.
type blockNote struct {
	Block             int         `json:"block"`
	UTC               string      `json:"utc"`
	BaselineBusyCores float64     `json:"baseline_busy_cores"`
	BaselineStealPct  *float64    `json:"baseline_steal_pct"`
	BaselineWindowS   float64     `json:"baseline_window_s"`
	BaselineWaitedS   float64     `json:"baseline_waited_s"`
	Anchor            *anchorNote `json:"anchor"`
}

// anchorNote is the anchor cell (equal arm, UDS unary 1 B c1 multiplexed) of
// a block. reference_p50_us is the first anchor of this results file (the
// preset's start); drift_pct = 100*(p50/reference-1).
type anchorNote struct {
	P50          float64 `json:"p50_us"`
	ReferenceP50 float64 `json:"reference_p50_us"`
	DriftPct     float64 `json:"drift_pct"`
	Flagged      bool    `json:"flagged"`
	Err          string  `json:"err,omitempty"`
}

type remeasureNote struct {
	UTC    string   `json:"utc"`
	Cells  []string `json:"cells"`
	Reason string   `json:"reason"`
}

type connectStats struct {
	Mode        string  `json:"mode"`
	Connections int     `json:"connections"`
	TotalMs     float64 `json:"total_ms"`
	P50Ms       float64 `json:"p50_ms"`
	P99Ms       float64 `json:"p99_ms"`
	MaxMs       float64 `json:"max_ms"`
	Measures    string  `json:"measures,omitempty"`
	// Time to connectivity READY only (Go addition).
	ReadyTotalMs float64 `json:"ready_total_ms"`
	ReadyP50Ms   float64 `json:"ready_p50_ms"`
	ReadyP99Ms   float64 `json:"ready_p99_ms"`
	ReadyMaxMs   float64 `json:"ready_max_ms"`
}

// connectMeasures is the connect block's "measures" text, the .NET harness's
// definition.
const connectMeasures = "Each connection's time is its first call (empty request and response): from starting the connection, all connections at once, to the completion of that call. ready_* stop at connectivity READY."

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

	// Round 4, shared with .NET (medians over repetitions; flags are the
	// union, refused counts the maximum).
	StealPct               *float64 `json:"steal_pct"`
	OtherBusyCores         float64  `json:"other_busy_cores"`
	BaselineBusyCores      float64  `json:"baseline_busy_cores"`
	AnchorDriftPct         *float64 `json:"anchor_drift_pct"`
	HostFlags              []string `json:"host_flags"`
	HostFlaggedReps        int      `json:"host_flagged_reps"`
	ClientThreads          *int     `json:"client_threads"`
	ServerThreads          *int     `json:"server_threads"`
	RefusedStreamsSent     *uint64  `json:"refused_streams_sent"`
	RefusedStreamsReceived *uint64  `json:"refused_streams_received"`

	// Go additions.
	SHMImpl           string         `json:"shm_impl,omitempty"`
	Ops               int64          `json:"ops"`
	RSSPeakMBClient   *float64       `json:"rss_peak_mb_client"`
	RSSPeakMBServer   *float64       `json:"rss_peak_mb_server"`
	Wake              map[string]any `json:"wake,omitempty"`
	RepetitionsDetail []repSummary   `json:"repetitions_detail"`
}

// repSummary keeps each repetition's numbers next to the median, including
// the host-quiescence evidence (shared with .NET).
type repSummary struct {
	P50   float64 `json:"p50_us"`
	P99   float64 `json:"p99_us"`
	RPS   float64 `json:"rps"`
	At    string  `json:"utc"`
	Block int     `json:"block"`

	SystemCPUPercent       float64        `json:"system_cpu_percent"`
	SystemCPUBusyCores     float64        `json:"system_cpu_busy_cores"`
	StealPct               *float64       `json:"steal_pct"`
	CPUUsPerOp             float64        `json:"cpu_us_per_op"`
	OtherBusyCores         float64        `json:"other_busy_cores"`
	BaselineBusyCores      float64        `json:"baseline_busy_cores"`
	AnchorDriftPct         *float64       `json:"anchor_drift_pct"`
	Flags                  []string       `json:"flags"`
	ClientThreads          *int           `json:"client_threads"`
	ServerThreads          *int           `json:"server_threads"`
	Wake                   map[string]any `json:"wake"`
	RefusedStreamsSent     *uint64        `json:"refused_streams_sent"`
	RefusedStreamsReceived *uint64        `json:"refused_streams_received"`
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

	// Round 4.
	StealPct               *float64 `json:"steal_pct"`
	RSSClientMB            float64  `json:"rss_client_mb"`
	RSSServerMB            float64  `json:"rss_server_mb"`
	ClientThreads          *int     `json:"client_threads"`
	ServerThreads          *int     `json:"server_threads"`
	RefusedStreamsSent     *uint64  `json:"refused_streams_sent"`
	RefusedStreamsReceived *uint64  `json:"refused_streams_received"`
}
