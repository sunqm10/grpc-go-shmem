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

import (
	"encoding/gob"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"

	"google.golang.org/grpc/benchmark/stats"
)

// This file converts the output of the stock gRPC benchmark harness
// (benchmark/benchmain, -resultFile) into the cross-language results.json
// contract, so the official-harness numbers sit next to this suite's numbers
// in the same shape.
//
// benchmain is run unmodified apart from its -transport flag. In particular
// its measurement methodology is left exactly as upstream ships it, and the
// places where that methodology differs from the contract are recorded in
// the output rather than corrected:
//
//   - Client and server share one process (makeClients calls StartServer
//     in-process). process_model is therefore "in_process".
//   - Warm-up is a fixed 10 calls per connection, not a timed window.
//   - CPU and RSS are not measured; those fields are null.
//   - Per-RPC latency is timed with time.Now(). On Windows that clock is
//     quantised to the system timer tick, so the harness's percentiles are
//     not meaningful there: a 3-second SHM 1 KiB unary run recorded 92.7% of
//     samples as exactly 0 ns and the rest at 0.5-2.8 ms. The percentile
//     fields are emitted as null on Windows. The mean is kept: quantisation
//     error averages out over many samples (and it agrees with this suite's
//     QPC-timed mean to within a few percent), as does TotalOps-derived
//     throughput.

// benchmainDoc mirrors document but with nullable measurement fields.
type benchmainDoc struct {
	Schema       string `json:"schema"`
	Lang         string `json:"lang"`
	Harness      string `json:"harness"`
	Commit       string `json:"commit"`
	Dirty        bool   `json:"dirty"`
	ImplDirty    bool   `json:"impl_dirty"`
	Toolchain    string `json:"toolchain"`
	OS           string `json:"os"`
	Arch         string `json:"arch"`
	CPU          string `json:"cpu"`
	Cores        int    `json:"cores"`
	Threads      int    `json:"threads"`
	Arm          string `json:"arm"`
	ProcessModel string `json:"process_model"`
	HostKind     string `json:"host_kind,omitempty"`
	HostNote     string `json:"host_note,omitempty"`

	LatencyPercentilesValid bool     `json:"latency_percentiles_valid"`
	MeasurementNotes        []string `json:"measurement_notes"`

	Runs []benchmainRun `json:"runs"`
}

type nullableLatency struct {
	P50  *float64 `json:"p50"`
	P90  *float64 `json:"p90"`
	P99  *float64 `json:"p99"`
	Mean float64  `json:"mean"`
}

type benchmainRun struct {
	Workload    string `json:"workload"`
	Transport   string `json:"transport"`
	PayloadByte int    `json:"payload_bytes"`
	Concurrency int    `json:"concurrency"`

	WarmupS     float64 `json:"warmup_s"`
	WarmupCalls int     `json:"warmup_calls"`
	DurationS   float64 `json:"duration_s"`
	Repetitions int     `json:"repetitions"`

	Latency nullableLatency `json:"latency_us"`

	ThroughputMBPerS         float64 `json:"throughput_mb_per_s"`
	ThroughputBothDirections bool    `json:"throughput_counts_both_directions"`

	CPUUsPerOp *float64 `json:"cpu_us_per_op"`
	RSSPeakMB  *float64 `json:"rss_peak_mb"`

	RingBytes         uint64 `json:"ring_bytes"`
	StreamWindowBytes int64  `json:"stream_window_bytes"`
	MaxFrameBytes     int    `json:"max_frame_bytes"`
	ShmImpl           string `json:"shm_impl,omitempty"`

	Ops        int64   `json:"ops"`
	AllocsOp   float64 `json:"allocs_per_op"`
	AllocBytes float64 `json:"alloc_bytes_per_op"`
}

// benchmainWarmupCalls is benchmain's hard-coded warmupCallCount.
const benchmainWarmupCalls = 10

// importBenchmain reads every gob result file matching pattern, takes the
// median across repetitions per cell, and writes a results.json document.
func importBenchmain(pattern, out, hostNote, cpuName string) error {
	files, err := filepath.Glob(pattern)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no files match %q", pattern)
	}
	sort.Strings(files)

	type cellKey struct {
		workload, transport string
		payload, conc       int
	}
	type agg struct {
		p50, p90, p99, mean, thr, allocs, allocB []float64
		ops                                      int64
		benchS                                   float64
	}
	cells := map[cellKey]*agg{}
	var order []cellKey
	var goVersion string

	for _, f := range files {
		fh, err := os.Open(f)
		if err != nil {
			return err
		}
		var results []stats.BenchResults
		err = gob.NewDecoder(fh).Decode(&results)
		fh.Close()
		if err != nil {
			return fmt.Errorf("decoding %s: %w", f, err)
		}
		for _, r := range results {
			if r.RunMode != "unary" && r.RunMode != "streaming" {
				continue // unconstrained is not part of the contract
			}
			if r.Features.ReqSizeBytes != r.Features.RespSizeBytes {
				continue // contract payloads are symmetric
			}
			if r.Data.TotalOps == 0 {
				continue
			}
			goVersion = r.GoVersion
			k := cellKey{r.RunMode, r.Features.Transport, r.Features.RespSizeBytes, r.Features.MaxConcurrentCalls}
			a, ok := cells[k]
			if !ok {
				a = &agg{}
				cells[k] = a
				order = append(order, k)
			}
			us := func(d interface{ Nanoseconds() int64 }) float64 { return float64(d.Nanoseconds()) / 1000 }
			secs := r.Features.BenchTime.Seconds()
			a.p50 = append(a.p50, us(r.Data.Fiftieth))
			a.p90 = append(a.p90, us(r.Data.Ninetieth))
			a.p99 = append(a.p99, us(r.Data.NinetyNinth))
			a.mean = append(a.mean, us(r.Data.Average))
			// Same definition as the rest of this suite: one direction,
			// MiB per second over the measured window.
			a.thr = append(a.thr, float64(r.Data.TotalOps)*float64(r.Features.RespSizeBytes)/secs/(1024*1024))
			a.allocs = append(a.allocs, r.Data.Allocs)
			a.allocB = append(a.allocB, r.Data.AllocedBytes)
			a.ops += int64(r.Data.TotalOps)
			a.benchS = secs
		}
	}

	sort.Slice(order, func(i, j int) bool {
		a, b := order[i], order[j]
		if a.transport != b.transport {
			return a.transport < b.transport
		}
		if a.workload != b.workload {
			return a.workload > b.workload // unary first
		}
		if a.payload != b.payload {
			return a.payload < b.payload
		}
		return a.conc < b.conc
	})

	pctValid := runtime.GOOS != "windows"
	notes := []string{
		"Stock benchmark/benchmain harness, unmodified except for the -transport flag.",
		"Client and server run in ONE process (benchmain makeClients); not the contract's separate-process model.",
		"Warm-up is benchmain's built-in 10 calls per connection, not a timed window; warmup_s is 0.",
		"CPU and RSS are not measured by benchmain; cpu_us_per_op and rss_peak_mb are null.",
		"Config arm is 'tuned' only: benchmain exposes no hook for the SHM flow-control overrides the 'fair' arm needs.",
		"No 4 MiB cells: 4194304 B payload + protobuf framing = 4194319 B exceeds gRPC's default 4 MiB max receive size, " +
			"which benchmain does not let you raise; every transport fails with ResourceExhausted.",
	}
	if !pctValid {
		notes = append(notes,
			"Windows: benchmain times each RPC with time.Now(), which is quantised to the system timer tick; "+
				"a 3 s SHM 1 KiB unary probe recorded 92.7% of samples as exactly 0 ns and the rest at 0.5-2.8 ms. "+
				"p50/p90/p99 are therefore null. Mean and throughput are retained (quantisation error averages out).")
	}

	doc := benchmainDoc{
		Schema:                  schemaVersion,
		Lang:                    "go",
		Harness:                 "benchmark/benchmain",
		Commit:                  gitCommit(),
		Dirty:                   gitDirty(),
		ImplDirty:               implDirty(),
		Toolchain:               goVersion,
		OS:                      runtime.GOOS,
		Arch:                    runtime.GOARCH,
		CPU:                     cpuName,
		Cores:                   physicalCores(runtime.NumCPU()),
		Threads:                 runtime.NumCPU(),
		Arm:                     "tuned",
		ProcessModel:            "in_process",
		HostKind:                detectHostKind(),
		HostNote:                hostNote,
		LatencyPercentilesValid: pctValid,
		MeasurementNotes:        notes,
	}
	if doc.CPU == "" {
		doc.CPU = detectCPU()
	}
	tuned, _ := profileByName("tuned")

	for _, k := range order {
		a := cells[k]
		g := effectiveGeometry(k.transport, tuned)
		lat := nullableLatency{Mean: median(a.mean)}
		if pctValid {
			p50, p90, p99 := median(a.p50), median(a.p90), median(a.p99)
			lat.P50, lat.P90, lat.P99 = &p50, &p90, &p99
		}
		impl := ""
		if k.transport == transportSHM {
			impl = implMono
		}
		doc.Runs = append(doc.Runs, benchmainRun{
			Workload:          k.workload,
			Transport:         k.transport,
			PayloadByte:       k.payload,
			Concurrency:       k.conc,
			WarmupS:           0,
			WarmupCalls:       benchmainWarmupCalls,
			DurationS:         a.benchS,
			Repetitions:       len(a.mean),
			Latency:           lat,
			ThroughputMBPerS:  median(a.thr),
			RingBytes:         g.ringBytes,
			StreamWindowBytes: g.streamWindowBytes,
			MaxFrameBytes:     g.maxFrameBytes,
			ShmImpl:           impl,
			Ops:               a.ops,
			AllocsOp:          median(a.allocs),
			AllocBytes:        median(a.allocB),
		})
	}

	buf, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(out, append(buf, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "wrote %s (%d cells from %d files)\n", out, len(doc.Runs), len(files))
	return nil
}
