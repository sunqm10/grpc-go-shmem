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
	"bufio"
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/benchmark/stats"
)

// The official suite: the stock gRPC-Go benchmark harness, benchmark/benchmain,
// built as benchmark/benchmain/shmsc so it can also run the plugin. One
// repetition is one fresh benchmain process. benchmain runs its client and
// server in that one process (that is how the stock harness works); the
// cross-process measurement is grfcbench.
//
// What benchmain reports is used as is (latency percentiles from its own
// histogram, call count); the gRFC G3 options it gained (-warmupTime,
// -preconnect, -g3report, -maxMessageSize, -initialWindowSize,
// -initialConnWindowSize, -maxConcurrentStreams) are opt-in flags that leave
// its default behaviour unchanged.

func officialTransport(c cellConfig) string {
	if c.Transport == transportUDS {
		return "uds"
	}
	if c.Impl == implMono {
		return "shm"
	}
	return "shmsc"
}

func officialArgs(c cellConfig, resultFile string) []string {
	calls, conns := c.Concurrency, 1
	if c.Model == modelClients {
		calls, conns = 1, c.Concurrency
	}
	args := []string{
		"-transport=" + officialTransport(c),
		"-workloads=" + c.Workload,
		fmt.Sprintf("-reqSizeBytes=%d", c.Payload), fmt.Sprintf("-respSizeBytes=%d", c.Payload),
		fmt.Sprintf("-maxConcurrentCalls=%d", calls), fmt.Sprintf("-connections=%d", conns),
		fmt.Sprintf("-benchtime=%gs", c.DurationS), fmt.Sprintf("-warmupTime=%gs", c.WarmupS),
		"-latency=0s", "-kbps=0", "-mtu=0",
		fmt.Sprintf("-maxMessageSize=%d", maxMessageBytes),
		"-preconnect", "-g3report",
		"-resultFile=" + resultFile,
	}
	// Single-stream SHM in the clients model only (an explicit flag:
	// multiplexed c1 has the same calls and connections as clients c1 and
	// must stay multiplexed).
	if c.Transport == transportSHM && c.Impl == implPlugin && singleStream(c.Transport, c.Model) {
		args = append(args, "-shmscSingleStream")
	}
	// Equal arm: both transports limited to equalStreamsPerConn per
	// connection (the shmsc listener also declares it to its clients). The
	// default arm keeps benchmain's own server limit, calls+1 per connection.
	if c.Arm == armEqual {
		args = append(args, fmt.Sprintf("-maxConcurrentStreams=%d", equalStreamsPerConn))
	}
	if c.Transport == transportUDS && c.Arm == armEqual {
		args = append(args,
			fmt.Sprintf("-initialWindowSize=%d", profileStreamWindow),
			fmt.Sprintf("-initialConnWindowSize=%d", profileConnWindow))
	}
	return args
}

func runOfficialRep(ctx context.Context, o blockOpts, c cellConfig) cellResult {
	if o.Official == "" {
		return cellResult{Err: "no benchmain binary (-official)"}
	}
	resultFile := filepath.Join(os.TempDir(), c.Name+".gob")
	defer os.Remove(resultFile)
	budget := time.Duration((c.WarmupS+c.DurationS)*float64(time.Second)) + 10*time.Minute
	cctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	cmd := exec.CommandContext(cctx, o.Official, officialArgs(c, resultFile)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if i := strings.LastIndex(msg, "\n"); i >= 0 {
			msg = msg[i+1:]
		}
		return cellResult{Err: fmt.Sprintf("benchmain: %v: %s", err, msg)}
	}

	var res cellResult
	var window []string
	var counters *runtimeCounters
	var wakeLine []string
	fl := func(s string) float64 { v, _ := strconv.ParseFloat(s, 64); return v }
	sc := bufio.NewScanner(&stdout)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<20)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		switch {
		case len(f) == 10 && f[0] == "G3CONNECT":
			n, _ := strconv.Atoi(f[1])
			res.Connect = connectStats{Mode: "concurrent", Connections: n, TotalMs: fl(f[2]), P50Ms: fl(f[3]), P99Ms: fl(f[4]), MaxMs: fl(f[5]),
				Measures: connectMeasures, ReadyTotalMs: fl(f[6]), ReadyP50Ms: fl(f[7]), ReadyP99Ms: fl(f[8]), ReadyMaxMs: fl(f[9])}
		case len(f) == 8 && f[0] == "G3WINDOW" && f[1] == c.Workload:
			window = f
		case len(f) == 2 && f[0] == "G3SHM":
			var rc runtimeCounters
			if err := json.Unmarshal([]byte(f[1]), &rc); err != nil {
				return cellResult{Err: "benchmain G3SHM line: " + err.Error()}
			}
			counters = &rc
		case len(f) == 4 && f[0] == "G3WAKE":
			wakeLine = f
		}
	}
	if window == nil {
		return cellResult{Err: "benchmain printed no G3WINDOW line"}
	}
	if c.Transport == transportSHM && c.Impl == implPlugin && counters == nil {
		return cellResult{Err: "benchmain printed no G3SHM line"}
	}
	b, err := os.ReadFile(resultFile)
	if err != nil {
		return cellResult{Err: "benchmain result file: " + err.Error()}
	}
	var results []stats.BenchResults
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&results); err != nil {
		return cellResult{Err: "decoding benchmain result: " + err.Error()}
	}
	var r *stats.BenchResults
	for i := range results {
		if results[i].RunMode == c.Workload {
			r = &results[i]
		}
	}
	if r == nil || r.Data.TotalOps == 0 {
		return cellResult{Err: "benchmain reported no calls"}
	}
	busy := fl(window[3])
	procCPU := fl(window[4])
	elapsed := fl(window[5])
	if st := fl(window[6]); st >= 0 {
		res.StealPct = &st
	}
	if n, _ := strconv.Atoi(window[7]); n >= 0 {
		res.ClientThreads = &n // one process: client and server
	}
	us := func(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1000 }
	ops := int64(r.Data.TotalOps)
	res.Ops = ops
	res.ElapsedS = elapsed
	res.Latency = latencyStats{P50: us(r.Data.Fiftieth), P90: us(r.Data.Ninetieth), P99: us(r.Data.NinetyNinth), Mean: us(r.Data.Average)}
	res.RPS = float64(ops) / elapsed
	res.ThroughputMBPerS = res.RPS * float64(c.Payload) / (1 << 20)
	// One process holds client and server, so this is both sides.
	res.CPUUsPerOp = procCPU * 1e6 / float64(ops)
	res.SystemCPUPercent = busy
	res.SystemCPUBusyCores = busy / 100 * float64(runtime.NumCPU())
	if c.Transport == transportSHM {
		s := shmSettings()
		res.StreamWindowBytes, res.MaxFrameBytes = s.StreamWindow, s.MaxFrame
		dir := map[string]any{"stream_window": s.StreamWindow, "connection_window": s.ConnWindow, "max_frame": s.MaxFrame}
		c2s, s2c := map[string]any{}, map[string]any{}
		for k, v := range dir {
			c2s[k], s2c[k] = v, v
		}
		var streams any
		if singleStream(c.Transport, c.Model) {
			streams = 1
		} else if c.Arm == armEqual {
			streams = equalStreamsPerConn
		}
		res.HTTP2 = map[string]any{
			"client_to_server": c2s, "server_to_client": s2c,
			"max_concurrent_streams_per_connection": streams, "hpack_dynamic_table": profileHPACKTable,
			"notes": "Configured SHM/H2-1 values reported by the transport (shmsc.CurrentSettings) in the driver process, which has the same SHM_* environment as benchmain. " +
				"Runtime evidence from benchmain's own process (it holds client and server): largest_data_frame_sent per direction, and process-wide counters in runtime_counters.",
		}
		if counters != nil {
			c2s["largest_data_frame_sent"] = counters.MaxDataFrameReceivedClientToServer
			s2c["largest_data_frame_sent"] = counters.MaxDataFrameReceivedServerToClient
			res.HTTP2["runtime_counters"] = map[string]any{
				"window_grown_bytes": counters.WindowGrownBytes, "precredit_bytes": counters.PreCreditBytes,
				"window_updates_sent": counters.WindowUpdatesSent, "bdp_pings_sent": counters.BDPPingsSent,
				"bdp_updates_applied": counters.BDPUpdatesApplied, "pings_received": counters.PingsReceived,
			}
			if !singleStream(c.Transport, c.Model) {
				res.HTTP2["max_concurrent_streams_per_connection"] = declaredStreams(counters.DeclaredMaxStreamsSeen)
			}
			sent, recv := counters.RefusedStreamsSent, counters.RefusedStreamsReceived
			res.RefusedStreamsSent, res.RefusedStreamsReceived = &sent, &recv
		}
		if wakeLine != nil {
			wake, _ := strconv.ParseUint(wakeLine[2], 10, 64)
			wait, _ := strconv.ParseUint(wakeLine[3], 10, 64)
			res.Wake = map[string]any{
				"configured": wakeLine[1], "spin_iterations": s.SpinIterations,
				"process_eventfd_wake_calls": wake, "process_eventfd_wait_calls": wait,
				"counts_basis": "benchmain process lifetime (client and server in one process)",
			}
			if wakeLine[1] == "eventfd" {
				if wake+wait == 0 {
					res.Wake["observed"] = "futex"
					res.Err = "SHM wake mechanism observed futex (no eventfd syscalls in the benchmain process), configured eventfd: the Linux contract requires eventfd"
				} else {
					res.Wake["observed"] = "eventfd"
				}
			} else {
				res.Wake["observed"] = wakeLine[1]
				res.Wake["observed_basis"] = "configured; this wake path has no syscall counters"
			}
		} else if c.Impl == implPlugin {
			return cellResult{Err: "benchmain printed no G3WAKE line"}
		}
	} else {
		sw, cw, dyn := h2DefaultWindow, h2DefaultWindow, true
		// benchmain's server advertises calls+1 (calls per connection) in
		// the default arm and equalStreamsPerConn in the equal arm.
		calls := c.Concurrency
		if c.Model == modelClients {
			calls = 1
		}
		streams := calls + 1
		if c.Arm == armEqual {
			sw, cw, dyn = profileStreamWindow, profileConnWindow, false
			streams = equalStreamsPerConn
		}
		res.StreamWindowBytes, res.MaxFrameBytes = sw, h2DefaultMaxFrame
		res.HTTP2 = map[string]any{
			"stream_window": sw, "connection_window": cw, "max_frame": h2DefaultMaxFrame, "dynamic_window_sizing": dyn,
			"max_concurrent_streams_per_connection": streams, "hpack_dynamic_table": h2DefaultHPACK,
			"notes": "Configured values passed to benchmain (it cannot read them back). grfcbench reads the identical UDS " +
				"configuration back from the wire; see its http2 blocks. Stream limit: benchmain's calls+1 per connection in the default arm, " +
				"100 in the equal arm.",
		}
	}
	return res
}
