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
	switch {
	case c.Transport == transportUDS && c.Arm == armEqual:
		args = append(args,
			fmt.Sprintf("-initialWindowSize=%d", profileStreamWindow),
			fmt.Sprintf("-initialConnWindowSize=%d", profileConnWindow),
			fmt.Sprintf("-maxConcurrentStreams=%d", profileStreamsPerConn))
	case c.Transport == transportSHM:
		// benchmain would otherwise set the server's stream limit to
		// calls+1, which the SHM server adopts; keep the profile's 100.
		args = append(args, fmt.Sprintf("-maxConcurrentStreams=%d", profileStreamsPerConn))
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
	sc := bufio.NewScanner(&stdout)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<20)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		switch {
		case len(f) == 6 && f[0] == "G3CONNECT":
			n, _ := strconv.Atoi(f[1])
			fl := func(s string) float64 { v, _ := strconv.ParseFloat(s, 64); return v }
			res.Connect = connectStats{Mode: "concurrent", Connections: n, TotalMs: fl(f[2]), P50Ms: fl(f[3]), P99Ms: fl(f[4]), MaxMs: fl(f[5])}
		case len(f) == 6 && f[0] == "G3WINDOW" && f[1] == c.Workload:
			window = f
		}
	}
	if window == nil {
		return cellResult{Err: "benchmain printed no G3WINDOW line"}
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
	busy, _ := strconv.ParseFloat(window[3], 64)
	procCPU, _ := strconv.ParseFloat(window[4], 64)
	elapsed, _ := strconv.ParseFloat(window[5], 64)
	us := func(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1000 }
	ops := int64(r.Data.TotalOps)
	res.Ops = ops
	res.ElapsedS = elapsed
	res.Latency = latencyStats{P50: us(r.Data.Fiftieth), P90: us(r.Data.Ninetieth), P99: us(r.Data.NinetyNinth), Mean: us(r.Data.Average)}
	res.RPS = float64(ops) / elapsed
	res.ThroughputMBPerS = res.RPS * float64(c.Payload) / 1e6
	// One process holds client and server, so this is both sides.
	res.CPUUsPerOp = procCPU * 1e6 / float64(ops)
	res.SystemCPUPercent = busy
	res.SystemCPUBusyCores = busy / 100 * float64(runtime.NumCPU())
	if c.Transport == transportSHM {
		s := shmSettings()
		res.StreamWindowBytes, res.MaxFrameBytes = s.StreamWindow, s.MaxFrame
		res.HTTP2 = map[string]any{
			"stream_window": s.StreamWindow, "connection_window": s.ConnWindow, "max_frame": s.MaxFrame,
			"max_concurrent_streams_per_connection": profileStreamsPerConn, "hpack_dynamic_table": profileHPACKTable,
			"notes": "SHM/H2-1 values reported by the transport (shmsc.CurrentSettings) in the driver process, which has the same SHM_* environment as benchmain",
		}
	} else {
		sw, cw, dyn := h2DefaultWindow, h2DefaultWindow, true
		streams := any(nil)
		if c.Arm == armEqual {
			sw, cw, dyn, streams = profileStreamWindow, profileConnWindow, false, profileStreamsPerConn
		}
		res.StreamWindowBytes, res.MaxFrameBytes = sw, h2DefaultMaxFrame
		res.HTTP2 = map[string]any{
			"stream_window": sw, "connection_window": cw, "max_frame": h2DefaultMaxFrame, "dynamic_window_sizing": dyn,
			"max_concurrent_streams_per_connection": streams, "hpack_dynamic_table": h2DefaultHPACK,
			"notes": "Configured values passed to benchmain (it cannot read them back). grfcbench reads the identical UDS " +
				"configuration back from the wire; see its http2 blocks. Default arm: benchmain's server stream limit is calls+1.",
		}
	}
	return res
}
