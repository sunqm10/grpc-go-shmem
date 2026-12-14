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

// Command grfcbench produces the cross-process benchmark data for gRFC G3
// (shared-memory transport).
//
// It exists because the in-process suite in the parent directory cannot
// answer the question the gRFC actually asks. Those benchmarks run client
// and server in one process, which flatters shared memory: the "transport"
// is a memory copy between two goroutines that already share an address
// space, and no real deployment looks like that. This command puts the
// client and the server in separate OS processes for every measurement.
//
// Three roles, selected with -role:
//
//	matrix  (default) drives the full contract matrix, spawning one `cell`
//	        process per repetition and writing results.json.
//	cell    measures one repetition of one matrix cell, spawning its own
//	        `server` child, and prints a JSON result on stdout.
//	server  serves RPCs; speaks a line protocol with its parent.
//
// Typical use:
//
//	go build -o grfcbench ./grfcbench
//	./grfcbench -arm=fair -out=results_fair.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"time"
)

func main() {
	var (
		role     = flag.String("role", "matrix", "matrix | cell | server | aggregate | import-benchmain")
		inGlob   = flag.String("in", "", "glob of benchmain -resultFile outputs (import-benchmain role)")
		trans    = flag.String("transport", "shm", "shm | uds | tcp")
		impl     = flag.String("impl", implMono, "mono | plugin (SHM only)")
		arm      = flag.String("arm", "fair", "fair | tuned")
		workload = flag.String("workload", "unary", "unary | streaming")
		payload  = flag.Int("payload", 1024, "payload size in bytes")
		conc     = flag.Int("concurrency", 1, "outstanding operations")
		warmup   = flag.Float64("warmup", 5, "warm-up seconds")
		duration = flag.Float64("duration", 30, "measured seconds")
		reps     = flag.Int("reps", 3, "repetitions per cell")
		name     = flag.String("name", "", "rendezvous name (server/cell roles)")
		out      = flag.String("out", "results.json", "results.json path (matrix role)")
		raw      = flag.String("raw", "", "JSONL log path; enables resume (matrix role)")
		only     = flag.String("only", "", "comma-separated transports to run, e.g. shm,uds")
		cpuName  = flag.String("cpu", "", "CPU model string for the report header")
		hostNote = flag.String("host-note", "", "free-text qualifier recorded in results.json")
		payloadL = flag.String("payloads", "", "override the contract payload sweep (comma-separated bytes)")
		concL    = flag.String("concurrency-list", "", "override the contract concurrency sweep")
		workL    = flag.String("workloads", "", "override the contract workload list")
	)
	flag.Parse()

	cfg := cellConfig{
		Transport:   *trans,
		Impl:        *impl,
		Arm:         *arm,
		Workload:    *workload,
		Payload:     *payload,
		Concurrency: *conc,
		WarmupS:     *warmup,
		DurationS:   *duration,
		Name:        *name,
	}

	switch *role {
	case "server":
		if err := runServer(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "server: %v\n", err)
			os.Exit(1)
		}

	case "cell":
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		res, err := runCell(ctx, cfg)
		if err != nil {
			// Report the failure as structured data so the matrix driver
			// can record which cells did not produce numbers and why,
			// rather than silently dropping them.
			res = cellResult{Err: err.Error()}
		}
		enc := json.NewEncoder(os.Stdout)
		if err := enc.Encode(res); err != nil {
			os.Exit(1)
		}
		if res.Err != "" {
			os.Exit(2)
		}

	case "matrix":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		m := matrixOpts{
			Arm:         *arm,
			Impl:        *impl,
			WarmupS:     *warmup,
			DurationS:   *duration,
			Reps:        *reps,
			Out:         *out,
			Raw:         *raw,
			Only:        *only,
			CPU:         *cpuName,
			HostNote:    *hostNote,
			StartedAt:   time.Now(),
			GoVersion:   runtime.Version(),
			GOOS:        runtime.GOOS,
			GOARCH:      runtime.GOARCH,
			NumCPUValue: runtime.NumCPU(),
			Payloads:    parseInts(*payloadL),
			Concurrency: parseInts(*concL),
			Workloads:   parseStrings(*workL),
		}
		if err := runMatrix(ctx, m); err != nil {
			fmt.Fprintf(os.Stderr, "matrix: %v\n", err)
			os.Exit(1)
		}

	case "import-benchmain":
		// Convert stock benchmark/benchmain gob result files into the
		// contract results.json shape. See benchmain_import.go for what
		// is and is not comparable with this suite's own numbers.
		if err := importBenchmain(*inGlob, *out, *hostNote, *cpuName); err != nil {
			fmt.Fprintf(os.Stderr, "import-benchmain: %v\n", err)
			os.Exit(1)
		}

	case "aggregate":
		// Rebuild results.json from an existing JSONL log without running
		// any measurement. results.json is always a pure function of the
		// log, so a partial or interrupted sweep can still be reported on,
		// and the aggregation can be changed without re-measuring.
		m := matrixOpts{
			Arm: *arm, Impl: *impl,
			WarmupS: *warmup, DurationS: *duration, Reps: *reps,
			Out: *out, CPU: *cpuName, HostNote: *hostNote,
			GoVersion: runtime.Version(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH,
			NumCPUValue: runtime.NumCPU(),
		}
		rawPath := *raw
		if rawPath == "" {
			rawPath = strings.TrimSuffix(*out, ".json") + ".jsonl"
		}
		if err := writeDocument(m, rawPath); err != nil {
			fmt.Fprintf(os.Stderr, "aggregate: %v\n", err)
			os.Exit(1)
		}

	default:
		fmt.Fprintf(os.Stderr, "unknown -role %q\n", *role)
		os.Exit(2)
	}
}

func parseInts(s string) []int {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	var out []int
	for _, part := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil {
			fmt.Fprintf(os.Stderr, "bad integer %q: %v\n", part, err)
			os.Exit(2)
		}
		out = append(out, n)
	}
	return out
}

func parseStrings(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(s, ",") {
		out = append(out, strings.TrimSpace(part))
	}
	return out
}
