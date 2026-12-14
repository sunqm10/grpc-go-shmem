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
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

// The contract matrix. Payloads, concurrency levels and workloads are fixed
// by the cross-language benchmark agreement; changing them here desynchronises
// the Go results from the .NET ones.
var (
	contractPayloads    = []int{1, 1024, 16 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20}
	contractConcurrency = []int{1, 8, 64}
	contractWorkloads   = []string{"unary", "streaming"}
	contractTransports  = []string{transportSHM, transportUDS}
)

type matrixOpts struct {
	Arm       string
	Impl      string
	WarmupS   float64
	DurationS float64
	Reps      int
	Out       string
	Raw       string
	Only      string
	CPU       string
	HostNote  string

	// Payloads and Concurrency override the contract sweep. They exist for
	// smoke-testing and for re-running a subset after a failure; a
	// contract-compliant run leaves them empty.
	Payloads    []int
	Concurrency []int
	Workloads   []string

	StartedAt   time.Time
	GoVersion   string
	GOOS        string
	GOARCH      string
	NumCPUValue int
}

// rawRecord is one line of the JSONL log: a single repetition of a single
// cell, successful or not. The log is the resume substrate and the audit
// trail; results.json is derived from it.
type rawRecord struct {
	Key        string     `json:"key"`
	Transport  string     `json:"transport"`
	Impl       string     `json:"shm_impl,omitempty"`
	Workload   string     `json:"workload"`
	Payload    int        `json:"payload_bytes"`
	Concurrent int        `json:"concurrency"`
	Rep        int        `json:"rep"`
	Arm        string     `json:"arm"`
	Result     cellResult `json:"result"`
	At         time.Time  `json:"at"`
}

func cellKey(tr, impl, workload string, payload, conc, rep int) string {
	return fmt.Sprintf("%s/%s/%s/%d/%d/#%d", tr, impl, workload, payload, conc, rep)
}

// runMatrix drives the whole contract matrix.
//
// Every repetition is a separate process, and every completed repetition is
// appended to the JSONL log immediately. A matrix run that is interrupted
// can therefore be restarted with the same -raw path and will skip whatever
// already succeeded, which matters because a full sweep takes hours.
func runMatrix(ctx context.Context, o matrixOpts) error {
	transports := contractTransports
	if o.Only != "" {
		transports = strings.Split(o.Only, ",")
	}
	payloads := contractPayloads
	if len(o.Payloads) > 0 {
		payloads = o.Payloads
	}
	concurrency := contractConcurrency
	if len(o.Concurrency) > 0 {
		concurrency = o.Concurrency
	}
	workloads := contractWorkloads
	if len(o.Workloads) > 0 {
		workloads = o.Workloads
	}

	rawPath := o.Raw
	if rawPath == "" {
		rawPath = strings.TrimSuffix(o.Out, ".json") + ".jsonl"
	}

	done, err := loadCompleted(rawPath)
	if err != nil {
		return fmt.Errorf("reading resume log %s: %w", rawPath, err)
	}
	if len(done) > 0 {
		fmt.Fprintf(os.Stderr, "resume: %d repetitions already recorded in %s\n", len(done), rawPath)
	}

	rawFile, err := os.OpenFile(rawPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer rawFile.Close()

	exe, err := os.Executable()
	if err != nil {
		return err
	}

	total := len(transports) * len(workloads) * len(payloads) * len(concurrency) * o.Reps
	completed := 0
	started := time.Now()

	for _, tr := range transports {
		impl := ""
		if tr == transportSHM {
			impl = o.Impl
		}
		for _, workload := range workloads {
			for _, payload := range payloads {
				for _, conc := range concurrency {
					for rep := 1; rep <= o.Reps; rep++ {
						if ctx.Err() != nil {
							return ctx.Err()
						}
						key := cellKey(tr, impl, workload, payload, conc, rep)
						completed++
						if _, ok := done[key]; ok {
							continue
						}

						elapsed := time.Since(started)
						var eta time.Duration
						if completed > 1 {
							eta = time.Duration(float64(elapsed) / float64(completed) * float64(total-completed))
						}
						fmt.Fprintf(os.Stderr, "[%d/%d] %s  (eta %s)\n",
							completed, total, key, eta.Round(time.Minute))

						res := runOneRepetition(ctx, exe, o, tr, impl, workload, payload, conc)
						rec := rawRecord{
							Key: key, Transport: tr, Impl: impl, Workload: workload,
							Payload: payload, Concurrent: conc, Rep: rep,
							Arm: o.Arm, Result: res, At: time.Now(),
						}
						line, _ := json.Marshal(rec)
						rawFile.Write(append(line, '\n'))
						rawFile.Sync()

						if res.Err != "" {
							fmt.Fprintf(os.Stderr, "    FAILED: %s\n", res.Err)
						}
					}
				}
			}
		}
	}

	return writeDocument(o, rawPath)
}

// runOneRepetition shells out to a fresh `-role=cell` process.
func runOneRepetition(ctx context.Context, exe string, o matrixOpts, tr, impl, workload string, payload, conc int) cellResult {
	name := fmt.Sprintf("grfc_%s_%d", tr, time.Now().UnixNano())

	args := []string{
		"-role=cell",
		"-transport=" + tr,
		"-arm=" + o.Arm,
		"-workload=" + workload,
		fmt.Sprintf("-payload=%d", payload),
		fmt.Sprintf("-concurrency=%d", conc),
		fmt.Sprintf("-warmup=%g", o.WarmupS),
		fmt.Sprintf("-duration=%g", o.DurationS),
		"-name=" + name,
	}
	if impl != "" {
		args = append(args, "-impl="+impl)
	}

	// Generous ceiling: warmup + duration plus process setup, segment
	// creation and teardown. A cell that blows through this is hung.
	budget := time.Duration((o.WarmupS+o.DurationS)*float64(time.Second)) + 3*time.Minute
	cctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	cmd := exec.CommandContext(cctx, exe, args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = os.Stderr
	runErr := cmd.Run()

	// The cell prints its JSON even on failure; prefer that over the
	// process exit status so the recorded reason is the real one.
	var res cellResult
	if dec := json.NewDecoder(bytes.NewReader(stdout.Bytes())); dec.More() {
		if err := dec.Decode(&res); err == nil {
			if res.Err == "" && runErr != nil {
				res.Err = runErr.Error()
			}
			// Always clean up: a killed cell leaves its segment behind.
			removeSegment(name)
			return res
		}
	}
	msg := "cell produced no result"
	if runErr != nil {
		msg = fmt.Sprintf("cell failed: %v", runErr)
	}
	if cctx.Err() == context.DeadlineExceeded {
		msg = fmt.Sprintf("cell timed out after %s", budget)
	}
	removeSegment(name)
	os.Remove(udsPath(name))
	return cellResult{Err: msg}
}

// loadCompleted reads the JSONL log and returns the keys of repetitions
// that already succeeded. Failed repetitions are not treated as done, so a
// rerun retries them.
func loadCompleted(path string) (map[string]struct{}, error) {
	done := map[string]struct{}{}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return done, nil
		}
		return nil, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for sc.Scan() {
		var rec rawRecord
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			continue
		}
		if rec.Result.Err == "" && rec.Result.Ops > 0 {
			done[rec.Key] = struct{}{}
		}
	}
	return done, sc.Err()
}

// writeDocument aggregates the JSONL log into the contract's results.json,
// taking the median across repetitions for every reported figure.
func writeDocument(o matrixOpts, rawPath string) error {
	f, err := os.Open(rawPath)
	if err != nil {
		return err
	}
	defer f.Close()

	type agg struct {
		rec                                      rawRecord
		p50, p90, p99, mean, thr, cpu, rss, nops []float64
	}
	order := []string{}
	byCell := map[string]*agg{}

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for sc.Scan() {
		var rec rawRecord
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			continue
		}
		if rec.Result.Err != "" || rec.Result.Ops == 0 {
			continue
		}
		// Collapse the repetition suffix to get the cell identity.
		cell := rec.Key[:strings.LastIndex(rec.Key, "/#")]
		a, ok := byCell[cell]
		if !ok {
			a = &agg{rec: rec}
			byCell[cell] = a
			order = append(order, cell)
		}
		a.p50 = append(a.p50, rec.Result.Latency.P50)
		a.p90 = append(a.p90, rec.Result.Latency.P90)
		a.p99 = append(a.p99, rec.Result.Latency.P99)
		a.mean = append(a.mean, rec.Result.Latency.Mean)
		a.thr = append(a.thr, rec.Result.ThroughputMB)
		a.cpu = append(a.cpu, rec.Result.CPUUsPerOp)
		a.rss = append(a.rss, rec.Result.RSSPeakMB)
		a.nops = append(a.nops, float64(rec.Result.Ops))
	}
	if err := sc.Err(); err != nil {
		return err
	}

	prof, err := profileByName(o.Arm)
	if err != nil {
		return err
	}

	doc := document{
		Schema:            schemaVersion,
		Lang:              "go",
		Commit:            gitCommit(),
		Dirty:             gitDirty(),
		ImplDirty:         implDirty(),
		Toolchain:         o.GoVersion,
		OS:                o.GOOS,
		Arch:              o.GOARCH,
		CPU:               o.CPU,
		Cores:             physicalCores(o.NumCPUValue),
		Threads:           o.NumCPUValue,
		Arm:               o.Arm,
		ProcessModel:      "separate",
		ClockResolutionNs: clockResolutionNs(),
		HostKind:          detectHostKind(),
		HostNote:          o.HostNote,
	}
	if doc.CPU == "" {
		doc.CPU = detectCPU()
	}

	for _, cell := range order {
		a := byCell[cell]
		g := effectiveGeometry(a.rec.Transport, prof)
		var totalOps int64
		for _, n := range a.nops {
			totalOps += int64(n)
		}
		doc.Runs = append(doc.Runs, run{
			Workload:    a.rec.Workload,
			Transport:   a.rec.Transport,
			PayloadByte: a.rec.Payload,
			Concurrency: a.rec.Concurrent,
			WarmupS:     o.WarmupS,
			DurationS:   o.DurationS,
			Repetitions: len(a.p50),
			Latency: latencyStats{
				P50:  median(a.p50),
				P90:  median(a.p90),
				P99:  median(a.p99),
				Mean: median(a.mean),
			},
			ThroughputMBPerS:         median(a.thr),
			ThroughputBothDirections: false,
			CPUUsPerOp:               median(a.cpu),
			RSSPeakMB:                median(a.rss),
			RingBytes:                g.ringBytes,
			StreamWindowBytes:        g.streamWindowBytes,
			MaxFrameBytes:            g.maxFrameBytes,
			ShmImpl:                  a.rec.Impl,
			Ops:                      totalOps,
		})
	}

	buf, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(o.Out, append(buf, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "wrote %s (%d cells)\n", o.Out, len(doc.Runs))
	return nil
}
