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
	"runtime"
	"sort"
	"strings"
	"time"
)

// The full contract matrix. Presets narrow it (shm_profiles.json).
var (
	contractPayloads    = []int{1, 1024, 16384, 65536, 262144, 1048576, 4194304}
	contractConcurrency = []int{1, 10, 100, 1000}
	contractWorkloads   = []string{"unary", "streaming"}
	contractModels      = []string{modelMultiplexed, modelClients}

	// The mono reference measures a reduced matrix (run_g3_matrix.sh
	// --impl mono, default preset only); keep the two lists in step.
	monoPayloads    = []int{1, 1024, 65536, 1048576}
	monoConcurrency = []int{1, 10}
)

// highConcurrencyMaxPayload: at 100 and 1000 only payloads up to 64 KiB run.
const highConcurrencyMaxPayload = 65536

// blockOpts is one block: one arm, model, workload and payload, every
// concurrency level, both transports.
type blockOpts struct {
	Suite       string // "grfcbench" | "official"
	Arm         string
	Model       string
	Workload    string
	Payload     int
	Concurrency []int
	Reps        int
	WarmupS     float64
	DurationS   float64
	Preset      string
	Impl        string
	Out         string // results.json path; the log is Out + "l" (results.jsonl)
	HostNote    string
	Official    string // benchmain binary (official suite)
}

// logLine is one line of the JSONL log. Kind "rep" is a measured
// repetition; "block" marks a block start; "skip" a cell skipped by design;
// "remeasure" supersedes earlier repetitions of the listed cells; "leak" a
// segment file found after a block.
type logLine struct {
	Kind      string      `json:"kind"`
	At        string      `json:"utc"`
	Key       string      `json:"key,omitempty"`
	Transport string      `json:"transport,omitempty"`
	Impl      string      `json:"shm_impl,omitempty"`
	Arm       string      `json:"arm,omitempty"`
	Model     string      `json:"concurrency_model,omitempty"`
	Workload  string      `json:"workload,omitempty"`
	Payload   int         `json:"payload_bytes,omitempty"`
	Conc      int         `json:"concurrency,omitempty"`
	Rep       int         `json:"rep,omitempty"`
	Gen       int         `json:"gen,omitempty"`
	Block     int         `json:"block,omitempty"`
	WarmupS   float64     `json:"warmup_s,omitempty"`
	DurationS float64     `json:"duration_s,omitempty"`
	Result    *cellResult `json:"result,omitempty"`
	Text      string      `json:"text,omitempty"`
	Cells     []string    `json:"cells,omitempty"`
	Toolchain string      `json:"toolchain,omitempty"`
	Commit    string      `json:"commit,omitempty"`
	Preset    string      `json:"shm_profile,omitempty"`
}

// cellKey names a cell like the .NET files: transport/workload/sizeB/cN/model.
func cellKey(tr, workload string, payload, conc int, model string) string {
	return fmt.Sprintf("%s/%s/%dB/c%d/%s", tr, workload, payload, conc, model)
}

func readLog(path string) ([]logLine, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []logLine
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 16<<20)
	for sc.Scan() {
		var l logLine
		if json.Unmarshal(sc.Bytes(), &l) == nil {
			out = append(out, l)
		}
	}
	return out, sc.Err()
}

func appendLog(path string, l logLine) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	b, _ := json.Marshal(l)
	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

func utcNow() string { return time.Now().UTC().Format(time.RFC3339) }

// generations returns, per cell key (without transport), the current
// generation: remeasuring a cell starts a new generation and earlier
// repetitions no longer count.
func generations(lines []logLine) map[string]int {
	gen := map[string]int{}
	for _, l := range lines {
		if l.Kind == "remeasure" {
			for _, c := range l.Cells {
				gen[c]++
			}
		}
	}
	return gen
}

// checkLogConsistency refuses to append to a log written by another
// toolchain, commit, arm, preset or SHM implementation.
func checkLogConsistency(lines []logLine, o blockOpts) error {
	for _, l := range lines {
		if l.Kind != "block" {
			continue
		}
		if l.Toolchain != runtime.Version() {
			return fmt.Errorf("STOP: %s was measured with %s, this binary is %s; the toolchain changed", o.Out, l.Toolchain, runtime.Version())
		}
		if c := gitCommit(); l.Commit != c {
			return fmt.Errorf("STOP: %s was measured at commit %s, HEAD is %s", o.Out, l.Commit, c)
		}
		if l.Arm != o.Arm || l.Preset != o.Preset || l.Impl != o.Impl {
			return fmt.Errorf("%s belongs to arm %s / profile %s / impl %s, not %s / %s / %s", o.Out, l.Arm, l.Preset, l.Impl, o.Arm, o.Preset, o.Impl)
		}
	}
	return nil
}

func runBlock(ctx context.Context, o blockOpts) error {
	p, err := presetByName(o.Preset)
	if err != nil {
		return err
	}
	if err := p.checkEnv(); err != nil {
		return err
	}
	if gitDirty() {
		return fmt.Errorf("refusing to measure on a dirty tree")
	}
	logPath := o.Out + "l"
	lines, err := readLog(logPath)
	if err != nil {
		return err
	}
	if err := checkLogConsistency(lines, o); err != nil {
		return err
	}
	gen := generations(lines)
	done := map[string]bool{}
	for _, l := range lines {
		if l.Kind == "rep" && l.Result != nil && l.Result.Err == "" && l.Gen == gen[strings.TrimPrefix(l.Key, l.Transport+"/")] {
			done[fmt.Sprintf("%s#%d", l.Key, l.Rep)] = true
		}
	}
	blockNo := 0
	for _, l := range lines {
		if l.Kind == "block" {
			blockNo++
		}
	}
	blockNo++
	if err := appendLog(logPath, logLine{Kind: "block", At: utcNow(), Block: blockNo, Arm: o.Arm, Model: o.Model,
		Workload: o.Workload, Payload: o.Payload, Toolchain: runtime.Version(), Commit: gitCommit(), Preset: o.Preset, Impl: o.Impl}); err != nil {
		return err
	}

	for _, conc := range o.Concurrency {
		if conc >= 100 && o.Payload > highConcurrencyMaxPayload {
			continue // not part of the matrix
		}
		cellNoTr := cellKey("", o.Workload, o.Payload, conc, o.Model)[1:]
		if o.Model == modelMultiplexed && o.Workload == "streaming" && conc > contractStreamsPerConn {
			appendLog(logPath, logLine{Kind: "skip", At: utcNow(), Key: cellNoTr, Text: fmt.Sprintf(
				"%s: by design - not part of the shared contract: the .NET SHM transport and Kestrel limit a connection to %d streams and a streaming call holds its stream for the whole run (Go's SHM and grpc-go's server declare no limit)", cellNoTr, contractStreamsPerConn)})
			continue
		}
		for rep := 1; rep <= o.Reps; rep++ {
			order := []string{transportSHM, transportUDS}
			if (rep+blockNo)%2 == 0 {
				order = []string{transportUDS, transportSHM}
			}
			for _, tr := range order {
				key := cellKey(tr, o.Workload, o.Payload, conc, o.Model)
				if done[fmt.Sprintf("%s#%d", key, rep)] {
					continue
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				fmt.Fprintf(os.Stderr, "%s  %s %s rep%d\n", utcNow(), o.Arm, key, rep)
				c := cellConfig{Transport: tr, Impl: o.Impl, Arm: o.Arm, Model: o.Model, Workload: o.Workload,
					Payload: o.Payload, Concurrency: conc, WarmupS: o.WarmupS, DurationS: o.DurationS, Preset: o.Preset,
					Name: fmt.Sprintf("grfc_%d", time.Now().UnixNano())}
				var res cellResult
				if o.Suite == "official" {
					res = runOfficialRep(ctx, o, c)
				} else {
					res = runCellProcess(ctx, c)
				}
				removeSegment(c.Name)
				os.Remove(udsPath(c.Name))
				impl := ""
				if tr == transportSHM {
					impl = o.Impl
				}
				if err := appendLog(logPath, logLine{Kind: "rep", At: utcNow(), Key: key, Transport: tr, Impl: impl, Arm: o.Arm,
					Model: o.Model, Workload: o.Workload, Payload: o.Payload, Conc: conc, Rep: rep, Gen: gen[cellNoTr],
					Block: blockNo, WarmupS: o.WarmupS, DurationS: o.DurationS, Result: &res}); err != nil {
					return err
				}
				if res.Err != "" {
					fmt.Fprintf(os.Stderr, "    FAILED: %s\n", res.Err)
				}
			}
		}
	}
	for _, f := range leftoverSegments() {
		appendLog(logPath, logLine{Kind: "leak", At: utcNow(), Text: f})
		os.Remove(f)
	}
	return writeResults(o, p)
}

// runCellProcess runs one repetition in a fresh client process (which
// starts its own fresh server process).
func runCellProcess(ctx context.Context, c cellConfig) cellResult {
	exe, _ := os.Executable()
	args := []string{"-role=cell", "-transport=" + c.Transport, "-impl=" + c.Impl, "-arm=" + c.Arm, "-model=" + c.Model,
		"-workload=" + c.Workload, fmt.Sprintf("-payload=%d", c.Payload), fmt.Sprintf("-concurrency=%d", c.Concurrency),
		fmt.Sprintf("-warmup=%g", c.WarmupS), fmt.Sprintf("-duration=%g", c.DurationS), "-name=" + c.Name, "-shm-profile=" + c.Preset}
	budget := time.Duration((c.WarmupS+c.DurationS)*float64(time.Second)) + 10*time.Minute
	cctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	cmd := exec.CommandContext(cctx, exe, args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = os.Stderr
	runErr := cmd.Run()
	var res cellResult
	if dec := json.NewDecoder(bytes.NewReader(stdout.Bytes())); dec.More() && dec.Decode(&res) == nil {
		if res.Err == "" && runErr != nil {
			res.Err = runErr.Error()
		}
		return res
	}
	msg := "cell produced no result"
	if cctx.Err() == context.DeadlineExceeded {
		msg = fmt.Sprintf("cell timed out after %s", budget)
	} else if runErr != nil {
		msg = "cell failed: " + runErr.Error()
	}
	return cellResult{Err: msg}
}

// writeResults regenerates results.json from the log.
func writeResults(o blockOpts, p preset) error {
	lines, err := readLog(o.Out + "l")
	if err != nil {
		return err
	}
	gen := generations(lines)
	doc := newDocument(o, p)
	type agg struct {
		first *logLine
		reps  []logLine
	}
	cells := map[string]*agg{}
	var order []string
	for i := range lines {
		l := &lines[i]
		switch l.Kind {
		case "block":
			doc.BlocksStartedUTC = append(doc.BlocksStartedUTC, l.At)
			if doc.StartedUTC == "" {
				doc.StartedUTC = l.At
			}
		case "skip":
			if !contains(doc.Skipped, l.Text) {
				doc.Skipped = append(doc.Skipped, l.Text)
			}
		case "leak":
			doc.LeftoverSegments = append(doc.LeftoverSegments, l.Text)
		case "remeasure":
			doc.Remeasured = append(doc.Remeasured, remeasureNote{UTC: l.At, Cells: l.Cells, Reason: l.Text})
		case "rep":
			cellNoTr := strings.TrimPrefix(l.Key, l.Transport+"/")
			if l.Gen != gen[cellNoTr] {
				continue
			}
			if l.Result == nil || l.Result.Err != "" {
				msg := "unknown error"
				if l.Result != nil {
					msg = l.Result.Err
				}
				doc.Skipped = append(doc.Skipped, fmt.Sprintf("%s rep%d: %s", l.Key, l.Rep, msg))
				continue
			}
			a, ok := cells[l.Key]
			if !ok {
				a = &agg{first: l}
				cells[l.Key] = a
				order = append(order, l.Key)
			}
			a.reps = append(a.reps, *l)
		}
	}
	for _, k := range order {
		doc.Runs = append(doc.Runs, aggregate(cells[k].reps))
	}
	doc.Complete = missingCells(doc, o, p) == 0
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(o.Out, append(b, '\n'), 0o644)
}

func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}

// aggregate takes the median of every figure across a cell's repetitions.
func aggregate(reps []logLine) run {
	l := reps[0]
	med := func(f func(cellResult) float64) float64 {
		var xs []float64
		for _, r := range reps {
			xs = append(xs, f(*r.Result))
		}
		return median(xs)
	}
	var ops int64
	var detail []repSummary
	for _, r := range reps {
		ops += r.Result.Ops
		detail = append(detail, repSummary{P50: r.Result.Latency.P50, P99: r.Result.Latency.P99, RPS: r.Result.RPS, At: r.At, Block: r.Block})
	}
	// Configuration read-backs and wake data come from the repetition whose
	// p50 is the median one.
	sorted := append([]logLine(nil), reps...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Result.Latency.P50 < sorted[j].Result.Latency.P50 })
	mid := sorted[len(sorted)/2].Result
	cpu := med(func(r cellResult) float64 { return r.CPUUsPerOp })
	rss := med(func(r cellResult) float64 { return r.RSSPeakMB })
	out := run{
		Workload: l.Workload, Transport: l.Transport, PayloadBytes: l.Payload, Concurrency: l.Conc, Arm: l.Arm,
		ConcurrencyModel: l.Model, Connections: connections(l.Model, l.Conc), SHMSingleStream: singleStream(l.Transport, l.Model),
		WarmupS: l.WarmupS, DurationS: l.DurationS, Repetitions: len(reps),
		Latency: latencyStats{
			P50:  med(func(r cellResult) float64 { return r.Latency.P50 }),
			P90:  med(func(r cellResult) float64 { return r.Latency.P90 }),
			P99:  med(func(r cellResult) float64 { return r.Latency.P99 }),
			Mean: med(func(r cellResult) float64 { return r.Latency.Mean }),
		},
		ThroughputMBPerS:   med(func(r cellResult) float64 { return r.ThroughputMBPerS }),
		RPS:                med(func(r cellResult) float64 { return r.RPS }),
		SystemCPUPercent:   med(func(r cellResult) float64 { return r.SystemCPUPercent }),
		SystemCPUBusyCores: med(func(r cellResult) float64 { return r.SystemCPUBusyCores }),
		RingBytes:          effectiveRingBytes(l.Transport, l.Model, l.Conc),
		StreamWindowBytes:  mid.StreamWindowBytes,
		MaxFrameBytes:      mid.MaxFrameBytes,
		HTTP2:              mid.HTTP2,
		Connect: connectStats{
			Mode: mid.Connect.Mode, Connections: mid.Connect.Connections,
			TotalMs: med(func(r cellResult) float64 { return r.Connect.TotalMs }),
			P50Ms:   med(func(r cellResult) float64 { return r.Connect.P50Ms }),
			P99Ms:   med(func(r cellResult) float64 { return r.Connect.P99Ms }),
			MaxMs:   med(func(r cellResult) float64 { return r.Connect.MaxMs }),
		},
		SHMImpl:           l.Impl,
		Ops:               ops,
		Wake:              mid.Wake,
		RepetitionsDetail: detail,
	}
	if cpu > 0 {
		out.CPUUsPerOp = &cpu
	}
	if rss > 0 {
		out.RSSPeakMB = &rss
	}
	return out
}

// expectedCells lists the cells a preset's matrix contains (both
// transports) for an SHM implementation, for the completeness check.
func expectedCells(p preset, impl string) []string {
	payloads, conc := contractPayloads, contractConcurrency
	if len(p.Payloads) > 0 {
		payloads = p.Payloads
	}
	if len(p.Concurrency) > 0 {
		conc = p.Concurrency
	}
	if impl == implMono {
		payloads, conc = monoPayloads, monoConcurrency
	}
	var out []string
	for _, m := range contractModels {
		for _, w := range contractWorkloads {
			for _, pl := range payloads {
				for _, c := range conc {
					if c >= 100 && pl > highConcurrencyMaxPayload {
						continue
					}
					if m == modelMultiplexed && w == "streaming" && c > contractStreamsPerConn {
						continue
					}
					for _, tr := range []string{transportSHM, transportUDS} {
						out = append(out, cellKey(tr, w, pl, c, m))
					}
				}
			}
		}
	}
	return out
}

func missingCells(doc document, o blockOpts, p preset) int {
	have := map[string]bool{}
	for _, r := range doc.Runs {
		have[cellKey(r.Transport, r.Workload, r.PayloadBytes, r.Concurrency, r.ConcurrencyModel)] = true
	}
	n := 0
	for _, k := range expectedCells(p, o.Impl) {
		if !have[k] {
			n++
		}
	}
	return n
}

func newDocument(o blockOpts, p preset) document {
	s := shmSettings()
	harness := "grfcbench (benchmark/shmsccmp/grfcbench: client and server in separate processes, fresh server process per repetition)"
	process := "separate"
	if o.Suite == "official" {
		harness = "benchmark/benchmain (stock gRPC-Go harness; benchmark/benchmain/shmsc adds the plugin transport)"
		process = "in_process"
	}
	cores := physicalCores(runtime.NumCPU())
	return document{
		Schema: schemaVersion, Lang: "go", Harness: harness, Commit: gitCommit(), Dirty: gitDirty(),
		Toolchain: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, CPU: detectCPU(),
		Cores: cores, Threads: runtime.NumCPU(), Arm: o.Arm, ProcessModel: process,
		ConcurrencyModels: map[string]string{
			modelMultiplexed: "one client, one ClientConn and connection, N concurrent calls; SHM single-stream off; neither SHM (data segment MaxStreams: none declared) nor grpc-go's UDS server limits streams per connection, so all N calls are concurrent streams",
			modelClients:     "N ClientConns in one client process, each with its own connection and one call in flight; SHM single-stream on (shmsc.WithSingleStream); UDS one connection per ClientConn too",
		},
		ClientsRingBytesAtHighConcurrency: clientsRingHighConcurrency,
		HighConcurrencyRule:               "concurrency >= 100 runs payloads up to 65536 B only",
		MaxMessageBytes:                   maxMessageBytes,
		Spin: map[string]any{
			"SHM_SPIN_ITERS":  p.Env["SHM_SPIN_ITERS"],
			"spin_iterations": s.SpinIterations,
			"wake_mechanism":  s.WakeMechanism,
			"note":            "spin_iterations is the transport's own report (shmsc.CurrentSettings); 0 = no spin, the default",
		},
		SystemCPUMethod:   systemCPUMethod,
		SHMProfile:        p.record(),
		Skipped:           []string{},
		Remeasured:        []remeasureNote{},
		LeftoverSegments:  []string{},
		SHMImpl:           o.Impl,
		ImplDirty:         implDirty(),
		HostKind:          detectHostKind(),
		HostNote:          o.HostNote,
		ClockResolutionNs: clockResolutionNs(),
	}
}

// remeasure starts a new generation for the given cells (both transports);
// the caller then re-runs their blocks in both arms.
func remeasure(out string, cells []string, reason string) error {
	if reason == "" {
		return fmt.Errorf("a remeasure needs a reason")
	}
	return appendLog(out+"l", logLine{Kind: "remeasure", At: utcNow(), Cells: cells, Text: reason})
}
