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
	"math"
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

	// Host check at the start of every block (round 4).
	BaselineMaxWaitS float64 // longest wait for a quiet host before measuring anyway (flagged)
	AnchorDurationS  float64 // the anchor cell's measured seconds; 0 skips the anchor
}

// Host-quiescence thresholds (shared with .NET; recorded in every file).
const (
	baselineWindowS        = 3.0  // idle baseline sample, no benchmark process running
	baselineQuietCores     = 0.5  // a baseline above this many busy cores is not quiet
	baselineQuietStealPct  = 2.0  // ... nor one with more steal than this
	baselineRetryS         = 30.0 // pause between baseline attempts
	otherBusyCoresFlag     = 0.5  // rep flag "other_load" above this
	anchorDriftFlagPct     = 10.0 // block flag "anchor_drift" above this |drift|
	repStealFlagPct        = 2.0  // rep flag "steal" above this
	anchorWarmupS          = 2.0
	defaultAnchorDurationS = 10.0
)

// baselineSample is one block's idle baseline.
type baselineSample struct {
	BusyCores float64  `json:"busy_cores"`
	StealPct  *float64 `json:"steal_pct"`
	WindowS   float64  `json:"window_s"`
	WaitedS   float64  `json:"waited_s"`
	TimedOut  bool     `json:"timed_out"`
}

// hostBaseline samples machine-wide CPU for baselineWindowS with no
// benchmark process running. While the host is not quiet it waits and
// retries, for at most maxWaitS; then it returns the last sample marked
// timed out, and the block is measured anyway (its reps are flagged).
func hostBaseline(ctx context.Context, maxWaitS float64) baselineSample {
	var waited float64
	for {
		s0, _ := sampleSystemCPU()
		select {
		case <-ctx.Done():
			return baselineSample{WindowS: baselineWindowS, WaitedS: waited, TimedOut: true}
		case <-time.After(time.Duration(baselineWindowS * float64(time.Second))):
		}
		s1, _ := sampleSystemCPU()
		busy, steal := cpuShares(s0, s1)
		b := baselineSample{BusyCores: busy / 100 * float64(runtime.NumCPU()), StealPct: steal, WindowS: baselineWindowS, WaitedS: waited}
		quiet := b.BusyCores <= baselineQuietCores && (steal == nil || *steal <= baselineQuietStealPct)
		if quiet {
			return b
		}
		if waited >= maxWaitS {
			b.TimedOut = true
			return b
		}
		fmt.Fprintf(os.Stderr, "%s  host not quiet (%.2f busy cores, steal %v%%); waiting\n", utcNow(), b.BusyCores, fmtPtr(steal))
		select {
		case <-ctx.Done():
			b.TimedOut = true
			return b
		case <-time.After(time.Duration(baselineRetryS * float64(time.Second))):
		}
		waited += baselineRetryS + baselineWindowS
	}
}

func fmtPtr(p *float64) string {
	if p == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.2f", *p)
}

// anchorCell is the cell measured at the start of every block to detect
// drift between blocks and presets: equal arm (pinned UDS windows, no BDP
// bimodality), UDS, unary, 1 B, concurrency 1, multiplexed.
func anchorCell(o blockOpts) cellConfig {
	return cellConfig{Transport: transportUDS, Arm: armEqual, Model: modelMultiplexed, Workload: "unary",
		Payload: 1, Concurrency: 1, WarmupS: anchorWarmupS, DurationS: o.AnchorDurationS, Preset: o.Preset,
		Name: fmt.Sprintf("grfc_anchor_%d", time.Now().UnixNano())}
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
	// Kind "baseline": the block's idle baseline; kind "anchor": the block's
	// anchor cell (in Result).
	Baseline *baselineSample `json:"baseline,omitempty"`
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
	// Host check: idle baseline (bounded wait), then the anchor cell.
	bl := hostBaseline(ctx, o.BaselineMaxWaitS)
	if err := appendLog(logPath, logLine{Kind: "baseline", At: utcNow(), Block: blockNo, Baseline: &bl}); err != nil {
		return err
	}
	if o.AnchorDurationS > 0 {
		ac := anchorCell(o)
		ares := runCellProcess(ctx, ac)
		os.Remove(udsPath(ac.Name))
		if err := appendLog(logPath, logLine{Kind: "anchor", At: utcNow(), Block: blockNo, Key: cellKey(ac.Transport, ac.Workload, ac.Payload, ac.Concurrency, ac.Model),
			Arm: ac.Arm, WarmupS: ac.WarmupS, DurationS: ac.DurationS, Result: &ares}); err != nil {
			return err
		}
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

	// Blocks: their idle baselines and anchor cells. The reference anchor is
	// the first good one in this file (the preset's start).
	blocks := map[int]*blockNote{}
	var blockOrder []int
	blockOf := func(n int, at string) *blockNote {
		b, ok := blocks[n]
		if !ok {
			b = &blockNote{Block: n, UTC: at}
			blocks[n] = b
			blockOrder = append(blockOrder, n)
		}
		return b
	}
	timedOut := map[int]bool{}
	refP50 := 0.0
	for i := range lines {
		l := &lines[i]
		switch l.Kind {
		case "block":
			blockOf(l.Block, l.At)
		case "baseline":
			if l.Baseline != nil {
				b := blockOf(l.Block, l.At)
				b.BaselineBusyCores = l.Baseline.BusyCores
				b.BaselineStealPct = l.Baseline.StealPct
				b.BaselineWindowS = l.Baseline.WindowS
				b.BaselineWaitedS = l.Baseline.WaitedS
				timedOut[l.Block] = l.Baseline.TimedOut
			}
		case "anchor":
			b := blockOf(l.Block, l.At)
			a := &anchorNote{}
			if l.Result == nil || l.Result.Err != "" || l.Result.Latency.P50 <= 0 {
				a.Err = "anchor cell failed"
				if l.Result != nil && l.Result.Err != "" {
					a.Err = l.Result.Err
				}
			} else {
				a.P50 = l.Result.Latency.P50
				if refP50 == 0 {
					refP50 = a.P50
				}
				a.ReferenceP50 = refP50
				a.DriftPct = 100 * (a.P50/refP50 - 1)
				a.Flagged = math.Abs(a.DriftPct) > anchorDriftFlagPct
			}
			b.Anchor = a
		}
	}
	for _, n := range blockOrder {
		doc.Blocks = append(doc.Blocks, *blocks[n])
	}

	type agg struct {
		reps   []logLine
		extras []repExtra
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
				a = &agg{}
				cells[l.Key] = a
				order = append(order, l.Key)
			}
			a.reps = append(a.reps, *l)
			a.extras = append(a.extras, repExtras(l, blocks[l.Block], timedOut[l.Block]))
		}
	}
	for _, k := range order {
		doc.Runs = append(doc.Runs, aggregate(cells[k].reps, cells[k].extras))
	}
	doc.Complete = missingCells(doc, o, p) == 0
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(o.Out, append(b, '\n'), 0o644)
}

// repExtra is the host evidence of one repetition, derived from its result
// and its block's baseline and anchor.
type repExtra struct {
	otherBusyCores    float64
	baselineBusyCores float64
	anchorDriftPct    *float64
	flags             []string
}

// repExtras computes a repetition's host evidence: the busy cores the
// benchmark's own processes cannot account for (machine busy cores minus
// cpu_us_per_op x rps), its block's baseline and anchor drift, and the
// flags (other_load, steal, anchor_drift, baseline_wait_timeout).
func repExtras(l *logLine, b *blockNote, baselineTimedOut bool) repExtra {
	r := l.Result
	e := repExtra{otherBusyCores: r.SystemCPUBusyCores - r.CPUUsPerOp*r.RPS/1e6, flags: []string{}}
	if e.otherBusyCores > otherBusyCoresFlag {
		e.flags = append(e.flags, "other_load")
	}
	if r.StealPct != nil && *r.StealPct > repStealFlagPct {
		e.flags = append(e.flags, "steal")
	}
	if b != nil {
		e.baselineBusyCores = b.BaselineBusyCores
		if b.Anchor != nil && b.Anchor.Err == "" {
			d := b.Anchor.DriftPct
			e.anchorDriftPct = &d
			if b.Anchor.Flagged {
				e.flags = append(e.flags, "anchor_drift")
			}
		}
	}
	if baselineTimedOut {
		e.flags = append(e.flags, "baseline_wait_timeout")
	}
	return e
}

func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}

// aggregate takes the median of every figure across a cell's repetitions;
// flags are the union and refused-stream counts the maximum.
func aggregate(reps []logLine, extras []repExtra) run {
	l := reps[0]
	med := func(f func(cellResult) float64) float64 {
		var xs []float64
		for _, r := range reps {
			xs = append(xs, f(*r.Result))
		}
		return median(xs)
	}
	medPtr := func(f func(cellResult) *float64) *float64 {
		var xs []float64
		for _, r := range reps {
			if v := f(*r.Result); v != nil {
				xs = append(xs, *v)
			}
		}
		if len(xs) == 0 {
			return nil
		}
		m := median(xs)
		return &m
	}
	medInt := func(f func(cellResult) *int) *int {
		var xs []float64
		for _, r := range reps {
			if v := f(*r.Result); v != nil {
				xs = append(xs, float64(*v))
			}
		}
		if len(xs) == 0 {
			return nil
		}
		m := int(median(xs))
		return &m
	}
	maxU := func(f func(cellResult) *uint64) *uint64 {
		var out *uint64
		for _, r := range reps {
			if v := f(*r.Result); v != nil && (out == nil || *v > *out) {
				x := *v
				out = &x
			}
		}
		return out
	}
	var ops int64
	var detail []repSummary
	var others, baselines, drifts []float64
	flagSet := map[string]bool{}
	flagged := 0
	for i, r := range reps {
		ops += r.Result.Ops
		e := extras[i]
		detail = append(detail, repSummary{
			P50: r.Result.Latency.P50, P99: r.Result.Latency.P99, RPS: r.Result.RPS, At: r.At, Block: r.Block,
			SystemCPUPercent: r.Result.SystemCPUPercent, SystemCPUBusyCores: r.Result.SystemCPUBusyCores, StealPct: r.Result.StealPct,
			CPUUsPerOp: r.Result.CPUUsPerOp, OtherBusyCores: e.otherBusyCores, BaselineBusyCores: e.baselineBusyCores,
			AnchorDriftPct: e.anchorDriftPct, Flags: e.flags, ClientThreads: r.Result.ClientThreads, ServerThreads: r.Result.ServerThreads,
			Wake: r.Result.Wake, RefusedStreamsSent: r.Result.RefusedStreamsSent, RefusedStreamsReceived: r.Result.RefusedStreamsReceived,
		})
		others = append(others, e.otherBusyCores)
		baselines = append(baselines, e.baselineBusyCores)
		if e.anchorDriftPct != nil {
			drifts = append(drifts, *e.anchorDriftPct)
		}
		for _, f := range e.flags {
			flagSet[f] = true
		}
		if len(e.flags) > 0 {
			flagged++
		}
	}
	hostFlags := []string{}
	for f := range flagSet {
		hostFlags = append(hostFlags, f)
	}
	sort.Strings(hostFlags)
	var drift *float64
	if len(drifts) > 0 {
		m := median(drifts)
		drift = &m
	}
	// Configuration read-backs and wake data come from the repetition whose
	// p50 is the median one.
	sorted := append([]logLine(nil), reps...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Result.Latency.P50 < sorted[j].Result.Latency.P50 })
	mid := sorted[len(sorted)/2].Result
	cpu := med(func(r cellResult) float64 { return r.CPUUsPerOp })
	rss := med(func(r cellResult) float64 { return r.RSSPeakMB })
	rssC := med(func(r cellResult) float64 { return r.RSSClientMB })
	rssS := med(func(r cellResult) float64 { return r.RSSServerMB })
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
			Mode: mid.Connect.Mode, Connections: mid.Connect.Connections, Measures: mid.Connect.Measures,
			TotalMs:      med(func(r cellResult) float64 { return r.Connect.TotalMs }),
			P50Ms:        med(func(r cellResult) float64 { return r.Connect.P50Ms }),
			P99Ms:        med(func(r cellResult) float64 { return r.Connect.P99Ms }),
			MaxMs:        med(func(r cellResult) float64 { return r.Connect.MaxMs }),
			ReadyTotalMs: med(func(r cellResult) float64 { return r.Connect.ReadyTotalMs }),
			ReadyP50Ms:   med(func(r cellResult) float64 { return r.Connect.ReadyP50Ms }),
			ReadyP99Ms:   med(func(r cellResult) float64 { return r.Connect.ReadyP99Ms }),
			ReadyMaxMs:   med(func(r cellResult) float64 { return r.Connect.ReadyMaxMs }),
		},
		StealPct:               medPtr(func(r cellResult) *float64 { return r.StealPct }),
		OtherBusyCores:         median(others),
		BaselineBusyCores:      median(baselines),
		AnchorDriftPct:         drift,
		HostFlags:              hostFlags,
		HostFlaggedReps:        flagged,
		ClientThreads:          medInt(func(r cellResult) *int { return r.ClientThreads }),
		ServerThreads:          medInt(func(r cellResult) *int { return r.ServerThreads }),
		RefusedStreamsSent:     maxU(func(r cellResult) *uint64 { return r.RefusedStreamsSent }),
		RefusedStreamsReceived: maxU(func(r cellResult) *uint64 { return r.RefusedStreamsReceived }),
		SHMImpl:                l.Impl,
		Ops:                    ops,
		Wake:                   mid.Wake,
		RepetitionsDetail:      detail,
	}
	if cpu > 0 {
		out.CPUUsPerOp = &cpu
	}
	if rss > 0 {
		out.RSSPeakMB = &rss
	}
	if rssC > 0 {
		out.RSSPeakMBClient = &rssC
	}
	if rssS > 0 {
		out.RSSPeakMBServer = &rssS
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
			modelMultiplexed: "one client, one ClientConn and connection, N concurrent calls; SHM single-stream off. Equal arm: both transports limit a connection to 100 streams (SHM declares it in the data segment, UDS advertises SETTINGS_MAX_CONCURRENT_STREAMS) and above 100 calls the excess queue for stream slots. Default arm: library defaults, no limit in Go (all N calls are concurrent streams)",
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
		ThroughputUnit:    "MiB/s (2^20 B), one direction",
		Quiescence: map[string]any{
			"other_busy_cores_threshold": otherBusyCoresFlag,
			"anchor_drift_threshold_pct": anchorDriftFlagPct,
			"anchor_cell":                "uds/unary/1B/c1/multiplexed",
			"anchor_arm":                 armEqual,
			"anchor_warmup_s":            anchorWarmupS,
			"anchor_duration_s":          o.AnchorDurationS,
			"baseline_window_s":          baselineWindowS,
			"baseline_quiet_cores":       baselineQuietCores,
			"baseline_quiet_steal_pct":   baselineQuietStealPct,
			"max_wait_s":                 o.BaselineMaxWaitS,
			"steal_flag_pct":             repStealFlagPct,
			"notes": "At the start of every block: an idle baseline with no benchmark process running (waiting, at most max_wait_s, while it is above " +
				"baseline_quiet_cores busy cores or baseline_quiet_steal_pct steal; then measuring anyway, flagged baseline_wait_timeout), then the anchor cell. " +
				"Per repetition: other_busy_cores = system_cpu_busy_cores - cpu_us_per_op*rps/1e6 (busy cores the benchmark's own processes do not account for), " +
				"flagged other_load above the threshold; steal above steal_flag_pct is flagged steal; a block whose anchor p50 drifts more than the threshold " +
				"from this file's first anchor flags its repetitions anchor_drift. Compare runs only through within-cell SHM/UDS ratios.",
		},
		Blocks:            []blockNote{},
		BaseTag:           baseTag,
		CorePatched:       true,
		CorePatches:       corePatches,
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

// baseTag is the upstream release the measured tree is based on.
const baseTag = "v1.86.0"

// corePatches lists what the measured tree changes in grpc-go core outside
// the SHM transports' own packages (git diff v1.86.0 -- core). The HTTP/2
// (UDS) send path takes upstream code: INLINE_TX is entered only for streams
// that offer it, and the buffer pool, encode, unmarshal and connection
// flow-control code are stock.
var corePatches = []string{
	"stream interfaces: core drives client/server transport streams through ClientStreamIface/ServerStreamIface (clientconn.go, server.go, stream.go, internal/transport) instead of the concrete *ClientStream/*ServerStream; the HTTP/2 streams implement them unchanged",
	"internal/transport.ClientStream.ct and ServerStream.st are interfaces (the HTTP/2 transport is one implementation, the in-tree SHM transport the other): per-stream calls into the transport go through an interface",
	"stream.go SendMsg (client and server): an INLINE_TX (WriteProto) block, entered only when the transport stream offers it (CanWriteProto, recorded once per stream; false for HTTP/2) and the codec is grpc-go's proto codec; bufferForRetryLocked tolerates a nil cleanup",
	"transport selection: resolver.Address.TransportType and tagged accepted connections select a transport registered with experimental/transport (clientconn.go, server.go, internal/transport/d1_adapter.go); untagged connections use HTTP/2",
	"connection-setup hooks for the in-tree SHM transport: ClientTransportProvider / ServerTransportProvider type assertions when a transport is created (http2_client.go, http2_server.go)",
	"internal/transport.Stream carries fields used only by the SHM transport",
	"an init() registering the in-tree shm resolver scheme (internal/transport/resolver.go)",
	"benchmark/stats: a Transport feature dimension for benchmain",
}

// remeasure starts a new generation for the given cells (both transports);
// the caller then re-runs their blocks in both arms.
func remeasure(out string, cells []string, reason string) error {
	if reason == "" {
		return fmt.Errorf("a remeasure needs a reason")
	}
	return appendLog(out+"l", logLine{Kind: "remeasure", At: utcNow(), Cells: cells, Text: reason})
}
