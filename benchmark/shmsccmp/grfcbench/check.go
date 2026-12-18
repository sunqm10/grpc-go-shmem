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
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
)

// Consistency check: flag cells measured while the machine was disturbed.
// A port of the .NET implementation's check_consistency.py, same pairs and
// default tolerance:
//
//  1. SHM, every cell present in both arms. The arms configure SHM
//     identically (only UDS changes), so SHM must agree everywhere.
//  2. UDS 1 B and 1 KiB at concurrency 1 across the arms (.NET: the arms
//     differ only in windows, which cannot bind one small message). In Go
//     this pair is printed but NOT counted: setting a window turns off
//     grpc-go's BDP estimator, which changes small-call latency for real.
//  3. UDS concurrency 1, multiplexed vs clients, within each arm: both are
//     one connection with one call in flight on an identically configured
//     UDS.
//
// A ratio outside the tolerance means one side ran while the machine was
// disturbed; re-measure that stretch (-role=remeasure, then rerun its
// blocks in both arms).
//
//  4. Runtime evidence, every cell of both files (counted): what the
//     transports did on the wire matches the configuration claimed. SHM: no
//     window growth, no BDP PING or update, no refused stream, no pre-credit
//     where a message fits one DATA frame; both transports: the largest DATA
//     frame each direction carried is one whole message (payload + 5-byte
//     prefix + the request/response proto's own few bytes), or the frame cap
//     when a message is larger; Linux SHM observed the eventfd wake.

type ckKey struct {
	workload, transport string
	payload, conc       int
	model               string
}

func (k ckKey) String() string {
	return fmt.Sprintf("%s/%s/%dB/c%d/%s", k.workload, k.transport, k.payload, k.conc, k.model)
}

func loadIndex(path string) (map[ckKey]run, string, error) {
	idx, name, _, err := loadIndexDoc(path)
	return idx, name, err
}

func loadIndexDoc(path string) (map[ckKey]run, string, document, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, "", document{}, err
	}
	var doc document
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, "", document{}, err
	}
	idx := map[ckKey]run{}
	for _, r := range doc.Runs {
		idx[ckKey{r.Workload, r.Transport, r.PayloadBytes, r.Concurrency, r.ConcurrencyModel}] = r
	}
	name, _ := doc.SHMProfile["name"].(string)
	if name == "" {
		name = "default"
	}
	return idx, name, doc, nil
}

// lpmOverhead bounds the bytes a SimpleRequest/SimpleResponse adds to its
// payload body on the wire (field tags and lengths) plus the 5-byte
// length prefix.
const lpmOverhead = 64

func num(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	case uint64:
		return float64(x), true
	case uint32:
		return float64(x), true
	}
	return 0, false
}

// runtimeViolations checks one cell's runtime evidence (rule 4).
func runtimeViolations(r run, osName string) []string {
	var out []string
	h2 := r.HTTP2
	if h2 == nil {
		return []string{"no http2 block"}
	}
	frameCap := 0.0
	for _, d := range []string{"client_to_server", "server_to_client"} {
		m, _ := h2[d].(map[string]any)
		if m == nil {
			continue
		}
		mf, _ := num(m["max_frame"])
		frameCap = mf
		largest, ok := num(m["largest_data_frame_sent"])
		if !ok {
			// benchmain cannot read UDS back (configured values only);
			// grfcbench reads the same configuration from the wire.
			if r.Transport == transportSHM {
				out = append(out, d+": no largest_data_frame_sent")
			}
			continue
		}
		msgMin := float64(r.PayloadBytes) + 5
		if msgMin+lpmOverhead <= mf {
			if largest < msgMin || largest > msgMin+lpmOverhead {
				out = append(out, fmt.Sprintf("%s: largest DATA frame %.0f B, want one whole message (%.0f..%.0f B)", d, largest, msgMin, msgMin+lpmOverhead))
			}
		} else if largest != mf {
			out = append(out, fmt.Sprintf("%s: largest DATA frame %.0f B, want the frame cap %.0f B", d, largest, mf))
		}
		if r.Transport != transportSHM {
			continue
		}
		for _, k := range []string{"window_grown_bytes", "bdp_pings_sent", "bdp_updates_applied"} {
			if v, ok := num(m[k]); ok && v != 0 {
				out = append(out, fmt.Sprintf("%s: %s = %.0f, want 0", d, k, v))
			}
		}
		if v, ok := num(m["precredit_bytes"]); ok && v != 0 && float64(r.PayloadBytes)+5+lpmOverhead <= mf {
			out = append(out, fmt.Sprintf("%s: precredit_bytes = %.0f for a message that fits one frame, want 0", d, v))
		}
	}
	if r.Transport == transportSHM {
		if rc, ok := h2["runtime_counters"].(map[string]any); ok {
			for _, k := range []string{"window_grown_bytes", "bdp_pings_sent", "bdp_updates_applied"} {
				if v, ok := num(rc[k]); ok && v != 0 {
					out = append(out, fmt.Sprintf("%s = %.0f, want 0", k, v))
				}
			}
			if v, ok := num(rc["precredit_bytes"]); ok && v != 0 && float64(r.PayloadBytes)+5+lpmOverhead <= frameCap {
				out = append(out, fmt.Sprintf("precredit_bytes = %.0f for a message that fits one frame, want 0", v))
			}
		}
		if r.RefusedStreamsSent != nil && *r.RefusedStreamsSent != 0 {
			out = append(out, fmt.Sprintf("refused_streams_sent = %d, want 0", *r.RefusedStreamsSent))
		}
		if r.RefusedStreamsReceived != nil && *r.RefusedStreamsReceived != 0 {
			out = append(out, fmt.Sprintf("refused_streams_received = %d, want 0", *r.RefusedStreamsReceived))
		}
		if osName == "linux" {
			if obs, _ := r.Wake["observed"].(string); obs != "eventfd" {
				out = append(out, fmt.Sprintf("wake observed %q, want eventfd", obs))
			}
		}
	}
	return out
}

// checkRuntime applies rule 4 to every cell of a file and prints the
// violations and a summary of host-flagged cells.
func checkRuntime(label, path string) (int, error) {
	idx, _, doc, err := loadIndexDoc(path)
	if err != nil {
		return 0, err
	}
	var keys []ckKey
	for k := range idx {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	fmt.Printf("\n4. Runtime evidence (%s arm)\n", label)
	bad, hostFlagged := 0, 0
	for _, k := range keys {
		r := idx[k]
		if len(r.HostFlags) > 0 {
			hostFlagged++
		}
		if v := runtimeViolations(r, doc.OS); len(v) > 0 {
			bad++
			for _, x := range v {
				fmt.Printf("%-44s %s\n", k, x)
			}
		}
	}
	fmt.Printf("  %d cell(s) checked, %d with violations; %d cell(s) with host flags (informational)\n", len(keys), bad, hostFlagged)
	return bad, nil
}

func compare(labelA string, a map[ckKey]run, labelB string, b map[ckKey]run, keys []ckKey, tol float64, title string) int {
	fmt.Printf("\n%s\n%-44s%11s%11s%8s\n", title, "cell", labelA, labelB, "ratio")
	flagged, checked := 0, 0
	for _, k := range keys {
		x, okx := a[k]
		y, oky := b[k]
		if !okx || !oky || x.Latency.P50 == 0 || y.Latency.P50 == 0 {
			continue
		}
		ratio := x.Latency.P50 / y.Latency.P50
		bad := math.Abs(ratio-1) > tol
		mark := ""
		if bad {
			flagged++
			mark = "  <-- DISTURBED"
		}
		checked++
		fmt.Printf("%-44s%11.1f%11.1f%8.2f%s\n", k, x.Latency.P50, y.Latency.P50, ratio, mark)
	}
	fmt.Printf("  %d pair(s) checked, %d flagged\n", checked, flagged)
	return flagged
}

// runCheck returns the number of flagged pairs, or an error if the files are
// not two arms of one run.
func runCheck(defaultPath, equalPath string, tol float64) (int, error) {
	d, pd, err := loadIndex(defaultPath)
	if err != nil {
		return 0, err
	}
	e, pe, err := loadIndex(equalPath)
	if err != nil {
		return 0, err
	}
	if pd != pe {
		return 0, fmt.Errorf("the two files use different SHM profiles (%s vs %s); they are not arms of one run", pd, pe)
	}
	fmt.Printf("SHM profile: %s\n", pd)

	var shm []ckKey
	for k := range d {
		if _, ok := e[k]; ok && k.transport == transportSHM {
			shm = append(shm, k)
		}
	}
	sort.Slice(shm, func(i, j int) bool { return shm[i].String() < shm[j].String() })
	flagged := compare("default us", d, "equal us", e, shm, tol, "1. SHM, default vs equal (identical SHM configuration)")

	var udsSmall []ckKey
	for _, w := range contractWorkloads {
		for _, p := range []int{1, 1024} {
			for _, m := range contractModels {
				udsSmall = append(udsSmall, ckKey{w, transportUDS, p, 1, m})
			}
		}
	}
	// Rule 2 is informational in Go: its premise (windows cannot bind one
	// small message) does not hold for grpc-go. Setting either HTTP/2 window
	// turns off grpc-go's BDP estimator, and that alone made UDS unary 1 B at
	// c1 about 25-30% slower (147 vs 194 us p50, three interleaved 10 s
	// rounds; benchmain mean 166 vs 202 us with either window option alone,
	// Windows). A gating rule would flag that real, reproducible effect as a
	// disturbance in every run. The ratios are still printed.
	info := compare("default us", d, "equal us", e, udsSmall, tol, "2. UDS 1 B / 1 KiB at concurrency 1, default vs equal (informational in Go: the equal arm turns off grpc-go's BDP estimator, which measurably changes small-call latency)")
	if info > 0 {
		fmt.Printf("  (%d informational, not counted)\n", info)
	}

	for _, arm := range []struct {
		name string
		idx  map[ckKey]run
	}{{armDefault, d}, {armEqual, e}} {
		mux, cli := map[ckKey]run{}, map[ckKey]run{}
		var keys []ckKey
		for k, r := range arm.idx {
			if k.transport != transportUDS || k.conc != 1 || k.model != modelMultiplexed {
				continue
			}
			ck := k
			ck.model = modelClients
			if rc, ok := arm.idx[ck]; ok {
				nk := k
				nk.model = "c1"
				mux[nk], cli[nk] = r, rc
				keys = append(keys, nk)
			}
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
		flagged += compare("mux us", mux, "clients us", cli, keys, tol,
			fmt.Sprintf("3. UDS concurrency 1, multiplexed vs clients (%s arm)", arm.name))
	}
	for _, f := range []struct{ label, path string }{{armDefault, defaultPath}, {armEqual, equalPath}} {
		n, err := checkRuntime(f.label, f.path)
		if err != nil {
			return 0, err
		}
		flagged += n
	}
	fmt.Printf("\n%d pair(s) or cell(s) flagged\n", flagged)
	return flagged, nil
}
