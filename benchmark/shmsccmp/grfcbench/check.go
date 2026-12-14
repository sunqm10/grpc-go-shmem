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

type ckKey struct {
	workload, transport string
	payload, conc       int
	model               string
}

func (k ckKey) String() string {
	return fmt.Sprintf("%s/%s/%dB/c%d/%s", k.workload, k.transport, k.payload, k.conc, k.model)
}

func loadIndex(path string) (map[ckKey]run, string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, "", err
	}
	var doc document
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, "", err
	}
	idx := map[ckKey]run{}
	for _, r := range doc.Runs {
		idx[ckKey{r.Workload, r.Transport, r.PayloadBytes, r.Concurrency, r.ConcurrencyModel}] = r
	}
	name, _ := doc.SHMProfile["name"].(string)
	if name == "" {
		name = "default"
	}
	return idx, name, nil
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
	fmt.Printf("\n%d pair(s) flagged\n", flagged)
	return flagged, nil
}
