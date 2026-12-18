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

// Command grfcbench produces the Go data for gRFC G3 (shared-memory
// transport), with the same matrix, arms, presets and results format as the
// .NET implementation's benchmarks, so the two can be compared cell by
// cell. See README.md next to this file and ../run_g3_matrix.sh.
//
// Roles (-role):
//
//	block      measure one block: one arm, concurrency model, workload and
//	           payload, every concurrency level, SHM and UDS repetitions
//	           interleaved back to back; append to <out>l and rewrite <out>.
//	           -suite=grfcbench (cross-process, the default) or official
//	           (stock benchmain).
//	cell       one repetition of one transport of one cell (spawns server).
//	server     the server process of a cell.
//	check      consistency check of a default/equal pair.
//	remeasure  start a new generation for cells; rerun their blocks after.
//	settings   print the SHM transport's settings in this process.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
)

func main() {
	var (
		role      = flag.String("role", "", "block | cell | server | check | remeasure | settings")
		suite     = flag.String("suite", "grfcbench", "grfcbench | official")
		trans     = flag.String("transport", transportSHM, "shm | uds")
		impl      = flag.String("impl", implPlugin, "plugin (headline) | mono (reference)")
		arm       = flag.String("arm", armDefault, "default | equal")
		model     = flag.String("model", modelMultiplexed, "multiplexed | clients")
		workload  = flag.String("workload", "unary", "unary | streaming")
		payload   = flag.Int("payload", 1024, "payload bytes")
		conc      = flag.Int("concurrency", 1, "concurrency (cell/server)")
		concList  = flag.String("concurrency-list", "1,10,100,1000", "concurrency levels of a block")
		warmup    = flag.Float64("warmup", 5, "warm-up seconds")
		duration  = flag.Float64("duration", 30, "measured seconds")
		reps      = flag.Int("reps", 3, "repetitions")
		name      = flag.String("name", "", "rendezvous name (cell/server)")
		profile   = flag.String("shm-profile", "default", "SHM preset from shm_profiles.json")
		out       = flag.String("out", "", "results.json path (block/remeasure)")
		hostNote  = flag.String("host-note", "", "free-text host qualifier recorded in results")
		official  = flag.String("official", "", "benchmain (benchmark/benchmain/shmsc) binary for -suite=official")
		defFile   = flag.String("default", "", "default-arm results.json (check)")
		eqFile    = flag.String("equal", "", "equal-arm results.json (check)")
		tolerance = flag.Float64("tolerance", 0.2, "allowed relative difference (check)")
		cells     = flag.String("cells", "", "comma-separated cells, e.g. unary/1024B/c1/clients (remeasure)")
		reason    = flag.String("reason", "", "why the cells are re-measured (remeasure)")
		field     = flag.String("field", "", "preset field: env | concurrency | payloads | os | in_profile (preset)")
		maxWait   = flag.Float64("baseline-max-wait", 600, "block: longest wait in seconds for a quiet host before measuring anyway (flagged)")
		anchorDur = flag.Float64("anchor-duration", defaultAnchorDurationS, "block: the anchor cell's measured seconds; 0 skips it")
	)
	flag.Parse()

	c := cellConfig{Transport: *trans, Impl: *impl, Arm: *arm, Model: *model, Workload: *workload, Payload: *payload,
		Concurrency: *conc, WarmupS: *warmup, DurationS: *duration, Name: *name, Preset: *profile}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	switch *role {
	case "server":
		if err := runServer(c); err != nil {
			fmt.Fprintf(os.Stderr, "server: %v\n", err)
			os.Exit(1)
		}
	case "cell":
		res, err := runCell(ctx, c)
		if err != nil {
			res = cellResult{Err: err.Error()}
		}
		json.NewEncoder(os.Stdout).Encode(res)
	case "block":
		var levels []int
		for _, s := range strings.Split(*concList, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(s))
			if err != nil {
				fail("bad -concurrency-list: %v", err)
			}
			levels = append(levels, n)
		}
		if *out == "" {
			fail("-out is required")
		}
		err := runBlock(ctx, blockOpts{Suite: *suite, Arm: *arm, Model: *model, Workload: *workload, Payload: *payload,
			Concurrency: levels, Reps: *reps, WarmupS: *warmup, DurationS: *duration, Preset: *profile, Impl: *impl,
			Out: *out, HostNote: *hostNote, Official: *official, BaselineMaxWaitS: *maxWait, AnchorDurationS: *anchorDur})
		if err != nil {
			fmt.Fprintf(os.Stderr, "block: %v\n", err)
			if strings.HasPrefix(err.Error(), "STOP") {
				os.Exit(4)
			}
			os.Exit(1)
		}
	case "check":
		flagged, err := runCheck(*defFile, *eqFile, *tolerance)
		if err != nil {
			fmt.Println(err)
			os.Exit(2)
		}
		if flagged > 0 {
			os.Exit(1)
		}
	case "remeasure":
		if *out == "" || *cells == "" {
			fail("-out and -cells are required")
		}
		if err := remeasure(*out, strings.Split(*cells, ","), *reason); err != nil {
			fail("%v", err)
		}
	case "settings":
		b, _ := json.MarshalIndent(shmSettings(), "", "  ")
		fmt.Println(string(b))
	case "preset":
		// For run_g3_matrix.sh: print one field of a preset as shell words.
		p, err := presetByName(*profile)
		if err != nil {
			fail("%v", err)
		}
		ints := func(xs []int) string {
			var s []string
			for _, x := range xs {
				s = append(s, strconv.Itoa(x))
			}
			return strings.Join(s, " ")
		}
		switch *field {
		case "env":
			var kv []string
			for k, v := range p.Env {
				kv = append(kv, k+"="+v)
			}
			fmt.Println(strings.Join(kv, " "))
		case "concurrency":
			fmt.Println(ints(p.Concurrency))
		case "payloads":
			fmt.Println(ints(p.Payloads))
		case "os":
			fmt.Println(strings.Join(p.OS, " "))
		case "in_profile":
			if p.InSHMH2Profile {
				fmt.Println("yes")
			} else {
				fmt.Println("no")
			}
		default:
			fail("unknown -field %q", *field)
		}
	default:
		fail("unknown -role %q", *role)
	}
}

func fail(f string, a ...any) {
	fmt.Fprintf(os.Stderr, f+"\n", a...)
	os.Exit(2)
}
