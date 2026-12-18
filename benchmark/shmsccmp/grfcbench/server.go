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
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc/benchmark"
)

// runServer is the `-role=server` entry point, always its own OS process.
//
// Line protocol with the parent (the cell process):
//
//	server -> parent : READY <addr> <settings-json>
//	parent -> server : STAT
//	server -> parent : STAT <cpu-seconds> <peak-rss-bytes> <eventfd-wakes> <eventfd-waits> <peak-threads> <runtime-counters-json>
//	parent -> server : QUIT
//
// settings-json is the SHM transport's own report of the parameters in
// effect in this process (empty object for UDS). peak-threads is the most OS
// threads the process had since READY (-1 where unsupported);
// runtime-counters-json is shmsc.CurrentRuntimeCounters (what the server's
// SHM transport did on the wire; all zero for UDS).
func runServer(c cellConfig) error {
	p, err := presetByName(c.Preset)
	if err != nil {
		return err
	}
	if err := p.checkEnv(); err != nil {
		return err
	}
	if err := p.checkApplied(); err != nil {
		return err
	}
	if err := validateCell(c); err != nil {
		return err
	}

	lis, addr, cleanup, err := listen(c)
	if err != nil {
		return err
	}
	defer cleanup()
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis}, serverOptions(c.Transport, c.Arm)...)
	defer stop()

	settings := []byte("{}")
	if c.Transport == transportSHM {
		settings, _ = json.Marshal(shmSettings())
	}
	threads := startThreadSampler()
	out := bufio.NewWriter(os.Stdout)
	fmt.Fprintf(out, "READY %s %s\n", addr, settings)
	out.Flush()

	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		switch strings.TrimSpace(in.Text()) {
		case "STAT":
			u, s, _ := selfCPU()
			rss, _ := selfPeakRSS()
			wake, wait := shmWakeSyscalls()
			counters, _ := json.Marshal(shmRuntimeCounters())
			fmt.Fprintf(out, "STAT %f %d %d %d %d %s\n", (u + s).Seconds(), rss, wake, wait, threads.current(), counters)
			out.Flush()
		case "QUIT":
			return nil
		}
	}
	return nil
}
