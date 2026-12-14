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
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc/benchmark"
)

// runServer is the `-role=server` entry point. It is executed in its own
// process: this is what makes the measurement a genuine interprocess one.
//
// It speaks a minimal line protocol with its parent over stdin/stdout:
//
//	server -> parent : "READY <addr>"        once listening
//	parent -> server : "STAT"
//	server -> parent : "STAT <userS> <sysS> <peakRSSBytes>"
//	parent -> server : "QUIT"
//
// The STAT exchange is what lets the parent attribute server-side CPU to the
// measurement window specifically, rather than to the process lifetime.
func runServer(cfg cellConfig) error {
	prof, err := profileByName(cfg.Arm)
	if err != nil {
		return err
	}
	// Must happen before the listener (and hence any transport) exists:
	// the SHM flow-control knobs are read at transport construction.
	prof.applyProcessGlobals()

	lis, ep, cleanup, err := listen(cfg.Transport, cfg.Impl, cfg.Name)
	if err != nil {
		return err
	}
	defer cleanup()

	stop := benchmark.StartServer(benchmark.ServerInfo{
		Type:     "protobuf",
		Listener: lis,
	}, prof.serverOpts()...)
	defer stop()

	out := bufio.NewWriter(os.Stdout)
	fmt.Fprintf(out, "READY %s\n", ep.addr)
	out.Flush()

	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		switch strings.TrimSpace(in.Text()) {
		case "STAT":
			user, sys, err := selfCPU()
			if err != nil {
				fmt.Fprintf(out, "STAT 0 0 0\n")
				out.Flush()
				continue
			}
			rss, err := selfPeakRSS()
			if err != nil {
				rss = 0
			}
			fmt.Fprintf(out, "STAT %f %f %d\n",
				user.Seconds(), sys.Seconds(), rss)
			out.Flush()
		case "QUIT":
			return nil
		}
	}
	// Parent closed stdin or died; shut down rather than linger holding a
	// shared-memory segment.
	return nil
}
