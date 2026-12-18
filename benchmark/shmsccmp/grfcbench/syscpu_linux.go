//go:build linux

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
	"strconv"
	"strings"
)

const systemCPUMethod = "/proc/stat aggregate cpu line over the measurement window: system_cpu_percent is busy time excluding steal as a percent of all logical CPUs' time ((total-idle-iowait-steal)/total); steal_pct is steal/total, reported separately (a VM's hypervisor steal is not this machine's work)"

type sysCPUSample struct{ idle, steal, total uint64 }

// sampleSystemCPU reads the aggregate "cpu" line of /proc/stat.
func sampleSystemCPU() (sysCPUSample, error) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return sysCPUSample{}, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 5 || fields[0] != "cpu" {
			continue
		}
		var s sysCPUSample
		for i, v := range fields[1:] {
			n, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				return sysCPUSample{}, err
			}
			// guest and guest_nice (fields 9, 10) are already counted in
			// user and nice.
			if i >= 8 {
				break
			}
			s.total += n
			switch i {
			case 3, 4: // idle, iowait
				s.idle += n
			case 7: // steal
				s.steal += n
			}
		}
		return s, nil
	}
	return sysCPUSample{}, fmt.Errorf("no aggregate cpu line in /proc/stat")
}

// cpuShares returns, between two samples, the busy share excluding steal
// and the steal share, both in percent of all logical CPUs' time.
func cpuShares(a, b sysCPUSample) (busy float64, steal *float64) {
	total := float64(b.total - a.total)
	if total <= 0 {
		z := 0.0
		return 0, &z
	}
	st := float64(b.steal - a.steal)
	busy = 100 * (total - float64(b.idle-a.idle) - st) / total
	sp := 100 * st / total
	return busy, &sp
}
