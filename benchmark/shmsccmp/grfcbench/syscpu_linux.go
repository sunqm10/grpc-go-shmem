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

const systemCPUMethod = "/proc/stat aggregate cpu line, busy percent of all logical CPUs over the measurement window (idle+iowait counted idle)"

type sysCPUSample struct{ idle, total uint64 }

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
			if i == 3 || i == 4 { // idle, iowait
				s.idle += n
			}
		}
		return s, nil
	}
	return sysCPUSample{}, fmt.Errorf("no aggregate cpu line in /proc/stat")
}

func busyPercent(a, b sysCPUSample) float64 {
	total := float64(b.total - a.total)
	if total <= 0 {
		return 0
	}
	return 100 * (1 - float64(b.idle-a.idle)/total)
}
