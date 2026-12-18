//go:build windows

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
	"unsafe"

	"golang.org/x/sys/windows"
)

const systemCPUMethod = "GetSystemTimes over the measurement window: system_cpu_percent is busy time as a percent of all logical CPUs' time; Windows reports no steal (steal_pct null)"

var procGetSystemTimes = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetSystemTimes")

// sysCPUSample is a machine-wide CPU time sample.
type sysCPUSample struct{ idle, total uint64 }

func ft(f windows.Filetime) uint64 { return uint64(f.HighDateTime)<<32 | uint64(f.LowDateTime) }

// sampleSystemCPU reads machine-wide idle and total CPU time. GetSystemTimes'
// kernel time includes idle time, so total = kernel + user.
func sampleSystemCPU() (sysCPUSample, error) {
	var idle, kernel, user windows.Filetime
	r, _, err := procGetSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if r == 0 {
		return sysCPUSample{}, err
	}
	return sysCPUSample{idle: ft(idle), total: ft(kernel) + ft(user)}, nil
}

// cpuShares returns the share of all logical CPUs' time between two samples
// that was not idle, and no steal figure (Windows has none).
func cpuShares(a, b sysCPUSample) (busy float64, steal *float64) {
	total := float64(b.total - a.total)
	if total <= 0 {
		return 0, nil
	}
	return 100 * (1 - float64(b.idle-a.idle)/total), nil
}
