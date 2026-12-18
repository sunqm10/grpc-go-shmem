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
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// selfCPU returns the cumulative user and kernel CPU time consumed by the
// current process. GetProcessTimes reports FILETIME units of 100 ns.
func selfCPU() (user, sys time.Duration, err error) {
	var creation, exit, kernelFT, userFT windows.Filetime
	h := windows.CurrentProcess()
	if err := windows.GetProcessTimes(h, &creation, &exit, &kernelFT, &userFT); err != nil {
		return 0, 0, err
	}
	const tick = 100 * time.Nanosecond
	userTicks := int64(userFT.HighDateTime)<<32 | int64(userFT.LowDateTime)
	sysTicks := int64(kernelFT.HighDateTime)<<32 | int64(kernelFT.LowDateTime)
	return time.Duration(userTicks) * tick, time.Duration(sysTicks) * tick, nil
}

// processMemoryCounters mirrors PSAPI_PROCESS_MEMORY_COUNTERS. x/sys/windows
// wraps several psapi entry points but not GetProcessMemoryInfo, so the
// struct and the proc are declared here rather than pulling in a dependency
// for one call.
type processMemoryCounters struct {
	cb                         uint32
	pageFaultCount             uint32
	peakWorkingSetSize         uintptr
	workingSetSize             uintptr
	quotaPeakPagedPoolUsage    uintptr
	quotaPagedPoolUsage        uintptr
	quotaPeakNonPagedPoolUsage uintptr
	quotaNonPagedPoolUsage     uintptr
	pagefileUsage              uintptr
	peakPagefileUsage          uintptr
}

var (
	modpsapi                 = windows.NewLazySystemDLL("psapi.dll")
	procGetProcessMemoryInfo = modpsapi.NewProc("GetProcessMemoryInfo")
)

// selfPeakRSS returns the peak working-set size of the current process in
// bytes. This is the Windows analogue of ru_maxrss.
func selfPeakRSS() (uint64, error) {
	var mc processMemoryCounters
	mc.cb = uint32(unsafe.Sizeof(mc))
	r, _, e := procGetProcessMemoryInfo.Call(
		uintptr(windows.CurrentProcess()),
		uintptr(unsafe.Pointer(&mc)),
		uintptr(mc.cb),
	)
	if r == 0 {
		return 0, e
	}
	return uint64(mc.peakWorkingSetSize), nil
}

// selfThreads is not implemented on Windows.
func selfThreads() int { return -1 }
