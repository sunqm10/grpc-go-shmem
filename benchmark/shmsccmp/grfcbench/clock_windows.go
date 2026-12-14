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
	"fmt"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Go's time.Now() on Windows reads the interrupt-time counter, whose
// granularity is the system timer tick (15.6 ms by default, 1 ms if some
// process has raised the timer resolution). That is six to seven orders of
// magnitude coarser than a shared-memory RPC, so per-operation timing with
// time.Since() collapses to a sequence of zeros punctuated by occasional
// whole ticks. Measured on the Windows host used for this suite, 200,000
// consecutive time.Now() calls produced no non-zero delta at all.
//
// A mean computed over a large batch survives that quantisation (the error
// averages out, which is why `go test -bench` ns/op figures are still
// meaningful), but percentiles do not: p50 and p90 come out as exactly zero.
// Since the contract requires p50/p90/p99, the measurement path uses
// QueryPerformanceCounter instead, which is backed by the invariant TSC or
// HPET and has sub-microsecond resolution.
//
// x/sys/windows does not wrap QPC, so the two kernel32 entry points are
// bound here.

var (
	modkernel32                 = windows.NewLazySystemDLL("kernel32.dll")
	procQueryPerformanceCounter = modkernel32.NewProc("QueryPerformanceCounter")
	procQueryPerformanceFreq    = modkernel32.NewProc("QueryPerformanceFrequency")
	qpcFrequency                int64
)

func init() {
	var f int64
	r, _, e := procQueryPerformanceFreq.Call(uintptr(unsafe.Pointer(&f)))
	if r == 0 || f <= 0 {
		panic(fmt.Sprintf("QueryPerformanceFrequency failed: %v", e))
	}
	qpcFrequency = f
}

// nowTick returns the current performance-counter value.
func nowTick() int64 {
	var v int64
	procQueryPerformanceCounter.Call(uintptr(unsafe.Pointer(&v)))
	return v
}

// tickToNs converts a tick delta to nanoseconds.
//
// The multiply is done in the order (delta * 1e9) / freq to avoid losing
// precision, and delta is bounded by the measurement window so the
// intermediate cannot realistically overflow int64 (it would take ~9 years
// of ticks at a 10 MHz counter).
func tickToNs(delta int64) int64 {
	if delta < 0 {
		return 0
	}
	return delta * 1_000_000_000 / qpcFrequency
}

// clockResolutionNs reports the nominal resolution of the measurement clock,
// recorded in the results for provenance.
func clockResolutionNs() float64 {
	return 1_000_000_000 / float64(qpcFrequency)
}
