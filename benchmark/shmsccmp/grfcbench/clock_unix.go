//go:build !windows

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

import "time"

// On Linux, Go's monotonic clock is clock_gettime(CLOCK_MONOTONIC), which
// has nanosecond resolution and is read through the vDSO without a syscall.
// No special handling is needed here; the Windows build of this file exists
// only because that platform's time.Now() is tick-quantised.

var clockBase = time.Now()

// nowTick returns nanoseconds since process start, from the monotonic clock.
func nowTick() int64 { return int64(time.Since(clockBase)) }

// tickToNs is the identity on platforms whose ticks are already nanoseconds.
func tickToNs(delta int64) int64 {
	if delta < 0 {
		return 0
	}
	return delta
}

// clockResolutionNs reports the nominal resolution of the measurement clock.
func clockResolutionNs() float64 { return 1 }
