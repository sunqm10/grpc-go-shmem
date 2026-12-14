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

package engine

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
)

// Process-wide tuning from the environment.
//
// The spin and max-frame knobs were reachable only through package-internal
// functions (ConfigureShmSpinIterations, ConfigureShmMaxFrameSizeForBench),
// i.e. only by code compiled into this module. A benchmark or an operator
// outside the module had no way to turn them on. They are read once here, at
// package initialisation, so they apply to every transport this process
// creates on either side of a connection. Both are opt-in; unset means the
// default (no spin, the SHM/H2-1 profile's maximum frame).
//
//	SHM_SPIN_ITERS=N      adaptive pre-wait spin, upper bound N iterations
//	                      (0 = no spin; clamped to the platform limit).
//	SHM_MAX_FRAME_SIZE=N  cap DATA frames at N bytes (clamped to
//	                      [16384, 2^24-1]). The SHM/H2-1 profile fixes the
//	                      maximum frame at 2^24-1, so any other value is an
//	                      experiment OUTSIDE the profile, not a deployable
//	                      configuration.
//
// Any other SHM_* variable is not read by this package; envKnobs lists the
// recognised names so callers (e.g. benchmark drivers) can refuse unknown
// ones.
var envKnobs = []string{"SHM_SPIN_ITERS", "SHM_MAX_FRAME_SIZE"}

// envApplied records the knobs that were set and applied, name -> value as
// parsed. Read-only after init.
var envApplied = map[string]string{}

// envErrors records values that could not be applied. They are surfaced by
// CurrentSettings rather than panicking a library at import time.
var envErrors []string

func init() {
	if v, ok := os.LookupEnv("SHM_SPIN_ITERS"); ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 0 {
			envErrors = append(envErrors, fmt.Sprintf("SHM_SPIN_ITERS=%q: want a non-negative integer", v))
		} else {
			ConfigureShmSpinIterations(n)
			envApplied["SHM_SPIN_ITERS"] = strconv.Itoa(int(loadShmSpinMax()))
		}
	}
	if v, ok := os.LookupEnv("SHM_MAX_FRAME_SIZE"); ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n <= 0 {
			envErrors = append(envErrors, fmt.Sprintf("SHM_MAX_FRAME_SIZE=%q: want a positive integer", v))
		} else {
			ConfigureShmMaxFrameSizeForBench(n)
			envApplied["SHM_MAX_FRAME_SIZE"] = strconv.Itoa(shmMaxFrameSize)
		}
	}
}

// defaultListenerMaxStreams is the MaxStreams a listener writes into every
// data segment it creates, i.e. the per-connection stream limit clients
// obey. math.MaxUint32 declares no limit (the gRFC encodes "no declared
// limit" as 0; both mean the same to a client).
var defaultListenerMaxStreams = uint32(math.MaxUint32)

// Settings is a snapshot of the parameters new connections in this process
// use, read from the variables the transport actually consults (not from
// documentation). See shmsc.CurrentSettings.
type Settings struct {
	StreamWindow        int
	ConnWindow          int
	MaxFrame            int
	DeclaredMaxStreams  int
	SpinIterations      int
	SpinLimit           int
	WakeMechanism       string
	RecognisedEnv       []string
	AppliedEnv          map[string]string
	EnvErrors           []string
	InSHMH2Profile      bool
	OutOfProfileReasons []string
}

// CurrentSettings returns the process-wide settings in effect.
func CurrentSettings() Settings {
	s := Settings{
		StreamWindow:       shmInitialWindowSize,
		ConnWindow:         maxWindowSize,
		MaxFrame:           shmMaxFrameSize,
		DeclaredMaxStreams: declaredMaxStreams(),
		SpinIterations:     int(loadShmSpinMax()),
		SpinLimit:          spinIterationsLimit,
		RecognisedEnv:      append([]string(nil), envKnobs...),
		AppliedEnv:         map[string]string{},
		EnvErrors:          append([]string(nil), envErrors...),
	}
	for k, v := range envApplied {
		s.AppliedEnv[k] = v
	}
	switch runtime.GOOS {
	case "linux":
		if shmDataSegWakeEnabled() {
			s.WakeMechanism = "eventfd"
		} else {
			s.WakeMechanism = "futex"
		}
	case "windows":
		s.WakeMechanism = "windows-named-event"
	default:
		s.WakeMechanism = "unsupported"
	}
	if s.MaxFrame != h2MaxFramePayload {
		s.OutOfProfileReasons = append(s.OutOfProfileReasons,
			fmt.Sprintf("max frame %d != 2^24-1 fixed by the SHM/H2-1 profile", s.MaxFrame))
	}
	sort.Strings(s.OutOfProfileReasons)
	s.InSHMH2Profile = len(s.OutOfProfileReasons) == 0
	return s
}

// WakeSyscalls returns the process's cumulative eventfd wake and wait
// syscall counts (Linux; zero elsewhere). A caller that sees eventfd
// configured but no eventfd syscalls across an active measurement is
// looking at connections that fell back to the futex path.
func WakeSyscalls() (wake, wait uint64) {
	c := LoadShmDataSegWakeCounters()
	return c.WakeSyscalls, c.WaitSyscalls
}

// declaredMaxStreams reports the per-connection stream limit listeners in
// this process declare: 0 for none (the gRFC's encoding of "no limit").
func declaredMaxStreams() int {
	if defaultListenerMaxStreams == math.MaxUint32 {
		return 0
	}
	return int(defaultListenerMaxStreams)
}
