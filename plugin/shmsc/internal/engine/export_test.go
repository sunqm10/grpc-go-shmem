//go:build linux || windows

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

// This file exports engine internals to the external engine_test package,
// whose tests drive the transport end to end through grpc-go and the shmsc
// plugin (which the internal test package cannot import without a cycle).

// FrameObserver is the exported view of shmFrameObserver; see that type for
// the contract of each hook.
type FrameObserver struct {
	WindowUpdateSent  func(tx *ShmRing, streamID, increment uint32)
	DataFrameReceived func(tx *ShmRing, streamID, length uint32)
	FrameReceived     func(rx *ShmRing, fh H2FrameHeader)
}

// SetFrameObserverForTest installs o and returns a function restoring the
// previously installed observer.
func SetFrameObserverForTest(o *FrameObserver) (restore func()) {
	prev := testFrameObserver.Swap(&shmFrameObserver{
		windowUpdateSent:  o.WindowUpdateSent,
		dataFrameReceived: o.DataFrameReceived,
		frameReceived:     o.FrameReceived,
	})
	return func() { testFrameObserver.Store(prev) }
}

// RingIsClientToServer reports whether r is a view of the client-to-server
// ring (ring A) of its data segment.
func RingIsClientToServer(r *ShmRing) bool { return r.hdrOff == uintptr(alignTo64(SegmentHeaderSize)) }

// MaxWindowSize is the HTTP/2 flow-control window ceiling, 2^31-1.
const MaxWindowSize = maxWindowSize

// ShmInitialWindowSize returns the current per-stream initial window.
func ShmInitialWindowSize() int { return shmInitialWindowSize }
