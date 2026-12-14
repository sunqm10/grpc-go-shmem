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

package transport

import "sync/atomic"

// shmFrameObserver is a test-only observer of wire events that tests cannot
// see from the gRPC API: flow-control credit as it is granted and consumed,
// and every frame header a decoder reads (including frames the decoder skips,
// such as SETTINGS). Production code never installs one; each hook site costs
// a single atomic load when none is installed.
type shmFrameObserver struct {
	// windowUpdateSent is called with the increment of every WINDOW_UPDATE
	// frame immediately BEFORE it is written to tx, so the credit is recorded
	// before the peer can possibly act on it.
	windowUpdateSent func(tx *ShmRing, streamID, increment uint32)
	// dataFrameReceived is called by the receiving transport for every
	// inbound DATA frame (on-wire length, including padding) before any
	// flow-control accounting. tx is the receiving transport's OWN outbound
	// ring, i.e. the ring its WINDOW_UPDATEs are written to, so a test can
	// key credit granted and credit consumed by the same pointer.
	dataFrameReceived func(tx *ShmRing, streamID, length uint32)
	// frameReceived is called by the H2 decoder for every frame header read
	// from rx, before the frame is interpreted or skipped.
	frameReceived func(rx *ShmRing, fh H2FrameHeader)
}

// testFrameObserver is the installed observer, or nil.
var testFrameObserver atomic.Pointer[shmFrameObserver]
