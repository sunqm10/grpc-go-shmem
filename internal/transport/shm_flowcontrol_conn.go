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

import (
	"sync"
	"sync/atomic"
)

// shmTrInFlow is the SHM transport's connection-level inbound flow
// controller: the HTTP/2 trInFlow (limit, unacked) book-keeping with a mutex,
// because the SHM transport updates it from several goroutines (reader,
// frame writer, BDP and drip paths) where HTTP/2 updates trInFlow only from
// its reader. It is a separate type so the HTTP/2 transport keeps upstream's
// lock-free trInFlow.
//
// The SHM transport emits connection-level WINDOW_UPDATEs on its own batched
// path (sendConnWindowUpdate, gated by a per-transport wuThreshold) and
// consults onData only for the effective window size.
type shmTrInFlow struct {
	mu                  sync.Mutex
	limit               uint32
	unacked             uint32
	effectiveWindowSize uint32
}

// newLimit updates the baseline limit and returns the delta to advertise.
func (f *shmTrInFlow) newLimit(n uint32) uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := n - f.limit
	f.limit = n
	f.updateEffectiveWindowSizeLocked()
	return d
}

// onData records n received bytes and returns the WINDOW_UPDATE increment
// due when the limit/4 threshold is crossed (zero otherwise).
func (f *shmTrInFlow) onData(n uint32) uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unacked += n
	if f.unacked < f.limit/4 {
		f.updateEffectiveWindowSizeLocked()
		return 0
	}
	return f.resetLocked()
}

// reset returns the unacked bytes and zeroes the counter.
func (f *shmTrInFlow) reset() uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resetLocked()
}

func (f *shmTrInFlow) resetLocked() uint32 {
	w := f.unacked
	f.unacked = 0
	f.updateEffectiveWindowSizeLocked()
	return w
}

func (f *shmTrInFlow) updateEffectiveWindowSize() {
	f.mu.Lock()
	f.updateEffectiveWindowSizeLocked()
	f.mu.Unlock()
}

func (f *shmTrInFlow) updateEffectiveWindowSizeLocked() {
	if f.limit > f.unacked {
		atomic.StoreUint32(&f.effectiveWindowSize, f.limit-f.unacked)
	} else {
		atomic.StoreUint32(&f.effectiveWindowSize, 0)
	}
}

func (f *shmTrInFlow) getSize() uint32 {
	return atomic.LoadUint32(&f.effectiveWindowSize)
}

// snapshot returns a copy of the state for diagnostics.
func (f *shmTrInFlow) snapshot() (limit, unacked, effective uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limit, f.unacked, atomic.LoadUint32(&f.effectiveWindowSize)
}
