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

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// Every advance of a ring's shared read index must wake a writer waiting for
// space or contiguous space: the writer parks on contigSeq/spaceSeq and
// nothing else wakes it. drainReleasedAnchorPrefix's "FIFO empty" branch
// published the commits deferred while zero-copy views were held (e.g.
// HEADERS or a chunked message's frames read while a view was out) without
// that wake, so a writer waiting for room for a large chunk slept forever on
// a ring that had become empty: the Linux gate caught the frame writer in
// waitForContig with widx == ridx and contigWaiters == 1
// (TestClientStreamingMixedSizeOrdering hung).
func TestDeferredPublishWakesWaitingWriter(t *testing.T) {
	name := fmt.Sprintf("zc_drain_signal_%d", time.Now().UnixNano())
	seg, err := CreateSegment(name, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("CreateSegment: %v", err)
	}
	t.Cleanup(func() { seg.Close(); RemoveSegment(name) })
	r := NewShmRingFromSegment(seg.A, seg.Mem)
	hdr := r.header()

	// Bytes consumed while a view was held were committed to the deferred
	// target; the last view has been released (the anchor FIFO is empty).
	atomic.StoreUint64(&r.zcDeferredTarget, 4096)
	atomic.StoreUint32(&r.zcActive, 1)
	// A writer waits for contiguous space and for space.
	hdr.IncContigWaiters()
	hdr.IncSpaceWaiters()
	contig0, space0 := hdr.ContigSequence(), hdr.SpaceSequence()

	r.drainReleasedAnchorPrefix()

	if got := hdr.ReadIndex(); got != 4096 {
		t.Fatalf("ReadIndex = %d after the drain, want 4096 (the deferred commits published)", got)
	}
	if hdr.ContigSequence() == contig0 {
		t.Errorf("the read index advanced but contigSeq did not: a writer waiting for contiguous space is never woken")
	}
	if hdr.SpaceSequence() == space0 {
		t.Errorf("the read index advanced but spaceSeq did not: a writer waiting for space is never woken")
	}
}
