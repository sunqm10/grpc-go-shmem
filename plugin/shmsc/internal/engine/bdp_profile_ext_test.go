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

package engine_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/plugin/shmsc/internal/engine"
)

// frameCounter tallies every frame header each side's decoder reads, keyed by
// the sending role, H2 frame type and the ACK flag.
type frameCounter struct {
	mu     sync.Mutex
	counts map[frameKey]int
}

type frameKey struct {
	from string // "client" or "server": the peer that SENT the frame
	typ  engine.H2FrameType
	ack  bool
}

// newFrameCounter installs a frame counter, together with ledger l's
// flow-control hooks, as the engine's frame observer for the rest of the test.
func newFrameCounter(t *testing.T, l *fcLedger) *frameCounter {
	fc := &frameCounter{counts: make(map[frameKey]int)}
	restore := engine.SetFrameObserverForTest(&engine.FrameObserver{
		WindowUpdateSent:  l.windowUpdateSent,
		DataFrameReceived: l.dataFrameReceived,
		FrameReceived: func(rx *engine.ShmRing, fh engine.H2FrameHeader) {
			from := "server"
			if engine.RingIsClientToServer(rx) {
				from = "client"
			}
			ack := fh.Type == engine.H2FramePING && fh.Flags&engine.H2FlagAck != 0
			fc.mu.Lock()
			fc.counts[frameKey{from, fh.Type, ack}]++
			fc.mu.Unlock()
		},
	})
	t.Cleanup(restore)
	return fc
}

func (fc *frameCounter) get(from string, typ engine.H2FrameType, ack bool) int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.counts[frameKey{from, typ, ack}]
}

// TestBDPEstimatorSendsNoSettings checks SHM/H2-1 profile compliance of the
// BDP estimator: SETTINGS is a connection PROTOCOL_ERROR on an SHM connection
// and the connection parameters are fixed for its lifetime, so a workload
// that drives the estimator in both directions must put no SETTINGS frame on
// either ring, and the estimator's WINDOW_UPDATEs must keep every window
// within 2^31-1.
//
// The estimator's sampling trigger used to emit a connection WINDOW_UPDATE
// for connInFlow's unacked bytes, which the per-DATA-frame drip had already
// credited, lifting the peer's connection window past 2^31-1 by the size of
// the first message received on the connection, in both directions.
//
// It also pins what the estimator puts on the wire: exactly one PING from
// each peer per connection. The client never answers the server's PING and
// discards the server's PING ACK, so neither estimator completes a sample.
func TestBDPEstimatorSendsNoSettings(t *testing.T) {
	prof := int64(engine.ShmInitialWindowSize())
	l := newFCLedger(prof, prof)
	fc := newFrameCounter(t, l)
	c := fcServer(t, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Bulk traffic in both directions, sequential and concurrent, so every
	// BDP sampling opportunity on both peers is exercised.
	for round := 0; round < 5; round++ {
		for _, size := range []int{1 << 10, 256 << 10, 1 << 20, 4 << 20} {
			if err := fcUnary(ctx, c, size); err != nil {
				t.Fatal(err)
			}
			if err := fcStreaming(ctx, c, size, 8); err != nil {
				t.Fatal(err)
			}
		}
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := fcStreaming(ctx, c, 512<<10, 4); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		time.Sleep(20 * time.Millisecond) // let any PING/ACK land
	}
	for _, from := range []string{"client", "server"} {
		if n := fc.get(from, engine.H2FrameSETTINGS, false); n != 0 {
			t.Errorf("%s sent %d SETTINGS frames on an SHM/H2-1 connection; want 0", from, n)
		}
		t.Logf("%s sent: PING=%d PING-ACK=%d WINDOW_UPDATE=%d DATA=%d",
			from,
			fc.get(from, engine.H2FramePING, false), fc.get(from, engine.H2FramePING, true),
			fc.get(from, engine.H2FrameWINDOWUPDATE, false), fc.get(from, engine.H2FrameDATA, false))
	}
	// One BDP PING per peer: add() re-arms only after calculate(), which
	// needs a PING ACK that never comes back (see above), so
	// updateFlowControl never runs. If this changes, updateFlowControl
	// becomes live and must be reviewed against the fixed-parameter profile
	// before this expectation is relaxed: it raises the initial window used
	// for new streams' SEND quota without the peer having granted it, and
	// connInFlow.newLimit(n) underflows when n is below the 2^31-1 profile
	// connection window.
	for _, from := range []string{"client", "server"} {
		if n := fc.get(from, engine.H2FramePING, false); n != 1 {
			t.Errorf("%s sent %d PINGs, want exactly 1 (the BDP estimator's only sample)", from, n)
		}
	}
	l.check(t)
}
