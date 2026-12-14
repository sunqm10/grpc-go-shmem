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

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
)

// shmWireLedger re-derives each receiver's connection window from the wire
// (start at 2^31-1, plus WINDOW_UPDATE increments sent, minus DATA received)
// and counts SETTINGS frames. Mirror of the plugin/shmsc engine test ledger.
type shmWireLedger struct {
	mu         sync.Mutex
	conn       map[*ShmRing]int64
	settings   int
	pings      int
	dataFrames int
	violations []string
}

func installShmWireLedger(t *testing.T) *shmWireLedger {
	l := &shmWireLedger{conn: make(map[*ShmRing]int64)}
	win := func(tx *ShmRing) int64 {
		w, ok := l.conn[tx]
		if !ok {
			w = maxWindowSize
		}
		return w
	}
	prev := testFrameObserver.Swap(&shmFrameObserver{
		windowUpdateSent: func(tx *ShmRing, sid, inc uint32) {
			if sid != 0 {
				return
			}
			l.mu.Lock()
			defer l.mu.Unlock()
			w := win(tx) + int64(inc)
			l.conn[tx] = w
			if w > maxWindowSize && len(l.violations) < 10 {
				l.violations = append(l.violations, fmt.Sprintf("connection WINDOW_UPDATE(+%d) lifts the peer's connection window to %d > 2^31-1", inc, w))
			}
		},
		dataFrameReceived: func(tx *ShmRing, sid, n uint32) {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.dataFrames++
			w := win(tx) - int64(n)
			l.conn[tx] = w
			if w < 0 && len(l.violations) < 10 {
				l.violations = append(l.violations, fmt.Sprintf("%d-byte DATA frame exceeds the connection window", n))
			}
		},
		frameReceived: func(_ *ShmRing, fh H2FrameHeader) {
			l.mu.Lock()
			defer l.mu.Unlock()
			switch fh.Type {
			case H2FrameSETTINGS:
				l.settings++
			case H2FramePING:
				if fh.Flags&H2FlagAck == 0 {
					l.pings++
				}
			}
		},
	})
	t.Cleanup(func() { testFrameObserver.Store(prev) })
	return l
}

// TestShmBDPSampleKeepsConnWindowInBounds drives a request and a response
// larger than any WINDOW_UPDATE threshold through a client/server transport
// pair so that both peers' BDP estimators take their first sample, and checks
// the wire: no SETTINGS frame in either direction (SHM/H2-1 forbids them) and
// no WINDOW_UPDATE lifting a connection window past 2^31-1.
//
// The BDP sampling trigger used to send connInFlow.reset() as a connection
// WINDOW_UPDATE. Those bytes had already been credited by the per-DATA-frame
// drip, so each peer over-credited the other's connection window by the size
// of the first message it received.
func TestShmBDPSampleKeepsConnWindowInBounds(t *testing.T) {
	l := installShmWireLedger(t)

	testCtx, testCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer testCancel()
	segName := fmt.Sprintf("test-bdp-conn-window-%d", time.Now().UnixNano())
	defer RemoveSegment(segName)
	const ringSize = 4 << 20
	serverSeg, err := CreateSegment(segName, ringSize, ringSize)
	if err != nil {
		t.Fatalf("create segment: %v", err)
	}
	serverSeg.H.SetServerReady(true)
	defer serverSeg.Close()
	clientSeg, err := OpenSegment(segName)
	if err != nil {
		t.Fatalf("open segment: %v", err)
	}
	clientSeg.H.SetClientReady(true)
	defer clientSeg.Close()
	srv, err := NewShmServerTransport(serverSeg, testAddr{"shm", "server"}, testAddr{"shm", "client"})
	if err != nil {
		t.Fatalf("server transport: %v", err)
	}
	defer srv.Close(nil)
	cli, err := NewShmClientTransport(clientSeg, testAddr{"shm", "client"}, testAddr{"shm", "server"})
	if err != nil {
		t.Fatalf("client transport: %v", err)
	}
	defer cli.Close(nil)

	const msgSize = 256 << 10
	lpm := func() ([]byte, mem.BufferSlice) {
		hdr := make([]byte, 5)
		binary.BigEndian.PutUint32(hdr[1:], msgSize)
		return hdr, mem.BufferSlice{mem.Copy(make([]byte, msgSize), mem.DefaultBufferPool())}
	}

	go srv.HandleStreams(testCtx, func(si ServerStreamIface) {
		s := si.(*ServerStream)
		if _, err := s.Read(5 + msgSize); err != nil {
			t.Errorf("server Read: %v", err)
			return
		}
		hdr, data := lpm()
		if err := s.Write(hdr, data, &WriteOptions{}); err != nil {
			t.Errorf("server Write: %v", err)
		}
		_ = s.WriteStatus(status.New(codes.OK, ""))
	})

	csI, err := cli.NewStream(testCtx, &CallHdr{Method: "/test/BDPConnWindow"}, nil)
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	cs := csI.(*ClientStream)
	hdr, data := lpm()
	if err := cs.Write(hdr, data, &WriteOptions{Last: true}); err != nil {
		t.Fatalf("client Write: %v", err)
	}
	if _, err := cs.Read(5 + msgSize); err != nil {
		t.Fatalf("client Read: %v", err)
	}
	time.Sleep(50 * time.Millisecond) // let the trailing WINDOW_UPDATEs land

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.dataFrames == 0 {
		t.Fatal("no DATA frames observed; observer not wired")
	}
	if l.pings == 0 {
		t.Fatal("no PING observed; the BDP estimator did not sample")
	}
	if l.settings != 0 {
		t.Errorf("%d SETTINGS frames on an SHM/H2-1 connection; want 0", l.settings)
	}
	for _, v := range l.violations {
		t.Errorf("flow-control violation: %s", v)
	}
}
