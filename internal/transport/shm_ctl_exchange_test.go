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
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestControlExchangeConcurrentDialsSameInstant releases 32 dialers at the
// same instant against one listener. Each must get its own data segment,
// exactly the ones the listener accepted (nobody consumed another client's
// ACCEPT), and the control rings must be drained afterwards. Mirrors the
// plugin engine test of the same name.
func TestControlExchangeConcurrentDialsSameInstant(t *testing.T) {
	const n = 32
	name := testSegName("ctl32")
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	var (
		accMu    sync.Mutex
		accepted []*shmConn
		accDone  = make(chan struct{})
	)
	go func() {
		defer close(accDone)
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			accMu.Lock()
			accepted = append(accepted, c.(*shmConn))
			accMu.Unlock()
		}
	}()
	defer func() {
		lis.Close()
		<-accDone
		for _, c := range accepted {
			c.Close()
		}
	}()

	var (
		start   = make(chan struct{})
		wg      sync.WaitGroup
		mu      sync.Mutex
		clients []ClientTransport
		names   []string
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			ct, err := DialShm(ctx, name, DefaultDialOptions())
			if err != nil {
				t.Errorf("dialer %d: %v", i, err)
				return
			}
			mu.Lock()
			clients = append(clients, ct)
			names = append(names, ct.(*ShmClientTransport).remoteAddr.(*ShmAddr).Name)
			mu.Unlock()
		}(i)
	}
	close(start)
	wg.Wait()
	defer func() {
		for _, ct := range clients {
			ct.Close(errors.New("test done"))
		}
	}()

	seen := make(map[string]int)
	for _, s := range names {
		seen[s]++
	}
	for s, c := range seen {
		if c > 1 {
			t.Errorf("data segment %q was given to %d clients", s, c)
		}
	}
	var acceptedNames []string
	for deadline := time.Now().Add(10 * time.Second); ; {
		accMu.Lock()
		acceptedNames = acceptedNames[:0]
		for _, c := range accepted {
			acceptedNames = append(acceptedNames, c.segmentName)
		}
		accMu.Unlock()
		if len(acceptedNames) >= n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("listener accepted %d connections, want %d", len(acceptedNames), n)
		}
		time.Sleep(time.Millisecond)
	}
	sort.Strings(names)
	sort.Strings(acceptedNames)
	if strings.Join(names, ",") != strings.Join(acceptedNames, ",") {
		t.Errorf("client segments %v != accepted segments %v", names, acceptedNames)
	}
	for _, r := range []*ShmRing{lis.ctlRx, lis.ctlTx} {
		if hdr := r.header(); hdr.WriteIndex() != hdr.ReadIndex() {
			t.Errorf("control ring not drained: WriteIdx=%d ReadIdx=%d", hdr.WriteIndex(), hdr.ReadIndex())
		}
	}
}

// TestAcceptedClientThatNeverMapsDoesNotBlockNextDial checks that the
// listener keeps answering CONNECTs while an accepted client has not mapped
// its data segment: one slow or dead client must not delay every other
// client's setup by the client-ready timeout. Mirrors the plugin engine test.
func TestAcceptedClientThatNeverMapsDoesNotBlockNextDial(t *testing.T) {
	defer func(old time.Duration) { clientReadyTimeout = old }(clientReadyTimeout)
	clientReadyTimeout = 3 * time.Second
	name := testSegName("slowcl")
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	accepted := make(chan *shmConn, 4)
	accDone := make(chan struct{})
	go func() {
		defer close(accDone)
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			accepted <- c.(*shmConn)
		}
	}()
	defer func() {
		lis.Close()
		<-accDone
		close(accepted)
		for c := range accepted {
			c.Close()
		}
	}()

	// A client that takes its ACCEPT and never maps the data segment.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctlName := name + shmControlSuffix
	ctlSeg, err := OpenSegment(ctlName)
	if err != nil {
		t.Fatalf("OpenSegment: %v", err)
	}
	defer ctlSeg.Close()
	txEv, _ := OpenRingEvents(ctlName, "A")
	rxEv, _ := OpenRingEvents(ctlName, "B")
	defer func() {
		if txEv != nil {
			txEv.Close()
		}
		if rxEv != nil {
			rxEv.Close()
		}
	}()
	release, err := acquireControlLock(ctx, ctlName)
	if err != nil {
		t.Fatalf("acquireControlLock: %v", err)
	}
	tx := NewShmRingFromSegment(ctlSeg.A, ctlSeg.Mem)
	rx := NewShmRingFromSegment(ctlSeg.B, ctlSeg.Mem)
	tx.SetEvents(txEv)
	rx.SetEvents(rxEv)
	if err := writeCtlFrame(ctx, tx, FrameHeader{Type: FrameTypeCONNECT}, encodeConnectRequest(connectRequest{})); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	fh, payload, err := readCtlFrame(ctx, rx)
	release()
	if err != nil || fh.Type != FrameTypeACCEPT {
		t.Fatalf("read response: type %v, err %v", fh.Type, err)
	}
	resp, err := decodeConnectResponse(payload)
	if err != nil {
		t.Fatalf("decode ACCEPT: %v", err)
	}

	opts := DefaultDialOptions()
	opts.ConnectTimeout = 2 * time.Second
	start := time.Now()
	ct, err := DialShm(context.Background(), name, opts)
	if err != nil {
		t.Fatalf("dial behind a client that never mapped its segment: %v (after %v)", err, time.Since(start))
	}
	defer ct.Close(errors.New("test done"))
	deadline := time.Now().Add(clientReadyTimeout + 5*time.Second)
	for SegmentExists(resp.segmentName) {
		if time.Now().After(deadline) {
			t.Fatalf("never-mapped segment %q not released after the client-ready timeout", resp.segmentName)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestControlLockInProcessHandOff checks that the dialers of one process hand
// the exchange lock to each other directly instead of each polling the OS
// file lock, which costs up to one poll interval (5 ms) per hand-off in a
// burst of dials. With 8 concurrent acquirers and no other process, nobody
// may have to wait on the file lock, and the lock stays exclusive.
func TestControlLockInProcessHandOff(t *testing.T) {
	ctlName := testSegName("handoff") + shmControlSuffix
	defer removeControlLock(ctlName)
	const n = 8
	polls0 := ctlFileLockPolls.Load()
	var (
		start            = make(chan struct{})
		wg               sync.WaitGroup
		mu               sync.Mutex
		holders, maxHeld int
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			release, err := acquireControlLock(context.Background(), ctlName)
			if err != nil {
				t.Errorf("acquireControlLock: %v", err)
				return
			}
			mu.Lock()
			holders++
			maxHeld = max(maxHeld, holders)
			mu.Unlock()
			time.Sleep(2 * time.Millisecond) // about one control exchange
			mu.Lock()
			holders--
			mu.Unlock()
			release()
		}()
	}
	t0 := time.Now()
	close(start)
	wg.Wait()
	t.Logf("%d in-process acquirers holding the lock ~2 ms each: %v", n, time.Since(t0))
	if maxHeld != 1 {
		t.Errorf("max concurrent holders = %d, want 1", maxHeld)
	}
	if polls := ctlFileLockPolls.Load() - polls0; polls != 0 {
		t.Errorf("dialers of one process waited %d times on the file lock, want 0 (in-process hand-off)", polls)
	}
}
