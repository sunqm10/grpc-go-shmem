//go:build linux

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
	"sync/atomic"
	"testing"
	"time"
)

// parkedReader keeps a goroutine parked on w waiting for *addr to leave its
// current value, the way ring.go's waitForData loop does, until stop is
// closed or the waker closes.
func parkedReader(w *shmDataSegWaker, addr *uint32, stop chan struct{}) chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		val := atomic.LoadUint32(addr)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := w.WaitForChange(addr, val, 0); err != nil {
				return
			}
		}
	}()
	return done
}

func wakerPair(t *testing.T) (side, peer *shmDataSegWaker) {
	t.Helper()
	a, b, err := newShmDataSegWakerPair()
	if err != nil {
		t.Skipf("eventfd unavailable: %v", err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

// TestWaitForChangeSeesChangeBeforePark: the frame writer read spaceSeq,
// found no space and is about to park; meanwhile the peer frees space,
// bumps spaceSeq and wakes this side, and the parked reader consumes that
// wake. The writer must not then sleep on the empty counter (the deadlock
// TestClientStreamingMixedSizeOrdering hit on Linux).
func TestWaitForChangeSeesChangeBeforePark(t *testing.T) {
	side, peer := wakerPair(t)
	var dataSeq, spaceSeq uint32
	stop := make(chan struct{})
	readerDone := parkedReader(side, &dataSeq, stop)
	time.Sleep(50 * time.Millisecond) // the reader is in Read

	val := atomic.LoadUint32(&spaceSeq) // the writer's snapshot
	atomic.AddUint32(&spaceSeq, 1)      // peer frees space ...
	peer.Wake()                         // ... and wakes this side
	time.Sleep(50 * time.Millisecond)   // the reader consumes the wake

	start := time.Now()
	err := side.WaitForChange(&spaceSeq, val, 2*time.Second)
	if err != nil {
		t.Fatalf("writer's WaitForChange: %v after %v; the change happened before it parked", err, time.Since(start))
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("writer's WaitForChange took %v for a change that happened before it parked", d)
	}
	close(stop)
	atomic.AddUint32(&dataSeq, 1)
	peer.Wake()
	<-readerDone
}

// TestWaitForChangeWakesFollower: the reader is parked (holding the
// eventfd) when the writer parks too; one wake for the writer's condition
// must reach the writer.
func TestWaitForChangeWakesFollower(t *testing.T) {
	side, peer := wakerPair(t)
	var dataSeq, spaceSeq uint32
	stop := make(chan struct{})
	readerDone := parkedReader(side, &dataSeq, stop)
	time.Sleep(50 * time.Millisecond)

	val := atomic.LoadUint32(&spaceSeq)
	writerDone := make(chan error, 1)
	go func() {
		for atomic.LoadUint32(&spaceSeq) == val {
			if err := side.WaitForChange(&spaceSeq, val, 0); err != nil {
				writerDone <- err
				return
			}
		}
		writerDone <- nil
	}()
	time.Sleep(50 * time.Millisecond) // the writer is parked behind the reader

	atomic.AddUint32(&spaceSeq, 1)
	peer.Wake()
	select {
	case err := <-writerDone:
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the writer never woke for its condition: the wake was lost to the parked reader")
	}
	close(stop)
	atomic.AddUint32(&dataSeq, 1)
	peer.Wake()
	<-readerDone
}

// TestWaitForChangeCloseReleasesAllParkers: closing the waker returns every
// parked goroutine.
func TestWaitForChangeCloseReleasesAllParkers(t *testing.T) {
	side, _ := wakerPair(t)
	var a, b uint32
	errs := make(chan error, 2)
	for _, addr := range []*uint32{&a, &b} {
		go func(addr *uint32) { errs <- side.WaitForChange(addr, 0, 0) }(addr)
	}
	time.Sleep(50 * time.Millisecond)
	side.Close()
	for i := 0; i < 2; i++ {
		select {
		case <-errs:
		case <-time.After(2 * time.Second):
			t.Fatal("a parked goroutine did not return after Close")
		}
	}
}
