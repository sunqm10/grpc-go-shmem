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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	client "google.golang.org/grpc/experimental/transport/client"
)

// TestStreamQuotaWakesOneWaiterPerFreedSlot checks how calls queue for a
// stream slot on one connection whose data segment declares a stream limit:
// with every slot taken and 64 calls waiting, each freed slot lets exactly
// one waiting call proceed (no herd of waiters racing for it), and waiting
// calls proceed in the order they started waiting.
func TestStreamQuotaWakesOneWaiterPerFreedSlot(t *testing.T) {
	const (
		limit   = 4
		waiters = 64
	)
	name := fmt.Sprintf("shmsc_squota_%d", time.Now().UnixNano())
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	lis.SetMaxStreams(limit)
	acc := startAcceptLoop(lis)
	defer assertNoSegmentFiles(t, name)
	defer acc.stop()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ct, _, err := dialSegment(ctx, name)
	if err != nil {
		t.Fatalf("DialShm: %v", err)
	}
	defer ct.Close(errors.New("test done"))
	if ct.maxConcurrentStreams != limit {
		t.Fatalf("client stream limit = %d, want %d", ct.maxConcurrentStreams, limit)
	}
	newStream := func() (client.ClientStream, error) {
		return ct.NewStream(ctx, &client.CallHdr{Method: "/test.Svc/Method"})
	}
	waiting := func() uint32 {
		ct.mu.Lock()
		defer ct.mu.Unlock()
		return ct.waitingStreams
	}

	var holders []client.ClientStream
	for i := 0; i < limit; i++ {
		s, err := newStream()
		if err != nil {
			t.Fatalf("NewStream %d: %v", i, err)
		}
		holders = append(holders, s)
	}

	// Start the waiters one at a time so their queueing order is known.
	type result struct {
		idx int
		s   client.ClientStream
	}
	proceeded := make(chan result, waiters)
	for i := 0; i < waiters; i++ {
		go func(i int) {
			s, err := newStream()
			if err != nil {
				t.Errorf("waiter %d: NewStream: %v", i, err)
				return
			}
			proceeded <- result{i, s}
		}(i)
		for deadline := time.Now().Add(5 * time.Second); waiting() != uint32(i+1); {
			if time.Now().After(deadline) {
				t.Fatalf("waiter %d did not start waiting (waitingStreams=%d)", i, waiting())
			}
			time.Sleep(100 * time.Microsecond)
		}
		time.Sleep(time.Millisecond) // let it park on the quota channel
	}

	for i := 0; i < waiters; i++ {
		// Free one slot.
		holders[0].Close(errors.New("done"))
		holders = holders[1:]
		var r result
		select {
		case r = <-proceeded:
		case <-time.After(5 * time.Second):
			t.Fatalf("freed slot %d: no waiting call proceeded", i)
		}
		if r.idx != i {
			t.Errorf("freed slot %d went to waiter %d, want %d (FIFO)", i, r.idx, i)
		}
		holders = append(holders, r.s)
		// No second waiter may proceed on the same slot.
		select {
		case extra := <-proceeded:
			t.Fatalf("freed slot %d: waiter %d also proceeded", i, extra.idx)
		case <-time.After(2 * time.Millisecond):
		}
		if got, want := waiting(), uint32(waiters-1-i); got != want {
			t.Fatalf("after freeing slot %d: waitingStreams = %d, want %d", i, got, want)
		}
	}
	for _, s := range holders {
		s.Close(errors.New("done"))
	}
}
