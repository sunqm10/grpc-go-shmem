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
