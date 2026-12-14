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

package shm_test

// Mono (internal/transport) copy of plugin/shmsc/closerace_test.go, over the
// in-tree SHM transport (experimental/shm).

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/experimental/shm"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Close-time races: many connections, each with RPCs in flight, torn down at
// once -- by stopping the server, or by closing every client together. Nothing
// may hang, and afterwards no goroutine, handle/fd or segment file may remain.

const (
	// Slack for runtime/grpc-go background goroutines and lazily created OS
	// handles that legitimately survive a test; a per-connection leak at
	// these client counts is far larger. Each scenario runs once untimed
	// first, so one-time initialisation is not counted. OS threads the Go
	// runtime starts for blocking syscalls are never released and each
	// holds a few handles (thread, semaphores, timer), so they are
	// discounted at handlesPerThread.
	goroutineSlack   = 5
	handleSlack      = 10
	handlesPerThread = 5
	// Small rings: hundreds of connections with the default 2 x 64 MiB rings
	// would map tens of GiB.
	closeRaceRing = 1 << 16
)

type leakBaseline struct {
	goroutines int
	handles    int
	threads    int
	haveH      bool
}

func osThreads() int { return pprof.Lookup("threadcreate").Count() }

func settle() {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
}

func takeBaseline() leakBaseline {
	settle()
	h, ok := openHandles()
	return leakBaseline{goroutines: runtime.NumGoroutine(), handles: h, threads: osThreads(), haveH: ok}
}

// checkNoLeaks waits (up to 10 s) for goroutines and handles to return to the
// baseline and checks no segment file of listener name is left.
func checkNoLeaks(t *testing.T, base leakBaseline, name string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var g, h, th int
	for {
		settle()
		g = runtime.NumGoroutine()
		h, _ = openHandles()
		th = osThreads()
		if g <= base.goroutines+goroutineSlack && (!base.haveH || h-handlesPerThread*(th-base.threads) <= base.handles+handleSlack) {
			break
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			buf = buf[:runtime.Stack(buf, true)]
			t.Errorf("leak: goroutines %d -> %d, handles %d -> %d (new OS threads %d)\n%s", base.goroutines, g, base.handles, h, th-base.threads, buf)
			break
		}
	}
	t.Logf("goroutines %d -> %d, open handles %d -> %d (of which new OS threads: %d)", base.goroutines, g, base.handles, h, th-base.threads)
	waitNoSegmentFiles(t, name)
}

type closeRaceResult struct {
	calls     int
	worst     time.Duration
	codeCount map[codes.Code]int
}

// runCloseRace starts a server, opens nClients separate connections, puts
// perClient/2 blocking unary and perClient/2 blocking streaming calls in
// flight on each, then tears everything down according to serverStop.
func runCloseRace(t *testing.T, nClients, perClient int, serverStop bool) closeRaceResult {
	t.Helper()
	closeRaceRound(t, nClients, perClient, serverStop, nil) // warm-up
	base := takeBaseline()
	return closeRaceRound(t, nClients, perClient, serverStop, &base)
}

// closeRaceRound runs one teardown; with a nil base it skips the leak check.
func closeRaceRound(t *testing.T, nClients, perClient int, serverStop bool, base *leakBaseline) closeRaceResult {
	t.Helper()
	name := fmt.Sprintf("shm_crace_%d", time.Now().UnixNano())

	lis, err := shm.NewListener(name, &shm.ListenerConfig{SegmentSize: 2 * closeRaceRing, RingSize: closeRaceRing})
	if err != nil {
		t.Fatalf("shm.NewListener: %v", err)
	}
	total := nClients * perClient
	svc := newBlockService(total)
	srv := grpc.NewServer()
	svc.register(srv)
	go func() { _ = srv.Serve(lis) }()

	conns := make([]*grpc.ClientConn, nClients)
	t.Cleanup(func() { // idempotent; only matters if the round failed early
		for _, c := range conns {
			if c != nil {
				c.Close()
			}
		}
		svc.releaseAll()
		srv.Stop()
		lis.Close()
	})
	for i := range conns {
		c, err := grpc.NewClient("shm://"+name, shm.WithTransport(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		conns[i] = c
	}
	type res struct {
		err error
		end time.Time
	}
	results := make(chan res, total)
	for _, c := range conns {
		for j := 0; j < perClient; j++ {
			go func(c *grpc.ClientConn, stream bool) {
				ctx, cancel := context.WithTimeout(context.Background(), shutdownRPCDeadline)
				defer cancel()
				var err error
				if stream {
					var s grpc.ClientStream
					if s, err = c.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, blockStreamMethod); err == nil {
						err = s.RecvMsg(new(emptypb.Empty))
					}
				} else {
					err = c.Invoke(ctx, blockUnaryMethod, &emptypb.Empty{}, new(emptypb.Empty))
				}
				results <- res{err, time.Now()}
			}(c, j%2 == 1)
		}
	}
	waitEnteredWithin(t, svc, total, 30*time.Second)

	closeAll := func() {
		var wg sync.WaitGroup
		for _, c := range conns {
			wg.Add(1)
			go func(c *grpc.ClientConn) { defer wg.Done(); c.Close() }(c)
		}
		wg.Wait()
	}
	trigger := time.Now()
	if serverStop {
		srv.Stop()
	} else {
		closeAll()
	}
	out := closeRaceResult{calls: total, codeCount: map[codes.Code]int{}}
	timeout := time.After(shutdownRPCDeadline)
	for i := 0; i < total; i++ {
		select {
		case r := <-results:
			out.codeCount[status.Code(r.err)]++
			if d := r.end.Sub(trigger); d > out.worst {
				out.worst = d
			}
		case <-timeout:
			t.Fatalf("%d of %d in-flight calls hung after teardown", total-i, total)
		}
	}
	// Unavailable in both cases, as over HTTP/2: the transport under the
	// call closed (ClientConn.Close closes its transports too).
	if out.codeCount[codes.Unavailable] != total {
		t.Errorf("in-flight calls ended with %v; want all Unavailable", out.codeCount)
	}
	if out.worst > promptFailure {
		t.Errorf("slowest in-flight call ended %v after the teardown; want < %v", out.worst, promptFailure)
	}

	if serverStop {
		closeAll()
	} else {
		// The server keeps running: every per-connection segment must be
		// released as its client goes away, leaving only the control one.
		waitOnlyControlSegment(t, name)
		srv.Stop()
	}
	lis.Close()
	svc.releaseAll()
	if base == nil {
		waitNoSegmentFiles(t, name)
		return out
	}
	checkNoLeaks(t, *base, name)
	t.Logf("%d clients x %d calls: ended %v, slowest %v after teardown", nClients, perClient, out.codeCount, out.worst)
	return out
}

func waitEnteredWithin(t *testing.T, svc *blockService, n int, d time.Duration) {
	t.Helper()
	timeout := time.After(d)
	for i := 0; i < n; i++ {
		select {
		case <-svc.entered:
		case <-timeout:
			t.Fatalf("only %d of %d calls reached the server handler", i, n)
		}
	}
}

func waitOnlyControlSegment(t *testing.T, name string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var data []string
		for _, f := range segmentFiles(name) {
			if b := filepath.Base(f); b != "grpc_shm_"+name+"_ctl" && b != "grpc_shm_"+name+"_ctl.lock" {
				data = append(data, f)
			}
		}
		if len(data) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d per-connection segment files still present after all clients closed (server running), e.g. %s", len(data), data[0])
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestConcurrentDialsGetDistinctConnections: many clients connecting at the
// same time must each get their own connection (data segment). The control
// ring they share is serialised by a lock, and each dialer must read it from
// the position it has when it holds the lock.
func TestConcurrentDialsGetDistinctConnections(t *testing.T) {
	concurrentDials(t, nil) // warm-up
	base := takeBaseline()
	concurrentDials(t, &base)
}

func concurrentDials(t *testing.T, base *leakBaseline) {
	const n = 20
	name := fmt.Sprintf("shm_cdial_%d", time.Now().UnixNano())
	inner, err := shm.NewListener(name, &shm.ListenerConfig{SegmentSize: 2 * closeRaceRing, RingSize: closeRaceRing})
	if err != nil {
		t.Fatalf("shm.NewListener: %v", err)
	}
	lis := &countingListener{Listener: inner}
	svc := newBlockService(n)
	svc.releaseAll()
	srv := grpc.NewServer()
	svc.register(srv)
	go func() { _ = srv.Serve(lis) }()

	var wg sync.WaitGroup
	conns := make([]*grpc.ClientConn, n)
	t.Cleanup(func() { // idempotent; only matters if the test failed early
		for _, c := range conns {
			if c != nil {
				c.Close()
			}
		}
		srv.Stop()
		lis.Close()
	})
	for i := range conns {
		c, err := grpc.NewClient("shm://"+name, shm.WithTransport(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		conns[i] = c
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := c.Invoke(ctx, blockUnaryMethod, &emptypb.Empty{}, new(emptypb.Empty)); err != nil {
				t.Errorf("client %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	if got := lis.accepted.Load(); got != n {
		t.Errorf("server accepted %d connections for %d concurrent clients", got, n)
	}
	for _, c := range conns {
		c.Close()
	}
	srv.Stop()
	lis.Close()
	if base == nil {
		waitNoSegmentFiles(t, name)
		return
	}
	checkNoLeaks(t, *base, name)
}

// TestCloseRaceServerStop: 20 connections x 4 in-flight calls, server Stop.
func TestCloseRaceServerStop(t *testing.T) {
	runCloseRace(t, 20, 4, true)
}

// TestCloseRaceAllClientsClose: 20 connections x 4 in-flight calls, every
// client closed at the same time while the server keeps running.
func TestCloseRaceAllClientsClose(t *testing.T) {
	runCloseRace(t, 20, 4, false)
}

// TestCloseRaceHeavy runs the same teardowns at 50, 100 and 200 connections,
// three rounds each. Set GRPC_SHM_HEAVY=1 to run it.
func TestCloseRaceHeavy(t *testing.T) {
	if os.Getenv("GRPC_SHM_HEAVY") == "" {
		t.Skip("set GRPC_SHM_HEAVY=1 to run")
	}
	for _, n := range []int{50, 100, 200} {
		for _, stop := range []bool{true, false} {
			for round := 0; round < 3; round++ {
				t.Run(fmt.Sprintf("clients=%d/serverStop=%v/round=%d", n, stop, round), func(t *testing.T) {
					runCloseRace(t, n, 4, stop)
				})
			}
		}
	}
}
