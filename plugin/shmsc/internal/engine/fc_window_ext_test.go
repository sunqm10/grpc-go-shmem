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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/plugin/shmsc/internal/engine"
)

// fcLedger independently re-derives every peer's flow-control windows from
// the frames on the wire, as RFC 7540 §6.9 defines them: a receiver's window
// starts at the initial value and moves only by the WINDOW_UPDATE increments
// it sends and the DATA frame lengths it receives. A DATA frame that drives a
// window below zero was sent in excess of the window the sender was entitled
// to (RFC 9113 §6.9.1); a WINDOW_UPDATE that lifts a window above 2^31-1 is a
// flow-control overflow (§6.9.1 again).
//
// Credit is recorded at the receiver just BEFORE its WINDOW_UPDATE is written
// and debit when the receiver parses the DATA frame header, so the ledger can
// only over-estimate the sender's window, never under-estimate it: a reported
// violation is real.
type fcLedger struct {
	// Initial per-stream windows advertised by each receiver role. The
	// connection window always starts at 2^31-1 (SHM/H2-1 profile).
	clientStreamInit, serverStreamInit int64

	mu         sync.Mutex
	conns      map[*engine.ShmRing]*ledgerConn
	violations []string
	dataFrames int
	maxFrame   uint32
}

type ledgerConn struct {
	conn    int64
	streams map[uint32]int64
}

func newFCLedger(clientStreamInit, serverStreamInit int64) *fcLedger {
	return &fcLedger{
		clientStreamInit: clientStreamInit,
		serverStreamInit: serverStreamInit,
		conns:            make(map[*engine.ShmRing]*ledgerConn),
	}
}

// install registers the ledger as the engine's frame observer for the rest of
// the test.
func (l *fcLedger) install(t *testing.T) {
	restore := engine.SetFrameObserverForTest(&engine.FrameObserver{
		WindowUpdateSent:  l.windowUpdateSent,
		DataFrameReceived: l.dataFrameReceived,
	})
	t.Cleanup(restore)
}

func (l *fcLedger) role(tx *engine.ShmRing) string {
	if engine.RingIsClientToServer(tx) {
		return "client"
	}
	return "server"
}

func (l *fcLedger) connFor(tx *engine.ShmRing) *ledgerConn {
	c := l.conns[tx]
	if c == nil {
		c = &ledgerConn{conn: engine.MaxWindowSize, streams: make(map[uint32]int64)}
		l.conns[tx] = c
	}
	return c
}

func (l *fcLedger) streamWindow(tx *engine.ShmRing, c *ledgerConn, sid uint32) int64 {
	w, ok := c.streams[sid]
	if !ok {
		w = l.serverStreamInit
		if engine.RingIsClientToServer(tx) {
			w = l.clientStreamInit
		}
	}
	return w
}

func (l *fcLedger) violate(format string, args ...any) {
	if len(l.violations) < 20 {
		l.violations = append(l.violations, fmt.Sprintf(format, args...))
	}
}

func (l *fcLedger) windowUpdateSent(tx *engine.ShmRing, sid, inc uint32) {
	l.mu.Lock()
	defer l.mu.Unlock()
	c := l.connFor(tx)
	if sid == 0 {
		c.conn += int64(inc)
		if c.conn > engine.MaxWindowSize {
			l.violate("%s sent connection WINDOW_UPDATE(+%d) that lifts the peer's connection window to %d > 2^31-1", l.role(tx), inc, c.conn)
		}
		return
	}
	w := l.streamWindow(tx, c, sid) + int64(inc)
	c.streams[sid] = w
	if w > engine.MaxWindowSize {
		l.violate("%s sent WINDOW_UPDATE(stream %d, +%d) that lifts the stream window to %d > 2^31-1", l.role(tx), sid, inc, w)
	}
}

func (l *fcLedger) dataFrameReceived(tx *engine.ShmRing, sid, n uint32) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dataFrames++
	if n > l.maxFrame {
		l.maxFrame = n
	}
	c := l.connFor(tx)
	if c.conn < int64(n) {
		l.violate("%s received a %d-byte DATA frame on stream %d with only %d bytes of connection window", l.role(tx), n, sid, c.conn)
	}
	c.conn -= int64(n)
	w := l.streamWindow(tx, c, sid)
	if w < int64(n) {
		l.violate("%s received a %d-byte DATA frame on stream %d with only %d bytes of stream window", l.role(tx), n, sid, w)
	}
	c.streams[sid] = w - int64(n)
}

func (l *fcLedger) check(t *testing.T) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.dataFrames == 0 {
		t.Fatal("flow-control ledger observed no DATA frames; observer not wired")
	}
	for _, v := range l.violations {
		t.Errorf("flow-control violation: %s", v)
	}
	t.Logf("ledger: %d DATA frames observed, largest %d bytes", l.dataFrames, l.maxFrame)
}

// checkNoSegmentFiles fails the test if it left grpc_shm_* segment files with
// the given name fragment in the temp directory.
func checkNoSegmentFiles(t *testing.T, name string) {
	t.Helper()
	matches, _ := filepath.Glob(filepath.Join(os.TempDir(), "grpc_shm_*"))
	for _, m := range matches {
		if strings.Contains(m, name) {
			t.Errorf("segment file left behind: %s", m)
		}
	}
}

// fcServer starts a BenchmarkService over a fresh shmsc listener and returns a
// client stub; everything is torn down at test cleanup.
func fcServer(t *testing.T, sopts []grpc.ServerOption, dopts []grpc.DialOption) testpb.BenchmarkServiceClient {
	t.Helper()
	name := fmt.Sprintf("shmsc_fcwin_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: 8 << 20})
	if err != nil {
		t.Fatalf("ListenWithOptions: %v", err)
	}
	sopts = append([]grpc.ServerOption{grpc.MaxRecvMsgSize(64 << 20), grpc.MaxSendMsgSize(64 << 20)}, sopts...)
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis}, sopts...)
	dopts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)),
	}, dopts...)
	conn, err := grpc.NewClient(shmsc.Name+":///"+name, dopts...)
	if err != nil {
		stop()
		lis.Close()
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		stop()
		lis.Close()
		checkNoSegmentFiles(t, name)
	})
	return testpb.NewBenchmarkServiceClient(conn)
}

func fcUnary(ctx context.Context, c testpb.BenchmarkServiceClient, size int) error {
	resp, err := c.UnaryCall(ctx, &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: int32(size),
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, size),
	})
	if err != nil {
		return fmt.Errorf("UnaryCall(%d): %v", size, err)
	}
	if got := len(resp.GetPayload().GetBody()); got != size {
		return fmt.Errorf("UnaryCall(%d): response %d bytes", size, got)
	}
	return nil
}

// fcStreaming sends msgs requests of size bytes on one bidi stream, each
// answered by a response of size bytes, with all requests written before any
// response is read so both directions queue behind the window.
func fcStreaming(ctx context.Context, c testpb.BenchmarkServiceClient, size, msgs int) error {
	stream, err := c.StreamingCall(ctx)
	if err != nil {
		return fmt.Errorf("StreamingCall: %v", err)
	}
	sendErr := make(chan error, 1)
	go func() {
		req := &testpb.SimpleRequest{
			ResponseType: testpb.PayloadType_COMPRESSABLE,
			ResponseSize: int32(size),
			Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, size),
		}
		for i := 0; i < msgs; i++ {
			if err := stream.Send(req); err != nil {
				sendErr <- fmt.Errorf("Send %d: %v", i, err)
				return
			}
		}
		sendErr <- stream.CloseSend()
	}()
	for i := 0; i < msgs; i++ {
		resp, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("Recv %d: %v", i, err)
		}
		if got := len(resp.GetPayload().GetBody()); got != size {
			return fmt.Errorf("Recv %d: %d bytes, want %d", i, got, size)
		}
	}
	if _, err := stream.Recv(); err != io.EOF {
		return fmt.Errorf("final Recv: %v, want io.EOF", err)
	}
	return <-sendErr
}

// runFCWorkload runs unary and streaming calls of every size, once alone and
// then concurrency-wide, and fails if any call errors or the whole workload
// is not done well inside its deadline.
func runFCWorkload(t *testing.T, c testpb.BenchmarkServiceClient, sizes []int, concurrency int) {
	t.Helper()
	const deadline = 20 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	start := time.Now()
	for _, size := range sizes {
		if err := fcUnary(ctx, c, size); err != nil {
			t.Fatalf("single: %v", err)
		}
		if err := fcStreaming(ctx, c, size, 4); err != nil {
			t.Fatalf("single streaming(%d): %v", size, err)
		}
		var wg sync.WaitGroup
		errs := make(chan error, 2*concurrency)
		for i := 0; i < concurrency; i++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				if err := fcUnary(ctx, c, size); err != nil {
					errs <- err
				}
			}()
			go func() {
				defer wg.Done()
				if err := fcStreaming(ctx, c, size, 2); err != nil {
					errs <- fmt.Errorf("streaming(%d): %v", size, err)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Errorf("concurrent: %v", err)
		}
		if t.Failed() {
			t.FailNow()
		}
	}
	// The quarter-deadline bound catches a window that stalls until some
	// slow recovery path rescues it. Under the race detector the workload
	// alone runs several times slower (5-10 s on a WSL2 guest, the same
	// before and after round 4), so there only the deadline applies.
	if el := time.Since(start); el > deadline/4 && !raceEnabled {
		t.Errorf("workload took %v, more than a quarter of its %v deadline", el, deadline)
	} else {
		t.Logf("workload completed in %v", el)
	}
}

var fcSizes = []int{256 << 10, 1 << 20, 4 << 20}

// TestFlowControlSmallWindowBenchProfile shrinks the per-stream window to
// 64 KiB on both peers through the engine's bench knob while leaving the
// maximum DATA frame at 2^24-1, then drives messages 4x to 64x larger than
// the window. Every call must complete, and no DATA frame may exceed the
// receiver's window (the .NET D2 defect: 65,545-byte frames against a 65,535
// window hung calls).
func TestFlowControlSmallWindowBenchProfile(t *testing.T) {
	engine.ConfigureShmFlowControlForBench(64 << 10)
	t.Cleanup(engine.ResetShmFlowControlForBench)
	l := newFCLedger(64<<10, 64<<10)
	l.install(t)
	c := fcServer(t, nil, nil)
	runFCWorkload(t, c, fcSizes, 16)
	l.check(t)
}

// TestFlowControlWindowOptions configures 64 KiB stream and connection
// windows through the public grpc-go options, on the client only, the server
// only, and both. SHM/H2-1 has no SETTINGS, so no endpoint can tell its peer
// about a non-profile window; the profile windows (32 MiB stream, 2^31-1
// connection) therefore stay in force and the ledger checks against them.
//
// Before the fix the options were applied unilaterally: with the client-only
// option the client capped its send quota at 64 KiB while the server, still
// crediting against 32 MiB, never sent a WINDOW_UPDATE, so the first 256 KiB
// UnaryCall hung until its deadline; with options on both peers the
// receivers' connection pre-credit lifted the peer's connection window past
// 2^31-1.
func TestFlowControlWindowOptions(t *testing.T) {
	const w = 64 << 10
	sopts := []grpc.ServerOption{grpc.InitialWindowSize(w), grpc.InitialConnWindowSize(w)}
	dopts := []grpc.DialOption{grpc.WithInitialWindowSize(w), grpc.WithInitialConnWindowSize(w)}
	for _, tc := range []struct {
		name  string
		sopts []grpc.ServerOption
		dopts []grpc.DialOption
	}{
		{"client-only", nil, dopts},
		{"server-only", sopts, nil},
		{"both", sopts, dopts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prof := int64(engine.ShmInitialWindowSize())
			l := newFCLedger(prof, prof)
			l.install(t)
			c := fcServer(t, tc.sopts, tc.dopts)
			runFCWorkload(t, c, fcSizes, 16)
			l.check(t)
		})
	}
}

// TestFlowControlDefaultProfile runs the workload under the shipped SHM/H2-1
// parameters (32 MiB stream window, 2^31-1 connection window).
func TestFlowControlDefaultProfile(t *testing.T) {
	l := newFCLedger(int64(engine.ShmInitialWindowSize()), int64(engine.ShmInitialWindowSize()))
	l.install(t)
	c := fcServer(t, nil, nil)
	runFCWorkload(t, c, fcSizes, 16)
	l.check(t)
}
