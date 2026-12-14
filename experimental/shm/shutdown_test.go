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

// Mono (internal/transport) copy of plugin/shmsc/shutdown_test.go: the same
// server-shutdown scenarios over the in-tree SHM transport (experimental/shm).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/experimental/shm"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// The shutdown / stream-limit tests use generous RPC deadlines and assert that
// failures arrive well before them: a call that only fails at its deadline is
// a hang, not a prompt failure.
const (
	shutdownRPCDeadline = 30 * time.Second
	promptFailure       = 5 * time.Second
)

const (
	blockUnaryMethod  = "/shm.test.Block/Unary"
	blockStreamMethod = "/shm.test.Block/Stream"
)

// blockService is a server whose handlers block until released (or until the
// server-side stream context ends), so tests can hold RPCs in flight.
type blockService struct {
	entered  chan string   // one send per handler invocation
	release  chan struct{} // closed to let blocked handlers return OK
	invoked  atomic.Int64  // total handler invocations
	relOnce  sync.Once
	attempts sync.Map // method -> *atomic.Int64 of grpc-previous-rpc-attempts seen
}

func newBlockService(buf int) *blockService {
	return &blockService{entered: make(chan string, buf), release: make(chan struct{})}
}

func (b *blockService) releaseAll() { b.relOnce.Do(func() { close(b.release) }) }

func (b *blockService) wait(ctx context.Context, method string) error {
	b.invoked.Add(1)
	b.entered <- method
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (b *blockService) register(srv *grpc.Server) {
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "shm.test.Block",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Unary",
			Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				if err := dec(new(emptypb.Empty)); err != nil {
					return nil, err
				}
				if err := b.wait(ctx, blockUnaryMethod); err != nil {
					return nil, err
				}
				return &emptypb.Empty{}, nil
			},
		}},
		Streams: []grpc.StreamDesc{{
			StreamName:    "Stream",
			ServerStreams: true,
			ClientStreams: true,
			Handler: func(_ any, ss grpc.ServerStream) error {
				return b.wait(ss.Context(), blockStreamMethod)
			},
		}},
	}, nil)
}

// countingListener counts accepted connections, so a test can tell whether a
// client had to reconnect.
type countingListener struct {
	net.Listener
	accepted atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return c, err
}

// startBlockServer starts a grpc.Server serving blockService on a fresh shmsc
// listener. The returned stop function is idempotent.
func startBlockServer(t *testing.T, name string, opts ...grpc.ServerOption) (*grpc.Server, *blockService, *countingListener) {
	t.Helper()
	inner, err := shm.NewListener(name, nil)
	if err != nil {
		t.Fatalf("shm.NewListener: %v", err)
	}
	lis := &countingListener{Listener: inner}
	svc := newBlockService(1024)
	srv := grpc.NewServer(opts...)
	svc.register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		svc.releaseAll()
		srv.Stop()
		lis.Close()
	})
	return srv, svc, lis
}

func dialShm(t *testing.T, name string, opts ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	opts = append([]grpc.DialOption{shm.WithTransport(), grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	conn, err := grpc.NewClient("shm://"+name, opts...)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// waitEntered waits for n handler invocations.
func waitEntered(t *testing.T, svc *blockService, n int) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for i := 0; i < n; i++ {
		select {
		case <-svc.entered:
		case <-timeout:
			t.Fatalf("only %d of %d calls reached the server handler", i, n)
		}
	}
}

type callResult struct {
	kind    string
	err     error
	end     time.Time
	elapsed time.Duration // measured from the trigger (stop), not call start
}

// inFlightCalls starts nUnary blocking unary calls and nStream blocking bidi
// streams on conn and returns a function that, given the trigger time, waits
// for all of them and returns their results.
func inFlightCalls(t *testing.T, conn *grpc.ClientConn, nUnary, nStream int) func(trigger time.Time) []callResult {
	t.Helper()
	results := make(chan callResult, nUnary+nStream)
	for i := 0; i < nUnary; i++ {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), shutdownRPCDeadline)
			defer cancel()
			err := conn.Invoke(ctx, blockUnaryMethod, &emptypb.Empty{}, new(emptypb.Empty))
			results <- callResult{kind: "unary", err: err, end: time.Now()}
		}()
	}
	for i := 0; i < nStream; i++ {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), shutdownRPCDeadline)
			defer cancel()
			s, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, blockStreamMethod)
			if err == nil {
				err = s.RecvMsg(new(emptypb.Empty))
			}
			results <- callResult{kind: "stream", err: err, end: time.Now()}
		}()
	}
	return func(trigger time.Time) []callResult {
		out := make([]callResult, 0, nUnary+nStream)
		deadline := time.After(shutdownRPCDeadline + 5*time.Second)
		for len(out) < nUnary+nStream {
			select {
			case r := <-results:
				r.elapsed = r.end.Sub(trigger)
				out = append(out, r)
			case <-deadline:
				t.Fatalf("%d of %d in-flight calls never returned", nUnary+nStream-len(out), nUnary+nStream)
			}
		}
		return out
	}
}

// segmentFiles lists the segment files backing listener name (control segment
// plus every per-connection data segment).
func segmentFiles(name string) []string {
	var out []string
	for _, dir := range []string{"/dev/shm", os.TempDir()} {
		m, _ := filepath.Glob(filepath.Join(dir, "grpc_shm_"+name+"*"))
		out = append(out, m...)
	}
	return out
}

func waitNoSegmentFiles(t *testing.T, name string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		files := segmentFiles(name)
		if len(files) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("segment files leaked: %v", files)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func checkAllUnavailable(t *testing.T, what string, rs []callResult) {
	t.Helper()
	var worst time.Duration
	for _, r := range rs {
		if code := status.Code(r.err); code != codes.Unavailable {
			t.Errorf("%s: in-flight %s call ended with %v (%v); want Unavailable", what, r.kind, code, r.err)
		}
		if r.elapsed > promptFailure {
			t.Errorf("%s: in-flight %s call took %v to fail; want < %v", what, r.kind, r.elapsed, promptFailure)
		}
		if r.elapsed < 0 {
			t.Errorf("%s: in-flight %s call ended %v BEFORE the trigger (%v)", what, r.kind, -r.elapsed, r.err)
		}
		if r.elapsed > worst {
			worst = r.elapsed
		}
	}
	t.Logf("%s: %d in-flight calls failed, slowest %v after the trigger", what, len(rs), worst)
}

// TestServerStopFailsInFlightCallsPromptly: grpc.Server.Stop with in-flight
// unary and streaming calls. Every in-flight call must fail promptly with
// Unavailable (the server may have processed them, so they are NOT
// transparently retried), never hang until the deadline, and the per-connection
// segment must be removed.
func TestServerStopFailsInFlightCallsPromptly(t *testing.T) {
	name := fmt.Sprintf("shm_stop_%d", time.Now().UnixNano())
	srv, svc, _ := startBlockServer(t, name)
	conn := dialShm(t, name)

	wait := inFlightCalls(t, conn, 4, 4)
	waitEntered(t, svc, 8)

	trigger := time.Now()
	srv.Stop()
	checkAllUnavailable(t, "Stop", wait(trigger))
	if got := svc.invoked.Load(); got != 8 {
		t.Errorf("handler invoked %d times, want 8 (in-flight calls must not be replayed)", got)
	}
	conn.Close()
	waitNoSegmentFiles(t, name)
}

// TestServerGracefulStopLetsInFlightFinish: GracefulStop sends GOAWAY and must
// let the in-flight calls (all at or below Last-Stream-ID) run to completion.
// A call started after GracefulStop must fail promptly (the server is gone and
// its listener closed), not hang.
func TestServerGracefulStopLetsInFlightFinish(t *testing.T) {
	name := fmt.Sprintf("shm_gstop_%d", time.Now().UnixNano())
	srv, svc, _ := startBlockServer(t, name)
	conn := dialShm(t, name)

	wait := inFlightCalls(t, conn, 3, 3)
	waitEntered(t, svc, 6)

	gsDone := make(chan struct{})
	go func() { srv.GracefulStop(); close(gsDone) }()

	// Once the client has seen the GOAWAY (the channel leaves READY), a fresh
	// call must fail promptly while the in-flight ones stay alive.
	stateCtx, stateCancel := context.WithTimeout(context.Background(), promptFailure)
	for conn.GetState() == connectivity.Ready {
		if !conn.WaitForStateChange(stateCtx, connectivity.Ready) {
			t.Fatal("client channel still READY after GracefulStop; GOAWAY not seen")
		}
	}
	stateCancel()
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), shutdownRPCDeadline)
	err := conn.Invoke(ctx, blockUnaryMethod, &emptypb.Empty{}, new(emptypb.Empty))
	cancel()
	if code := status.Code(err); code != codes.Unavailable || time.Since(start) > promptFailure {
		t.Errorf("new call after GracefulStop: %v after %v; want prompt Unavailable", err, time.Since(start))
	}
	select {
	case <-gsDone:
		t.Fatal("GracefulStop returned while calls were still in flight")
	default:
	}

	trigger := time.Now()
	svc.releaseAll()
	for _, r := range wait(trigger) {
		// A released stream handler returns OK, which RecvMsg reports as io.EOF.
		if r.kind == "stream" && errors.Is(r.err, io.EOF) {
			continue
		}
		if r.err != nil {
			t.Errorf("in-flight %s call during GracefulStop failed: %v; want it to complete", r.kind, r.err)
		}
	}
	select {
	case <-gsDone:
	case <-time.After(promptFailure):
		t.Fatal("GracefulStop did not return after in-flight calls completed")
	}
	if got := svc.invoked.Load(); got != 6 {
		t.Errorf("handler invoked %d times, want 6", got)
	}
	conn.Close()
	waitNoSegmentFiles(t, name)
}

// TestServerGracefulStopThenStop: GracefulStop with calls that never finish,
// escalated to Stop. The calls must then fail promptly with Unavailable.
func TestServerGracefulStopThenStop(t *testing.T) {
	name := fmt.Sprintf("shm_gstop2_%d", time.Now().UnixNano())
	srv, svc, _ := startBlockServer(t, name)
	conn := dialShm(t, name)

	wait := inFlightCalls(t, conn, 3, 3)
	waitEntered(t, svc, 6)

	gsDone := make(chan struct{})
	go func() { srv.GracefulStop(); close(gsDone) }()
	time.Sleep(200 * time.Millisecond)

	trigger := time.Now()
	srv.Stop()
	checkAllUnavailable(t, "GracefulStop+Stop", wait(trigger))
	select {
	case <-gsDone:
	case <-time.After(promptFailure):
		t.Fatal("GracefulStop did not return after Stop")
	}
	conn.Close()
	waitNoSegmentFiles(t, name)
}

// TestListenerCloseAbruptFailsInFlightCalls: closing the server's listener
// directly (no grpc.Server Stop/GracefulStop) must not hang in-flight calls
// either: whatever the listener does with its accepted connections, the calls
// must end promptly (Unavailable if the connection dies) and nothing may leak
// once the server is stopped.
func TestListenerCloseAbruptFailsInFlightCalls(t *testing.T) {
	name := fmt.Sprintf("shm_lisclose_%d", time.Now().UnixNano())
	srv, svc, lis := startBlockServer(t, name)
	conn := dialShm(t, name)

	wait := inFlightCalls(t, conn, 2, 2)
	waitEntered(t, svc, 4)

	lis.Close()
	time.Sleep(100 * time.Millisecond)
	trigger := time.Now()
	srv.Stop()
	checkAllUnavailable(t, "listener Close + Stop", wait(trigger))
	conn.Close()
	waitNoSegmentFiles(t, name)
}
