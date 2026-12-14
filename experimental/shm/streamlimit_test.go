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

// Mono (internal/transport) copy of plugin/shmsc/streamlimit_test.go, over the
// in-tree SHM transport (experimental/shm).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// serverStreamLimit is the per-connection limit used by these tests. The SHM
// data segment header advertises no limit by default (MaxStreams=0xFFFFFFFF),
// so a grpc.MaxConcurrentStreams limit on the server is unknown to the client:
// the server must refuse each excess stream with RST_STREAM(REFUSED_STREAM).
const serverStreamLimit = 100

func holdStreams(t *testing.T, conn *grpc.ClientConn, svc *blockService, n int) []grpc.ClientStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), shutdownRPCDeadline)
	t.Cleanup(cancel)
	streams := make([]grpc.ClientStream, 0, n)
	for i := 0; i < n; i++ {
		s, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, blockStreamMethod)
		if err != nil {
			t.Fatalf("NewStream #%d: %v", i, err)
		}
		streams = append(streams, s)
	}
	waitEntered(t, svc, n)
	return streams
}

// TestStreamLimitRefusesExcessAsUnprocessed: with exactly 100 streams open on
// one connection and the server limited to 100, the 101st RPC is refused with
// REFUSED_STREAM. grpc-go must see it as unprocessed and transparently retry
// it (the transport never replays), the handler must never run for it, it
// must fail promptly with Unavailable once the retry is refused too, and the
// connection must stay up for the 100 held streams and for later RPCs.
func TestStreamLimitRefusesExcessAsUnprocessed(t *testing.T) {
	name := fmt.Sprintf("shm_limit_%d", time.Now().UnixNano())
	_, svc, lis := startBlockServer(t, name, grpc.MaxConcurrentStreams(serverStreamLimit))
	retries := &transparentRetryCounter{}
	conn := dialShm(t, name, grpc.WithStatsHandler(retries))

	held := holdStreams(t, conn, svc, serverStreamLimit)
	attemptsBefore := retries.attempts.Load()

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), shutdownRPCDeadline)
	err := conn.Invoke(ctx, blockUnaryMethod, &emptypb.Empty{}, new(emptypb.Empty))
	cancel()
	elapsed := time.Since(start)
	t.Logf("101st RPC: %v after %v; attempts=%d transparent retries=%d",
		err, elapsed, retries.attempts.Load()-attemptsBefore, retries.transparent.Load())
	if status.Code(err) != codes.Unavailable || elapsed > promptFailure {
		t.Errorf("101st RPC = %v after %v; want prompt Unavailable", err, elapsed)
	}
	if got := retries.transparent.Load(); got != 1 {
		t.Errorf("transparent retry attempts = %d; want 1 (refused stream must be reported unprocessed)", got)
	}
	if got := svc.invoked.Load(); got != serverStreamLimit {
		t.Errorf("handler invoked %d times; want %d (refused RPC must not reach the handler)", got, serverStreamLimit)
	}

	// The held streams are unaffected and complete normally.
	svc.releaseAll()
	for i, s := range held {
		if err := s.RecvMsg(new(emptypb.Empty)); !errors.Is(err, io.EOF) {
			t.Errorf("held stream #%d ended with %v; want a normal end", i, err)
		}
	}
	// The same connection keeps serving: no GOAWAY, no reconnect.
	ctx, cancel = context.WithTimeout(context.Background(), shutdownRPCDeadline)
	defer cancel()
	if err := conn.Invoke(ctx, blockUnaryMethod, &emptypb.Empty{}, new(emptypb.Empty)); err != nil {
		t.Errorf("RPC after the refusal: %v", err)
	}
	if got := lis.accepted.Load(); got != 1 {
		t.Errorf("server accepted %d connections; want 1 (a refused stream must not drain the connection)", got)
	}
}

// TestStreamLimitBoundaryNoSpuriousRefusal: 100 concurrent callers looping
// unary RPCs against a server limited to 100 streams per connection never
// exceed the limit, so no RPC may be refused (or even transparently retried).
// Guards the slot-release ordering fixed in bd58304f8.
func TestStreamLimitBoundaryNoSpuriousRefusal(t *testing.T) {
	name := fmt.Sprintf("shm_limit_edge_%d", time.Now().UnixNano())
	_, svc, _ := startBlockServer(t, name, grpc.MaxConcurrentStreams(serverStreamLimit))
	svc.releaseAll()
	go func() { // handlers signal entry; nobody needs it here
		for range svc.entered {
		}
	}()
	retries := &transparentRetryCounter{}
	conn := dialShm(t, name, grpc.WithStatsHandler(retries))

	const perCaller = 30
	var wg sync.WaitGroup
	errs := make(chan error, serverStreamLimit*perCaller)
	for i := 0; i < serverStreamLimit; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perCaller; j++ {
				ctx, cancel := context.WithTimeout(context.Background(), shutdownRPCDeadline)
				err := conn.Invoke(ctx, blockUnaryMethod, &emptypb.Empty{}, new(emptypb.Empty))
				cancel()
				if err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("RPC at the stream-limit boundary failed: %v", err)
	}
	if got := retries.transparent.Load(); got != 0 {
		t.Errorf("%d transparent retries at the boundary; want 0 (no stream may be refused)", got)
	}
	t.Logf("%d RPCs, %d attempts, %d transparent retries", serverStreamLimit*perCaller, retries.attempts.Load(), retries.transparent.Load())
}

// transparentRetryCounter is a client stats.Handler counting attempts that
// grpc-go started as transparent retries.
type transparentRetryCounter struct {
	attempts    atomic.Int64
	transparent atomic.Int64
}

func (c *transparentRetryCounter) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (c *transparentRetryCounter) HandleRPC(_ context.Context, s stats.RPCStats) {
	if b, ok := s.(*stats.Begin); ok && b.Client {
		c.attempts.Add(1)
		if b.IsTransparentRetryAttempt {
			c.transparent.Add(1)
		}
	}
}
func (c *transparentRetryCounter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (c *transparentRetryCounter) HandleConn(context.Context, stats.ConnStats) {}
