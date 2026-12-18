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

package shmsc_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/credentials/insecure"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/plugin/shmsc/internal/engine"
)

// orderingConn starts a server built by register on a fresh shmsc listener
// and returns a client connection; both are torn down at test cleanup.
func orderingConn(t *testing.T, register func(net.Listener) func()) *grpc.ClientConn {
	return orderingConnRing(t, 8<<20, register)
}

func orderingConnRing(t *testing.T, ring uint64, register func(net.Listener) func()) *grpc.ClientConn {
	t.Helper()
	name := fmt.Sprintf("shmsc_order_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: ring})
	if err != nil {
		t.Fatalf("ListenWithOptions: %v", err)
	}
	stop := register(lis)
	conn, err := grpc.NewClient(shmsc.Name+":///"+name, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		stop()
		lis.Close()
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		stop()
		lis.Close()
	})
	return conn
}

// hammer runs workers goroutines calling call in a loop for d and returns
// the number of calls made. It fails the test on the first error a worker
// reports (each worker stops at its first error).
func hammer(t *testing.T, workers int, d time.Duration, call func(ctx context.Context, worker int) error) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d+20*time.Second)
	defer cancel()
	stopAt := time.Now().Add(d)
	var calls atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for time.Now().Before(stopAt) {
				if err := call(ctx, w); err != nil {
					errs <- fmt.Errorf("worker %d, after %d calls in total: %v", w, calls.Load(), err)
					return
				}
				calls.Add(1)
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	return calls.Load()
}

// TestConcurrentUnaryLargePayloadOrdering is the regression test for
// TRAILERS overtaking the response DATA (commit ec65b6d66, "keep SHM
// TRAILERS behind enqueued async DATA"). The server's async writeProto put
// the response on the frame writer's channel; the trailer sentinel only
// looked at DATA the writer had already dequeued, so TRAILERS could be
// written first and the DATA then discarded, and the client failed with
// "cardinality violation: received no response message from
// non-server-streaming RPC". It needed the default (32 MiB) window, payloads
// above 16 KiB and concurrency >= 8.
func TestConcurrentUnaryLargePayloadOrdering(t *testing.T) {
	conn := orderingConn(t, func(lis net.Listener) func() {
		return benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis})
	})
	c := testpb.NewBenchmarkServiceClient(conn)
	const size = 64 << 10
	req := &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: size,
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, size),
	}
	n := hammer(t, 64, 3*time.Second, func(ctx context.Context, _ int) error {
		resp, err := c.UnaryCall(ctx, req)
		if err != nil {
			return err
		}
		if got := len(resp.GetPayload().GetBody()); got != size {
			return fmt.Errorf("response %d bytes, want %d", got, size)
		}
		return nil
	})
	t.Logf("%d unary calls of %d bytes each way, 64-way concurrent", n, size)
}

// countingServer's StreamingInputCall checks that the requests of a stream
// arrive complete and in order (each body starts with its sequence number)
// and returns how many it received.
type countingServer struct {
	testgrpc.UnimplementedTestServiceServer
}

func (countingServer) StreamingInputCall(stream testgrpc.TestService_StreamingInputCallServer) error {
	var seqs []uint32
	inOrder := true
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			if !inOrder {
				return fmt.Errorf("requests arrived out of order or truncated; sequence numbers received: %v", seqs)
			}
			return stream.SendAndClose(&testpb.StreamingInputCallResponse{AggregatedPayloadSize: int32(len(seqs))})
		}
		if err != nil {
			return err
		}
		body := req.GetPayload().GetBody()
		got := ^uint32(0) // marks a truncated request
		if len(body) >= 4 {
			got = binary.BigEndian.Uint32(body)
		}
		if got != uint32(len(seqs)) {
			inOrder = false
		}
		seqs = append(seqs, got)
	}
}

// TestClientStreamingCloseSendOrdering is the HALFCLOSE counterpart: the
// client sends several messages and calls CloseSend immediately, so the
// empty END_STREAM DATA frame is queued right behind async DATA. The
// half-close must not overtake that DATA: the server has to see every
// message, in order, before end of stream.
//
// The 64 KiB-window variant makes the DATA wait for credit in the writer's
// deferred maps when CloseSend arrives, which is where the pendingEndStream
// sentinel has to hold the half-close back (disabling the sentinel fails
// both variants).
//
// The server also checks that the messages arrive in order. With the
// default windows that caught a DATA-vs-DATA reorder: a sender's inline
// write drained the frame writer's channel while the writer goroutine held
// the entry ahead of those it drained, so one stream's async messages went
// out as e.g. 0 1 2 3 5 6 7 4.
func TestClientStreamingCloseSendOrdering(t *testing.T) {
	for _, window := range []int{0, 64 << 10} {
		t.Run(fmt.Sprintf("window=%d", window), func(t *testing.T) {
			if window != 0 {
				engine.ConfigureShmFlowControlForBench(window)
				t.Cleanup(engine.ResetShmFlowControlForBench)
			}
			testClientStreamingCloseSendOrdering(t)
		})
	}
}

func testClientStreamingCloseSendOrdering(t *testing.T) {
	conn := orderingConn(t, func(lis net.Listener) func() {
		s := grpc.NewServer()
		testgrpc.RegisterTestServiceServer(s, countingServer{})
		go s.Serve(lis)
		return s.Stop
	})
	c := testgrpc.NewTestServiceClient(conn)
	const msgs, size = 8, 32 << 10
	n := hammer(t, 32, 2*time.Second, func(ctx context.Context, _ int) error {
		stream, err := c.StreamingInputCall(ctx)
		if err != nil {
			return err
		}
		for i := 0; i < msgs; i++ {
			body := make([]byte, size)
			binary.BigEndian.PutUint32(body, uint32(i))
			if err := stream.Send(&testpb.StreamingInputCallRequest{Payload: &testpb.Payload{Body: body}}); err != nil {
				return fmt.Errorf("Send %d: %v", i, err)
			}
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			return err
		}
		if got := resp.GetAggregatedPayloadSize(); got != msgs {
			return fmt.Errorf("server received %d messages before end of stream, want %d", got, msgs)
		}
		return nil
	})
	t.Logf("%d client-streaming calls of %d x %d bytes, 32-way concurrent", n, msgs, size)
}

// TestClientStreamingMixedSizeOrdering mixes, on one stream, messages that
// take the asynchronous proto path (zero-copy sized, pushed onto the frame
// writer's channel when the inline lock is contended) with messages larger
// than a third of the ring, which fall back to the whole-message write and
// may be written inline. The inline whole-message write must not overtake
// the same stream's earlier async message that the writer goroutine has
// already taken off its channel but not yet written: tryInlineWrite has to
// see the stream's protoInFlight, not only an empty channel. A 1 MiB ring
// puts the large messages (400 KiB) above ring/3.
func TestClientStreamingMixedSizeOrdering(t *testing.T) {
	conn := orderingConnRing(t, 1<<20, func(lis net.Listener) func() {
		s := grpc.NewServer()
		testgrpc.RegisterTestServiceServer(s, countingServer{})
		go s.Serve(lis)
		return s.Stop
	})
	c := testgrpc.NewTestServiceClient(conn)
	const msgs, small, large = 12, 8 << 10, 400 << 10
	n := hammer(t, 32, 3*time.Second, func(ctx context.Context, _ int) error {
		stream, err := c.StreamingInputCall(ctx)
		if err != nil {
			return err
		}
		for i := 0; i < msgs; i++ {
			size := small
			if i%2 == 1 {
				size = large
			}
			body := make([]byte, size)
			binary.BigEndian.PutUint32(body, uint32(i))
			if err := stream.Send(&testpb.StreamingInputCallRequest{Payload: &testpb.Payload{Body: body}}); err != nil {
				return fmt.Errorf("Send %d: %v", i, err)
			}
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			return err
		}
		if got := resp.GetAggregatedPayloadSize(); got != msgs {
			return fmt.Errorf("server received %d messages before end of stream, want %d", got, msgs)
		}
		return nil
	})
	t.Logf("%d client-streaming calls alternating %d and %d bytes, 32-way concurrent on a 1 MiB ring", n, small, large)
}

// TestMaxConcurrentStreamsNoSpuriousRefusal is the regression test for
// commit bd58304f8 ("retire SHM server stream before TRAILERS are
// visible"): the server removed a finished stream from its active set only
// after its TRAILERS were on the ring, so a client that saw the TRAILERS and
// opened its next stream could be refused with "max concurrent streams
// exceeded" although it never had more than N streams open against a limit
// of N+1.
func TestMaxConcurrentStreamsNoSpuriousRefusal(t *testing.T) {
	const callers = 16
	conn := orderingConn(t, func(lis net.Listener) func() {
		return benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis},
			grpc.MaxConcurrentStreams(callers+1))
	})
	c := testpb.NewBenchmarkServiceClient(conn)
	req := &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: 1024,
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, 1024),
	}
	n := hammer(t, callers, 3*time.Second, func(ctx context.Context, _ int) error {
		_, err := c.UnaryCall(ctx, req)
		return err
	})
	t.Logf("%d unary calls, %d callers against MaxConcurrentStreams(%d)", n, callers, callers+1)
}
