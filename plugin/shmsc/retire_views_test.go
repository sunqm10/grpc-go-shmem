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
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
)

// Zero-copy receive views pin their ring: a message of 4 KiB or more on a
// ring of 1 MiB or more is handed to the application as a view of the ring
// itself, and the ring's read index cannot pass a view until it is freed.
// The tests below abandon streams with such views still queued and then push
// more than two ring capacities of traffic through the same connection in
// the pinned direction. A view that is never freed parks the producer for
// space for good, so every later call on the connection times out.

const (
	retireRing    = 8 << 20
	retireMsgSize = 64 << 10
)

// retireServer is a TestService whose handlers leave requests or responses
// unread in the ways the tests need.
type retireServer struct {
	testgrpc.UnimplementedTestServiceServer
	// inputHold is how long StreamingInputCall waits after the first request
	// before returning, so the client's later requests are queued by then.
	inputHold time.Duration
}

func (retireServer) UnaryCall(_ context.Context, req *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
	return &testpb.SimpleResponse{Payload: &testpb.Payload{Body: make([]byte, req.GetResponseSize())}}, nil
}

func (retireServer) StreamingOutputCall(req *testpb.StreamingOutputCallRequest, stream testgrpc.TestService_StreamingOutputCallServer) error {
	for _, p := range req.GetResponseParameters() {
		if err := stream.Send(&testpb.StreamingOutputCallResponse{Payload: &testpb.Payload{Body: make([]byte, p.GetSize())}}); err != nil {
			return err
		}
	}
	return nil
}

// StreamingInputCall returns after the first request, leaving the rest unread.
func (s retireServer) StreamingInputCall(stream testgrpc.TestService_StreamingInputCallServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	time.Sleep(s.inputHold)
	return stream.SendAndClose(&testpb.StreamingInputCallResponse{AggregatedPayloadSize: 1})
}

type retireConn struct {
	conn *grpc.ClientConn
	srv  *grpc.Server
	c    testgrpc.TestServiceClient
}

func newRetireConn(t *testing.T, srv retireServer, dopts ...grpc.DialOption) *retireConn {
	t.Helper()
	name := fmt.Sprintf("shmsc_retire_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: retireRing})
	if err != nil {
		t.Fatalf("ListenWithOptions: %v", err)
	}
	s := grpc.NewServer()
	testgrpc.RegisterTestServiceServer(s, srv)
	go s.Serve(lis)
	dopts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, dopts...)
	conn, err := grpc.NewClient(shmsc.Name+":///"+name, dopts...)
	if err != nil {
		s.Stop()
		lis.Close()
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		s.Stop()
		lis.Close()
	})
	return &retireConn{conn: conn, srv: s, c: testgrpc.NewTestServiceClient(conn)}
}

// pushAfterAbandon sends more than two ring capacities through the
// connection in one direction (toServer: request bodies, otherwise response
// bodies) with a per-call deadline, and fails on the first call that does not
// complete.
func pushAfterAbandon(t *testing.T, c testgrpc.TestServiceClient, toServer bool) {
	t.Helper()
	calls := 2*retireRing/retireMsgSize + 16
	req := &testpb.SimpleRequest{ResponseSize: retireMsgSize}
	if toServer {
		req = &testpb.SimpleRequest{ResponseSize: 1, Payload: &testpb.Payload{Body: make([]byte, retireMsgSize)}}
	}
	for i := 0; i < calls; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := c.UnaryCall(ctx, req)
		cancel()
		if err != nil {
			t.Fatalf("call %d of %d after the abandoned stream (%d KiB each, toServer=%v): %v; a leaked zero-copy view is pinning the ring",
				i+1, calls, retireMsgSize>>10, toServer, err)
		}
	}
}

func outputRequest(n int) *testpb.StreamingOutputCallRequest {
	req := &testpb.StreamingOutputCallRequest{}
	for i := 0; i < n; i++ {
		req.ResponseParameters = append(req.ResponseParameters, &testpb.ResponseParameters{Size: retireMsgSize})
	}
	return req
}

// TestCancelledServerStreamFreesQueuedViews: the client cancels a
// server-streaming call it has stopped reading while the ring is full of its
// responses.
func TestCancelledServerStreamFreesQueuedViews(t *testing.T) {
	rc := newRetireConn(t, retireServer{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Far more than the ring: the server keeps the ring full until cancel.
	stream, err := rc.c.StreamingOutputCall(ctx, outputRequest(4*retireRing/retireMsgSize))
	if err != nil {
		t.Fatalf("StreamingOutputCall: %v", err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("first Recv: %v", err)
	}
	time.Sleep(200 * time.Millisecond) // responses pile up unread
	cancel()
	pushAfterAbandon(t, rc.c, false)
}

// TestCompletedServerStreamCancelledBeforeReadFreesViews: the server sends
// all its responses and OK trailers, the client reads one and then cancels.
// The stream is already complete in the transport when the cancel arrives.
func TestCompletedServerStreamCancelledBeforeReadFreesViews(t *testing.T) {
	rc := newRetireConn(t, retireServer{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Half a ring: everything, trailers included, fits and arrives.
	stream, err := rc.c.StreamingOutputCall(ctx, outputRequest(retireRing/retireMsgSize/2))
	if err != nil {
		t.Fatalf("StreamingOutputCall: %v", err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("first Recv: %v", err)
	}
	time.Sleep(200 * time.Millisecond) // the rest and the trailers arrive
	cancel()
	pushAfterAbandon(t, rc.c, false)
}

// TestHandlerReturnFreesUnreadRequestViews: a client-streaming handler
// returns after the first request while later requests are already queued.
func TestHandlerReturnFreesUnreadRequestViews(t *testing.T) {
	rc := newRetireConn(t, retireServer{inputHold: 300 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stream, err := rc.c.StreamingInputCall(ctx)
	if err != nil {
		t.Fatalf("StreamingInputCall: %v", err)
	}
	body := make([]byte, retireMsgSize)
	// About half a ring of requests; the server reads only the first.
	for i := 0; i < retireRing/retireMsgSize/2; i++ {
		if err := stream.Send(&testpb.StreamingInputCallRequest{Payload: &testpb.Payload{Body: body}}); err != nil {
			if err == io.EOF {
				break // the handler has returned
			}
			t.Fatalf("Send %d: %v", i, err)
		}
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		t.Fatalf("CloseAndRecv: %v", err)
	}
	pushAfterAbandon(t, rc.c, true)
}

// blockingCodec is the proto codec with a hook that can hold Unmarshal
// before it reads the message bytes.
type blockingCodec struct {
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (c *blockingCodec) Name() string { return "proto" }

func (c *blockingCodec) Marshal(v any) (mem.BufferSlice, error) {
	return encoding.GetCodecV2("proto").Marshal(v)
}

func (c *blockingCodec) Unmarshal(data mem.BufferSlice, v any) error {
	if c.armed.CompareAndSwap(true, false) {
		close(c.entered)
		<-c.release
	}
	// Reads every byte of the (possibly ring-backed) buffers.
	return proto.Unmarshal(data.Materialize(), v.(proto.Message))
}

// TestTransportCloseDuringDecodeKeepsViewMapped: the application is decoding
// a ring-backed response when the connection closes. The mapping must stay
// valid until the view is released (gRFC: "Mapping release MUST wait until
// outstanding legal borrowed views are released"); unmapping it under the
// decoder faults the process.
func TestTransportCloseDuringDecodeKeepsViewMapped(t *testing.T) {
	codec := &blockingCodec{entered: make(chan struct{}), release: make(chan struct{})}
	rc := newRetireConn(t, retireServer{}, grpc.WithDefaultCallOptions(grpc.ForceCodecV2(codec)))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	// Warm up so the connection is READY and the codec path is exercised.
	if _, err := rc.c.UnaryCall(ctx, &testpb.SimpleRequest{ResponseSize: retireMsgSize}); err != nil {
		t.Fatalf("warm-up UnaryCall: %v", err)
	}
	codec.armed.Store(true)
	done := make(chan error, 1)
	go func() {
		resp, err := rc.c.UnaryCall(ctx, &testpb.SimpleRequest{ResponseSize: retireMsgSize})
		if err == nil && len(resp.GetPayload().GetBody()) != retireMsgSize {
			err = fmt.Errorf("response %d bytes, want %d", len(resp.GetPayload().GetBody()), retireMsgSize)
		}
		done <- err
	}()
	select {
	case <-codec.entered:
	case <-ctx.Done():
		t.Fatal("the response was never decoded")
	}
	// Close the connection under the decoder and wait for the client
	// transport to notice it.
	rc.srv.Stop()
	for rc.conn.GetState() == connectivity.Ready {
		if !rc.conn.WaitForStateChange(ctx, connectivity.Ready) {
			t.Fatal("client transport never left READY after the server stopped")
		}
	}
	time.Sleep(200 * time.Millisecond) // let the transport finish closing
	close(codec.release)
	if err := <-done; err != nil && status.Code(err) != codes.Unavailable {
		t.Fatalf("UnaryCall: %v (Unavailable or success expected)", err)
	}
}

// TestServerStopWithResponsesInFlight stops the server while many large
// responses have been written but not yet decoded by the client.
func TestServerStopWithResponsesInFlight(t *testing.T) {
	for round := 0; round < 5; round++ {
		rc := newRetireConn(t, retireServer{})
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if _, err := rc.c.UnaryCall(ctx, &testpb.SimpleRequest{ResponseSize: 1}); err != nil {
			cancel()
			t.Fatalf("warm-up: %v", err)
		}
		var wg sync.WaitGroup
		for i := 0; i < 64; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := rc.c.UnaryCall(ctx, &testpb.SimpleRequest{ResponseSize: retireMsgSize})
				if err == nil && len(resp.GetPayload().GetBody()) != retireMsgSize {
					t.Errorf("response %d bytes, want %d", len(resp.GetPayload().GetBody()), retireMsgSize)
				}
				if err != nil && status.Code(err) != codes.Unavailable {
					t.Errorf("UnaryCall: %v", err)
				}
			}()
		}
		time.Sleep(time.Duration(round) * time.Millisecond)
		rc.srv.Stop()
		wg.Wait()
		cancel()
	}
}
