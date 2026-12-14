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
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/protobuf/proto"
)

// zeroLenServer implements the TestService so that an empty request yields
// an empty response: every message it sends without a payload encodes to
// zero bytes, a zero-length gRPC message.
type zeroLenServer struct {
	testgrpc.UnimplementedTestServiceServer
}

func (zeroLenServer) EmptyCall(context.Context, *testpb.Empty) (*testpb.Empty, error) {
	return &testpb.Empty{}, nil
}

func (zeroLenServer) UnaryCall(_ context.Context, req *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
	resp := &testpb.SimpleResponse{}
	if req.GetResponseSize() > 0 {
		resp.Payload = &testpb.Payload{Body: make([]byte, req.GetResponseSize())}
	}
	return resp, nil
}

func (zeroLenServer) StreamingOutputCall(req *testpb.StreamingOutputCallRequest, stream testgrpc.TestService_StreamingOutputCallServer) error {
	for _, p := range req.GetResponseParameters() {
		resp := &testpb.StreamingOutputCallResponse{}
		if p.GetSize() > 0 {
			resp.Payload = &testpb.Payload{Body: make([]byte, p.GetSize())}
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	return nil
}

// StreamingInputCall reports the number of messages received (not their
// size) so that empty requests are counted.
func (zeroLenServer) StreamingInputCall(stream testgrpc.TestService_StreamingInputCallServer) error {
	n := int32(0)
	for {
		if _, err := stream.Recv(); err == io.EOF {
			return stream.SendAndClose(&testpb.StreamingInputCallResponse{AggregatedPayloadSize: n})
		} else if err != nil {
			return err
		}
		n++
	}
}

// FullDuplexCall echoes each request's payload, so an empty request gets an
// empty response.
func (zeroLenServer) FullDuplexCall(stream testgrpc.TestService_FullDuplexCallServer) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		resp := &testpb.StreamingOutputCallResponse{}
		if len(req.GetPayload().GetBody()) > 0 {
			resp.Payload = req.GetPayload()
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

// TestZeroLengthMessages round-trips zero-length gRPC messages (protobuf
// messages with no fields set, e.g. google.protobuf.Empty) through every RPC
// shape, multiplexed and in single-stream mode. gRFC G3: "A zero-length
// message is not an end-of-stream indication." The .NET transport treated
// an empty payload as "no message": unary calls failed to deserialize and
// streams waited until their deadline.
func TestZeroLengthMessages(t *testing.T) {
	// Sanity: the messages used as "empty" really encode to zero bytes.
	for _, m := range []proto.Message{&testpb.Empty{}, &testpb.SimpleRequest{}, &testpb.SimpleResponse{},
		&testpb.StreamingOutputCallRequest{}, &testpb.StreamingOutputCallResponse{}, &testpb.StreamingInputCallRequest{}} {
		if n := proto.Size(m); n != 0 {
			t.Fatalf("%T encodes to %d bytes, want 0", m, n)
		}
	}
	for _, single := range []bool{false, true} {
		t.Run(fmt.Sprintf("singleStream=%v", single), func(t *testing.T) {
			name := fmt.Sprintf("shmsc_zerolen_%v_%d", single, time.Now().UnixNano())
			lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: 1 << 20})
			if err != nil {
				t.Fatalf("ListenWithOptions: %v", err)
			}
			defer lis.Close()
			srv := grpc.NewServer()
			testgrpc.RegisterTestServiceServer(srv, zeroLenServer{})
			go srv.Serve(lis)
			defer srv.Stop()

			addr := resolver.Address{Addr: name, TransportType: shmsc.Name}
			if single {
				addr = shmsc.WithSingleStream(addr)
			}
			r := manual.NewBuilderWithScheme("shmsczerolen")
			r.InitialState(resolver.State{Addresses: []resolver.Address{addr}})
			conn, err := grpc.NewClient("shmsczerolen:///"+name,
				grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithResolvers(r))
			if err != nil {
				t.Fatalf("grpc.NewClient: %v", err)
			}
			defer conn.Close()
			c := testgrpc.NewTestServiceClient(conn)
			runZeroLengthCases(t, c)
		})
	}
}

func runZeroLengthCases(t *testing.T, c testgrpc.TestServiceClient) {
	const deadline = 10 * time.Second
	run := func(name string, f func(ctx context.Context) error) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			defer cancel()
			start := time.Now()
			if err := f(ctx); err != nil {
				t.Fatalf("after %v: %v", time.Since(start), err)
			}
			if el := time.Since(start); el > deadline/4 {
				t.Errorf("took %v; want well under the %v deadline", el, deadline)
			}
		})
	}

	run("unary/Empty", func(ctx context.Context) error {
		_, err := c.EmptyCall(ctx, &testpb.Empty{})
		return err
	})
	run("unary/empty-request-empty-response", func(ctx context.Context) error {
		resp, err := c.UnaryCall(ctx, &testpb.SimpleRequest{})
		if err == nil && proto.Size(resp) != 0 {
			return fmt.Errorf("response %d bytes, want 0", proto.Size(resp))
		}
		return err
	})
	run("unary/empty-request", func(ctx context.Context) error {
		resp, err := c.UnaryCall(ctx, &testpb.SimpleRequest{ResponseSize: 100})
		if err == nil && len(resp.GetPayload().GetBody()) != 100 {
			return fmt.Errorf("response body %d bytes, want 100", len(resp.GetPayload().GetBody()))
		}
		return err
	})
	run("unary/empty-response", func(ctx context.Context) error {
		resp, err := c.UnaryCall(ctx, &testpb.SimpleRequest{Payload: &testpb.Payload{Body: make([]byte, 100)}})
		if err == nil && proto.Size(resp) != 0 {
			return fmt.Errorf("response %d bytes, want 0", proto.Size(resp))
		}
		return err
	})
	run("bidi/interleaved-empty", func(ctx context.Context) error {
		stream, err := c.FullDuplexCall(ctx)
		if err != nil {
			return err
		}
		const n = 20
		for i := 0; i < n; i++ {
			req := &testpb.StreamingOutputCallRequest{}
			want := 0
			if i%2 == 1 {
				want = 10 + i
				req.Payload = &testpb.Payload{Body: make([]byte, want)}
			}
			if err := stream.Send(req); err != nil {
				return fmt.Errorf("Send %d: %v", i, err)
			}
			resp, err := stream.Recv()
			if err != nil {
				return fmt.Errorf("Recv %d: %v", i, err)
			}
			if got := len(resp.GetPayload().GetBody()); got != want {
				return fmt.Errorf("Recv %d: body %d bytes, want %d", i, got, want)
			}
		}
		if err := stream.CloseSend(); err != nil {
			return err
		}
		if _, err := stream.Recv(); err != io.EOF {
			return fmt.Errorf("final Recv: %v, want io.EOF", err)
		}
		return nil
	})
	run("bidi/only-empty-pipelined", func(ctx context.Context) error {
		stream, err := c.FullDuplexCall(ctx)
		if err != nil {
			return err
		}
		const n = 50
		for i := 0; i < n; i++ {
			if err := stream.Send(&testpb.StreamingOutputCallRequest{}); err != nil {
				return fmt.Errorf("Send %d: %v", i, err)
			}
		}
		if err := stream.CloseSend(); err != nil {
			return err
		}
		for i := 0; i < n; i++ {
			resp, err := stream.Recv()
			if err != nil {
				return fmt.Errorf("Recv %d: %v", i, err)
			}
			if proto.Size(resp) != 0 {
				return fmt.Errorf("Recv %d: %d bytes, want 0", i, proto.Size(resp))
			}
		}
		if _, err := stream.Recv(); err != io.EOF {
			return fmt.Errorf("final Recv: %v, want io.EOF", err)
		}
		return nil
	})
	run("server-streaming/only-empty", func(ctx context.Context) error {
		const n = 20
		req := &testpb.StreamingOutputCallRequest{}
		for i := 0; i < n; i++ {
			req.ResponseParameters = append(req.ResponseParameters, &testpb.ResponseParameters{Size: 0})
		}
		stream, err := c.StreamingOutputCall(ctx, req)
		if err != nil {
			return err
		}
		for i := 0; i < n; i++ {
			resp, err := stream.Recv()
			if err != nil {
				return fmt.Errorf("Recv %d: %v", i, err)
			}
			if proto.Size(resp) != 0 {
				return fmt.Errorf("Recv %d: %d bytes, want 0", i, proto.Size(resp))
			}
		}
		if _, err := stream.Recv(); err != io.EOF {
			return fmt.Errorf("final Recv: %v, want io.EOF", err)
		}
		return nil
	})
	run("client-streaming/only-empty", func(ctx context.Context) error {
		stream, err := c.StreamingInputCall(ctx)
		if err != nil {
			return err
		}
		const n = 20
		for i := 0; i < n; i++ {
			if err := stream.Send(&testpb.StreamingInputCallRequest{}); err != nil {
				return fmt.Errorf("Send %d: %v", i, err)
			}
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			return err
		}
		if got := resp.GetAggregatedPayloadSize(); got != n {
			return fmt.Errorf("server counted %d requests, want %d", got, n)
		}
		return nil
	})
}
