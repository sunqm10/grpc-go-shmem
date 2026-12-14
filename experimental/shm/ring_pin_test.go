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

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/experimental/shm"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

// sendThenReadServer's FullDuplexCall sends every response before it reads
// any request.
type sendThenReadServer struct {
	testgrpc.UnimplementedTestServiceServer
	msgs, size int
}

func (s *sendThenReadServer) FullDuplexCall(stream testgrpc.TestService_FullDuplexCallServer) error {
	resp := &testpb.StreamingOutputCallResponse{Payload: &testpb.Payload{Body: make([]byte, s.size)}}
	for i := 0; i < s.msgs; i++ {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	for n := 0; ; n++ {
		if _, err := stream.Recv(); err == io.EOF {
			if n != s.msgs {
				return fmt.Errorf("server received %d requests, want %d", n, s.msgs)
			}
			return nil
		} else if err != nil {
			return err
		}
	}
}

// TestSendAllThenReadWithinWindow has both peers of one bidi stream send
// 12 x 1 MiB before reading anything. That is 12 MiB per direction: inside
// the 32 MiB SHM/H2-1 stream window, so HTTP/2 flow control admits all of
// it and the call must complete, but more than an 8 MiB ring holds.
//
// The receiver hands single-frame messages to the stream as zero-copy views
// of the ring, and a view not yet read by the application holds the ring's
// read index back. With both applications still sending, each side's unread
// views filled the other side's ring, both frame writers blocked waiting for
// ring space, and the call deadlocked. gRFC G3 requires the receiver to copy
// borrowed bytes out when holding them would stop an admitted message from
// progressing.
func TestSendAllThenReadWithinWindow(t *testing.T) {
	const msgs, size = 12, 1 << 20
	name := fmt.Sprintf("test_pin_%d", time.Now().UnixNano())
	lis, err := shm.NewListener(name, &shm.ListenerConfig{SegmentSize: 16 << 20, RingSize: 8 << 20})
	if err != nil {
		t.Fatalf("shm.NewListener: %v", err)
	}
	defer lis.Close()
	srv := grpc.NewServer()
	testgrpc.RegisterTestServiceServer(srv, &sendThenReadServer{msgs: msgs, size: size})
	go srv.Serve(lis)
	defer srv.Stop()

	conn, err := grpc.NewClient("shm://"+name, shm.WithTransport(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start := time.Now()
	stream, err := testgrpc.NewTestServiceClient(conn).FullDuplexCall(ctx)
	if err != nil {
		t.Fatalf("FullDuplexCall: %v", err)
	}
	req := &testpb.StreamingOutputCallRequest{Payload: &testpb.Payload{Body: make([]byte, size)}}
	for i := 0; i < msgs; i++ {
		if err := stream.Send(req); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	for i := 0; i < msgs; i++ {
		resp, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv %d after %v: %v", i, time.Since(start), err)
		}
		if got := len(resp.GetPayload().GetBody()); got != size {
			t.Fatalf("Recv %d: %d bytes, want %d", i, got, size)
		}
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("final Recv: %v, want io.EOF", err)
	}
	if el := time.Since(start); el > 5*time.Second {
		t.Errorf("call took %v; want well under its 20s deadline", el)
	}
}
