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
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/experimental/shm"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

// TestServerWindowOptionsDoNotBreakSHM configures 64 KiB stream and
// connection windows on the server only and sends requests and responses
// larger than that. SHM/H2-1 has no SETTINGS, so the client cannot learn a
// server-chosen window; the server must keep the profile window. Before the
// fix the server applied the option unilaterally and a 256 KiB request
// failed its receive-window check (the call ended Canceled at once).
func TestServerWindowOptionsDoNotBreakSHM(t *testing.T) {
	const w = 64 << 10
	name := fmt.Sprintf("test_srvwin_%d", time.Now().UnixNano())
	lis, err := shm.NewListener(name, nil)
	if err != nil {
		t.Fatalf("shm.NewListener: %v", err)
	}
	defer lis.Close()
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis},
		grpc.InitialWindowSize(w), grpc.InitialConnWindowSize(w))
	defer stop()

	conn, err := grpc.NewClient("shm://"+name, shm.WithTransport(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()
	client := testpb.NewBenchmarkServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start := time.Now()
	for _, size := range []int{256 << 10, 1 << 20, 3 << 20} {
		resp, err := client.UnaryCall(ctx, &testpb.SimpleRequest{
			ResponseType: testpb.PayloadType_COMPRESSABLE,
			ResponseSize: int32(size),
			Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, size),
		})
		if err != nil {
			t.Fatalf("UnaryCall(%d): %v", size, err)
		}
		if got := len(resp.GetPayload().GetBody()); got != size {
			t.Fatalf("UnaryCall(%d): response %d bytes", size, got)
		}
	}
	if el := time.Since(start); el > 5*time.Second {
		t.Errorf("calls took %v; want well under the 20s deadline", el)
	}
}
