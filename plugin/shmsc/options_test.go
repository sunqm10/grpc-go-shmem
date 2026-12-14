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
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

// connSegmentSize returns the size of the data segment file backing the first
// accepted connection of listener name. The segment holds both rings, so its
// size is the observable proof of the ring capacity actually in effect.
func connSegmentSize(t *testing.T, name string) int64 {
	t.Helper()
	for _, dir := range []string{"/dev/shm", os.TempDir()} {
		if fi, err := os.Stat(filepath.Join(dir, "grpc_shm_"+name+"_conn_1")); err == nil {
			return fi.Size()
		}
	}
	t.Fatalf("no data segment file found for listener %q", name)
	return 0
}

func unaryOnce(t *testing.T, conn *grpc.ClientConn, size int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := testpb.NewBenchmarkServiceClient(conn).UnaryCall(ctx, &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: int32(size),
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, size),
	})
	if err != nil {
		t.Fatalf("UnaryCall(size=%d): %v", size, err)
	}
	if got := len(resp.GetPayload().GetBody()); got != size {
		t.Fatalf("UnaryCall(size=%d): response %d bytes", size, got)
	}
}

// TestListenWithOptionsRingSize verifies that RingSize changes the ring
// capacity of accepted connections, and that messages larger than the ring
// still go through.
func TestListenWithOptionsRingSize(t *testing.T) {
	const ring = 1 << 20
	name := fmt.Sprintf("shmsc_ring_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: ring})
	if err != nil {
		t.Fatalf("ListenWithOptions: %v", err)
	}
	defer lis.Close()
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis})
	defer stop()

	conn, err := grpc.NewClient(shmsc.Name+":///"+name,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	unaryOnce(t, conn, 1024)
	// Larger than the ring: carried in chunks.
	unaryOnce(t, conn, 3*ring)

	got := connSegmentSize(t, name)
	// Two rings plus headers; the default (64 MiB rings) would be ~128 MiB.
	if got < 2*ring || got > 2*ring+64*1024 {
		t.Fatalf("data segment is %d bytes, want about 2 x %d", got, ring)
	}
}

// TestListenWithOptionsRejectsInvalidRingSize covers the documented
// constraints: a power of two of at least 4096.
func TestListenWithOptionsRejectsInvalidRingSize(t *testing.T) {
	for _, ring := range []uint64{1000, 4095, 3 << 20} {
		name := fmt.Sprintf("shmsc_badring_%d_%d", ring, time.Now().UnixNano())
		if lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: ring}); err == nil {
			lis.Close()
			t.Errorf("ListenWithOptions(RingSize=%d) succeeded, want error", ring)
		}
	}
}

// TestWithSingleStream runs calls over a connection opened in single-stream
// mode through the public address attribute.
func TestWithSingleStream(t *testing.T) {
	name := fmt.Sprintf("shmsc_single_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: 1 << 20})
	if err != nil {
		t.Fatalf("ListenWithOptions: %v", err)
	}
	defer lis.Close()
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis})
	defer stop()

	r := manual.NewBuilderWithScheme("shmscsingle")
	r.InitialState(resolver.State{Addresses: []resolver.Address{
		shmsc.WithSingleStream(resolver.Address{Addr: name, TransportType: shmsc.Name}),
	}})
	conn, err := grpc.NewClient("shmscsingle:///"+name,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithResolvers(r))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()
	for _, sz := range []int{0, 1, 16384, 1 << 20} {
		unaryOnce(t, conn, sz)
	}
}
