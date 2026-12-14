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

// Regression coverage for a TRAILERS-overtaking-DATA bug in the
// shared-memory transport, found while collecting gRFC G3 benchmark data.
//
// Symptom: under concurrent unary load the client saw
//
//	rpc error: code = Internal desc = cardinality violation:
//	received no response message from non-server-streaming RPC
//
// Cause: the server emitted TRAILERS while the response DATA was still
// sitting in the frame writer's channel. The trailer-sentinel guards
// consulted only w.deferred / w.deferredProto, which describe entries the
// writer goroutine has already dequeued; an async proto entry still in
// w.ch was invisible to them. emitTrailerEntry then swapped the stream to
// streamDone, so processProtoEntry discarded the DATA when it finally ran.
// Fixed by also consulting Stream.protoInFlight, which covers the entry
// from enqueue until it actually lands on the ring.
//
// Trigger required BOTH shipped defaults together — the 32 MiB stream
// window and the RFC-max DATA frame — plus concurrency >= 8 and a payload
// >= 16 KiB. Reducing either knob masks it, which is why the existing
// fair-profile benchmarks never saw it; and the pre-existing concurrent
// benchmarks exercise streaming ping-pong rather than concurrent unary,
// so the shape was not covered at all.
//
// These tests are probabilistic: before the fix the default case
// reproduced in roughly 2 runs out of 3. They are kept short enough to run
// in the normal suite; set GRPC_SHM_REPRO=1 for the longer diagnostic
// matrix that isolates which knob is responsible.

package shmsccmp

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/experimental/shm"
	"google.golang.org/grpc/internal/transport"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

const (
	// The shape that triggers the bug: payload above the 16 KiB
	// single-frame boundary, several concurrent in-flight unary RPCs.
	bugPayload     = 64 << 10
	bugConcurrency = 16
	bugDuration    = 4 * time.Second
)

// driveConcurrentUnary issues unary RPCs from n goroutines for d, returning
// the operation count and the first error observed.
func driveConcurrentUnary(t *testing.T, client testgrpc.BenchmarkServiceClient, payload, concurrency int, d time.Duration) (int, error) {
	t.Helper()
	req := &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: int32(payload),
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, payload),
	}
	ctx, cancel := context.WithTimeout(context.Background(), d+60*time.Second)
	defer cancel()
	if _, err := client.UnaryCall(ctx, req); err != nil {
		return 0, fmt.Errorf("warm-up: %w", err)
	}

	var (
		mu       sync.Mutex
		firstErr error
		ops      int
		wg       sync.WaitGroup
	)
	deadline := time.Now().Add(d)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := 0
			for time.Now().Before(deadline) {
				if _, err := client.UnaryCall(ctx, req); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					break
				}
				local++
			}
			mu.Lock()
			ops += local
			mu.Unlock()
		}()
	}
	wg.Wait()
	return ops, firstErr
}

// newMonoClient brings up a mono-SHM server and client at the transport's
// shipped defaults.
func newMonoClient(t *testing.T, extraSrv ...grpc.ServerOption) testgrpc.BenchmarkServiceClient {
	t.Helper()
	name := fmt.Sprintf("cuv_mono_%d", time.Now().UnixNano())
	lis, err := shm.NewListener(name, nil)
	if err != nil {
		t.Fatalf("shm.NewListener: %v", err)
	}
	t.Cleanup(func() { removeSegment(name) })
	t.Cleanup(func() { lis.Close() })

	srvOpts := append([]grpc.ServerOption{grpc.MaxRecvMsgSize(benchMaxMsg), grpc.MaxSendMsgSize(benchMaxMsg)}, extraSrv...)
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis}, srvOpts...)
	t.Cleanup(stop)

	conn, err := grpc.NewClient("shm://"+name,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(benchMaxMsg),
			grpc.MaxCallSendMsgSize(benchMaxMsg)),
		shm.WithTransport())
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return testgrpc.NewBenchmarkServiceClient(conn)
}

// newPluginClient brings up a plugin-SHM server and client at the plugin's
// own defaults.
func newPluginClient(t *testing.T, extraSrv ...grpc.ServerOption) testgrpc.BenchmarkServiceClient {
	t.Helper()
	name := fmt.Sprintf("cuv_plug_%d", time.Now().UnixNano())
	lis, err := shmsc.Listen(name)
	if err != nil {
		t.Fatalf("shmsc.Listen: %v", err)
	}
	t.Cleanup(func() { removeSegment(name) })
	t.Cleanup(func() { lis.Close() })

	srvOpts := append([]grpc.ServerOption{grpc.MaxRecvMsgSize(benchMaxMsg), grpc.MaxSendMsgSize(benchMaxMsg)}, extraSrv...)
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis}, srvOpts...)
	t.Cleanup(stop)

	r := manual.NewBuilderWithScheme("cuv")
	r.InitialState(resolver.State{
		Addresses: []resolver.Address{{Addr: name, TransportType: shmsc.Name}},
	})
	conn, err := grpc.NewClient("cuv:///"+name,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(benchMaxMsg),
			grpc.MaxCallSendMsgSize(benchMaxMsg)),
		grpc.WithResolvers(r))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return testgrpc.NewBenchmarkServiceClient(conn)
}

// TestConcurrentUnaryMonoNoCardinalityViolation exercises the in-tree
// transport at its shipped defaults.
func TestConcurrentUnaryMonoNoCardinalityViolation(t *testing.T) {
	ops, err := driveConcurrentUnary(t, newMonoClient(t), bugPayload, bugConcurrency, bugDuration)
	if err != nil {
		t.Fatalf("concurrent unary failed after %d ops: %v", ops, err)
	}
	t.Logf("%d ops completed with no error", ops)
}

// TestConcurrentUnaryPluginNoCardinalityViolation exercises the
// self-contained plugin transport, which carries its own copy of the frame
// writer and so needed the same fix.
func TestConcurrentUnaryPluginNoCardinalityViolation(t *testing.T) {
	ops, err := driveConcurrentUnary(t, newPluginClient(t), bugPayload, bugConcurrency, bugDuration)
	if err != nil {
		t.Fatalf("concurrent unary failed after %d ops: %v", ops, err)
	}
	t.Logf("%d ops completed with no error", ops)
}

// TestConcurrentUnaryFlowControlMatrix is the diagnostic that isolated the
// trigger: only the combination of a large window and a large max frame
// reproduced. Kept behind an env var because it runs for a couple of
// minutes.
func TestConcurrentUnaryFlowControlMatrix(t *testing.T) {
	if os.Getenv("GRPC_SHM_REPRO") == "" {
		t.Skip("set GRPC_SHM_REPRO=1 to run the full flow-control matrix")
	}
	const attempts = 3

	cases := []struct {
		name   string
		window int // 0 = shipped default (32 MiB)
		frame  int // 0 = shipped default (RFC max)
	}{
		{"window32M_frameRFCmax", 0, 0},
		{"window65535_frameRFCmax", 65535, 0},
		{"window32M_frame16384", 0, 16384},
		{"window65535_frame16384", 65535, 16384},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for attempt := 1; attempt <= attempts; attempt++ {
				transport.ResetShmFlowControlForBench()
				if c.window != 0 {
					transport.ConfigureShmFlowControlForBench(c.window)
				}
				if c.frame != 0 {
					transport.ConfigureShmMaxFrameSizeForBench(c.frame)
				}
				ops, err := driveConcurrentUnary(t, newMonoClient(t), bugPayload, 64, 6*time.Second)
				transport.ResetShmFlowControlForBench()
				if err != nil {
					t.Fatalf("attempt %d failed after %d ops: %v", attempt, ops, err)
				}
			}
		})
	}
}
