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
	"sync"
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

// TestConcurrentDialsAfterFirstConnection reproduces a reported hang: one
// ClientConn connects, makes three 1 KiB unary calls and is closed; then two
// new ClientConns connect at the same instant. Both must become READY and
// serve a call. Before the control ring views were built under the exchange
// lock, the second dialer could re-read the first one's ACCEPT and both
// mapped the same data segment (one call then hung or failed). The rounds
// widen the window for the race.
func TestConcurrentDialsAfterFirstConnection(t *testing.T) {
	for _, single := range []bool{true, false} {
		t.Run(fmt.Sprintf("singleStream=%v", single), func(t *testing.T) {
			for round := 0; round < 5; round++ {
				concurrentDialsAfterFirstConnection(t, single, round)
				if t.Failed() {
					return
				}
			}
		})
	}
}

func concurrentDialsAfterFirstConnection(t *testing.T, single bool, round int) {
	name := fmt.Sprintf("shmsc_cdial_%v_%d", single, time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{})
	if err != nil {
		t.Fatalf("shmsc.ListenWithOptions: %v", err)
	}
	defer lis.Close()
	stopSrv := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis})
	defer stopSrv()

	newClient := func(i int) *grpc.ClientConn {
		addr := resolver.Address{Addr: name, TransportType: shmsc.Name}
		if single {
			addr = shmsc.WithSingleStream(addr)
		}
		r := manual.NewBuilderWithScheme(fmt.Sprintf("shmsccdial%v%d%d", single, round, i))
		r.InitialState(resolver.State{Addresses: []resolver.Address{addr}})
		cc, err := grpc.NewClient(r.Scheme()+":///"+name,
			grpc.WithResolvers(r),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		return cc
	}
	req := &testpb.SimpleRequest{ResponseSize: 1024, Payload: benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, 1024)}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	first := newClient(0)
	for i := 0; i < 3; i++ {
		if _, err := testpb.NewBenchmarkServiceClient(first).UnaryCall(ctx, req); err != nil {
			t.Fatalf("first client, call %d: %v", i, err)
		}
	}
	first.Close()

	ccs := []*grpc.ClientConn{newClient(1), newClient(2)}
	defer func() {
		for _, cc := range ccs {
			cc.Close()
		}
	}()
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i, cc := range ccs {
		wg.Add(1)
		go func(i int, cc *grpc.ClientConn) {
			defer wg.Done()
			<-release
			if err := waitReady(ctx, cc); err != nil {
				t.Errorf("round %d, concurrent client %d: not READY: %v", round, i, err)
				return
			}
			if _, err := testpb.NewBenchmarkServiceClient(cc).UnaryCall(ctx, req); err != nil {
				t.Errorf("round %d, concurrent client %d: call: %v", round, i, err)
			}
		}(i, cc)
	}
	close(release)
	wg.Wait()
}
