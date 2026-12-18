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
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
)

// slowServer holds every UnaryCall briefly and records the highest number
// of calls in its handler at once.
type slowServer struct {
	testgrpc.UnimplementedTestServiceServer
	active, peak atomic.Int32
}

func (s *slowServer) UnaryCall(context.Context, *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
	n := s.active.Add(1)
	for {
		p := s.peak.Load()
		if n <= p || s.peak.CompareAndSwap(p, n) {
			break
		}
	}
	time.Sleep(50 * time.Millisecond)
	s.active.Add(-1)
	return &testpb.SimpleResponse{}, nil
}

// TestListenOptionsMaxStreams: a listener that declares a per-connection
// stream limit makes the client queue the calls above it (no refused
// streams, every call succeeds) and the server never runs more than the
// limit at once on the connection.
func TestListenOptionsMaxStreams(t *testing.T) {
	const limit, callers = 4, 16
	name := fmt.Sprintf("shmsc_maxstreams_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: 1 << 20, MaxStreams: limit})
	if err != nil {
		t.Fatalf("ListenWithOptions: %v", err)
	}
	srv := &slowServer{}
	s := grpc.NewServer()
	testgrpc.RegisterTestServiceServer(s, srv)
	go s.Serve(lis)
	conn, err := grpc.NewClient(shmsc.Name+":///"+name, grpc.WithTransportCredentials(insecure.NewCredentials()))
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
	c := testgrpc.NewTestServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.UnaryCall(ctx, &testpb.SimpleRequest{}); err != nil {
		t.Fatalf("warm-up: %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				if _, err := c.UnaryCall(ctx, &testpb.SimpleRequest{}); err != nil {
					t.Errorf("UnaryCall: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if p := srv.peak.Load(); p > limit {
		t.Errorf("server ran %d calls at once on one connection, limit %d", p, limit)
	} else if p < limit {
		t.Errorf("server ran at most %d calls at once with %d callers; the limit %d was never reached", p, callers, limit)
	}
}
