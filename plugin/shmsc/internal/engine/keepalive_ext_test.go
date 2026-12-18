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

package engine_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/keepalive"
	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/plugin/shmsc/internal/engine"
)

// TestIdleClientSurvivesServerKeepalive: a server with keepalive Time=1s and
// Timeout=1s PINGs an idle client every second and closes the connection if
// nothing is read within the timeout. gRFC G3: keepalive follows the
// language's existing configuration and is the only liveness mechanism, so
// the client must answer the stream-0 PING. It used to drop every stream-0
// PING (they were dispatched as if to a stream and found none), so the
// server closed idle, healthy connections after Time+Timeout.
func TestIdleClientSurvivesServerKeepalive(t *testing.T) {
	prof := int64(engine.ShmInitialWindowSize())
	l := newFCLedger(prof, prof)
	fc := newFrameCounter(t, l)

	name := fmt.Sprintf("shmsc_keepalive_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: 1 << 20})
	if err != nil {
		t.Fatalf("ListenWithOptions: %v", err)
	}
	inner, ok := lis.(*shmsc.Listener).Listener.(*engine.ShmListener)
	if !ok {
		lis.Close()
		t.Fatalf("listener is %T, want *engine.ShmListener inside *shmsc.Listener", lis.(*shmsc.Listener).Listener)
	}
	inner.SetKeepaliveParams(keepalive.ServerParameters{Time: time.Second, Timeout: time.Second}, keepalive.EnforcementPolicy{})
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis})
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
		checkNoSegmentFiles(t, name)
	})
	c := testpb.NewBenchmarkServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := fcUnary(ctx, c, 1<<10); err != nil {
		t.Fatal(err)
	}
	if s := conn.GetState(); s != connectivity.Ready {
		t.Fatalf("state %v after the first call, want READY", s)
	}

	// Stay idle for several keepalive periods; the connection must not move.
	idle, idleCancel := context.WithTimeout(ctx, 5*time.Second)
	changed := conn.WaitForStateChange(idle, connectivity.Ready)
	idleCancel()
	if changed {
		t.Fatalf("connection left READY (now %v) while idle under server keepalive Time=1s Timeout=1s", conn.GetState())
	}
	if err := fcUnary(ctx, c, 1<<10); err != nil {
		t.Fatalf("call after the idle period: %v", err)
	}
	if n := fc.get("server", engine.H2FramePING, false); n < 2 {
		t.Errorf("server sent %d keepalive PINGs in 5 s of idleness, want at least 2", n)
	}
	if n := fc.get("client", engine.H2FramePING, true); n < 2 {
		t.Errorf("client answered %d PINGs, want at least 2", n)
	}
	t.Logf("server PINGs %d, client PING ACKs %d", fc.get("server", engine.H2FramePING, false), fc.get("client", engine.H2FramePING, true))
	l.check(t)
}
