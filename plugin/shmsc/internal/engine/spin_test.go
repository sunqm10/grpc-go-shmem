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

package engine

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	client "google.golang.org/grpc/experimental/transport/client"
	server "google.golang.org/grpc/experimental/transport/server"
	"google.golang.org/grpc/mem"
)

// spinPair connects a client and a server transport over a fresh segment.
// The server's handler holds every stream open without reading until the
// test ends.
func spinPair(t *testing.T) (*shmClientTransport, *shmServerTransport) {
	t.Helper()
	name := fmt.Sprintf("spin_%d", time.Now().UnixNano())
	t.Cleanup(func() { RemoveSegment(name) })
	srvSeg, err := CreateSegment(name, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("CreateSegment: %v", err)
	}
	t.Cleanup(func() { srvSeg.Close() })
	srvSeg.H.SetServerReady(true)
	cliSeg, err := OpenSegment(name)
	if err != nil {
		t.Fatalf("OpenSegment: %v", err)
	}
	t.Cleanup(func() { cliSeg.Close() })
	cliSeg.H.SetClientReady(true)
	srv, err := newShmServerTransport(srvSeg, &ShmAddr{Name: name}, &ShmAddr{Name: name})
	if err != nil {
		t.Fatalf("server transport: %v", err)
	}
	t.Cleanup(func() { srv.Close(nil) })
	cli, err := newShmClientTransport(cliSeg, &ShmAddr{Name: name}, &ShmAddr{Name: name})
	if err != nil {
		t.Fatalf("client transport: %v", err)
	}
	t.Cleanup(func() { cli.Close(nil) })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go srv.HandleStreams(ctx, func(server.ServerStream) { <-ctx.Done() })
	return cli, srv
}

// checkCPUMeter makes sure processCPU registers a busy goroutine, so a
// near-zero reading below means "idle", not "meter broken".
func checkCPUMeter(t *testing.T) {
	t.Helper()
	c0 := processCPU()
	for end := time.Now().Add(200 * time.Millisecond); time.Now().Before(end); {
	}
	if got := processCPU() - c0; got < 100*time.Millisecond {
		t.Fatalf("processCPU registered %v for a 200ms busy loop; meter not usable", got)
	}
}

// measureQuiet samples the writers' pass counters and process CPU over d.
func measureQuiet(d time.Duration, writers ...*shmFrameWriter) (passes []uint64, cpu time.Duration) {
	before := make([]uint64, len(writers))
	for i, w := range writers {
		before[i] = w.loopIters.Load()
	}
	c0 := processCPU()
	time.Sleep(d)
	cpu = processCPU() - c0
	for i, w := range writers {
		passes = append(passes, w.loopIters.Load()-before[i])
	}
	return passes, cpu
}

// TestSpinIsOffByDefault checks that, without ConfigureShmSpinIterations,
// no ring spins before blocking and an idle connection with an open stream
// costs no CPU: neither frame writer wakes and the process stays idle.
func TestSpinIsOffByDefault(t *testing.T) {
	if d, lo, hi := loadShmSpinDefault(), loadShmSpinMin(), loadShmSpinMax(); d != 0 || lo != 0 || hi != 0 {
		t.Fatalf("spin cutoffs default/min/max = %d/%d/%d, want 0/0/0", d, lo, hi)
	}
	cli, srv := spinPair(t)
	for _, r := range []*ShmRing{cli.clientToServer, cli.serverToClient, srv.clientToServer, srv.serverToClient} {
		if d, s := atomic.LoadUint32(&r.dataSpinCutoff), atomic.LoadUint32(&r.spaceSpinCutoff); d != 0 || s != 0 {
			t.Errorf("ring spin cutoffs data/space = %d/%d, want 0/0", d, s)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := cli.NewStream(ctx, &client.CallHdr{Method: "/test/Idle"}); err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	time.Sleep(100 * time.Millisecond) // let HEADERS and any credit settle

	checkCPUMeter(t)
	const window = 2 * time.Second
	passes, cpu := measureQuiet(window, cli.frameWriter, srv.frameWriter)
	t.Logf("idle connection over %v: client writer %d passes, server writer %d passes, process CPU %v",
		window, passes[0], passes[1], cpu)
	if passes[0] > 2 || passes[1] > 2 {
		t.Errorf("frame writers woke %v times on an idle connection; want them blocked", passes)
	}
	if cpu > window/20 {
		t.Errorf("idle connection used %v of CPU in %v; want ~0", cpu, window)
	}
}

// TestParkedFrameDoesNotSpinWriter parks a whole message in the frame
// writer's deferred map (no stream or connection credit, receiver not
// reading) and checks that the writer blocks instead of re-polling the
// parked message: .NET's writer looped ~1.05 M times/s in this state. The
// message must still go out as soon as credit arrives.
func TestParkedFrameDoesNotSpinWriter(t *testing.T) {
	cli, _ := spinPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cs, err := cli.NewStream(ctx, &client.CallHdr{Method: "/test/Parked"})
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	s := cs.(*shmClientStream)
	cli.connSendQuota.Store(0)
	s.sendQuota.Store(0)

	const size = 64 << 10
	hdr := make([]byte, 5)
	binary.BigEndian.PutUint32(hdr[1:], size)
	writeErr := make(chan error, 1)
	go func() {
		writeErr <- s.Write(hdr, mem.BufferSlice{mem.Copy(make([]byte, size), mem.DefaultBufferPool())}, client.WriteOptions{Last: true})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cli.frameWriter.inlineMu.Lock()
		parked := len(cli.frameWriter.deferred)
		cli.frameWriter.inlineMu.Unlock()
		if parked == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("message never parked in the writer's deferred map")
		}
		time.Sleep(5 * time.Millisecond)
	}

	checkCPUMeter(t)
	const window = 2 * time.Second
	passes, cpu := measureQuiet(window, cli.frameWriter)
	t.Logf("one parked frame over %v: client writer %d passes (%.1f/s), process CPU %v",
		window, passes[0], float64(passes[0])/window.Seconds(), cpu)
	if passes[0] > 2 {
		t.Errorf("writer made %d passes over %v with one parked frame; want it blocked", passes[0], window)
	}
	if cpu > window/20 {
		t.Errorf("parked frame cost %v of CPU in %v; want ~0", cpu, window)
	}
	select {
	case err := <-writeErr:
		t.Fatalf("write returned while parked: %v", err)
	default:
	}

	// Credit arrives: the writer must wake and send the parked message.
	p0 := cli.frameWriter.loopIters.Load()
	cli.addSendQuota(0, size+5)
	cli.addSendQuota(s.id, size+5)
	select {
	case err := <-writeErr:
		if err != nil {
			t.Fatalf("write after credit: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("parked write did not complete after WINDOW_UPDATE credit")
	}
	if cli.frameWriter.loopIters.Load() == p0 {
		t.Error("writer pass counter did not move when credit woke the writer; counter not wired")
	}
}
