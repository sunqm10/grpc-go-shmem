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

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/connectivity"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

// cellConfig fully describes one repetition of one transport of one cell.
type cellConfig struct {
	Transport   string
	Impl        string
	Arm         string
	Model       string
	Workload    string // "unary" | "streaming"
	Payload     int
	Concurrency int
	WarmupS     float64
	DurationS   float64
	Name        string // rendezvous name
	Preset      string
}

type serverProc struct {
	cmd      *exec.Cmd
	in       io.WriteCloser
	out      *bufio.Scanner
	addr     string
	settings json.RawMessage
}

func startServer(ctx context.Context, c cellConfig) (*serverProc, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, exe,
		"-role=server", "-transport="+c.Transport, "-impl="+c.Impl, "-arm="+c.Arm,
		"-model="+c.Model, "-workload="+c.Workload,
		fmt.Sprintf("-concurrency=%d", c.Concurrency), "-name="+c.Name, "-shm-profile="+c.Preset)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	sp := &serverProc{cmd: cmd, in: stdin, out: bufio.NewScanner(stdout)}
	sp.out.Buffer(make([]byte, 0, 1<<16), 1<<20)
	ready := make(chan error, 1)
	go func() {
		for sp.out.Scan() {
			line := strings.TrimSpace(sp.out.Text())
			if rest, ok := strings.CutPrefix(line, "READY "); ok {
				addr, js, _ := strings.Cut(rest, " {")
				sp.addr, sp.settings = addr, json.RawMessage("{"+js)
				ready <- nil
				return
			}
		}
		ready <- fmt.Errorf("server exited before READY")
	}()
	select {
	case err := <-ready:
		if err != nil {
			cmd.Process.Kill()
			cmd.Wait()
			return nil, err
		}
		return sp, nil
	case <-time.After(60 * time.Second):
		cmd.Process.Kill()
		cmd.Wait()
		return nil, fmt.Errorf("timed out waiting for server READY")
	}
}

type serverStat struct {
	cpu        time.Duration
	rss        uint64
	wake, wait uint64
	threads    int // peak since READY; -1 where unsupported
	counters   runtimeCounters
}

// runtimeCounters mirrors shmsc.RuntimeCounters for decoding the server's
// STAT line and recording either process.
type runtimeCounters struct {
	MaxDataFrameReceivedClientToServer uint64
	MaxDataFrameReceivedServerToClient uint64
	WindowUpdatesSent                  uint64
	WindowGrownBytes                   uint64
	PreCreditBytes                     uint64
	PingsReceived                      uint64
	BDPPingsSent                       uint64
	BDPUpdatesApplied                  uint64
	RefusedStreamsSent                 uint64
	RefusedStreamsReceived             uint64
	DeclaredMaxStreamsSeen             uint32
}

func (sp *serverProc) stat() (serverStat, error) {
	if _, err := io.WriteString(sp.in, "STAT\n"); err != nil {
		return serverStat{}, err
	}
	for sp.out.Scan() {
		f := strings.Fields(sp.out.Text())
		if len(f) != 7 || f[0] != "STAT" {
			continue
		}
		cpu, _ := strconv.ParseFloat(f[1], 64)
		rss, _ := strconv.ParseUint(f[2], 10, 64)
		wake, _ := strconv.ParseUint(f[3], 10, 64)
		wait, _ := strconv.ParseUint(f[4], 10, 64)
		threads, _ := strconv.Atoi(f[5])
		st := serverStat{cpu: time.Duration(cpu * float64(time.Second)), rss: rss, wake: wake, wait: wait, threads: threads}
		if err := json.Unmarshal([]byte(f[6]), &st.counters); err != nil {
			return serverStat{}, fmt.Errorf("server STAT counters: %v", err)
		}
		return st, nil
	}
	return serverStat{}, fmt.Errorf("server closed before STAT reply")
}

func (sp *serverProc) shutdown() {
	io.WriteString(sp.in, "QUIT\n")
	sp.in.Close()
	done := make(chan struct{})
	go func() { sp.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		sp.cmd.Process.Kill()
		<-done
	}
}

func request(payload int) *testpb.SimpleRequest {
	return &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: int32(payload),
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, payload),
	}
}

// probe opens one extra connection with the cell's exact options, drives a
// few calls of the cell's payload over it, and closes it. It warms the
// server process before connect timing starts and, for UDS, reads the
// HTTP/2 parameters back from the wire.
func probe(ctx context.Context, c cellConfig, addr string) (map[string]any, error) {
	var tap *tapConn
	var extra []grpc.DialOption
	if c.Transport == transportUDS {
		extra = append(extra, grpc.WithContextDialer(tapDialer(addr, &tap)))
	}
	conn, err := dial(c, addr, extra...)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	client := testgrpc.NewBenchmarkServiceClient(conn)
	pctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	req := request(c.Payload)
	for i := 0; i < 3; i++ {
		if _, err := client.UnaryCall(pctx, req); err != nil {
			return nil, fmt.Errorf("probe call: %w", err)
		}
	}
	if c.Transport == transportUDS && tap != nil {
		return tap.h2Readback(c.Arm == armDefault), nil
	}
	return nil, nil
}

// shmHTTP2 builds the http2 block for SHM from both processes' own reports.
// Data in each direction is governed by the receiver's window and bounded
// by the sender's frame size. The configured values come from each
// process's settings; runtime evidence (largest DATA frame actually
// received, window growth, pre-credit, WINDOW_UPDATEs, BDP) is added by
// addSHMRuntime from the receiver of each direction.
func shmHTTP2(c cellConfig, client, server map[string]any) map[string]any {
	num := func(m map[string]any, k string) any {
		if v, ok := m[k]; ok {
			return v
		}
		return nil
	}
	var streams any = streamsOrNil(toInt(num(server, "DeclaredMaxStreams")))
	if singleStream(c.Transport, c.Model) {
		streams = 1
	}
	return map[string]any{
		"client_to_server": map[string]any{
			"stream_window":     num(server, "StreamWindow"),
			"connection_window": num(server, "ConnWindow"),
			"max_frame":         num(client, "MaxFrame"),
		},
		"server_to_client": map[string]any{
			"stream_window":     num(client, "StreamWindow"),
			"connection_window": num(client, "ConnWindow"),
			"max_frame":         num(server, "MaxFrame"),
		},
		"max_concurrent_streams_per_connection": streams,
		"hpack_dynamic_table":                   profileHPACKTable,
		"in_shm_h2_profile":                     num(client, "InSHMH2Profile"),
		"notes": "Configured SHM/H2-1 values as reported by each process's transport (shmsc.CurrentSettings); there is no " +
			"SETTINGS exchange, nothing is negotiated. max_frame is the sender's DATA frame cap. Runtime evidence per " +
			"direction, from that direction's receiver process (shmsc.CurrentRuntimeCounters, cumulative over probe, " +
			"warm-up and measurement): largest_data_frame_sent (the largest DATA frame received), window_grown_bytes, " +
			"precredit_bytes, window_updates_sent, bdp_pings_sent, bdp_updates_applied. " +
			"max_concurrent_streams_per_connection is the MaxStreams the client read from the data segment " +
			"(null = no limit declared; 1 in single-stream mode, which the CONNECT exchange sets).",
	}
}

// addSHMRuntime adds the receivers' runtime counters to an SHM http2 block:
// client-to-server data is received by the server, server-to-client data
// by the client.
func addSHMRuntime(h2 map[string]any, c cellConfig, client, server runtimeCounters) {
	dir := func(k string, recv runtimeCounters, largest uint64) {
		m, _ := h2[k].(map[string]any)
		if m == nil {
			return
		}
		m["largest_data_frame_sent"] = largest
		m["window_grown_bytes"] = recv.WindowGrownBytes
		m["precredit_bytes"] = recv.PreCreditBytes
		m["window_updates_sent"] = recv.WindowUpdatesSent
		m["bdp_pings_sent"] = recv.BDPPingsSent
		m["bdp_updates_applied"] = recv.BDPUpdatesApplied
	}
	dir("client_to_server", server, server.MaxDataFrameReceivedClientToServer)
	dir("server_to_client", client, client.MaxDataFrameReceivedServerToClient)
	if !singleStream(c.Transport, c.Model) {
		h2["max_concurrent_streams_per_connection"] = declaredStreams(client.DeclaredMaxStreamsSeen)
	}
}

// declaredStreams maps a segment's MaxStreams (0 or 0xFFFFFFFF: none
// declared) to the record (null: no limit).
func declaredStreams(n uint32) any {
	if n == 0 || n == ^uint32(0) {
		return nil
	}
	return n
}

func toMap(v any) map[string]any {
	b, _ := json.Marshal(v)
	m := map[string]any{}
	json.Unmarshal(b, &m)
	return m
}

// nearestRank returns element ceil(q*n)-1 of sorted durations (the .NET
// harness's percentile pick).
func nearestRank(sorted []time.Duration, q float64) time.Duration {
	n := len(sorted)
	i := int(math.Ceil(q*float64(n))) - 1
	if i < 0 {
		i = 0
	}
	if i >= n {
		i = n - 1
	}
	return sorted[i]
}

// connectAll opens n ClientConns at once and records, outside the call
// latency, how long each took to complete its first call (an empty unary
// call, as the .NET harness measures it) and to reach READY.
func connectAll(ctx context.Context, c cellConfig, addr string, n int) ([]*grpc.ClientConn, connectStats, error) {
	conns := make([]*grpc.ClientConn, n)
	for i := range conns {
		cc, err := dial(c, addr)
		if err != nil {
			for _, x := range conns[:i] {
				x.Close()
			}
			return nil, connectStats{}, err
		}
		conns[i] = cc
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	durs := make([]time.Duration, n)
	ready := make([]time.Duration, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	empty := &testpb.SimpleRequest{}
	for i, cc := range conns {
		wg.Add(1)
		go func(i int, cc *grpc.ClientConn) {
			defer wg.Done()
			<-start
			t0 := nowTick()
			cc.Connect()
			for {
				s := cc.GetState()
				if s == connectivity.Ready {
					break
				}
				if s == connectivity.TransientFailure || s == connectivity.Shutdown {
					errs[i] = fmt.Errorf("connection %d: %v", i, s)
					return
				}
				if !cc.WaitForStateChange(cctx, s) {
					errs[i] = fmt.Errorf("connection %d: %v", i, cctx.Err())
					return
				}
			}
			ready[i] = time.Duration(tickToNs(nowTick() - t0))
			if _, err := testgrpc.NewBenchmarkServiceClient(cc).UnaryCall(cctx, empty); err != nil {
				errs[i] = fmt.Errorf("connection %d: first call: %v", i, err)
				return
			}
			durs[i] = time.Duration(tickToNs(nowTick() - t0))
		}(i, cc)
	}
	t0 := nowTick()
	close(start)
	wg.Wait()
	total := time.Duration(tickToNs(nowTick() - t0))
	readyTotal := time.Duration(0)
	for _, d := range ready {
		readyTotal = max(readyTotal, d)
	}
	for _, e := range errs {
		if e != nil {
			for _, cc := range conns {
				cc.Close()
			}
			return nil, connectStats{}, e
		}
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	sort.Slice(ready, func(i, j int) bool { return ready[i] < ready[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	return conns, connectStats{
		Mode: "concurrent", Connections: n, TotalMs: ms(total),
		P50Ms: ms(nearestRank(durs, 0.5)), P99Ms: ms(nearestRank(durs, 0.99)), MaxMs: ms(durs[n-1]),
		Measures:     connectMeasures,
		ReadyTotalMs: ms(readyTotal), ReadyP50Ms: ms(nearestRank(ready, 0.5)), ReadyP99Ms: ms(nearestRank(ready, 0.99)), ReadyMaxMs: ms(ready[n-1]),
	}, nil
}

// runCell is the `-role=cell` entry point: one repetition of one transport
// of one cell, client and server in separate processes.
func runCell(ctx context.Context, c cellConfig) (cellResult, error) {
	p, err := presetByName(c.Preset)
	if err != nil {
		return cellResult{}, err
	}
	if err := p.checkEnv(); err != nil {
		return cellResult{}, err
	}
	if err := p.checkApplied(); err != nil {
		return cellResult{}, err
	}
	if err := validateCell(c); err != nil {
		return cellResult{}, err
	}

	sp, err := startServer(ctx, c)
	if err != nil {
		return cellResult{}, err
	}
	defer sp.shutdown()

	h2, err := probe(ctx, c, sp.addr)
	if err != nil {
		return cellResult{}, err
	}
	var clientSettings, serverSettings map[string]any
	if c.Transport == transportSHM {
		clientSettings = toMap(shmSettings())
		json.Unmarshal(sp.settings, &serverSettings)
		h2 = shmHTTP2(c, clientSettings, serverSettings)
	}

	nconns := connections(c.Model, c.Concurrency)
	conns, cstats, err := connectAll(ctx, c, sp.addr, nconns)
	if err != nil {
		return cellResult{}, fmt.Errorf("connect: %w", err)
	}
	defer func() {
		for _, cc := range conns {
			cc.Close()
		}
	}()
	clients := make([]testgrpc.BenchmarkServiceClient, nconns)
	for i, cc := range conns {
		clients[i] = testgrpc.NewBenchmarkServiceClient(cc)
	}

	if c.WarmupS > 0 {
		if _, err := drive(ctx, c, clients, c.WarmupS, false); err != nil {
			return cellResult{}, fmt.Errorf("warmup: %w", err)
		}
	}

	sys0, _ := sampleSystemCPU()
	cu0, cs0, _ := selfCPU()
	cw0, cwt0 := shmWakeSyscalls()
	st0, err := sp.stat()
	if err != nil {
		return cellResult{}, err
	}
	threads := startThreadSampler()
	d, err := drive(ctx, c, clients, c.DurationS, true)
	clientThreads := threads.end()
	if err != nil {
		return cellResult{}, fmt.Errorf("measure: %w", err)
	}
	sys1, _ := sampleSystemCPU()
	cu1, cs1, _ := selfCPU()
	cw1, cwt1 := shmWakeSyscalls()
	st1, err := sp.stat()
	if err != nil {
		return cellResult{}, err
	}
	crss, _ := selfPeakRSS()
	cc := runtimeCounters(shmRuntimeCounters())

	res := cellResult{
		Connect:     cstats,
		HTTP2:       h2,
		FailedCalls: d.failed,
	}
	if d.failed > 0 {
		res.Err = fmt.Sprintf("%d failed call(s) inside the measurement window; first: %v", d.failed, d.firstErr)
		return res, nil
	}
	if d.ops == 0 {
		return res, fmt.Errorf("no calls completed")
	}
	cpu := (cu1 - cu0) + (cs1 - cs0) + (st1.cpu - st0.cpu)
	busy, steal := cpuShares(sys0, sys1)
	res.Ops = d.ops
	res.ElapsedS = d.elapsed.Seconds()
	res.Latency = summarize(d.recorders, float64(d.totalLatency)/float64(d.ops))
	res.RPS = float64(d.ops) / d.elapsed.Seconds()
	res.ThroughputMBPerS = res.RPS * float64(c.Payload) / (1 << 20)
	res.CPUUsPerOp = float64(cpu.Microseconds()) / float64(d.ops)
	res.RSSClientMB = float64(crss) / (1 << 20)
	res.RSSServerMB = float64(st1.rss) / (1 << 20)
	res.RSSPeakMB = res.RSSClientMB + res.RSSServerMB
	res.SystemCPUPercent = busy
	res.SystemCPUBusyCores = busy / 100 * float64(runtime.NumCPU())
	res.StealPct = steal
	res.ClientThreads = clientThreads
	if st1.threads >= 0 {
		n := st1.threads
		res.ServerThreads = &n
	}

	if c.Transport == transportSHM {
		s := shmSettings()
		res.StreamWindowBytes = s.StreamWindow
		res.MaxFrameBytes = s.MaxFrame
		addSHMRuntime(h2, c, cc, st1.counters)
		sent, recv := st1.counters.RefusedStreamsSent, cc.RefusedStreamsReceived
		res.RefusedStreamsSent, res.RefusedStreamsReceived = &sent, &recv
		res.Wake = map[string]any{
			"configured":                s.WakeMechanism,
			"spin_iterations":           s.SpinIterations,
			"client_eventfd_wake_calls": cw1 - cw0,
			"client_eventfd_wait_calls": cwt1 - cwt0,
			"server_eventfd_wake_calls": st1.wake - st0.wake,
			"server_eventfd_wait_calls": st1.wait - st0.wait,
		}
		switch s.WakeMechanism {
		case "eventfd":
			if cw1-cw0+cwt1-cwt0+st1.wake-st0.wake+st1.wait-st0.wait == 0 {
				res.Wake["observed"] = "futex"
				res.Err = "SHM wake mechanism observed futex (no eventfd syscalls during the window), configured eventfd: the Linux contract requires eventfd"
			} else {
				res.Wake["observed"] = "eventfd"
			}
		default:
			// Windows named events (and the futex fallback where eventfd
			// is off) are not instrumented: observed is the configured one.
			res.Wake["observed"] = s.WakeMechanism
			res.Wake["observed_basis"] = "configured; this wake path has no syscall counters"
		}
	} else if h2 != nil {
		if c2s, ok := h2["client_to_server"].(map[string]any); ok {
			res.StreamWindowBytes = toInt(c2s["stream_window"])
			res.MaxFrameBytes = toInt(c2s["max_frame"])
		}
	}
	return res, nil
}

func toInt(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case uint32:
		return int(x)
	case float64:
		return int(x)
	}
	return 0
}

type driveResult struct {
	ops, failed  int64
	firstErr     error
	recorders    []*recorder
	totalLatency int64
	elapsed      time.Duration
}

// drive runs a closed loop for seconds. In the multiplexed model all
// workers share clients[0]; in the clients model worker i owns clients[i].
// A failed call is counted and the worker continues, so a cell reports how
// many calls failed rather than silently ending early.
func drive(ctx context.Context, c cellConfig, clients []testgrpc.BenchmarkServiceClient, seconds float64, record bool) (driveResult, error) {
	n := c.Concurrency
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		ops, failed, totalLat atomic.Int64
		errOnce               sync.Once
		firstErr              error
		wg                    sync.WaitGroup
		recorders             = make([]*recorder, n)
	)
	durNs := int64(seconds * float64(time.Second))
	start := nowTick()
	for i := 0; i < n; i++ {
		rec := newRecorder()
		recorders[i] = rec
		client := clients[0]
		if c.Model == modelClients {
			client = clients[i]
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			op, cleanup, err := makeOp(runCtx, c, client)
			if err != nil {
				failed.Add(1)
				errOnce.Do(func() { firstErr = err })
				return
			}
			defer cleanup()
			var lops, llat int64
			defer func() { ops.Add(lops); totalLat.Add(llat) }()
			for {
				t0 := nowTick()
				if tickToNs(t0-start) >= durNs {
					return
				}
				if err := op(); err != nil {
					if runCtx.Err() != nil {
						return
					}
					failed.Add(1)
					errOnce.Do(func() { firstErr = err })
					// Re-establish a broken stream rather than spinning on it.
					cleanup()
					if op, cleanup, err = makeOp(runCtx, c, client); err != nil {
						return
					}
					continue
				}
				d := tickToNs(nowTick() - t0)
				lops++
				llat += d
				if record {
					rec.add(d)
				}
			}
		}()
	}
	wg.Wait()
	return driveResult{
		ops: ops.Load(), failed: failed.Load(), firstErr: firstErr, recorders: recorders,
		totalLatency: totalLat.Load(), elapsed: time.Duration(tickToNs(nowTick() - start)),
	}, nil
}

// makeOp returns one operation of the workload. Streaming is ping-pong on
// one stream per worker, established once.
func makeOp(ctx context.Context, c cellConfig, client testgrpc.BenchmarkServiceClient) (func() error, func(), error) {
	req := request(c.Payload)
	switch c.Workload {
	case "unary":
		return func() error { _, err := client.UnaryCall(ctx, req); return err }, func() {}, nil
	case "streaming":
		stream, err := client.StreamingCall(ctx)
		if err != nil {
			return nil, nil, err
		}
		return func() error {
				if err := stream.Send(req); err != nil {
					return err
				}
				_, err := stream.Recv()
				return err
			}, func() {
				stream.CloseSend()
				for {
					if _, err := stream.Recv(); err != nil {
						return
					}
				}
			}, nil
	}
	return nil, nil, fmt.Errorf("unknown workload %q", c.Workload)
}

// streamsOrNil maps "no declared limit" (0) to null in the results.
func streamsOrNil(n int) any {
	if n == 0 {
		return nil
	}
	return n
}
