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
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/benchmark"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

// cellConfig fully describes one matrix cell plus the timing parameters.
type cellConfig struct {
	Transport   string
	Impl        string
	Arm         string
	Workload    string // "unary" | "streaming"
	Payload     int
	Concurrency int
	WarmupS     float64
	DurationS   float64
	Name        string // rendezvous name
}

// serverProc is a handle on the child server process.
type serverProc struct {
	cmd  *exec.Cmd
	in   io.WriteCloser
	out  *bufio.Scanner
	addr string
}

// startServer launches the server child and waits for its READY line.
//
// The child is this same executable re-executed with -role=server, which is
// the pattern already used by internal/transport's cross-process ring test,
// generalised here to the full gRPC stack and to both platforms.
func startServer(ctx context.Context, cfg cellConfig) (*serverProc, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	args := []string{
		"-role=server",
		"-transport=" + cfg.Transport,
		"-impl=" + cfg.Impl,
		"-arm=" + cfg.Arm,
		"-name=" + cfg.Name,
	}
	cmd := exec.CommandContext(ctx, exe, args...)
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

	// Wait for READY, bounded by ctx so a server that fails to come up
	// cannot wedge the whole matrix.
	type res struct {
		addr string
		err  error
	}
	ch := make(chan res, 1)
	go func() {
		for sp.out.Scan() {
			line := strings.TrimSpace(sp.out.Text())
			if strings.HasPrefix(line, "READY ") {
				ch <- res{addr: strings.TrimPrefix(line, "READY ")}
				return
			}
		}
		ch <- res{err: fmt.Errorf("server exited before READY")}
	}()

	select {
	case r := <-ch:
		if r.err != nil {
			cmd.Process.Kill()
			cmd.Wait()
			return nil, r.err
		}
		sp.addr = r.addr
		return sp, nil
	case <-time.After(60 * time.Second):
		cmd.Process.Kill()
		cmd.Wait()
		return nil, fmt.Errorf("timed out waiting for server READY")
	}
}

// stat asks the child for its cumulative CPU and peak RSS.
func (sp *serverProc) stat() (cpu time.Duration, rss uint64, err error) {
	if _, err := io.WriteString(sp.in, "STAT\n"); err != nil {
		return 0, 0, err
	}
	for sp.out.Scan() {
		line := strings.TrimSpace(sp.out.Text())
		if !strings.HasPrefix(line, "STAT ") {
			continue
		}
		f := strings.Fields(line)
		if len(f) != 4 {
			return 0, 0, fmt.Errorf("malformed STAT: %q", line)
		}
		u, _ := strconv.ParseFloat(f[1], 64)
		s, _ := strconv.ParseFloat(f[2], 64)
		r, _ := strconv.ParseUint(f[3], 10, 64)
		return time.Duration((u + s) * float64(time.Second)), r, nil
	}
	return 0, 0, fmt.Errorf("server closed before STAT reply")
}

func (sp *serverProc) shutdown() {
	io.WriteString(sp.in, "QUIT\n")
	sp.in.Close()
	done := make(chan struct{})
	go func() { sp.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		sp.cmd.Process.Kill()
		<-done
	}
}

// runCell is the `-role=cell` entry point: it measures exactly one
// repetition of one matrix cell and prints a cellResult as JSON.
//
// Running a single repetition per process means every repetition gets a
// fresh client heap, a fresh server process and a fresh segment, so
// repetition-to-repetition variance includes setup variance rather than
// hiding it.
func runCell(ctx context.Context, cfg cellConfig) (cellResult, error) {
	prof, err := profileByName(cfg.Arm)
	if err != nil {
		return cellResult{}, err
	}
	prof.applyProcessGlobals()

	sp, err := startServer(ctx, cfg)
	if err != nil {
		return cellResult{}, err
	}
	defer sp.shutdown()

	conn, err := dial(cfg.Transport, cfg.Impl, endpoint{addr: sp.addr}, prof)
	if err != nil {
		return cellResult{}, fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	client := testgrpc.NewBenchmarkServiceClient(conn)

	// Force the connection up and the first handler dispatch before any
	// timing starts.
	wctx, wcancel := context.WithTimeout(ctx, 60*time.Second)
	_, err = client.UnaryCall(wctx, &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: 1,
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, 1),
	})
	wcancel()
	if err != nil {
		return cellResult{}, fmt.Errorf("warm-up UnaryCall: %w", err)
	}

	// Warm-up phase: identical load, samples discarded. This lets the BDP
	// estimator settle, the heap reach steady state and both sides'
	// goroutines be scheduled before anything is attributed.
	if cfg.WarmupS > 0 {
		if _, _, err := drive(ctx, client, cfg, cfg.WarmupS, false); err != nil {
			return cellResult{}, fmt.Errorf("warmup: %w", err)
		}
	}

	// Snapshot CPU on both sides immediately before the measured window.
	cU0, cS0, _ := selfCPU()
	sCPU0, _, err := sp.stat()
	if err != nil {
		return cellResult{}, fmt.Errorf("server stat (pre): %w", err)
	}

	ops, recs, err := drive(ctx, client, cfg, cfg.DurationS, true)
	if err != nil {
		return cellResult{}, fmt.Errorf("measure: %w", err)
	}
	elapsed := recs.elapsed

	cU1, cS1, _ := selfCPU()
	sCPU1, sRSS, err := sp.stat()
	if err != nil {
		return cellResult{}, fmt.Errorf("server stat (post): %w", err)
	}
	cRSS, _ := selfPeakRSS()

	if ops == 0 {
		return cellResult{}, fmt.Errorf("no operations completed")
	}

	clientCPU := (cU1 - cU0) + (cS1 - cS0)
	totalCPU := clientCPU + (sCPU1 - sCPU0)

	meanNs := float64(recs.totalLatency) / float64(ops)
	lat := summarize(recs.recorders, meanNs)

	// Throughput counts one direction only: these workloads draw an
	// N-byte response for an N-byte request, and reporting the single
	// direction is the conservative choice.
	bytes := float64(ops) * float64(cfg.Payload)
	mbPerS := bytes / elapsed.Seconds() / (1024 * 1024)

	peakRSS := cRSS
	if sRSS > peakRSS {
		peakRSS = sRSS
	}

	return cellResult{
		Ops:          ops,
		ElapsedS:     elapsed.Seconds(),
		Latency:      lat,
		ThroughputMB: mbPerS,
		CPUUsPerOp:   float64(totalCPU.Microseconds()) / float64(ops),
		RSSPeakMB:    float64(peakRSS) / (1024 * 1024),
	}, nil
}

// driveResult carries the measurement output of a load phase.
type driveResult struct {
	recorders    []*recorder
	totalLatency int64 // ns, exact sum over all ops
	elapsed      time.Duration
}

// drive runs a closed-loop load for the given duration with
// cfg.Concurrency workers and returns the operation count.
//
// Closed loop (each worker issues the next operation only once the previous
// has completed) is the right model here: the contract's concurrency levels
// describe how many operations are outstanding, and a closed loop makes the
// latency samples directly interpretable as service time at that
// concurrency without a separate arrival-rate variable.
func drive(ctx context.Context, client testgrpc.BenchmarkServiceClient, cfg cellConfig, seconds float64, record bool) (int64, driveResult, error) {
	n := cfg.Concurrency
	if n < 1 {
		n = 1
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		ops       atomic.Int64
		totalLat  atomic.Int64
		firstErr  error
		errOnce   sync.Once
		wg        sync.WaitGroup
		recorders = make([]*recorder, n)
	)

	// Timing uses nowTick/tickToNs rather than time.Now(): on Windows the
	// latter is quantised to the system timer tick and would render every
	// per-operation sample useless (see clock_windows.go).
	startTick := nowTick()
	durNs := int64(seconds * float64(time.Second))

	for i := 0; i < n; i++ {
		rec := newRecorder()
		recorders[i] = rec
		wg.Add(1)
		go func(rec *recorder) {
			defer wg.Done()
			var localOps, localLat int64
			defer func() {
				ops.Add(localOps)
				totalLat.Add(localLat)
			}()

			op, cleanup, err := makeOp(runCtx, client, cfg)
			if err != nil {
				errOnce.Do(func() { firstErr = err })
				cancel()
				return
			}
			defer cleanup()

			for {
				t0 := nowTick()
				if tickToNs(t0-startTick) >= durNs {
					return
				}
				if err := op(); err != nil {
					// A cancelled context at the end of the window is
					// the expected way a worker stops, not a failure.
					if runCtx.Err() != nil {
						return
					}
					errOnce.Do(func() { firstErr = err })
					cancel()
					return
				}
				d := tickToNs(nowTick() - t0)
				localOps++
				localLat += d
				if record {
					rec.add(d)
				}
			}
		}(rec)
	}

	wg.Wait()
	elapsed := time.Duration(tickToNs(nowTick() - startTick))

	if firstErr != nil {
		return 0, driveResult{}, firstErr
	}
	return ops.Load(), driveResult{
		recorders:    recorders,
		totalLatency: totalLat.Load(),
		elapsed:      elapsed,
	}, nil
}

// makeOp returns a closure performing one operation of the configured
// workload, plus a cleanup for any per-worker resources.
//
// For streaming, the stream is established once per worker and reused for
// every ping-pong, so stream setup is not charged to each operation; for
// unary each call is independent, which is the whole point of the workload.
func makeOp(ctx context.Context, client testgrpc.BenchmarkServiceClient, cfg cellConfig) (func() error, func(), error) {
	req := &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: int32(cfg.Payload),
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, cfg.Payload),
	}

	switch cfg.Workload {
	case "unary":
		return func() error {
			_, err := client.UnaryCall(ctx, req)
			return err
		}, func() {}, nil

	case "streaming":
		stream, err := client.StreamingCall(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("StreamingCall: %w", err)
		}
		cleanup := func() {
			stream.CloseSend()
			for {
				if _, err := stream.Recv(); err != nil {
					return
				}
			}
		}
		return func() error {
			if err := stream.Send(req); err != nil {
				return err
			}
			_, err := stream.Recv()
			return err
		}, cleanup, nil

	default:
		return nil, nil, fmt.Errorf("unknown workload %q", cfg.Workload)
	}
}
