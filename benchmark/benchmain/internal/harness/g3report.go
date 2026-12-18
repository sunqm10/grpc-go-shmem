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

package harness

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

// Machine-readable lines for the gRFC G3 benchmark driver. They are printed
// only when -preconnect / -g3report are set, so the stock output is
// unchanged.
//
//	G3CONNECT <connections> <total_ms> <p50_ms> <p99_ms> <max_ms> <ready_total_ms> <ready_p50_ms> <ready_p99_ms> <ready_max_ms>
//	G3WINDOW <mode> <calls> <system_busy_percent> <process_cpu_s> <elapsed_s> <steal_percent> <threads>
//
// Connect times (as the .NET harness measures them) run from starting a
// connection to the completion of its first call, an empty UnaryCall; the
// ready_* fields stop at connectivity READY. Percentiles are nearest-rank,
// element ceil(q*n)-1 of the sorted times. system_busy_percent excludes
// steal, which steal_percent reports (-1: not available on this OS); threads
// is the most OS threads the process had during the window (-1: not
// available).

// nearestRank returns element ceil(q*n)-1 of sorted durations.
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

// preconnect connects every ClientConn at once, then makes one empty call on
// each, and prints how long that took for all of them and for each.
func preconnect(conns []*grpc.ClientConn) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	first := make([]time.Duration, len(conns))
	ready := make([]time.Duration, len(conns))
	var wg sync.WaitGroup
	begin := make(chan struct{})
	for i, cc := range conns {
		wg.Add(1)
		go func(i int, cc *grpc.ClientConn) {
			defer wg.Done()
			<-begin
			t0 := time.Now()
			cc.Connect()
			for s := cc.GetState(); s != connectivity.Ready; s = cc.GetState() {
				if s == connectivity.Shutdown || !cc.WaitForStateChange(ctx, s) {
					logger.Fatalf("preconnect: connection %d did not become ready: %v", i, s)
				}
			}
			ready[i] = time.Since(t0)
			if _, err := testgrpc.NewBenchmarkServiceClient(cc).UnaryCall(ctx, &testpb.SimpleRequest{}); err != nil {
				logger.Fatalf("preconnect: first call on connection %d: %v", i, err)
			}
			first[i] = time.Since(t0)
		}(i, cc)
	}
	t0 := time.Now()
	close(begin)
	wg.Wait()
	total := time.Since(t0)
	readyTotal := time.Duration(0)
	for _, d := range ready {
		readyTotal = max(readyTotal, d)
	}
	sort.Slice(first, func(i, j int) bool { return first[i] < first[j] })
	sort.Slice(ready, func(i, j int) bool { return ready[i] < ready[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	n := len(first)
	fmt.Printf("G3CONNECT %d %.3f %.3f %.3f %.3f %.3f %.3f %.3f %.3f\n", n,
		ms(total), ms(nearestRank(first, 0.5)), ms(nearestRank(first, 0.99)), ms(first[n-1]),
		ms(readyTotal), ms(nearestRank(ready, 0.5)), ms(nearestRank(ready, 0.99)), ms(ready[n-1]))
}

type windowSample struct {
	mode    string
	t0      time.Time
	sys0    cpuTimes
	proc    time.Duration
	threads *threadSampler
}

// threadSampler records the most OS threads the process had while running.
type threadSampler struct {
	peak atomic.Int64
	stop chan struct{}
	done chan struct{}
}

func startThreadSampler() *threadSampler {
	t := &threadSampler{stop: make(chan struct{}), done: make(chan struct{})}
	t.peak.Store(int64(processThreads()))
	go func() {
		defer close(t.done)
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-t.stop:
				return
			case <-tick.C:
				if n := int64(processThreads()); n > t.peak.Load() {
					t.peak.Store(n)
				}
			}
		}
	}()
	return t
}

func (t *threadSampler) end() int {
	close(t.stop)
	<-t.done
	if n := int64(processThreads()); n > t.peak.Load() {
		t.peak.Store(n)
	}
	return int(t.peak.Load())
}

func startWindow(mode string) windowSample {
	return windowSample{mode: mode, t0: time.Now(), sys0: systemCPUTimes(), proc: processCPUTime(), threads: startThreadSampler()}
}

func (w windowSample) end(calls uint64) {
	sys1 := systemCPUTimes()
	busy, steal := sys1.busyAndSteal(w.sys0)
	threads := w.threads.end()
	fmt.Printf("G3WINDOW %s %d %.3f %.6f %.6f %.3f %d\n", w.mode, calls, busy, (processCPUTime() - w.proc).Seconds(), time.Since(w.t0).Seconds(), steal, threads)
}

// cpuTimes is a machine-wide CPU time sample. steal is valid only if
// stealKnown.
type cpuTimes struct {
	idle, steal, total uint64
	stealKnown         bool
}

// busyAndSteal returns the share of all CPU time between two samples that
// was busy excluding steal, and the share that was steal (-1 if unknown).
func (b cpuTimes) busyAndSteal(a cpuTimes) (busy, steal float64) {
	d := float64(b.total - a.total)
	if d <= 0 {
		return 0, -1
	}
	st := float64(b.steal - a.steal)
	busy = 100 * (d - float64(b.idle-a.idle) - st) / d
	steal = -1
	if b.stealKnown {
		steal = 100 * st / d
	}
	return busy, steal
}
