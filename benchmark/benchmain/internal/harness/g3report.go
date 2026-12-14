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
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// Machine-readable lines for the gRFC G3 benchmark driver. They are printed
// only when -preconnect / -g3report are set, so the stock output is
// unchanged.
//
//	G3CONNECT <connections> <total_ms> <p50_ms> <p99_ms> <max_ms>
//	G3WINDOW <mode> <calls> <system_busy_percent> <process_cpu_s> <elapsed_s>

// preconnect connects every ClientConn at once and prints how long it took
// for all of them, and each, to reach READY.
func preconnect(conns []*grpc.ClientConn) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	durs := make([]time.Duration, len(conns))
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
			durs[i] = time.Since(t0)
		}(i, cc)
	}
	t0 := time.Now()
	close(begin)
	wg.Wait()
	total := time.Since(t0)
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	n := len(durs)
	fmt.Printf("G3CONNECT %d %.3f %.3f %.3f %.3f\n", n, ms(total), ms(durs[(n-1)/2]), ms(durs[int(0.99*float64(n-1))]), ms(durs[n-1]))
}

type windowSample struct {
	mode    string
	t0      time.Time
	sysIdle uint64
	sysTot  uint64
	proc    time.Duration
}

func startWindow(mode string) windowSample {
	idle, tot := systemCPUTimes()
	return windowSample{mode: mode, t0: time.Now(), sysIdle: idle, sysTot: tot, proc: processCPUTime()}
}

func (w windowSample) end(calls uint64) {
	idle, tot := systemCPUTimes()
	busy := 0.0
	if d := float64(tot - w.sysTot); d > 0 {
		busy = 100 * (1 - float64(idle-w.sysIdle)/d)
	}
	fmt.Printf("G3WINDOW %s %d %.3f %.6f %.6f\n", w.mode, calls, busy, (processCPUTime() - w.proc).Seconds(), time.Since(w.t0).Seconds())
}
