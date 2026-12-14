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

// Scale measurements, SHM (this plugin) against a Unix domain socket, run
// back to back in one test so the comparison shares the machine's state.
// They are measurements, not pass/fail checks of a number: they run only with
// GRPC_SHM_HEAVY=1 and print their results with t.Logf.

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/plugin/shmsc/internal/engine"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/stats"
)

func skipUnlessHeavy(t *testing.T) {
	t.Helper()
	if os.Getenv("GRPC_SHM_HEAVY") == "" {
		t.Skip("scale measurement; set GRPC_SHM_HEAVY=1")
	}
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return sorted[i]
}

// scaleEndpoint is a server plus a way to build clients for it.
type scaleEndpoint struct {
	kind      string
	newClient func(singleStream bool) (*grpc.ClientConn, error)
	files     func() int // segment files of the endpoint; -1 if not applicable
	stop      func()
}

// inflightCounter is a server stats handler recording how many RPCs (streams)
// the server has open at once: with a stream limit the excess calls must wait
// in the client.
type inflightCounter struct {
	cur, max atomic.Int64
}

func (c *inflightCounter) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (c *inflightCounter) HandleRPC(_ context.Context, s stats.RPCStats) {
	switch s.(type) {
	case *stats.Begin:
		n := c.cur.Add(1)
		for m := c.max.Load(); n > m && !c.max.CompareAndSwap(m, n); m = c.max.Load() {
		}
	case *stats.End:
		c.cur.Add(-1)
	}
}
func (c *inflightCounter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (c *inflightCounter) HandleConn(context.Context, stats.ConnStats) {}

var schemeSeq atomic.Int64

func startShmEndpoint(t *testing.T, ringSize uint64, declaredMaxStreams uint32, sopts ...grpc.ServerOption) *scaleEndpoint {
	t.Helper()
	name := fmt.Sprintf("shmsc_scale_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: ringSize})
	if err != nil {
		t.Fatalf("shmsc.ListenWithOptions: %v", err)
	}
	if declaredMaxStreams > 0 {
		// No public option declares a stream limit in the data segment
		// (MaxStreams); reach the engine listener directly.
		lis.(*shmsc.Listener).Listener.(*engine.ShmListener).SetMaxStreams(declaredMaxStreams)
	}
	stopSrv := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis}, sopts...)
	pattern := filepath.Join(os.TempDir(), "grpc_shm_"+name+"*")
	return &scaleEndpoint{
		kind: "SHM",
		newClient: func(single bool) (*grpc.ClientConn, error) {
			addr := resolver.Address{Addr: name, TransportType: shmsc.Name}
			if single {
				addr = shmsc.WithSingleStream(addr)
			}
			r := manual.NewBuilderWithScheme(fmt.Sprintf("shmscscale%d", schemeSeq.Add(1)))
			r.InitialState(resolver.State{Addresses: []resolver.Address{addr}})
			return grpc.NewClient(r.Scheme()+":///"+name,
				grpc.WithResolvers(r),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
		},
		files: func() int {
			m, _ := filepath.Glob(pattern)
			return len(m)
		},
		stop: func() {
			stopSrv()
			lis.Close()
			deadline := time.Now().Add(5 * time.Second)
			for {
				m, _ := filepath.Glob(pattern)
				if len(m) == 0 {
					return
				}
				if time.Now().After(deadline) {
					t.Errorf("segment files left: %d (%v...)", len(m), m[0])
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		},
	}
}

func startUDSEndpoint(t *testing.T, sopts ...grpc.ServerOption) *scaleEndpoint {
	t.Helper()
	dir, err := os.MkdirTemp("", "shmscuds")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "s.sock")
	lis, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("net.Listen(unix): %v", err)
	}
	stopSrv := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis}, sopts...)
	return &scaleEndpoint{
		kind: "UDS",
		newClient: func(bool) (*grpc.ClientConn, error) {
			return grpc.NewClient("unix:"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
		},
		files: func() int { return -1 },
		stop: func() {
			stopSrv()
			lis.Close()
			os.RemoveAll(dir)
		},
	}
}

func waitReady(ctx context.Context, cc *grpc.ClientConn) error {
	cc.Connect()
	for {
		s := cc.GetState()
		if s == connectivity.Ready {
			return nil
		}
		if !cc.WaitForStateChange(ctx, s) {
			return fmt.Errorf("state %v: %w", s, ctx.Err())
		}
	}
}

func scaleSeconds() time.Duration {
	if s, err := strconv.Atoi(os.Getenv("GRPC_SHM_SCALE_SECONDS")); err == nil && s > 0 {
		return time.Duration(s) * time.Second
	}
	return 10 * time.Second
}

// TestScaleMultiplexedC1000 runs 1000 concurrent unary calls (1 B request and
// response) on ONE ClientConn with one connection for ~10 s, SHM vs UDS:
//   - limit=0: no stream limit (the default of both servers);
//   - limit=100: grpc.MaxConcurrentStreams(100) on the server. UDS advertises
//     it in SETTINGS, so the excess calls queue in the client;
//   - SHM limit=100+segment: additionally declared as the data segment's
//     MaxStreams, the only way the SHM client learns a limit, so the excess
//     calls queue in the SHM client for a stream slot.
func TestScaleMultiplexedC1000(t *testing.T) {
	skipUnlessHeavy(t)
	const conc = 1000
	dur := scaleSeconds()
	for _, v := range []struct {
		kind     string
		limit    uint32
		declared bool
	}{{"SHM", 0, false}, {"UDS", 0, false}, {"SHM", 100, false}, {"SHM", 100, true}, {"UDS", 100, false}} {
		kind, limit := v.kind, v.limit
		label := fmt.Sprintf("%s/limit=%d", kind, limit)
		if v.declared {
			label += "+segment"
		}
		t.Run(label, func(t *testing.T) {
			ic := &inflightCounter{}
			sopts := []grpc.ServerOption{grpc.StatsHandler(ic)}
			if limit > 0 {
				sopts = append(sopts, grpc.MaxConcurrentStreams(limit))
			}
			var ep *scaleEndpoint
			if kind == "SHM" {
				declared := uint32(0)
				if v.declared {
					declared = limit
				}
				ep = startShmEndpoint(t, 0, declared, sopts...)
			} else {
				ep = startUDSEndpoint(t, sopts...)
			}
			defer ep.stop()
			cc, err := ep.newClient(false)
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			err = waitReady(ctx, cc)
			cancel()
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			client := testpb.NewBenchmarkServiceClient(cc)
			req := &testpb.SimpleRequest{ResponseSize: 1, Payload: benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, 1)}
			// Warm up.
			for i := 0; i < 100; i++ {
				if _, err := client.UnaryCall(context.Background(), req); err != nil {
					t.Fatalf("warm-up call: %v", err)
				}
			}
			ic.max.Store(0)

			var (
				wg      sync.WaitGroup
				lats    = make([][]time.Duration, conc)
				errs    atomic.Int64
				firstMu sync.Mutex
				first   error
			)
			stopAt := time.Now().Add(dur)
			start := time.Now()
			for g := 0; g < conc; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for time.Now().Before(stopAt) {
						t0 := time.Now()
						cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
						_, err := client.UnaryCall(cctx, req)
						ccancel()
						if err != nil {
							if errs.Add(1) == 1 {
								firstMu.Lock()
								first = err
								firstMu.Unlock()
							}
							continue
						}
						lats[g] = append(lats[g], time.Since(t0))
					}
				}(g)
			}
			wg.Wait()
			elapsed := time.Since(start)
			var all []time.Duration
			for _, l := range lats {
				all = append(all, l...)
			}
			sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
			t.Logf("%s c%d: %d calls in %v (%.0f/s), p50=%v p90=%v p99=%v max=%v, errors=%d, max concurrent server streams=%d",
				label, conc, len(all), elapsed.Round(time.Millisecond), float64(len(all))/elapsed.Seconds(),
				percentile(all, 0.50), percentile(all, 0.90), percentile(all, 0.99), percentile(all, 1),
				errs.Load(), ic.max.Load())
			if first != nil {
				t.Logf("%s first error: %v", kind, first)
			}
		})
	}
}

// goroutineCreators counts live goroutines by the function that created them.
func goroutineCreators() map[string]int {
	buf := make([]byte, 64<<20)
	buf = buf[:runtime.Stack(buf, true)]
	out := make(map[string]int)
	for _, g := range strings.Split(string(buf), "\n\n") {
		creator := "(none)"
		if i := strings.LastIndex(g, "created by "); i >= 0 {
			creator = g[i+len("created by "):]
			if j := strings.IndexAny(creator, " \n"); j >= 0 {
				creator = creator[:j]
			}
		}
		out[creator]++
	}
	return out
}

// TestScaleConnectionSetup establishes N connections (one ClientConn each,
// single-stream mode for SHM) released at the same instant, for N = 1, 10,
// 100, 1000, SHM vs UDS, and reports the time until all are READY, the per
// client connect latency and the per-connection goroutines, handles and
// segment files (client and server are in this one process).
func TestScaleConnectionSetup(t *testing.T) {
	skipUnlessHeavy(t)
	ns := []int{1, 10, 100, 1000}
	if s := os.Getenv("GRPC_SHM_SCALE_CONNS"); s != "" {
		ns = nil
		for _, f := range strings.Split(s, ",") {
			n, err := strconv.Atoi(f)
			if err != nil {
				t.Fatal(err)
			}
			ns = append(ns, n)
		}
	}
	for _, n := range ns {
		for _, kind := range []string{"SHM", "UDS"} {
			t.Run(fmt.Sprintf("%s/n=%d", kind, n), func(t *testing.T) {
				var ep *scaleEndpoint
				if kind == "SHM" {
					ring := uint64(0) // default 64 MiB
					if n >= 100 {
						ring = 1 << 20
					}
					ep = startShmEndpoint(t, ring, 0)
				} else {
					ep = startUDSEndpoint(t)
				}
				defer ep.stop()
				runtime.GC()
				time.Sleep(50 * time.Millisecond)
				g0, h0, f0 := runtime.NumGoroutine(), processHandleCount(), ep.files()
				creators0 := goroutineCreators()

				ccs := make([]*grpc.ClientConn, n)
				for i := range ccs {
					cc, err := ep.newClient(true)
					if err != nil {
						t.Fatal(err)
					}
					ccs[i] = cc
				}
				defer func() {
					for _, cc := range ccs {
						cc.Close()
					}
				}()
				lat := make([]time.Duration, n)
				errs := make([]error, n)
				var ready, done sync.WaitGroup
				ready.Add(n)
				done.Add(n)
				release := make(chan struct{})
				for i := range ccs {
					go func(i int) {
						defer done.Done()
						ready.Done()
						<-release
						ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
						defer cancel()
						t0 := time.Now()
						errs[i] = waitReady(ctx, ccs[i])
						lat[i] = time.Since(t0)
					}(i)
				}
				ready.Wait()
				start := time.Now()
				close(release)
				done.Wait()
				total := time.Since(start)
				failed := 0
				for _, err := range errs {
					if err != nil {
						if failed == 0 {
							t.Errorf("connect: %v", err)
						}
						failed++
					}
				}
				// One RPC per connection proves each is usable and makes the
				// server side of every connection fully established.
				req := &testpb.SimpleRequest{ResponseSize: 1, Payload: benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, 1)}
				var rpcErrs atomic.Int64
				var rwg sync.WaitGroup
				for _, cc := range ccs {
					rwg.Add(1)
					go func(cc *grpc.ClientConn) {
						defer rwg.Done()
						ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
						defer cancel()
						if _, err := testpb.NewBenchmarkServiceClient(cc).UnaryCall(ctx, req); err != nil {
							rpcErrs.Add(1)
						}
					}(cc)
				}
				rwg.Wait()
				time.Sleep(100 * time.Millisecond) // let per-call goroutines exit
				g1, h1, f1 := runtime.NumGoroutine(), processHandleCount(), ep.files()
				creators1 := goroutineCreators()

				sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
				t.Logf("%s n=%d: all READY in %v; per client p50=%v p99=%v max=%v; failed=%d rpcErrors=%d",
					kind, n, total.Round(time.Microsecond), percentile(lat, 0.5).Round(time.Microsecond),
					percentile(lat, 0.99).Round(time.Microsecond), percentile(lat, 1).Round(time.Microsecond), failed, rpcErrs.Load())
				t.Logf("%s n=%d resources per connection (client+server, one process): goroutines %.1f, handles %.1f, segment files %.2f",
					kind, n, float64(g1-g0)/float64(n), float64(h1-h0)/float64(n), func() float64 {
						if f0 < 0 {
							return 0
						}
						return float64(f1-f0) / float64(n)
					}())
				if n >= 100 {
					type kv struct {
						k string
						v int
					}
					var diff []kv
					for k, v := range creators1 {
						if d := v - creators0[k]; d >= n/2 {
							diff = append(diff, kv{k, d})
						}
					}
					sort.Slice(diff, func(i, j int) bool { return diff[i].v > diff[j].v })
					for _, d := range diff {
						t.Logf("  goroutines created by %s: %.2f per connection", d.k, float64(d.v)/float64(n))
					}
				}
			})
		}
	}
}
