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

// Command udsctl is the UDS control for the gRFC G3 benchmark: the same
// UDS (HTTP/2 over a unix socket) measurement built twice from this one
// source, against stock gRPC-Go v1.86.0 from the module proxy (go.mod,
// checksummed by go.sum) and against the measured tree (-modfile=go.tree.mod,
// which replaces grpc with this repository). Running the two back to back
// shows what the measured tree's core patches do to UDS. grfcbench cannot be
// linked against stock v1.86.0: it imports the plugin and
// experimental/transport, which v1.86.0 lacks.
//
// Roles (client and server are separate processes, a fresh server per
// repetition, as in grfcbench):
//
//	udsctl -role=server -addr=<socket> -arm=<default|equal>   prints READY, exits on QUIT
//	udsctl -role=client -addr=<socket> ... -warmup -duration  prints one JSON result
//	udsctl -role=run ...                                       one repetition: server + client, prints the client's JSON
//
// Arms are grfcbench's: equal pins the HTTP/2 windows to the SHM/H2-1
// profile (32 MiB stream, 2^31-1 connection) and limits a connection to 100
// streams; default uses grpc-go's defaults.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"os/exec"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/credentials/insecure"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

const maxMessageBytes = 512 << 20

var (
	role     = flag.String("role", "run", "server | client | run")
	addr     = flag.String("addr", "", "unix socket path (default: a fresh one in the temp dir)")
	arm      = flag.String("arm", "equal", "default | equal")
	workload = flag.String("workload", "unary", "unary | streaming")
	model    = flag.String("model", "multiplexed", "multiplexed (one connection) | clients (one connection per call)")
	payload  = flag.Int("payload", 1, "request and response payload bytes")
	conc     = flag.Int("concurrency", 1, "concurrent calls")
	warmup   = flag.Float64("warmup", 5, "warm-up seconds")
	duration = flag.Float64("duration", 30, "measured seconds")
)

// result is one repetition.
type result struct {
	Build    string  `json:"build"` // the grpc module the binary was built against
	Arm      string  `json:"arm"`
	Workload string  `json:"workload"`
	Model    string  `json:"concurrency_model"`
	Payload  int     `json:"payload_bytes"`
	Conc     int     `json:"concurrency"`
	Ops      int64   `json:"ops"`
	RPS      float64 `json:"rps"`
	P50      float64 `json:"p50_us"`
	P99      float64 `json:"p99_us"`
	Failed   int64   `json:"failed_calls"`
	Err      string  `json:"err,omitempty"`
}

// grpcBuild reports the grpc module version and replacement this binary was
// built with, e.g. "google.golang.org/grpc v1.86.0 h1:..." or "... => ../../..".
func grpcBuild() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, d := range bi.Deps {
		if d.Path == "google.golang.org/grpc" {
			if d.Replace != nil {
				return d.Path + " " + d.Version + " => " + d.Replace.Path
			}
			return d.Path + " " + d.Version + " " + d.Sum
		}
	}
	return "unknown"
}

func main() {
	flag.Parse()
	var err error
	switch *role {
	case "server":
		err = runServer()
	case "client":
		var r result
		r, err = runClient()
		if err == nil {
			b, _ := json.Marshal(r)
			fmt.Println(string(b))
		}
	case "run":
		err = runOne()
	default:
		err = fmt.Errorf("unknown -role %q", *role)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func serverOptions() []grpc.ServerOption {
	opts := []grpc.ServerOption{grpc.MaxRecvMsgSize(maxMessageBytes), grpc.MaxSendMsgSize(maxMessageBytes)}
	if *arm == "equal" {
		opts = append(opts, grpc.MaxConcurrentStreams(100), grpc.InitialWindowSize(32<<20), grpc.InitialConnWindowSize(1<<31-1))
	}
	return opts
}

func dialOptions() []grpc.DialOption {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes), grpc.MaxCallSendMsgSize(maxMessageBytes)),
	}
	if *arm == "equal" {
		opts = append(opts, grpc.WithInitialWindowSize(32<<20), grpc.WithInitialConnWindowSize(1<<31-1))
	}
	return opts
}

func runServer() error {
	os.Remove(*addr)
	lis, err := net.Listen("unix", *addr)
	if err != nil {
		return err
	}
	defer os.Remove(*addr)
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis}, serverOptions()...)
	defer stop()
	fmt.Printf("READY %s\n", *addr)
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		if strings.TrimSpace(in.Text()) == "QUIT" {
			break
		}
	}
	return nil
}

func runClient() (result, error) {
	r := result{Build: grpcBuild(), Arm: *arm, Workload: *workload, Model: *model, Payload: *payload, Conc: *conc}
	nconns := 1
	if *model == "clients" {
		nconns = *conc
	}
	clients := make([]testgrpc.BenchmarkServiceClient, nconns)
	for i := range clients {
		cc, err := grpc.NewClient("unix:"+*addr, dialOptions()...)
		if err != nil {
			return r, err
		}
		defer cc.Close()
		clients[i] = testgrpc.NewBenchmarkServiceClient(cc)
	}
	req := &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: int32(*payload),
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, *payload),
	}
	if *warmup > 0 {
		drive(clients, req, *warmup, nil)
	}
	lats := make([][]time.Duration, *conc)
	ops, failed, elapsed := drive(clients, req, *duration, lats)
	var all []time.Duration
	for _, l := range lats {
		all = append(all, l...)
	}
	if len(all) == 0 {
		return r, fmt.Errorf("no calls completed")
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	pick := func(q float64) float64 {
		i := int(math.Ceil(q*float64(len(all)))) - 1
		i = max(0, min(i, len(all)-1))
		return float64(all[i].Nanoseconds()) / 1000
	}
	r.Ops, r.Failed = ops, failed
	r.RPS = float64(ops) / elapsed.Seconds()
	r.P50, r.P99 = pick(0.5), pick(0.99)
	return r, nil
}

// drive runs *conc closed-loop workers for seconds; in the multiplexed model
// they share clients[0], in the clients model worker i owns clients[i].
func drive(clients []testgrpc.BenchmarkServiceClient, req *testpb.SimpleRequest, seconds float64, lats [][]time.Duration) (ops, failed int64, elapsed time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	end := start.Add(time.Duration(seconds * float64(time.Second)))
	for i := 0; i < *conc; i++ {
		c := clients[0]
		if len(clients) > 1 {
			c = clients[i]
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var op func() error
			switch *workload {
			case "streaming":
				st, err := c.StreamingCall(ctx)
				if err != nil {
					mu.Lock()
					failed++
					mu.Unlock()
					return
				}
				defer func() {
					st.CloseSend()
					for {
						if _, err := st.Recv(); err != nil {
							return
						}
					}
				}()
				op = func() error {
					if err := st.Send(req); err != nil {
						return err
					}
					_, err := st.Recv()
					return err
				}
			default:
				op = func() error { _, err := c.UnaryCall(ctx, req); return err }
			}
			var n, f int64
			for time.Now().Before(end) {
				t0 := time.Now()
				if err := op(); err != nil {
					f++
					continue
				}
				n++
				if lats != nil {
					lats[i] = append(lats[i], time.Since(t0))
				}
			}
			mu.Lock()
			ops += n
			failed += f
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	return ops, failed, time.Since(start)
}

// runOne runs one repetition: a fresh server process, then a client process.
func runOne() error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	sock := *addr
	if sock == "" {
		sock = fmt.Sprintf("%s/udsctl_%d.sock", os.TempDir(), time.Now().UnixNano())
	}
	srv := exec.Command(exe, "-role=server", "-addr="+sock, "-arm="+*arm)
	srv.Stderr = os.Stderr
	in, _ := srv.StdinPipe()
	out, _ := srv.StdoutPipe()
	if err := srv.Start(); err != nil {
		return err
	}
	defer func() { io.WriteString(in, "QUIT\n"); in.Close(); srv.Wait() }()
	sc := bufio.NewScanner(out)
	if !sc.Scan() || !strings.HasPrefix(sc.Text(), "READY ") {
		return fmt.Errorf("server did not start")
	}
	cl := exec.Command(exe, "-role=client", "-addr="+sock, "-arm="+*arm, "-workload="+*workload, "-model="+*model,
		fmt.Sprintf("-payload=%d", *payload), fmt.Sprintf("-concurrency=%d", *conc),
		fmt.Sprintf("-warmup=%g", *warmup), fmt.Sprintf("-duration=%g", *duration))
	cl.Stdout, cl.Stderr = os.Stdout, os.Stderr
	return cl.Run()
}
