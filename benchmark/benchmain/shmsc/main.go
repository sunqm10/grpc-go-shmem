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

// Command shmsc is the stock benchmain benchmark with one more -transport
// value, "shmsc": the out-of-tree shared-memory transport plugin
// (google.golang.org/grpc/plugin/shmsc). Every flag, workload and statistic
// is benchmain's; only the transport is added.
//
// Connection model. benchmain opens -connections ClientConns with
// -maxConcurrentCalls calls each. With exactly one call per connection (the
// "clients" model) each shmsc connection is opened in single-stream mode,
// its valid use; otherwise connections are multiplexed. A single-stream
// connection carrying more than one call is never configured.
//
// Ring size. Each connection's data segment holds two rings. The default
// (64 MiB per ring) is used up to 99 connections; from 100 connections the
// rings are 1 MiB, as in the gRFC G3 benchmark contract (1000 connections at
// the default would need 128 GiB). -shmscRingBytes overrides both.
package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark/benchmain/internal/harness"
	"google.golang.org/grpc/benchmark/stats"
	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

var ringBytes = flag.Uint64("shmscRingBytes", 0, "If > 0, the shmsc ring size per direction; default 64 MiB below 100 connections, 1 MiB from 100")

func ringFor(bf stats.Features) uint64 {
	if *ringBytes > 0 {
		return *ringBytes
	}
	if bf.Connections >= 100 {
		return 1 << 20
	}
	return 0 // plugin default
}

func main() {
	harness.RegisterTransport(shmsc.Name, harness.Transport{
		Listen: func(bf stats.Features) (net.Listener, func(), error) {
			name := fmt.Sprintf("benchmain_shmsc_%d", time.Now().UnixNano())
			lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: ringFor(bf)})
			if err != nil {
				return nil, nil, err
			}
			cleanup := func() { removeSegments(name) }
			return &namedListener{Listener: lis, name: name}, cleanup, nil
		},
		Dial: func(bf stats.Features, lis net.Listener, cn int) (string, []grpc.DialOption, error) {
			name := lis.(*namedListener).name
			addr := resolver.Address{Addr: name, TransportType: shmsc.Name}
			if bf.MaxConcurrentCalls == 1 {
				addr = shmsc.WithSingleStream(addr)
			}
			// One manual resolver per ClientConn: a manual resolver serves
			// a single ClientConn.
			scheme := fmt.Sprintf("bmshmsc%d", cn)
			r := manual.NewBuilderWithScheme(scheme)
			r.InitialState(resolver.State{Addresses: []resolver.Address{addr}})
			return scheme + ":///" + name, []grpc.DialOption{grpc.WithResolvers(r)}, nil
		},
	})
	harness.Main()
}

// namedListener carries the segment name from Listen to Dial.
type namedListener struct {
	net.Listener
	name string
}

// removeSegments best-effort unlinks every file of the listener (control
// segment, lock, per-connection data segments). The transport removes them
// on a clean shutdown; this covers an interrupted run.
func removeSegments(name string) {
	for _, dir := range []string{"/dev/shm", os.TempDir()} {
		matches, _ := filepath.Glob(filepath.Join(dir, "grpc_shm_"+name+"*"))
		for _, m := range matches {
			os.Remove(m)
		}
	}
}
