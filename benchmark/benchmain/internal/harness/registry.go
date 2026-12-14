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
	"net"
	"sort"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark/stats"
)

// Transport lets a main outside this module add a transport to the
// benchmark without the root module depending on it. It is how
// benchmark/benchmain/shmsc runs benchmain over the shmsc plugin, which has
// its own go.mod and cannot be imported by the root module.
type Transport struct {
	// Listen creates the server's listener for one benchmark run and a
	// cleanup to call after the server stops.
	Listen func(bf stats.Features) (lis net.Listener, cleanup func(), err error)
	// Dial returns the target and the transport-specific dial options for
	// connection cn (0 <= cn < bf.Connections) to lis. It is called once per
	// connection, so per-connection state (for example a manual resolver,
	// which serves one ClientConn) is safe. The harness adds its common
	// options (credentials, windows, compression) before these.
	Dial func(bf stats.Features, lis net.Listener, cn int) (target string, opts []grpc.DialOption, err error)
}

var registeredTransports = map[string]Transport{}

// RegisterTransport makes name a valid -transport value. It must be called
// before Main. Registering a built-in name or registering twice panics.
func RegisterTransport(name string, t Transport) {
	for _, b := range allTransports {
		if b == name {
			panic("harness: transport " + name + " is built in")
		}
	}
	if _, dup := registeredTransports[name]; dup {
		panic("harness: transport " + name + " registered twice")
	}
	if t.Listen == nil || t.Dial == nil {
		panic("harness: transport " + name + " needs Listen and Dial")
	}
	registeredTransports[name] = t
}

// transportNames lists every valid -transport value.
func transportNames() []string {
	names := append([]string(nil), allTransports...)
	var extra []string
	for n := range registeredTransports {
		extra = append(extra, n)
	}
	sort.Strings(extra)
	return append(names, extra...)
}
