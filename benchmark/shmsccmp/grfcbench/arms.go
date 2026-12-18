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
	"fmt"
	"net"
	"os"
	"path/filepath"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/experimental/shm"
	"google.golang.org/grpc/internal/transport"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

// Transports, as they appear in the results' "transport" field. The two SHM
// implementations share "shm" and are told apart by shm_impl.
const (
	transportSHM = "shm"
	transportUDS = "uds"
)

// SHM implementations.
const (
	implPlugin = "plugin" // plugin/shmsc: the headline
	implMono   = "mono"   // in-tree internal/transport via experimental/shm: reference only
)

// Concurrency models (gRFC G3 contract).
const (
	// modelMultiplexed: one client, one connection, N concurrent calls; SHM
	// single-stream mode off. Above the per-connection stream limit (100 in
	// the equal arm, none by default in Go) the excess calls queue for a
	// stream slot.
	modelMultiplexed = "multiplexed"
	// modelClients: N clients in one client process, each with its own
	// ClientConn and connection and one call in flight; SHM single-stream
	// mode on (its valid use). UDS also uses one connection per client.
	modelClients = "clients"
)

// Arms.
const (
	// armDefault: library defaults on both transports.
	armDefault = "default"
	// armEqual: SHM at its SHM/H2-1 profile values (it has no other
	// configuration); UDS's grpc-go options set to the same values where
	// grpc-go can express them; both transports limited to
	// equalStreamsPerConn streams per connection.
	armEqual = "equal"
)

// SHM/H2-1 profile values (gRFC G3, "Connection preface and profile").
const (
	profileStreamWindow = 32 << 20
	profileConnWindow   = 1<<31 - 1
	profileMaxFrame     = 1<<24 - 1
	profileHPACKTable   = 4096
	// contractStreamsPerConn: the shared contract skips multiplexed streaming
	// above this concurrency because a streaming call holds its stream for the
	// whole run and the equal arm (and .NET's SHM transport and Kestrel by
	// default) limit a connection to 100 streams.
	contractStreamsPerConn = 100
	// equalStreamsPerConn is the per-connection stream limit of the equal arm,
	// on both transports (decision D2): SHM declares it in every data segment
	// (shmsc.ListenOptions.MaxStreams) and the server enforces it; UDS
	// advertises it with SETTINGS_MAX_CONCURRENT_STREAMS. The default arm keeps
	// library defaults: grpc-go and Go's SHM declare no limit.
	equalStreamsPerConn = 100
)

// maxMessageBytes is the gRPC message size limit on both sides, both
// transports (the same value the .NET harness uses).
const maxMessageBytes = 512 << 20

// clientsRingHighConcurrency is the SHM ring per direction for the clients
// model at 100 and 1000 clients (the default 64 MiB x 2 per connection would
// need 128 GiB at 1000).
const clientsRingHighConcurrency = 1 << 20

// connections returns how many ClientConns a cell uses.
func connections(model string, concurrency int) int {
	if model == modelClients {
		return concurrency
	}
	return 1
}

// singleStream reports whether SHM connections of this cell are opened in
// single-stream mode.
func singleStream(transportName, model string) bool {
	return transportName == transportSHM && model == modelClients
}

// ringBytes is the SHM ring size per direction for a cell; 0 means the
// implementation default (64 MiB).
func ringBytes(transportName, model string, concurrency int) uint64 {
	if transportName == transportSHM && model == modelClients && concurrency >= 100 {
		return clientsRingHighConcurrency
	}
	return 0
}

// effectiveRingBytes is ringBytes with the default filled in, for the record.
func effectiveRingBytes(transportName, model string, concurrency int) uint64 {
	if transportName != transportSHM {
		return 0
	}
	if r := ringBytes(transportName, model, concurrency); r != 0 {
		return r
	}
	return 64 << 20
}

// validateCell refuses configurations the contract forbids. Single-stream
// mode on one connection with more than one call in flight is not a valid
// use of the mode; it would produce numbers that cannot be cited.
func validateCell(c cellConfig) error {
	switch c.Model {
	case modelMultiplexed, modelClients:
	default:
		return fmt.Errorf("unknown concurrency model %q", c.Model)
	}
	switch c.Arm {
	case armDefault, armEqual:
	default:
		return fmt.Errorf("unknown arm %q", c.Arm)
	}
	if c.Transport == transportSHM && c.Impl != implPlugin && c.Impl != implMono {
		return fmt.Errorf("unknown SHM implementation %q", c.Impl)
	}
	conns := connections(c.Model, c.Concurrency)
	perConn := c.Concurrency / conns
	if singleStream(c.Transport, c.Model) && perConn > 1 {
		return fmt.Errorf("refusing single-stream SHM with %d calls on one connection", perConn)
	}
	if c.Model == modelMultiplexed && c.Workload == "streaming" && c.Concurrency > contractStreamsPerConn {
		return fmt.Errorf("multiplexed streaming at concurrency %d is not part of the contract (skipped above %d)", c.Concurrency, contractStreamsPerConn)
	}
	return nil
}

// serverOptions returns the grpc server options for a transport and arm.
// The window options align UDS with the SHM/H2-1 profile and are set on UDS
// only: the SHM transports do not apply them (the profile fixes the windows
// on both peers). The equal arm's stream limit applies to both transports;
// for SHM the listener also declares it in the data segment (see listen),
// because the server option alone cannot reach SHM clients.
func serverOptions(transportName, arm string) []grpc.ServerOption {
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxSendMsgSize(maxMessageBytes),
	}
	if arm == armEqual {
		opts = append(opts, grpc.MaxConcurrentStreams(equalStreamsPerConn))
	}
	if transportName == transportUDS && arm == armEqual {
		opts = append(opts,
			grpc.InitialWindowSize(profileStreamWindow),
			grpc.InitialConnWindowSize(profileConnWindow),
		)
	}
	return opts
}

// shmListenerMaxStreams is the per-connection stream limit an SHM listener
// declares for a cell: equalStreamsPerConn in the equal arm, none (0) in the
// default arm.
func shmListenerMaxStreams(arm string) uint32 {
	if arm == armEqual {
		return equalStreamsPerConn
	}
	return 0
}

// commonDialOptions are the per-arm client options shared by every
// connection of a cell (transport selection is added per connection).
func commonDialOptions(transportName, arm string) []grpc.DialOption {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxMessageBytes),
			grpc.MaxCallSendMsgSize(maxMessageBytes),
		),
	}
	if transportName == transportUDS && arm == armEqual {
		opts = append(opts,
			grpc.WithInitialWindowSize(profileStreamWindow),
			grpc.WithInitialConnWindowSize(profileConnWindow),
		)
	}
	return opts
}

// listen creates the server listener for a cell.
func listen(c cellConfig) (net.Listener, string, func(), error) {
	switch c.Transport {
	case transportSHM:
		ring := ringBytes(c.Transport, c.Model, c.Concurrency)
		cleanup := func() { removeSegment(c.Name) }
		switch c.Impl {
		case implPlugin:
			lis, err := pluginListen(c.Name, ring, shmListenerMaxStreams(c.Arm))
			return lis, c.Name, cleanup, err
		case implMono:
			// The in-tree listener cannot declare a stream limit; the mono
			// reference runs concurrency 1 and 10 only, below it.
			cfg := shm.DefaultListenerConfig()
			if ring != 0 {
				cfg.RingSize = ring
				cfg.SegmentSize = 2 * ring
			}
			lis, err := shm.NewListener(c.Name, cfg)
			return lis, c.Name, cleanup, err
		}
		return nil, "", nil, fmt.Errorf("unknown SHM implementation %q", c.Impl)
	case transportUDS:
		path := udsPath(c.Name)
		os.Remove(path)
		lis, err := net.Listen("unix", path)
		return lis, path, func() { os.Remove(path) }, err
	}
	return nil, "", nil, fmt.Errorf("unknown transport %q", c.Transport)
}

// dial opens one ClientConn of a cell to addr (segment name or socket path).
// Each call builds its own resolver, so ClientConns never share one.
func dial(c cellConfig, addr string, extra ...grpc.DialOption) (*grpc.ClientConn, error) {
	opts := append(commonDialOptions(c.Transport, c.Arm), extra...)
	single := singleStream(c.Transport, c.Model)
	switch c.Transport {
	case transportSHM:
		switch c.Impl {
		case implPlugin:
			a := resolver.Address{Addr: addr, TransportType: pluginName()}
			if single {
				a = pluginSingleStream(a)
			}
			r := manual.NewBuilderWithScheme("grfc")
			r.InitialState(resolver.State{Addresses: []resolver.Address{a}})
			return grpc.NewClient("grfc:///"+addr, append(opts, grpc.WithResolvers(r))...)
		case implMono:
			cfg := shm.DefaultConfig()
			cfg.DialOptions = transport.DefaultDialOptions()
			cfg.SingleStreamMode = single
			// No silent TCP fallback: a cell must measure SHM or fail.
			cfg.FallbackEnabled = false
			cfg.AllowMixedTransport = false
			return grpc.NewClient("shm://"+addr, append(opts, shm.WithTransportConfig(cfg))...)
		}
		return nil, fmt.Errorf("unknown SHM implementation %q", c.Impl)
	case transportUDS:
		// Single-colon form: an absolute Windows path has a drive letter
		// that the "unix://" authority form would parse as a port.
		return grpc.NewClient("unix:"+addr, opts...)
	}
	return nil, fmt.Errorf("unknown transport %q", c.Transport)
}

func udsPath(name string) string { return filepath.Join(os.TempDir(), name+".sock") }

// removeSegment unlinks every file of an SHM listener: control segment, its
// lock, and one data segment per accepted connection. The transports remove
// them on a clean shutdown; this is for interrupted runs.
func removeSegment(name string) {
	for _, dir := range []string{"/dev/shm", os.TempDir()} {
		matches, _ := filepath.Glob(filepath.Join(dir, "grpc_shm_"+name+"*"))
		for _, m := range matches {
			os.Remove(m)
		}
	}
}

// leftoverSegments lists SHM files left by this harness (names carry the
// "grfc_" prefix).
func leftoverSegments() []string {
	var out []string
	for _, dir := range []string{"/dev/shm", os.TempDir()} {
		m, _ := filepath.Glob(filepath.Join(dir, "grpc_shm_grfc_*"))
		out = append(out, m...)
	}
	return out
}
