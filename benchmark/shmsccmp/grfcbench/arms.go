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

// benchMaxMsg is the maximum gRPC message size allowed, sized well above the
// largest payload in the contract sweep (4 MiB).
const benchMaxMsg = 64 * 1024 * 1024

// Transport identifiers as they appear in the results.json "transport"
// field. The two SHM implementations share the "shm" transport value and are
// distinguished by the separate shm_impl field, because they are two
// implementations of one transport rather than two transports.
const (
	transportSHM = "shm"
	transportUDS = "uds"
	transportTCP = "tcp"
)

// SHM implementation identifiers ("shm_impl" in the output).
const (
	implMono   = "mono"   // in-tree: internal/transport via experimental/shm
	implPlugin = "plugin" // self-contained: plugin/shmsc
)

// profile captures the "fair" vs "tuned" config arms from the shared
// benchmark contract.
//
// These mirror the semantics already established by
// benchmark/shmemtcp's BENCH_PROFILE=fair-default / shm-tuned, so numbers
// produced here are comparable with the existing in-process suite:
//
//   - fair:  every transport runs HTTP/2's spec-default 65535-byte initial
//     window and a 16384-byte max DATA frame. SHM is held to the same
//     flow-control cadence as TCP/UDS, so the comparison isolates
//     transport mechanics rather than flow-control headroom.
//   - tuned: every transport keeps its own defaults. SHM keeps its
//     production 32 MiB window and RFC-max frame; TCP/UDS keep gRPC's
//     BDP-estimated windows. This is the "as shipped" comparison.
type profile struct {
	name string

	// initialWindow / initialConnWindow, when > 0, are applied to every
	// arm (client and server). Zero means "leave each transport at its
	// own default".
	initialWindow     int32
	initialConnWindow int32

	// maxFrame, when > 0, caps the SHM producer's DATA frame body so it
	// matches the HTTP/2 default that TCP and UDS already use.
	maxFrame int
}

func profileByName(name string) (profile, error) {
	switch name {
	case "fair":
		return profile{
			name:              "fair",
			initialWindow:     65535,
			initialConnWindow: 65535,
			maxFrame:          16384,
		}, nil
	case "tuned":
		return profile{name: "tuned"}, nil
	default:
		return profile{}, fmt.Errorf("unknown arm %q (want fair|tuned)", name)
	}
}

// applyProcessGlobals installs the profile's SHM flow-control overrides.
//
// The SHM knobs are process-global and are captured when a transport is
// constructed, so this MUST run in both the client and the server process
// before any connection is made. Each process therefore parses the arm from
// its own flags and calls this during startup.
func (p profile) applyProcessGlobals() {
	if p.initialWindow > 0 {
		transport.ConfigureShmFlowControlForBench(int(p.initialWindow))
	}
	if p.maxFrame > 0 {
		transport.ConfigureShmMaxFrameSizeForBench(p.maxFrame)
	}
}

// dialOpts returns the dial options for the given transport under this
// profile. The window overrides are applied symmetrically to every arm so
// neither side gets tuning the other cannot express.
func (p profile) dialOpts() []grpc.DialOption {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(benchMaxMsg),
			grpc.MaxCallSendMsgSize(benchMaxMsg),
		),
	}
	if p.initialWindow > 0 {
		opts = append(opts,
			grpc.WithInitialWindowSize(p.initialWindow),
			grpc.WithInitialConnWindowSize(p.initialConnWindow),
		)
	}
	return opts
}

func (p profile) serverOpts() []grpc.ServerOption {
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(benchMaxMsg),
		grpc.MaxSendMsgSize(benchMaxMsg),
	}
	if p.initialWindow > 0 {
		opts = append(opts,
			grpc.InitialWindowSize(p.initialWindow),
			grpc.InitialConnWindowSize(p.initialConnWindow),
		)
	}
	return opts
}

// geometry describes the flow-control and segment geometry actually in
// effect, for the ring_bytes / stream_window_bytes / max_frame_bytes fields
// of the result record.
type geometry struct {
	ringBytes         uint64
	streamWindowBytes int64
	maxFrameBytes     int
}

// effectiveGeometry reports the geometry in force for a transport under a
// profile. The SHM defaults are read from the transport package so this does
// not drift if the production defaults change.
func effectiveGeometry(tr string, p profile) geometry {
	g := geometry{}
	if tr == transportSHM {
		g.ringBytes = transport.DefaultRingASize
	}
	switch {
	case p.initialWindow > 0:
		// fair: every transport pinned to the same window / frame size.
		g.streamWindowBytes = int64(p.initialWindow)
		g.maxFrameBytes = p.maxFrame
	case tr == transportSHM:
		// tuned SHM: production 32 MiB window, RFC-max DATA frame.
		g.streamWindowBytes = shmDefaultWindowBytes
		g.maxFrameBytes = shmDefaultMaxFrameBytes
	default:
		// tuned TCP/UDS: gRPC's HTTP/2 default initial window, which the
		// BDP estimator then grows at runtime. Report the starting value.
		g.streamWindowBytes = 65535
		g.maxFrameBytes = 16384
	}
	return g
}

// These mirror the production SHM defaults restored by
// transport.ResetShmFlowControlForBench (32 MiB window, RFC-max frame).
// They are duplicated as constants because the transport package does not
// export the variables themselves.
const (
	shmDefaultWindowBytes   = 32 * 1024 * 1024
	shmDefaultMaxFrameBytes = 1<<24 - 1
)

// endpoint is a rendezvous address produced by the server process and handed
// to the client process over the control channel.
type endpoint struct {
	// addr is the segment name for SHM, the socket path for UDS, or the
	// host:port for TCP.
	addr string
}

// listen creates the server-side listener for the given transport.
//
// For SHM and UDS the caller supplies the rendezvous name so the parent can
// choose it up front; for TCP the kernel assigns a port and the resulting
// address is returned in the endpoint.
func listen(tr, impl, name string) (net.Listener, endpoint, func(), error) {
	switch tr {
	case transportSHM:
		switch impl {
		case implMono:
			lis, err := shm.NewListener(name, nil)
			if err != nil {
				return nil, endpoint{}, nil, fmt.Errorf("shm.NewListener: %w", err)
			}
			return lis, endpoint{addr: name}, func() { removeSegment(name) }, nil
		case implPlugin:
			lis, err := pluginListen(name)
			if err != nil {
				return nil, endpoint{}, nil, fmt.Errorf("shmsc.Listen: %w", err)
			}
			return lis, endpoint{addr: name}, func() { removeSegment(name) }, nil
		default:
			return nil, endpoint{}, nil, fmt.Errorf("unknown shm impl %q", impl)
		}

	case transportUDS:
		path := udsPath(name)
		lis, err := net.Listen("unix", path)
		if err != nil {
			return nil, endpoint{}, nil, fmt.Errorf("net.Listen(unix): %w", err)
		}
		return lis, endpoint{addr: path}, func() { os.Remove(path) }, nil

	case transportTCP:
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, endpoint{}, nil, fmt.Errorf("net.Listen(tcp): %w", err)
		}
		return lis, endpoint{addr: lis.Addr().String()}, func() {}, nil

	default:
		return nil, endpoint{}, nil, fmt.Errorf("unknown transport %q", tr)
	}
}

// dial builds the client connection for the given transport and endpoint.
func dial(tr, impl string, ep endpoint, p profile) (*grpc.ClientConn, error) {
	opts := p.dialOpts()
	switch tr {
	case transportSHM:
		switch impl {
		case implMono:
			return grpc.NewClient("shm://"+ep.addr, append(opts, shm.WithTransport())...)
		case implPlugin:
			r := manual.NewBuilderWithScheme("grfcbench")
			r.InitialState(resolver.State{
				Addresses: []resolver.Address{{Addr: ep.addr, TransportType: pluginName()}},
			})
			return grpc.NewClient("grfcbench:///"+ep.addr, append(opts, grpc.WithResolvers(r))...)
		default:
			return nil, fmt.Errorf("unknown shm impl %q", impl)
		}

	case transportUDS:
		// Single-colon "unix:" form: on Windows the absolute path carries
		// a drive letter, and the "unix://" authority form would parse the
		// text after the drive colon as a port.
		return grpc.NewClient("unix:"+ep.addr, opts...)

	case transportTCP:
		return grpc.NewClient(ep.addr, opts...)

	default:
		return nil, fmt.Errorf("unknown transport %q", tr)
	}
}

// udsPath returns a filesystem path for a unix socket rendezvous.
//
// The socket deliberately lives in the OS temp dir rather than /dev/shm so
// that nothing about the UDS baseline is shared-memory backed.
func udsPath(name string) string {
	return filepath.Join(os.TempDir(), name+".sock")
}

// removeSegment best-effort unlinks a rendezvous name's backing files.
//
// A listener does not own just one segment. It also creates a control
// segment ("<name>_ctl") and one full-size data segment per accepted
// connection ("<name>_conn_<N>"), plus lock and fd-passing sidecars. On a
// clean shutdown the transport unlinks all of them, but the matrix driver
// kills cells that exceed their time budget, and a killed cell would
// otherwise strand a 134 MiB file per connection. Globbing the prefix
// catches every sibling.
//
// Both candidate directories are tried: Linux prefers /dev/shm and falls
// back to TempDir, Windows always uses TempDir.
//
// This is safe only because rendezvous names are unique per cell (they carry
// a nanosecond timestamp), so the glob cannot match another run's segments.
func removeSegment(name string) {
	for _, dir := range []string{"/dev/shm", os.TempDir()} {
		base := filepath.Join(dir, "grpc_shm_"+name)
		os.Remove(base)
		matches, err := filepath.Glob(base + "*")
		if err != nil {
			continue
		}
		for _, m := range matches {
			os.Remove(m)
		}
	}
}
