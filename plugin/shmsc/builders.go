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

package shmsc

import (
	"context"
	"fmt"
	"net"

	transportclient "google.golang.org/grpc/experimental/transport/client"
	transportserver "google.golang.org/grpc/experimental/transport/server"
	"google.golang.org/grpc/plugin/shmsc/internal/engine"
	"google.golang.org/grpc/resolver"
)

// clientBuilder is the D1 client transport Builder for the self-contained SHM
// transport. grpc-go selects it when a resolver.Address carries
// TransportType == Name; it dials the segment named by addr.Addr.
type clientBuilder struct{}

func (clientBuilder) Build(connectCtx, _ context.Context, addr resolver.Address, opts transportclient.BuildOptions) (transportclient.ClientTransport, error) {
	return engine.DialClient(connectCtx, addr.Addr, isSingleStream(addr), opts)
}

// singleStreamKey is the resolver.Address attribute key for single-stream mode.
type singleStreamKey struct{}

// WithSingleStream returns a copy of addr that asks the shmsc transport to open
// its connection in single-stream mode: the CONNECT request sets bit 0 of its
// flags, declaring that the connection carries at most one stream at a time
// (MaxStreams 1), and both peers take the inline write paths that assumption
// allows.
//
// Single-stream mode is only correct when the application never has more than
// one RPC in flight on the connection, e.g. one ClientConn per worker issuing
// calls one at a time. Use it per address from a resolver (or a manual
// resolver); the default is multiplexed mode.
func WithSingleStream(addr resolver.Address) resolver.Address {
	addr.Attributes = addr.Attributes.WithValue(singleStreamKey{}, true)
	return addr
}

func isSingleStream(addr resolver.Address) bool {
	v, _ := addr.Attributes.Value(singleStreamKey{}).(bool)
	return v
}

// serverBuilder is the D1 server transport Builder. It adopts the server
// transport carried by an accepted shared-memory connection (see Listener).
type serverBuilder struct{}

func (serverBuilder) Build(conn net.Conn, opts transportserver.BuildOptions) (transportserver.ServerTransport, error) {
	return engine.BuildServer(conn, opts)
}

func init() {
	transportclient.Register(Name, clientBuilder{})
	transportserver.Register(Name, serverBuilder{})
}

// Listener wraps a shared-memory net.Listener so grpc-go routes its accepted
// connections to this plugin's server Builder. grpc-go's server dispatch selects
// a registered server Builder by the accepted connection's TransportType(); this
// wrapper tags each connection with TransportType() == Name and exposes the
// underlying connection via Unwrap so the engine's server Builder can recover it.
//
// Usage: grpcServer.Serve(shmsc.NewListener(shmListener)).
type Listener struct {
	net.Listener
}

// NewListener wraps a shared-memory net.Listener so its connections are tagged
// for the shmsc server Builder.
func NewListener(inner net.Listener) *Listener {
	return &Listener{Listener: inner}
}

// Listen creates a shared-memory listener for the given segment name and wraps
// it so grpc-go's server dispatch routes accepted connections to this plugin's
// server Builder. Pass the result to grpc.Server.Serve.
func Listen(name string) (net.Listener, error) {
	return ListenWithOptions(name, ListenOptions{})
}

// ListenOptions configures ListenWithOptions. The zero value selects the
// defaults, so ListenWithOptions(name, ListenOptions{}) is Listen(name).
type ListenOptions struct {
	// RingSize is the capacity in bytes of each of the two rings
	// (client-to-server and server-to-client) of every connection this
	// listener accepts. It must be a power of two of at least 4096. Zero
	// selects the default, 64 MiB.
	//
	// The data segment of each connection holds both rings, so its size is
	// about 2 x RingSize; with the default that is 128 MiB per connection.
	// Servers that expect many concurrent connections should choose a smaller
	// ring. Messages larger than the ring are still carried (they are written
	// in chunks), but a smaller ring bounds how much can be in flight.
	RingSize uint64

	// MaxStreams is the per-connection concurrent stream limit this listener
	// declares in the data segment of every connection it accepts (gRFC G3:
	// the segment's MaxStreams). The client reads it at connect time and
	// queues calls above it, as an HTTP/2 client does for
	// SETTINGS_MAX_CONCURRENT_STREAMS; the server enforces it. Zero declares
	// no limit (the default). A server that also sets
	// grpc.MaxConcurrentStreams should use the same value: that option
	// alone cannot reach SHM clients, which would then see refused streams.
	MaxStreams uint32
}

// ListenWithOptions is Listen with explicit options.
func ListenWithOptions(name string, opts ListenOptions) (net.Listener, error) {
	ring := opts.RingSize
	if ring == 0 {
		ring = engine.DefaultRingASize
	}
	if ring < engine.MinRingCapacity || !engine.IsPowerOfTwo(ring) {
		return nil, fmt.Errorf("shmsc: RingSize %d must be a power of two of at least %d", ring, engine.MinRingCapacity)
	}
	lis, err := engine.NewShmListener(&engine.ShmAddr{Name: name}, 2*ring, ring, ring)
	if err != nil {
		return nil, err
	}
	if opts.MaxStreams > 0 {
		lis.SetMaxStreams(opts.MaxStreams)
	}
	return NewListener(lis), nil
}

// Accept accepts the next connection and tags it with the shmsc transport type.
func (l *Listener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return taggedConn{Conn: c}, nil
}

// taggedConn tags a shared-memory connection with the shmsc transport type and
// exposes the underlying connection via Unwrap.
type taggedConn struct {
	net.Conn
}

// TransportType reports the transport type grpc-go's server dispatch matches
// against the registered server Builder.
func (taggedConn) TransportType() string { return Name }

// Unwrap returns the underlying shared-memory connection so the engine's server
// Builder can recover the carried server transport.
func (c taggedConn) Unwrap() net.Conn { return c.Conn }
