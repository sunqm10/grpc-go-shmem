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

// Regression coverage for spurious "max concurrent streams exceeded"
// refusals by the shared-memory server, found when running the stock
// benchmark/benchmain harness over SHM.
//
// benchmain configures the server with MaxConcurrentStreams(N+1) and drives
// it with N concurrent callers. The SHM server removed a finished stream
// from its active set only AFTER the TRAILERS frame was on the ring, so a
// client that saw TRAILERS, released its stream quota and opened the next
// stream could reach handleHeaders while the old stream was still counted;
// the new stream was then refused (codes.Unavailable). Before the fix a
// 5-second run at N=8 failed in 5 of 6 attempts. The HTTP/2 server does not
// have this problem because loopy deletes the stream in the trailer's
// onWrite hook, before the bytes are written; the SHM server now does the
// same.

package shmsccmp

import (
	"testing"
	"time"

	"google.golang.org/grpc"
)

const (
	streamLimitConcurrency = 8
	streamLimitDuration    = 4 * time.Second
)

// streamLimitServerOpts reproduces benchmain's server configuration: one
// stream of headroom over the number of concurrent callers.
func streamLimitServerOpts() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.MaxConcurrentStreams(streamLimitConcurrency + 1)}
}

func TestStreamLimitMonoNoSpuriousRefusal(t *testing.T) {
	client := newMonoClient(t, streamLimitServerOpts()...)
	ops, err := driveConcurrentUnary(t, client, 1024, streamLimitConcurrency, streamLimitDuration)
	if err != nil {
		t.Fatalf("concurrent unary under MaxConcurrentStreams(%d) failed after %d ops: %v",
			streamLimitConcurrency+1, ops, err)
	}
	t.Logf("%d ops completed with no error", ops)
}

func TestStreamLimitPluginNoSpuriousRefusal(t *testing.T) {
	client := newPluginClient(t, streamLimitServerOpts()...)
	ops, err := driveConcurrentUnary(t, client, 1024, streamLimitConcurrency, streamLimitDuration)
	if err != nil {
		t.Fatalf("concurrent unary under MaxConcurrentStreams(%d) failed after %d ops: %v",
			streamLimitConcurrency+1, ops, err)
	}
	t.Logf("%d ops completed with no error", ops)
}
