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

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/benchmark"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	shmsc "google.golang.org/grpc/plugin/shmsc"
)

const countersChildEnv = "SHMSC_COUNTERS_CHILD"

// runCountersChild runs TestRuntimeCountersChild in a fresh process (the
// counters are process-wide and SHM_* variables are read at start-up) and
// returns its counters after 50 unary calls of payload bytes each way on a
// listener declaring maxStreams.
func runCountersChild(t *testing.T, payload int, maxStreams uint32, env ...string) shmsc.RuntimeCounters {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRuntimeCountersChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), append(env, countersChildEnv+fmt.Sprintf("=%d,%d", payload, maxStreams))...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child failed: %v\n%s", err, out)
	}
	for _, line := range strings.Split(string(out), "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "COUNTERS "); ok {
			var c shmsc.RuntimeCounters
			if err := json.Unmarshal([]byte(rest), &c); err != nil {
				t.Fatalf("decoding %q: %v", rest, err)
			}
			return c
		}
	}
	t.Fatalf("child printed no COUNTERS line:\n%s", out)
	return shmsc.RuntimeCounters{}
}

// TestRuntimeCountersChild is the child half of TestRuntimeCounters.
func TestRuntimeCountersChild(t *testing.T) {
	spec := os.Getenv(countersChildEnv)
	if spec == "" {
		t.Skip("child process only")
	}
	var payload int
	var maxStreams uint32
	if _, err := fmt.Sscanf(spec, "%d,%d", &payload, &maxStreams); err != nil {
		t.Fatalf("bad %s=%q: %v", countersChildEnv, spec, err)
	}
	name := fmt.Sprintf("shmsc_counters_%d", time.Now().UnixNano())
	lis, err := shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: 8 << 20, MaxStreams: maxStreams})
	if err != nil {
		t.Fatalf("ListenWithOptions: %v", err)
	}
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis})
	defer func() { stop(); lis.Close() }()
	conn, err := grpc.NewClient(shmsc.Name+":///"+name, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()
	c := testpb.NewBenchmarkServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req := &testpb.SimpleRequest{
		ResponseType: testpb.PayloadType_COMPRESSABLE,
		ResponseSize: int32(payload),
		Payload:      benchmark.NewPayload(testpb.PayloadType_COMPRESSABLE, payload),
	}
	for i := 0; i < 50; i++ {
		if _, err := c.UnaryCall(ctx, req); err != nil {
			t.Fatalf("UnaryCall %d: %v", i, err)
		}
	}
	b, _ := json.Marshal(shmsc.CurrentRuntimeCounters())
	fmt.Printf("COUNTERS %s\n", b)
}

// TestRuntimeCounters checks the runtime evidence a benchmark records: the
// largest DATA frame actually received in each direction (the whole message
// under the profile's 2^24-1 frame, at most 16 KiB under
// SHM_MAX_FRAME_SIZE=16384), no BDP activity, no refused streams, and the
// declared stream limit as the client read it.
func TestRuntimeCounters(t *testing.T) {
	const payload = 64 << 10
	// A unary request or response is one LPM: the proto bytes plus a 5-byte
	// prefix, a few bytes more than the payload body.
	t.Run("profile", func(t *testing.T) {
		c := runCountersChild(t, payload, 100)
		for dir, n := range map[string]uint64{"client-to-server": c.MaxDataFrameReceivedClientToServer, "server-to-client": c.MaxDataFrameReceivedServerToClient} {
			if n < payload+5 || n > payload+64 {
				t.Errorf("largest %s DATA frame %d bytes, want one frame per message (%d..%d)", dir, n, payload+5, payload+64)
			}
		}
		if c.BDPPingsSent != 0 || c.BDPUpdatesApplied != 0 {
			t.Errorf("BDP activity: %d PINGs, %d updates; want none", c.BDPPingsSent, c.BDPUpdatesApplied)
		}
		if c.RefusedStreamsSent != 0 || c.RefusedStreamsReceived != 0 {
			t.Errorf("refused streams: %d sent, %d received; want none", c.RefusedStreamsSent, c.RefusedStreamsReceived)
		}
		if c.WindowGrownBytes != 0 || c.PreCreditBytes != 0 {
			t.Errorf("window grown %d, pre-credit %d bytes; want 0 for single-frame messages", c.WindowGrownBytes, c.PreCreditBytes)
		}
		if c.DeclaredMaxStreamsSeen != 100 {
			t.Errorf("client read MaxStreams %d from the segment, want 100", c.DeclaredMaxStreamsSeen)
		}
		t.Logf("%+v", c)
	})
	t.Run("frame16k", func(t *testing.T) {
		c := runCountersChild(t, payload, 0, "SHM_MAX_FRAME_SIZE=16384")
		for dir, n := range map[string]uint64{"client-to-server": c.MaxDataFrameReceivedClientToServer, "server-to-client": c.MaxDataFrameReceivedServerToClient} {
			if n == 0 || n > 16384 {
				t.Errorf("largest %s DATA frame %d bytes under SHM_MAX_FRAME_SIZE=16384, want 1..16384", dir, n)
			}
		}
		t.Logf("%+v", c)
	})
}
