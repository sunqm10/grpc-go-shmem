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
	shmsc "google.golang.org/grpc/plugin/shmsc"
)

const settingsChildEnv = "SHMSC_SETTINGS_CHILD"

// TestSettingsDefaults checks the process defaults are the SHM/H2-1 profile.
// Skipped when the test process itself carries SHM_* overrides.
func TestSettingsDefaults(t *testing.T) {
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "SHM_") {
			t.Skipf("SHM_* variable set in the test environment: %s", kv)
		}
	}
	s := shmsc.CurrentSettings()
	if s.StreamWindow != 32<<20 || s.ConnWindow != 1<<31-1 || s.MaxFrame != 1<<24-1 {
		t.Errorf("windows/frame = %d/%d/%d, want 32 MiB / 2^31-1 / 2^24-1", s.StreamWindow, s.ConnWindow, s.MaxFrame)
	}
	if s.SpinIterations != 0 {
		t.Errorf("SpinIterations = %d, want 0 (no spin by default)", s.SpinIterations)
	}
	if s.DeclaredMaxStreams != 0 {
		t.Errorf("DeclaredMaxStreams = %d, want 0 (listeners declare no per-connection limit)", s.DeclaredMaxStreams)
	}
	if !s.InSHMH2Profile || len(s.AppliedEnv) != 0 || len(s.EnvErrors) != 0 {
		t.Errorf("defaults: InSHMH2Profile=%v AppliedEnv=%v EnvErrors=%v", s.InSHMH2Profile, s.AppliedEnv, s.EnvErrors)
	}
}

// runSettingsChild re-runs this test binary with extra environment and
// returns the child's CurrentSettings, because the variables are read once
// at package initialisation.
func runSettingsChild(t *testing.T, env ...string) shmsc.Settings {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSettingsChild$", "-test.count=1")
	cmd.Env = append(append([]string{}, os.Environ()...), append(env, settingsChildEnv+"=1")...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
	for _, line := range strings.Split(string(out), "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "SETTINGS "); ok {
			var s shmsc.Settings
			if err := json.Unmarshal([]byte(rest), &s); err != nil {
				t.Fatalf("decoding child settings: %v", err)
			}
			return s
		}
	}
	t.Fatalf("child printed no settings:\n%s", out)
	return shmsc.Settings{}
}

// TestSettingsChild is the child side of the env tests. With frame16k-style
// settings it also runs RPCs larger than the frame cap end to end.
func TestSettingsChild(t *testing.T) {
	if os.Getenv(settingsChildEnv) == "" {
		t.Skip("child helper")
	}
	b, _ := json.Marshal(shmsc.CurrentSettings())
	fmt.Printf("SETTINGS %s\n", b)

	name := fmt.Sprintf("shmsc_envchild_%d", time.Now().UnixNano())
	lis, err := shmsc.Listen(name)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer lis.Close()
	stop := benchmark.StartServer(benchmark.ServerInfo{Type: "protobuf", Listener: lis})
	defer stop()
	conn, err := grpc.NewClient(shmsc.Name+":///"+name, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer conn.Close()
	for _, sz := range []int{1, 16384, 65536, 1 << 20} {
		unaryOnce(t, conn, sz)
	}
}

func TestSettingsFromEnvironment(t *testing.T) {
	s := runSettingsChild(t, "SHM_SPIN_ITERS=2000", "SHM_MAX_FRAME_SIZE=16384")
	if s.SpinIterations != 2000 || s.MaxFrame != 16384 {
		t.Errorf("SpinIterations=%d MaxFrame=%d, want 2000 / 16384", s.SpinIterations, s.MaxFrame)
	}
	if s.AppliedEnv["SHM_SPIN_ITERS"] != "2000" || s.AppliedEnv["SHM_MAX_FRAME_SIZE"] != "16384" {
		t.Errorf("AppliedEnv = %v", s.AppliedEnv)
	}
	if s.InSHMH2Profile || len(s.OutOfProfileReasons) == 0 {
		t.Errorf("a 16 KiB frame cap must be reported outside the SHM/H2-1 profile: %+v", s)
	}

	// Clamping is reported as the value in effect.
	s = runSettingsChild(t, "SHM_SPIN_ITERS=999999999")
	if s.SpinIterations != s.SpinLimit || s.AppliedEnv["SHM_SPIN_ITERS"] != fmt.Sprint(s.SpinLimit) {
		t.Errorf("clamped spin: SpinIterations=%d SpinLimit=%d AppliedEnv=%v", s.SpinIterations, s.SpinLimit, s.AppliedEnv)
	}

	// Unparseable values are not applied and are reported.
	s = runSettingsChild(t, "SHM_SPIN_ITERS=lots", "SHM_MAX_FRAME_SIZE=-1")
	if s.SpinIterations != 0 || s.MaxFrame != 1<<24-1 || len(s.EnvErrors) != 2 {
		t.Errorf("invalid env: SpinIterations=%d MaxFrame=%d EnvErrors=%v", s.SpinIterations, s.MaxFrame, s.EnvErrors)
	}
}
