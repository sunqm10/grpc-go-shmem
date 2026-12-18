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

package engine

import (
	"sync"
	"testing"
)

// The client transport's reader starts before the plugin bridge installs
// the close callback, so a GOAWAY or a close can arrive first. The
// notification must then be delivered when the callback is installed, once,
// and the two must not race (the Linux -race run of TestCloseRaceServerStop
// caught notifyClose reading onClose while SetOnClose wrote it, and the
// notification was lost: grpc-go kept picking a closed transport).
func TestNotifyCloseBeforeSetOnClose(t *testing.T) {
	tr := &shmClientTransport{}
	tr.notifyClose()
	calls := 0
	tr.SetOnClose(func(GoAwayInfo) { calls++ })
	if calls != 1 {
		t.Fatalf("callback installed after the close ran %d times, want 1", calls)
	}
	tr.notifyClose()
	if calls != 1 {
		t.Fatalf("a second close notification reached the callback (%d calls)", calls)
	}
}

func TestNotifyCloseConcurrentWithSetOnClose(t *testing.T) {
	for i := 0; i < 1000; i++ {
		tr := &shmClientTransport{}
		var mu sync.Mutex
		calls := 0
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); tr.notifyClose() }()
		go func() {
			defer wg.Done()
			tr.SetOnClose(func(GoAwayInfo) { mu.Lock(); calls++; mu.Unlock() })
		}()
		wg.Wait()
		if calls != 1 {
			t.Fatalf("iteration %d: callback ran %d times, want exactly 1", i, calls)
		}
	}
}
