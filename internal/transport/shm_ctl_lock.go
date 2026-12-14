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

package transport

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// ctlLockGates holds one in-process gate per control segment name: a
// channel with capacity 1 whose slot is held while a dialer of this
// process holds, or waits for, that control segment's exchange lock.
var ctlLockGates sync.Map // ctlName -> chan struct{}

// ctlFileLockPolls counts the waits of acquireControlFileLock for a file
// lock held by someone else (for tests).
var ctlFileLockPolls atomic.Int64

// acquireControlLock acquires the exchange lock of the named control
// segment (see acquireControlFileLock). The dialers of one process first
// queue on an in-process gate, in FIFO order, so that only one of them at
// a time waits for the OS file lock. Without the gate every dialer polls
// the file lock and a hand-off between two dialers of the same process
// costs up to one poll interval; with it the hand-off is immediate and
// only contention with other processes is polled. The returned release
// function is idempotent.
func acquireControlLock(ctx context.Context, ctlName string) (func(), error) {
	g, _ := ctlLockGates.LoadOrStore(ctlName, make(chan struct{}, 1))
	gate := g.(chan struct{})
	select {
	case gate <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("shm: control lock %q: %w", ctlName, ctx.Err())
	}
	releaseFile, err := acquireControlFileLock(ctx, ctlName)
	if err != nil {
		<-gate
		return nil, err
	}
	var released atomic.Bool
	return func() {
		if released.Swap(true) {
			return
		}
		releaseFile()
		<-gate
	}, nil
}
