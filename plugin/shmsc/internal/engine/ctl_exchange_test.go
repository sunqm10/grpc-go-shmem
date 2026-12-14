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

// Tests for the control exchange and its interprocess exchange lock
// (<control path>.lock): concurrent dialers in one process and in several
// processes, the listener never holding the lock, and the lock being released
// after every exchange (success, cancellation, deadline).

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// acceptLoop accepts connections from lis until Accept fails, recording the
// data segment name of every accepted connection. stop closes the listener,
// waits for the loop and closes every accepted connection.
type acceptLoop struct {
	lis   *ShmListener
	mu    sync.Mutex
	conns []*shmConn
	done  chan struct{}
}

func startAcceptLoop(lis *ShmListener) *acceptLoop {
	a := &acceptLoop{lis: lis, done: make(chan struct{})}
	go func() {
		defer close(a.done)
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			a.mu.Lock()
			a.conns = append(a.conns, c.(*shmConn))
			a.mu.Unlock()
		}
	}()
	return a
}

func (a *acceptLoop) segmentNames() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	names := make([]string, 0, len(a.conns))
	for _, c := range a.conns {
		names = append(names, c.segmentName)
	}
	return names
}

func (a *acceptLoop) waitForAccepted(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for len(a.segmentNames()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("listener accepted %d connections, want %d", len(a.segmentNames()), n)
		}
		time.Sleep(time.Millisecond)
	}
}

func (a *acceptLoop) stop() {
	a.lis.Close()
	<-a.done
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, c := range a.conns {
		c.Close()
	}
}

// assertNoSegmentFiles fails if any file of the endpoint (control segment,
// lock file, data segments) is left in the segment directory.
func assertNoSegmentFiles(t *testing.T, name string) {
	t.Helper()
	pattern := generateSegmentPath(name) + "*"
	deadline := time.Now().Add(2 * time.Second)
	for {
		left, _ := filepath.Glob(pattern)
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("files left after the test: %v", left)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// assertCtlRingsIdle checks that both control rings are empty: every CONNECT
// was consumed by the listener and every response was consumed by a client.
func assertCtlRingsIdle(t *testing.T, lis *ShmListener) {
	t.Helper()
	for _, r := range []struct {
		name string
		ring *ShmRing
	}{{"A (requests)", lis.ctlRx}, {"B (responses)", lis.ctlTx}} {
		hdr := r.ring.header()
		if w, rd := hdr.WriteIndex(), hdr.ReadIndex(); w != rd {
			t.Errorf("control ring %s not drained: WriteIdx=%d ReadIdx=%d", r.name, w, rd)
		}
	}
}

// dialSegment dials name and returns the data segment the client was given.
func dialSegment(ctx context.Context, name string) (*shmClientTransport, string, error) {
	ct, err := DialShm(ctx, name, DefaultDialOptions())
	if err != nil {
		return nil, "", err
	}
	return ct, ct.remoteAddr.(*ShmAddr).Name, nil
}

// dialConcurrently releases n dialers at the same instant and returns the data
// segment name each got.
func dialConcurrently(t *testing.T, name string, n int) []string {
	t.Helper()
	var (
		start   = make(chan struct{})
		ready   sync.WaitGroup
		done    sync.WaitGroup
		mu      sync.Mutex
		clients []*shmClientTransport
		names   = make([]string, n)
		errs    = make([]error, n)
	)
	ready.Add(n)
	done.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer done.Done()
			ready.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			ct, seg, err := dialSegment(ctx, name)
			if err != nil {
				errs[i] = err
				return
			}
			names[i] = seg
			mu.Lock()
			clients = append(clients, ct)
			mu.Unlock()
		}(i)
	}
	ready.Wait()
	close(start)
	done.Wait()
	t.Cleanup(func() {
		for _, ct := range clients {
			ct.Close(errors.New("test done"))
		}
	})
	for i, err := range errs {
		if err != nil {
			t.Errorf("dialer %d: %v", i, err)
		}
	}
	return names
}

// assertSameSegmentSets checks that the clients' segments are distinct and
// are exactly the segments the listener accepted: no client took another
// client's ACCEPT.
func assertSameSegmentSets(t *testing.T, clientNames, acceptedNames []string) {
	t.Helper()
	assertDistinctSegments(t, clientNames)
	got := append([]string(nil), clientNames...)
	want := append([]string(nil), acceptedNames...)
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("client segments %v != accepted segments %v", got, want)
	}
}

// assertDistinctSegments fails if two clients were given the same segment.
func assertDistinctSegments(t *testing.T, clientNames []string) {
	t.Helper()
	seen := make(map[string]int)
	for _, n := range clientNames {
		seen[n]++
	}
	for n, c := range seen {
		if c > 1 {
			t.Errorf("data segment %q was given to %d clients", n, c)
		}
	}
}

// TestControlExchangeConcurrentDialsSameInstant releases 32 dialers in one
// process at the same instant against one listener. Each must succeed with
// its own data segment, the segments must be exactly the ones the listener
// accepted (nobody consumed another client's ACCEPT), the control rings must
// be drained afterwards and a later dial must still work.
func TestControlExchangeConcurrentDialsSameInstant(t *testing.T) {
	const n = 32
	name := fmt.Sprintf("shmsc_ctl32_%d", time.Now().UnixNano())
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	acc := startAcceptLoop(lis)
	defer assertNoSegmentFiles(t, name)
	defer acc.stop()

	clientNames := dialConcurrently(t, name, n)
	assertDistinctSegments(t, clientNames)
	acc.waitForAccepted(t, n, 10*time.Second)
	assertSameSegmentSets(t, clientNames, acc.segmentNames())
	assertCtlRingsIdle(t, lis)

	// The control ring is still usable: one more dial succeeds.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ct, seg, err := dialSegment(ctx, name)
	if err != nil {
		t.Fatalf("dial after the concurrent burst: %v", err)
	}
	defer ct.Close(errors.New("test done"))
	acc.waitForAccepted(t, n+1, 10*time.Second)
	assertSameSegmentSets(t, append(clientNames, seg), acc.segmentNames())
	assertCtlRingsIdle(t, lis)
}

// tryControlLock reports whether the exchange lock of name can be taken
// within timeout, releasing it again if so.
func tryControlLock(name string, timeout time.Duration) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	release, err := acquireControlLock(ctx, name+shmControlSuffix)
	if err != nil {
		return time.Since(start), err
	}
	release()
	return time.Since(start), nil
}

// TestControlLockNotHeldByListener checks that a running listener, idle in
// Accept, never holds the exchange lock, both before any client arrived and
// between connections.
func TestControlLockNotHeldByListener(t *testing.T) {
	name := fmt.Sprintf("shmsc_ctlidle_%d", time.Now().UnixNano())
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	acc := startAcceptLoop(lis)
	defer assertNoSegmentFiles(t, name)
	defer acc.stop()
	time.Sleep(20 * time.Millisecond) // let Accept park on the control ring

	// A lock attempt only polls while the lock is held; an immediate grant
	// takes well under one poll interval (5 ms).
	if d, err := tryControlLock(name, 100*time.Millisecond); err != nil {
		t.Fatalf("idle listener: lock not available: %v", err)
	} else if d > 50*time.Millisecond {
		t.Errorf("idle listener: lock took %v", d)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ct, _, err := dialSegment(ctx, name)
	if err != nil {
		t.Fatalf("DialShm: %v", err)
	}
	defer ct.Close(errors.New("test done"))
	acc.waitForAccepted(t, 1, 10*time.Second)
	time.Sleep(20 * time.Millisecond)

	if d, err := tryControlLock(name, 100*time.Millisecond); err != nil {
		t.Fatalf("listener idle after a connection: lock not available: %v", err)
	} else if d > 50*time.Millisecond {
		t.Errorf("listener idle after a connection: lock took %v", d)
	}
}

// TestControlLockReleasedAfterFailedExchange checks that a dialer releases the
// exchange lock when its attempt ends without a response (deadline while
// waiting for ACCEPT, caller cancellation) and that a dialer whose deadline
// expires while waiting for the lock fails without disturbing the holder.
func TestControlLockReleasedAfterFailedExchange(t *testing.T) {
	name := fmt.Sprintf("shmsc_ctlfail_%d", time.Now().UnixNano())
	// No Accept loop: CONNECTs are never answered.
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	defer assertNoSegmentFiles(t, name)
	defer lis.Close()

	t.Run("deadline waiting for response", func(t *testing.T) {
		opts := DefaultDialOptions()
		opts.ConnectTimeout = 200 * time.Millisecond
		if _, err := DialShm(context.Background(), name, opts); err == nil {
			t.Fatal("DialShm succeeded without an Accept loop")
		}
		if _, err := tryControlLock(name, 100*time.Millisecond); err != nil {
			t.Fatalf("lock still held after the dial failed: %v", err)
		}
	})

	t.Run("cancel waiting for response", func(t *testing.T) {
		// The v2 control wire has no request nonce, so after publishing
		// CONNECT the dialer keeps waiting for its response until the
		// setup deadline even when the caller cancels (otherwise the
		// next lock holder would consume the late response). The lock
		// must be free once DialShm has returned.
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(100*time.Millisecond, cancel)
		opts := DefaultDialOptions()
		opts.ConnectTimeout = 500 * time.Millisecond
		start := time.Now()
		if _, err := DialShm(ctx, name, opts); err == nil {
			t.Fatal("DialShm succeeded without an Accept loop")
		}
		t.Logf("cancelled dial returned after %v", time.Since(start))
		if _, err := tryControlLock(name, 100*time.Millisecond); err != nil {
			t.Fatalf("lock still held after the dial was cancelled: %v", err)
		}
	})

	t.Run("deadline waiting for lock", func(t *testing.T) {
		release, err := acquireControlLock(context.Background(), name+shmControlSuffix)
		if err != nil {
			t.Fatalf("acquireControlLock: %v", err)
		}
		opts := DefaultDialOptions()
		opts.ConnectTimeout = 100 * time.Millisecond
		_, err = DialShm(context.Background(), name, opts)
		if err == nil || !strings.Contains(err.Error(), "control lock") {
			t.Errorf("DialShm while the lock is held: err = %v, want a control lock error", err)
		}
		release()
		if _, err := tryControlLock(name, 100*time.Millisecond); err != nil {
			t.Fatalf("lock not available after the holder released it: %v", err)
		}
	})
}

// TestControlLockInProcessHandOff checks that the dialers of one process hand
// the exchange lock to each other directly instead of each polling the OS
// file lock, which costs up to one poll interval (5 ms) per hand-off in a
// burst of dials. With 8 concurrent acquirers and no other process, nobody
// may have to wait on the file lock, and the lock stays exclusive.
func TestControlLockInProcessHandOff(t *testing.T) {
	ctlName := fmt.Sprintf("shmsc_handoff_%d", time.Now().UnixNano()) + shmControlSuffix
	defer removeControlLock(ctlName)
	const n = 8
	polls0 := ctlFileLockPolls.Load()
	var (
		start            = make(chan struct{})
		wg               sync.WaitGroup
		mu               sync.Mutex
		holders, maxHeld int
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			release, err := acquireControlLock(context.Background(), ctlName)
			if err != nil {
				t.Errorf("acquireControlLock: %v", err)
				return
			}
			mu.Lock()
			holders++
			maxHeld = max(maxHeld, holders)
			mu.Unlock()
			time.Sleep(2 * time.Millisecond) // about one control exchange
			mu.Lock()
			holders--
			mu.Unlock()
			release()
		}()
	}
	t0 := time.Now()
	close(start)
	wg.Wait()
	t.Logf("%d in-process acquirers holding the lock ~2 ms each: %v", n, time.Since(t0))
	if maxHeld != 1 {
		t.Errorf("max concurrent holders = %d, want 1", maxHeld)
	}
	if polls := ctlFileLockPolls.Load() - polls0; polls != 0 {
		t.Errorf("dialers of one process waited %d times on the file lock, want 0 (in-process hand-off)", polls)
	}
}

// connectWithoutMapping performs a control exchange like a client that
// receives its ACCEPT and then never maps the data segment (it hangs or
// crashes), and returns the offered segment name.
func connectWithoutMapping(t *testing.T, name string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctlName := name + shmControlSuffix
	ctlSeg, err := OpenSegment(ctlName)
	if err != nil {
		t.Fatalf("OpenSegment: %v", err)
	}
	defer ctlSeg.Close()
	txEv, _ := OpenRingEvents(ctlName, "A")
	rxEv, _ := OpenRingEvents(ctlName, "B")
	defer func() {
		if txEv != nil {
			txEv.Close()
		}
		if rxEv != nil {
			rxEv.Close()
		}
	}()
	release, err := acquireControlLock(ctx, ctlName)
	if err != nil {
		t.Fatalf("acquireControlLock: %v", err)
	}
	defer release()
	tx := NewShmRingFromSegment(ctlSeg.A, ctlSeg.Mem)
	rx := NewShmRingFromSegment(ctlSeg.B, ctlSeg.Mem)
	tx.SetEvents(txEv)
	rx.SetEvents(rxEv)
	if err := writeCtlFrame(ctx, tx, FrameHeader{Type: FrameTypeCONNECT}, encodeConnectRequest(connectRequest{})); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	fh, payload, err := readCtlFrame(ctx, rx)
	if err != nil || fh.Type != FrameTypeACCEPT {
		t.Fatalf("read response: type %v, err %v", fh.Type, err)
	}
	resp, err := decodeConnectResponse(payload)
	if err != nil {
		t.Fatalf("decode ACCEPT: %v", err)
	}
	return resp.segmentName
}

// TestAcceptedClientThatNeverMapsDoesNotBlockNextDial checks that the
// listener keeps answering CONNECTs while an accepted client has not mapped
// its data segment yet: one slow (or dead) client must not delay every other
// client's connection setup by the client-ready timeout. The never-mapped
// segment is released after that timeout.
func TestAcceptedClientThatNeverMapsDoesNotBlockNextDial(t *testing.T) {
	defer func(old time.Duration) { clientReadyTimeout = old }(clientReadyTimeout)
	clientReadyTimeout = 3 * time.Second
	name := fmt.Sprintf("shmsc_slowcl_%d", time.Now().UnixNano())
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	acc := startAcceptLoop(lis)
	defer assertNoSegmentFiles(t, name)
	defer acc.stop()

	stale := connectWithoutMapping(t, name)

	// clientReadyTimeout (3 s here) bounds the wait for the stale client; the
	// next dial must not have to wait it out.
	opts := DefaultDialOptions()
	opts.ConnectTimeout = 2 * time.Second
	start := time.Now()
	ct, err := DialShm(context.Background(), name, opts)
	if err != nil {
		t.Fatalf("dial behind a client that never mapped its segment: %v (after %v)", err, time.Since(start))
	}
	defer ct.Close(errors.New("test done"))
	t.Logf("dial behind a never-mapping client took %v", time.Since(start))
	acc.waitForAccepted(t, 1, 5*time.Second)
	for _, s := range acc.segmentNames() {
		if s == stale {
			t.Errorf("listener accepted the never-mapped segment %q", s)
		}
	}
	deadline := time.Now().Add(clientReadyTimeout + 5*time.Second)
	for SegmentExists(stale) {
		if time.Now().After(deadline) {
			t.Fatalf("never-mapped segment %q not released after the client-ready timeout", stale)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

const (
	xprocEnvChild = "SHMSC_CTL_XPROC_CHILD"
	xprocEnvName  = "SHMSC_CTL_XPROC_NAME"
	xprocEnvGo    = "SHMSC_CTL_XPROC_GO"
	xprocEnvDone  = "SHMSC_CTL_XPROC_DONE"
	xprocPerChild = 8
	xprocChildren = 4
)

// TestControlExchangeMultiProcessSameInstant runs 4 child processes with 8
// dialers each, all released at the same instant by a file appearing, against
// one listener in this process. Every dial must succeed with a distinct data
// segment, and the segments must be exactly the ones the listener accepted.
func TestControlExchangeMultiProcessSameInstant(t *testing.T) {
	if os.Getenv(xprocEnvChild) != "" {
		runControlExchangeChild(t)
		return
	}
	if os.Getenv("GRPC_SHM_HEAVY") == "" {
		t.Skip("multi-process measurement; set GRPC_SHM_HEAVY=1")
	}
	name := fmt.Sprintf("shmsc_ctlxp_%d", time.Now().UnixNano())
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	acc := startAcceptLoop(lis)
	defer assertNoSegmentFiles(t, name)
	defer acc.stop()

	dir := t.TempDir()
	goFile := filepath.Join(dir, "go")
	doneFile := filepath.Join(dir, "done")

	type child struct {
		cmd    *exec.Cmd
		lines  chan string
		waitCh chan error
	}
	children := make([]*child, xprocChildren)
	for i := range children {
		cmd := exec.Command(os.Args[0], "-test.run=^TestControlExchangeMultiProcessSameInstant$", "-test.count=1")
		cmd.Env = append(os.Environ(),
			xprocEnvChild+"=1",
			xprocEnvName+"="+name,
			xprocEnvGo+"="+goFile,
			xprocEnvDone+"="+doneFile,
		)
		cmd.Stderr = os.Stderr
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatalf("start child: %v", err)
		}
		c := &child{cmd: cmd, lines: make(chan string, 64), waitCh: make(chan error, 1)}
		go func() {
			sc := bufio.NewScanner(out)
			for sc.Scan() {
				c.lines <- sc.Text()
			}
			close(c.lines)
			c.waitCh <- cmd.Wait()
		}()
		children[i] = c
	}
	defer func() {
		for _, c := range children {
			c.cmd.Process.Kill()
		}
	}()

	// Wait until every child reports READY (its 8 dialers are parked on the
	// release file), then release them all at once.
	readTimeout := time.After(60 * time.Second)
	nextLine := func(c *child) string {
		select {
		case l, ok := <-c.lines:
			if !ok {
				t.Fatalf("child exited early: %v", <-c.waitCh)
			}
			return l
		case <-readTimeout:
			t.Fatal("timed out waiting for child output")
		}
		return ""
	}
	for _, c := range children {
		for l := nextLine(c); l != "READY"; l = nextLine(c) {
		}
	}
	start := time.Now()
	if err := os.WriteFile(goFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	var clientNames []string
	for _, c := range children {
		for {
			l := nextLine(c)
			if l == "END" {
				break
			}
			if seg, ok := strings.CutPrefix(l, "SEG "); ok {
				clientNames = append(clientNames, seg)
			} else if msg, ok := strings.CutPrefix(l, "ERR "); ok {
				t.Errorf("child dial failed: %s", msg)
			}
		}
	}
	elapsed := time.Since(start)
	assertDistinctSegments(t, clientNames)
	acc.waitForAccepted(t, xprocChildren*xprocPerChild, 10*time.Second)
	t.Logf("%d processes x %d dialers: all dials completed in %v", xprocChildren, xprocPerChild, elapsed)
	if len(clientNames) != xprocChildren*xprocPerChild {
		t.Errorf("%d dials succeeded, want %d", len(clientNames), xprocChildren*xprocPerChild)
	}
	assertSameSegmentSets(t, clientNames, acc.segmentNames())
	assertCtlRingsIdle(t, lis)

	// Children keep their connections until the parent has checked, then exit.
	if err := os.WriteFile(doneFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range children {
		for range c.lines {
		}
		if err := <-c.waitCh; err != nil {
			t.Errorf("child: %v", err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ct, _, err := dialSegment(ctx, name)
	if err != nil {
		t.Fatalf("dial after the multi-process burst: %v", err)
	}
	ct.Close(errors.New("test done"))
}

// runControlExchangeChild is the child side: 8 dialers parked until the
// release file appears, each printing the data segment it got.
func runControlExchangeChild(t *testing.T) {
	name := os.Getenv(xprocEnvName)
	goFile := os.Getenv(xprocEnvGo)
	doneFile := os.Getenv(xprocEnvDone)
	waitFile := func(path string) {
		for {
			if _, err := os.Stat(path); err == nil {
				return
			}
			time.Sleep(200 * time.Microsecond)
		}
	}
	var (
		out     sync.Mutex
		ready   sync.WaitGroup
		done    sync.WaitGroup
		clients []*shmClientTransport
	)
	ready.Add(xprocPerChild)
	done.Add(xprocPerChild)
	release := make(chan struct{})
	for i := 0; i < xprocPerChild; i++ {
		go func() {
			defer done.Done()
			ready.Done()
			<-release
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			ct, seg, err := dialSegment(ctx, name)
			out.Lock()
			defer out.Unlock()
			if err != nil {
				fmt.Printf("ERR %v\n", err)
				return
			}
			clients = append(clients, ct)
			fmt.Printf("SEG %s\n", seg)
		}()
	}
	ready.Wait()
	fmt.Println("READY")
	waitFile(goFile)
	close(release)
	done.Wait()
	fmt.Println("END")
	waitFile(doneFile)
	for _, ct := range clients {
		ct.Close(errors.New("child done"))
	}
	_ = t
}
