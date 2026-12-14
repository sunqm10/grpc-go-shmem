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

// Transport-level tests for the "unprocessed" contract (gRFC G3, Stream
// lifecycle): a stream is unprocessed only on RST_STREAM(REFUSED_STREAM) or
// when its ID is above a received GOAWAY's Last-Stream-ID; a connection that
// dies without either leaves its streams in the unknown state.

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	client "google.golang.org/grpc/experimental/transport/client"
	server "google.golang.org/grpc/experimental/transport/server"
	"google.golang.org/grpc/status"
)

type enginePair struct {
	lis      *ShmListener
	ct       *shmClientTransport
	st       *shmServerTransport
	accepted chan server.ServerStream
}

// newEnginePair connects one client transport to one served server transport.
// listenerMax is written to the data segment header (0 = listener default);
// srvOpts are the grpc-go server options the server transport sees.
func newEnginePair(t *testing.T, listenerMax uint32, srvOpts server.BuildOptions) *enginePair {
	t.Helper()
	name := fmt.Sprintf("shmsc_unproc_%d", time.Now().UnixNano())
	lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewShmListener: %v", err)
	}
	if listenerMax != 0 {
		lis.SetMaxStreams(listenerMax)
	}
	type dialResult struct {
		ct  client.ClientTransport
		err error
	}
	dialed := make(chan dialResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		ct, err := DialClient(ctx, name, false, client.BuildOptions{})
		dialed <- dialResult{ct, err}
	}()
	raw, err := lis.Accept()
	if err != nil {
		lis.Close()
		t.Fatalf("Accept: %v", err)
	}
	sst, err := BuildServer(raw, srvOpts)
	if err != nil {
		lis.Close()
		t.Fatalf("BuildServer: %v", err)
	}
	r := <-dialed
	if r.err != nil {
		lis.Close()
		t.Fatalf("DialClient: %v", r.err)
	}
	p := &enginePair{lis: lis, ct: r.ct.(*shmClientTransport), st: sst.(*shmServerTransport), accepted: make(chan server.ServerStream, 1024)}
	go p.st.HandleStreams(context.Background(), func(s server.ServerStream) { p.accepted <- s })
	t.Cleanup(func() {
		p.ct.Close(nil)
		p.st.Close(nil)
		p.lis.Close()
	})
	return p
}

func (p *enginePair) newStream(t *testing.T) *shmClientStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	s, err := p.ct.NewStream(ctx, &client.CallHdr{Method: "/shmsc.test/M"})
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	return s.(*shmClientStream)
}

func (p *enginePair) waitAccepted(t *testing.T, n int) []server.ServerStream {
	t.Helper()
	var out []server.ServerStream
	for len(out) < n {
		select {
		case s := <-p.accepted:
			out = append(out, s)
		case <-time.After(5 * time.Second):
			t.Fatalf("server accepted %d streams, want %d", len(out), n)
		}
	}
	return out
}

func (p *enginePair) expectNoAccept(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case s := <-p.accepted:
		t.Fatalf("server accepted stream %q; want none", s.Method())
	case <-time.After(d):
	}
}

func waitDone(t *testing.T, s *shmClientStream, what string) {
	t.Helper()
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: stream %d not finished after 5s", what, s.id)
	}
}

func expectOpen(t *testing.T, s *shmClientStream, what string) {
	t.Helper()
	select {
	case <-s.Done():
		t.Fatalf("%s: stream %d finished (status %v, unprocessed=%v); want it still open", what, s.id, s.Status(), s.Unprocessed())
	case <-time.After(200 * time.Millisecond):
	}
}

func expectUnprocessed(t *testing.T, s *shmClientStream, what string, want bool) {
	t.Helper()
	waitDone(t, s, what)
	if got := s.Status().Code(); got != codes.Unavailable {
		t.Errorf("%s: stream %d status %v; want Unavailable", what, s.id, s.Status())
	}
	if s.Unprocessed() != want {
		t.Errorf("%s: stream %d Unprocessed() = %v; want %v", what, s.id, s.Unprocessed(), want)
	}
}

// TestServerRefusesExcessStreamWithRefusedStream: the server's limit is lower
// than the segment header's (grpc.MaxConcurrentStreams, which the client
// cannot learn without SETTINGS). The excess stream must be refused with
// RST_STREAM(REFUSED_STREAM) -- surfacing as an unprocessed, Unavailable
// stream on the client -- and the connection must NOT be drained.
func TestServerRefusesExcessStreamWithRefusedStream(t *testing.T) {
	p := newEnginePair(t, 0, server.BuildOptions{MaxConcurrentStreams: 2})
	s1, s2 := p.newStream(t), p.newStream(t)
	p.waitAccepted(t, 2)

	s3 := p.newStream(t)
	expectUnprocessed(t, s3, "excess stream", true)
	p.expectNoAccept(t, 100*time.Millisecond)
	select {
	case <-p.ct.GoAway():
		t.Fatal("refusing one excess stream drained the whole connection (GOAWAY)")
	default:
	}
	expectOpen(t, s1, "in-limit stream")
	expectOpen(t, s2, "in-limit stream")

	// The connection stays usable once a slot frees up.
	s1.Close(status.Error(codes.Canceled, "test cancel")) // RST_STREAM frees the server slot
	time.Sleep(50 * time.Millisecond)
	p.newStream(t)
	p.waitAccepted(t, 1)
}

// TestDrainingServerRefusesNewStreamAsUnprocessed: a stream that reaches the
// server after it started draining (its GOAWAY still in flight) was never
// processed; the client must be able to transparently retry it.
func TestDrainingServerRefusesNewStreamAsUnprocessed(t *testing.T) {
	p := newEnginePair(t, 0, server.BuildOptions{})
	s1 := p.newStream(t)
	p.waitAccepted(t, 1)

	// Draining has begun on the server, but its GOAWAY has not reached the
	// client yet.
	p.st.draining.Store(true)
	s3 := p.newStream(t)
	expectUnprocessed(t, s3, "stream after server drain", true)
	p.expectNoAccept(t, 100*time.Millisecond)
	expectOpen(t, s1, "pre-drain stream")
}

// goAwayPayload builds an HTTP/2 GOAWAY payload: Last-Stream-ID, error code,
// debug data (RFC 7540 section 6.8).
func goAwayPayload(lastStreamID uint32, debug string) []byte {
	b := make([]byte, 8+len(debug))
	binary.BigEndian.PutUint32(b[0:4], lastStreamID)
	copy(b[8:], debug)
	return b
}

// TestClientGoAwayLastStreamIDMarksHigherStreamsUnprocessed: on a GOAWAY the
// client must fail every stream above Last-Stream-ID at once, as unprocessed,
// and leave the streams at or below it running.
func TestClientGoAwayLastStreamIDMarksHigherStreamsUnprocessed(t *testing.T) {
	p := newEnginePair(t, 0, server.BuildOptions{})
	s1, s3 := p.newStream(t), p.newStream(t)
	p.waitAccepted(t, 2)

	if err := p.st.frameWriter.enqueue(frameEntry{
		ctx:     context.Background(),
		fh:      FrameHeader{Type: FrameTypeGOAWAY},
		payload: goAwayPayload(s1.id, "test"),
	}); err != nil {
		t.Fatalf("enqueue GOAWAY: %v", err)
	}
	expectUnprocessed(t, s3, "stream above Last-Stream-ID", true)
	expectOpen(t, s1, "stream at Last-Stream-ID")
	select {
	case <-p.ct.GoAway():
	case <-time.After(5 * time.Second):
		t.Fatal("client did not signal GoAway")
	}
}

// TestServerDrainGoAwayKeepsAcceptedStreams: Drain's GOAWAY must carry the
// highest accepted stream ID, so a client honouring Last-Stream-ID keeps every
// accepted stream and they complete normally.
func TestServerDrainGoAwayKeepsAcceptedStreams(t *testing.T) {
	p := newEnginePair(t, 0, server.BuildOptions{})
	s1, s3 := p.newStream(t), p.newStream(t)
	ss := p.waitAccepted(t, 2)

	p.st.Drain("test drain")
	select {
	case <-p.ct.GoAway():
	case <-time.After(5 * time.Second):
		t.Fatal("client did not signal GoAway")
	}
	expectOpen(t, s1, "accepted stream after GOAWAY")
	expectOpen(t, s3, "accepted stream after GOAWAY")
	for _, s := range ss {
		if err := s.WriteStatus(status.New(codes.OK, "")); err != nil {
			t.Fatalf("WriteStatus: %v", err)
		}
	}
	for _, s := range []*shmClientStream{s1, s3} {
		waitDone(t, s, "drained stream")
		if s.Status().Code() != codes.OK || s.Unprocessed() {
			t.Errorf("stream %d: status %v unprocessed=%v; want OK, processed", s.id, s.Status(), s.Unprocessed())
		}
	}
}

// TestRingClosedWithoutGoAwayIsUnknown: the server side vanishes without a
// GOAWAY (rings closed under the client). In-flight streams must fail promptly
// with Unavailable and must NOT be reported unprocessed.
func TestRingClosedWithoutGoAwayIsUnknown(t *testing.T) {
	p := newEnginePair(t, 0, server.BuildOptions{})
	s1, s3 := p.newStream(t), p.newStream(t)
	p.waitAccepted(t, 2)

	_ = p.st.serverToClient.Close()
	_ = p.st.clientToServer.Close()
	expectUnprocessed(t, s1, "stream on dead connection", false)
	expectUnprocessed(t, s3, "stream on dead connection", false)
}

// TestClientQueuesAtSegmentStreamLimit: with MaxStreams=100 declared in the
// data segment header, the client keeps exactly 100 streams open and queues
// the 101st locally (no HEADERS sent) until a slot frees up.
func TestClientQueuesAtSegmentStreamLimit(t *testing.T) {
	const limit = 100
	p := newEnginePair(t, limit, server.BuildOptions{})
	if got := p.ct.maxConcurrentStreams; got != limit {
		t.Fatalf("client maxConcurrentStreams = %d; want %d from the segment header", got, limit)
	}
	streams := make([]*shmClientStream, 0, limit)
	for i := 0; i < limit; i++ {
		streams = append(streams, p.newStream(t))
	}
	p.waitAccepted(t, limit)

	extra := make(chan *shmClientStream, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		s, err := p.ct.NewStream(ctx, &client.CallHdr{Method: "/shmsc.test/M"})
		if err != nil {
			t.Errorf("101st NewStream: %v", err)
			extra <- nil
			return
		}
		extra <- s.(*shmClientStream)
	}()
	select {
	case <-extra:
		t.Fatal("101st NewStream returned while 100 streams were open; want it queued")
	case <-time.After(300 * time.Millisecond):
	}
	p.expectNoAccept(t, 0)

	streams[0].Close(status.Error(codes.Canceled, "test cancel"))
	select {
	case s := <-extra:
		if s == nil {
			return
		}
		p.waitAccepted(t, 1)
		expectOpen(t, s, "queued stream")
	case <-time.After(5 * time.Second):
		t.Fatal("queued NewStream did not proceed after a slot was freed")
	}
	for _, s := range streams[1:] {
		expectOpenNoWait(t, s)
	}
}

func expectOpenNoWait(t *testing.T, s *shmClientStream) {
	t.Helper()
	select {
	case <-s.Done():
		t.Errorf("stream %d finished unexpectedly: %v", s.id, s.Status())
	default:
	}
}
