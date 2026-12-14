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
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"sync"
)

// HTTP/2 read-back for the UDS arm.
//
// The values recorded for UDS must be the ones on the wire, not the ones the
// harness asked for: an option that silently does not apply (or a default
// nobody noticed) must show up in the results. A probe connection with the
// cell's exact options is dialled through tapConn, which parses the HTTP/2
// frames passing in each direction without altering them, and reports what
// each peer advertised (SETTINGS), the connection-window grants
// (WINDOW_UPDATE on stream 0), BDP probes (PING) and the largest DATA frame
// actually sent. Measured connections are not tapped.

const (
	h2FrameData         = 0x0
	h2FrameSettings     = 0x4
	h2FramePing         = 0x6
	h2FrameWindowUpdate = 0x8

	h2SettingHeaderTableSize      = 0x1
	h2SettingMaxConcurrentStreams = 0x3
	h2SettingInitialWindowSize    = 0x4
	h2SettingMaxFrameSize         = 0x5

	h2DefaultWindow   = 65535
	h2DefaultMaxFrame = 16384
	h2DefaultHPACK    = 4096
)

var clientPreface = []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")

// h2Direction accumulates what one peer sent.
type h2Direction struct {
	buf          []byte
	prefaceLeft  int
	settings     []map[uint16]uint32 // non-ACK SETTINGS frames, in order
	connWUs      []uint32            // WINDOW_UPDATE increments on stream 0
	initialGrant uint32              // stream-0 increments sent before the peer sent any DATA
	dataFrames   int
	other        *h2Direction // the opposite direction
	pings        int          // non-ACK PINGs (grpc-go's BDP probes)
	maxDataFrame int
	frames       int
}

func (d *h2Direction) feed(p []byte) {
	d.buf = append(d.buf, p...)
	if d.prefaceLeft > 0 {
		n := min(d.prefaceLeft, len(d.buf))
		d.buf = d.buf[n:]
		d.prefaceLeft -= n
	}
	for len(d.buf) >= 9 {
		length := int(d.buf[0])<<16 | int(d.buf[1])<<8 | int(d.buf[2])
		if len(d.buf) < 9+length {
			return
		}
		typ, flags := d.buf[3], d.buf[4]
		stream := binary.BigEndian.Uint32(d.buf[5:9]) & 0x7fffffff
		payload := d.buf[9 : 9+length]
		d.frames++
		switch typ {
		case h2FrameData:
			d.dataFrames++
			d.maxDataFrame = max(d.maxDataFrame, length)
		case h2FrameSettings:
			if flags&0x1 == 0 {
				m := map[uint16]uint32{}
				for i := 0; i+6 <= len(payload); i += 6 {
					m[binary.BigEndian.Uint16(payload[i:])] = binary.BigEndian.Uint32(payload[i+2:])
				}
				d.settings = append(d.settings, m)
			}
		case h2FramePing:
			if flags&0x1 == 0 {
				d.pings++
			}
		case h2FrameWindowUpdate:
			if stream == 0 && len(payload) >= 4 {
				inc := binary.BigEndian.Uint32(payload) & 0x7fffffff
				d.connWUs = append(d.connWUs, inc)
				// A grant made before any DATA arrived enlarges the initial
				// connection window; later ones replenish consumed credit.
				if d.other == nil || d.other.dataFrames == 0 {
					d.initialGrant += inc
				}
			}
		}
		d.buf = d.buf[9+length:]
	}
}

// setting returns the value of id in the peer's FIRST SETTINGS frame (the
// initial value), or def if that frame did not carry it.
func (d *h2Direction) setting(id uint16, def uint32) (uint32, bool) {
	if len(d.settings) > 0 {
		if v, ok := d.settings[0][id]; ok {
			return v, true
		}
	}
	return def, false
}

// lastSetting returns the most recent advertised value of id, or def.
func (d *h2Direction) lastSetting(id uint16, def uint32) uint32 {
	for i := len(d.settings) - 1; i >= 0; i-- {
		if v, ok := d.settings[i][id]; ok {
			return v
		}
	}
	return def
}

// laterSettingChanges counts SETTINGS frames after the first that change
// INITIAL_WINDOW_SIZE: grpc-go's dynamic window resizes this way.
func (d *h2Direction) laterSettingChanges() int {
	n := 0
	for i, s := range d.settings {
		if i == 0 {
			continue
		}
		if _, ok := s[h2SettingInitialWindowSize]; ok {
			n++
		}
	}
	return n
}

type tapConn struct {
	net.Conn
	mu       sync.Mutex
	c2s, s2c h2Direction
}

func newTapConn(c net.Conn) *tapConn {
	t := &tapConn{Conn: c, c2s: h2Direction{prefaceLeft: len(clientPreface)}}
	t.c2s.other, t.s2c.other = &t.s2c, &t.c2s
	return t
}

func (t *tapConn) Write(p []byte) (int, error) {
	n, err := t.Conn.Write(p)
	if n > 0 {
		t.mu.Lock()
		if t.c2s.prefaceLeft == len(clientPreface) && !bytes.HasPrefix(p, clientPreface[:min(len(p), len(clientPreface))]) {
			t.c2s.prefaceLeft = 0 // not a client preface; parse frames directly
		}
		t.c2s.feed(p[:n])
		t.mu.Unlock()
	}
	return n, err
}

func (t *tapConn) Read(p []byte) (int, error) {
	n, err := t.Conn.Read(p)
	if n > 0 {
		t.mu.Lock()
		t.s2c.feed(p[:n])
		t.mu.Unlock()
	}
	return n, err
}

// tapDialer returns a context dialer for a unix socket path that records
// the dialled connection in *out.
func tapDialer(path string, out **tapConn) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, _ string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
		if err != nil {
			return nil, err
		}
		t := newTapConn(c)
		*out = t
		return t, nil
	}
}

// h2Readback converts a tapped probe into the results' http2 block for UDS.
// The window that governs data in one direction is the one the RECEIVER
// advertised, so client_to_server is built from what the server sent and
// vice versa.
func (t *tapConn) h2Readback(dynamicConfigured bool) map[string]any {
	t.mu.Lock()
	defer t.mu.Unlock()
	dir := func(receiver, sender *h2Direction) map[string]any {
		sw, swSet := receiver.setting(h2SettingInitialWindowSize, h2DefaultWindow)
		mf, mfSet := receiver.setting(h2SettingMaxFrameSize, h2DefaultMaxFrame)
		conn := uint32(h2DefaultWindow) + receiver.initialGrant
		return map[string]any{
			"stream_window":              sw,
			"stream_window_advertised":   swSet,
			"connection_window":          conn,
			"max_frame":                  mf,
			"max_frame_advertised":       mfSet,
			"largest_data_frame_sent":    sender.maxDataFrame,
			"bdp_pings_sent_by_receiver": receiver.pings,
			"window_resizes_by_receiver": receiver.laterSettingChanges(),
			"stream_window_grows_to":     receiver.lastSetting(h2SettingInitialWindowSize, sw),
		}
	}
	c2s := dir(&t.s2c, &t.c2s)
	s2c := dir(&t.c2s, &t.s2c)
	s2c["dynamic_window_sizing"] = dynamicConfigured
	c2s["dynamic_window_sizing"] = dynamicConfigured
	mcs, mcsSet := t.s2c.setting(h2SettingMaxConcurrentStreams, 0)
	var mcsVal any = mcs
	if !mcsSet {
		mcsVal = nil // not advertised: unlimited
	}
	hpackC2S, _ := t.s2c.setting(h2SettingHeaderTableSize, h2DefaultHPACK)
	hpackS2C, _ := t.c2s.setting(h2SettingHeaderTableSize, h2DefaultHPACK)
	return map[string]any{
		"client_to_server":                      c2s,
		"server_to_client":                      s2c,
		"max_concurrent_streams_per_connection": mcsVal,
		"hpack_dynamic_table":                   hpackC2S,
		"hpack_dynamic_table_server_to_client":  hpackS2C,
		"notes": "Read back from the wire: a passive HTTP/2 frame parser on a probe connection dialled with the cell's exact " +
			"options (SETTINGS each side advertised, the first connection WINDOW_UPDATE, the largest DATA frame each side sent). " +
			"grpc-go sends 16 KiB DATA frames and its server advertises SETTINGS_MAX_FRAME_SIZE=16384; neither is configurable. " +
			"max_concurrent_streams_per_connection null = the server advertised no limit (grpc-go default).",
	}
}
