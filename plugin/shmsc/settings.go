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

import "google.golang.org/grpc/plugin/shmsc/internal/engine"

// Settings reports the connection parameters this process uses for new
// shared-memory connections. Every value is read from the variable the
// transport actually consults, so it reflects environment overrides and is
// suitable for recording next to benchmark results.
//
// # Experimental
//
// Notice: This type is EXPERIMENTAL and may be changed or removed in a later
// release.
type Settings struct {
	// StreamWindow is the initial per-stream flow-control window, bytes,
	// each direction (SHM/H2-1 profile: 32 MiB).
	StreamWindow int
	// ConnWindow is the connection-level window, bytes (profile: 2^31-1).
	ConnWindow int
	// MaxFrame is the largest DATA frame payload the transport emits
	// (profile: 2^24-1; anything else is outside the profile).
	MaxFrame int
	// DeclaredMaxStreams is the per-connection stream limit a listener in
	// this process writes into each data segment (the segment's MaxStreams,
	// which clients obey); 0 means no limit is declared, the default. A
	// connection opened with WithSingleStream is limited to 1 regardless.
	DeclaredMaxStreams int
	// SpinIterations is the adaptive pre-wait spin bound; 0 means no spin
	// (the default). SpinLimit is the platform's cap.
	SpinIterations, SpinLimit int
	// WakeMechanism is the configured cross-process wake primitive: on Linux
	// "eventfd" (or "futex" if disabled); on Windows "windows-named-event".
	// Connections that fail to set up eventfd fall back to futex
	// individually; use WakeSyscalls to see whether eventfd was really used.
	WakeMechanism string
	// RecognisedEnv lists the SHM_* environment variables this package reads;
	// AppliedEnv those that were set, with the value in effect; EnvErrors
	// those that were set but could not be applied.
	RecognisedEnv []string
	AppliedEnv    map[string]string
	EnvErrors     []string
	// InSHMH2Profile reports whether the settings are within the gRFC
	// SHM/H2-1 profile; OutOfProfileReasons says why not.
	InSHMH2Profile      bool
	OutOfProfileReasons []string
}

// CurrentSettings returns the settings in effect in this process.
//
// # Experimental
//
// Notice: This function is EXPERIMENTAL and may be changed or removed in a
// later release.
func CurrentSettings() Settings {
	s := engine.CurrentSettings()
	return Settings{
		StreamWindow:        s.StreamWindow,
		ConnWindow:          s.ConnWindow,
		MaxFrame:            s.MaxFrame,
		DeclaredMaxStreams:  s.DeclaredMaxStreams,
		SpinIterations:      s.SpinIterations,
		SpinLimit:           s.SpinLimit,
		WakeMechanism:       s.WakeMechanism,
		RecognisedEnv:       s.RecognisedEnv,
		AppliedEnv:          s.AppliedEnv,
		EnvErrors:           s.EnvErrors,
		InSHMH2Profile:      s.InSHMH2Profile,
		OutOfProfileReasons: s.OutOfProfileReasons,
	}
}

// WakeSyscalls returns this process's cumulative eventfd wake and wait
// syscall counts on Linux (zero on other platforms). Sampled around a
// measurement, it shows whether connections used eventfd or fell back to
// futex.
//
// # Experimental
//
// Notice: This function is EXPERIMENTAL and may be changed or removed in a
// later release.
func WakeSyscalls() (wake, wait uint64) { return engine.WakeSyscalls() }

// RuntimeCounters reports what this process's SHM transports did on the
// wire, so a measurement can show that the SHM/H2-1 profile was in effect
// rather than quote configured values. Counters are cumulative for the
// process. A client process receives server-to-client DATA and a server
// process client-to-server DATA, so the two processes of a connection
// together cover both directions.
//
// # Experimental
//
// Notice: This type is EXPERIMENTAL and may be changed or removed in a later
// release.
type RuntimeCounters struct {
	// MaxDataFrameReceivedClientToServer and ...ServerToClient are the
	// largest DATA frame payloads received on rings of that direction.
	MaxDataFrameReceivedClientToServer uint64
	MaxDataFrameReceivedServerToClient uint64
	// WindowUpdatesSent counts WINDOW_UPDATE frames written.
	WindowUpdatesSent uint64
	// WindowGrownBytes counts bytes by which stream windows were enlarged
	// beyond the profile to admit a large message (0 when every message
	// fits the profile window).
	WindowGrownBytes uint64
	// PreCreditBytes counts stream window credit granted when a
	// multi-frame message's header is parsed, ahead of the data (0 when
	// every message fits in one DATA frame).
	PreCreditBytes uint64
	// PingsReceived counts PING frames (not acknowledgements) received.
	PingsReceived uint64
	// BDPPingsSent and BDPUpdatesApplied count BDP estimator activity. The
	// SHM/H2-1 profile fixes the windows, so both stay 0.
	BDPPingsSent      uint64
	BDPUpdatesApplied uint64
	// RefusedStreamsSent counts RST_STREAM(REFUSED_STREAM) written by a
	// server; RefusedStreamsReceived those received by a client.
	RefusedStreamsSent     uint64
	RefusedStreamsReceived uint64
	// DeclaredMaxStreamsSeen is the per-connection stream limit a client last
	// read from a data segment header (0xFFFFFFFF or 0: none declared; 0 if
	// this process dialled no connection).
	DeclaredMaxStreamsSeen uint32
}

// CurrentRuntimeCounters returns this process's runtime counters.
//
// # Experimental
//
// Notice: This function is EXPERIMENTAL and may be changed or removed in a
// later release.
func CurrentRuntimeCounters() RuntimeCounters {
	c := engine.SnapshotRuntimeCounters()
	return RuntimeCounters{
		MaxDataFrameReceivedClientToServer: c.MaxDataFrameReceivedClientToServer,
		MaxDataFrameReceivedServerToClient: c.MaxDataFrameReceivedServerToClient,
		WindowUpdatesSent:                  c.WindowUpdatesSent,
		WindowGrownBytes:                   c.WindowGrownBytes,
		PreCreditBytes:                     c.PreCreditBytes,
		PingsReceived:                      c.PingsReceived,
		BDPPingsSent:                       c.BDPPingsSent,
		BDPUpdatesApplied:                  c.BDPUpdatesApplied,
		RefusedStreamsSent:                 c.RefusedStreamsSent,
		RefusedStreamsReceived:             c.RefusedStreamsReceived,
		DeclaredMaxStreamsSeen:             c.DeclaredMaxStreamsSeen,
	}
}
