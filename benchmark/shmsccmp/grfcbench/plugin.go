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
	"net"

	shmsc "google.golang.org/grpc/plugin/shmsc"
	"google.golang.org/grpc/resolver"
)

// The plugin's only import site. plugin/shmsc has its own module and is
// reachable from this nested benchmark module, not from the root module.

// pluginListen creates the plugin listener; maxStreams > 0 declares a
// per-connection stream limit in every data segment.
func pluginListen(name string, ring uint64, maxStreams uint32) (net.Listener, error) {
	return shmsc.ListenWithOptions(name, shmsc.ListenOptions{RingSize: ring, MaxStreams: maxStreams})
}

func pluginName() string { return shmsc.Name }

func pluginSingleStream(a resolver.Address) resolver.Address { return shmsc.WithSingleStream(a) }

// shmSettings is the plugin's view of the parameters in effect in this
// process, read from the transport's own variables.
func shmSettings() shmsc.Settings { return shmsc.CurrentSettings() }

func shmWakeSyscalls() (wake, wait uint64) { return shmsc.WakeSyscalls() }

// shmRuntimeCounters is what this process's SHM transports did on the wire.
func shmRuntimeCounters() shmsc.RuntimeCounters { return shmsc.CurrentRuntimeCounters() }
