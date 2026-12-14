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
	"context"
	"fmt"
	"testing"
	"time"

	client "google.golang.org/grpc/experimental/transport/client"
	server "google.golang.org/grpc/experimental/transport/server"
)

// TestDialClientSingleStreamReachesServer checks that the singleStream
// argument of DialClient is carried in CONNECT and adopted by both the client
// and the server transport, and that the default stays multiplexed.
func TestDialClientSingleStreamReachesServer(t *testing.T) {
	for _, single := range []bool{false, true} {
		t.Run(fmt.Sprintf("single=%v", single), func(t *testing.T) {
			name := fmt.Sprintf("shmsc_ss_%v_%d", single, time.Now().UnixNano())
			lis, err := NewShmListener(&ShmAddr{Name: name}, 2<<20, 1<<20, 1<<20)
			if err != nil {
				t.Fatalf("NewShmListener: %v", err)
			}
			defer lis.Close()

			type result struct {
				ct  client.ClientTransport
				err error
			}
			dialed := make(chan result, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				ct, err := DialClient(ctx, name, single, client.BuildOptions{})
				dialed <- result{ct, err}
			}()

			raw, err := lis.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			sc := raw.(*shmConn)
			if sc.singleStreamMode != single {
				t.Errorf("accepted connection singleStreamMode = %v, want %v", sc.singleStreamMode, single)
			}
			st, err := BuildServer(sc, server.BuildOptions{})
			if err != nil {
				t.Fatalf("BuildServer: %v", err)
			}
			defer st.Close(nil)
			if got := st.(*shmServerTransport).singleStreamMode; got != single {
				t.Errorf("server transport singleStreamMode = %v, want %v", got, single)
			}

			r := <-dialed
			if r.err != nil {
				t.Fatalf("DialClient: %v", r.err)
			}
			defer r.ct.Close(nil)
			if got := r.ct.(*shmClientTransport).singleStreamMode; got != single {
				t.Errorf("client transport singleStreamMode = %v, want %v", got, single)
			}
		})
	}
}
