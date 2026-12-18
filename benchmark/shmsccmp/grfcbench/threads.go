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
	"sync/atomic"
	"time"
)

// threadSampler records the most OS threads this process had while it ran
// (sampled every 250 ms; selfThreads is -1 where unsupported).
type threadSampler struct {
	peak atomic.Int64
	stop chan struct{}
	done chan struct{}
}

func startThreadSampler() *threadSampler {
	t := &threadSampler{stop: make(chan struct{}), done: make(chan struct{})}
	t.peak.Store(int64(selfThreads()))
	go func() {
		defer close(t.done)
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-t.stop:
				return
			case <-tick.C:
				t.observe()
			}
		}
	}()
	return t
}

func (t *threadSampler) observe() {
	if n := int64(selfThreads()); n > t.peak.Load() {
		t.peak.Store(n)
	}
}

// current returns the peak so far.
func (t *threadSampler) current() int {
	t.observe()
	return int(t.peak.Load())
}

// end stops sampling and returns the peak, or nil if unsupported.
func (t *threadSampler) end() *int {
	close(t.stop)
	<-t.done
	t.observe()
	n := int(t.peak.Load())
	if n < 0 {
		return nil
	}
	return &n
}
