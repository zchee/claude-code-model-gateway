// Copyright 2026 The claude-code-model-gateway Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//go:build process && (linux || darwin)

package serveworker_test

import (
	"errors"
	rand "math/rand/v2"
	"net"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
)

// workerPortCandidates bounds how many numbers one claim probes before it fails.
const workerPortCandidates = 64

// claimedWorkerPorts holds the numbers handed to rows of this binary that are still running.
var claimedWorkerPorts = struct {
	mu    sync.Mutex
	ports map[int]bool
}{ports: map[int]bool{}}

// claimWorkerPort returns a loopback port number for a worker that binds it by itself.
//
// The number is at or above workerPortFloor, below the lowest endpoint of every range the system picks from when a
// socket binds port zero (Linux's ip_local_port_range of this network namespace; on Darwin both the default and the
// high range, whichever order their endpoints are stored in), and never a protected port. So no bind to port zero
// in the worker's network namespace (on Darwin, the whole host) can be given the number, provided those settings
// stay unchanged until the worker has bound.
// When the settings cannot be read or decoded, or leave no such number, the row fails as a fixture error; it never
// falls back to a number from an automatic range or to port zero.
//
// The helper draws numbers at random, without repeating one, from those not claimed by a running row of this binary.
// It probes each with the worker's own listen, tcp4 on 127.0.0.1, skips one that is in use and closes the listener of
// the first that binds before it returns. The caller runs without parallel siblings, so no fork of another row
// inherits the probe's descriptor while it is open. The claim lasts until the row's cleanup.
//
// What remains: the claim inside this binary is not a reservation in the system. Once the probe is closed, another
// process that binds this number explicitly can take it before the worker binds. How likely that is depends on how
// many numbers the system's ranges leave eligible, which need not be thousands, and on how many such binders run at
// the same time. A worker that then fails to bind fails its row with its own diagnostic; the row is not repeated.
func claimWorkerPort(t *testing.T) int {
	t.Helper()
	ranges, err := automaticPortRanges()
	if err != nil {
		t.Fatalf("test infrastructure: read the system's automatic port ranges: %v; nothing about the worker is judged; not a product failure", err)
	}
	eligible, err := eligibleWorkerPorts(workerPortFloor, protectedPorts, ranges)
	if err != nil {
		t.Fatalf("test infrastructure: no number for a worker to bind by itself: %v; nothing about the worker is judged; not a product failure", err)
	}
	claimedWorkerPorts.mu.Lock()
	defer claimedWorkerPorts.mu.Unlock()
	unclaimed := slices.DeleteFunc(eligible, func(n int) bool { return claimedWorkerPorts.ports[n] })
	tried := min(len(unclaimed), workerPortCandidates)
	for i := range tried {
		j := i + rand.IntN(len(unclaimed)-i)
		unclaimed[i], unclaimed[j] = unclaimed[j], unclaimed[i]
		port := unclaimed[i]
		ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if errors.Is(err, syscall.EADDRINUSE) {
			continue
		}
		if err != nil {
			t.Fatalf("test infrastructure: probe 127.0.0.1:%d: %v; nothing about the worker is judged; not a product failure", port, err)
		}
		if err := ln.Close(); err != nil {
			t.Fatalf("test infrastructure: close the probe of 127.0.0.1:%d: %v; nothing about the worker is judged; not a product failure", port, err)
		}
		claimedWorkerPorts.ports[port] = true
		t.Cleanup(func() {
			claimedWorkerPorts.mu.Lock()
			defer claimedWorkerPorts.mu.Unlock()
			delete(claimedWorkerPorts.ports, port)
		})
		return port
	}
	t.Fatalf("test infrastructure: all %d probed numbers of the %d unclaimed eligible ones were in use; nothing about the worker is judged; not a product failure", tried, len(unclaimed))
	return 0
}
