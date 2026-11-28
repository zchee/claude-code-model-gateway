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

//go:build process && (darwin || linux)

package serveshim_test

import (
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
)

const (
	// stopTLingerKey makes the owned fixture worker linger after its liveness pipe ended: it ignores SIGTERM and exits
	// only once the test writes stopTReleaseFile. It is set only in the environment of a supervisor whose test wants
	// that worker.
	stopTLingerKey = "SERVESHIM_OWNED_FIXTURE_LINGER"
	// stopTLingerMarker is written into the sandbox by a lingering worker once it saw its liveness pipe end; it holds
	// the worker's pid.
	stopTLingerMarker = "worker-linger-eof"
	// stopTReleaseFile, once present in the sandbox, lets a lingering worker exit.
	stopTReleaseFile = "worker-linger-release"
)

// TestRepeatedStopSignal checks that a supervisor which is already stopping takes a further SIGTERM, SIGINT or both as
// nothing: it neither dies of the signal nor stops a second time. The supervisor runs in a hooked helper process with
// a worker that lingers after its liveness pipe ended, so that the repeats arrive while the first stop still waits for
// the worker; the helper sends each signal to itself on the test's request, and the supervisor's escalation is held
// until the worker was released, so that no deadline of the supervisor ends the worker before the repeats. The signals
// that follow the first may be merged by the system; the test claims nothing about how many of them were delivered,
// only that none changed the stop.
func TestRepeatedStopSignal(t *testing.T) {
	tests := map[string]struct {
		first   string // empty is the fixture channel's shutdown message.
		repeats []string
		cause   string
	}{
		"success: SIGTERM twice":                            {"TERM", []string{"TERM"}, "SIGTERM"},
		"success: SIGINT twice":                             {"INT", []string{"INT"}, "SIGINT"},
		"success: SIGTERM, then SIGINT twice":               {"TERM", []string{"INT", "INT"}, "SIGTERM"},
		"success: the fixture shutdown, then SIGTERM twice": {"", []string{"TERM", "TERM"}, "fixture-shutdown"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := stopTStartHelper(t, stopTHelperOptions{child: stopTOwnedWorker, channel: true, env: map[string]string{stopTLingerKey: "1"}, hooks: map[string]string{
				"Escalating": stopTHoldEvery,
			}})
			if !h.awaitReady(t) {
				return
			}
			// The stop must capture a current worker: its start is journaled once it is current.
			if !stopTPoll(t, stopTBound, "the first worker's start record", func() bool {
				return stopTCount(t, h.state, "worker-started", 0) > 0 || stopTClosed(h.finished)
			}) || stopTCount(t, h.state, "worker-started", 0) == 0 {
				t.Fatalf("the supervisor journaled no worker start; stderr: %s", h.stderr())
			}
			if tc.first == "" {
				h.shutdown()
			} else if !h.request(t, "signal "+tc.first) {
				return
			}
			// The first stop is under way and waits for the worker, which saw its liveness end and lingers.
			marker := filepath.Join(h.home, stopTLingerMarker)
			if !stopTPoll(t, stopTBound, "the first stop record and the lingering worker's marker", func() bool {
				return (stopTCount(t, h.state, "supervisor-stop-requested", 0) == 1 && stopTExists(marker)) || stopTClosed(h.finished)
			}) || !stopTExists(marker) {
				t.Fatalf("after the first stop the journal holds %q and the worker's marker exists %t; want the stop record and the marker", stopTStopEvents(t, h.state), stopTExists(marker))
			}
			raw, err := os.ReadFile(marker)
			if err != nil {
				t.Fatal(err)
			}
			child, err := strconv.Atoi(string(raw))
			if err != nil {
				t.Fatalf("the lingering worker's marker holds %q: %v", raw, err)
			}
			if err := syscall.Kill(child, 0); err != nil {
				t.Fatalf("the lingering worker %d is not alive when the repeats are sent: %v", child, err)
			}
			for _, sig := range tc.repeats {
				if !h.request(t, "signal "+sig) {
					return
				}
			}
			if err := os.WriteFile(filepath.Join(h.home, stopTReleaseFile), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			h.release(t, "Escalating")
			result, ok := h.finish(t)
			if !ok {
				return
			}
			if result != "nil" {
				t.Fatalf("supervisor after repeated stop signals: %s; stderr: %s", result, h.stderr())
			}
			if n := stopTCount(t, h.state, "supervisor-stop-requested", 0); n != 1 {
				t.Errorf("the journal holds %d supervisor stop records; want exactly the first stop's", n)
			}
			ownedCheckLifecycle(t, h.state, h.pid(t), child, tc.cause)
		})
	}
}
