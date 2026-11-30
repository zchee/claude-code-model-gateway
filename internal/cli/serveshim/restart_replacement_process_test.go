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
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
)

// xrsTDrainedExit waits until the old worker has received the restart's drain and then makes it exit, as a worker
// does once it has drained. The counting child does not exit by itself on a drain.
func xrsTDrainedExit(t *testing.T, old *ownedChild) {
	t.Helper()
	if !stopTPoll(t, stopTBound, "the restart's drain reaching worker "+strconv.Itoa(old.pid), func() bool {
		return xrsTCounts(t, old)[3] != "0"
	}) {
		t.FailNow()
	}
	old.command(t, "exit", "closed")
}

// xrsTAtStart is what the journal held when the supervisor was about to start a worker's process.
type xrsTAtStart struct {
	records []xrsTRecord
	err     error
}

// TestRestartDrainsAndReplaces checks a restart end to end, from the request on a running supervisor's production
// listener: the old worker receives the restart's drain and exits, and its replacement starts. The replacement's
// process is started only once the old worker's exit is journaled; the journal holds the restart's request record,
// then the old worker's exit, then the replacement's start; and the replacement runs the executable the restart
// accepted.
func TestRestartDrainsAndReplaces(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		// Catches a replacement started while the old worker still runs, at the acceptance or once the drain was
		// answered, whether or not its start record is held back: the journal is read when the supervisor is about to
		// start the second worker's process, and must then hold the old worker's exit. Also catches a request record
		// journaled late, after the exit it brought about.
		"success: the replacement starts after the old worker's exit, and the journal holds the request, the exit and the start in order": {func(t *testing.T) {
			j := new(xrsTJournal)
			var starts atomic.Int32
			atSecond := make(chan xrsTAtStart, 1)
			hooks := serveshim.Hooks{Starting: func() {
				if starts.Add(1) != 2 {
					return
				}
				recs, err := j.records()
				atSecond <- xrsTAtStart{records: recs, err: err}
			}}
			s, old := xrsTStart(t, j, hooks)
			xrsTRestart(t, s, "{}")
			xrsTDrainedExit(t, old)
			next := stopTNextChild(t, s)
			if next == nil || !j.awaitStarted(t, next.pid, s.done) {
				return
			}
			seen, ok := stopTAwait(t, (<-chan xrsTAtStart)(atSecond), stopTBound, "the start of the replacement's process")
			switch {
			case !ok:
			case seen.err != nil:
				t.Errorf("read the journal when the replacement's process was about to start: %v", seen.err)
			case !xrsTHas(seen.records, "worker-exit", old.pid):
				t.Errorf("the replacement's process was about to start while the journal held no exit record of the old worker %d; journal then %+v", old.pid, seen.records)
			}
			want := []string{
				fmt.Sprintf("worker-started %d", old.pid),
				"restart-worker-requested",
				fmt.Sprintf("worker-exit %d", old.pid),
				fmt.Sprintf("worker-started %d", next.pid),
			}
			if diff := gocmp.Diff(want, j.order(t)); diff != "" {
				t.Errorf("restart, start and exit records of the journal (-want +got):\n%s", diff)
			}
		}},
		// Catches a replacement started from the executable the supervisor was started with, or from the one the
		// restart judged without committing it: only the accepted stable binary sends its worker to the second control
		// socket.
		"success: the replacement runs the stable binary the restart accepted": {func(t *testing.T) {
			ln, control := stopTControlSocket(t)
			fromStable := stopTAcceptChildren(t, ln, stopTCounting)
			var stable string
			j := new(xrsTJournal)
			s, old := xrsTStart(t, j, serveshim.Hooks{}, func(state string) {
				stable = xrsTStable(xrsTHome(state))
				xrsTWriteWorker(t, stable, xrsTNewer, control)
			})
			xrsTRestart(t, s, `{"script":`+xrsTString(t, stable)+`}`)
			xrsTDrainedExit(t, old)
			next := stopTNextCounting(t, fromStable.counting, s.done)
			if next == nil {
				select {
				case c := <-s.children:
					t.Errorf("the replacement %d was started from the configured launcher, not from the accepted stable binary", c.pid)
				default:
				}
				return
			}
			j.awaitStarted(t, next.pid, s.done)
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}
