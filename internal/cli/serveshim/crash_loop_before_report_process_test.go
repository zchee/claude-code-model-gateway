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
	"io"
	"slices"
	"testing"
	"time"
)

// cbkTHeldStarts is how many worker processes, the first and three replacements, the growth row lets start before it
// releases the report deadline's original callback.
const cbkTHeldStarts = 4

// cbkTLoopBound is hang protection for a crash loop before any report: a supervisor that arms its report deadline again
// at every launch ends only 5 s after the launch that precedes its 5 s pause, well past the plain bound once the first
// exit was held for a deadline.
const cbkTLoopBound = 30 * time.Second

// cbkTCrashUntilStopped ends every worker the supervisor starts as a crash does, before the worker reports its listener,
// until the supervisor stops. A worker that its supervisor disconnected first exits on its own, so a failed write to it
// is no error. With holdDeadline set, the observation of the first worker's exit is held until the report deadline's
// original callback has entered ReportExpiring, which holds it in turn; the exit is then released, and the callback once
// the first worker and three replacements were started. Both holds also have releases registered in cleanup.
func cbkTCrashUntilStopped(t *testing.T, s *ownedShim, w *cbkTWatch, holdDeadline bool) {
	t.Helper()
	timer := time.NewTimer(cbkTLoopBound)
	defer timer.Stop()
	first := true
	for {
		select {
		case c := <-s.children:
			if c.refusal != "" && !c.unpublished {
				t.Errorf("worker %d did not receive its listener and drain channel from the supervisor: %s", c.pid, c.refusal)
			}
			if holdDeadline && first {
				w.holdPID.Store(int64(c.pid))
			}
			first = false
			_, _ = io.WriteString(c.conn, "crash\n")
		case <-w.notify:
			if !holdDeadline {
				continue
			}
			events := w.snapshot()
			if slices.ContainsFunc(events, cbkTOf(cbkTReportExpiring, 0)) {
				w.free()
				if cbkTStarted(events) >= cbkTHeldStarts {
					w.freeExpiring()
				}
			}
		case <-s.done:
			return
		case <-timer.C:
			select {
			case <-s.done:
				return
			default:
			}
			t.Fatalf("the supervisor still ran %v after its start while every worker crashed before its report; stderr: %s", cbkTLoopBound, s.stderr)
		}
	}
}

// cbkTStarted counts the launches that started a worker process.
func cbkTStarted(events []cbkTEvent) int {
	n := 0
	for _, e := range events {
		if e.kind == cbkTLaunchEnded && e.started {
			n++
		}
	}
	return n
}

// cbkTExpiring returns the calls of ReportExpiring.
func cbkTExpiring(events []cbkTEvent) []cbkTEvent {
	var out []cbkTEvent
	for _, e := range events {
		if e.kind == cbkTReportExpiring {
			out = append(out, e)
		}
	}
	return out
}

// TestCrashLoopBeforeReport checks a worker that crashes again and again before it reports its listener: each
// replacement waits a growing pause, and the report deadline, armed once at the first launch and kept across the failed
// ones, still decides with the report-timeout failure. The pauses are measured from the return of the ExitObserved hook
// to the replacement's Launching hook. The growth row decides the deadline's identity: the original callback is held
// from before the first replacement until three replacements started, and it alone must end the run. The wall-time row
// is unheld; its ceiling is a timing check of the venue, not evidence about which callback decided.
func TestCrashLoopBeforeReport(t *testing.T) {
	const ms = time.Millisecond
	tests := map[string]struct {
		// holdDeadline holds the first exit until the original deadline's callback entered, and that callback until
		// the first worker and three replacements were started.
		holdDeadline bool
		run          func(t *testing.T, w *cbkTWatch, s *ownedShim)
	}{
		// Catches a supervisor that keeps the fixed pause of the first quick crash for every crash before a report, and
		// one that arms the report deadline again at a replacement, once or every time: the original callback is then
		// stale when released, and a second callback must end the run. The row asks for no number of replacements
		// before the real deadline, since the deadline's decision is held.
		"success: workers that crash before reporting are replaced after growing pauses and the original report deadline alone ends the run": {holdDeadline: true, run: func(t *testing.T, w *cbkTWatch, s *ownedShim) {
			atLeast := []time.Duration{50 * ms, 100 * ms, 200 * ms, 400 * ms, 800 * ms, 1600 * ms, 3200 * ms, 5000 * ms}
			events := w.snapshot()
			if n := cbkTStarted(events); n < cbkTHeldStarts {
				t.Errorf("the supervisor started %d workers; want the first and at least three replacements", n)
			}
			uncertified := ""
			pairs := 0
			for i, e := range events {
				if e.kind != cbkTExitObserved {
					continue
				}
				// The worker that the stop disconnected has no replacement.
				launch := slices.IndexFunc(events[i+1:], cbkTOf(cbkTLaunching, 0))
				if launch < 0 {
					continue
				}
				if uncertified == "" {
					if bound, ok := cbkTUptimeBound(events, i); !ok || bound >= cbkTQuickUptime {
						uncertified = fmt.Sprintf("worker %d cannot be shown to have exited within 10 s of its start", e.pid)
						t.Logf("uncertified uptime from replacement %d on: %s", pairs+1, uncertified)
					}
				}
				gap := events[i+1+launch].at.Sub(e.at)
				if pairs < len(atLeast) && gap < atLeast[pairs] {
					if uncertified != "" {
						t.Logf("inconclusive: replacement %d, after worker %d crashed before reporting, was launched %v after the exit, below %v", pairs+1, e.pid, gap, atLeast[pairs])
					} else {
						t.Errorf("replacement %d, after worker %d crashed before reporting, was launched %v after the exit was observed; want at least %v", pairs+1, e.pid, gap, atLeast[pairs])
					}
				}
				pairs++
			}
			if pairs < 3 {
				t.Errorf("observed %d exits each followed by its replacement's launch; want at least 3", pairs)
			}
			if n := len(cbkTExpiring(events)); n != 1 {
				t.Errorf("the report deadline's callback ran %d times; want once: the original one, released after three replacements started", n)
			}
			if s.result == nil || s.result.Error() != ownedTimeoutText {
				t.Errorf("supervisor stopped with %v; want exactly the report timeout %q", s.result, ownedTimeoutText)
			}
		}},
		// Times the unheld deadline: its callback runs no earlier than 5 s after Run was called and, as a timing check of
		// the venue that decides nothing about a rearmed deadline, within the 5 s deadline plus a 2 s venue margin after the
		// first launch.
		"error: the report deadline armed at the first launch ends the run at 5 s with the report-timeout failure": {run: func(t *testing.T, w *cbkTWatch, s *ownedShim) {
			first, _, ok := w.find(0, cbkTOf(cbkTLaunching, 0))
			if !ok {
				t.Fatalf("the supervisor never launched a worker; it stopped with %v", s.result)
			}
			if s.result == nil || s.result.Error() != ownedTimeoutText {
				t.Errorf("supervisor stopped with %v; want exactly the report timeout %q", s.result, ownedTimeoutText)
			}
			expiring := cbkTExpiring(w.snapshot())
			if len(expiring) != 1 {
				t.Fatalf("the report deadline's callback ran %d times; want once, for the deadline armed at the first launch", len(expiring))
			}
			if at := expiring[0].at.Sub(s.startedAt); at < ownedReportDeadline {
				t.Errorf("the report deadline's callback ran %v after Run was called; want no earlier than %v", at, ownedReportDeadline)
			}
			if at := expiring[0].at.Sub(first.at); at > ownedReportDeadline+cbkTMargin {
				t.Errorf("venue timing check: the report deadline's callback ran %v after the first launch; want %v from that launch, with a margin of %v", at, ownedReportDeadline, cbkTMargin)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Each row waits for its own report deadline; the rows need not wait in turn.
			t.Parallel()
			w := cbkTNewWatch()
			w.holdExpiring = tc.holdDeadline
			s := cbkTStart(t, w)
			cbkTCrashUntilStopped(t, s, w, tc.holdDeadline)
			tc.run(t, w, s)
		})
	}
}
