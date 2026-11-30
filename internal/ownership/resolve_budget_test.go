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

package ownership_test

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// probeBudgetTVariable is the documented variable that configures the ownership probe budget.
const probeBudgetTVariable = "CODEX_GATEWAY_PROBE_TIMEOUT_MS"

// probeBudgetTQueryLimit aborts an implementation that keeps querying: no correct resolution comes near it.
const probeBudgetTQueryLimit = 100

// probeBudgetTPlatformDefault is the budget of an unconfigured probe on the platform the test runs on: 8000 ms on
// Windows and 2000 ms everywhere else (lib/process-supervision.js:349-354).
func probeBudgetTPlatformDefault() time.Duration {
	if runtime.GOOS == "windows" {
		return 8 * time.Second
	}
	return 2 * time.Second
}

// probeBudgetTProbe returns a constructed native probe whose configuration holds only the probe budget variable,
// set to value. Its evidence is never consulted by these rows: they inject Processes and read only its budget.
func probeBudgetTProbe(value string) *procinfo.Probe {
	return probeBudgetTSlowProbe(value, 0)
}

// probeBudgetTSlowProbe is probeBudgetTProbe whose configuration lookup takes delay on the caller's goroutine each
// time it is consulted.
func probeBudgetTSlowProbe(value string, delay time.Duration) *procinfo.Probe {
	p := procinfo.New(func(key string) (string, bool) {
		if delay > 0 {
			time.Sleep(delay)
		}
		if key == probeBudgetTVariable {
			return value, true
		}
		return "", false
	})
	return &p
}

// probeBudgetTCallerKey marks the caller's context, so that an evidence call can tell whether its context derives
// from the caller's.
type probeBudgetTCallerKey struct{}

// probeBudgetTAnswer is one scripted listener answer, given after delay has passed on the caller's goroutine.
type probeBudgetTAnswer struct {
	delay    time.Duration
	listener procinfo.Listener
	err      error
}

// probeBudgetTQuery is what one listener query was asked under: when it came, its context's deadline, and whether
// that context derives from the caller's.
type probeBudgetTQuery struct {
	at          time.Time
	deadline    time.Time
	hasDeadline bool
	fromCaller  bool
}

// probeBudgetTEvidence answers listener queries from a script and records the context of each. It is never asked for
// an identity, a table or an existence check: no scripted answer names a holder.
type probeBudgetTEvidence struct {
	mu sync.Mutex
	// answers holds the answer of each query in order; the last one repeats.
	answers []probeBudgetTAnswer
	queries []probeBudgetTQuery
	// unexpected lists every evidence call the script did not provide for.
	unexpected []string
}

func (e *probeBudgetTEvidence) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	deadline, ok := ctx.Deadline()
	e.mu.Lock()
	e.queries = append(e.queries, probeBudgetTQuery{at: time.Now(), deadline: deadline, hasDeadline: ok, fromCaller: ctx.Value(probeBudgetTCallerKey{}) != nil})
	n := len(e.queries)
	answer := e.answers[min(n-1, len(e.answers)-1)]
	e.mu.Unlock()
	if n > probeBudgetTQueryLimit {
		panic(fmt.Sprintf("more than %d listener queries; the resolution does not converge", probeBudgetTQueryLimit))
	}
	if answer.delay > 0 {
		time.Sleep(answer.delay)
	}
	return answer.listener, answer.err
}

func (e *probeBudgetTEvidence) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	e.note(fmt.Sprintf("identity %d", pid))
	return procinfo.Identity{}, fmt.Errorf("%w: no identity is scripted", procinfo.ErrUnknown)
}

func (e *probeBudgetTEvidence) Table(context.Context) (map[int]procinfo.Identity, error) {
	e.note("table")
	return nil, fmt.Errorf("%w: no table is scripted", procinfo.ErrUnknown)
}

func (e *probeBudgetTEvidence) Alive(ctx context.Context, pid int) (bool, error) {
	e.note(fmt.Sprintf("alive %d", pid))
	return false, fmt.Errorf("%w: no existence check is scripted", procinfo.ErrUnknown)
}

func (e *probeBudgetTEvidence) note(call string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.unexpected = append(e.unexpected, call)
}

func (e *probeBudgetTEvidence) recorded() (queries []probeBudgetTQuery, unexpected []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]probeBudgetTQuery(nil), e.queries...), append([]string(nil), e.unexpected...)
}

// probeBudgetTAuthority returns an authority over a fresh state root whose evidence is e and whose budget comes from
// probe; a nil probe leaves the budget to the shared default.
func probeBudgetTAuthority(t *testing.T, e *probeBudgetTEvidence, probe *procinfo.Probe) ownership.Authority {
	t.Helper()
	return ownership.Authority{
		Records:   ownership.Store{Root: stateRoot(t)},
		Processes: e,
		Probe:     probe,
		Legacy:    noLegacy,
	}
}

// probeBudgetTInconclusive is an answer that establishes no holder and invites the one retry.
var probeBudgetTInconclusive = procinfo.Listener{State: procinfo.ListenerAmbiguous}

// TestProbeBudgetResolveDeadline decides the one effective deadline of a resolution: the earlier of the caller's
// deadline and the resolution's entry plus the configured probe budget, fixed at entry and identical for the first
// inspection and its retry, under a context that derives from the caller's. Fake time passes between the two attempts,
// so that a deadline derived again at the retry is told apart, and a configuration lookup that takes time shows a
// deadline fixed after it instead of at entry. An authority without a configured probe uses the platform default as
// its budget, and that too caps a later caller deadline. The later caller deadlines are above every platform default.
func TestProbeBudgetResolveDeadline(t *testing.T) {
	const between = 10 * time.Millisecond
	tests := map[string]struct {
		probe *procinfo.Probe
		// parent, when positive, is the caller's own deadline from entry.
		parent time.Duration
		// platformDefault expects the platform default from entry instead of want.
		platformDefault bool
		want            time.Duration
	}{
		// Catches a resolution that ignores the configured budget and uses the platform default.
		"error: a configured budget bounds both attempts when the caller has no deadline": {probe: probeBudgetTProbe("40"), want: 40 * time.Millisecond},
		// Catches a resolution that takes any caller deadline as its budget instead of capping a later one.
		"error: a configured budget caps a later caller deadline": {probe: probeBudgetTProbe("40"), parent: 30 * time.Second, want: 40 * time.Millisecond},
		// Catches a configured budget that displaces an earlier caller deadline.
		"success: an earlier caller deadline bounds both attempts under a longer configured budget": {probe: probeBudgetTProbe("40"), parent: 20 * time.Millisecond, want: 20 * time.Millisecond},
		// Catches a configured budget clamped to the platform default, or ignored in favour of it.
		"error: a non-default configured budget bounds both attempts": {probe: probeBudgetTProbe("5000"), want: 5 * time.Second},
		// Catches a deadline fixed after the configuration lookup instead of at the resolution's entry.
		"error: a configuration lookup that takes time does not move the deadline fixed at entry": {probe: probeBudgetTSlowProbe("40", time.Millisecond), want: 40 * time.Millisecond},
		// Catches an authority without a configured probe that takes a later caller deadline as its budget.
		"error: without a configured probe the platform default caps a later caller deadline": {parent: 30 * time.Second, platformDefault: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				want := tt.want
				if tt.platformDefault {
					want = probeBudgetTPlatformDefault()
				}
				e := &probeBudgetTEvidence{answers: []probeBudgetTAnswer{{delay: between, listener: probeBudgetTInconclusive}, {listener: probeBudgetTInconclusive}}}
				a := probeBudgetTAuthority(t, e, tt.probe)
				ctx := context.WithValue(t.Context(), probeBudgetTCallerKey{}, name)
				entry := time.Now()
				if tt.parent > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithDeadline(ctx, entry.Add(tt.parent))
					defer cancel()
				}
				got, err := resolve(t, a, ctx, recordName, publicPort)
				queries, unexpected := e.recorded()
				if err != nil || got.Class != ownership.Unknown {
					t.Errorf("Resolve = %+v, %v; want an Unknown owner without an error", got, err)
				}
				if len(unexpected) != 0 {
					t.Errorf("Resolve made evidence calls the script does not provide for: %v", unexpected)
				}
				if len(queries) < 2 {
					t.Fatalf("Resolve made %d listener queries; the inconclusive first inspection must be retried once while budget is left", len(queries))
				}
				wantDeadline := entry.Add(want)
				for i, q := range queries[:2] {
					switch {
					case !q.fromCaller:
						t.Errorf("listener query %d at +%v ran under a context that does not derive from the caller's", i+1, q.at.Sub(entry))
					case !q.hasDeadline:
						t.Errorf("listener query %d at +%v ran without a deadline; want the effective deadline +%v", i+1, q.at.Sub(entry), want)
					case !q.deadline.Equal(wantDeadline):
						t.Errorf("listener query %d at +%v ran under the deadline +%v; want the effective deadline fixed at entry, +%v", i+1, q.at.Sub(entry), q.deadline.Sub(entry), want)
					}
				}
			})
		})
	}
}

// TestProbeBudgetResolveRetriesOnce decides that an inconclusive first inspection is retried once and only once, even
// when budget is left after the retry.
func TestProbeBudgetResolveRetriesOnce(t *testing.T) {
	tests := map[string]struct {
		probe *procinfo.Probe
	}{
		// Catches a resolution that keeps retrying while its configured budget lasts.
		"error: a configured budget with time left after the retry allows no third inspection": {probe: probeBudgetTProbe("40")},
		// Catches a resolution that keeps retrying while the default budget lasts.
		"error: the default budget with time left after the retry allows no third inspection": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := &probeBudgetTEvidence{answers: []probeBudgetTAnswer{{listener: probeBudgetTInconclusive}}}
				got, err := resolve(t, probeBudgetTAuthority(t, e, tt.probe), t.Context(), recordName, publicPort)
				queries, _ := e.recorded()
				if err != nil || got.Class != ownership.Unknown || got.Cause != "unidentified" {
					t.Errorf("Resolve = %+v, %v; want an unidentified Unknown owner without an error", got, err)
				}
				if len(queries) != 2 {
					t.Errorf("Resolve made %d listener queries; want the first inspection and exactly one retry", len(queries))
				}
			})
		})
	}
}

// TestProbeBudgetResolveLateEvidence decides that evidence arriving after the configured budget ended proves nothing:
// an absent listener reported late is a timed-out Unknown, not an unowned port.
func TestProbeBudgetResolveLateEvidence(t *testing.T) {
	const late = 50 * time.Millisecond
	absent := procinfo.Listener{State: procinfo.ListenerAbsent}
	tests := map[string]struct {
		answers []probeBudgetTAnswer
	}{
		// Catches a resolution under the platform default, which still takes an answer at 50 ms as evidence.
		"error: an absent listener reported after the configured budget ended is not absence": {answers: []probeBudgetTAnswer{{delay: late, listener: absent}}},
		// Catches the same on the retry, where the late answer would otherwise end the resolution as unowned.
		"error: an absent listener reported on the retry after the configured budget ended is not absence": {answers: []probeBudgetTAnswer{{listener: probeBudgetTInconclusive}, {delay: late, listener: absent}}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := &probeBudgetTEvidence{answers: tt.answers}
				got, err := resolve(t, probeBudgetTAuthority(t, e, probeBudgetTProbe("40")), t.Context(), recordName, publicPort)
				if err != nil {
					t.Errorf("Resolve returned %v; an exhausted budget is a timeout finding, not an error", err)
				}
				type view struct {
					Class ownership.Class
					PID   int
					Cause string
				}
				if diff := gocmp.Diff(view{Class: ownership.Unknown, Cause: "timeout"}, view{got.Class, got.PID, got.Cause}); diff != "" {
					t.Errorf("owner (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestProbeBudgetResolveUnboundedRefusal decides the refusal text of a timed-out resolution: it names the ceiling, in
// whole milliseconds, of the effective budget fixed at entry. A budget at the longest duration, which positive infinity
// saturates to, is named 9223372036855ms without an overflow, and the resolution does not wait for it when the
// evidence has already timed out; a fractional budget and an earlier caller deadline are rounded up to the next whole
// millisecond.
func TestProbeBudgetResolveUnboundedRefusal(t *testing.T) {
	const noWait = time.Second
	tests := map[string]struct {
		probe *procinfo.Probe
		// parent, when positive, is the caller's own deadline from entry.
		parent time.Duration
		want   string
	}{
		// Catches a refusal that ignores the configured budget, and one that truncates a fraction of a millisecond.
		"error: a fractional configured budget is named as its ceiling in milliseconds": {
			probe: probeBudgetTProbe("1.5"),
			want:  "could not confirm the owner of :18764 (last observed PID unknown); the ownership probe exhausted its 2ms budget (set CODEX_GATEWAY_PROBE_TIMEOUT_MS to override); left the listener untouched",
		},
		// Catches a refusal that names the configured budget instead of the earlier caller deadline that bounded the
		// resolution, and one that truncates its fraction.
		"success: an earlier caller deadline is named as the ceiling of its time in milliseconds": {
			probe:  probeBudgetTProbe("40"),
			parent: 7300 * time.Microsecond,
			want:   "could not confirm the owner of :18764 (last observed PID unknown); the ownership probe exhausted its 8ms budget (set CODEX_GATEWAY_PROBE_TIMEOUT_MS to override); left the listener untouched",
		},
		// Catches a refusal that ignores the configured budget, and one whose rounding up overflows to a negative count.
		"error: an infinite configured budget is named as its ceiling in milliseconds": {
			probe: probeBudgetTProbe("Infinity"),
			want:  "could not confirm the owner of :18764 (last observed PID unknown); the ownership probe exhausted its 9223372036855ms budget (set CODEX_GATEWAY_PROBE_TIMEOUT_MS to override); left the listener untouched",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := &probeBudgetTEvidence{answers: []probeBudgetTAnswer{{listener: procinfo.Listener{State: procinfo.ListenerTimedOut}, err: context.DeadlineExceeded}}}
				ctx := t.Context()
				entry := time.Now()
				if tt.parent > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithDeadline(ctx, entry.Add(tt.parent))
					defer cancel()
				}
				got, err := resolve(t, probeBudgetTAuthority(t, e, tt.probe), ctx, recordName, publicPort)
				if elapsed := time.Since(entry); elapsed >= noWait {
					t.Errorf("Resolve returned after %v of fake time; evidence that timed out at once needs no wait (ceiling %v)", elapsed, noWait)
				}
				if err != nil {
					t.Errorf("Resolve returned %v; want a timeout finding without an error", err)
				}
				if diff := gocmp.Diff(tt.want, got.Reason); diff != "" {
					t.Errorf("refusal text (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff("timeout", got.Cause); diff != "" {
					t.Errorf("short cause (-want +got):\n%s", diff)
				}
			})
		})
	}
}
