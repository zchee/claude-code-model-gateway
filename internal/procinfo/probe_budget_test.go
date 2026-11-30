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

package procinfo

import (
	"context"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// probeBudgetTVariable is the documented variable that configures the ownership probe budget.
const probeBudgetTVariable = "CODEX_GATEWAY_PROBE_TIMEOUT_MS"

// probeBudgetTPlatformDefault is the budget of an unconfigured probe on the platform the test runs on: 8000 ms on
// Windows and 2000 ms everywhere else (lib/process-supervision.js:349-354).
func probeBudgetTPlatformDefault() time.Duration {
	if runtime.GOOS == "windows" {
		return 8 * time.Second
	}
	return 2 * time.Second
}

// probeBudgetTLookup returns a configuration lookup that holds only the probe budget variable, set to value.
func probeBudgetTLookup(value string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		if key == probeBudgetTVariable {
			return value, true
		}
		return "", false
	}
}

// probeBudgetTNoPanic runs call and turns a panic into a failure of the calling test, so that an unimplemented
// function fails only the row that calls it.
func probeBudgetTNoPanic[T any](t *testing.T, what string, call func() T) (result T) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("%s panicked: %v", what, p)
		}
	}()
	return call()
}

// TestProbeBudgetTimeout decides how a probe turns its configuration into the budget it reports: the source applies
// JavaScript's Number to the variable, falls back to the platform default for an unset, empty, zero, NaN or malformed
// value, and clamps every other number to at least one millisecond; a representable fraction of a millisecond is kept
// and a budget beyond the longest duration saturates. A probe without a lookup never reads the process environment.
func TestProbeBudgetTimeout(t *testing.T) {
	saturated := time.Duration(math.MaxInt64)
	tests := map[string]struct {
		// value is the variable's value; set reports whether the lookup holds it at all.
		value string
		set   bool
		// ambient, when set, is put into the process environment and the probe gets no lookup at all.
		ambient string
		// platformDefault expects the platform's default instead of want.
		platformDefault bool
		want            time.Duration
	}{
		// Catches a budget that is not the platform's own default, such as Windows' 8000 ms everywhere.
		"success: an absent variable selects the platform default": {platformDefault: true},
		// Catches an empty value read as zero milliseconds or clamped to one millisecond.
		"success: an empty value selects the platform default": {set: true, platformDefault: true},
		// Catches a malformed value read as zero milliseconds, or parsed leniently up to its first non-digit.
		"success: a malformed value selects the platform default": {value: "2s", set: true, platformDefault: true},
		// Catches zero clamped to one millisecond instead of falling back.
		"success: zero selects the platform default": {value: "0", set: true, platformDefault: true},
		// Catches NaN passed through the clamp, which leaves it NaN and converts it to an arbitrary duration.
		"success: NaN selects the platform default": {value: "NaN", set: true, platformDefault: true},
		// Catches a negative value falling back to the default instead of being clamped.
		"success: a negative value is clamped to one millisecond": {value: "-5", set: true, want: time.Millisecond},
		// Catches a positive value below one millisecond kept as it is or truncated to zero.
		"success: a positive value below one millisecond is clamped to one millisecond": {value: "0.25", set: true, want: time.Millisecond},
		// Catches a fraction truncated to whole milliseconds.
		"success: a fractional value keeps its fraction": {value: "1.5", set: true, want: 1500 * time.Microsecond},
		// Catches a value read in seconds or in nanoseconds.
		"success: a whole value is that many milliseconds": {value: "40", set: true, want: 40 * time.Millisecond},
		// Catches a conversion of positive infinity that overflows to a negative or zero duration.
		"success: positive infinity saturates at the longest duration": {value: "Infinity", set: true, want: saturated},
		// Catches a finite value beyond the longest duration that overflows instead of saturating.
		"success: a finite value beyond the longest duration saturates": {value: "1e300", set: true, want: saturated},
		// Catches a probe without a lookup that falls back to the process environment.
		"success: a probe without a lookup ignores the process environment": {ambient: "5000", platformDefault: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			want := tt.want
			if tt.platformDefault {
				want = probeBudgetTPlatformDefault()
			}
			var p Probe
			switch {
			case tt.ambient != "":
				t.Setenv(probeBudgetTVariable, tt.ambient)
				p = New(nil)
			case tt.set:
				p = New(probeBudgetTLookup(tt.value))
			default:
				p = New(func(string) (string, bool) { return "", false })
			}
			if got := probeBudgetTNoPanic(t, "Probe.Timeout", p.Timeout); got != want {
				t.Errorf("Timeout() with %s=%q (set %v, ambient %q) on %s = %v (%d ns); want %v (%d ns)", probeBudgetTVariable, tt.value, tt.set, tt.ambient, runtime.GOOS, got, int64(got), want, int64(want))
			}
		})
	}
}

// TestProbeBudgetAdmissionPerConstructedProbe decides the reach of a constructed probe's single listener query
// slot: a copy of the probe shares it, so that while a query abandoned at its caller's deadline still runs the copy is
// refused as unknown without starting another query, and is admitted once that query has finished; a probe
// constructed independently has a slot of its own and is admitted meanwhile. The independent query is made while the
// first slot is still occupied, which rejects one slot shared by every probe of the process.
func TestProbeBudgetAdmissionPerConstructedProbe(t *testing.T) {
	const port uint16 = 27123
	synctest.Test(t, func(t *testing.T) {
		lookup := probeBudgetTLookup("40")
		release := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(release) })
		// The fake clock stops when this function returns: the blocked query is released here on every path, and the
		// bubble joins its worker before Test returns.
		defer releaseOnce()

		first := New(lookup)
		var firstCalls atomic.Int32
		first.sockets = func(context.Context) ([]socketEvidence, error) {
			if firstCalls.Add(1) == 1 {
				// Some kernel reads do not observe cancellation: this one ends only when the row releases it.
				<-release
			}
			return nil, nil
		}
		copyOfFirst := first
		independent := New(lookup)
		var independentCalls atomic.Int32
		independent.sockets = func(context.Context) ([]socketEvidence, error) {
			independentCalls.Add(1)
			return []socketEvidence{{port: port, listening: true, owners: []int{702}}}, nil
		}

		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		got := first.Listener(ctx, port)
		cancel()
		if want := (Listener{State: ListenerTimedOut}); got != want || firstCalls.Load() != 1 {
			t.Fatalf("the first query = %+v after %d socket queries; want %+v after one blocked query", got, firstCalls.Load(), want)
		}

		// Catches a copy that has a slot of its own, or a slot released when the caller left instead of when the
		// query finished.
		if got := copyOfFirst.Listener(t.Context(), port); got != (Listener{State: ListenerUnknown}) || firstCalls.Load() != 1 {
			t.Errorf("a copy of the occupied probe = %+v after %d socket queries; want %+v without a second query", got, firstCalls.Load(), Listener{State: ListenerUnknown})
		}
		// Catches one slot shared by every probe of the process: an independently constructed probe is admitted while
		// the first probe's query still runs.
		if got := independent.Listener(t.Context(), port); got != (Listener{State: ListenerIdentified, PID: 702}) || independentCalls.Load() != 1 {
			t.Errorf("an independent probe while the first slot is occupied = %+v after %d socket queries; want %+v after one", got, independentCalls.Load(), Listener{State: ListenerIdentified, PID: 702})
		}

		releaseOnce()
		synctest.Wait()
		// Catches a slot that stays taken after the abandoned query finished.
		if got := copyOfFirst.Listener(t.Context(), port); got != (Listener{State: ListenerAbsent}) || firstCalls.Load() != 2 {
			t.Errorf("the copy once the first query finished = %+v after %d socket queries; want %+v after two", got, firstCalls.Load(), Listener{State: ListenerAbsent})
		}
		t.Logf("socket queries: first probe and its copy %d, independent probe %d", firstCalls.Load(), independentCalls.Load())
	})
}
