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

//go:build unix

package ownership_test

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// budgetRowsTOwnBound is the listener stand-in's usual own bound: longer than the configured budget, so that a stop
	// that caps the observation sees its own cap end first, and finite, so that a stop that does not still gets an
	// answer.
	budgetRowsTOwnBound = 300 * time.Millisecond
	// budgetRowsTEarlyBound is an own bound well inside the configured budget: the stand-in's deadline ends the
	// observation before any cap of the stop could.
	budgetRowsTEarlyBound = 10 * time.Millisecond
)

// budgetRowsTVariableName matches a configuration variable's name, such as CODEX_GATEWAY_PROBE_TIMEOUT_MS, so that a
// timeout word inside it is not taken for a description of the observation.
var budgetRowsTVariableName = regexp.MustCompile(`\b[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+\b`)

// budgetRowsTListener is the stop's evidence with a listener observation of its own. Without an answer it gives no
// state: it waits for its context to end or for its own bound, whichever comes first, and returns the zero Listener
// with the deadline's error, as a supplied evidence that honours its context does. With an answer it returns that
// answer at once. Identity and every other observation come from the fake host.
type budgetRowsTListener struct {
	*fakeHost
	answer *procinfo.Listener
	bound  time.Duration
	mu     sync.Mutex
	calls  int
}

func (l *budgetRowsTListener) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	l.mu.Lock()
	l.calls++
	l.mu.Unlock()
	if l.answer != nil {
		return *l.answer, nil
	}
	timer := time.NewTimer(l.bound)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return procinfo.Listener{}, ctx.Err()
	case <-timer.C:
		return procinfo.Listener{}, fmt.Errorf("the listener stand-in's own bound of %v ended: %w", l.bound, context.DeadlineExceeded)
	}
}

func (l *budgetRowsTListener) asked() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls
}

// budgetRowsTNamesTimeout reports whether text names a timeout, in any of the spellings a diagnostic may use for it,
// outside the names of configuration variables.
func budgetRowsTNamesTimeout(text string) bool {
	lower := strings.ToLower(budgetRowsTVariableName.ReplaceAllString(text, ""))
	return strings.Contains(lower, "timeout") || strings.Contains(lower, "timed out") || strings.Contains(lower, "deadline exceeded")
}

// TestBudgetRowsStopListenerTimeoutDiagnostic decides the text of a stop that refuses a supervisor record because the
// observation of its port's listener timed out while the caller lived, whether at the configured probe budget or
// earlier at the evidence's own deadline: the text names the timeout of that observation, outside any configuration
// variable's name, and never prints an empty state as an empty pair of parentheses. The control is a timely listener
// answer, whose ordinary state the text prints. The caller is live throughout; nothing is signalled. Whether the stop
// caps a supplied evidence's observation at all is not decided here.
func TestBudgetRowsStopListenerTimeoutDiagnostic(t *testing.T) {
	absent := procinfo.Listener{State: procinfo.ListenerAbsent}
	tests := map[string]struct {
		// answer, when set, is the listener's timely answer; otherwise the observation times out at the earlier of its
		// context's end and bound.
		answer *procinfo.Listener
		bound  time.Duration
	}{
		// Catches a stop that prints the observation's empty state as "()" and names no timeout when the listener
		// observation ended at a deadline without a state.
		"error: a listener observation that timed out is named as a timeout": {bound: budgetRowsTOwnBound},
		// Catches a stop that names the timeout only when its own cap ended the observation, and prints "()" when the
		// evidence's own earlier deadline ended it.
		"error: a listener observation that timed out early at its own deadline is named as a timeout": {bound: budgetRowsTEarlyBound},
		// Control: a timely answer prints its ordinary state.
		"error: a timely listener answer prints its ordinary state": {answer: &absent},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				path := stateRoot(t)
				h := newHost(supervisorSample(workerPID))
				expected := recordFor(path, supervisorSample(workerPID), roleSupervisor, publicPort)
				seed(t, path, recordName, expected)
				listener := &budgetRowsTListener{fakeHost: h, answer: tt.answer, bound: tt.bound}
				a := authorityOn(path, h)
				a.Processes = listener
				a.Probe = probeBudgetTProbe(budgetRowsTBudget)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				got := capture(func() error { return a.Stop(ctx, recordName, expected) })
				callerErr := ctx.Err()
				t.Logf("Stop = %v (panic %v); events: %s", got.err, got.panicked, describe(h.snapshot()))
				switch {
				case got.panicked != nil:
					t.Fatalf("Stop panicked: %v", got.panicked)
				case listener.asked() == 0:
					t.Fatalf("Stop = %v without observing the port's listener; the row's observation was never reached", got.err)
				case callerErr != nil:
					t.Fatalf("the caller's context had ended (%v) when Stop returned; nothing but the row's end ends it", callerErr)
				case got.err == nil:
					t.Fatal("Stop succeeded although the port's listener was not shown held by the recorded process")
				}
				if signals := h.signals(); len(signals) != 0 {
					t.Errorf("Stop sent %v; a listener that does not show the recorded process permits no signal", signals)
				}
				text := got.err.Error()
				if strings.Contains(text, "()") {
					t.Errorf("Stop = %q; the text prints an empty listener state as an empty pair of parentheses", text)
				}
				if tt.answer != nil {
					if !strings.Contains(text, string(tt.answer.State)) {
						t.Errorf("Stop = %q; want the listener's ordinary state %q named", text, tt.answer.State)
					}
					return
				}
				if !budgetRowsTNamesTimeout(text) {
					t.Errorf("Stop = %q; want the timeout of the listener observation named outside any configuration variable's name", text)
				}
			})
		})
	}
}
