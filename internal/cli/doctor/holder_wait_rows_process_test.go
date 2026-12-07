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

package doctor_test

import (
	"cmp"
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

type docLstTHolderSample struct {
	owner ownership.Owner
	err   error
	spent time.Duration
}

// TestDoctorAwaitsFreshHolder isolates the arrange-time proof from processes, ports and the ownership probe.
func TestDoctorAwaitsFreshHolder(t *testing.T) {
	const (
		defaultPort     = "47217"
		pid             = 2379
		otherPID        = 8397
		bound           = 100 * time.Millisecond
		pause           = 10 * time.Millisecond
		shortBound      = 20 * time.Millisecond
		longPause       = 10000 * time.Millisecond
		prompt          = 5000 * time.Millisecond
		unexpectedLimit = 4
	)
	const (
		endBefore         = "end before the call"
		endDuring         = "end during the pause"
		cancelBefore      = "cancel before the call"
		cancelDuring      = "cancel during the pause"
		deadlineBefore    = "deadline before the call"
		endAfterSample    = "end before the sample returns"
		cancelAfterSample = "cancel before the sample returns"
	)
	ready := docLstTHolderSample{owner: ownership.Owner{Class: ownership.LegacyNode, PID: pid}}
	hidden := docLstTHolderSample{owner: ownership.Owner{
		Class: ownership.Unknown, Cause: "unidentified", Reason: "holder not visible",
	}}
	slowHidden := docLstTHolderSample{owner: hidden.owner, spent: 6 * time.Millisecond}
	laterHidden := docLstTHolderSample{owner: ownership.Owner{Class: ownership.Unknown, Cause: "unidentified", Reason: "still hidden after inspection"}}
	foreign := docLstTHolderSample{owner: ownership.Owner{
		Class: ownership.Foreign, PID: otherPID, Reason: "different install", Root: "/fixture/foreign",
		Image: "/fixture/foreign/bin/node",
	}}
	ours := docLstTHolderSample{owner: ownership.Owner{
		Class: ownership.Ours, PID: pid, Reason: "owned by Go", Image: "/fixture/ours/bin/model-gateway",
		Record: procinfo.Record{PID: pid, Role: "shim", StateRoot: "/fixture/ours"},
	}}
	probeErr := errors.New("probe could not inspect the holder")
	tests := map[string]struct {
		port       string
		want       ownership.Class
		wantPID    int
		script     []docLstTHolderSample
		calls      int
		bound      time.Duration
		pause      time.Duration
		interrupt  string
		terminal   bool
		reason     error
		atBound    bool
		spansBound bool
		prompt     bool
	}{
		"success: wanted unknown first": {
			want: ownership.Unknown, script: []docLstTHolderSample{hidden}, calls: 1, terminal: true,
			bound: bound, pause: pause,
		},
		"success: wanted class without a PID requirement": {
			want: ownership.LegacyNode, script: []docLstTHolderSample{ready}, calls: 1, terminal: true,
			bound: bound, pause: pause,
		},
		"success: wanted class and PID": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{ready}, calls: 1, terminal: true,
			bound: bound, pause: pause,
		},
		"success: visible after one unidentified sample": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{slowHidden, ready}, calls: 2,
			bound: bound, pause: pause,
		},
		"success: visible after several unidentified samples": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{slowHidden, hidden, slowHidden, ready}, calls: 4,
			bound: bound, pause: pause,
		},
		"error: unidentified then a different holder": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{hidden, foreign, ready}, calls: 2,
			reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: a probe error even with the wanted holder": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{{owner: ready.owner, err: probeErr}, ready},
			calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: a different class with the same PID": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{ours, ready},
			calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: the wanted class with a different PID": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				{owner: ownership.Owner{Class: ownership.LegacyNode, PID: otherPID}}, ready,
			}, calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: unknown with a PID": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				{owner: ownership.Owner{Class: ownership.Unknown, PID: otherPID, Cause: "unidentified", Reason: "unexpected process"}}, ready,
			}, calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: unknown with timeout": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				{owner: ownership.Owner{Class: ownership.Unknown, Cause: "timeout", Reason: "inspection timed out"}}, ready,
			}, calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: unknown with unreadable command": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				{owner: ownership.Owner{Class: ownership.Unknown, Cause: "unreadable-command", Reason: "command unavailable"}}, ready,
			}, calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: port owned without an identified holder": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				{owner: ownership.Owner{Class: ownership.PortOwned, Cause: "unidentified", Reason: "port is bound"}}, ready,
			}, calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: unowned port": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				{owner: ownership.Owner{Class: ownership.Unowned, Reason: "port is vacant"}}, ready,
			}, calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: holder ended before the call": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{ready},
			terminal: true, reason: errDocLstTHolderEnded, interrupt: endBefore, bound: bound, pause: pause,
		},
		"error: holder ended during the pause": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{hidden, ready}, calls: 1,
			reason: errDocLstTHolderEnded, interrupt: endDuring, bound: 2 * longPause, pause: longPause, prompt: true,
		},
		"error: persistent unidentified through the bound": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				slowHidden,
				{owner: laterHidden.owner, spent: slowHidden.spent},
			}, calls: 2, reason: errDocLstTHolderUnproved, spansBound: true, bound: shortBound, pause: pause, prompt: true,
		},
		"error: pause chosen longer than the remaining bound": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{hidden, ready}, calls: 1,
			reason: errDocLstTHolderUnproved, atBound: true, bound: shortBound, pause: longPause, prompt: true,
		},
		"error: context canceled before the call": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{ready},
			terminal: true, interrupt: cancelBefore, bound: bound, pause: pause,
		},
		"error: context deadline already expired": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{ready},
			terminal: true, interrupt: deadlineBefore, bound: bound, pause: pause,
		},
		"error: context canceled during the pause": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{hidden, ready}, calls: 1,
			interrupt: cancelDuring, bound: 2 * longPause, pause: longPause, prompt: true,
		},
		"success: wanted holder with a zero bound": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{ready}, calls: 1, terminal: true, pause: pause,
		},
		"error: unidentified with a zero bound still samples once": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{hidden, ready}, calls: 1,
			terminal: true, reason: errDocLstTHolderUnproved, pause: pause,
		},
		"error: unidentified sample with a probe error does not retry": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{{owner: hidden.owner, err: probeErr}, ready},
			calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: unknown with no cause does not retry": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				{owner: ownership.Owner{Class: ownership.Unknown, Reason: "cause unavailable"}}, ready,
			}, calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: no new sample when the next pause ends at the bound": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{hidden, laterHidden, ready}, calls: 2,
			reason: errDocLstTHolderUnproved, atBound: true, bound: shortBound, pause: pause,
		},
		"success: wanted sample begun before the bound finishes after it": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				slowHidden, {owner: ready.owner, spent: slowHidden.spent},
			}, calls: 2, spansBound: true, bound: shortBound, pause: pause,
		},
		"error: different holder sampled before the bound remains decisive after it": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				slowHidden, {owner: foreign.owner, spent: slowHidden.spent},
			}, calls: 2, spansBound: true, reason: errDocLstTHolderMismatch, bound: shortBound, pause: pause,
		},
		"error: wanted result does not outlive the holder's end": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{ready}, calls: 1, terminal: true,
			reason: errDocLstTHolderEnded, interrupt: endAfterSample, bound: bound, pause: pause,
		},
		"error: wanted result does not outlive cancellation": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{ready}, calls: 1, terminal: true,
			interrupt: cancelAfterSample, bound: bound, pause: pause,
		},
		"error: holder end wins over a definitive probe error": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{{owner: foreign.owner, err: probeErr}},
			calls: 1, terminal: true, reason: errDocLstTHolderEnded, interrupt: endAfterSample, bound: bound, pause: pause,
		},
		"error: cancellation wins over a definitive probe error": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{{owner: foreign.owner, err: probeErr}},
			calls: 1, terminal: true, interrupt: cancelAfterSample, bound: bound, pause: pause,
		},
		"error: holder end wins over an unidentified sample": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{hidden}, calls: 1, terminal: true,
			reason: errDocLstTHolderEnded, interrupt: endAfterSample, bound: bound, pause: pause,
		},
		"error: cancellation wins over an unidentified sample": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{hidden}, calls: 1, terminal: true,
			interrupt: cancelAfterSample, bound: bound, pause: pause,
		},
		"error: a zero wanted PID does not excuse the wrong class": {
			port: "47218", want: ownership.Ours, script: []docLstTHolderSample{ready, ours}, calls: 1, terminal: true,
			reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
		"error: an unrecognized nonempty cause is not transient": {
			want: ownership.LegacyNode, wantPID: pid, script: []docLstTHolderSample{
				{owner: ownership.Owner{Class: ownership.Unknown, Cause: "other-refusal"}}, ready,
			}, calls: 1, terminal: true, reason: errDocLstTHolderMismatch, bound: bound, pause: pause,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := cmp.Or(tt.port, defaultPort)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var ended chan struct{}
				switch tt.interrupt {
				case endBefore, endDuring, endAfterSample:
					ended = make(chan struct{})
					if tt.interrupt == endBefore {
						close(ended)
					}
				case cancelBefore:
					cancel()
				case deadlineBefore:
					deadlineCtx, cancelDeadline := context.WithDeadline(ctx, time.Now())
					defer cancelDeadline()
					ctx = deadlineCtx
				}

				type observation struct {
					ctx               context.Context
					entered, finished time.Time
				}
				returned := make(chan struct{})
				var mu sync.Mutex
				observations := make([]observation, 0, tt.calls+unexpectedLimit)
				snapshot := func() []observation {
					mu.Lock()
					defer mu.Unlock()
					return slices.Clone(observations)
				}
				sample := func(sampleCtx context.Context) (ownership.Owner, error) {
					mu.Lock()
					i := len(observations)
					if i == cap(observations) {
						mu.Unlock()
						t.Errorf("proof reached %d unexpected samples; want %d total calls", unexpectedLimit+1, tt.calls)
						runtime.Goexit()
					}
					observations = append(observations, observation{ctx: sampleCtx, entered: time.Now()})
					mu.Unlock()
					select {
					case <-returned:
						t.Errorf("sample %d entered after the proof returned; want no later samples", i+1)
					default:
					}
					step := docLstTHolderSample{err: probeErr}
					if i < len(tt.script) {
						step = tt.script[i]
					}
					if step.spent != 0 {
						<-time.After(step.spent)
					}
					if i == 0 {
						switch tt.interrupt {
						case endAfterSample:
							close(ended)
						case cancelAfterSample:
							cancel()
						}
					}
					mu.Lock()
					observations[i].finished = time.Now()
					mu.Unlock()
					return step.owner, step.err
				}
				start := time.Now()
				var err error
				var finished time.Time
				go func() {
					defer close(returned)
					err = docLstTAwaitHolder(ctx, docLstTHolderWait{
						port: port, want: tt.want, wantPID: tt.wantPID, sample: sample, ended: ended, bound: tt.bound, pause: tt.pause,
					})
					finished = time.Now()
				}()

				// Quiescence checks progress before firing any timer. A non-yielding loop or a block on
				// external work can stall this check, so those still require the test binary's timeout.
				synctest.Wait()
				select {
				case <-returned:
					if !tt.terminal {
						t.Errorf("proof returned before waiting, with %d samples; want it to pause or finish the sample", len(snapshot()))
					}
				default:
					if tt.terminal {
						t.Errorf("proof still waiting after %d samples; want an immediate result", len(snapshot()))
					}
				}
				if tt.interrupt == endDuring || tt.interrupt == cancelDuring {
					if diff := gocmp.Diff(1, len(snapshot())); diff != "" {
						t.Errorf("sample count before interrupt (-want +got):\n%s", diff)
					}
					if tt.interrupt == endDuring {
						close(ended)
					} else {
						cancel()
					}
					synctest.Wait()
					select {
					case <-returned:
					default:
						t.Error("proof still waiting after interrupt; want a result before any further pause")
					}
				}
				if tt.atBound {
					<-time.After(tt.bound)
					synctest.Wait()
					select {
					case <-returned:
					default:
						t.Errorf("proof still waiting at the bound %s after %d samples; want a result at expiry", tt.bound, len(snapshot()))
					}
				}

				// Wake even if a faulty wait keeps rearming timers. Cancellation lets a cooperative
				// wait finish; bubble teardown fails if it instead leaves a goroutine blocked.
				watchdog := time.NewTimer(tt.bound + tt.pause + prompt)
				defer watchdog.Stop()
				select {
				case <-returned:
				case <-watchdog.C:
					cancel()
					t.Fatalf("proof has not returned after its scripted events (%d samples); want a result", len(snapshot()))
				}
				if finished.IsZero() {
					t.Fatal("proof stopped without returning; want the scripted result")
				}
				// Give pending work a finite chance to reach the fake, without sleeping in real time.
				<-time.After(max(tt.bound, tt.pause))
				synctest.Wait()
				got := snapshot()
				if diff := gocmp.Diff(tt.calls, len(got)); diff != "" {
					t.Errorf("sample count (-want +got):\n%s", diff)
				}
				for i, seen := range got {
					if seen.ctx != ctx {
						t.Errorf("sample %d context = %p; want the original context %p", i+1, seen.ctx, ctx)
					}
					if seen.finished.IsZero() || seen.finished.After(finished) {
						t.Errorf("sample %d had not finished before the proof returned", i+1)
					}
					if i == 0 || seen.entered.After(finished) {
						continue
					}
					if spacing := seen.entered.Sub(got[i-1].finished); spacing < tt.pause {
						t.Errorf("sample %d started %s after the preceding sample; want at least %s", i+1, spacing, tt.pause)
					}
					if !seen.entered.Before(start.Add(tt.bound)) {
						t.Errorf("sample %d started at %s; want it before the %s bound", i+1, seen.entered.Sub(start), tt.bound)
					}
				}
				elapsed := finished.Sub(start)
				if tt.prompt && elapsed >= prompt {
					t.Errorf("proof took %s; want less than %s (bound %s, pause %s)", elapsed, prompt, tt.bound, tt.pause)
				}
				if tt.atBound && elapsed != tt.bound {
					t.Errorf("proof returned at %s; want it at the %s bound", elapsed, tt.bound)
				}
				if tt.spansBound && len(got) >= tt.calls {
					last := got[tt.calls-1]
					if !last.finished.After(start.Add(tt.bound)) || finished.Before(last.finished) {
						t.Errorf("sample %d finished at %s, proof at %s; want the sample to finish after the %s bound and no later than the proof", tt.calls, last.finished.Sub(start), elapsed, tt.bound)
					}
				}
				if !tt.atBound && tt.interrupt != endDuring && tt.interrupt != cancelDuring && tt.calls > 0 && len(got) >= tt.calls {
					if lag := finished.Sub(got[tt.calls-1].finished); lag > 0 {
						t.Errorf("proof returned %s after the deciding sample; want no further pause", lag)
					}
				}

				switch tt.interrupt {
				case cancelBefore, cancelDuring, deadlineBefore, cancelAfterSample:
					if want := ctx.Err(); want == nil || !errors.Is(err, want) {
						t.Errorf("proof error type = %T with context error %v; want it to match the context error", err, want)
					}
					return
				}
				if tt.reason == nil {
					if err != nil {
						t.Errorf("proof error type = %T; want nil", err)
					}
					return
				}
				proofErr, ok := errors.AsType[*docLstTHolderError](err)
				if !ok || proofErr == nil {
					t.Fatalf("proof error type = %T; want a non-nil holder error", err)
				}
				if !errors.Is(err, tt.reason) || !errors.Is(proofErr.reason, tt.reason) || !errors.Is(tt.reason, proofErr.reason) {
					t.Errorf("proof reason = %v; want %v", proofErr.reason, tt.reason)
				}
				if proofErr.port != port || proofErr.want != tt.want || proofErr.wantPID != tt.wantPID || proofErr.bound != tt.bound {
					t.Errorf("proof request = (port %q, class %q, PID %d, bound %s); want (%q, %q, %d, %s)",
						proofErr.port, proofErr.want, proofErr.wantPID, proofErr.bound, port, tt.want, tt.wantPID, tt.bound)
				}
				if diff := gocmp.Diff(tt.calls, proofErr.samples); diff != "" {
					t.Errorf("holder error sample count (-want +got):\n%s", diff)
				}
				if !errors.Is(tt.reason, errDocLstTHolderEnded) {
					last := tt.script[tt.calls-1]
					if diff := gocmp.Diff(last.owner, proofErr.owner); diff != "" {
						t.Errorf("holder error owner (-want +got):\n%s", diff)
					}
					if !errors.Is(proofErr.probeErr, last.err) || !errors.Is(last.err, proofErr.probeErr) {
						t.Errorf("holder error probe error = %v; want %v", proofErr.probeErr, last.err)
					}
				}
			})
		})
	}
}
