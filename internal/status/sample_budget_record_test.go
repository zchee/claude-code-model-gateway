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

// The supervisor record these rows seed, and the record store the reader reads it through, are implemented on Linux
// and macOS only.

//go:build linux || darwin

package status

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

const (
	// statusBudgetTRecordName is the record of the state root's supervisor.
	statusBudgetTRecordName = "guardian"
	// statusBudgetTPID is the recorded supervisor, which does not hold the public port.
	statusBudgetTPID   = 900
	statusBudgetTSince = "Wed Sep  9 23:24:12 2026"
	statusBudgetTExe   = "/opt/model-gateway/bin/model-gateway"
	// statusBudgetTClassified is when the classification of the record rows answers that nobody holds the public
	// port, inside its own 40 ms budget; the identity sample starts then.
	statusBudgetTClassified = 30 * time.Millisecond
)

const (
	statusBudgetTTokenA = procinfo.StartToken("2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/880900")
	statusBudgetTTokenB = procinfo.StartToken("2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/990900")
)

// statusBudgetTStarting is the reading of a recorded supervisor on an unowned port that its identity sample did not
// retire: starting since its record's start.
var statusBudgetTStarting = statusBudgetTShimView{State: shimstate.Starting, PID: statusBudgetTPID, Since: statusBudgetTSince, Class: ownership.Unowned}

// statusBudgetTLive is a live sample of the recorded supervisor showing token.
func statusBudgetTLive(token procinfo.StartToken) procinfo.Identity {
	return procinfo.Identity{
		PID:        statusBudgetTPID,
		ParentPID:  1,
		Argv:       []string{statusBudgetTExe, "serve-shim"},
		Birth:      time.Date(2026, time.September, 9, 23, 24, 12, 0, time.Local),
		Image:      procinfo.ImageEvidence{Image: procinfo.Image{Path: statusBudgetTExe, Device: 64769, Inode: 4242}, DirectFromExecutable: true},
		StartToken: token,
	}
}

// seedRecord writes the supervisor's record, with token A, into the state root the inputs read records from, and
// returns the bytes of its two files as written.
func (w *statusBudgetTWorld) seedRecord(t *testing.T) map[string]string {
	t.Helper()
	root := w.in.shim.Authority.Records.Root
	record := procinfo.Record{
		PID:        statusBudgetTPID,
		Command:    statusBudgetTExe + " serve-shim",
		StartedAt:  statusBudgetTSince,
		Role:       "supervisor",
		StateRoot:  root,
		Generation: "generation-1",
		Port:       statusBudgetTPublicPort,
		Version:    statusBudgetTVersion,
		Image:      procinfo.Image{Path: statusBudgetTExe, Device: 64769, Inode: 4242},
		StartToken: statusBudgetTTokenA,
	}
	if err := procinfo.WriteRecord(root, statusBudgetTRecordName, record); err != nil {
		t.Fatalf("seed the record in %s: %v", root, err)
	}
	return w.recordFiles(t)
}

// recordFiles returns the bytes of the record's two files; a file that is gone is absent from the result.
func (w *statusBudgetTWorld) recordFiles(t *testing.T) map[string]string {
	t.Helper()
	files := map[string]string{}
	for _, name := range []string{statusBudgetTRecordName + ".pid.json", statusBudgetTRecordName + ".pid"} {
		data, err := os.ReadFile(filepath.Join(w.in.shim.Authority.Records.Root, name))
		switch {
		case errors.Is(err, os.ErrNotExist):
			continue
		case err != nil:
			t.Fatalf("read the record file %s: %v", name, err)
		}
		files[name] = string(data)
	}
	return files
}

// statusBudgetTSampledTimes is one identity sample as these rows decide it: its start, its answer and its deadline,
// each from the status sample's entry, and whether its context derives from the caller's.
type statusBudgetTSampledTimes struct {
	PID                     int
	Entry, Answer, Deadline time.Duration
	FromCaller              bool
}

func statusBudgetTTimesOf(s statusBudgetTSampled, entry time.Time) statusBudgetTSampledTimes {
	v := statusBudgetTSampledTimes{PID: s.pid, Entry: s.entry.Sub(entry), Answer: s.answered.Sub(entry), FromCaller: s.fromCaller}
	if s.hasDeadline {
		v.Deadline = s.deadline.Sub(entry)
	}
	return v
}

// TestStatusProbeBudgetRecordIdentity decides on the fake clock the identity sample of the recorded supervisor of an
// unowned port, which the reader takes only after the classification and the health exchange were joined and the
// record was read. Its deadline is fixed when it starts: the earlier of the caller's live deadline and the status
// call's budget from that start, under a context derived from the caller's. The classification answers 30 ms after
// entry, inside its own 40 ms budget, so that the sample starts at +30 ms; the sample's deadline under a 40 ms budget
// is then +70 ms, which a budget taken from the status sample's entry (+40 ms) and the platform default (+30 ms plus
// the default) both miss. The process environment says 7 ms: a probe that reads it ends the classification at +7 ms,
// before its answer, and no identity sample is taken at all.
func TestStatusProbeBudgetRecordIdentity(t *testing.T) {
	tests := map[string]struct {
		value *string
		// parent, when positive, is the caller's own deadline from entry.
		parent time.Duration
		// deadline is the sample's deadline from the status sample's entry; zero is the sample's start plus the
		// platform default.
		deadline time.Duration
	}{
		// Catches a status sample that leaves the identity sample on the shared default budget, one that bounds it by
		// a reading-wide or sample-wide 40 ms from entry, and one that reuses the classification's deadline.
		"error: the identity sample gets the configured budget from its own start": {value: new("40"), deadline: 70 * time.Millisecond},
		// Same under a later caller deadline.
		"error: the identity sample gets the configured budget from its own start under a later caller deadline": {value: new("40"), parent: 30 * time.Second, deadline: 70 * time.Millisecond},
		// Control: passes on the shared default too. Catches an identity sample whose probe reads the process
		// environment when the call configures nothing (no identity sample is then taken).
		"success: without a configured budget the identity sample gets the platform default from its own start": {},
		// Control: passes on the shared default too. Catches a fresh identity budget that displaces the caller's
		// earlier, still live deadline (+50 ms against +70 ms), and an identity context that drops the caller's
		// deadline or value.
		"success: an earlier live caller deadline bounds the identity sample": {value: new("40"), parent: 50 * time.Millisecond, deadline: 50 * time.Millisecond},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientShort)
			peer := statusBudgetTClosingPeer(t)
			synctest.Test(t, func(t *testing.T) {
				w := statusBudgetTNewWorld(t, tt.value, peer.port, statusBudgetTAnswer{delay: statusBudgetTClassified, listener: statusBudgetTAbsent})
				w.seedRecord(t)
				w.sampler.id = statusBudgetTLive(statusBudgetTTokenA)
				entry := time.Now()
				r := statusBudgetTSample(statusBudgetTCaller(t, name, entry, tt.parent), w.in)
				switch {
				case r.panicked != nil:
					t.Fatalf("the sample panicked: %v", r.panicked)
				case r.err != nil:
					t.Fatalf("the sample returned %v with its caller live at +%v; want a snapshot", r.err, time.Since(entry))
				}
				if diff := gocmp.Diff(statusBudgetTStarting, statusBudgetTViewOf(r.snapshot.Shim)); diff != "" {
					t.Errorf("the sampled shim reading (-want +got):\n%s", diff)
				}
				samples, unexpected := w.sampler.recorded()
				if len(unexpected) != 0 {
					t.Errorf("the reader made evidence calls the script does not provide for: %v", unexpected)
				}
				if len(samples) != 1 {
					t.Fatalf("the recorded supervisor was sampled %d times; want once", len(samples))
				}
				deadline := tt.deadline
				if deadline == 0 {
					deadline = statusBudgetTClassified + statusBudgetTDefault()
				}
				want := statusBudgetTSampledTimes{PID: statusBudgetTPID, Entry: statusBudgetTClassified, Answer: statusBudgetTClassified, Deadline: deadline, FromCaller: true}
				if diff := gocmp.Diff(want, statusBudgetTTimesOf(samples[0], entry)); diff != "" {
					t.Errorf("the identity sample, times from the status sample's entry (-want +got):\n%s", diff)
				}
			})
			statusBudgetTCheckPeer(t, peer, 1)
		})
	}
}

// TestStatusProbeBudgetRecordIdentityLateEvidence decides on the fake clock that an identity answer arriving after the
// identity sample's configured deadline authorizes nothing: neither a late proof of absence nor a late sample of
// another lifetime retires the record or warns, and with the caller live the snapshot shows the record's supervisor as
// starting. Each row requires the sample to have started at +30 ms under +70 ms and its late answer to have been
// returned at +71 ms. The process environment says 100 ms, so a probe that reads it accepts the answer.
func TestStatusProbeBudgetRecordIdentityLateEvidence(t *testing.T) {
	const late = 41 * time.Millisecond
	tests := map[string]struct {
		id  procinfo.Identity
		err error
	}{
		// Catches an identity sample under the shared default budget, which takes a proof of absence 41 ms after its
		// start as evidence and retires the record.
		"error: a proof of absence after the configured identity interval retires nothing": {err: os.ErrNotExist},
		// Same for another lifetime on the recorded number.
		"error: another lifetime reported after the configured identity interval retires nothing": {id: statusBudgetTLive(statusBudgetTTokenB)},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientLong)
			peer := statusBudgetTClosingPeer(t)
			synctest.Test(t, func(t *testing.T) {
				w := statusBudgetTNewWorld(t, new("40"), peer.port, statusBudgetTAnswer{delay: statusBudgetTClassified, listener: statusBudgetTAbsent})
				before := w.seedRecord(t)
				w.sampler.delay, w.sampler.id, w.sampler.err = late, tt.id, tt.err
				entry := time.Now()
				r := statusBudgetTSample(statusBudgetTCaller(t, name, entry, 0), w.in)
				switch {
				case r.panicked != nil:
					t.Fatalf("the sample panicked: %v", r.panicked)
				case r.err != nil:
					t.Fatalf("the sample returned %v with its caller live at +%v; want a snapshot", r.err, time.Since(entry))
				}
				if diff := gocmp.Diff(statusBudgetTStarting, statusBudgetTViewOf(r.snapshot.Shim)); diff != "" {
					t.Errorf("the sampled shim reading (-want +got):\n%s", diff)
				}
				samples, _ := w.sampler.recorded()
				if len(samples) != 1 {
					t.Fatalf("the recorded supervisor was sampled %d times; want once", len(samples))
				}
				want := statusBudgetTSampledTimes{PID: statusBudgetTPID, Entry: statusBudgetTClassified, Answer: statusBudgetTClassified + late, Deadline: statusBudgetTClassified + 40*time.Millisecond, FromCaller: true}
				if diff := gocmp.Diff(want, statusBudgetTTimesOf(samples[0], entry)); diff != "" {
					t.Errorf("the identity sample, times from the status sample's entry (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(before, w.recordFiles(t)); diff != "" {
					t.Errorf("the record files changed (-before +after):\n%s", diff)
				}
				if got := w.f.errs.String(); got != "" {
					t.Errorf("the sample warned %q; a late answer retires nothing", got)
				}
			})
			statusBudgetTCheckPeer(t, peer, 1)
		})
	}
}

// TestStatusProbeBudgetRecordIdentityEarlierCaller decides on the fake clock a proof of absence that arrives after
// the caller's earlier deadline, which bounded the identity sample: the reader built by the status inputs does not
// accept it and still shows the record's supervisor as starting, and the status sample, whose caller has then ended,
// gives no snapshot at all. Neither run touches the record or warns. The two runs use two fresh worlds on the same
// schedule: the classification answers at +30 ms, the caller's deadline is +50 ms, and the absence comes at +55 ms.
func TestStatusProbeBudgetRecordIdentityEarlierCaller(t *testing.T) {
	const (
		parent = 50 * time.Millisecond
		late   = 25 * time.Millisecond
	)
	tests := map[string]struct {
		err error
	}{
		// Control: passes on the shared default too. Catches an identity sample whose fresh budget displaces the
		// caller's earlier deadline (+70 ms against +50 ms): the reader would accept the absence at +55 ms and show the
		// supervisor as stopped. The record files are not the witness of that: a reader whose caller has ended retires
		// nothing either way.
		"success: a proof of absence after an earlier caller deadline at identity entry is not accepted and gives no snapshot": {err: os.ErrNotExist},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientLong)
			peer := statusBudgetTClosingPeer(t)
			synctest.Test(t, func(t *testing.T) {
				run := func(through string, call func(ctx context.Context, w *statusBudgetTWorld) (statusBudgetTResult, shimstate.Shim)) {
					w := statusBudgetTNewWorld(t, new("40"), peer.port, statusBudgetTAnswer{delay: statusBudgetTClassified, listener: statusBudgetTAbsent})
					before := w.seedRecord(t)
					w.sampler.delay, w.sampler.err = late, tt.err
					entry := time.Now()
					r, shim := call(statusBudgetTCaller(t, name, entry, parent), w)
					if r.panicked != nil {
						t.Fatalf("%s panicked: %v", through, r.panicked)
					}
					switch through {
					case "the reader":
						if diff := gocmp.Diff(statusBudgetTStarting, statusBudgetTViewOf(shim)); diff != "" {
							t.Errorf("the reader's reading after the late absence (-want +got):\n%s", diff)
						}
					default:
						if !errors.Is(r.err, context.DeadlineExceeded) {
							t.Errorf("the status sample returned %v; want context.DeadlineExceeded", r.err)
						}
						if diff := statusBudgetTZeroDiff(r.snapshot); diff != "" {
							t.Errorf("the status sample returned a snapshot beside its error (-zero +got):\n%s", diff)
						}
					}
					samples, _ := w.sampler.recorded()
					if len(samples) != 1 {
						t.Fatalf("%s sampled the recorded supervisor %d times; want once", through, len(samples))
					}
					want := statusBudgetTSampledTimes{PID: statusBudgetTPID, Entry: statusBudgetTClassified, Answer: statusBudgetTClassified + late, Deadline: parent, FromCaller: true}
					if diff := gocmp.Diff(want, statusBudgetTTimesOf(samples[0], entry)); diff != "" {
						t.Errorf("%s: the identity sample, times from the entry (-want +got):\n%s", through, diff)
					}
					if diff := gocmp.Diff(before, w.recordFiles(t)); diff != "" {
						t.Errorf("%s changed the record files (-before +after):\n%s", through, diff)
					}
					if got := w.f.errs.String(); got != "" {
						t.Errorf("%s warned %q; a late answer retires nothing", through, got)
					}
				}
				run("the reader", func(ctx context.Context, w *statusBudgetTWorld) (r statusBudgetTResult, shim shimstate.Shim) {
					defer func() { r.panicked = recover() }()
					return r, w.in.shim.Read(ctx)
				})
				run("the status sample", func(ctx context.Context, w *statusBudgetTWorld) (statusBudgetTResult, shimstate.Shim) {
					return statusBudgetTSample(ctx, w.in), shimstate.Shim{}
				})
			})
			statusBudgetTCheckPeer(t, peer, 2)
		})
	}
}

// TestStatusProbeBudgetCancelDuringIdentity decides on the fake clock that cancelling a caller without a deadline
// reaches an identity sample of the recorded supervisor that is already running: the sample's own context reports
// the cancellation before the sample returns and before any fake time has passed, so before the configured budget;
// the absence it then reports retires nothing, and the status sample gives no snapshot. The sample is held until the
// row has looked at its context, then released whatever it saw.
func TestStatusProbeBudgetCancelDuringIdentity(t *testing.T) {
	tests := map[string]struct {
		value string
	}{
		// Control: passes today, where the identity sample's context derives from the caller's. Catches an identity
		// sample whose context is detached from the caller's cancellation, for example built on context.WithoutCancel
		// with the same deadline and value, while the reader's own checks still use the caller's context.
		"success: a caller cancelled while the identity sample runs cancels that sample and gets no snapshot": {value: "40"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientLong)
			peer := statusBudgetTClosingPeer(t)
			synctest.Test(t, func(t *testing.T) {
				w := statusBudgetTNewWorld(t, new(tt.value), peer.port, statusBudgetTAnswer{listener: statusBudgetTAbsent})
				before := w.seedRecord(t)
				w.sampler.err = os.ErrNotExist
				hold := statusBudgetTNewHold(true)
				defer hold.free()
				w.sampler.hold = hold
				entry := time.Now()
				ctx, cancel := context.WithCancel(statusBudgetTCaller(t, name, entry, 0))
				defer cancel()
				done := make(chan statusBudgetTResult, 1)
				go func() { done <- statusBudgetTSample(ctx, w.in) }()
				select {
				case <-hold.entered:
				case r := <-done:
					t.Fatalf("UNDETERMINED: the sample returned (error %v, panic %v) before the recorded supervisor was sampled; the cancellation of a running identity sample was not observed", r.err, r.panicked)
				}
				cancel()
				synctest.Wait()
				var heldErr error
				select {
				case <-hold.ctx.Done():
					heldErr = hold.ctx.Err()
				default:
				}
				waited := time.Since(entry)
				hold.free()
				r := <-done
				if !errors.Is(heldErr, context.Canceled) {
					t.Errorf("the held identity sample saw %v once the caller was cancelled (+%v); want context.Canceled while it is still running", heldErr, waited)
				}
				if r.panicked != nil {
					t.Fatalf("the sample panicked: %v", r.panicked)
				}
				if !errors.Is(r.err, context.Canceled) {
					t.Errorf("the sample returned %v; want context.Canceled", r.err)
				}
				if diff := statusBudgetTZeroDiff(r.snapshot); diff != "" {
					t.Errorf("the sample returned a snapshot beside its error (-zero +got):\n%s", diff)
				}
				if diff := gocmp.Diff(before, w.recordFiles(t)); diff != "" {
					t.Errorf("the record files changed (-before +after):\n%s", diff)
				}
				if got := w.f.errs.String(); got != "" {
					t.Errorf("the sample warned %q; an absence reported after the cancellation retires nothing", got)
				}
			})
			statusBudgetTCheckPeer(t, peer, 1)
		})
	}
}

// TestStatusProbeBudgetIdentityAfterSlowHealth decides on the real clock that a health exchange longer than the probe
// budget does not consume the identity sample's interval. The listing port begins its answer only once the
// classification has asked for its first evidence and 600 ms more have passed, past a configured 250 ms budget, and
// the identity sample still gets 250 ms from its own start. The monotonic clock bounds the sample's deadline from both
// sides: no earlier than the moment the listing began writing its answer plus the budget, since the sample starts
// only after the joined health exchange; and no later than the sample's own entry plus the budget. A budget fixed for
// the whole reading, or at the classification's entry, ends before the answer began; the shared default ends long
// after the sample's entry plus 250 ms. The bracket's width is the time from the answer to the identity sample, so it
// is not an exact measure of 250 ms; the fake-clock rows decide that, and they are the decisive check of a sample that
// reads the process environment. The process environment says 100 ms: a deadline that 100 ms budget fixed at any
// moment after the answer began lies inside the bracket once that moment is 150 ms or more after it. The gap from the
// moment the answer began to the identity sample's entry bounds that moment from above, so the bracket is applied
// only when the gap is shorter than 250 ms less 100 ms. The moment the answer began is not the moment the client
// received it. A row whose health answer, ordering, identity sample or short gap was not observed is not decided.
func TestStatusProbeBudgetIdentityAfterSlowHealth(t *testing.T) {
	tests := map[string]struct {
		value       string
		budget      time.Duration
		healthAfter time.Duration
	}{
		// Catches a status sample that leaves the identity sample on the shared default budget, one that bounds the
		// whole reading or sample by the budget, one that reuses the classification's deadline, and one that reads
		// the process environment.
		"error: a health answer slower than the configured budget leaves the identity sample its whole interval": {value: "250", budget: 250 * time.Millisecond, healthAfter: 600 * time.Millisecond},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientLong)
			classified := statusBudgetTNewHold(false)
			listing := statusBudgetTServe(t, "/healthz", `{"ok":true,"version":"1.2.3"}`, classified.entered, tt.healthAfter)
			f := statusBudgetTScriptedFixture(t, new(tt.value), listing.port)
			w := statusBudgetTWorldOf(t, f, statusBudgetTAnswer{listener: statusBudgetTAbsent})
			w.port.hold = classified
			w.seedRecord(t)
			w.sampler.id = statusBudgetTLive(statusBudgetTTokenA)
			launched := time.Now()
			r := statusBudgetTSample(statusBudgetTCaller(t, name, launched, 0), w.in)
			switch {
			case r.panicked != nil:
				t.Fatalf("the sample panicked: %v", r.panicked)
			case r.err != nil:
				t.Fatalf("the sample returned %v with its caller live; want a snapshot", r.err)
			}
			started := listing.answerStarted()
			queries, _ := w.port.recorded()
			samples, _ := w.sampler.recorded()
			switch {
			case started.IsZero() || r.snapshot.Shim.Health == nil:
				t.Fatalf("UNDETERMINED: the listing's health answer was not observed in the snapshot (answer begun: %v; snapshot health present: %v); the identity interval was not decided", !started.IsZero(), r.snapshot.Shim.Health != nil)
			case len(queries) == 0:
				t.Fatalf("UNDETERMINED: the classification asked for no evidence; the ordering of the health answer after its interval was not established")
			case !started.After(queries[0].at.Add(tt.budget)):
				t.Fatalf("UNDETERMINED: the health answer began %v after launch, not after the classification's first evidence call (%v after launch) plus the %v budget; the ordering was not established", started.Sub(launched), queries[0].at.Sub(launched), tt.budget)
			case len(samples) != 1:
				t.Fatalf("UNDETERMINED: the recorded supervisor was sampled %d times, want once (reading %+v); the identity interval was not decided", len(samples), statusBudgetTViewOf(r.snapshot.Shim))
			}
			s := samples[0]
			// A 100 ms budget anchored at or before the identity sample's entry yields a deadline before the bracket's
			// lower end only while that entry is less than 250 ms less 100 ms after the answer began.
			ambient, err := strconv.Atoi(statusBudgetTAmbientLong)
			if err != nil {
				t.Fatalf("the process environment's value %q is not a number of milliseconds: %v", statusBudgetTAmbientLong, err)
			}
			gap, limit := s.entry.Sub(started), tt.budget-time.Duration(ambient)*time.Millisecond
			if gap < 0 || gap >= limit {
				t.Fatalf("UNDETERMINED: the identity sample started %v after the listing began its answer; the bracket tells a budget read from the process environment apart only when that gap is in [0, %v)", gap, limit)
			}
			earliest, latest := started.Add(tt.budget), s.entry.Add(tt.budget)
			switch {
			case !s.fromCaller:
				t.Errorf("the identity sample ran under a context that does not derive from the caller's")
			case !s.hasDeadline:
				t.Errorf("the identity sample started %v after launch ran without a deadline; want its start plus %v", s.entry.Sub(launched), tt.budget)
			case s.deadline.Before(earliest):
				t.Errorf("the identity sample's deadline is %v after launch, before the listing began its answer (%v after launch) plus the %v budget: the slow health consumed the identity interval", s.deadline.Sub(launched), started.Sub(launched), tt.budget)
			case s.deadline.After(latest):
				t.Errorf("the identity sample's deadline is %v after launch, after its own start (%v after launch) plus the %v budget: the identity sample did not get the configured budget", s.deadline.Sub(launched), s.entry.Sub(launched), tt.budget)
			}
		})
	}
}
