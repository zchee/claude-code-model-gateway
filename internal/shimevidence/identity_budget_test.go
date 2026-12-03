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

// The supervisor record these rows seed, and the record store the collector reads it through, are implemented on
// Linux and macOS only.

//go:build linux || darwin

package shimevidence

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// budgetVariable is the documented variable that configures the ownership probe budget (docs/env.md).
	budgetVariable = "CODEX_GATEWAY_PROBE_TIMEOUT_MS"
	// budgetAmbient is the test process's own value of budgetVariable. The probe these rows build reads only the
	// lookup it was given, so an identity read whose budget comes from the process environment shows 100 ms.
	budgetAmbient = 100 * time.Millisecond
	// budgetDefault is the documented budget of an unconfigured probe on Linux and macOS.
	budgetDefault = 2 * time.Second
	// budgetPID is the recorded supervisor's process number; nothing is ever asked of a real process.
	budgetPID = 4242
	// budgetPublicPort and budgetHealthPort are only handed to the scripted evidence; nothing is dialed.
	budgetPublicPort = uint16(18764)
	budgetHealthPort = uint16(19001)
	// budgetClassified is when, after its first evidence call, the scripted classification answers that nobody holds
	// the public port.
	budgetClassified = 30 * time.Millisecond
	// budgetHealthAfter is how long after the classification's first evidence call the health callback returns.
	budgetHealthAfter = 600 * time.Millisecond
	// budgetLate is a caller deadline, on the fake clock, later than every deadline an identity read can be given
	// here (the platform default's +2600 ms is the latest). It changes no correct deadline; it bounds the row, so that
	// a collector that never reaches the scripted classification, or a record-lock wait that never ends, ends with
	// the caller's context and the row reports what it saw instead of blocking until the package times out.
	budgetLate = 5 * time.Second
	// budgetSeedBound bounds, on the real clock, the record-lock wait of the seed's publication.
	budgetSeedBound = 10 * time.Second
	// budgetToken is the start token of the recorded supervisor, which its live identity shows too.
	budgetToken = procinfo.StartToken("7d0c5a3e-2f41-4b8e-9c1d-5e6f7a8b9c0d/424242")
)

// budgetCallerKey marks the caller's context, so that an evidence call can tell whether its context derives from it.
type budgetCallerKey struct{}

// budgetHealth is the health document the callback returns.
type budgetHealth struct{ OK bool }

// budgetObserved is one call into the scripted evidence: what it was asked about, when it came, when the
// classification's first evidence call released it (health callback only) and when it returned, its context's
// deadline, whether that context derives from the caller's, and whether the health callback had returned when it came.
type budgetObserved struct {
	subject                int
	at, released, returned time.Time
	deadline               time.Time
	hasDeadline            bool
	fromCaller             bool
	afterHealth            bool
}

// budgetCall is a budgetObserved as these rows decide it, its times as offsets from the collector's entry. Deadline is
// zero when the context had none.
type budgetCall struct {
	Subject                int
	At, Returned, Deadline time.Duration
	HasDeadline            bool
	FromCaller             bool
	AfterHealth            bool
}

// budgetFetch is one call of the health callback as these rows decide it: its port, when it returned (an offset from
// the collector's entry), how long it waited after the classification's first evidence call released it, and whether
// its context derives from the caller's. When it was called and what deadline its context carries are left open.
type budgetFetch struct {
	Subject    int
	Returned   time.Duration
	Waited     time.Duration
	FromCaller bool
}

// budgetTrace is every call the collector made into the scripted evidence.
type budgetTrace struct {
	Queries    []budgetCall  // The classification's listener queries.
	Fetches    []budgetFetch // The health callback's calls.
	Samples    []budgetCall  // The identity reads of the recorded supervisor.
	Unexpected []string      // Evidence calls the script does not provide for.
}

// budgetWorld is the scripted evidence of one row. Every listener query answers, budgetClassified after it came on
// the fake clock, that nobody holds the port, and the first one closes probed. The health callback waits for probed,
// then budgetHealthAfter, and returns a healthy document. Every identity read answers at once with the recorded
// supervisor's own lifetime, so that the collector keeps the record. probed is made inside the row's bubble, so that a
// callback waiting on it is durably blocked and the fake clock can advance.
type budgetWorld struct {
	probed     chan struct{}
	probedOnce sync.Once

	mu             sync.Mutex
	queries        []budgetObserved
	fetches        []budgetObserved
	samples        []budgetObserved
	healthReturned bool
	unexpected     []string
}

func newBudgetWorld() *budgetWorld { return &budgetWorld{probed: make(chan struct{})} }

// observe records one call under ctx about subject and returns its index in the list it was added to.
func (w *budgetWorld) observe(ctx context.Context, list *[]budgetObserved, subject int) int {
	deadline, ok := ctx.Deadline()
	w.mu.Lock()
	defer w.mu.Unlock()
	*list = append(*list, budgetObserved{subject: subject, at: time.Now(), deadline: deadline, hasDeadline: ok, fromCaller: ctx.Value(budgetCallerKey{}) != nil, afterHealth: w.healthReturned})
	return len(*list) - 1
}

// release stamps the moment the classification's first evidence call released health call i.
func (w *budgetWorld) release(i int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.fetches[i].released = time.Now()
}

// returned stamps the return of call i of list; health reports that the call is the health callback returning a
// document, which every later call then observes.
func (w *budgetWorld) returned(list *[]budgetObserved, i int, health bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	(*list)[i].returned = time.Now()
	w.healthReturned = w.healthReturned || health
}

func (w *budgetWorld) note(call string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.unexpected = append(w.unexpected, call)
}

// trace returns every call so far, its times as offsets from entry.
func (w *budgetWorld) trace(entry time.Time) budgetTrace {
	w.mu.Lock()
	defer w.mu.Unlock()
	view := func(list []budgetObserved) []budgetCall {
		var calls []budgetCall
		for _, o := range list {
			c := budgetCall{Subject: o.subject, At: o.at.Sub(entry), HasDeadline: o.hasDeadline, FromCaller: o.fromCaller, AfterHealth: o.afterHealth}
			if !o.returned.IsZero() {
				c.Returned = o.returned.Sub(entry)
			}
			if o.hasDeadline {
				c.Deadline = o.deadline.Sub(entry)
			}
			calls = append(calls, c)
		}
		return calls
	}
	var fetches []budgetFetch
	for _, o := range w.fetches {
		f := budgetFetch{Subject: o.subject, FromCaller: o.fromCaller}
		if !o.returned.IsZero() {
			f.Returned = o.returned.Sub(entry)
		}
		if !o.released.IsZero() && !o.returned.IsZero() {
			f.Waited = o.returned.Sub(o.released)
		}
		fetches = append(fetches, f)
	}
	return budgetTrace{Queries: view(w.queries), Fetches: fetches, Samples: view(w.samples), Unexpected: slices.Clone(w.unexpected)}
}

// fetchHealth is the collector's health callback.
func (w *budgetWorld) fetchHealth(ctx context.Context, port uint16) *budgetHealth {
	i := w.observe(ctx, &w.fetches, int(port))
	select {
	case <-w.probed:
	case <-ctx.Done():
		w.returned(&w.fetches, i, false)
		return nil
	}
	w.release(i)
	timer := time.NewTimer(budgetHealthAfter)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		w.returned(&w.fetches, i, false)
		return nil
	}
	w.returned(&w.fetches, i, true)
	return &budgetHealth{OK: true}
}

// budgetClassifier is the authority's evidence, which classifies the public port.
type budgetClassifier struct{ w *budgetWorld }

func (c budgetClassifier) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	i := c.w.observe(ctx, &c.w.queries, int(port))
	c.w.probedOnce.Do(func() { close(c.w.probed) })
	time.Sleep(budgetClassified)
	c.w.returned(&c.w.queries, i, false)
	return procinfo.Listener{State: procinfo.ListenerAbsent}, nil
}

func (c budgetClassifier) Identity(_ context.Context, pid int) (procinfo.Identity, error) {
	c.w.note(fmt.Sprintf("classification identity %d", pid))
	return procinfo.Identity{}, fmt.Errorf("%w: no identity is scripted for the classification", procinfo.ErrUnknown)
}

func (c budgetClassifier) Table(context.Context) (map[int]procinfo.Identity, error) {
	c.w.note("classification table")
	return nil, fmt.Errorf("%w: no table is scripted for the classification", procinfo.ErrUnknown)
}

func (c budgetClassifier) Alive(_ context.Context, pid int) (bool, error) {
	c.w.note(fmt.Sprintf("classification alive %d", pid))
	return false, fmt.Errorf("%w: no existence check is scripted for the classification", procinfo.ErrUnknown)
}

// budgetIdentities is the reader's evidence, which samples the recorded supervisor.
type budgetIdentities struct{ w *budgetWorld }

func (s budgetIdentities) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	i := s.w.observe(ctx, &s.w.samples, pid)
	s.w.returned(&s.w.samples, i, false)
	return procinfo.Identity{
		PID:        pid,
		ParentPID:  1,
		Argv:       []string{"/opt/model-gateway/bin/model-gateway", "serve-shim"},
		Birth:      time.Date(2026, time.December, 2, 0, 0, 0, 0, time.UTC),
		StartToken: budgetToken,
	}, nil
}

func (s budgetIdentities) Table(context.Context) (map[int]procinfo.Identity, error) {
	s.w.note("sample table")
	return nil, fmt.Errorf("%w: the collector reads no table", procinfo.ErrUnknown)
}

func (s budgetIdentities) Alive(_ context.Context, pid int) (bool, error) {
	s.w.note(fmt.Sprintf("sample alive %d", pid))
	return false, fmt.Errorf("%w: the collector checks no existence", procinfo.ErrUnknown)
}

func (s budgetIdentities) ListenerEvidence(_ context.Context, port uint16) (procinfo.Listener, error) {
	s.w.note(fmt.Sprintf("sample listener %d", port))
	return procinfo.Listener{State: procinfo.ListenerUnknown}, fmt.Errorf("%w: the collector's sample queries no listener", procinfo.ErrUnknown)
}

// budgetReading is what these rows decide of the collector's result.
type budgetReading struct {
	Class             ownership.Class
	Health            *budgetHealth
	RecordedPID       int
	RecordedStartedAt string
	ExpectedPID       int
	ExpectedToken     procinfo.StartToken
}

// budgetMisplaced names the wrong budget an identity read's deadline, as an offset from the collector's entry, came
// from, or returns the empty string.
func budgetMisplaced(deadline, healthAt, budget time.Duration) string {
	switch deadline {
	case budget:
		return "the configured budget from the whole read's entry, or the classification's own deadline"
	case healthAt + budgetAmbient:
		return "the process environment's budget"
	case healthAt + budgetDefault:
		return "the platform default budget"
	}
	return ""
}

// TestCollectIdentityBudgetAfterSlowHealth decides on the fake clock, with the real collector and a seeded supervisor
// record, that a health exchange slower than the probe budget does not consume the identity read's interval. The
// classification starts at entry under the configured budget and answers that nobody holds the public port 30 ms
// later, inside that budget. The health callback waits for the classification's first evidence call and returns 600 ms
// after it, past the 250 ms budget. Exactly one identity read of the recorded supervisor follows, when the health
// callback has returned, under a context derived from the caller's whose deadline is that read's entry plus the
// configured budget: +850 ms. The whole read's entry plus the budget and the classification's deadline are both
// +250 ms, already past at +600 ms; the process environment's 100 ms gives +700 ms; the platform default gives
// +2600 ms. An earlier live caller deadline bounds the read instead. Every row has a caller deadline on the fake clock,
// so that a run that never reaches the scripted evidence ends and reports what it saw; the record is seeded before
// the bubble under a real-clock bound on its lock wait.
func TestCollectIdentityBudgetAfterSlowHealth(t *testing.T) {
	const configured = 250 * time.Millisecond
	tests := map[string]struct {
		// parent is the caller's own deadline from entry.
		parent time.Duration
		// deadline is the identity read's deadline from entry.
		deadline time.Duration
	}{
		// Catches an identity deadline fixed at the whole read's entry or reused from the classification (no read is
		// made, since that deadline has passed), a budget taken from the process environment, an identity read made
		// before the health callback returned, and a second identity read. The caller's deadline is later than every
		// candidate, so it bounds the row and no correct identity read.
		"error: a health answer slower than the configured budget leaves the identity read its whole interval from its own start": {parent: budgetLate, deadline: budgetHealthAfter + configured},
		// Catches an identity context detached from the caller's, which a fresh budget then bounds at +850 ms instead
		// of the caller's +750 ms. The caller's deadline is neither the read's entry plus the process environment's
		// 100 ms nor plus the configured 250 ms.
		"success: an earlier live caller deadline bounds the identity read after a slow health answer": {parent: 750 * time.Millisecond, deadline: 750 * time.Millisecond},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if why := budgetMisplaced(tt.deadline, budgetHealthAfter, configured); why != "" {
				t.Fatalf("fixture error: the row's expected deadline +%v is also what %s gives, so the row cannot tell them apart", tt.deadline, why)
			}
			if tt.parent != tt.deadline && tt.parent <= budgetHealthAfter+budgetDefault {
				t.Fatalf("fixture error: the caller's deadline +%v neither is the expected deadline nor lies beyond every candidate (+%v)", tt.parent, budgetHealthAfter+budgetDefault)
			}
			t.Setenv(budgetVariable, fmt.Sprint(budgetAmbient.Milliseconds()))
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatalf("resolve the row's temporary directory: %v", err)
			}
			store := ownership.Store{Root: root}
			rec := procinfo.Record{
				Role:       "supervisor",
				PID:        budgetPID,
				StartedAt:  procinfo.LegacyStart(time.Date(2026, time.December, 2, 0, 0, 0, 0, time.UTC)),
				Command:    "/opt/model-gateway/bin/model-gateway serve-shim",
				StateRoot:  root,
				Generation: "generation-1",
				Port:       budgetPublicPort,
				StartToken: budgetToken,
				Version:    "1.2.3",
				Image:      procinfo.Image{Path: "/opt/model-gateway/bin/model-gateway", Inode: 1001},
			}
			seedCtx, cancelSeed := context.WithTimeout(t.Context(), budgetSeedBound)
			published, err := store.PublishContext(seedCtx, recordName, rec)
			cancelSeed()
			if err != nil || !published {
				t.Fatalf("seed the record in %s within %v: published %v, error %v", root, budgetSeedBound, published, err)
			}
			lookup := func(name string) (string, bool) {
				if name == budgetVariable {
					return fmt.Sprint(configured.Milliseconds()), true
				}
				return "", false
			}
			synctest.Test(t, func(t *testing.T) {
				w := newBudgetWorld()
				entry := time.Now()
				ctx, cancel := context.WithDeadline(context.WithValue(t.Context(), budgetCallerKey{}, name), entry.Add(tt.parent))
				defer cancel()
				res := Collect(ctx, Reader[budgetHealth]{
					Authority:   ownership.Authority{Records: store, Processes: budgetClassifier{w}, Probe: new(procinfo.New(lookup))},
					Processes:   budgetIdentities{w},
					PublicPort:  budgetPublicPort,
					HealthPort:  budgetHealthPort,
					FetchHealth: w.fetchHealth,
					HealthOK:    func(h *budgetHealth) bool { return h != nil && h.OK },
				})
				took := time.Since(entry)

				want := budgetTrace{
					Queries: []budgetCall{{Subject: int(budgetPublicPort), At: 0, Returned: budgetClassified, Deadline: min(configured, tt.parent), HasDeadline: true, FromCaller: true}},
					Fetches: []budgetFetch{{Subject: int(budgetHealthPort), Returned: budgetHealthAfter, Waited: budgetHealthAfter, FromCaller: true}},
					Samples: []budgetCall{{Subject: budgetPID, At: budgetHealthAfter, Returned: budgetHealthAfter, Deadline: tt.deadline, HasDeadline: true, FromCaller: true, AfterHealth: true}},
				}
				got := w.trace(entry)
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("the collector's evidence calls, times from its entry (-want +got):\n%s", diff)
				}
				switch {
				case len(got.Samples) == 0:
					t.Errorf("no identity read of the recorded supervisor was observed; classification queries %+v; health calls %+v", got.Queries, got.Fetches)
				case len(got.Samples) == 1 && got.Samples[0].Deadline != tt.deadline:
					if why := budgetMisplaced(got.Samples[0].Deadline, got.Samples[0].At, configured); why != "" {
						t.Errorf("the identity read's deadline +%v is what %s gives", got.Samples[0].Deadline, why)
					}
				}
				if took != budgetHealthAfter {
					t.Errorf("the collector returned at +%v; want +%v, when the health callback returned and the identity read answered at once", took, budgetHealthAfter)
				}
				wantReading := budgetReading{Class: ownership.Unowned, Health: &budgetHealth{OK: true}, RecordedPID: budgetPID, RecordedStartedAt: rec.StartedAt, ExpectedPID: budgetPID, ExpectedToken: budgetToken}
				gotReading := budgetReading{Class: res.Owner.Class, Health: res.Health, RecordedPID: res.RecordedPID, RecordedStartedAt: res.RecordedStartedAt, ExpectedPID: res.Expected.PID, ExpectedToken: res.Expected.StartToken}
				if diff := gocmp.Diff(wantReading, gotReading); diff != "" {
					t.Errorf("the collector's reading (-want +got):\n%s", diff)
				}
			})
		})
	}
}
