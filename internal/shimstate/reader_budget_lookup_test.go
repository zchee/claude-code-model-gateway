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

package shimstate_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"testing/synctest"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

// budgetRowsTClassifier is the classification's evidence of the frozen rows, nobody holding the public port, which
// also keeps the context its first evidence call received. Resolve runs under a context of its own when the caller's
// has no deadline and cancels it when it returns, so that context ending Canceled while the caller's has not ended
// is the classification's actual return.
type budgetRowsTClassifier struct {
	*probeBudgetTPort
	mu  sync.Mutex
	ctx context.Context
}

func (c *budgetRowsTClassifier) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	c.mu.Lock()
	if c.ctx == nil {
		c.ctx = ctx
	}
	c.mu.Unlock()
	return c.probeBudgetTPort.ListenerEvidence(ctx, port)
}

// returned reports whether the classification has returned while caller is still live: its evidence context has
// ended Canceled, and the caller's has not ended.
func (c *budgetRowsTClassifier) returned(caller context.Context) bool {
	c.mu.Lock()
	ctx := c.ctx
	c.mu.Unlock()
	if ctx == nil || caller.Err() != nil {
		return false
	}
	select {
	case <-ctx.Done():
		return errors.Is(ctx.Err(), context.Canceled)
	default:
		return false
	}
}

// budgetRowsTLookup is the probe's configuration, holding only the probe budget variable. Each consultation of the
// variable is counted. With cancel set, the first consultation that comes once the classification has returned while
// the caller is live, which is the reading's lookup for the identity sample of the record, cancels the caller as it
// returns.
type budgetRowsTLookup struct {
	classifier *budgetRowsTClassifier
	caller     context.Context
	cancel     context.CancelFunc
	mu         sync.Mutex
	calls      int
	// fired is the ordinal of the consultation that cancelled the caller, or zero.
	fired int
}

func (l *budgetRowsTLookup) lookup(key string) (string, bool) {
	if key != probeBudgetTVariable {
		return "", false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls++
	if l.cancel != nil && l.fired == 0 && l.classifier != nil && l.classifier.returned(l.caller) {
		l.fired = l.calls
		l.cancel()
	}
	return "40", true
}

func (l *budgetRowsTLookup) state() (calls, fired int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls, l.fired
}

// TestBudgetRowsReaderLookupCancelsTheCaller decides that a reading which observes its caller's end once the
// configured budget for the record's identity sample has been looked up takes no sample: the classification finds
// nobody on the public port and returns while the caller is live, the record is read, and the first consultation of
// the configuration after the classification returned cancels the caller as it returns. The order is asserted, not a
// count of consultations: the cancelling one comes after the classification and before any sample. The reading then
// asks the sampler nothing, leaves
// the record and its mirror as they were, bytes and identity, warns nothing and shows the record's supervisor as
// starting. The sampler would report the process gone, so a sample taken and believed would retire the record. The
// control is the same reading with a configuration that cancels nothing: it reaches the identity sample once.
func TestBudgetRowsReaderLookupCancelsTheCaller(t *testing.T) {
	tests := map[string]struct {
		// cancels makes the lookup for the identity sample cancel the caller.
		cancels bool
		// samples is how many identity samples the reading takes.
		samples int
	}{
		// Catches a sample taken under a caller that ended at the lookup of its budget: one whose caller is checked
		// before the lookup or not at all, so that the sampler is asked under an ended context.
		"error: a caller cancelled at the lookup of the sample's budget gets no identity sample": {cancels: true},
		// Control: with a caller that stays live, the same reading reaches the identity sample once.
		"success: a live caller's reading reaches the identity sample once": {samples: 1},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				probeBudgetTRefuseHealth(t)
				ctx, cancel := context.WithCancel(context.WithValue(t.Context(), probeBudgetTCallerKey{}, name))
				defer cancel()
				config := &budgetRowsTLookup{caller: ctx}
				probe := procinfo.New(config.lookup)
				w := probeBudgetTNewWorld(t, &probe)
				config.classifier = &budgetRowsTClassifier{probeBudgetTPort: w.port}
				if tt.cancels {
					config.cancel = cancel
				}
				w.reader.Authority.Processes = config.classifier
				w.sampler.err = os.ErrNotExist
				before := w.files(t)
				got, ok := shimTRun(t, "Reader.Read", func() shimstate.Shim { return w.reader.Read(ctx) })
				if !ok {
					return
				}
				calls, fired := config.state()
				samples := w.sampler.recorded()
				t.Logf("the reading consulted the configuration %d times (cancelled at %d), took %d samples and returned %+v", calls, fired, len(samples), got)
				if !tt.cancels {
					if len(samples) != tt.samples {
						t.Errorf("the recorded supervisor was sampled %d times; want %d", len(samples), tt.samples)
					}
					return
				}
				switch {
				case fired == 0:
					t.Fatalf("the configuration was consulted %d times, never once the classification had returned under a live caller, and the recorded supervisor was sampled %d times: the sample's budget was not looked up after the classification", calls, len(samples))
				case got.Owner.Class != ownership.Unowned:
					t.Errorf("the reading classified the port's holder %v after the classification of an absent listener had returned; want unowned", got.Owner.Class)
				}
				if len(samples) != 0 {
					t.Errorf("the recorded supervisor was sampled %d times after its caller ended at consultation %d, which came after the classification returned; want no sample after it", len(samples), fired)
				}
				if diff := gocmp.Diff(probeBudgetTStarting, probeBudgetTView{got.State, got.PID, got.Since}); diff != "" {
					t.Errorf("reading (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(before, w.files(t)); diff != "" {
					t.Errorf("the record files changed (-before +after):\n%s", diff)
				}
				if w.warn.Len() != 0 {
					t.Errorf("the reading warned %q; a reading whose caller ended retires nothing", w.warn.String())
				}
			})
		})
	}
}
