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

package migrate_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// rgpJournaled is the generation the journal of these rows records, and rgpOther is another valid generation.
const (
	rgpJournaled = "3b8f6c1e-2d4a-4e7b-9c05-6a1f2e3d4c5b"
	rgpOther     = "5c2e9a7d-1f3b-4d68-b0a4-7e9d1c2f3a6b"
)

// rgpRecordPath is the bound supervisor record a failed read names; it exists nowhere, the rows only carry it.
const rgpRecordPath = "/nonexistent/recgap-state/guardian.pid.json"

// rgpRecord is an authenticated supervisor record of generation gen.
func rgpRecord(gen string) procinfo.Record {
	return procinfo.Record{
		PID:        5151,
		Command:    "/nonexistent/recgap-state/bin/model-gateway serve-shim",
		StartedAt:  "2026-12-06T00:00:00Z",
		Role:       "supervisor",
		StateRoot:  "/nonexistent/recgap-state",
		Generation: gen,
		Port:       18764,
		Version:    "0.57.0",
		StartToken: procinfo.StartToken("tok-" + gen),
	}
}

// TestReadObservationKeepsFailureEvidence pins the consumer side of the observation contract: how ReadObservation
// classifies one Observe result (state tag, record, error) that carries a failure, a caller's end, or evidence that
// names a holder. A non-nil error always wins over the state tag and over a healthy verdict and is kept as the very
// cause value, the typed tags keep their own reason (and an unreadable record its actual path), an untagged deadline
// stays a failed probe rather than the caller's, the holder evidence of an error-free observation keeps its own
// source, and an error-free unknown, unrecognised or recordless pending input is an error that keeps the expected
// generation, its reason and cause left open.
//
// These rows prove nothing about the producer: that an absent tag reflects real vacancy and dead records, that a
// caller-* tag was set from the caller's own context rather than the exchange's, or where the generation of a healthy
// answer came from. Those belong to the producer's own rows.
func TestReadObservationKeepsFailureEvidence(t *testing.T) {
	errUnreadable := fmt.Errorf("read the bound supervisor record: %w", &fs.PathError{Op: "open", Path: rgpRecordPath, Err: fs.ErrPermission})
	errOwnerTimeout := fmt.Errorf("resolve the gateway owner: %w", context.DeadlineExceeded)
	errReset := errors.New("inspect the gateway listener: connection reset by peer")
	errCancelled := fmt.Errorf("readiness exchange: %w", context.Canceled)
	errCallerDeadline := fmt.Errorf("readiness exchange: %w", context.DeadlineExceeded)
	errDialDeadline := fmt.Errorf("dial the readiness endpoint: %w", context.DeadlineExceeded)

	tests := map[string]struct {
		expected string
		state    string
		rec      procinfo.Record
		err      error
		// want is the whole Observation with Cause left nil; the cause must be err itself. With open, only its
		// Category and Expected are prescribed.
		want migrate.Observation
		open bool
	}{
		"error: an unreadable bound record keeps its cause and the path that failed": {
			expected: rgpJournaled,
			state:    "record-unreadable",
			err:      errUnreadable,
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled, Reason: migrate.RefusalRecordUnreadable, Path: rgpRecordPath},
		},
		"error: an ownership probe timeout stays a probe timeout although its tag carries another owner's record": {
			expected: rgpJournaled,
			state:    "probe-timeout",
			rec:      rgpRecord(rgpOther),
			err:      errOwnerTimeout,
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled, Reason: migrate.RefusalProbeTimeout},
		},
		"error: a failed probe whose state says another generation serves is not another owner": {
			expected: rgpJournaled,
			state:    "serving",
			rec:      rgpRecord(rgpOther),
			err:      errReset,
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled, Reason: migrate.RefusalProbeFailed},
		},
		"error: a failed probe whose state says the journaled generation serves is not a match": {
			expected: rgpJournaled,
			state:    "serving",
			rec:      rgpRecord(rgpJournaled),
			err:      errReset,
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled, Reason: migrate.RefusalProbeFailed},
		},
		"error: a caller cancellation after a healthy answer wins over the match and keeps its cause": {
			expected: rgpJournaled,
			state:    "serving",
			rec:      rgpRecord(rgpJournaled),
			err:      errCancelled,
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled, Reason: migrate.RefusalCallerCancelled},
		},
		"error: the caller's deadline during a pending exchange wins over pending and keeps its cause": {
			expected: rgpJournaled,
			state:    "caller-deadline",
			rec:      rgpRecord(rgpJournaled),
			err:      errCallerDeadline,
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled, Reason: migrate.RefusalCallerDeadline},
		},
		"error: an untagged deadline under a pending state is a failed probe, not the caller's deadline": {
			expected: rgpJournaled,
			state:    "pending",
			rec:      rgpRecord(rgpJournaled),
			err:      errDialDeadline,
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled, Reason: migrate.RefusalProbeFailed},
		},
		"success: a stale record of another generation over a vacant port is empty": {
			expected: rgpJournaled,
			state:    "absent",
			rec:      rgpRecord(rgpOther),
			want:     migrate.Observation{Category: migrate.ObservationEmpty, Expected: rgpJournaled},
		},
		"error: a healthy answer of another generation keeps the health evidence and that generation": {
			expected: rgpJournaled,
			state:    "other-health",
			rec:      rgpRecord(rgpOther),
			want:     migrate.Observation{Category: migrate.ObservationOther, Expected: rgpJournaled, Observed: rgpOther, Reason: migrate.RefusalOtherHealth},
		},
		"error: a record of another generation keeps the record evidence and that generation": {
			expected: rgpJournaled,
			state:    "other-record",
			rec:      rgpRecord(rgpOther),
			want:     migrate.Observation{Category: migrate.ObservationOther, Expected: rgpJournaled, Observed: rgpOther, Reason: migrate.RefusalOtherRecord},
		},
		"error: this install's legacy node gateway is its own holder, not a foreign process": {
			expected: rgpJournaled,
			state:    "foreign-legacy-node",
			want:     migrate.Observation{Category: migrate.ObservationForeign, Expected: rgpJournaled, Reason: migrate.RefusalLegacyNodeHolder},
		},
		"error: a foreign process is a foreign holder, not this install's legacy node gateway": {
			expected: rgpJournaled,
			state:    "foreign",
			want:     migrate.Observation{Category: migrate.ObservationForeign, Expected: rgpJournaled, Reason: migrate.RefusalForeignHolder},
		},
		"success: an authenticated pending record of the journaled generation is pending with no reason": {
			expected: rgpJournaled,
			state:    "pending",
			rec:      rgpRecord(rgpJournaled),
			want:     migrate.Observation{Category: migrate.ObservationPending, Expected: rgpJournaled},
		},
		"error: an error-free unknown state is an error that keeps the expected generation": {
			expected: rgpJournaled,
			state:    "unknown",
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled},
			open:     true,
		},
		"error: an unrecognised state tag is an error that keeps the expected generation": {
			expected: rgpJournaled,
			state:    "half-open",
			rec:      rgpRecord(rgpJournaled),
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled},
			open:     true,
		},
		"error: a pending state without a record is an error that keeps the expected generation": {
			expected: rgpJournaled,
			state:    "pending",
			want:     migrate.Observation{Category: migrate.ObservationError, Expected: rgpJournaled},
			open:     true,
		},
		"success: an authenticated serving record of the journaled generation is a match with no reason": {
			expected: rgpJournaled,
			state:    "serving",
			rec:      rgpRecord(rgpJournaled),
			want:     migrate.Observation{Category: migrate.ObservationMatch, Expected: rgpJournaled},
		},
		"error: an authenticated pending record of another generation is another owner's record": {
			expected: rgpJournaled,
			state:    "pending",
			rec:      rgpRecord(rgpOther),
			want:     migrate.Observation{Category: migrate.ObservationOther, Expected: rgpJournaled, Observed: rgpOther, Reason: migrate.RefusalOtherRecord},
		},
		"error: without a journaled generation a serving owner is another owner, never a match": {
			state: "serving",
			rec:   rgpRecord(rgpJournaled),
			want:  migrate.Observation{Category: migrate.ObservationOther, Observed: rgpJournaled, Reason: migrate.RefusalOtherRecord},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := migrate.ReadObservation(tt.expected, tt.state, tt.rec, tt.err)
			t.Logf("ReadObservation(%q, %q, generation %q, %v) = %+v", tt.expected, tt.state, tt.rec.Generation, tt.err, got)
			if tt.open {
				got := migrate.Observation{Category: got.Category, Expected: got.Expected}
				if diff := gocmp.Diff(tt.want, got); diff != "" {
					t.Errorf("observation mismatch, Category and Expected only (-want +got):\n%s", diff)
				}
				return
			}
			fields := got
			fields.Cause = nil
			if diff := gocmp.Diff(tt.want, fields); diff != "" {
				t.Errorf("observation mismatch, Cause aside (-want +got):\n%s", diff)
			}
			switch {
			case tt.err == nil && got.Cause != nil:
				t.Errorf("observation cause = %v, want none", got.Cause)
			case tt.err != nil && got.Cause != tt.err: //nolint:errorlint // The cause must be the producer's own error value, not a wrapper of it.
				t.Errorf("observation cause = %#v, want the producer's error value %#v itself", got.Cause, tt.err)
			}
		})
	}
}
