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

package migrate

import (
	"context"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// ObservationCategory is one of the six categories into which a migration sorts what it observes of the public
// gateway port and of this home's supervisor record, against the generation its journal expects. The engine's resume
// decision and the migrate command's classifier name a category only through these constants.
type ObservationCategory string

// The observation categories.
const (
	// ObservationEmpty proves that the public port is unbound and that no live candidate or unfinished launch owns
	// the generation; a stale record alone is not live evidence.
	ObservationEmpty ObservationCategory = "empty"
	// ObservationMatch proves that this home owns the public holder, that the authoritative supervisor record carries
	// the journaled generation, and that one bounded readiness answer is HTTP 200 with the boolean ok true and the
	// canonical supervisorGeneration equal to that generation. Without a journaled generation there is no Match.
	ObservationMatch ObservationCategory = "match"
	// ObservationOther is an authenticated owner, or healthy generation evidence, that positively disagrees with the
	// expected generation.
	ObservationOther ObservationCategory = "other"
	// ObservationForeign is an independently identified incompatible holder, a legacy Node gateway included.
	ObservationForeign ObservationCategory = "foreign"
	// ObservationPending is an authenticated process of the journaled generation, its owner record and lifetime proved
	// for the public port around the readiness exchange, that is not ready yet: it answers the supervisor relay's own
	// not-ready response, or the relay's exact lost-reply response (HTTP 503 with its lost body and X-Should-Retry:
	// false), or its readiness connection is refused while it starts, or the exchange's own deadline passes with no
	// answer while the caller's context is still live. It is never a healthy answer whose generation is missing or
	// another one, any other non-200 answer, an answer without a boolean ok, an unknown record or birth, an
	// unauthenticated handoff, or a cancelled or expired caller's context. Without a journaled generation there is no
	// Pending.
	ObservationPending ObservationCategory = "pending"
	// ObservationError is an ambiguous or unidentified holder, an unverifiable answer that looks valid (a healthy
	// answer without the canonical supervisorGeneration among them), unavailable proof, an observation whose caller's
	// context was cancelled or whose caller's deadline passed (with that context error as its cause), or an I/O
	// error.
	ObservationError ObservationCategory = "error"
)

// Observation is one classified observation with the evidence that a refusal reports.
type Observation struct {
	// Category is the observation's category.
	Category ObservationCategory
	// Expected is the generation the journal records, or empty when it records none yet.
	Expected string
	// Observed is the generation that disagrees with Expected in an Other observation, read from the supervisor
	// record or from the readiness answer, whichever disagrees. It is empty when no generation was read.
	Observed string
	// Cause is why an Error observation proves nothing: the operation that failed and its error, such as an
	// unreadable supervisor record, an ownership probe that timed out, or a cancelled context. It is nil for the
	// other categories unless the observer described the holder in it.
	Cause error
	// Reason is the evidence an Error, Foreign or Other observation carries, as its producer tagged it: which
	// holder, which source disagrees, or which operation failed. It is input evidence for a refusal, not the
	// engine's decision, and it is zero for the other categories.
	Reason RefusalReason
	// Path is the file the evidence names, such as the supervisor record that could not be read; empty when the
	// evidence names none.
	Path string
}

// ReadObservation classifies one result of Effects.Observe made for the generation expected, the journaled
// generation or empty when the journal records none; state, rec and err are that call's three results, and the
// returned Observation's Expected is expected. The engine reads every observation through this function and the
// migrate command's classifier is read by it, so that the categories have one source:
//   - a non-nil err is an Error observation whose Cause is err, whatever the state;
//   - "absent" is Empty, with or without a stale record in rec;
//   - "serving" is Match when expected is not empty and rec's generation is expected, and Other, with Observed set
//     to rec's generation, otherwise;
//   - "pending" is Pending when expected is not empty and rec is an authenticated record carrying expected; it is
//     Other, with Observed set to rec's generation, when rec is a record of another generation or expected is empty,
//     and Error when rec is the zero record;
//   - "foreign" is Foreign;
//   - "unknown", and every state not listed here, is Error.
//
// So without a journaled generation an observation is never Match or Pending.
//
// An Observe implementation may add spellings for evidence that these cannot carry, such as an Other observation
// whose readiness answer, not the record, disagrees; ReadObservation is where such a spelling is read. The tagged
// spellings, and the Reason each sets, are:
//   - "foreign" is Foreign with RefusalForeignHolder, and "foreign-legacy-node" is Foreign with
//     RefusalLegacyNodeHolder;
//   - "serving" or "pending" whose rec names another generation, and "other-record", are Other with
//     RefusalOtherRecord; "other-health", whose rec carries the generation the healthy readiness answer named, is
//     Other with RefusalOtherHealth;
//   - "record-unreadable" with a non-nil err is Error with RefusalRecordUnreadable and Path set to the path of the
//     *fs.PathError in err's chain; "probe-timeout" with a non-nil err is Error with RefusalProbeTimeout;
//     "caller-cancelled" and "caller-deadline" with a non-nil err are Error with RefusalCallerCancelled and
//     RefusalCallerDeadline;
//   - every other non-nil err is Error with RefusalProbeFailed, except an err that wraps context.Canceled, which
//     is RefusalCallerCancelled; a state tag never identifies a holder by itself when err is not nil.
//
// Cause is err unchanged for every Error observation that has one, so that errors.Is and errors.As reach the
// producer's error.
func ReadObservation(expected, state string, rec procinfo.Record, err error) Observation {
	return Observation{}
}

// Clock supplies the time and the pauses of a migration's bounded re-observations: the wait for a pending start,
// and, on a rerun that finds a start intent open while the port is empty, the launch path's handoff budget that must
// elapse before the one launch the rerun may make.
type Clock struct {
	// Now returns the current time.
	Now func() time.Time
	// Wait pauses for d or until ctx ends; it returns nil after d, and ctx's error when ctx ended first.
	Wait func(ctx context.Context, d time.Duration) error
}

// WithClock returns a context derived from ctx under which Forward and Rollback take every time reading and every
// pause of their bounded re-observations from c instead of the system clock. Both of c's functions must be set.
func WithClock(ctx context.Context, c Clock) context.Context {
	return ctx
}

// RefusalReason is why a migration refused, selected at the refusing decision. Its value is a stable internal name;
// the one refusal line on stderr is rendered from the Refusal that carries it.
type RefusalReason string

// The refusal reasons. Each one's refusal line is "model-gateway: migration refused: ", the body named here, a
// period and a line feed; <x> is a slot filled from the Refusal's fields.
const (
	// RefusalForeignHolder: a positively identified incompatible holder, including another installation's Node
	// gateway. Body: "the gateway port is held by a foreign process; stop it outside migration".
	RefusalForeignHolder RefusalReason = "foreign-holder"
	// RefusalLegacyNodeHolder: the positively identified legacy Node gateway of this installation. Body: "the gateway
	// port is held by a foreign holder (the legacy Node gateway); stop it outside migration using its own CLI".
	RefusalLegacyNodeHolder RefusalReason = "legacy-node-holder"
	// RefusalOtherRecord: the authenticated supervisor record names another generation than the journaled one. Body:
	// "the supervisor record names another generation: expected generation <expected>; observed generation
	// <observed>; the listener was left untouched".
	RefusalOtherRecord RefusalReason = "other-record"
	// RefusalOtherHealth: the healthy readiness answer, not the record, names another generation. Body: "the
	// readiness reply names another generation: expected generation <expected>; observed generation <observed>; the
	// listener was left untouched".
	RefusalOtherHealth RefusalReason = "other-health"
	// RefusalPreStartLive: an authenticated live supervisor at a gate that needs an empty port and no live migration
	// supervisor. Body: "expected an empty gateway port and no live migration supervisor; observed live supervisor
	// generation <observed>".
	RefusalPreStartLive RefusalReason = "pre-start-live"
	// RefusalPendingPastBudget: a stop admission whose bounded wait expired without authority to stop or proof of
	// absence. Body: "start handoff for expected generation <expected> is still unresolved after the wait budget;
	// retry when ownership resolves".
	RefusalPendingPastBudget RefusalReason = "pending-past-budget"
	// RefusalAfterStopLive: the stopped journal generation found live at a later vacancy check. Body: "expected an
	// empty gateway port after stop; observed live supervisor generation <observed>; rollback cannot continue".
	RefusalAfterStopLive RefusalReason = "after-stop-live"
	// RefusalMarkerUnexpected: a stop marker where the end state needs none. Body: "stop marker <path>: expected
	// absent; observed present".
	RefusalMarkerUnexpected RefusalReason = "marker-unexpected"
	// RefusalMarkerMissing: the intended stop marker is absent. Body: "stop marker <path>: expected the intended
	// image; observed absent".
	RefusalMarkerMissing RefusalReason = "marker-missing"
	// RefusalMarkerOtherImage: the stop marker is at a third image. Body: "stop marker <path>: expected the intended
	// image; observed another image".
	RefusalMarkerOtherImage RefusalReason = "marker-other-image"
	// RefusalMarkerUnreadable: the stop marker could not be inspected. Body: "could not inspect stop marker <path>;
	// retry after resolving the inspection failure".
	RefusalMarkerUnreadable RefusalReason = "marker-unreadable"
	// RefusalItemOtherImage: an interrupted item at neither its before nor its after image. Body: "the interrupted
	// item <path> is at neither its before nor its after image".
	RefusalItemOtherImage RefusalReason = "item-other-image"
	// RefusalRecordUnreadable: the supervisor record could not be read or decoded. Body: "could not read supervisor
	// record <path>; retry after resolving the record failure".
	RefusalRecordUnreadable RefusalReason = "record-unreadable"
	// RefusalProbeTimeout: the ownership probe's own timeout, not the caller's. Body: "the gateway ownership probe
	// timed out; retry after resolving the probe failure".
	RefusalProbeTimeout RefusalReason = "probe-timeout"
	// RefusalCallerCancelled: the caller cancelled the observation. Body: "gateway observation was cancelled by the
	// caller; retry with a live context".
	RefusalCallerCancelled RefusalReason = "caller-cancelled"
	// RefusalCallerDeadline: the caller's deadline expired during the observation. Body: "the caller's deadline
	// expired during gateway observation; retry with a live context".
	RefusalCallerDeadline RefusalReason = "caller-deadline"
	// RefusalProbeFailed: an inconclusive or unidentified holder, a malformed answer, vanished authority or another
	// operation error. Body: "could not observe the gateway: <safe cause>; retry after resolving that cause".
	RefusalProbeFailed RefusalReason = "probe-failed"
	// RefusalJournalInconsistent: the selected journal cannot be replayed, or carries terminal torn history. Body:
	// "journal is inconsistent".
	RefusalJournalInconsistent RefusalReason = "journal-inconsistent"
	// RefusalEndStateInProgress: a forward journal of the other end state. Body: "migration in progress for
	// <expected end state>".
	RefusalEndStateInProgress RefusalReason = "end-state-in-progress"
	// RefusalEndStateCommitted: a clean committed journal of the other end state. Body: "journal already committed
	// for <expected end state>".
	RefusalEndStateCommitted RefusalReason = "end-state-committed"
	// RefusalRollbackInProgress: a reversal the requested forward flag cannot resume. Body: "rollback in progress".
	RefusalRollbackInProgress RefusalReason = "rollback-in-progress"
	// RefusalInstallFailed: the install of the stable binary failed before its swap. Body: "stable binary
	// installation: <safe cause>".
	RefusalInstallFailed RefusalReason = "install-failed"
)

// RefusalImage is an image predicate a refusal reports, established by comparing a path with its images; it is not
// the image's bytes.
type RefusalImage string

// The image predicates.
const (
	// RefusalImageAbsent is no entry at the path.
	RefusalImageAbsent RefusalImage = "absent"
	// RefusalImagePresent is an entry at the path where none is expected.
	RefusalImagePresent RefusalImage = "present"
	// RefusalImageIntended is the end state's intended image.
	RefusalImageIntended RefusalImage = "intended"
	// RefusalImageOther is a third image: another kind, mode, digest or link topology.
	RefusalImageOther RefusalImage = "other"
	// RefusalImageUnreadable is a path that could not be inspected.
	RefusalImageUnreadable RefusalImage = "unreadable"
	// RefusalImageBeforeOrAfter is either the before or the after image of an interrupted item.
	RefusalImageBeforeOrAfter RefusalImage = "before-or-after"
)

// Refusal is the value a migration's terminal refusing decision selects; its one refusal line is rendered from it.
// Fields the reason does not use are zero.
type Refusal struct {
	// Reason is why the migration refused.
	Reason RefusalReason
	// ExpectedGeneration is the journaled start generation, also when the reason's line does not print it; empty
	// when the journal records none.
	ExpectedGeneration string
	// ObservedGeneration is the generation that evidence established, never one read from a stale record or an
	// unauthenticated answer.
	ObservedGeneration string
	// ExpectedEndState is the journaled end state, "start" or "keep-stopped".
	ExpectedEndState string
	// ObservedEndState is the requested end state.
	ObservedEndState string
	// ExpectedImage is the image the path should be at.
	ExpectedImage RefusalImage
	// ObservedImage is the image the path was found at.
	ObservedImage RefusalImage
	// Path is the inspected or requested path, or the selected journal directory.
	Path string
	// Cause is the error behind the refusal, unchanged, so that errors.Is and errors.As reach it.
	Cause error
}

// WithRefusal returns a context derived from ctx under which Forward and Rollback record, in dst, the Refusal they
// render when a terminal refusing decision ends the call. dst is written at most once, synchronously, before the call
// returns, and stays zero when the call does not end in such a refusal. A dst belongs to one call.
func WithRefusal(ctx context.Context, dst *Refusal) context.Context {
	return ctx
}
