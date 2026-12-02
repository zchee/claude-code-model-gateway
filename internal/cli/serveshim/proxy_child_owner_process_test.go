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

package serveshim

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// Process ownership in TestProxyChildOwner. No test code signals, waits for or probes a process by its number. Every
// process a row starts is one of:
//   - the row process: this test binary, entered through TestProxyChildOwnerRow with its exact selector, argument
//     shape, isolated environment, result descriptor and working directory, started, bounded and reaped by pcoTRunRow
//     alone. It builds a supervisor value, the proxy owner under test, its recovery options and a monitor, and drives
//     them. It arms its own exit timer before anything else;
//   - a stand-in proxy: the row's perl script <state>/bin/claude-code-proxy, started by the owner under test, which
//     alone signals and reaps it. Its first statement arms its own exit timer (alarm, whose default action ends the
//     process even while it is blocked in an open or a write). Only then does it check its arguments: run as exactly
//     --version it re-arms a shorter timer, prints its version answer and exits; run as exactly serve --no-monitor
//     under the supervisor's fixture environment it prints what it received, optionally ignores SIGTERM, reports ready
//     through the row's ready pipe and waits for the row's release pipe to end; anything else is refused and exits;
//   - the adoptee (one row): the perl script <row>/pcot-adoptee, started on the row process's request by pcoTRunRow
//     with exec.Command and no context, never signalled by test code, and reaped by pcoTRunRow alone, through its one
//     handle, only after the row process's exit is established; the row process learns only its number and identity,
//     and nothing it observes permits a reap. Its first statement arms its exit timer; it then reads the one
//     descriptor it inherited, whose only writer pcoTRunRow closes once the row process exited;
//   - children of the code under test: the owner's version query, which the owner reaps, and the native queries of
//     procinfo (lsof on darwin), which procinfo reaps.
// A stand-in the owner fails to reap ends by its own exit timer and is reaped by the system after the row process
// exits; the row process never reaps a child it did not start, so it never frees a number the owner may still use.
//
// Every file a row observes lives in the row's own directory and was either created by the row and held open before
// the code under test ran (the journal, the proxy log, the row's pipes, a serving-version file the row plants), or is
// looked up relative to the state directory the row holds open and checked by type and identity before it is read
// with a bound (the pid record, a serving-version file the owner writes). A lookup error other than "no such file"
// fails the row. The row's pipes and the adoptee live in the row directory, outside the state root, so the fixture
// reserves no name the owner could choose.

const (
	// pcoTChildEntry selects the entry of the row process.
	pcoTChildEntry = "-test.run=^TestProxyChildOwnerRow$"
	// pcoTRowArg tells the entry that it is the row process.
	pcoTRowArg = "pcot-row"
	// pcoTRowEnv is the whole environment of the row process; the entry acts only under it.
	pcoTRowEnv = "PCOT_PROXY_CHILD_OWNER_ROW=1"
	// pcoTResultFD is the descriptor at which the row process finds its result file.
	pcoTResultFD = 3
	// pcoTFileLimit bounds every file a row reads.
	pcoTFileLimit = 1 << 16
	// pcoTPerl is the interpreter of the stand-in and the adoptee.
	pcoTPerl = "/usr/bin/perl"

	// pcoTServeLife is the exit timer, in seconds, of a serving stand-in; it exceeds the escalation's six-second bound
	// with a margin. pcoTVersionLife is the exit timer of a version query, and pcoTAdopteeLife the adoptee's.
	pcoTServeLife   = 12
	pcoTVersionLife = 4
	pcoTAdopteeLife = 8

	// pcoTKillDelay is the time from the start of an escalation to its kill, and from its kill to its expiry.
	pcoTKillDelay = 3 * time.Second
	// pcoTWait bounds every wait of a row for an event; an event that does not come within it fails the row.
	pcoTWait = 10 * time.Second
	// pcoTPoll is the pause between two looks at a state the owner exposes only through a lock.
	pcoTPoll = 5 * time.Millisecond
	// pcoTStopBound is the context of a stop caller that is meant to wait for the whole escalation.
	pcoTStopBound = 10 * time.Second
	// pcoTHoldBound is the watchdog of the adoption row's held evidence call. It exceeds the row's waits inside the
	// hold, so that only the row's explicit release ends the hold in a run that observed the whole interval.
	pcoTHoldBound = 40 * time.Second
	// pcoTBracketLimit is the widest interval between the row's sample before a stop and its sighting of the first
	// signal in which a kill or expiry stored one second or more from its due time is still told apart.
	pcoTBracketLimit = time.Second
	// pcoTPortAttempts bounds the row's attempts to find a port that no process listens on.
	pcoTPortAttempts = 5

	// pcoTScenarioBound bounds a row's scenario; pcoTFinishBound bounds the row's wait for its lifetimes to end after
	// it; pcoTRowLife is the row process's whole lifetime, counted from its own code's start.
	pcoTScenarioBound = 60 * time.Second
	pcoTFinishBound   = 20 * time.Second
	pcoTRowLife       = pcoTScenarioBound + pcoTFinishBound + 5*time.Second
	// pcoTGuardBound bounds the venue guard the test binary runs before its own code: three system queries, each
	// bounded at 10 s plus a 1 s wait delay. pcoTRowLimit is when the launcher kills the row process.
	pcoTGuardBound   = 33 * time.Second
	pcoTRowLimit     = pcoTGuardBound + pcoTRowLife + 5*time.Second
	pcoTRowWaitDelay = time.Second

	// pcoTLogPrefix is what the row writes to the proxy log before the owner opens it, and pcoTRefusedLine what a
	// stand-in writes there when it refuses to serve.
	pcoTLogPrefix   = "pcot: written before the owner\n"
	pcoTRefusedLine = "pcot: refused to serve\n"
	// pcoTReadyPipe and pcoTReleasePipe are the row's named pipes in its row directory; pcoTAdoptee is the adoptee's
	// script there.
	pcoTReadyPipe   = "pcot-ready"
	pcoTReleasePipe = "pcot-release"
	pcoTAdoptee     = "pcot-adoptee"
	// pcoTAdoptionRow is the one row whose row process asks its launcher for the adoptee, writing to pcoTRequestFD and
	// reading the answer at pcoTAnswerFD; pcoTAdopteeFD is the adoptee's inherited release descriptor.
	pcoTAdoptionRow = "adoption-busy"
	pcoTRequestFD   = 4
	pcoTAnswerFD    = 5
	pcoTAdopteeFD   = 3
	// pcoTDeadlinesKept is the observation of an escalation whose kill and expiry are three and six seconds after it
	// began.
	pcoTDeadlinesKept = "kill 3s and expiry 6s after the escalation began"
)

// pcoTVersion is a stand-in's answer to --version: what it prints and its exit status.
type pcoTVersion struct {
	output string
	status int
}

// Version answers of the stand-ins: a version with leading zeros and a suffix, a failing command that still prints
// a triple, and an output without any X.Y.Z.
var (
	pcoTVersionGood   = pcoTVersion{output: "claude-code-proxy 001.02.3-rc1"}
	pcoTVersionFails  = pcoTVersion{output: "4.5.6", status: 3}
	pcoTVersionNoneXY = pcoTVersion{output: "claude-code-proxy dev"}
)

// pcoTEnv is the supervisor's environment in most rows: a stale PORT, the gateway's compression override with the
// proxy's own variable unset, and one variable that only the supervisor has, which the stand-in also requires before
// it serves.
var pcoTEnv = []string{
	"PATH=/usr/bin:/bin", "PORT=1", "CODEX_GATEWAY_REQUEST_COMPRESSION=fixture-zstd", "PCOT_KEPT=supervisor",
}

// pcoTFixtureNames is the perl alternation of every variable name a stand-in may receive: the supervisor's
// variables, the proxy's compression variable and the row's own variable. A stand-in that sees any other name was not
// started in the row's isolated environment, and refuses to serve or to report a version.
const pcoTFixtureNames = "PATH|PORT|CODEX_GATEWAY_REQUEST_COMPRESSION|CCP_CODEX_REQUEST_COMPRESSION|PCOT_KEPT|PCOT_PROXY_CHILD_OWNER_ROW"

// pcoTPerlString spells s as a perl single-quoted string.
func pcoTPerlString(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}

// pcoTArmTimer is the first statement of every perl fixture: it arms the fixture's own exit timer.
func pcoTArmTimer(seconds int) string {
	return "$SIG{ALRM} = 'DEFAULT'; alarm " + strconv.Itoa(seconds) + ";\n"
}

// pcoTStandIn returns the stand-in proxy. It reports ready through ready and serves until release ends.
func pcoTStandIn(version pcoTVersion, ignoreTerm bool, ready, release string) string {
	var b strings.Builder
	b.WriteString("#!" + pcoTPerl + "\n")
	b.WriteString(pcoTArmTimer(pcoTServeLife))
	b.WriteString("my $foreign = grep { !/^(?:" + pcoTFixtureNames + ")$/ } keys %ENV;\n")
	b.WriteString("if (@ARGV == 1 && $ARGV[0] eq '--version') { " + strings.TrimSuffix(pcoTArmTimer(pcoTVersionLife), "\n") +
		" exit 7 if $foreign; syswrite(STDOUT, " + pcoTPerlString(version.output) + ` . "\n"); exit ` + strconv.Itoa(version.status) + "; }\n")
	b.WriteString(`if (@ARGV != 2 || $ARGV[0] ne 'serve' || $ARGV[1] ne '--no-monitor' || $foreign || ($ENV{PCOT_KEPT} // '') ne 'supervisor') { syswrite(STDOUT, "pcot: refused to serve\n"); exit 9; }` + "\n")
	if ignoreTerm {
		b.WriteString("$SIG{TERM} = 'IGNORE';\n")
	}
	b.WriteString(`syswrite(STDOUT, 'PORT=' . ($ENV{PORT} // '') . "\nCCP=" . (exists $ENV{CCP_CODEX_REQUEST_COMPRESSION} ? 'set' : '') . ':' . ($ENV{CCP_CODEX_REQUEST_COMPRESSION} // '') . "\nKEPT=" . $ENV{PCOT_KEPT} . "\n");` + "\n")
	b.WriteString("open(my $release, '<', " + pcoTPerlString(release) + ") or exit 8;\n")
	b.WriteString("open(my $ready, '>', " + pcoTPerlString(ready) + ") or exit 8;\n")
	b.WriteString(`syswrite($ready, "ready\n"); close($ready);` + "\n")
	b.WriteString("1 while sysread($release, my $buf, 64);\nexit 0;\n")
	return b.String()
}

// pcoTAdopteeScript returns the adoptee: it waits until its inherited release descriptor ends.
func pcoTAdopteeScript() string {
	return "#!" + pcoTPerl + "\n" + pcoTArmTimer(pcoTAdopteeLife) +
		"open(my $release, '<&=', " + strconv.Itoa(pcoTAdopteeFD) + ") or exit 8;\n1 while sysread($release, my $buf, 64);\nexit 0;\n"
}

// pcoTEvent is one proxy-started or proxy-exit record of the journal. Child is "tracked" when its child is the
// proxy the row tracks and "other" otherwise; ExitCode and Signal are the JSON spellings of a proxy-exit's fields, or
// "absent".
type pcoTEvent struct {
	Name     string `json:"name"`
	Child    string `json:"child,omitzero"`
	ExitCode string `json:"exitCode,omitzero"`
	Signal   string `json:"signal,omitzero"`
}

// pcoTFields is a published proxy record as the rows compare it: Command with the row's directory spelled <root>,
// and every value that depends on the run reduced to whether it is the expected one.
type pcoTFields struct {
	Role       string `json:"role"`
	Command    string `json:"command"`
	Version    string `json:"version"`
	ChildPID   bool   `json:"childPid"`
	RowPort    bool   `json:"rowPort"`
	StateRoot  bool   `json:"stateRoot"`
	LaunchFile bool   `json:"launchFile"`
	Token      bool   `json:"token"`
	Generation bool   `json:"generation"`
	Valid      bool   `json:"valid"`
}

// pcoTObservation is what a row process observed. A scenario samples into its own private observation; an assertion
// reaches the row's snapshot only through finalize, together with its final disposition, and a row compares exactly
// the assertions it declares.
type pcoTObservation struct {
	// Started reports that a start transferred a child to its caller.
	Started bool `json:"started,omitzero"`
	// Events are the proxy-started and proxy-exit records of the journal, in order.
	Events []pcoTEvent `json:"events,omitzero"`
	// Metadata lists every journal record that lacks the supervisor's component, pid or start time.
	Metadata []string `json:"metadata,omitzero"`
	// Fields is the published record of a start that succeeded.
	Fields *pcoTFields `json:"fields,omitzero"`
	// ServingVersion is the serving-version file at the end: its content for one the owner wrote, "kept" for one the
	// row planted and found with the same identity and content, or what changed.
	ServingVersion string `json:"servingVersion,omitzero"`
	// Log is what the stand-in wrote to the proxy log after the row's prefix, read once it reported ready, with its
	// port spelled <port>.
	Log string `json:"log,omitzero"`
	// RecordWhileHeld and Record are the authoritative pid record while the row held the tracked child's delivery and
	// at the end: "absent", "directory", "committed" (the record the tracked child committed), "replacement" (the
	// row's replacement), or "other".
	RecordWhileHeld string `json:"recordWhileHeld,omitzero"`
	Record          string `json:"record,omitzero"`
	// Attempts are the signals the owner attempted on the tracked lifetime, in order, at the end.
	Attempts []string `json:"attempts,omitzero"`
	// AttemptsAtDelivery are the attempts when the owner ran the delivery hook of the tracked child.
	AttemptsAtDelivery []string `json:"attemptsAtDelivery,omitzero"`
	// ChildEnded reports that the tracked lifetime's done was closed at the end; ChildRunning that it was still open
	// when the row looked.
	ChildEnded   bool `json:"childEnded,omitzero"`
	ChildRunning bool `json:"childRunning,omitzero"`
	// EndedBy is how the tracked child ended, read from its reaped state: a signal name or "exit N".
	EndedBy string `json:"endedBy,omitzero"`
	// StopResult and SecondStop are the results of stop calls: "nil", "deadline", "canceled", "mismatch", "busy",
	// "refused" where the row accepts any error, or "failed" for any other error.
	StopResult string `json:"stopResult,omitzero"`
	SecondStop string `json:"secondStop,omitzero"`
	// Overlap reports that, when the row saw the rollback begin, the first escalation was still open with only its
	// SIGTERM attempted.
	Overlap bool `json:"overlap,omitzero"`
	// Deadlines describes the escalation's stored kill and expiry times against the times the row sampled around its
	// start.
	Deadlines string `json:"deadlines,omitzero"`
	// Outcome and OutcomeAfterDelivery are the latched escalation outcome before and after a withheld delivery.
	Outcome              string `json:"outcome,omitzero"`
	OutcomeAfterDelivery string `json:"outcomeAfterDelivery,omitzero"`
	// Inhibited, Retained and LastSignal are the owner's report of an unconfirmed exit.
	Inhibited  bool   `json:"inhibited,omitzero"`
	Retained   bool   `json:"retained,omitzero"`
	LastSignal string `json:"lastSignal,omitzero"`
	// ExitJournaled reports that the journal holds a proxy-exit record for the tracked lifetime.
	ExitJournaled bool `json:"exitJournaled,omitzero"`
	// DoneHeld reports that the tracked lifetime's done stayed open while its delivery was held.
	DoneHeld bool `json:"doneHeld,omitzero"`
	// StartRefused reports that a later start returned an error.
	StartRefused bool `json:"startRefused,omitzero"`
	// WaiterLeft reports that a Recover waiter returned its context's error while the start was held.
	WaiterLeft bool `json:"waiterLeft,omitzero"`
	// RecordedOwn and RecordedOther are the answers of Recorded for the tracked pid and for another one.
	RecordedOwn   string `json:"recordedOwn,omitzero"`
	RecordedOther string `json:"recordedOther,omitzero"`
	// FirstLeft reports that the first adopted stop's caller returned while its job was still held inside the
	// authority; HoldEnd is what ended that hold: "release" for the row's explicit release, "abort" or "watchdog".
	// HeldCalls counts the evidence calls made while that job was held, SignalCalls the signals the authority had asked
	// for at the row's sample inside that hold, before the release, and JobFinished that the held call returned after
	// the release and the slot then cleared.
	FirstLeft   bool   `json:"firstLeft,omitzero"`
	HoldEnd     string `json:"holdEnd,omitzero"`
	HeldCalls   int    `json:"heldCalls,omitzero"`
	SignalCalls int    `json:"signalCalls,omitzero"`
	JobFinished bool   `json:"jobFinished,omitzero"`
	// Settled is when the admissions' settled barrier closed: "at-once", "after-the-held-start", or what happened.
	Settled string `json:"settled,omitzero"`
	// StartingCalls counts the runs of the starting hook; Registered counts the lifetimes registered at the end.
	StartingCalls int `json:"startingCalls,omitzero"`
	Registered    int `json:"registered,omitzero"`
}

// pcoTResult is the row process's result: the snapshot of its finalized assertions, a panic of the code under test,
// fixture problems, the defects it measured on their own and its notes. Observation holds the values of the assertions
// finalized COMPARED, and Assertions the final disposition of every finalized assertion. A declared assertion missing
// from Assertions, or NOT COMPARED, leaves the row UNDETERMINED for it: failed, never a pass and never a product
// verdict.
type pcoTResult struct {
	Observation pcoTObservation            `json:"observation"`
	Assertions  map[string]pcoTDisposition `json:"assertions,omitzero"`
	Panic       string                     `json:"panic,omitzero"`
	Problems    []string                   `json:"problems,omitzero"`
	// Violations are defects of the code under test that the row measured on their own, so they stand whatever the
	// disposition of the row's assertions.
	Violations []string `json:"violations,omitzero"`
	// Notes are facts the row logs without a verdict.
	Notes []string `json:"notes,omitzero"`
}

// pcoTDisposition is the final disposition of one assertion: COMPARED, or NOT COMPARED with the witness it lacks and,
// for the report only, the value it measured.
type pcoTDisposition struct {
	Compared bool   `json:"compared,omitzero"`
	Missing  string `json:"missing,omitzero"`
	Measured string `json:"measured,omitzero"`
}

// TestProxyChildOwner checks the supervisor's owner of the proxy processes it starts: the start that publishes a
// child's record and rolls back what it cannot hand over, the one escalation of each child shared by every stopper,
// the exit task that journals a child's exit and removes its record, and the report of an exit that could not be
// confirmed. Each row runs one scenario in its own row process with its own state directory and stand-in proxy.
func TestProxyChildOwner(t *testing.T) {
	committedExit := func(exitCode, signal string) []pcoTEvent {
		return []pcoTEvent{{Name: "proxy-started", Child: "tracked"}, {Name: "proxy-exit", Child: "tracked", ExitCode: exitCode, Signal: signal}}
	}
	started := []pcoTEvent{{Name: "proxy-started", Child: "tracked"}}
	tests := map[string]struct {
		scenario string
		// require names every assertion the row requires, those expected zero, false or empty included; the
		// comparison walks this list and nothing else.
		require []string
		want    pcoTObservation
	}{
		// Catches a record without the start token, with the version as printed instead of normalised, with another
		// command, port, state root or launch file, a serving-version file not written, a child started without
		// exactly serve --no-monitor, a proxy-started missing or naming another child, and a supervisor record without
		// its component, pid or start time.
		"success: a start publishes the record with its start token and normalised version and writes the serving-version file": {
			scenario: "publish",
			require:  []string{"Started", "Fields", "ServingVersion", "Log", "Events", "Metadata"},
			want: pcoTObservation{
				Started: true, Events: started,
				Fields: &pcoTFields{
					Role: "proxy", Command: "<root>/state/bin/claude-code-proxy serve --no-monitor", Version: "1.2.3",
					ChildPID: true, RowPort: true, StateRoot: true, LaunchFile: true, Token: true, Generation: true, Valid: true,
				},
				ServingVersion: "1.2.3\n",
				Log:            "PORT=<port>\nCCP=set:fixture-zstd\nKEPT=supervisor\n",
			},
		},
		// Catches a gateway override that replaces the proxy's own variable when that is set but empty.
		"success: a set but empty proxy compression variable is not replaced by the gateway override": {
			scenario: "compression-set-empty",
			require:  []string{"Started", "Log", "Events", "Metadata"},
			want: pcoTObservation{
				Started: true, Events: started,
				Log: "PORT=<port>\nCCP=set:\nKEPT=supervisor\n",
			},
		},
		// Catches a version taken from a command that failed, and an earlier serving-version file replaced or removed
		// when the version is unknown.
		"success: a version command that fails is tracked as unknown and keeps an earlier serving-version file": {
			scenario: "version-fails",
			require:  []string{"Started", "Fields", "ServingVersion", "Events", "Metadata"},
			want: pcoTObservation{
				Started: true, Events: started,
				Fields: &pcoTFields{
					Role: "proxy", Command: "<root>/state/bin/claude-code-proxy serve --no-monitor", Version: "unknown",
					ChildPID: true, RowPort: true, StateRoot: true, LaunchFile: true, Token: true, Generation: true, Valid: true,
				},
				ServingVersion: "kept",
			},
		},
		// Catches a start refused for an output without X.Y.Z, an invented version, and an earlier serving-version file
		// replaced with "unknown".
		"success: a version output without X.Y.Z is tracked as unknown and keeps an earlier serving-version file": {
			scenario: "version-none",
			require:  []string{"Started", "Fields", "ServingVersion", "Events", "Metadata"},
			want: pcoTObservation{
				Started: true, Events: started,
				Fields: &pcoTFields{
					Role: "proxy", Command: "<root>/state/bin/claude-code-proxy serve --no-monitor", Version: "unknown",
					ChildPID: true, RowPort: true, StateRoot: true, LaunchFile: true, Token: true, Generation: true, Valid: true,
				},
				ServingVersion: "kept",
			},
		},
		// Catches a start that hands over a child whose exit was delivered before its publication returned, an exit
		// journaled or a record left for it, and a signal sent to a child whose exit was already delivered.
		"error: a child that exits before its publication returns is rolled back with no journal and no record": {
			scenario: "exit-before-result",
			require:  []string{"Started", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want:     pcoTObservation{Record: "absent", ChildEnded: true},
		},
		// Catches a start that hands over a child whose record was not committed, a child left running after that,
		// and a rollback that removes the directory at the record path.
		"error: a publication refused by a directory at the record path rolls back and stops the child": {
			scenario: "publication-refused",
			require:  []string{"Started", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want:     pcoTObservation{Record: "directory", Attempts: []string{"SIGTERM"}, ChildEnded: true},
		},
		// Catches a start that hands over a child whose record committed with an error, and a record left behind for
		// it.
		"error: a publication that commits but fails its mirror rolls back and leaves the record to the exit task": {
			scenario: "publication-mirror-fails",
			require:  []string{"Started", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want:     pcoTObservation{Record: "absent", Attempts: []string{"SIGTERM"}, ChildEnded: true},
		},
		// Catches a start rolled back for an exit delivered after its publication result, an exit journaled before
		// proxy-started, and a committed record left behind.
		"success: a child that exits after its publication result is handed over with proxy-started before proxy-exit": {
			scenario: "exit-after-result",
			require:  []string{"Started", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				Started: true, Events: committedExit("0", "null"), Record: "absent", ChildEnded: true,
			},
		},
		// Catches a start bound to the waiter's context, and an exit journaled without waiting for proxy-started.
		"success: a Recover waiter that leaves does not change proxy-started before proxy-exit": {
			scenario: "waiter-leaves",
			require:  []string{"WaiterLeft", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				Events: committedExit("0", "null"), Record: "absent", ChildEnded: true, WaiterLeft: true,
			},
		},
		// Catches a start handed over after its context ended, a rollback that removes the record itself instead of
		// leaving it to the exit task, and a record left behind once the exit is delivered.
		"error: a stop during a committed publication stops the child and leaves its record to the exit task": {
			scenario: "stop-during-publication",
			require:  []string{"Started", "RecordWhileHeld", "DoneHeld", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				RecordWhileHeld: "committed", DoneHeld: true, Record: "absent", Attempts: []string{"SIGTERM"}, ChildEnded: true,
			},
		},
		// Catches a second signal sequence started by a second stopper.
		"success: a tracked stop and a concurrent rollback share one SIGTERM and one SIGKILL": {
			scenario: "stop-and-rollback",
			require:  []string{"Started", "Overlap", "StopResult", "EndedBy", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				Overlap: true, Record: "absent", Attempts: []string{"SIGTERM", "SIGKILL"}, ChildEnded: true, EndedBy: "SIGKILL", StopResult: "nil",
			},
		},
		// Catches a tracked stop that signals more than once, an exit not journaled or journaled without its signal,
		// and a record not removed.
		"success: a tracked stop sends one SIGTERM, journals the exit and removes the record": {
			scenario: "tracked-stop",
			require:  []string{"Started", "StopResult", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				Started: true, Events: committedExit("null", `"SIGTERM"`), Record: "absent", Attempts: []string{"SIGTERM"},
				ChildEnded: true, StopResult: "nil",
			},
		},
		// Catches a kill or an expiry stored at another time than three and six seconds after the escalation began and,
		// when the KILL case is witnessed, a journal, record or trace that differs after the caller left. The caller's
		// result is logged, not judged.
		"error: a stop caller that leaves after the SIGTERM returns at once while the escalation goes on": {
			scenario: "caller-leaves",
			require:  []string{"Started", "Deadlines", "EndedBy", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				Started: true, Events: committedExit("null", `"SIGKILL"`), Record: "absent",
				Attempts: []string{"SIGTERM", "SIGKILL"}, ChildEnded: true, EndedBy: "SIGKILL", Deadlines: pcoTDeadlinesKept,
			},
		},
		// Catches a tracked process number stopped on a record that does not name its lifetime, or adopted instead of
		// refused.
		"error: a stop with a record that does not match the tracked lifetime is refused without a signal": {
			scenario: "tracked-mismatch",
			require:  []string{"Started", "StopResult", "Attempts", "ChildRunning", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				Started: true, Events: started, Record: "committed", ChildRunning: true, StopResult: "mismatch",
			},
		},
		// Catches a tracked stop that checks the request only against the record the owner remembers, not against the
		// record stored now.
		"error: a tracked stop whose stored record was replaced by one that differs in another field is refused without a signal": {
			scenario: "tracked-store-replaced",
			require:  []string{"Started", "StopResult", "Attempts", "ChildRunning", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				Started: true, Events: started, Record: "replacement", ChildRunning: true, StopResult: "refused",
			},
		},
		// Catches a second adopted stop queued, joined or run beside the first instead of refused, a slot given up
		// when the first caller leaves instead of when its job physically returns, a start admitted or reaching its
		// starting hook while the slot is held, and a signal asked for on evidence that establishes nothing.
		"error: a second adopted stop while the first job is physically in progress is refused as busy after the first caller left": {
			scenario: "adoption-busy",
			require:  []string{"StopResult", "FirstLeft", "SecondStop", "StartRefused", "StartingCalls", "HoldEnd", "HeldCalls", "JobFinished", "SignalCalls"},
			want: pcoTObservation{
				StopResult: "canceled", FirstLeft: true, SecondStop: "busy", StartRefused: true, HoldEnd: "release",
				HeldCalls: 1, JobFinished: true,
			},
		},
		// Catches an exit task that removes the record by process number alone.
		"error: the exit cleanup of a lifetime keeps a record another lifetime with its process number published": {
			scenario: "pid-reused",
			require:  []string{"Started", "ChildEnded", "Attempts", "Events", "Metadata", "Record"},
			want: pcoTObservation{
				Started: true, Events: committedExit("0", "null"), Record: "replacement", ChildEnded: true,
			},
		},
		// Catches Recorded handing back a record that names another process.
		"error: Recorded refuses the record when asked for another process number": {
			scenario: "recorded-other-pid",
			require:  []string{"Started", "RecordedOwn", "RecordedOther", "Events", "Metadata"},
			want: pcoTObservation{
				Started: true, Events: started, RecordedOwn: "committed", RecordedOther: "refused",
			},
		},
		// Catches a delivery after the bound that turns the failure into success, a kill or an expiry stored at another
		// time than three and six seconds after the escalation began, a record removed or an exit journaled for an
		// unconfirmed exit, a last signal other than the one
		// attempted, an owner that admits a start after it, and a signal decided after the delivery hook.
		"error: a delivery withheld past the escalation's bound leaves the lifetime unconfirmed, the owner inhibited and the record kept": {
			scenario: "delivery-withheld",
			require:  []string{"Started", "Deadlines", "StopResult", "AttemptsAtDelivery", "Outcome", "LastSignal", "Inhibited", "Retained", "DoneHeld", "RecordWhileHeld", "ChildEnded", "Attempts", "Events", "Metadata", "Record", "OutcomeAfterDelivery", "EndedBy", "ExitJournaled", "StartRefused"},
			want: pcoTObservation{
				Started: true, Events: started, RecordWhileHeld: "committed", Record: "committed",
				Attempts: []string{"SIGTERM", "SIGKILL"}, AttemptsAtDelivery: []string{"SIGTERM", "SIGKILL"},
				ChildEnded: true, EndedBy: "SIGKILL", StopResult: "failed", Deadlines: pcoTDeadlinesKept, Outcome: "failed", OutcomeAfterDelivery: "failed", Inhibited: true, Retained: true,
				LastSignal: "SIGKILL", DoneHeld: true, StartRefused: true,
			},
		},
		// Catches settled closed only when a start returns, and a start admitted after the admissions closed.
		"error: closing the admissions with no start in flight settles at once and refuses a later start": {
			scenario: "close-idle",
			require:  []string{"Settled", "StartRefused", "StartingCalls", "Registered"},
			want:     pcoTObservation{Settled: "at-once", StartRefused: true},
		},
		// Catches settled closed while an admitted start has not returned.
		"success: closing the admissions while a start is held settles once that start returns": {
			scenario: "close-while-starting",
			require:  []string{"Settled", "StartingCalls"},
			want:     pcoTObservation{Settled: "after-the-held-start", StartingCalls: 1},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			res, ok := pcoTRunRow(t, tt.scenario)
			if !ok {
				return
			}
			for _, p := range res.Problems {
				t.Errorf("fixture: %s", p)
			}
			for _, v := range res.Violations {
				t.Errorf("the code under test: %s", v)
			}
			if res.Panic != "" {
				t.Fatalf("the code under test panicked: %s", res.Panic)
			}
			for _, n := range res.Notes {
				t.Logf("noted without a verdict: %s", n)
			}
			pcoTCompare(t, tt.require, tt.want, res)
		})
	}
}

// pcoTCompare walks the row's declared assertions and nothing else. One finalized COMPARED is compared with the row's
// expectation, and a difference is a product verdict. One never finalized, or finalized NOT COMPARED, is UNDETERMINED:
// the row fails, never as a product verdict. An assertion the row finalized or expects without declaring it, or
// declares without the observation having it, is a fixture error.
func pcoTCompare(t *testing.T, require []string, want pcoTObservation, res pcoTResult) {
	t.Helper()
	wantV, gotV := reflect.ValueOf(want), reflect.ValueOf(res.Observation)
	for i := range wantV.NumField() {
		if name := wantV.Type().Field(i).Name; !wantV.Field(i).IsZero() && !slices.Contains(require, name) {
			t.Errorf("fixture: the row expects %s but does not declare it", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(res.Assertions)) {
		if !slices.Contains(require, name) {
			t.Errorf("fixture: the row finalized %s, which it does not declare", name)
		}
	}
	for _, name := range require {
		wantF := wantV.FieldByName(name)
		if !wantF.IsValid() {
			t.Errorf("fixture: the row declares %s, which the observation does not have", name)
			continue
		}
		d, ok := res.Assertions[name]
		switch {
		case !ok:
			t.Errorf("UNDETERMINED %s: NOT COMPARED, the row never finalized it", name)
		case !d.Compared:
			t.Errorf("UNDETERMINED %s: NOT COMPARED, witness missing: %s (measured %s)", name, d.Missing, d.Measured)
		default:
			if diff := gocmp.Diff(wantF.Interface(), gotV.FieldByName(name).Interface()); diff != "" {
				t.Errorf("%s, COMPARED (-want +got):\n%s", name, diff)
			}
		}
	}
}

// TestProxyChildOwnerRow is the entry of the row process of TestProxyChildOwner. It acts only on its exact selector
// and argument shape under its isolated environment, and otherwise returns at once, as it does in an ordinary test
// run. The row process never returns to the test runner.
func TestProxyChildOwnerRow(t *testing.T) {
	args := os.Args
	if len(args) == 10 && args[1] == pcoTChildEntry && args[2] == "--" && args[3] == pcoTRowArg &&
		slices.Equal(os.Environ(), []string{pcoTRowEnv}) {
		pcoTRow(args[4], args[5], args[6], args[7], args[8], args[9])
	}
}

// pcoTRunRow runs one row's scenario in a row process and returns its result. It reports false, after failing the
// row, when the row process failed or left no usable result.
func pcoTRunRow(t *testing.T, scenario string) (pcoTResult, bool) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := ladTNewDir(t)
	row := root.dir(t, "row", 0o700)
	var st unix.Stat_t
	if err := unix.Fstat(row.fd, &st); err != nil {
		t.Fatal(err)
	}
	rowID := ladTIdentityOf(&st)

	fd, err := unix.Openat(root.fd, "result", unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("create the result file: %v", err)
	}
	result := os.NewFile(uintptr(fd), "result")
	t.Cleanup(func() { _ = result.Close() })
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatal(err)
	}
	resultID := ladTIdentityOf(&st)

	ctx, cancel := context.WithTimeout(t.Context(), pcoTRowLimit)
	defer cancel()
	args := append([]string{pcoTChildEntry, "--", pcoTRowArg, scenario, row.path}, rowID.args()...)
	cmd := exec.CommandContext(ctx, self, append(args, resultID.args()...)...)
	cmd.Dir = row.path
	cmd.Env = []string{pcoTRowEnv}
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	cmd.ExtraFiles = []*os.File{result}
	cmd.WaitDelay = pcoTRowWaitDelay
	var adoptee *pcoTAdopteeOwner
	if scenario == pcoTAdoptionRow {
		adoptee = &pcoTAdopteeOwner{row: row.path, rowFD: row.fd}
		if err := adoptee.attach(cmd); err != nil {
			t.Fatal(err)
		}
	}
	err = cmd.Start()
	if adoptee != nil {
		// The request is served here, before the row's Wait, so no service outlives this call or the row directory's
		// descriptor it borrows.
		adoptee.serve(err == nil)
	}
	if err == nil {
		// Wait has reaped the row process when it returns with a process state.
		err = cmd.Wait()
	}
	if adoptee != nil {
		adoptee.reap(t, cmd.ProcessState != nil)
	}
	if err != nil {
		t.Errorf("the row process failed (%v); its output: %q", err, output.String())
		return pcoTResult{}, false
	}
	data, err := ladTReadResult(result)
	if err != nil {
		t.Errorf("the row process left no usable result (output %q): %v", output.String(), err)
		return pcoTResult{}, false
	}
	var res pcoTResult
	if err := json.Unmarshal(data, &res); err != nil {
		t.Errorf("decode the row's result %q: %v", data, err)
		return pcoTResult{}, false
	}
	return res, true
}

// pcoTAdopteeOwner is the launcher's side of the adoption row: it alone starts, holds and reaps the adoptee. The row
// process asks for the adoptee through a private request pipe and learns only its number and the identity its script
// had when the launcher created it; it never holds the adoptee's handle, and nothing it observes permits a reap.
type pcoTAdopteeOwner struct {
	row   string
	rowFD int
	// reqR and ansW are the launcher's ends of the request and answer pipes; reqW and ansR are the row process's.
	reqR, reqW, ansR, ansW *os.File

	mu       sync.Mutex
	cmd      *exec.Cmd
	releaseW *os.File
	failure  string
}

// attach creates the request and answer pipes and gives the row process its ends at pcoTRequestFD and pcoTAnswerFD.
func (a *pcoTAdopteeOwner) attach(cmd *exec.Cmd) error {
	var err error
	if a.reqR, a.reqW, err = os.Pipe(); err != nil {
		return fmt.Errorf("create the adoptee's request pipe: %w", err)
	}
	if a.ansR, a.ansW, err = os.Pipe(); err != nil {
		_, _ = a.reqR.Close(), a.reqW.Close()
		return fmt.Errorf("create the adoptee's answer pipe: %w", err)
	}
	cmd.ExtraFiles = append(cmd.ExtraFiles, a.reqW, a.ansR)
	return nil
}

// serve closes the row process's ends in the launcher and, when the row process runs, answers its one request for the
// adoptee with "<pid> <dev> <ino>", or with "error" after recording why, before it returns. The read is bounded by
// the launcher's limit on the row process: the request pipe ends once the row process exits, since only it holds
// the write end.
func (a *pcoTAdopteeOwner) serve(running bool) {
	_, _ = a.reqW.Close(), a.ansR.Close()
	defer func() { _, _ = a.reqR.Close(), a.ansW.Close() }()
	if !running {
		return
	}
	if err := a.reqR.SetReadDeadline(time.Now().Add(pcoTRowLimit)); err != nil {
		a.mu.Lock()
		a.failure = fmt.Sprintf("bound the request: %v", err)
		a.mu.Unlock()
		return
	}
	buf := make([]byte, 16)
	n, err := a.reqR.Read(buf)
	if err != nil || string(buf[:n]) != "adoptee\n" {
		return
	}
	answer, err := a.start()
	if err != nil {
		a.mu.Lock()
		a.failure = err.Error()
		a.mu.Unlock()
		answer = "error"
	}
	_, _ = a.ansW.WriteString(answer + "\n")
}

// start creates the adoptee's script in the row directory and starts it with exec.Command, its release pipe's read end
// as its only extra descriptor; the launcher keeps the only writer.
func (a *pcoTAdopteeOwner) start() (string, error) {
	id, err := pcoTCreateExecutable(a.rowFD, pcoTAdoptee, pcoTAdopteeScript())
	if err != nil {
		return "", err
	}
	releaseR, releaseW, err := os.Pipe()
	if err != nil {
		return "", fmt.Errorf("create the adoptee's release pipe: %w", err)
	}
	//nolint:noctx // A context would let os/exec kill the adoptee from another goroutine; it ends itself.
	cmd := exec.Command(filepath.Join(a.row, pcoTAdoptee))
	cmd.Env = []string{}
	cmd.ExtraFiles = []*os.File{releaseR}
	err = cmd.Start()
	_ = releaseR.Close()
	if err != nil {
		_ = releaseW.Close()
		return "", fmt.Errorf("start the adoptee: %w", err)
	}
	a.mu.Lock()
	a.cmd, a.releaseW = cmd, releaseW
	a.mu.Unlock()
	return strconv.Itoa(cmd.Process.Pid) + " " + strings.Join(id.args(), " "), nil
}

// reap runs after serve returned and after the row process's Wait. Only when that Wait established the row process's exit, so that nothing in
// the row can look at the adoptee's number again, does it end the release pipe and make the adoptee's one Wait;
// otherwise the adoptee stays unreaped, its number pinned, and the row is inconclusive.
func (a *pcoTAdopteeOwner) reap(t *testing.T, rowExited bool) {
	t.Helper()
	a.mu.Lock()
	cmd, releaseW, failure := a.cmd, a.releaseW, a.failure
	a.mu.Unlock()
	if failure != "" {
		t.Errorf("fixture: the adoptee: %s", failure)
	}
	if cmd == nil {
		return
	}
	if !rowExited {
		t.Errorf("FIXTURE-INCONCLUSIVE: the row process's exit was not established; the adoptee is left unreaped, its number pinned")
		return
	}
	if err := releaseW.Close(); err != nil {
		t.Errorf("fixture: end the adoptee's release pipe: %v", err)
	}
	// The adoptee's exit status is not under test: a release or its own exit timer may end it.
	err := cmd.Wait()
	alarm := false
	if exitErr := (*exec.ExitError)(nil); errors.As(err, &exitErr) {
		ws, ok := exitErr.Sys().(syscall.WaitStatus)
		alarm = ok && ws.Signaled() && ws.Signal() == syscall.SIGALRM
	}
	switch {
	case err == nil:
		t.Logf("the adoptee exited after its release")
	case alarm:
		t.Logf("the adoptee was ended by its own exit timer")
	default:
		t.Errorf("fixture: the adoptee ended unaccounted for: %v", err)
	}
}

// pcoTHeld is a file the row created and holds open.
type pcoTHeld struct {
	fd int
	id ladTIdentity
}

// pcoTCreate creates name in the directory dirfd with content and exactly perm, refusing a name that exists, and
// returns it held open for reading.
func pcoTCreate(dirfd int, name string, content []byte, perm uint32) (pcoTHeld, error) {
	fd, err := unix.Openat(dirfd, name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return pcoTHeld{}, fmt.Errorf("create %s: %w", name, err)
	}
	for rest := content; len(rest) > 0; {
		n, err := unix.Write(fd, rest)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return pcoTHeld{}, fmt.Errorf("write %s: %w", name, err)
		}
		rest = rest[n:]
	}
	if err := unix.Fchmod(fd, perm); err != nil {
		return pcoTHeld{}, fmt.Errorf("set the mode of %s: %w", name, err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return pcoTHeld{}, err
	}
	return pcoTHeld{fd: fd, id: ladTIdentityOf(&st)}, nil
}

// pcoTReadFD reads the whole regular file fd, refusing one larger than pcoTFileLimit.
func pcoTReadFD(fd int) ([]byte, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG || st.Size < 0 || st.Size > pcoTFileLimit {
		return nil, fmt.Errorf("not a regular file of at most %d bytes", pcoTFileLimit)
	}
	buf := make([]byte, max(int(st.Size), 0)+1)
	n := 0
	for {
		if n == len(buf) {
			if n > pcoTFileLimit {
				return nil, fmt.Errorf("larger than %d bytes", pcoTFileLimit)
			}
			extra := min(max(len(buf), 512), pcoTFileLimit+1-n)
			buf = append(buf, make([]byte, extra)...)
		}
		m, err := unix.Pread(fd, buf[n:], int64(n))
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if m == 0 {
			break
		}
		n += m
	}
	if n > pcoTFileLimit {
		return nil, fmt.Errorf("larger than %d bytes", pcoTFileLimit)
	}
	return buf[:n], nil
}

// pcoTCreateExecutable creates the executable name in dirfd as pcoTCreate does and closes it, so that nothing holds it
// open for writing when it is run; it returns the identity the file had when the row created it.
func pcoTCreateExecutable(dirfd int, name, script string) (ladTIdentity, error) {
	h, err := pcoTCreate(dirfd, name, []byte(script), 0o700)
	if err != nil {
		return ladTIdentity{}, err
	}
	return h.id, unix.Close(h.fd)
}

// pcoTMakePipe creates the named pipe name in the row directory, which rowFD holds, and opens one end of it per
// flags. The directory has no x/sys/unix mkfifoat on darwin, so the pipe is created by its path under the row
// directory, which nothing under test touches, and then checked through rowFD.
func pcoTMakePipe(rowPath string, rowFD int, name string) error {
	if err := unix.Mkfifo(filepath.Join(rowPath, name), 0o600); err != nil {
		return fmt.Errorf("create the pipe %s: %w", name, err)
	}
	var st unix.Stat_t
	if err := unix.Fstatat(rowFD, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("look up the pipe %s: %w", name, err)
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFIFO {
		return fmt.Errorf("%s is not the pipe the row created", name)
	}
	return nil
}

// pcoTOpenPipe opens the row's pipe name in rowFD with flags; no process the row starts inherits the descriptor.
func pcoTOpenPipe(rowFD int, name string, flags int) (int, error) {
	fd, err := unix.Openat(rowFD, name, flags|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("open the pipe %s: %w", name, err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("examine the pipe %s: %w", name, err)
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFIFO {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("%s is not the pipe the row created", name)
	}
	return fd, nil
}

// pcoTHeldWriter creates the pipe name and returns a held write end of it, so that a fixture's open for reading never
// waits, and the fixture's read ends only when the row closes that end.
func pcoTHeldWriter(rowPath string, rowFD int, name string) (int, error) {
	if err := pcoTMakePipe(rowPath, rowFD, name); err != nil {
		return -1, err
	}
	reader, err := pcoTOpenPipe(rowFD, name, unix.O_RDONLY)
	if err != nil {
		return -1, err
	}
	writer, err := pcoTOpenPipe(rowFD, name, unix.O_WRONLY)
	if closeErr := unix.Close(reader); err == nil && closeErr != nil {
		_ = unix.Close(writer)
		return -1, closeErr
	}
	return writer, err
}

// errPcoTReplaced reports that a name no longer refers to the file the row created and holds.
var errPcoTReplaced = errors.New("no longer the file the row created")

// read reads the held file, after checking that name in dirfd is still that file.
func (h pcoTHeld) read(dirfd int, name string) ([]byte, error) {
	var st unix.Stat_t
	if err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, fmt.Errorf("look up %s: %w", name, err)
	}
	if ladTIdentityOf(&st) != h.id {
		return nil, fmt.Errorf("%s: %w", name, errPcoTReplaced)
	}
	return pcoTReadFD(h.fd)
}

// pcoTLookup reads the entry name of dirfd, which the code under test may have created: "absent" when it does not
// exist, "directory" for a directory, "file" with its content for a regular file whose identity did not change
// between the lookup and the open. Any other answer is an error.
func pcoTLookup(dirfd int, name string) (string, []byte, error) {
	var st unix.Stat_t
	err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	switch {
	case errors.Is(err, unix.ENOENT):
		return "absent", nil, nil
	case err != nil:
		return "", nil, fmt.Errorf("look up %s: %w", name, err)
	case uint32(st.Mode)&unix.S_IFMT == unix.S_IFDIR:
		return "directory", nil, nil
	case uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG:
		return "", nil, fmt.Errorf("%s is neither a regular file nor a directory", name)
	}
	fd, err := unix.Openat(dirfd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", nil, fmt.Errorf("open %s: %w", name, err)
	}
	defer func() { _ = unix.Close(fd) }()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		return "", nil, err
	}
	if ladTIdentityOf(&opened) != ladTIdentityOf(&st) {
		return "", nil, fmt.Errorf("%s was replaced while the row looked it up", name)
	}
	data, err := pcoTReadFD(fd)
	return "file", data, err
}

// pcoTClosed reports whether ch is closed, without waiting.
func pcoTClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// pcoTAwait waits for ch to close, at most d or until abort closes, and reports whether it closed. A close that is
// ready when the bound passes is used.
func pcoTAwait(ch, abort <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-abort:
	case <-timer.C:
	}
	return pcoTClosed(ch)
}

// pcoTScenario is one row's setup and procedure. direct marks a row that calls Start itself, outside the monitor. run
// samples into its own observation, which nothing else reads, and publishes each assertion through rig.finalize.
type pcoTScenario struct {
	env        []string
	version    pcoTVersion
	ignoreTerm bool
	direct     bool
	run        func(ctx context.Context, rig *pcoTRig, obs *pcoTObservation)
}

// pcoTScenarios are the row processes' procedures, by the name the launcher passes.
var pcoTScenarios = map[string]pcoTScenario{
	"publish":                  {version: pcoTVersionGood, run: pcoTPublish},
	"compression-set-empty":    {env: append(slices.Clone(pcoTEnv), "CCP_CODEX_REQUEST_COMPRESSION="), version: pcoTVersionGood, run: pcoTCompression},
	"version-fails":            {version: pcoTVersionFails, run: pcoTUnknownVersion},
	"version-none":             {version: pcoTVersionNoneXY, run: pcoTUnknownVersion},
	"exit-before-result":       {version: pcoTVersionGood, run: pcoTExitBeforeResult},
	"publication-refused":      {version: pcoTVersionGood, run: pcoTPublicationRefused},
	"publication-mirror-fails": {version: pcoTVersionGood, run: pcoTPublicationMirrorFails},
	"exit-after-result":        {version: pcoTVersionGood, run: pcoTExitAfterResult},
	"waiter-leaves":            {version: pcoTVersionGood, run: pcoTWaiterLeaves},
	"stop-during-publication":  {version: pcoTVersionGood, run: pcoTStopDuringPublication},
	"stop-and-rollback":        {version: pcoTVersionGood, ignoreTerm: true, run: pcoTStopAndRollback},
	"tracked-stop":             {version: pcoTVersionGood, run: pcoTTrackedStop},
	"caller-leaves":            {version: pcoTVersionGood, ignoreTerm: true, run: pcoTCallerLeaves},
	"tracked-mismatch":         {version: pcoTVersionGood, run: pcoTTrackedMismatch},
	"tracked-store-replaced":   {version: pcoTVersionGood, run: pcoTTrackedStoreReplaced},
	"adoption-busy":            {version: pcoTVersionGood, direct: true, run: pcoTAdoptionBusy},
	"pid-reused":               {version: pcoTVersionGood, run: pcoTPidReused},
	"recorded-other-pid":       {version: pcoTVersionGood, run: pcoTRecordedOtherPID},
	"delivery-withheld":        {version: pcoTVersionGood, ignoreTerm: true, direct: true, run: pcoTDeliveryWithheld},
	"close-idle":               {version: pcoTVersionGood, direct: true, run: pcoTCloseIdle},
	"close-while-starting":     {version: pcoTVersionGood, direct: true, run: pcoTCloseWhileStarting},
}

// pcoTRig is one row process's fixture and the owner under test.
type pcoTRig struct {
	root, state, bin string
	// binID is the stand-in's identity, saved when the row created it.
	binID          ladTIdentity
	port           uint16
	portFD         int
	rowFD, stateFD int
	logsFD         int
	log, journal   pcoTHeld
	readyR, readyW int
	releaseW       int
	releaseOnce    sync.Once
	direct         bool
	s              *shim
	p              *proxyOwner
	o              proxyrecovery.Options
	m              *proxyrecovery.Monitor
	readyMu        sync.Mutex
	readySeen      int
	// abort releases every hold of the row when the row finishes.
	abort chan struct{}

	// onPublication, onExit and onStarting are the scenario's actions at the owner's hooks; set before anything
	// starts.
	onPublication func(phase proxyPublicationPhase, pid int, committed bool, err error)
	onExit        func(pid int)
	onStarting    func()

	mu sync.Mutex
	// runs are the lifetimes the row captured, by pid; tracked is the pid of the first one.
	runs    map[int]*proxyRun
	tracked int
	// committed is the record the tracked child committed, and replacement the row's replacement, once known.
	committed, replacement *procinfo.Record
	problems               []string
	violations             []string
	notes                  []string
	// published holds the values of the assertions finalized COMPARED, and assertions the final disposition of every
	// finalized assertion; only finalize writes them.
	published  pcoTObservation
	assertions map[string]pcoTDisposition
}

// problem records a fixture problem of the row.
func (r *pcoTRig) problem(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.problems = append(r.problems, fmt.Sprintf(format, args...))
}

// violation records a defect of the code under test that the row measured on its own.
func (r *pcoTRig) violation(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.violations = append(r.violations, fmt.Sprintf(format, args...))
}

// finalize is the only way into the row's snapshot. A scenario calls it once per assertion, after that assertion's
// own witness check has finished, with the measured value and the final disposition together: missing is "" for an
// assertion that is COMPARED, and otherwise names the witness it lacks, so that it is NOT COMPARED and its value is
// kept for the report only. Both are published at once under the row's lock, so a snapshot taken at any moment holds
// final dispositions only.
func (r *pcoTRig) finalize(name string, value any, missing string) {
	measured, err := json.Marshal(value)
	if err != nil {
		measured = []byte("unencodable: " + err.Error())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, done := r.assertions[name]; done {
		r.problems = append(r.problems, fmt.Sprintf("the assertion %s was finalized twice", name))
		return
	}
	if missing != "" {
		r.assertions[name] = pcoTDisposition{Missing: missing, Measured: string(measured)}
		return
	}
	field, v := reflect.ValueOf(&r.published).Elem().FieldByName(name), reflect.ValueOf(value)
	if !field.IsValid() || !v.IsValid() || !v.Type().AssignableTo(field.Type()) {
		r.problems = append(r.problems, fmt.Sprintf("the assertion %s was finalized with a %T", name, value))
		return
	}
	field.Set(v)
	r.assertions[name] = pcoTDisposition{Compared: true}
}

// pcoTMissing joins the witnesses an assertion lacks; "" means it lacks none.
func pcoTMissing(reasons ...string) string {
	var missing []string
	for _, reason := range reasons {
		if reason != "" {
			missing = append(missing, reason)
		}
	}
	return strings.Join(missing, "; ")
}

// pcoTReadFailed names the missing witness of an assertion whose inspection of what failed with err, or "" when the
// inspection succeeded.
func pcoTReadFailed(what string, err error) string {
	if err == nil {
		return ""
	}
	return fmt.Sprintf("%s could not be inspected: %v", what, err)
}

// pcoTHoldEnded confirms a held-state assertion after its sample: it returns "" when the entered hold had not ended at
// the check (end is ""), and otherwise the missing witness, naming what ended the hold. It never waits for the
// release, so a later end of the hold does not undo a confirmed sample.
func pcoTHoldEnded(end, what string) string {
	if end == "" {
		return ""
	}
	return fmt.Sprintf("the hold was ended by its %s before %s was confirmed inside it", end, what)
}

// note records a fact the row logs without a verdict.
func (r *pcoTRig) note(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notes = append(r.notes, fmt.Sprintf(format, args...))
}

// guard runs f, which calls the owner under test, and records a panic of it as a problem.
func (r *pcoTRig) guard(what string, f func()) {
	defer func() {
		if v := recover(); v != nil {
			r.problem("%s panicked: %v", what, v)
		}
	}()
	f()
}

// capture records the registered lifetime of pid, read from the owner's own snapshot while it is registered.
func (r *pcoTRig) capture(pid int) {
	for _, run := range r.p.snapshot() {
		if run.child.pid != pid {
			continue
		}
		r.mu.Lock()
		if _, ok := r.runs[pid]; !ok {
			r.runs[pid] = run
		}
		if r.tracked == 0 {
			r.tracked = pid
		}
		r.mu.Unlock()
		return
	}
	r.problem("no registered lifetime has pid %d when the owner reports it", pid)
}

// run returns the captured lifetime of the tracked child, or nil after recording a problem.
func (r *pcoTRig) run() *proxyRun {
	r.mu.Lock()
	defer r.mu.Unlock()
	if run := r.runs[r.tracked]; run != nil {
		return run
	}
	r.problems = append(r.problems, "no lifetime of the tracked child was captured")
	return nil
}

// tick runs one recovery tick through the monitor, finalizes Started from it and returns the pid it reports as
// started. A tick that failed establishes nothing about a start.
func (r *pcoTRig) tick(ctx context.Context, obs *pcoTObservation) int {
	ctx, cancel := context.WithTimeout(ctx, pcoTWait)
	defer cancel()
	res, err := r.m.Recover(ctx)
	if err != nil {
		r.problem("Recover returned %v", err)
		r.finalize("Started", obs.Started, fmt.Sprintf("Recover returned %v, so whether it started a child was not established", err))
		return 0
	}
	obs.Started = res.PID > 0
	r.finalize("Started", obs.Started, "")
	return res.PID
}

// waitReady waits until stand-ins have reported ready n times in all through the row's ready pipe: each has then
// written what it received to its output, set its SIGTERM disposition and opened the release pipe. It records a
// problem and reports false when that does not happen within pcoTWait.
func (r *pcoTRig) waitReady(n int) bool {
	r.readyMu.Lock()
	defer r.readyMu.Unlock()
	deadline := time.Now().Add(pcoTWait)
	buf := make([]byte, 64)
	for r.readySeen < n {
		left := time.Until(deadline)
		if left <= 0 || pcoTClosed(r.abort) {
			r.problem("the stand-in did not report ready %d time(s) within %v", n, pcoTWait)
			return false
		}
		fds := []unix.PollFd{{Fd: int32(r.readyR), Events: unix.POLLIN}}
		if _, err := unix.Poll(fds, int(min(left, 100*time.Millisecond)/time.Millisecond)+1); err != nil && !errors.Is(err, unix.EINTR) {
			r.problem("wait on the ready pipe: %v", err)
			return false
		}
		m, err := unix.Read(r.readyR, buf)
		switch {
		case errors.Is(err, unix.EAGAIN), errors.Is(err, unix.EINTR):
			continue
		case err != nil:
			r.problem("read the ready pipe: %v", err)
			return false
		case m == 0:
			r.problem("the ready pipe ended although the row holds its write end")
			return false
		}
		r.readySeen += bytes.Count(buf[:m], []byte("\n"))
	}
	return true
}

// releaseStandIns ends the release pipe, so that every serving stand-in that reported ready exits with status 0.
func (r *pcoTRig) releaseStandIns() {
	r.releaseOnce.Do(func() {
		if err := unix.Close(r.releaseW); err != nil {
			r.problem("close the release pipe: %v", err)
		}
	})
}

// readRecord returns the authoritative pid record entry: its classification and, for a regular file, the record, or
// the error that kept the entry from being inspected. "other" is a regular file that is not a record.
func (r *pcoTRig) readRecord() (string, procinfo.Record, error) {
	kind, data, err := pcoTLookup(r.stateFD, "proxy.pid.json")
	if err != nil {
		return "", procinfo.Record{}, err
	}
	if kind != "file" {
		return kind, procinfo.Record{}, nil
	}
	var rec procinfo.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return "other", procinfo.Record{}, nil
	}
	return "file", rec, nil
}

// recordState classifies the authoritative pid record against the records the row knows. It returns, instead, the
// missing witness when the entry could not be inspected; an entry inspected and found absent is measured.
func (r *pcoTRig) recordState() (string, string) {
	kind, rec, err := r.readRecord()
	if err != nil {
		return "", pcoTReadFailed("the pid record", err)
	}
	if kind != "file" {
		return kind, ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.committed != nil && rec == *r.committed:
		return "committed", ""
	case r.replacement != nil && rec == *r.replacement:
		return "replacement", ""
	}
	return "other", ""
}

// keepCommitted reads the tracked child's committed record and keeps it; it records a problem when there is none.
func (r *pcoTRig) keepCommitted() (procinfo.Record, bool) {
	kind, rec, err := r.readRecord()
	if err != nil || kind != "file" {
		r.problem("the tracked child's record is %q (%v), not a committed record", kind, err)
		return procinfo.Record{}, false
	}
	r.mu.Lock()
	r.committed = &rec
	r.mu.Unlock()
	return rec, true
}

// replaceRecord publishes, in the row's own state root, a replacement of the tracked child's record made by change,
// and keeps it.
func (r *pcoTRig) replaceRecord(ctx context.Context, rec procinfo.Record, change func(*procinfo.Record)) bool {
	change(&rec)
	if ok, err := (ownership.Store{Root: r.state}).PublishContext(ctx, "proxy", rec); !ok || err != nil {
		r.problem("publish the replacement: %v, %v", ok, err)
		return false
	}
	r.mu.Lock()
	r.replacement = &rec
	r.mu.Unlock()
	return true
}

// events reads the journal through the held file and returns its proxy-started and proxy-exit records and every
// record that lacks the supervisor's component, pid or start time, or the error that kept the journal from being read.
func (r *pcoTRig) events() ([]pcoTEvent, []string, error) {
	data, err := r.journal.read(r.logsFD, "lifecycle.jsonl")
	if err != nil {
		return nil, nil, err
	}
	r.mu.Lock()
	tracked := r.tracked
	r.mu.Unlock()
	var events []pcoTEvent
	var metadata []string
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil {
			metadata = append(metadata, "an undecodable journal line: "+string(line))
			continue
		}
		name, _ := rec["event"].(string)
		if rec["component"] != "supervisor" || rec["pid"] != float64(os.Getpid()) || rec["startedAt"] != r.s.startedAt {
			metadata = append(metadata, fmt.Sprintf("%s: component %v, pid %v, startedAt %v", name, rec["component"], rec["pid"], rec["startedAt"]))
		}
		if name != "proxy-started" && name != "proxy-exit" {
			continue
		}
		ev := pcoTEvent{Name: name, Child: "other"}
		if child, ok := rec["child"].(map[string]any); ok && child["component"] == "proxy" && child["pid"] == float64(tracked) {
			ev.Child = "tracked"
		}
		if name == "proxy-exit" {
			ev.ExitCode, ev.Signal = pcoTSpelling(rec, "exitCode"), pcoTSpelling(rec, "signal")
		}
		events = append(events, ev)
	}
	return events, metadata, nil
}

// finalizeJournal reads the journal once and finalizes Events and Metadata from that read.
func (r *pcoTRig) finalizeJournal(obs *pcoTObservation) {
	var err error
	obs.Events, obs.Metadata, err = r.events()
	missing := pcoTReadFailed("the journal", err)
	r.finalize("Events", obs.Events, missing)
	r.finalize("Metadata", obs.Metadata, missing)
}

// pcoTSpelling is the JSON spelling of rec's field name, or "absent".
func pcoTSpelling(rec map[string]any, name string) string {
	v, ok := rec[name]
	if !ok {
		return "absent"
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "unencodable"
	}
	return string(b)
}

// logAfterPrefix is what was appended to the proxy log after the row's prefix, with the row's port spelled <port>, and
// the missing witness when the log could not be read or the stand-in never reported ready. A stand-in reports ready
// only after writing what it received; one that refused to serve wrote its refusal and exited without reporting, and
// that refusal, once read, is measured.
func (r *pcoTRig) logAfterPrefix() (string, string) {
	ready := r.waitReady(1)
	data, err := r.log.read(r.logsFD, "proxy.log")
	if err != nil {
		return "", pcoTReadFailed("the proxy log", err)
	}
	rest, ok := strings.CutPrefix(string(data), pcoTLogPrefix)
	if !ok {
		return "the row's prefix is gone: " + string(data), ""
	}
	got := strings.ReplaceAll(rest, "PORT="+strconv.Itoa(int(r.port))+"\n", "PORT=<port>\n")
	if !ready && !strings.Contains(got, pcoTRefusedLine) {
		return got, "the stand-in never reported ready, so what it received may not have been written"
	}
	return got, ""
}

// fields reduces a published record to what the rows compare. The launch file is compared with the identity the row
// saved when it created the stand-in, never with a name looked up after the start.
func (r *pcoTRig) fields(rec procinfo.Record, pid int) *pcoTFields {
	return &pcoTFields{
		Role: rec.Role, Command: strings.ReplaceAll(rec.Command, r.root, "<root>"), Version: rec.Version,
		ChildPID: pid > 0 && rec.PID == pid, RowPort: rec.Port == r.port, StateRoot: rec.StateRoot == r.state,
		LaunchFile: rec.Image == procinfo.Image{Path: r.bin, Device: r.binID.dev, Inode: r.binID.ino},
		Token:      rec.StartToken != "", Generation: rec.Generation != "", Valid: rec.Validate(r.state) == nil,
	}
}

// pcoTStopResult names the result of a stop call.
func pcoTStopResult(err error) string {
	switch {
	case err == nil:
		return "nil"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, errTrackedProxyMismatch):
		return "mismatch"
	case errors.Is(err, errProxyAdoptionBusy):
		return "busy"
	}
	return "failed"
}

// pcoTAttempts returns the tracked lifetime's signal attempts, nil for none.
func pcoTAttempts(run *proxyRun) []string {
	if a := run.signalAttempts(); len(a) > 0 {
		return a
	}
	return nil
}

// awaitAttempt waits until the owner attempted sig on run and returns when the row saw it.
func (r *pcoTRig) awaitAttempt(run *proxyRun, sig string) (time.Time, bool) {
	bound := time.NewTimer(pcoTWait)
	defer bound.Stop()
	for {
		if slices.Contains(run.signalAttempts(), sig) {
			return time.Now(), true
		}
		select {
		case <-time.After(pcoTPoll):
			continue
		case <-bound.C:
		case <-r.abort:
		}
		// An attempt that is there when the bound passes is used.
		if slices.Contains(run.signalAttempts(), sig) {
			return time.Now(), true
		}
		r.problem("the owner did not attempt %s within %v", sig, pcoTWait)
		return time.Time{}, false
	}
}

// pcoTDeadlines measures the escalation's stored kill and expiry, read under its dispatch lock, against the times the
// row sampled before it asked for the stop and after it saw the first signal: the escalation began between the two, so
// its kill is due three seconds after a time in that interval and its expiry three seconds after its kill. Missing,
// wrongly spaced or out-of-bracket deadlines are measured defects at any bracket width and are returned with no missing
// witness. A placement inside the bracket is pcoTDeadlinesKept; it lacks a witness only when the bracket is too wide to
// tell a deadline one second off from the due one. These are the stored fields only; when the kill and the failure
// actually happen is not observable through the owner's seams.
func pcoTDeadlines(run *proxyRun, before, seen time.Time) (string, string) {
	run.dispatch.Lock()
	killAt, expiresAt := run.killAt, run.expiresAt
	run.dispatch.Unlock()
	switch {
	case killAt.IsZero() || expiresAt.IsZero():
		return "not stored", ""
	case expiresAt.Sub(killAt) != pcoTKillDelay:
		return fmt.Sprintf("expiry %v after the kill", expiresAt.Sub(killAt)), ""
	case killAt.Before(before.Add(pcoTKillDelay)) || killAt.After(seen.Add(pcoTKillDelay)):
		return fmt.Sprintf("kill %v after the stop was asked for, %v after the first signal was seen", killAt.Sub(before), killAt.Sub(seen)), ""
	}
	if width := seen.Sub(before); width >= pcoTBracketLimit {
		return pcoTDeadlinesKept, fmt.Sprintf("the escalation's start is bracketed only within %v, too wide to tell a deadline one second off", width)
	}
	return pcoTDeadlinesKept, ""
}

// pcoTOutcome reads a lifetime's latched escalation outcome.
func pcoTOutcome(run *proxyRun) string {
	run.dispatch.Lock()
	defer run.dispatch.Unlock()
	switch run.outcome {
	case proxyNotStopping:
		return "not-stopping"
	case proxyStopping:
		return "stopping"
	case proxyStopped:
		return "stopped"
	case proxyStopFailed:
		return "failed"
	}
	return "invalid"
}

// pcoTEndedBy is how the tracked child ended, read from the state its owner reaped once done is closed.
func pcoTEndedBy(run *proxyRun) string {
	if !pcoTClosed(run.child.done) {
		return "not delivered"
	}
	ps := run.child.cmd.ProcessState
	if ps == nil {
		return "no reaped state"
	}
	ws, ok := ps.Sys().(syscall.WaitStatus)
	switch {
	case !ok:
		return "unknown"
	case ws.Signaled():
		return unix.SignalName(ws.Signal())
	}
	return "exit " + strconv.Itoa(ws.ExitStatus())
}

// pcoTKillCase decides the KILL case of the tracked lifetime from its two witnesses, once obs holds the trace and
// EndedBy: the owner's SIGKILL attempt in the trace and the reaped SIGKILL status. It returns "" when both are present.
// Otherwise it returns the missing witness, reporting each as present, absent or unobserved, for every assertion that
// depends on the KILL case: an attempted KILL need not cause death, and a SIGKILL wait status does not identify its
// sender, so neither one alone is a verdict.
func pcoTKillCase(obs *pcoTObservation, f pcoTFinal) string {
	trace := "unobserved"
	switch {
	case slices.Contains(obs.Attempts, "SIGKILL"):
		trace = "present"
	case f.cleanup == "":
		trace = "absent"
	}
	status := "unobserved"
	switch obs.EndedBy {
	case "SIGKILL":
		status = "present"
	case "", "not delivered", "no reaped state", "unknown":
	default:
		status = "absent"
	}
	if trace == "present" && status == "present" {
		return ""
	}
	return fmt.Sprintf("the KILL case: the owner's SIGKILL attempt in the trace is %s and the reaped SIGKILL status is %s (ended by %q)", trace, status, obs.EndedBy)
}

// repeatedAttempts records a signal the owner attempted more than once on one lifetime: its one escalation attempts
// each signal at most once, whatever else the row observed.
func (r *pcoTRig) repeatedAttempts(attempts []string) {
	for i, sig := range attempts {
		if slices.Contains(attempts[:i], sig) {
			r.violation("the owner attempted %s more than once on one lifetime: %v", sig, attempts)
			return
		}
	}
}

// signalsAgainstTrace compares, once the final trace is established, the owner's recorded last signal with that trace
// and the trace at the delivery hook with it: an attempt after the delivery hook, or a last signal other than the
// trace's last attempt, is a defect whatever the KILL case. Both samples were taken before it is called.
func (r *pcoTRig) signalsAgainstTrace(obs *pcoTObservation, f pcoTFinal) {
	if f.cleanup != "" {
		return
	}
	last := ""
	if n := len(obs.Attempts); n > 0 {
		last = obs.Attempts[n-1]
	}
	if obs.LastSignal != last {
		r.violation("the owner's last signal %q is not the last attempt of its trace %v", obs.LastSignal, obs.Attempts)
	}
	if !slices.Equal(obs.AttemptsAtDelivery, obs.Attempts) {
		r.violation("the owner attempted signals after the delivery hook: %v at the hook, %v at the end", obs.AttemptsAtDelivery, obs.Attempts)
	}
}

// pcoTFinal is what settle established about the tracked lifetime's final state. cleanup, journal and record are ""
// when their witness holds: the lifetime's cleanup was joined, the journal was read, the pid record was inspected.
// Otherwise each names the witness that failed.
type pcoTFinal struct {
	run                      *proxyRun
	cleanup, journal, record string
}

// settle waits for the tracked lifetime's cleanup and samples its final state into the scenario's private
// observation. It publishes nothing; finalizeFinal does, with the witnesses settle returns. It reports false when no
// lifetime of the tracked child was captured.
func (r *pcoTRig) settle(obs *pcoTObservation) (pcoTFinal, bool) {
	run := r.run()
	if run == nil {
		return pcoTFinal{}, false
	}
	f := pcoTFinal{run: run}
	if !pcoTAwait(run.child.cleaned, r.abort, pcoTWait) {
		f.cleanup = fmt.Sprintf("the tracked lifetime's cleanup did not finish within %v, so its final state was not established", pcoTWait)
	}
	obs.ChildEnded = pcoTClosed(run.child.done)
	obs.Attempts = pcoTAttempts(run)
	r.repeatedAttempts(obs.Attempts)
	var err error
	obs.Events, obs.Metadata, err = r.events()
	f.journal = pcoTReadFailed("the journal", err)
	obs.Record, f.record = r.recordState()
	return f, true
}

// finalizeFinal finalizes the final-state assertions settle sampled. Each is COMPARED only when the cleanup was joined,
// its own read succeeded and extra names no further witness it lacks.
func (r *pcoTRig) finalizeFinal(obs *pcoTObservation, f pcoTFinal, extra map[string]string) {
	r.finalize("ChildEnded", obs.ChildEnded, pcoTMissing(f.cleanup, extra["ChildEnded"]))
	r.finalize("Attempts", obs.Attempts, pcoTMissing(f.cleanup, extra["Attempts"]))
	r.finalize("Events", obs.Events, pcoTMissing(f.cleanup, f.journal, extra["Events"]))
	r.finalize("Metadata", obs.Metadata, pcoTMissing(f.cleanup, f.journal, extra["Metadata"]))
	r.finalize("Record", obs.Record, pcoTMissing(f.cleanup, f.record, extra["Record"]))
}

// settleAll settles the tracked lifetime and finalizes its final state with no further witness.
func (r *pcoTRig) settleAll(obs *pcoTObservation) {
	if f, ok := r.settle(obs); ok {
		r.finalizeFinal(obs, f, nil)
	}
}

// trackPublished makes the row track the child whose publication's result is fixed: the journal's events are
// classified against that child's process number, which the row learns there, before the monitor journals its
// proxy-started.
func (r *pcoTRig) trackPublished() {
	r.onPublication = func(phase proxyPublicationPhase, pid int, _ bool, _ error) {
		if phase == proxyPublicationFixed {
			r.capture(pid)
		}
	}
}

// pcoTPublish starts a proxy through the monitor and reads what the start published and what the stand-in received.
func pcoTPublish(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	rig.trackPublished()
	pid := rig.tick(ctx, obs)
	kind, rec, err := rig.readRecord()
	if kind == "file" {
		obs.Fields = rig.fields(rec, pid)
	}
	rig.finalize("Fields", obs.Fields, pcoTReadFailed("the pid record", err))
	kind, data, err := pcoTLookup(rig.stateFD, "proxy-serving-version.txt")
	obs.ServingVersion = kind
	if kind == "file" {
		obs.ServingVersion = string(data)
	}
	rig.finalize("ServingVersion", obs.ServingVersion, pcoTReadFailed("the serving-version file", err))
	var missing string
	obs.Log, missing = rig.logAfterPrefix()
	rig.finalize("Log", obs.Log, missing)
	rig.finalizeJournal(obs)
}

// pcoTCompression starts a proxy and reads what it received in its environment.
func pcoTCompression(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	rig.trackPublished()
	rig.tick(ctx, obs)
	var missing string
	obs.Log, missing = rig.logAfterPrefix()
	rig.finalize("Log", obs.Log, missing)
	rig.finalizeJournal(obs)
}

// pcoTUnknownVersion plants an earlier serving-version file, starts a proxy whose version is unavailable, and reads
// the record and the file. A file removed or replaced is measured; a read that failed otherwise is not.
func pcoTUnknownVersion(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	earlier := []byte("0.9.9\n")
	held, err := pcoTCreate(rig.stateFD, "proxy-serving-version.txt", earlier, 0o644)
	if err != nil {
		rig.problem("plant the serving-version file: %v", err)
		return
	}
	rig.trackPublished()
	pid := rig.tick(ctx, obs)
	kind, rec, err := rig.readRecord()
	if kind == "file" {
		obs.Fields = rig.fields(rec, pid)
	}
	rig.finalize("Fields", obs.Fields, pcoTReadFailed("the pid record", err))
	data, err := held.read(rig.stateFD, "proxy-serving-version.txt")
	missing := ""
	switch {
	case errors.Is(err, unix.ENOENT):
		obs.ServingVersion = "changed: removed"
	case errors.Is(err, errPcoTReplaced):
		obs.ServingVersion = "changed: replaced"
	case err != nil:
		missing = pcoTReadFailed("the serving-version file", err)
	case !bytes.Equal(data, earlier):
		obs.ServingVersion = "changed: " + string(data)
	default:
		obs.ServingVersion = "kept"
	}
	rig.finalize("ServingVersion", obs.ServingVersion, missing)
	rig.finalizeJournal(obs)
}

// releaseAndAwaitExit releases the ready stand-in and waits until its exit was delivered.
func (r *pcoTRig) releaseAndAwaitExit(when string) {
	run := r.run()
	if run == nil || !r.waitReady(1) {
		return
	}
	r.releaseStandIns()
	if !pcoTAwait(run.child.done, r.abort, pcoTWait) {
		r.problem("the released child's exit was not delivered %s", when)
	}
}

// pcoTExitBeforeResult releases the child while its publication is held before its result, and keeps it held until
// the child's exit was delivered.
func pcoTExitBeforeResult(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	rig.onPublication = func(phase proxyPublicationPhase, pid int, committed bool, _ error) {
		if phase != proxyPublicationReturning {
			return
		}
		rig.capture(pid)
		if !committed {
			rig.problem("the publication did not commit")
		}
		rig.releaseAndAwaitExit("while its publication was held")
	}
	rig.tick(ctx, obs)
	rig.settleAll(obs)
}

// pcoTPublicationRefused plants a directory at the record path, so the publication cannot commit.
func pcoTPublicationRefused(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	if err := unix.Mkdirat(rig.stateFD, "proxy.pid.json", 0o700); err != nil {
		rig.problem("plant the directory: %v", err)
		return
	}
	rig.onPublication = func(phase proxyPublicationPhase, pid int, committed bool, _ error) {
		if phase != proxyPublicationReturning {
			return
		}
		rig.capture(pid)
		if committed {
			rig.problem("the publication committed over a directory")
		}
	}
	rig.tick(ctx, obs)
	if run := rig.run(); run != nil && !pcoTAwait(run.child.done, rig.abort, pcoTWait) {
		rig.problem("the child of the rolled back start did not exit within %v", pcoTWait)
	}
	rig.settleAll(obs)
}

// pcoTPublicationMirrorFails plants a directory at the record's decimal mirror, so the publication commits the record
// and then fails.
func pcoTPublicationMirrorFails(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	if err := unix.Mkdirat(rig.stateFD, "proxy.pid", 0o700); err != nil {
		rig.problem("plant the directory: %v", err)
		return
	}
	rig.onPublication = func(phase proxyPublicationPhase, pid int, committed bool, err error) {
		if phase != proxyPublicationReturning {
			return
		}
		rig.capture(pid)
		if !committed || err == nil {
			rig.problem("the publication did not commit with an error: committed %v, error %v", committed, err)
		}
	}
	rig.tick(ctx, obs)
	if run := rig.run(); run != nil && !pcoTAwait(run.child.done, rig.abort, pcoTWait) {
		rig.problem("the child of the rolled back start did not exit within %v", pcoTWait)
	}
	rig.settleAll(obs)
}

// pcoTReleaseAtFixed releases the child once its publication's result is fixed, before Start returns, and keeps the
// start there until the child's exit was delivered. waiter, when set, runs at the fixed result first.
func pcoTReleaseAtFixed(rig *pcoTRig, waiter func()) {
	rig.onPublication = func(phase proxyPublicationPhase, pid int, committed bool, _ error) {
		if phase != proxyPublicationFixed {
			return
		}
		rig.capture(pid)
		if !committed {
			rig.problem("the publication did not commit")
		}
		rig.keepCommitted()
		if waiter != nil {
			waiter()
		}
		rig.releaseAndAwaitExit("after the publication's result was fixed")
	}
}

// pcoTExitAfterResult delivers the child's exit after its publication's result is fixed and before Start returns.
func pcoTExitAfterResult(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	pcoTReleaseAtFixed(rig, nil)
	rig.tick(ctx, obs)
	rig.settleAll(obs)
}

// pcoTWaiterLeaves does what pcoTExitAfterResult does, with the only Recover waiter leaving while the start is held.
func pcoTWaiterLeaves(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	waiterCtx, leave := context.WithCancel(ctx)
	defer leave()
	returned := make(chan error, 1)
	// left and leftMissing are written at the fixed result before seen closes, and read only after it closed.
	var left bool
	var leftMissing string
	seen := make(chan struct{})
	pcoTReleaseAtFixed(rig, func() {
		defer close(seen)
		leave()
		timer := time.NewTimer(pcoTWait)
		defer timer.Stop()
		select {
		case err := <-returned:
			left = errors.Is(err, context.Canceled)
		case <-timer.C:
			rig.problem("the Recover waiter did not return within %v of its cancellation", pcoTWait)
			leftMissing = fmt.Sprintf("the Recover waiter did not return within %v of its cancellation", pcoTWait)
		}
	})
	go func() {
		_, err := rig.m.Recover(waiterCtx)
		returned <- err
	}()
	if !pcoTAwait(seen, rig.abort, pcoTWait+pcoTWait) {
		rig.problem("the start was never held at its fixed publication result")
		return
	}
	// The tick goes on without a waiter; wait for the tracked child's cleanup and stop the monitor so its
	// background tick finishes every journal write before settle reads lifecycle.jsonl.
	if run := rig.run(); run != nil && pcoTAwait(run.child.cleaned, rig.abort, pcoTWait) {
		stopCtx, cancelStop := context.WithTimeout(ctx, pcoTWait)
		defer cancelStop()
		if err := rig.m.Stop(stopCtx); err != nil {
			rig.problem("stop the monitor after the waiter left: %v", err)
		}
	}
	rig.settleAll(obs)
	obs.WaiterLeft = left
	rig.finalize("WaiterLeft", obs.WaiterLeft, leftMissing)
}

// holdDelivery makes the owner's delivery hook of the tracked child close entered and wait for the returned release
// function, which the row calls once and which every path of the row calls before it returns. ended reports what
// actually ended the hold: "release" for the row's explicit release, "abort" or "watchdog", or "" while it holds.
func (r *pcoTRig) holdDelivery(atEntry func()) (entered <-chan struct{}, release func(), ended func() string) {
	in, out := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var mu sync.Mutex
	var end string
	r.onExit = func(int) {
		if atEntry != nil {
			atEntry()
		}
		close(in)
		watchdog := time.NewTimer(pcoTFinishBound)
		defer watchdog.Stop()
		var e string
		select {
		case <-out:
			e = "release"
		case <-r.abort:
			e = "abort"
		case <-watchdog.C:
			e = "watchdog"
		}
		mu.Lock()
		end = e
		mu.Unlock()
		if e != "release" {
			r.problem("the held delivery was ended by its %s, not released", e)
		}
	}
	return in, func() { once.Do(func() { close(out) }) }, func() string {
		mu.Lock()
		defer mu.Unlock()
		return end
	}
}

// pcoTStopDuringPublication stops the supervisor's preparation while a committed publication is held, then holds the
// child's delivery so that the row sees the record after the failed start while its cleanup cannot have run.
func pcoTStopDuringPublication(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	entered, release, ended := rig.holdDelivery(nil)
	defer release()
	rig.onPublication = func(phase proxyPublicationPhase, pid int, committed bool, _ error) {
		if phase != proxyPublicationFixed {
			return
		}
		rig.capture(pid)
		if !committed {
			rig.problem("the publication did not commit")
		}
		if _, ok := rig.keepCommitted(); ok {
			rig.s.cancelPreparation()
		}
	}
	rig.tick(ctx, obs)
	run := rig.run()
	if run == nil {
		return
	}
	if !pcoTAwait(entered, rig.abort, pcoTWait) {
		rig.problem("the rolled back child's delivery was never reached within %v", pcoTWait)
		return
	}
	// The exit task cannot run while the delivery is held: done is still open. The samples are taken, then confirmed
	// inside the entered hold, then finalized.
	var recordMissing string
	obs.RecordWhileHeld, recordMissing = rig.recordState()
	obs.DoneHeld = !pcoTClosed(run.child.done)
	held := pcoTHoldEnded(ended(), "the samples of the held delivery")
	rig.finalize("RecordWhileHeld", obs.RecordWhileHeld, pcoTMissing(held, recordMissing))
	rig.finalize("DoneHeld", obs.DoneHeld, held)
	release()
	rig.settleAll(obs)
}

// pcoTStopAndRollback starts a tracked stop of the committed record while the publication is held at its fixed
// result, waits until that stop's SIGTERM was attempted, and only then stops the preparation and leaves the hook. When
// the row sees the rollback begin, the first escalation must still be open with only its SIGTERM attempted.
func pcoTStopAndRollback(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	stopped := make(chan error, 1)
	asked, witnessed := make(chan struct{}), make(chan struct{})
	// overlap and overlapMissing are written by the rollback witness before it closes witnessed, and read only after.
	var overlap bool
	var overlapMissing string
	rig.onPublication = func(phase proxyPublicationPhase, pid int, committed bool, _ error) {
		if phase != proxyPublicationFixed {
			return
		}
		rig.capture(pid)
		if !committed {
			rig.problem("the publication did not commit")
		}
		rec, ok := rig.keepCommitted()
		run := rig.run()
		if !ok || run == nil || !rig.waitReady(1) {
			return
		}
		close(asked)
		go func() {
			stopCtx, cancel := context.WithTimeout(ctx, pcoTStopBound)
			defer cancel()
			stopped <- rig.o.StopOwned(stopCtx, rec)
		}()
		if _, ok := rig.awaitAttempt(run, "SIGTERM"); !ok {
			return
		}
		// The rollback closes noStart when it begins; what is true at that sighting is what overlapped it.
		go func() {
			defer close(witnessed)
			if !pcoTAwait(run.child.noStart, rig.abort, pcoTWait) {
				overlapMissing = fmt.Sprintf("the row did not see the rollback begin within %v, so the overlap was not witnessed", pcoTWait)
				return
			}
			if pcoTClosed(run.child.stopped) || !slices.Equal(run.signalAttempts(), []string{"SIGTERM"}) {
				overlapMissing = "the row saw the rollback begin only after the first escalation had ended or gone past its SIGTERM"
				return
			}
			overlap = true
		}()
		rig.s.cancelPreparation()
	}
	rig.tick(ctx, obs)
	switch {
	case !pcoTClosed(asked):
		rig.finalize("Overlap", obs.Overlap, "the tracked stop was never asked for, so no rollback could overlap it")
	case pcoTAwait(witnessed, rig.abort, pcoTWait):
		obs.Overlap = overlap
		rig.finalize("Overlap", obs.Overlap, overlapMissing)
	default:
		rig.finalize("Overlap", obs.Overlap, fmt.Sprintf("the rollback witness did not finish within %v, so the overlap was not witnessed", pcoTWait))
	}
	// The stop's result depends on the KILL case, so it stays private until settle has sampled both witnesses.
	stopMissing := "the tracked stop was never asked for"
	if pcoTClosed(asked) {
		timer := time.NewTimer(pcoTStopBound + pcoTWait)
		defer timer.Stop()
		select {
		case err := <-stopped:
			obs.StopResult, stopMissing = pcoTStopResult(err), ""
		case <-timer.C:
			stopMissing = fmt.Sprintf("the tracked stop did not return within %v", pcoTStopBound+pcoTWait)
		}
	}
	f, ok := rig.settle(obs)
	if !ok {
		rig.finalize("StopResult", obs.StopResult, pcoTMissing(stopMissing, "no lifetime was captured, so the KILL case was not decided"))
		return
	}
	obs.EndedBy = pcoTEndedBy(f.run)
	kill := pcoTKillCase(obs, f)
	rig.finalize("StopResult", obs.StopResult, pcoTMissing(stopMissing, kill))
	rig.finalize("EndedBy", obs.EndedBy, kill)
	rig.finalizeFinal(obs, f, map[string]string{"Attempts": kill, "Record": kill, "ChildEnded": kill})
}

// pcoTStartTracked starts a proxy through the monitor and keeps its committed record.
func pcoTStartTracked(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) (procinfo.Record, bool) {
	rig.trackPublished()
	rig.tick(ctx, obs)
	if !obs.Started {
		rig.problem("the start did not hand over a child")
		return procinfo.Record{}, false
	}
	return rig.keepCommitted()
}

// pcoTTrackedStop stops a running tracked child that honours SIGTERM.
func pcoTTrackedStop(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	rec, ok := pcoTStartTracked(ctx, rig, obs)
	if !ok {
		return
	}
	stopCtx, cancel := context.WithTimeout(ctx, pcoTStopBound)
	defer cancel()
	obs.StopResult = pcoTStopResult(rig.o.StopOwned(stopCtx, rec))
	rig.finalize("StopResult", obs.StopResult, "")
	rig.settleAll(obs)
}

// pcoTCallerLeaves stops a tracked child that ignores SIGTERM, with its delivery held, and cancels the caller once
// the SIGTERM was attempted. The caller's own goroutine captures its result and whether the escalation was still open
// right after the call, so a late receiver cannot change what was true when the caller returned.
func pcoTCallerLeaves(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	entered, release, _ := rig.holdDelivery(nil)
	defer release()
	rec, ok := pcoTStartTracked(ctx, rig, obs)
	if !ok || !rig.waitReady(1) {
		return
	}
	run := rig.run()
	if run == nil {
		return
	}
	callerCtx, leave := context.WithCancel(ctx)
	defer leave()
	returned := make(chan error, 1)
	before := time.Now()
	go func() { returned <- rig.o.StopOwned(callerCtx, rec) }()
	seen, ok := rig.awaitAttempt(run, "SIGTERM")
	if !ok {
		return
	}
	leave()
	// The caller is joined under a generous bound and its result is logged; the row does not infer when it returned.
	timer := time.NewTimer(pcoTWait)
	defer timer.Stop()
	select {
	case err := <-returned:
		rig.note("the cancelled stop caller returned %v", err)
		rig.dispatchAfterLeave(run, entered)
	case <-timer.C:
		rig.problem("the cancelled stop caller did not return within %v", pcoTWait)
	}
	release()
	var placement string
	obs.Deadlines, placement = pcoTDeadlines(run, before, seen)
	rig.finalize("Deadlines", obs.Deadlines, placement)
	if !pcoTAwait(run.child.stopped, rig.abort, pcoTWait) {
		rig.problem("the escalation did not end within %v after its caller left", pcoTWait)
	}
	f, ok := rig.settle(obs)
	if !ok {
		return
	}
	obs.EndedBy = pcoTEndedBy(run)
	kill := pcoTKillCase(obs, f)
	rig.finalize("EndedBy", obs.EndedBy, kill)
	rig.finalizeFinal(obs, f, map[string]string{"Attempts": kill, "Events": kill, "Record": kill, "ChildEnded": kill})
}

// dispatchAfterLeave notes, without a verdict, whether the lifetime's dispatch was open right after the leaving caller
// returned. A closed dispatch there is not attributable to the cancellation: an observed exit, a loss of ownership or
// the expiry may close it correctly before the delivery hook is reached.
func (r *pcoTRig) dispatchAfterLeave(run *proxyRun, delivered <-chan struct{}) {
	attempts := run.signalAttempts()
	run.dispatch.Lock()
	closed := run.dispatchClosed
	run.dispatch.Unlock()
	r.note("dispatch closed right after the caller left: %v (delivery reached %v, escalation ended %v, attempts %v)",
		closed, pcoTClosed(delivered), pcoTClosed(run.child.stopped), attempts)
}

// pcoTTrackedMismatch asks to stop the tracked process number with a record of another start token.
func pcoTTrackedMismatch(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	rec, ok := pcoTStartTracked(ctx, rig, obs)
	if !ok {
		return
	}
	run := rig.run()
	if run == nil {
		return
	}
	rec.StartToken = "pcot-another-start-token"
	stopCtx, cancel := context.WithTimeout(ctx, pcoTStopBound)
	defer cancel()
	obs.StopResult = pcoTStopResult(rig.o.StopOwned(stopCtx, rec))
	rig.finalize("StopResult", obs.StopResult, "")
	rig.finalizeRefused(obs, run)
}

// finalizeRefused finalizes what a refused tracked stop left: its trace, the child still running, the journal and the
// record.
func (r *pcoTRig) finalizeRefused(obs *pcoTObservation, run *proxyRun) {
	obs.Attempts = pcoTAttempts(run)
	r.finalize("Attempts", obs.Attempts, "")
	obs.ChildRunning = !pcoTClosed(run.child.done)
	r.finalize("ChildRunning", obs.ChildRunning, "")
	r.finalizeJournal(obs)
	var missing string
	obs.Record, missing = r.recordState()
	r.finalize("Record", obs.Record, missing)
}

// pcoTTrackedStoreReplaced keeps the correct request for the tracked child and replaces the stored record with one of
// the same process number, start token and generation that differs in its version, then asks for the stop.
func pcoTTrackedStoreReplaced(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	rec, ok := pcoTStartTracked(ctx, rig, obs)
	if !ok {
		return
	}
	run := rig.run()
	if run == nil || !rig.replaceRecord(ctx, rec, func(r *procinfo.Record) { r.Version = "9.9.9" }) {
		return
	}
	// The caller sets no deadline, so a timeout it returns is the adapter's own. The fixture's watchdog is longer than
	// the stop's bound; only its intervention leaves the row's assertions NOT COMPARED.
	returned := make(chan error, 1)
	go func() { returned <- rig.o.StopOwned(ctx, rec) }()
	watchdog := time.NewTimer(pcoTStopBound + pcoTWait)
	defer watchdog.Stop()
	var err error
	select {
	case err = <-returned:
	case <-watchdog.C:
		missing := fmt.Sprintf("the stop had not decided when the fixture's %v watchdog ended the row's wait", pcoTStopBound+pcoTWait)
		for _, name := range []string{"StopResult", "Attempts", "ChildRunning", "Events", "Metadata", "Record"} {
			rig.finalize(name, nil, missing)
		}
		return
	}
	// The contract fixes that the stop is refused and signals nothing, not which error refuses it; a cancellation or a
	// deadline, the adapter's own included, is not a refusal.
	switch {
	case err == nil:
		obs.StopResult = "nil"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		obs.StopResult = pcoTStopResult(err)
	default:
		obs.StopResult = "refused"
	}
	rig.finalize("StopResult", obs.StopResult, "")
	rig.finalizeRefused(obs, run)
}

// pcoTHeldEvidence is the evidence source the adoption row gives the owner's authority. Its first call, whatever it
// is, closes entered and holds until the row's release, the row's abort or its own watchdog, ignoring its context as a
// native query that returns late does; it records which of the three ended the hold and then closes returned. Every
// call returns an error, so the authority decides nothing from it. It never signals.
type pcoTHeldEvidence struct {
	entered, release, abort, returned chan struct{}

	mu       sync.Mutex
	calls    int
	signals  int
	released bool
	held     int
	ended    string
}

// errPcoTEvidence is every answer of the row's evidence source.
var errPcoTEvidence = errors.New("the row's evidence source establishes nothing")

// call counts one evidence call and holds the first.
func (h *pcoTHeldEvidence) call() error {
	h.mu.Lock()
	h.calls++
	first := h.calls == 1
	if !h.released {
		h.held++
	}
	h.mu.Unlock()
	if !first {
		return errPcoTEvidence
	}
	close(h.entered)
	watchdog := time.NewTimer(pcoTHoldBound)
	defer watchdog.Stop()
	var ended string
	select {
	case <-h.release:
		ended = "release"
	case <-h.abort:
		ended = "abort"
	case <-watchdog.C:
		ended = "watchdog"
	}
	h.mu.Lock()
	h.ended = ended
	h.mu.Unlock()
	close(h.returned)
	return errPcoTEvidence
}

// Identity is an evidence call.
func (h *pcoTHeldEvidence) Identity(context.Context, int) (procinfo.Identity, error) {
	return procinfo.Identity{}, h.call()
}

// Table is an evidence call.
func (h *pcoTHeldEvidence) Table(context.Context) (map[int]procinfo.Identity, error) {
	return nil, h.call()
}

// Alive is an evidence call.
func (h *pcoTHeldEvidence) Alive(context.Context, int) (bool, error) { return false, h.call() }

// ListenerEvidence is an evidence call.
func (h *pcoTHeldEvidence) ListenerEvidence(context.Context, uint16) (procinfo.Listener, error) {
	return procinfo.Listener{State: procinfo.ListenerUnknown}, h.call()
}

// signal counts a signal the authority asked for and sends nothing.
func (h *pcoTHeldEvidence) signal(context.Context, procinfo.Identity, os.Signal) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.signals++
	return errPcoTEvidence
}

// end reports what ended the hold, or "" while it holds.
func (h *pcoTHeldEvidence) end() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ended
}

// finishRelease releases the held call and reports how many calls were made while it was held.
func (h *pcoTHeldEvidence) finishRelease() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.released {
		h.released = true
		close(h.release)
	}
	return h.held
}

// pcoTAdoptionBusy holds a genuine adopted stop physically inside its authority and, while the held call is still
// inside its hold, lets the first caller leave, asks for a second adopted stop and for a start; it then releases the
// hold, joins the held call's return and sees the slot clear. The owner's authority gets the row's evidence source
// before anything runs; the adoptee belongs to the row's launcher.
func pcoTAdoptionBusy(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	hold := &pcoTHeldEvidence{
		entered: make(chan struct{}), release: make(chan struct{}), abort: rig.abort, returned: make(chan struct{}),
	}
	defer hold.finishRelease()
	var starting atomic.Int32
	rig.onStarting = func() { starting.Add(1) }
	rig.p.mu.Lock()
	rig.p.authority.Processes, rig.p.authority.Signal = hold, hold.signal
	rig.p.mu.Unlock()

	pid, adopteeID, err := rig.requestAdoptee()
	if err != nil {
		rig.problem("the adoptee: %v", err)
		return
	}
	script := filepath.Join(rig.root, pcoTAdoptee)
	rec := procinfo.Record{
		PID: pid, Command: script, StartedAt: procinfo.LegacyStart(time.Now()),
		Role: "proxy", StateRoot: rig.state, Generation: "pcot-adopted", Port: rig.port, Version: "1.2.3",
		Image:      procinfo.Image{Path: script, Device: adopteeID.dev, Inode: adopteeID.ino},
		StartToken: "pcot-adoptee-start-token",
	}
	if ok, err := (ownership.Store{Root: rig.state}).PublishContext(ctx, "proxy", rec); !ok || err != nil {
		rig.problem("publish the adoptee's record: %v, %v", ok, err)
		return
	}
	firstCtx, leaveFirst := context.WithCancel(ctx)
	defer leaveFirst()
	first := make(chan error, 1)
	go func() { first <- rig.o.StopOwned(firstCtx, rec) }()
	if !pcoTAwait(hold.entered, rig.abort, pcoTWait) {
		rig.problem("the first adopted stop never reached its authority's evidence within %v", pcoTWait)
		return
	}
	leaveFirst()
	// A signal count is evidence only through its sampling point, zero included; a positive count is a defect whenever
	// it is seen.
	signalsSoFar := func() int {
		hold.mu.Lock()
		n := hold.signals
		hold.mu.Unlock()
		if n > 0 {
			rig.violation("the authority asked for %d signal(s) on evidence that establishes nothing", n)
		}
		return n
	}
	// Each held-state assertion below is sampled, then confirmed inside the entered hold, then finalized. None waits
	// for the release, and a later end of the hold does not undo a confirmed sample.
	timer := time.NewTimer(pcoTWait)
	defer timer.Stop()
	// departure is "" once the first caller's return was witnessed. The second stop and Start test the exclusion
	// against a caller that has left, so without that witness both are NOT COMPARED.
	departure := ""
	select {
	case err := <-first:
		obs.StopResult = pcoTStopResult(err)
		held := pcoTHoldEnded(hold.end(), "the first caller's return")
		obs.FirstLeft = held == ""
		rig.finalize("StopResult", obs.StopResult, held)
		rig.finalize("FirstLeft", obs.FirstLeft, held)
	case <-timer.C:
		departure = fmt.Sprintf("the first adopted stop's caller did not return within %v of leaving", pcoTWait)
		rig.finalize("StopResult", obs.StopResult, departure)
		rig.finalize("FirstLeft", obs.FirstLeft, departure)
	}

	// A busy error is the decision; the bound only keeps a queued stop from holding the row.
	if departure != "" {
		missing := "the first caller's departure was not witnessed: " + departure
		rig.finalize("SecondStop", obs.SecondStop, missing)
		rig.finalize("StartRefused", obs.StartRefused, missing)
		rig.finalize("StartingCalls", obs.StartingCalls, missing)
	} else {
		if held := pcoTHoldEnded(hold.end(), "the second stop"); held != "" {
			rig.finalize("SecondStop", obs.SecondStop, held)
		} else {
			secondCtx, cancel := context.WithTimeout(ctx, pcoTStopBound)
			defer cancel()
			obs.SecondStop = pcoTStopResult(rig.o.StopOwned(secondCtx, rec))
			rig.finalize("SecondStop", obs.SecondStop, pcoTHoldEnded(hold.end(), "the second stop's return"))
		}
		if held := pcoTHoldEnded(hold.end(), "Start"); held != "" {
			rig.finalize("StartRefused", obs.StartRefused, held)
			rig.finalize("StartingCalls", obs.StartingCalls, held)
		} else {
			startCtx, cancelStart := context.WithTimeout(ctx, pcoTWait)
			defer cancelStart()
			_, err = rig.o.Start(startCtx)
			obs.StartRefused, obs.StartingCalls = err != nil, int(starting.Load())
			held := pcoTHoldEnded(hold.end(), "Start's return")
			rig.finalize("StartRefused", obs.StartRefused, held)
			rig.finalize("StartingCalls", obs.StartingCalls, held)
		}
	}
	// The signal count is sampled at this point, before the release, then confirmed inside the entered hold, then
	// finalized, zero included. A positive count seen later is a violation of its own.
	obs.SignalCalls = signalsSoFar()
	rig.finalize("SignalCalls", obs.SignalCalls, pcoTHoldEnded(hold.end(), "the signal count sampled before the release"))

	obs.HeldCalls = hold.finishRelease()
	if !pcoTAwait(hold.returned, nil, pcoTWait) {
		rig.problem("the released evidence call did not return within %v", pcoTWait)
		missing := fmt.Sprintf("the released evidence call did not return within %v", pcoTWait)
		rig.finalize("HoldEnd", obs.HoldEnd, missing)
		rig.finalize("HeldCalls", obs.HeldCalls, missing)
		rig.finalize("JobFinished", obs.JobFinished, missing)
		signalsSoFar()
		return
	}
	// The hold's end is known once the held call returned. Its counts are those of the row's own hold only when the
	// row's release ended it.
	obs.HoldEnd = hold.end()
	endMissing := ""
	if obs.HoldEnd != "release" {
		endMissing = fmt.Sprintf("the hold was ended by its %s, not by the row's release", obs.HoldEnd)
	}
	rig.finalize("HoldEnd", obs.HoldEnd, endMissing)
	rig.finalize("HeldCalls", obs.HeldCalls, endMissing)
	for deadline := time.Now().Add(pcoTWait); rig.adopting(); time.Sleep(pcoTPoll) {
		if time.Now().After(deadline) {
			missing := fmt.Sprintf("the adopted slot did not clear within %v of the held call's return", pcoTWait)
			rig.finalize("JobFinished", obs.JobFinished, missing)
			signalsSoFar()
			return
		}
	}
	obs.JobFinished = true
	rig.finalize("JobFinished", obs.JobFinished, "")
	// A positive count after the job physically finished is a violation of its own.
	signalsSoFar()
}

// adopting reads the owner's adopted-job slot under its lock.
func (r *pcoTRig) adopting() bool {
	r.p.mu.Lock()
	defer r.p.mu.Unlock()
	return r.p.adopting
}

// requestAdoptee asks the launcher for the adoptee and returns its number and the identity its script had when the
// launcher created it. The row process never holds the adoptee's handle.
func (r *pcoTRig) requestAdoptee() (int, ladTIdentity, error) {
	if _, err := unix.Write(pcoTRequestFD, []byte("adoptee\n")); err != nil {
		return 0, ladTIdentity{}, fmt.Errorf("ask the launcher: %w", err)
	}
	deadline := time.Now().Add(pcoTWait)
	var answer []byte
	buf := make([]byte, 128)
	for !bytes.HasSuffix(answer, []byte("\n")) {
		left := time.Until(deadline)
		if left <= 0 {
			return 0, ladTIdentity{}, fmt.Errorf("the launcher did not answer within %v", pcoTWait)
		}
		fds := []unix.PollFd{{Fd: pcoTAnswerFD, Events: unix.POLLIN}}
		if _, err := unix.Poll(fds, int(left/time.Millisecond)+1); err != nil && !errors.Is(err, unix.EINTR) {
			return 0, ladTIdentity{}, fmt.Errorf("wait for the launcher: %w", err)
		}
		if fds[0].Revents == 0 {
			continue
		}
		n, err := unix.Read(pcoTAnswerFD, buf)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case err != nil:
			return 0, ladTIdentity{}, fmt.Errorf("read the launcher's answer: %w", err)
		case n == 0:
			return 0, ladTIdentity{}, fmt.Errorf("the launcher's answer %q ended early", answer)
		}
		answer = append(answer, buf[:n]...)
	}
	fields := strings.Fields(string(answer))
	if len(fields) != 3 {
		return 0, ladTIdentity{}, fmt.Errorf("the launcher answered %q", answer)
	}
	pid, err := strconv.Atoi(fields[0])
	id, ok := ladTParseIdentity(fields[1], fields[2])
	if err != nil || !ok || pid <= 0 {
		return 0, ladTIdentity{}, fmt.Errorf("the launcher answered %q", answer)
	}
	return pid, id, nil
}

// pcoTPidReused replaces the tracked child's record with one of another lifetime that has the same process number,
// then releases the child.
func pcoTPidReused(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	rec, ok := pcoTStartTracked(ctx, rig, obs)
	if !ok || !rig.replaceRecord(ctx, rec, func(r *procinfo.Record) {
		r.StartToken, r.Generation = "pcot-replacement-start-token", "pcot-replacement"
	}) {
		return
	}
	rig.releaseAndAwaitExit("after the record was replaced")
	rig.settleAll(obs)
}

// pcoTRecordedOtherPID asks Recorded for the tracked child and for the row process's own number.
func pcoTRecordedOtherPID(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	rec, ok := pcoTStartTracked(ctx, rig, obs)
	if !ok {
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, pcoTWait)
	defer cancel()
	got, err := rig.o.Recorded(readCtx, rec.PID)
	switch {
	case err != nil:
		obs.RecordedOwn = "error: " + err.Error()
	case got == rec:
		obs.RecordedOwn = "committed"
	default:
		obs.RecordedOwn = "another record"
	}
	rig.finalize("RecordedOwn", obs.RecordedOwn, "")
	got, err = rig.o.Recorded(readCtx, os.Getpid())
	switch {
	case err != nil && got == procinfo.Record{}:
		obs.RecordedOther = "refused"
	case err != nil:
		obs.RecordedOther = "refused with a record"
	default:
		obs.RecordedOther = "returned"
	}
	rig.finalize("RecordedOther", obs.RecordedOther, "")
	rig.finalizeJournal(obs)
}

// pcoTDeliveryWithheld holds the delivery of a reaped child that ignored SIGTERM until its escalation's bound passed.
func pcoTDeliveryWithheld(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	var atDelivery []string
	entered, release, ended := rig.holdDelivery(func() {
		if run := rig.run(); run != nil {
			attempts := pcoTAttempts(run)
			rig.mu.Lock()
			atDelivery = attempts
			rig.mu.Unlock()
		}
	})
	defer release()
	rec, ok := pcoTStartTracked(ctx, rig, obs)
	if !ok || !rig.waitReady(1) {
		return
	}
	run := rig.run()
	if run == nil {
		return
	}
	result := make(chan error, 1)
	before := time.Now()
	go func() {
		stopCtx, cancel := context.WithTimeout(ctx, pcoTStopBound)
		defer cancel()
		result <- rig.o.StopOwned(stopCtx, rec)
	}()
	seen, ok := rig.awaitAttempt(run, "SIGTERM")
	if !ok {
		return
	}
	var placement string
	obs.Deadlines, placement = pcoTDeadlines(run, before, seen)
	rig.finalize("Deadlines", obs.Deadlines, placement)
	if !pcoTAwait(run.child.stopped, rig.abort, pcoTWait) {
		rig.problem("the escalation did not end within %v", pcoTWait)
		return
	}
	// The reap may come before or after the expiry; the row waits for the hook itself.
	if !pcoTAwait(entered, rig.abort, pcoTWait) {
		rig.problem("the killed child's delivery was never reached within %v", pcoTWait)
		return
	}
	timer := time.NewTimer(pcoTWait)
	defer timer.Stop()
	select {
	case err := <-result:
		obs.StopResult = pcoTStopResult(err)
		rig.finalize("StopResult", obs.StopResult, "")
	case <-timer.C:
		rig.finalize("StopResult", obs.StopResult, fmt.Sprintf("the stop did not return within %v of the escalation's end", pcoTWait))
	}
	rig.mu.Lock()
	obs.AttemptsAtDelivery = atDelivery
	rig.mu.Unlock()
	obs.Outcome = pcoTOutcome(run)
	rig.finalize("Outcome", obs.Outcome, "")
	run.dispatch.Lock()
	obs.LastSignal = run.child.lastSignal
	rig.p.mu.Lock()
	obs.Inhibited, obs.Retained = rig.p.inhibited, run.retain
	rig.p.mu.Unlock()
	run.dispatch.Unlock()
	rig.finalize("Inhibited", obs.Inhibited, "")
	rig.finalize("Retained", obs.Retained, "")
	// The held-state samples are taken, then confirmed inside the entered hold, then finalized.
	obs.DoneHeld = !pcoTClosed(run.child.done)
	var recordMissing string
	obs.RecordWhileHeld, recordMissing = rig.recordState()
	held := pcoTHoldEnded(ended(), "the samples of the held delivery")
	rig.finalize("DoneHeld", obs.DoneHeld, held)
	rig.finalize("RecordWhileHeld", obs.RecordWhileHeld, pcoTMissing(held, recordMissing))
	// With validated deadlines the delivery stays held until the hook was entered (above) and the stored expiry,
	// bounded by the bracket, has passed. This orders the release after the expiry; it does not measure when the
	// failure was latched.
	expiryPassed := false
	if obs.Deadlines == pcoTDeadlinesKept {
		run.dispatch.Lock()
		expiresAt := run.expiresAt
		run.dispatch.Unlock()
		pcoTAwait(nil, rig.abort, time.Until(expiresAt))
		expiryPassed = !time.Now().Before(expiresAt)
		if !expiryPassed {
			rig.problem("the row was aborted before the stored expiry passed")
		}
	}
	release()
	delivered := pcoTAwait(run.child.done, rig.abort, pcoTWait)
	if !delivered {
		rig.problem("the released delivery did not close done within %v", pcoTWait)
	}
	f, ok := rig.settle(obs)
	if !ok {
		return
	}
	obs.OutcomeAfterDelivery = pcoTOutcome(run)
	obs.EndedBy = pcoTEndedBy(run)
	kill := pcoTKillCase(obs, f)
	// The late delivery's assertions need its hook entry (witnessed above), the passing of the validated stored
	// expiry, the explicit release of the still-active hold and the observed delivery. A hold ended by an abort or a
	// watchdog does not satisfy that chain.
	late := ""
	if end := ended(); !expiryPassed || end != "release" || !delivered {
		late = fmt.Sprintf("the late delivery: validated expiry passed %v, hold ended by %q, delivery observed %v", expiryPassed, end, delivered)
	}
	rig.finalizeFinal(obs, f, map[string]string{"Attempts": kill, "Record": late, "Events": late})
	// A witnessed failed outcome must not change once the delivery was observed, wherever the deadlines fell.
	changed := ""
	if obs.Outcome != "failed" || !delivered {
		changed = fmt.Sprintf("the outcome after delivery: failed outcome witnessed %v, delivery observed %v", obs.Outcome == "failed", delivered)
	}
	rig.finalize("OutcomeAfterDelivery", obs.OutcomeAfterDelivery, changed)
	// After a witnessed retained failure, an observed delivery and the joined cleanup, the journal holds no proxy-exit
	// for the lifetime, wherever the deadlines fell; no failure entry is required.
	retained := ""
	if obs.Outcome != "failed" || !obs.Retained || !delivered {
		retained = fmt.Sprintf("the retained failure: failed outcome witnessed %v, retention witnessed %v, delivery observed %v", obs.Outcome == "failed", obs.Retained, delivered)
	}
	obs.ExitJournaled = slices.ContainsFunc(obs.Events, func(e pcoTEvent) bool { return e.Name == "proxy-exit" && e.Child == "tracked" })
	rig.finalize("ExitJournaled", obs.ExitJournaled, pcoTMissing(retained, f.cleanup, f.journal))
	rig.finalize("AttemptsAtDelivery", obs.AttemptsAtDelivery, kill)
	rig.finalize("EndedBy", obs.EndedBy, kill)
	rig.finalize("LastSignal", obs.LastSignal, kill)
	rig.signalsAgainstTrace(obs, f)
	startCtx, cancelStart := context.WithTimeout(ctx, pcoTWait)
	defer cancelStart()
	_, err := rig.o.Start(startCtx)
	obs.StartRefused = err != nil
	rig.finalize("StartRefused", obs.StartRefused, "")
}

// pcoTCloseIdle closes the admissions with no start in flight and then asks for a start.
func pcoTCloseIdle(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	var calls atomic.Int32
	rig.onStarting = func() { calls.Add(1) }
	obs.Settled = "open with no start in flight"
	if pcoTClosed(rig.p.closeAdmissions()) {
		obs.Settled = "at-once"
	}
	rig.finalize("Settled", obs.Settled, "")
	startCtx, cancel := context.WithTimeout(ctx, pcoTWait)
	defer cancel()
	_, err := rig.o.Start(startCtx)
	obs.StartRefused = err != nil
	rig.finalize("StartRefused", obs.StartRefused, "")
	// Both counts are measured after Start returned.
	obs.StartingCalls = int(calls.Load())
	rig.finalize("StartingCalls", obs.StartingCalls, "")
	obs.Registered = len(rig.p.snapshot())
	rig.finalize("Registered", obs.Registered, "")
}

// pcoTCloseWhileStarting closes the admissions while an admitted start is held at its starting hook.
func pcoTCloseWhileStarting(ctx context.Context, rig *pcoTRig, obs *pcoTObservation) {
	var calls int
	var callsMu sync.Mutex
	entered, release := make(chan struct{}), make(chan struct{})
	rig.onStarting = func() {
		callsMu.Lock()
		calls++
		first := calls == 1
		callsMu.Unlock()
		if first {
			close(entered)
			if !pcoTAwait(release, rig.abort, pcoTWait) {
				rig.problem("the held start was not released")
			}
		}
	}
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		startCtx, cancel := context.WithTimeout(ctx, pcoTWait+pcoTWait)
		defer cancel()
		// A start admitted before the close may still start its child; the row only observes when it returns.
		if child, err := rig.o.Start(startCtx); err == nil {
			rig.capture(child.Record.PID)
		}
	}()
	if !pcoTAwait(entered, rig.abort, pcoTWait) {
		rig.problem("the start never reached its starting hook")
		return
	}
	settled := rig.p.closeAdmissions()
	whileHeld := pcoTClosed(settled)
	close(release)
	if !pcoTAwait(returned, rig.abort, pcoTWait+pcoTWait) {
		rig.problem("the released start did not return")
		return
	}
	after := pcoTAwait(settled, rig.abort, pcoTWait)
	switch {
	case whileHeld:
		obs.Settled = "while the start was held"
	case after:
		obs.Settled = "after-the-held-start"
	default:
		obs.Settled = "never"
	}
	rig.finalize("Settled", obs.Settled, "")
	callsMu.Lock()
	obs.StartingCalls = calls
	callsMu.Unlock()
	rig.finalize("StartingCalls", obs.StartingCalls, "")
}

// pcoTRow runs one row's scenario and writes its result to the result file. It ends itself pcoTRowLife after its own
// code started, whatever the owner is doing. It acts only when descriptor 3 is the empty regular file and both the
// directory at its row path and its working directory are the directory whose identities its launcher passed;
// otherwise it exits without writing anything.
func pcoTRow(name, rowPath, rowDev, rowIno, resDev, resIno string) {
	time.AfterFunc(pcoTRowLife, func() { syscall.Exit(5) })
	wantRes, okRes := ladTParseIdentity(resDev, resIno)
	wantRow, okRow := ladTParseIdentity(rowDev, rowIno)
	var st unix.Stat_t
	if !okRes || !okRow || unix.Fstat(pcoTResultFD, &st) != nil || uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG ||
		ladTIdentityOf(&st) != wantRes || st.Size != 0 {
		syscall.Exit(3)
	}
	// No process started from here inherits the result file.
	syscall.ForkLock.Lock()
	unix.CloseOnExec(pcoTResultFD)
	syscall.ForkLock.Unlock()
	rowFD, err := unix.Open(rowPath, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil || unix.Fstat(rowFD, &st) != nil || ladTIdentityOf(&st) != wantRow {
		syscall.Exit(3)
	}
	if unix.Stat(".", &st) != nil || ladTIdentityOf(&st) != wantRow {
		syscall.Exit(3)
	}
	if name == pcoTAdoptionRow {
		// No process started from here inherits the adoptee's request or answer pipe.
		for _, fd := range []int{pcoTRequestFD, pcoTAnswerFD} {
			if unix.Fstat(fd, &st) != nil || uint32(st.Mode)&unix.S_IFMT != unix.S_IFIFO {
				syscall.Exit(3)
			}
			syscall.ForkLock.Lock()
			unix.CloseOnExec(fd)
			syscall.ForkLock.Unlock()
		}
	}
	scenario, ok := pcoTScenarios[name]
	if !ok {
		syscall.Exit(3)
	}

	var res pcoTResult
	rig, err := pcoTNewRig(rowPath, rowFD, scenario)
	if err != nil {
		res.Problems = append(res.Problems, err.Error())
		pcoTFinish(res)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				res.Panic = fmt.Sprint(r)
			}
		}()
		rig.build(ctx)
		// The scenario's samples stay private; only finalize publishes, and both exits below send drain's snapshot.
		var samples pcoTObservation
		scenario.run(ctx, rig, &samples)
	}()
	if !pcoTAwait(done, nil, pcoTScenarioBound) {
		rig.problem("the scenario did not finish within %v", pcoTScenarioBound)
		pcoTFinish(rig.drain())
	}
	rig.finish()
	drained := rig.drain()
	drained.Panic = res.Panic
	drained.Problems = append(res.Problems, drained.Problems...)
	pcoTFinish(drained)
}

// pcoTNewRig creates the row's state directory under its held working directory: the stand-in proxy, the proxy log
// and the journal the row holds, the row's ready and release pipes beside the state directory, and a port held bound
// and never listening. The socket reserves the loopback endpoint; the port-wide probe observed no listener on any
// address when the port was selected.
func pcoTNewRig(rowPath string, rowFD int, sc pcoTScenario) (*pcoTRig, error) {
	var st unix.Stat_t
	if err := unix.Stat(pcoTPerl, &st); err != nil {
		return nil, fmt.Errorf("the stand-in's interpreter: %w", err)
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG || st.Mode&0o111 == 0 {
		return nil, fmt.Errorf("%s is not an executable regular file", pcoTPerl)
	}
	rig := &pcoTRig{
		root: rowPath, state: filepath.Join(rowPath, "state"), rowFD: rowFD, direct: sc.direct, abort: make(chan struct{}),
		runs: map[int]*proxyRun{}, assertions: map[string]pcoTDisposition{},
	}
	rig.bin = filepath.Join(rig.state, "bin", "claude-code-proxy")
	mkdir := func(parent int, name string) (int, error) {
		if err := unix.Mkdirat(parent, name, 0o700); err != nil {
			return -1, fmt.Errorf("create %s: %w", name, err)
		}
		return unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	}
	var err error
	if err := pcoTMakePipe(rowPath, rowFD, pcoTReadyPipe); err != nil {
		return nil, err
	}
	if rig.readyR, err = pcoTOpenPipe(rowFD, pcoTReadyPipe, unix.O_RDONLY); err != nil {
		return nil, err
	}
	// The row's own write end keeps the pipe from ever reading as ended, so that a poll waits only for a report.
	if rig.readyW, err = pcoTOpenPipe(rowFD, pcoTReadyPipe, unix.O_WRONLY); err != nil {
		return nil, err
	}
	if rig.releaseW, err = pcoTHeldWriter(rowPath, rowFD, pcoTReleasePipe); err != nil {
		return nil, err
	}
	if rig.stateFD, err = mkdir(rowFD, "state"); err != nil {
		return nil, err
	}
	binFD, err := mkdir(rig.stateFD, "bin")
	if err != nil {
		return nil, err
	}
	script := pcoTStandIn(sc.version, sc.ignoreTerm, filepath.Join(rowPath, pcoTReadyPipe), filepath.Join(rowPath, pcoTReleasePipe))
	if rig.binID, err = pcoTCreateExecutable(binFD, "claude-code-proxy", script); err != nil {
		return nil, err
	}
	if err := unix.Close(binFD); err != nil {
		return nil, err
	}
	if rig.logsFD, err = mkdir(rig.stateFD, "logs"); err != nil {
		return nil, err
	}
	if rig.log, err = pcoTCreate(rig.logsFD, "proxy.log", []byte(pcoTLogPrefix), 0o600); err != nil {
		return nil, err
	}
	if rig.journal, err = pcoTCreate(rig.logsFD, "lifecycle.jsonl", nil, 0o600); err != nil {
		return nil, err
	}
	env := sc.env
	if env == nil {
		env = pcoTEnv
	}
	rig.s = &shim{
		env: newEnvironment(env), state: rig.state, version: "1.2.3", stderr: io.Discard, pid: os.Getpid(),
		startedAt: isoNow(), files: lifecycle.Files{StateDir: rig.state}, fatal: make(chan error, 1),
	}
	if rig.portFD, rig.port, err = pcoTReservePort(procinfo.New(rig.s.env.lookup)); err != nil {
		return nil, err
	}
	return rig, nil
}

// pcoTReservePort binds a loopback TCP socket that never listens and keeps it when the native listener evidence,
// which covers the port on every address, shows no listener on its port; otherwise it tries another port.
func pcoTReservePort(probe procinfo.Probe) (int, uint16, error) {
	var last string
	for range pcoTPortAttempts {
		syscall.ForkLock.Lock()
		sock, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
		if err == nil {
			unix.CloseOnExec(sock)
		}
		syscall.ForkLock.Unlock()
		if err != nil {
			return -1, 0, fmt.Errorf("create the port's socket: %w", err)
		}
		if err := unix.Bind(sock, &unix.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
			_ = unix.Close(sock)
			return -1, 0, fmt.Errorf("bind the port: %w", err)
		}
		sa, err := unix.Getsockname(sock)
		in4, ok := sa.(*unix.SockaddrInet4)
		if err != nil || !ok || in4.Port <= 0 {
			_ = unix.Close(sock)
			return -1, 0, fmt.Errorf("the port's address %v: %w", sa, err)
		}
		port := uint16(in4.Port)
		ctx, cancel := context.WithTimeout(context.Background(), pcoTWait)
		l, err := probe.ListenerEvidence(ctx, port)
		cancel()
		if err == nil && l.State == procinfo.ListenerAbsent {
			return sock, port, nil
		}
		last = fmt.Sprintf("port %d: %s, %v", port, l.State, err)
		_ = unix.Close(sock)
	}
	return -1, 0, fmt.Errorf("no port without a listener in %d attempts; the last: %s", pcoTPortAttempts, last)
}

// build constructs the owner under test, its options and a monitor, with the row's hooks.
func (r *pcoTRig) build(ctx context.Context) {
	r.s.lifetime = WithHooks(ctx, Hooks{
		ProxyPublication: func(phase ProxyPublicationPhase, pid int, committed bool, err error) {
			if f := r.onPublication; f != nil {
				f(phase, pid, committed, err)
			}
		},
		ProxyExitDelivered: func(pid int) {
			r.capture(pid)
			if f := r.onExit; f != nil {
				f(pid)
			}
		},
		ProxyStarting: func() {
			if f := r.onStarting; f != nil {
				f()
			}
		},
	})
	r.p = newProxyOwner(r.s, r.port, Options{})
	r.o = r.p.options()
	m, err := proxyrecovery.New(r.o)
	if err != nil {
		panic(fmt.Sprintf("proxyrecovery.New with the owner's options: %v", err))
	}
	r.m = m
}

// drain returns the row's locked snapshot: the values of its COMPARED assertions, the disposition of every finalized
// assertion, its fixture problems, the defects it measured and its notes. Both exits of the row process send it.
func (r *pcoTRig) drain() pcoTResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	return pcoTResult{
		Observation: r.published, Assertions: maps.Clone(r.assertions), Problems: slices.Clone(r.problems),
		Violations: slices.Clone(r.violations), Notes: slices.Clone(r.notes),
	}
}

// finish ends the row's holds and joins every lifetime the row knows of: a start the row made itself, which no
// monitor reported, first gets the disposition the owner gives an unreported start; then the stand-ins are released
// and each lifetime's exit delivery and cleanup are joined, so that no permitted cleanup is still writing when the row
// process exits. Every wait is bounded. The row process never holds the adoptee; its launcher reaps it.
func (r *pcoTRig) finish() {
	close(r.abort)
	deadline := time.Now().Add(pcoTFinishBound)
	if r.p != nil && r.direct {
		r.guard("sealing the row's own starts", func() {
			if !pcoTAwait(r.p.closeAdmissions(), nil, time.Until(deadline)) {
				r.problem("the admitted starts did not return within %v after the scenario", pcoTFinishBound)
				return
			}
			r.p.sealStarts(r.p.snapshot())
		})
	}
	r.releaseStandIns()
	var runs []*proxyRun
	if r.p != nil {
		r.guard("the registry snapshot", func() { runs = r.p.snapshot() })
	}
	r.mu.Lock()
	for _, run := range r.runs {
		runs = append(runs, run)
	}
	r.mu.Unlock()
	for _, run := range runs {
		if !pcoTAwait(run.child.done, nil, time.Until(deadline)) {
			r.problem("the lifetime of pid %d had no delivered exit %v after the scenario", run.child.pid, pcoTFinishBound)
			continue
		}
		if !pcoTAwait(run.child.cleaned, nil, time.Until(deadline)) {
			r.problem("the lifetime of pid %d did not finish its cleanup %v after the scenario", run.child.pid, pcoTFinishBound)
		}
	}
}

// pcoTFinish writes res to the result file and exits.
func pcoTFinish(res pcoTResult) {
	encoded, err := json.Marshal(res)
	if err != nil || len(encoded) > ladTFileLimit {
		syscall.Exit(4)
	}
	for off := 0; off < len(encoded); {
		n, err := unix.Pwrite(pcoTResultFD, encoded[off:], int64(off))
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			syscall.Exit(4)
		}
		off += n
	}
	syscall.Exit(0)
}
