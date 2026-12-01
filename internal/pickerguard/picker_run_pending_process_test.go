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

package pickerguard

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// Process ownership in these rows. Like the rows of picker_group_stop_process_test.go, a sample calls the unit
// in the test process itself, because the trace it reads is a function the test supplies through Run's context,
// which a row process could not hand back. Every process a sample starts is one of:
//   - the native listing (listing 0): the stand-in script of pkdTNewFixture, started by Run as the leader of a
//     process group of its own and a direct child of this process. It writes its complete answer and exits at
//     once. Run alone signals and reaps it, before it returns.
//   - the listing behind the gateway (listing 1): the same script, started the same way by Run. It writes
//     pickRunTFillerLines lines of filler, more than any pipe's capacity, then its answer, and holds until its
//     own deadline. Run alone signals and reaps it, before it returns.
//   - the venue guard's own commands: before its own code, each stand-in runs the venue guard, whose bounded
//     system queries run as children of that stand-in, in its process group. The guard starts, bounds and
//     waits for each of them (pickTGuardBound bounds the whole guard); a stop of the group reaches any that is
//     still running.
//
// Each stand-in ends itself pickTLife plus pickTExitGrace after its own code started, after the venue guard.
// In the rows whose recorder panics, Run unwinds through its own deferred cleanup, which alone signals and reaps
// both listings before the panic leaves Run; the row recovers the panic only after that. The sample signals
// nothing and reaps nothing: after Run returned it asks,
// without reaping (waitid with WNOWAIT over this process's children as a set, addressed to no process number),
// whether any child of this process is left, and it reads the witness FIFO, which both stand-ins acquire as their
// first act and keep until they end. The cleanup closes admission and drains the witness as pickTFixture.contain
// does, before the fixtures are removed. Every process of a sample sees TMPDIR set to the sample's fixture
// directory and writes only below that directory. A sample logs only labels, counts, event words and listing
// numbers: never an argument, an environment, a command name or a process record.

const (
	// pickRunTBudget is the probe budget of every sample, as in the handshake rows. Run stops both listings
	// before it; a stand-in that is not stopped ends itself pickTLife plus pickTExitGrace after its own start.
	pickRunTBudget = 15 * time.Second
	// pickRunTFillerLines is how many filler lines listing 1 writes before its answer: 8 MiB, many times the
	// capacity of a pipe on Linux or macOS and of the unit's read buffer, so that its output is taken in many
	// chunks over a span in which listing 0 answers, exits and is stopped.
	pickRunTFillerLines = 8192
	// pickRunTWaitAll is P_ALL of sys/wait.h on Linux and macOS: waitid considers every child of this process.
	pickRunTWaitAll = 0
)

// pickRunTPlan is the plan of every sample: the native listing answers and exits at once, so that its stop can
// meet its leader in the middle of its exit; the listing behind the gateway writes pickRunTFillerLines lines of
// 1023 bytes that do not parse as JSON (the first byte starts no JSON value and no line ends with a closing
// brace, so the unit skips each of them), then its answer, and holds, so that Run must stop it. It is built when
// a sample runs, not when the package is initialized.
func pickRunTPlan() pickTPlan {
	filler := strings.Repeat(strings.Repeat("x", 1023)+"\n", pickRunTFillerLines)
	return pickTPlan{
		Native: pickTScript{Stdout: pickTResponse(pickTNativeModels) + "\n"},
		Wired:  pickTScript{Stdout: filler + pickTResponse(pickTWiredModels) + "\n", Hold: true},
	}
}

// pickRunTEvent is one call of the trace: the listing it names, its word and when the trace recorded it.
type pickRunTEvent struct {
	listing int
	word    string
	at      time.Time
}

// pickRunTTrace records the trace's calls. Its record method only appends under a mutex: it never blocks on
// anything else and never calls into the test.
type pickRunTTrace struct {
	mu     sync.Mutex
	events []pickRunTEvent
}

// record is the function the sample hands to Run through WithRunTrace.
func (tr *pickRunTTrace) record(listing int, event string) {
	tr.mu.Lock()
	tr.events = append(tr.events, pickRunTEvent{listing: listing, word: event, at: time.Now()})
	tr.mu.Unlock()
}

// snapshot returns a copy of the events recorded so far.
func (tr *pickRunTTrace) snapshot() []pickRunTEvent {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.events)
}

// pickRunTEpisode is one pending stop: the listing whose stop was pending, the indexes of its "pending" and of
// its end in the trace, the word that ended it, how long it was pending by the trace's clock, and how many chunks
// of the other listing were taken before it, while it was pending and after it ended.
type pickRunTEpisode struct {
	listing, start, end   int
	ended                 string
	pendingFor            time.Duration
	before, during, after int
}

// describe says which case the episode is, for the sample's log.
func (e pickRunTEpisode) describe() string {
	other := 1 - e.listing
	head := fmt.Sprintf("a pending stop of listing %d (events %d to %d, pending for %v) %s", e.listing, e.start, e.end, e.pendingFor, e.ended)
	switch {
	case e.during > 0:
		return fmt.Sprintf("%s with %d chunks of listing %d taken while it was pending", head, e.during, other)
	case e.after == 0:
		return fmt.Sprintf("%s; no chunk of listing %d was observed after the window (%d before it)", head, other, e.before)
	case e.before == 0:
		return fmt.Sprintf("%s; no chunk of listing %d was observed before the window (%d after it)", head, other, e.after)
	default:
		return fmt.Sprintf("%s with no chunk of listing %d while it was pending, %d before it and %d after it", head, other, e.before, e.after)
	}
}

// pickRunTCheck reads a run's trace with the verdict Run returned. It returns the pending episodes and every
// problem: no event at all, no chunk of listing 1, a word other than the four, a listing other than 0 or 1, a
// "pending" while the same listing's stop is already pending, a second pending stop of a listing after its first
// ended, an end without a pending stop, a pending stop not
// ended when Run returned, and an "expired" with a verified verdict. Whether the other listing was read while a
// stop was pending is judged over a case's samples, by pickRunTJudge, not here.
func pickRunTCheck(events []pickRunTEvent, verified bool) ([]pickRunTEpisode, []string) {
	if len(events) == 0 {
		return nil, []string{"the run never reported to its trace"}
	}
	var problems []string
	var episodes []pickRunTEpisode
	open := [2]int{-1, -1}
	first := [2]int{-1, -1} // the first "pending" of each listing: a listing's stop is pending at most once
	chunks := [2][]int{}
	for i, e := range events {
		if e.listing != 0 && e.listing != 1 {
			problems = append(problems, fmt.Sprintf("event %d (%q) names listing %d; the listings are 0 and 1", i, e.word, e.listing))
			continue
		}
		switch e.word {
		case "chunk":
			chunks[e.listing] = append(chunks[e.listing], i)
		case "pending":
			if open[e.listing] >= 0 {
				problems = append(problems, fmt.Sprintf("event %d: listing %d reported pending again while its pending stop of event %d had not ended", i, e.listing, open[e.listing]))
				continue
			}
			if first[e.listing] >= 0 {
				problems = append(problems, fmt.Sprintf("event %d: listing %d reported a second pending stop after the one of event %d had ended; its stop is pending at most once", i, e.listing, first[e.listing]))
			} else {
				first[e.listing] = i
			}
			open[e.listing] = i
		case "settled", "expired":
			if open[e.listing] < 0 {
				problems = append(problems, fmt.Sprintf("event %d: listing %d reported %q without a pending stop", i, e.listing, e.word))
				continue
			}
			episodes = append(episodes, pickRunTEpisode{listing: e.listing, start: open[e.listing], end: i, ended: e.word, pendingFor: e.at.Sub(events[open[e.listing]].at)})
			open[e.listing] = -1
		default:
			problems = append(problems, fmt.Sprintf("event %d has the word %q, not pending, chunk, settled or expired", i, e.word))
		}
	}
	for listing, start := range open {
		if start >= 0 {
			problems = append(problems, fmt.Sprintf("the pending stop of listing %d reported at event %d had not ended when Run returned", listing, start))
		}
	}
	if len(chunks[1]) == 0 {
		problems = append(problems, "the trace reported no chunk of listing 1, whose output is several chunks long")
	}
	for i := range episodes {
		e := &episodes[i]
		for _, at := range chunks[1-e.listing] {
			switch {
			case at < e.start:
				e.before++
			case at > e.end:
				e.after++
			default:
				e.during++
			}
		}
		if e.ended == "expired" && verified {
			problems = append(problems, fmt.Sprintf("%s, yet Run returned a verified verdict", e.describe()))
		}
	}
	return episodes, problems
}

// pickRunTPending reports whether the trace holds a "pending" of either listing.
func pickRunTPending(events []pickRunTEvent) bool {
	return slices.ContainsFunc(events, func(e pickRunTEvent) bool { return e.word == "pending" })
}

// pickRunTSample is what one traced sample gives its case: its name, its episodes and whether its trace holds a
// "pending" at all.
type pickRunTSample struct {
	name     string
	episodes []pickRunTEpisode
	pending  bool
}

// pickRunTJudge decides over a case's traced samples whether the run reads the other listing while a stop is
// pending. One sample cannot decide it: a correct run takes nothing inside a window in which the other child,
// though in the middle of its output, happens to write nothing. So the case passes when any sample took a chunk
// of the other listing inside a pending stop's window. It fails when none did although at least one sample shows
// the other listing's chunks taken both before a pending stop and after it ended: a run that does not read while
// it waits takes no chunk inside any window, so it has no passing sample at all. Otherwise nothing is decided,
// and the reasons, one per sample, say why.
func pickRunTJudge(samples []pickRunTSample) (decided bool, problem string, reasons []string) {
	inside, empty := 0, 0
	for _, s := range samples {
		hasInside := slices.ContainsFunc(s.episodes, func(e pickRunTEpisode) bool { return e.during > 0 })
		hasEmpty := slices.ContainsFunc(s.episodes, func(e pickRunTEpisode) bool { return e.during == 0 && e.before > 0 && e.after > 0 })
		switch {
		case hasInside:
			inside++
		case hasEmpty:
			empty++
		}
		reason := "no pending stop was observed"
		switch {
		case s.pending && len(s.episodes) == 0:
			reason = "its pending stop did not end, which fails that sample"
		case s.pending:
			var parts []string
			for _, e := range s.episodes {
				parts = append(parts, e.describe())
			}
			reason = strings.Join(parts, "; ")
		}
		reasons = append(reasons, s.name+": "+reason)
	}
	switch {
	case inside > 0:
		return true, "", nil
	case empty > 0:
		return true, fmt.Sprintf("in none of %d traced samples was a chunk of the other listing taken while a stop was pending, although in %d of them that listing's chunks were taken both before a pending stop and after it ended: the run does not read the other listing while it waits", len(samples), empty), nil
	}
	return false, "", reasons
}

// pickRunTSummary writes the trace in a short form for the log: each word with its listing, runs of the same
// event counted.
func pickRunTSummary(events []pickRunTEvent) string {
	var parts []string
	for i := 0; i < len(events); {
		j := i
		for j < len(events) && events[j].listing == events[i].listing && events[j].word == events[i].word {
			j++
		}
		part := fmt.Sprintf("%d:%s", events[i].listing, events[i].word)
		if j-i > 1 {
			part += fmt.Sprintf("x%d", j-i)
		}
		parts = append(parts, part)
		i = j
	}
	return strings.Join(parts, " ")
}

// pickRunTChildren asks, without reaping and without naming a process, whether this process has children: "none"
// when it has none, "running" when it has one that has not exited, "unreaped" when one has exited and was not
// reaped, or why the query failed. waitid with WNOWAIT leaves every child as it was.
func pickRunTChildren() string {
	// The buffer is larger than siginfo_t on either system and zeroed, so that nothing waitable leaves a zero
	// signal number, which is the first 32-bit field on both.
	var info [128]byte
	for {
		_, _, errno := syscall.Syscall6(syscall.SYS_WAITID, pickRunTWaitAll, 0, uintptr(unsafe.Pointer(&info[0])), unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, 0, 0)
		switch {
		case errno == syscall.EINTR:
			continue
		case errno == syscall.ECHILD:
			return "none"
		case errno != 0:
			return "query failed: " + pkdTErrno(errno)
		case binary.NativeEndian.Uint32(info[0:4]) == 0:
			return "running"
		default:
			return "unreaped"
		}
	}
}

// pickRunTOptions are the options of every sample: the fixture's stand-in, environment and probe directory.
func pickRunTOptions(f *pickTFixture) Options {
	return Options{
		Executable: f.exe,
		Environ:    pickTEnviron(f.home, f.tmp),
		GatewayEnv: pickTGatewayEnv,
		Routes:     pickTNoRoutes(),
		TempDir:    f.probe,
		Timeout:    pickRunTBudget,
	}
}

// pickRunTRequireProbeEmpty requires that the directory Run made its private directory in is gone or empty. It
// reports a count, never a name.
func pickRunTRequireProbeEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		t.Errorf("the probe directory could not be read: %s", pkdTErrno(err))
	case len(entries) != 0:
		t.Errorf("the run left %d entries in its probe directory, want none", len(entries))
	}
}

// TestPickerRunPendingStop decides, inside Run itself, that a stop found pending does not stop the run from
// reading the other listing: Run reports through the trace that a test supplies with WithRunTrace. Each sample
// runs Run once in the test process on two listings, one that answers and exits at once and one whose output
// arrives in many chunks, and requires a verified verdict with both answers, a well-formed trace with chunks of
// the second listing, and both listings ended and reaped. Whether a pending stop occurs is up to the system: a
// sample that observed one logs which case it was. Whether the run reads the other listing while a stop is
// pending is judged over the case's samples, not per sample (pickRunTJudge): the case passes when any sample took
// a chunk of the other listing inside a pending stop's window, fails when none did although some sample shows that
// listing's chunks both before and after a pending stop, and otherwise logs that the point is not decided on this
// system, with the reason for each sample. The verdict, exactly one end per pending stop, reaping and containment
// are decided in every sample. The same run without a trace must be judged the same way.
func TestPickerRunPendingStop(t *testing.T) {
	tests := map[string]struct {
		plan   func() pickTPlan
		traced bool // the run's context carries a trace
		want   Result
	}{
		// Catches a run that never reports to its trace (no event at all), a pending stop that is never ended
		// or ends twice, a run that does not read the other listing while a stop is pending (over the
		// samples), an expired pending stop that still yields a verified verdict, and a run that reports the
		// listing unverified, loses either answer or leaves a child behind.
		"success: a run whose stop is pending still reads the other listing and verifies both": {
			plan:   pickRunTPlan,
			traced: true,
			want:   pickTMismatch,
		},
		// Catches a run that waits out a pending stop, or verifies the listing, only when a trace is present,
		// and otherwise reports it unverified as a stop that failed.
		"success: the same run without a trace is verified and stopped the same way": {
			plan: pickRunTPlan,
			want: pickTMismatch,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// The samples run one after another, so only one of them appends at a time.
			var samples []pickRunTSample
			pkdTSampled(t, true, func(t *testing.T) {
				f := pkdTNewFixture(t, tt.plan(), false)
				witness, err := pickTOpenWitness(f.witness)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					f.contain(witness)
					_ = unix.Close(witness)
				})
				// Reaping is decided only when this process had no child before the run.
				before := pickRunTChildren()
				if before != "none" {
					t.Errorf("fixture precondition not established, no verdict on reaping: before the run this process had children: %s", before)
				}
				ctx, trace := t.Context(), &pickRunTTrace{}
				if tt.traced {
					ctx = WithRunTrace(ctx, trace.record)
				}
				started := time.Now()
				got := Run(ctx, pickRunTOptions(f))
				elapsed := time.Since(started).Round(time.Millisecond)
				after := pickRunTChildren()
				events := trace.snapshot()

				t.Logf("observed on this system: Run returned after %v (verified %t, traced %t); trace of %d events: %s", elapsed, got.Unverified == "", tt.traced, len(events), pickRunTSummary(events))
				if diff := gocmp.Diff(tt.want, got, pickTResultOptions); diff != "" {
					t.Errorf("Run did not verify both listings with their answers (-want +got):\n%s", diff)
				}
				if tt.traced {
					episodes, problems := pickRunTCheck(events, got.Unverified == "")
					for _, problem := range problems {
						t.Error(problem)
					}
					for _, e := range episodes {
						t.Log(e.describe())
					}
					samples = append(samples, pickRunTSample{name: fmt.Sprintf("sample %d", len(samples)+1), episodes: episodes, pending: pickRunTPending(events)})
				}
				if before == "none" && after != "none" {
					t.Errorf("children of this process after Run returned: %s, want none", after)
				}
				if !pickTReadEOF(witness, time.Now().Add(pkdTGoneLimit)) {
					t.Errorf("a process of a listing's group still held the witness %v after Run returned", pkdTGoneLimit)
				}
				if held := f.count("held.*"); held != 0 {
					t.Errorf("%d listings ran to their own deadline: Run did not stop them", held)
				}
				if errs := f.count("error.*"); errs != 0 {
					t.Errorf("the stand-ins recorded %d errors of their own", errs)
				}
				pickRunTRequireProbeEmpty(t, f.probe)
			})
			if !tt.traced {
				return
			}
			switch decided, problem, reasons := pickRunTJudge(samples); {
			case problem != "":
				t.Error(problem)
			case !decided:
				t.Logf("not decided on this system: %s", strings.Join(reasons, "; "))
			default:
				t.Log("decided on this system: a sample took a chunk of the other listing while a stop was pending")
			}
		})
	}
}

// TestPickerRunTraceCheck decides how traces are read, on traces written here, so that each rule of pickRunTCheck
// and of pickRunTJudge is shown to reject what it names without depending on when a stop is pending. Each case is
// one or more samples, judged as one case of TestPickerRunPendingStop is.
func TestPickerRunTraceCheck(t *testing.T) {
	ev := func(listing int, word string) pickRunTEvent { return pickRunTEvent{listing: listing, word: word} }
	inside := []pickRunTEvent{ev(0, "chunk"), ev(1, "chunk"), ev(0, "pending"), ev(1, "chunk"), ev(0, "settled"), ev(1, "chunk")}
	empty := []pickRunTEvent{ev(1, "chunk"), ev(0, "chunk"), ev(0, "pending"), ev(0, "settled"), ev(1, "chunk")}
	onlyBefore := []pickRunTEvent{ev(1, "chunk"), ev(1, "chunk"), ev(0, "chunk"), ev(0, "pending"), ev(0, "settled")}
	none := []pickRunTEvent{ev(0, "chunk"), ev(1, "chunk"), ev(1, "chunk")}
	tests := map[string]struct {
		samples  [][]pickRunTEvent
		verified bool
		episodes int // over all samples
		problems int // of pickRunTCheck, over all samples
		decided  bool
		fails    bool // pickRunTJudge reports a problem
	}{
		"success: chunks of the other listing are taken while the stop is pending": {
			samples:  [][]pickRunTEvent{inside},
			verified: true,
			episodes: 1,
			decided:  true,
		},
		"success: no chunk of the other listing after the window is not decided": {
			samples:  [][]pickRunTEvent{onlyBefore},
			verified: true,
			episodes: 1,
		},
		"success: a chunk inside the window decides although no chunk of the other listing follows the window": {
			samples:  [][]pickRunTEvent{empty, {ev(1, "chunk"), ev(0, "pending"), ev(1, "chunk"), ev(0, "settled")}},
			verified: true,
			episodes: 2,
			decided:  true,
		},
		"success: no pending stop": {
			samples:  [][]pickRunTEvent{none},
			verified: true,
		},
		"error: no event at all": {
			samples:  [][]pickRunTEvent{nil},
			verified: true,
			problems: 1,
		},
		"error: no chunk of listing 1": {
			samples:  [][]pickRunTEvent{{ev(0, "chunk")}},
			verified: true,
			problems: 1,
		},
		"error: a pending stop is never ended": {
			samples:  [][]pickRunTEvent{{ev(1, "chunk"), ev(0, "chunk"), ev(0, "pending"), ev(1, "chunk")}},
			verified: true,
			problems: 1,
		},
		"error: an end without a pending stop": {
			samples:  [][]pickRunTEvent{{ev(1, "chunk"), ev(0, "settled")}},
			verified: true,
			problems: 1,
		},
		"error: a word other than the four and a third listing": {
			samples:  [][]pickRunTEvent{{ev(1, "chunk"), ev(0, "stopped"), ev(2, "chunk")}},
			verified: true,
			problems: 2,
		},
		"error: every decidable sample took no chunk of the other listing inside its window": {
			samples:  [][]pickRunTEvent{empty, onlyBefore, empty, none},
			verified: true,
			episodes: 3,
			decided:  true,
			fails:    true,
		},
		"success: one of several decidable samples took a chunk inside its window": {
			samples:  [][]pickRunTEvent{empty, empty, inside, none},
			verified: true,
			episodes: 3,
			decided:  true,
		},
		"success: no decidable sample is not decided": {
			samples:  [][]pickRunTEvent{onlyBefore, none, {ev(0, "chunk"), ev(0, "pending"), ev(0, "settled"), ev(1, "chunk")}},
			verified: true,
			episodes: 2,
		},
		"error: a listing reports pending again inside its own pending stop": {
			samples:  [][]pickRunTEvent{{ev(1, "chunk"), ev(0, "pending"), ev(0, "pending"), ev(1, "chunk"), ev(0, "settled")}},
			verified: true,
			episodes: 1,
			problems: 1,
			decided:  true,
		},
		"error: a listing reports a second pending stop after its first one ended": {
			samples:  [][]pickRunTEvent{{ev(1, "chunk"), ev(0, "pending"), ev(1, "chunk"), ev(0, "settled"), ev(0, "pending"), ev(0, "settled")}},
			verified: true,
			episodes: 2,
			problems: 1,
			decided:  true,
		},
		"error: an expired pending stop with a verified verdict": {
			samples:  [][]pickRunTEvent{{ev(0, "chunk"), ev(0, "pending"), ev(1, "chunk"), ev(0, "expired")}},
			verified: true,
			episodes: 1,
			problems: 1,
			decided:  true,
		},
		"success: an expired pending stop with an unverified verdict": {
			samples:  [][]pickRunTEvent{{ev(0, "chunk"), ev(0, "pending"), ev(1, "chunk"), ev(0, "expired")}},
			episodes: 1,
			decided:  true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var samples []pickRunTSample
			var problems []string
			episodes := 0
			for i, events := range tt.samples {
				got, found := pickRunTCheck(events, tt.verified)
				episodes += len(got)
				problems = append(problems, found...)
				samples = append(samples, pickRunTSample{name: fmt.Sprintf("sample %d", i+1), episodes: got, pending: pickRunTPending(events)})
			}
			if episodes != tt.episodes || len(problems) != tt.problems {
				t.Errorf("pickRunTCheck over %d samples = %d episodes and problems %q, want %d episodes and %d problems", len(tt.samples), episodes, problems, tt.episodes, tt.problems)
			}
			decided, problem, reasons := pickRunTJudge(samples)
			if decided != tt.decided || (problem != "") != tt.fails {
				t.Errorf("pickRunTJudge = decided %t, problem %q (reasons %q), want decided %t, a problem %t", decided, problem, reasons, tt.decided, tt.fails)
			}
		})
	}
}

// pickRunTPanic is the value the panicking recorder panics with: the listing and word of the call it panicked at.
type pickRunTPanic struct {
	listing int
	word    string
}

// pickRunTPanicker is a recorder that panics. Without whilePending it panics on the first chunk of listing 1,
// whatever the state of the run. With whilePending it panics on the first chunk of the companion of a pending
// stop (a chunk of one listing reported while the other listing's stop is pending), so that Run unwinds with a
// stop still pending, and at every "settled" or "expired", including one Run reports while it unwinds. It
// records each call, and each panic it is about to throw, under its mutex, then panics outside it.
type pickRunTPanicker struct {
	whilePending bool
	mu           sync.Mutex
	events       []pickRunTEvent
	panics       []pickRunTPanic
	chunked      bool    // the chunk panic point was reached
	pending      [2]bool // the listing's stop is pending by the calls seen so far
}

// record is the function the sample hands to Run through WithRunTrace.
func (p *pickRunTPanicker) record(listing int, event string) {
	p.mu.Lock()
	p.events = append(p.events, pickRunTEvent{listing: listing, word: event, at: time.Now()})
	var fire bool
	known := listing == 0 || listing == 1
	switch {
	case event == "chunk" && !p.chunked && !p.whilePending:
		fire = listing == 1
	case event == "chunk" && !p.chunked && known:
		fire = p.pending[1-listing]
	case event == "pending" && known:
		p.pending[listing] = true
	case (event == "settled" || event == "expired") && known:
		p.pending[listing] = false
		fire = p.whilePending
	}
	if fire && event == "chunk" {
		p.chunked = true
	}
	value := pickRunTPanic{listing: listing, word: event}
	if fire {
		p.panics = append(p.panics, value)
	}
	p.mu.Unlock()
	if fire {
		panic(value)
	}
}

// snapshot returns copies of the calls and of the panics thrown so far.
func (p *pickRunTPanicker) snapshot() ([]pickRunTEvent, []pickRunTPanic) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.events), slices.Clone(p.panics)
}

// pickRunTRecover calls run and returns the value of a panic that left it, and whether one did. It recovers only
// after run's own deferred calls have finished, so whatever run cleans up while unwinding is done by then.
func pickRunTRecover(run func()) (recovered any, panicked bool) {
	panicked = true
	defer func() {
		if panicked {
			recovered = recover()
		}
	}()
	run()
	panicked = false
	return nil, false
}

// TestPickerRunRecorderPanic decides what is left behind when the trace's function panics inside Run: the panic
// reaches the caller as the recorder's own value, and by then Run has stopped and reaped both listings, nothing of
// their groups holds the witness, no stand-in reached its own deadline or recorded an error, and the probe
// directory is gone or empty. A sample whose recorder never reached a panic point is no evidence and logs that
// the point is not decided on this system: in the case that panics while a stop is pending, that is every sample
// on a system where no stop is found pending. Run is called in the test process, as in TestPickerRunPendingStop,
// and each case takes pkdTSamples samples.
func TestPickerRunRecorderPanic(t *testing.T) {
	tests := map[string]struct {
		whilePending bool // the recorder panics on a companion's chunk while a stop is pending, and at every end
	}{
		// Catches a run whose cleanup does not run when the trace panics in its loop, so that a listing is left
		// running or unreaped, or that swallows the panic.
		"success: a recorder that panics on the companion listing's first chunk leaves no child, holder or file behind": {},
		// Catches a run that, unwinding with a stop still pending, does not end and reap that listing, and a run
		// that cleans up both listings in one loop which also reports the end of a pending stop: the end's panic
		// during the unwinding leaves the rest of that loop undone.
		"success: a recorder that panics while a stop is pending and when its end is reported leaves no child, holder or file behind": {
			whilePending: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pkdTSampled(t, true, func(t *testing.T) {
				f := pkdTNewFixture(t, pickRunTPlan(), false)
				witness, err := pickTOpenWitness(f.witness)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					f.contain(witness)
					_ = unix.Close(witness)
				})
				before := pickRunTChildren()
				if before != "none" {
					t.Errorf("fixture precondition not established, no verdict on reaping: before the run this process had children: %s", before)
				}
				recorder := &pickRunTPanicker{whilePending: tt.whilePending}
				opts := pickRunTOptions(f)
				recovered, panicked := pickRunTRecover(func() { Run(WithRunTrace(t.Context(), recorder.record), opts) })
				after := pickRunTChildren()
				events, panics := recorder.snapshot()

				t.Logf("observed on this system: Run panicked %t; the recorder panicked %d times %v; trace of %d events: %s", panicked, len(panics), panics, len(events), pickRunTSummary(events))
				switch {
				case len(panics) == 0 && !panicked:
					t.Log("not decided on this system: the recorder never reached a panic point, so this sample is no evidence about a run that unwinds")
				case len(panics) == 0:
					t.Errorf("Run panicked with a %T although the recorder never panicked", recovered)
				case !panicked:
					t.Errorf("the recorder panicked %d times but Run returned normally: the panic did not reach the caller", len(panics))
				default:
					value, ok := recovered.(pickRunTPanic)
					if !ok || !slices.Contains(panics, value) {
						t.Errorf("the panic that reached the row is a %T, not a value the recorder panicked with", recovered)
					}
				}
				if tt.whilePending && len(panics) != 0 && !slices.ContainsFunc(panics, func(p pickRunTPanic) bool { return p.word != "chunk" }) {
					t.Log("not decided on this system for an end's panic: no pending stop's end was reported in this sample")
				}
				if before == "none" && after != "none" {
					t.Errorf("children of this process after Run unwound: %s, want none", after)
				}
				if !pickTReadEOF(witness, time.Now().Add(pkdTGoneLimit)) {
					t.Errorf("a process of a listing's group still held the witness %v after Run unwound", pkdTGoneLimit)
				}
				if held := f.count("held.*"); held != 0 {
					t.Errorf("%d listings ran to their own deadline: Run did not stop them", held)
				}
				if errs := f.count("error.*"); errs != 0 {
					t.Errorf("the stand-ins recorded %d errors of their own", errs)
				}
				pickRunTRequireProbeEmpty(t, f.probe)
			})
		})
	}
}
