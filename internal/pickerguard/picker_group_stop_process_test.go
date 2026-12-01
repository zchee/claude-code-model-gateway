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
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// Process ownership in these rows. Unlike the rows of picker_process_test.go, these call the package's own start
// and stop paths in the test process itself, because a group stop is decided by the parent of the group's leader:
// the kernel's answer to the group signal, and the package's acceptance of it, depend on the leader being this
// process's own unreaped child. Every process a row starts is one of:
//   - the listing: the stand-in script of pkdTNewFixture, which execs this test binary as the stand-in helper.
//     The row starts it through listing.start, as Run does, so it is a direct child of this process and leads a
//     process group of its own. The row alone signals it, through the group it leads or through its handle, and
//     asks whether it is waitable (pkdTWaitable, which does not reap) or waits for its exit note (pkdTExitWake),
//     only while it is unreaped, so that neither the process ID nor the group ID can have been reused. The row reaps it exactly once, through its own stop or through listing.stop;
//     a cleanup registered right after the start calls listing.stop, which does nothing once the listing is
//     reaped, so every exit of the row reaps it. The stand-in ends itself pickTLife plus pickTExitGrace after its
//     own code started, after the venue guard, which bounds itself (pickTGuardBound).
//   - the member: in the row whose leader exits while a member of its group is alive, the listing's script first
//     starts this test binary as the linger helper in the background, in the listing's process group, with its
//     standard output and error on the null device, then execs the stand-in. The member's parent is the
//     stand-in, which does not wait for it; once the stand-in has exited, the system's reaper adopts and reaps it.
//     The row signals it only through the group signal of the stop. It ends itself pickTLingerLife after its
//     own code started, after the venue guard.
// The rows read the process table only for the group they own: the census of that group and, on Linux, the
// leader's own entry.
//
// The witness is the FIFO of pkdTNewFixture. The row opens its read end before it starts the listing; the
// stand-in and the member acquire it as their first act and keep it until they end. After the row's stop and
// reap, end of input on the witness within pkdTGoneLimit means that no process of the group holds it; the
// cleanup then closes admission and drains it as pickTFixture.contain does, before the fixtures are removed.
// Every process of a row sees TMPDIR set to the row's fixture directory and writes only below that directory.
//
// A failing row prints only its own observations: labels, counts, booleans, errno names and numbers, process
// states and durations. It never prints the stand-in's arguments, an environment, a command name or a process
// record, so its fixture is built here rather than with pickTNewFixture, whose failure dump prints them.

const (
	// pkdTPreconditionLimit is one row's budget, counted from the listing's start, for every precondition it
	// establishes before its stop: the answer (after the stand-in's venue guard), the member, the end of output
	// and the leader's exit. It is well under the package's default budget of 20000 ms. A precondition not met
	// by then is reported as not established, not as a verdict on the product.
	pkdTPreconditionLimit = 12 * time.Second
	// pkdTRecheck is how long after a failed group signal the row takes its census again, before the reap.
	pkdTRecheck = 250 * time.Millisecond
	// pkdTGoneLimit bounds the wait for end of input on the witness after the stop and the reap.
	pkdTGoneLimit = 2 * time.Second
	// pkdTExpiryMargin is kept before the earliest moment the member's own exit timer can end it, pickTLingerLife
	// after the listing started: an end of input observed before then can only have been caused by the stop.
	pkdTExpiryMargin = time.Second
	// pkdTWakeStep bounds one wait between two waitability checks.
	pkdTWakeStep = 50 * time.Millisecond
	// pkdTWitnessEOF and pkdTWitnessHeld are the states of the witness that pkdTWitnessState reads.
	pkdTWitnessEOF  = "end of input"
	pkdTWitnessHeld = "held"
	// pkdTMemberReady is the name of the file in the report directory where the member writes "held".
	pkdTMemberReady = "member-ready"
	// pkdTSamples is how many listings a row in Run's timing starts, one after another, each its own sample of
	// where the leader is in its exit when the stop meets it; the row fails when any sample fails.
	pkdTSamples = 5
)

// pkdTAnswer is the complete answer every stand-in of these rows writes, with its line ending.
var pkdTAnswer = pickTResponse(pickTNativeModels) + "\n"

// pkdTNativeRows are the rows of pickTNativeModels, the answer of every stand-in in these rows.
var pkdTNativeRows = []Row{
	{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")},
	{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: new("claude-sonnet-5")},
}

// pkdTAnswerAndExit is a stand-in that writes its complete answer and exits at once, as in every failing row of
// the hosted macOS run; pkdTAnswerAndHold answers and keeps running until its own deadline.
var (
	pkdTAnswerAndExit = pickTPlan{Native: pickTScript{Stdout: pkdTAnswer}}
	pkdTAnswerAndHold = pickTPlan{Native: pickTScript{Stdout: pkdTAnswer, Hold: true}}
)

// pkdTSampled runs row once, or, in Run's timing, pkdTSamples times as subtests, each with its own fixture and
// listing.
func pkdTSampled(t *testing.T, atAnswer bool, row func(t *testing.T)) {
	if !atAnswer {
		row(t)
		return
	}
	for i := range pkdTSamples {
		t.Run(fmt.Sprintf("sample %d", i+1), row)
	}
}

// pkdTNewFixture creates one row's fixture as pickTNewFixture does, without its failure dump: the witness FIFO
// in a directory of its own, the stand-in script and the plan. The script only execs this test binary's stand-in
// helper with the report directory and the witness path as its first arguments and the working directory on
// descriptor 3; with member it first starts the linger helper in the background, in the same process group.
// Without job control the shell gives that background command the null device as standard input, so the
// initialize line reaches only the stand-in, and the explicit redirections keep the member off the listing's
// output.
func pkdTNewFixture(t *testing.T, plan pickTPlan, member bool) *pickTFixture {
	t.Helper()
	root := t.TempDir()
	f := &pickTFixture{
		t:       t,
		exe:     filepath.Join(root, "bin", "claude"),
		report:  filepath.Join(root, "report"),
		home:    filepath.Join(root, "home"),
		probe:   filepath.Join(root, "probe"),
		tmp:     filepath.Join(root, "tmp"),
		witness: filepath.Join(root, "witness", "fifo"),
	}
	for _, dir := range []string{filepath.Dir(f.exe), f.report, f.home, f.probe, f.tmp, filepath.Dir(f.witness)} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := unix.Mkfifo(f.witness, 0o600); err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	helper := func(name string, args ...string) string {
		words := []string{pickTShellQuote(self), pickTShellQuote("-test.run=^TestGatewayFixtureHelper$"), "--", pickTShellQuote("--gatewaytest-helper=" + name)}
		for _, arg := range args {
			words = append(words, pickTShellQuote(arg))
		}
		return strings.Join(words, " ")
	}
	script := "#!/bin/sh\n"
	if member {
		script += helper(pickTLingerHelper, f.witness, filepath.Join(f.report, pkdTMemberReady)) + " 3<. >/dev/null 2>&1 &\n"
	}
	script += "exec " + helper(pickTStandInHelper, f.report, f.witness) + ` "$@" 3<.` + "\n"
	if err := os.WriteFile(f.exe, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.report, "plan.json"), encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	return f
}

// pkdTRun is one row's listing: its fixture, the listing the row started, the leader's process ID, when it
// started and the row's precondition deadline, the read end of the witness, the bytes of output the row
// received, the watch for the leader's exit, whether the row's preconditions hold, and the facts it logs.
type pkdTRun struct {
	t           *testing.T
	f           *pickTFixture
	l           *listing
	pid         int
	started     time.Time
	deadline    time.Time
	witness     int
	received    int
	wake        func(d time.Duration)
	established bool
	facts       []string
}

// pkdTStart creates the fixture of plan, opens the witness, starts one native listing through the package's own
// start path, in a private directory inside the fixture's probe directory, as Run does, and registers the
// optional wake-up on its leader's exit. Cleanups, in the order they run: ending the wake-up; listing.stop, which reaps the
// listing unless the row already did; removal of the private directory; closing admission to the witness and
// draining it.
func pkdTStart(t *testing.T, plan pickTPlan, member bool) *pkdTRun {
	t.Helper()
	f := pkdTNewFixture(t, plan, member)
	witness, err := pickTOpenWitness(f.witness)
	if err != nil {
		t.Fatal(err)
	}
	r := &pkdTRun{t: t, f: f, l: &listing{}, witness: witness, established: true}
	t.Cleanup(func() {
		f.contain(witness)
		_ = unix.Close(witness)
	})
	dir, err := os.MkdirTemp(f.probe, "model-gateway-picker-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	native, _ := listingEnvs(pickTEnviron(f.home, f.tmp), pickTGatewayEnv)
	r.started = time.Now()
	r.deadline = r.started.Add(pkdTPreconditionLimit)
	if err := r.l.start(f.exe, f.exe, native, dir); err != nil {
		t.Fatalf("the listing did not start: %s", pkdTErrno(err))
	}
	t.Cleanup(r.l.stop)
	r.pid = r.l.cmd.Process.Pid
	wake, release, err := pkdTExitWake(r.pid)
	if err != nil {
		r.fact("exit wake-up of the leader: not available, the row polls instead: %s", pkdTErrno(err))
		wake = time.Sleep
	} else {
		t.Cleanup(release)
	}
	r.wake = wake
	return r
}

// fact records one observation for the row's log.
func (r *pkdTRun) fact(format string, args ...any) {
	r.facts = append(r.facts, fmt.Sprintf(format, args...))
}

// logFacts logs the row's observations on macOS, where they are the evidence the hosted run needs, and on any
// failure elsewhere.
func (r *pkdTRun) logFacts() {
	if runtime.GOOS == "darwin" || r.t.Failed() {
		r.t.Logf("observed on %s (preconditions established: %t):\n  %s", runtime.GOOS, r.established, strings.Join(r.facts, "\n  "))
	}
}

// notEstablished fails the row for a fixture precondition it could not establish. The row still stops and reaps
// its listing and logs what it observed, but it gives no verdict on the product.
func (r *pkdTRun) notEstablished(format string, args ...any) {
	r.established = false
	r.t.Errorf("fixture precondition not established, no verdict on the product: "+format, args...)
}

// take hands one chunk of output to the listing, counting the bytes received.
func (r *pkdTRun) take(chunk []byte, open bool) {
	r.received += len(chunk)
	r.l.take(chunk, open)
}

// awaitAnswer reads the listing's output as Run does until the listing is decided, at the latest at the row's
// deadline, and records how it was decided and how many bytes arrived. When the deadline fires, a chunk that is
// already waiting is still taken.
func (r *pkdTRun) awaitAnswer() {
	l := r.l
	timer := time.NewTimer(time.Until(r.deadline))
	defer timer.Stop()
	ended, expired := false, false
	for !l.decided {
		select {
		case chunk, open := <-l.undecided():
			r.take(chunk, open)
			ended = !open
		case <-timer.C:
			select {
			case chunk, open := <-l.undecided():
				r.take(chunk, open)
				ended = !open
			default:
			}
			if !l.decided {
				l.decided, expired = true, true
			}
		}
	}
	var how string
	switch {
	case l.rows != nil:
		how = "by a control response"
	case ended:
		how = "by the end of output without a control response"
	case expired:
		how = "by the row's precondition deadline without a control response"
	default:
		how = "by a control response whose models are not an array"
	}
	r.fact("answer (the row's own read, as Run reads): decided %s after %v; received %d of the %d bytes the stand-in writes; %d rows parsed (nil: %t); %d bytes after the last line ending",
		how, time.Since(r.started).Round(time.Millisecond), r.received, len(pkdTAnswer), len(l.rows), l.rows == nil, len(l.pending))
	if r.received < len(pkdTAnswer) {
		r.fact("answer: the stand-in ignores the result of its own write, so whether the missing bytes were never written or written and not read is undecided")
	}
}

// awaitEnd reads and discards the listing's remaining output until its end, at the latest at the row's deadline,
// and reports whether the end came: every writer of the pipe, the leader included, has closed it.
func (r *pkdTRun) awaitEnd() bool {
	timer := time.NewTimer(time.Until(r.deadline))
	defer timer.Stop()
	for {
		select {
		case chunk, open := <-r.l.chunks:
			r.received += len(chunk)
			if !open {
				return true
			}
		case <-timer.C:
			select {
			case chunk, open := <-r.l.chunks:
				r.received += len(chunk)
				return !open
			default:
				return false
			}
		}
	}
}

// awaitExited establishes that the leader, this process's own unreaped child, has settled in its exit: its
// output ended and it is waitable as exited, asked without reaping it and without the group census, by the row's
// deadline. The exit note only wakes the row early: it is posted before the process is waitable. Without that
// the row reports the precondition as not established.
func (r *pkdTRun) awaitExited() {
	if !r.established {
		return
	}
	if !r.awaitEnd() {
		r.notEstablished("the listing's output did not end by the row's deadline")
		return
	}
	for {
		waitable, how, err := pkdTWaitable(r.pid)
		switch {
		case err != nil:
			r.notEstablished("asking whether the leader is waitable failed: %s", pkdTErrno(err))
			return
		case waitable:
			r.fact("leader exit (waitability, independent of the group census): %s, after %v", how, time.Since(r.started).Round(time.Millisecond))
			return
		case !time.Now().Before(r.deadline):
			r.notEstablished("the leader was not waitable as exited by the row's deadline: %s", how)
			return
		}
		r.wake(min(time.Until(r.deadline), pkdTWakeStep))
	}
}

// awaitMember establishes that the member holds the witness: its ready file reads exactly "held" by the row's
// deadline. Reading the whole content, rather than testing that the name exists, does not take a file the member
// is still writing for its publication.
func (r *pkdTRun) awaitMember() {
	if !r.established {
		return
	}
	ready := filepath.Join(r.f.report, pkdTMemberReady)
	for {
		data, err := pkdTReadSmall(ready)
		switch {
		case err == nil && string(data) == "held":
			r.fact("member: holds the witness after %v", time.Since(r.started).Round(time.Millisecond))
			return
		case err != nil && !errors.Is(err, fs.ErrNotExist):
			r.notEstablished("the member's ready file could not be read: %s", pkdTErrno(err))
			return
		}
		if !time.Now().Before(r.deadline) {
			r.notEstablished("the member did not report holding the witness by the row's deadline")
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// requireMemberAlive establishes, just before the stop, that only the stop can end the member within the gone
// window: a process of the group still holds the witness (the leader has exited, so it is the member), and the
// member's own exit timer, armed no earlier than the listing's start, cannot fire before that window and a
// margin have passed.
func (r *pkdTRun) requireMemberAlive() {
	if !r.established {
		return
	}
	if elapsed := time.Since(r.started); elapsed+pkdTGoneLimit+pkdTExpiryMargin >= pickTLingerLife {
		r.notEstablished("the stop comes %v after the start, so the member's own exit timer could end it within the gone window", elapsed.Round(time.Millisecond))
		return
	}
	if state := pkdTWitnessState(r.witness); state != pkdTWitnessHeld {
		r.notEstablished("just before the stop the witness was not held: %s", state)
	}
}

// observe records a census snapshot of the group, a query separate from the stop and taken at the moment named.
func (r *pkdTRun) observe(when string) {
	r.fact("census snapshot %s (a separate query): %s", when, pkdTGroupCensus(r.pid))
}

// probe records signal 0, which delivers nothing, to the group the row's leader leads and to the leader through
// its handle: separate calls, not the stop's own.
func (r *pkdTRun) probe(when string) {
	r.fact("separate probe %s, signal 0 to the group: %s; signal 0 through the leader's handle: %s", when,
		pkdTErrno(unix.Kill(-r.pid, 0)), pkdTErrno(r.l.cmd.Process.Signal(syscall.Signal(0))))
}

// stopOnce is the row's one stop of the listing, in the order listing.stop takes: the package's group signal
// (killGroup), the leader alone through its handle when that failed, the single wait, then the pipes and the
// reader. It records the stop call's normalized result, a census snapshot after it and, when it failed, another
// pkdTRecheck later, all before the reap. It requires the wait to give the child's process state and returns the
// group signal's error.
func (r *pkdTRun) stopOnce() error {
	l := r.l
	signalErr := killGroup(l.cmd.Process)
	r.fact("the stop's own group signal, killGroup, normalized result (no error merges delivery, ESRCH and an accepted EPERM): %s", pkdTErrno(signalErr))
	r.observe("just after the stop's group signal")
	if signalErr != nil {
		time.Sleep(pkdTRecheck)
		r.observe(fmt.Sprintf("%v after the stop's group signal", pkdTRecheck))
		_ = l.cmd.Process.Kill()
	}
	waitErr := l.cmd.Wait()
	l.reaped, l.stopFailed = true, signalErr != nil
	_ = l.stdin.Close()
	close(l.done)
	_ = l.stdout.Close()
	<-l.exited
	r.requireProcessState(waitErr)
	return signalErr
}

// requireProcessState requires the reap to have given the child's process state: an exit or a death by signal
// is expected, a failure of the wait itself is not.
func (r *pkdTRun) requireProcessState(waitErr error) {
	var exitErr *exec.ExitError
	state := r.l.cmd.ProcessState
	if state == nil || (waitErr != nil && !errors.As(waitErr, &exitErr)) {
		r.t.Errorf("the reap gave no process state of the leader: %s", pkdTErrno(waitErr))
		return
	}
	r.fact("reap: process state %q", state.String())
}

// requireGone requires end of input on the witness within pkdTGoneLimit after the listing was stopped and reaped:
// then no process of its group holds it. It returns the moment the end of input was observed, or the zero time.
// A witness that cannot be read is no evidence either way and is reported as such.
func (r *pkdTRun) requireGone() time.Time {
	until := time.Now().Add(pkdTGoneLimit)
	for {
		state := pkdTWitnessState(r.witness)
		switch {
		case state == pkdTWitnessEOF:
			at := time.Now()
			r.fact("witness: end of input observed %v after the start", at.Sub(r.started).Round(time.Millisecond))
			return at
		case state != pkdTWitnessHeld:
			r.notEstablished("the witness could not be read after the stop: %s", state)
			return time.Time{}
		case !time.Now().Before(until):
			r.t.Errorf("a process of the listing's group still held the witness %v after the stop and the reap", pkdTGoneLimit)
			return time.Time{}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// requireGoneByStop is requireGone for the row with a member: an end of input counts as caused by the stop only
// when it was observed before the earliest moment the member's own exit timer could end it, its timer being
// armed no earlier than the listing's start. Observed later, whether the stop ended the member is inconclusive.
func (r *pkdTRun) requireGoneByStop() {
	at := r.requireGone()
	earliest := r.started.Add(pickTLingerLife - pkdTExpiryMargin)
	if !at.IsZero() && !at.Before(earliest) {
		r.notEstablished("the end of input was observed %v after the start, not before the member's earliest natural exit (%v): whether the stop ended the member is inconclusive",
			at.Sub(r.started).Round(time.Millisecond), pickTLingerLife-pkdTExpiryMargin)
	}
}

// pkdTWitnessState reads the witness once without waiting: pkdTWitnessEOF when no process holds it for writing,
// pkdTWitnessHeld when one does, or the read's errno, which is evidence of neither.
func pkdTWitnessState(fd int) string {
	var buf [64]byte
	for {
		n, err := unix.Read(fd, buf[:])
		switch {
		case err == nil && n == 0:
			return pkdTWitnessEOF
		case err == nil, errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EAGAIN):
			return pkdTWitnessHeld
		default:
			return "read failed: " + pkdTErrno(err)
		}
	}
}

// pkdTReadSmall reads a regular file of the row's fixture, at most 64 bytes plus one; a longer file is an error.
func pkdTReadSmall(name string) ([]byte, error) {
	f, err := os.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(f, 65))
	if err == nil && len(data) > 64 {
		err = errors.New("longer than 64 bytes")
	}
	return data, err
}

// pkdTErrno describes an error as its errno, by name and number, with its classes, or says that it carries none.
// It never names a command or an environment.
func pkdTErrno(err error) string {
	if err == nil {
		return "no error"
	}
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return fmt.Sprintf("no errno (%v)", err)
	}
	return fmt.Sprintf("%s, errno %d (EPERM %t, ESRCH %t): %v", unix.ErrnoName(errno), int(errno), errors.Is(err, unix.EPERM), errors.Is(err, unix.ESRCH), err)
}

// TestPickerGroupStopStates decides what the package's group stop does to a listing's process group in each state
// a leader can be in when Run stops it, and logs, on macOS always and elsewhere on failure, the stop call's
// normalized result, census snapshots of the group and signal-0 probes, each labelled as what it is. Each row
// starts its own listing and stops it once, in the order listing.stop takes, so that the group signal's own
// error is observed; the row in Run's timing does so for each of its samples.
func TestPickerGroupStopStates(t *testing.T) {
	tests := map[string]struct {
		plan   pickTPlan
		member bool // a member of the leader's group is alive when the leader exits
		exited bool // the row stops the group only after the leader's exit is confirmed
		// atAnswer: the stop follows the parsed answer with nothing in between, as in Run, so the row observes
		// nothing before it, and takes pkdTSamples samples.
		atAnswer bool
		// signalNil: the package's group-stop contract fixes a nil error for the group signal in this state.
		signalNil bool
	}{
		// Catches a stop that counts a group whose only process is its exited, unreaped leader as not stopped,
		// such as an acceptance on macOS that does not recognise that state in the kernel's census of the group.
		"success: a group whose exited leader is not yet reaped is stopped without an error": {
			plan:      pkdTAnswerAndExit,
			exited:    true,
			signalNil: true,
		},
		// Catches a stop that signals the leader alone, so the member, which holds the witness and whose own
		// timer cannot end it within the gone window, outlives it, and a stop that reports an error because the
		// leader had exited first.
		"success: a group whose leader exited while a member is alive is stopped with that member": {
			plan:      pkdTAnswerAndExit,
			member:    true,
			exited:    true,
			signalNil: true,
		},
		// Catches a stop that does not end a running leader, which then runs to its own deadline and writes its
		// held marker, and one that reports an error for a group it ended.
		"success: a group whose leader is alive is stopped without an error": {
			plan:      pkdTAnswerAndHold,
			signalNil: true,
		},
		// A diagnostic in Run's timing, not a proof of delivery: it catches a stop that, meeting a leader in the
		// middle of its exit, neither ends nor reaps the group, which a leader ending on its own also satisfies.
		// The group signal's own error in this state is not fixed by the package's group-stop contract, which
		// names only a lone unreaped leader; it is the fact this row logs.
		"success: a group whose leader is exiting right after its answer is ended and reaped": {
			plan:     pkdTAnswerAndExit,
			atAnswer: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pkdTSampled(t, tt.atAnswer, func(t *testing.T) {
				r := pkdTStart(t, tt.plan, tt.member)
				defer r.logFacts()
				r.awaitAnswer()
				if r.l.rows == nil {
					r.notEstablished("the stand-in's answer was not parsed, so the row does not reach the state it names")
				}
				if tt.member {
					r.awaitMember()
				}
				if tt.exited {
					r.awaitExited()
				}
				if tt.member {
					r.requireMemberAlive()
				}
				if !tt.atAnswer {
					r.observe("before the stop")
					r.probe("before the stop")
				}
				signalErr := r.stopOnce()
				if r.established && tt.signalNil && signalErr != nil {
					t.Errorf("the stop's group signal failed: %s; want no error, so that Run would not report the listing unverified", pkdTErrno(signalErr))
				}
				if tt.member {
					r.requireGoneByStop()
				} else {
					r.requireGone()
				}
				if held := r.f.count("held.*"); held != 0 {
					t.Errorf("the leader ran to its own deadline: the stop did not end it")
				}
				if errs := r.f.count("error.*"); errs != 0 {
					t.Errorf("the stand-in recorded %d errors of its own", errs)
				}
			})
		})
	}
}

// TestPickerFastExitListing separates the two causes for which Run reports a listing unverified, for a stand-in
// that writes its complete answer and exits at once: the rows were not parsed, or the stop of the listing's
// process group was recorded as failed. Each row requires one of them, with its own diagnostic, and stops the
// listing through listing.stop, as Run does; the row in Run's timing does so for each of its samples.
func TestPickerFastExitListing(t *testing.T) {
	tests := map[string]struct {
		exited bool   // the listing is stopped only after its leader's exit is confirmed
		check  string // "rows": the parsed rows; "stop": the stop's outcome
		// atAnswer: the stop follows the parsed answer at once, as in Run, and the row takes pkdTSamples samples.
		atAnswer bool
	}{
		// Catches a reader that loses a complete answer whose writer exits at once after it, so that the answer
		// and the end of output arrive together.
		"success: the complete answer of a child that exits at once is parsed": {
			check: "rows",
		},
		// A diagnostic in Run's timing, each sample its own child: it catches a stop that records a failure for a
		// listing whose child answered and exited at once, stopped as soon as its answer is parsed; Run then
		// reports the verified listing unverified. Passing samples cannot exclude the race.
		"success: stopping a listing whose child answered and exited at once is not a failure": {
			check:    "stop",
			atAnswer: true,
		},
		// Catches a stop that records a failure when the leader exited before the group signal and is not yet
		// reaped.
		"success: stopping a listing whose answered child exited and is not yet reaped is not a failure": {
			exited: true,
			check:  "stop",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pkdTSampled(t, tt.atAnswer, func(t *testing.T) {
				r := pkdTStart(t, pkdTAnswerAndExit, false)
				defer r.logFacts()
				r.awaitAnswer()
				if tt.check == "rows" {
					if r.received < len(pkdTAnswer) {
						// Only a complete answer can be parsed wrongly; without one the row gives no verdict.
						r.notEstablished("the stand-in's complete answer did not arrive (%d of %d bytes)", r.received, len(pkdTAnswer))
					} else if diff := gocmp.Diff(pkdTNativeRows, r.l.rows); diff != "" {
						t.Errorf("the listing's answer was not parsed into its rows (-want +got):\n%s", diff)
					}
					r.l.stop()
					r.requireProcessState(nil)
					return
				}
				if r.l.rows == nil {
					r.notEstablished("the stand-in's answer was not parsed, so this row does not decide the stop")
				}
				if tt.exited {
					r.awaitExited()
				}
				r.l.stop()
				r.requireProcessState(nil)
				r.fact("listing.stop (the product's stop path): reaped %t, group signal recorded as failed %t", r.l.reaped, r.l.stopFailed)
				if r.established && r.l.stopFailed {
					t.Errorf("listing.stop recorded that the group signal failed, so Run reports this answered listing unverified; TestPickerGroupStopStates logs the group signal's result in the same state")
				}
				r.requireGone()
			})
		})
	}
}
