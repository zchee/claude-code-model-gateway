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
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// Process ownership in TestProxyOwnerGaps. No test code signals, waits for or probes a process by its number. Every
// process a row starts is one of:
//   - the row process: this test binary, entered through TestProxyOwnerGapsRow with its exact selector, argument shape,
//     isolated environment, result descriptor and working directory, started, bounded and reaped by pcogRunRow alone.
//     It arms its own exit timer before anything else, builds the fixture and the owner under test with the rig of
//     TestProxyChildOwner, and drives them;
//   - a stand-in proxy: the rig's perl script, started by the owner under test, which alone signals and reaps it. Its
//     first statement arms its own exit timer; it reports ready only after it set its SIGTERM disposition, and it
//     serves until the rig's release pipe ends;
//   - children of the code under test: the owner's version query, which the owner reaps, and the native queries of
//     procinfo, which procinfo reaps.
// A stand-in the owner fails to reap ends by its own exit timer and is reaped by the system after the row process
// exits. Every hold a row places on the owner ends at the row's explicit release, at the rig's abort when the row
// finishes, or at its own watchdog, and records which of the three ended it. Every call into the owner whose return a
// row waits for runs on its own goroutine with a buffered result and a bound, so that a call that does not return or
// panics leaves a missing witness instead of a stuck or crashed row process.
//
// The row process's environment is the one TestProxyChildOwner's row process has: a stand-in refuses to serve under
// any variable name outside the rig's fixture names, and that environment's one name is among them. The selector and
// the row argument keep the two entries apart.
//
// A row's outcome is one of two kinds, never both. An assertion is COMPARED only once every witness its comparison
// depends on was established; a COMPARED assertion that differs is a product verdict, and the assertions of that row
// that were not compared are then only logged. A row with no differing COMPARED assertion and an assertion NOT
// COMPARED is UNDETERMINED: it fails, naming each missing witness, and is never a product verdict.

const (
	// pcogChildEntry selects the entry of the row process.
	pcogChildEntry = "-test.run=^TestProxyOwnerGapsRow$"
	// pcogRowArg tells the entry that it is the row process.
	pcogRowArg = "pcog-row"
	// pcogMutationEntry is the private entry, in the row directory outside the state root, that the admitted mutation
	// writes; pcogMutationContent is what it writes there.
	pcogMutationEntry   = "pcog-mutation"
	pcogMutationContent = "pcog: written by the admitted mutation\n"
	// pcogReplacedVersion is the version of a replacement record; the stand-in's normalised version is 1.2.3.
	pcogReplacedVersion = "9.9.9"
	// pcogRefused is the measured value of a child reference the owner refused.
	pcogRefused = "refused"
	// pcogNoTransfer is the measured value of a Start that transferred no child.
	pcogNoTransfer = "no transfer"
	// pcogCapturedUnknown is the measured value of a stop failure that names the captured lifetime and leaves its record
	// state unknown.
	pcogCapturedUnknown = "the captured serial with its record unknown"
	// pcogEqual is the measured value of a later stop failure equal to the first.
	pcogEqual = "equal to the first"
	// pcogAllClosed is the measured value of the write barriers once the admitted mutation's ticket was released.
	pcogAllClosed = "all closed"
	// pcogOverrunJoin bounds the join of a scenario that overran pcoTScenarioBound, so that the rig's teardown, bounded
	// by pcoTFinishBound, still ends before the row process's own exit timer.
	pcogOverrunJoin = pcoTRowLife - pcoTScenarioBound - pcoTFinishBound - 2*time.Second
)

// pcogObservation is what a row process observed. A scenario samples into its own private observation; an assertion
// reaches the row's snapshot only through pcogRecorder.finalize, together with its final disposition.
type pcogObservation struct {
	// StartResult is whether a direct Start transferred a child: "transfer" for a nil error with a positive pid, and
	// "no transfer" otherwise, whatever fields an errored result holds.
	StartResult string `json:"startResult,omitzero"`
	// Record is the authoritative pid record at the end: "absent", "directory", "committed" (the record the tracked
	// child committed), "replacement" (the row's replacement), or "other".
	Record string `json:"record,omitzero"`
	// Events are the proxy-started and proxy-exit records of the journal, in order.
	Events []pcoTEvent `json:"events,omitzero"`
	// HeldBarriers names each write barrier seen closed while the admitted mutation's ticket was live, with the point
	// at which it was seen.
	HeldBarriers []string `json:"heldBarriers,omitzero"`
	// ReleasedBarriers is the state of the write barriers once the ticket was released and the writer joined: "all
	// closed", or which stayed open.
	ReleasedBarriers string `json:"releasedBarriers,omitzero"`
	// Mutation is the content of the private entry the admitted mutation wrote, or its kind when it is not a file.
	Mutation string `json:"mutation,omitzero"`
	// FirstFailure is the failure the first revocation returned, against the captured lifetime; SecondFailure is the
	// failure a later revocation returned, against the copy of the first.
	FirstFailure  string `json:"firstFailure,omitzero"`
	SecondFailure string `json:"secondFailure,omitzero"`
	// ChildWork is what asking a finished reference for child work gave: "refused" for a returned nil or non-live
	// reference; otherwise "a live reference" or the panic it raised.
	ChildWork string `json:"childWork,omitzero"`
	// WorkAdded is the owner's counted work after that request less the count before it.
	WorkAdded int `json:"workAdded,omitzero"`
}

// pcogResult is the row process's result: the snapshot of its finalized assertions, a panic of the code under test,
// and the rig's fixture problems, measured defects and notes.
type pcogResult struct {
	Observation pcogObservation            `json:"observation"`
	Assertions  map[string]pcoTDisposition `json:"assertions,omitzero"`
	Panic       string                     `json:"panic,omitzero"`
	Problems    []string                   `json:"problems,omitzero"`
	Violations  []string                   `json:"violations,omitzero"`
	Notes       []string                   `json:"notes,omitzero"`
}

// TestProxyOwnerGaps checks four obligations of the owner of the proxy processes the supervisor starts: a start whose
// child's stop expired before its exit was delivered hands over no child; an admitted write still in progress keeps
// the write barriers open; the exit cleanup removes only the exact record its lifetime committed; and what the first
// revocation decided stays fixed against a publication result that returns later and against work asked of a finished
// reference. Each row runs one scenario in its own row process with its own state directory and stand-in proxy.
func TestProxyOwnerGaps(t *testing.T) {
	tests := map[string]struct {
		scenario string
		// require names every assertion the row requires, those expected zero, false or empty included; the
		// comparison walks this list and nothing else.
		require []string
		want    pcogObservation
	}{
		// Catches a Start that hands over a child whose stop expired while its exit was still undelivered, because the
		// child's publication had committed, and an expired lifetime whose record is removed or whose exit is
		// journaled once the delivery comes.
		"error: a start whose child's escalation expired before its exit was delivered hands over no child and keeps its record": {
			scenario: "expired-start",
			require:  []string{"StartResult", "Record", "Events"},
			want:     pcogObservation{StartResult: pcogNoTransfer, Record: "committed"},
		},
		// Catches a late barrier that closes at revocation while an admitted write has not returned, and a writes-idle
		// barrier that closes before the admitted write's ticket is released.
		"success: an admitted mutation keeps writes idle and late work open through revocation until its ticket is released": {
			scenario: "admitted-mutation",
			require:  []string{"HeldBarriers", "ReleasedBarriers", "Mutation"},
			want:     pcogObservation{ReleasedBarriers: pcogAllClosed, Mutation: pcogMutationContent},
		},
		// Catches an exit cleanup that removes the record by process number, start token and generation without
		// comparing the whole record it committed.
		"error: the exit cleanup keeps a replacement record that differs from the committed one only in its version": {
			scenario: "version-replacement",
			require:  []string{"Record", "Events"},
			want: pcogObservation{
				Record: "replacement",
				Events: []pcoTEvent{
					{Name: "proxy-started", Child: "tracked"},
					{Name: "proxy-exit", Child: "tracked", ExitCode: "0", Signal: "null"},
				},
			},
		},
		// Catches a first revocation that names another lifetime or claims a record state the owner had not
		// established, and a later revocation whose failure differs from the first once the publication's committed
		// result was fixed after it.
		"error: a publication result that returns after revocation leaves the first stop failure unchanged": {
			scenario: "late-publication",
			require:  []string{"FirstFailure", "SecondFailure"},
			want:     pcogObservation{FirstFailure: pcogCapturedUnknown, SecondFailure: pcogEqual},
		},
		// Catches a finished reference that registers new counted work, returns a live reference or panics, after the
		// late barrier closed.
		"error: a finished work reference creates no work after late work closed": {
			scenario: "finished-reference",
			require:  []string{"ChildWork", "WorkAdded"},
			want:     pcogObservation{ChildWork: pcogRefused},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			res, ok := pcogRunRow(t, tt.scenario)
			if !ok {
				return
			}
			for _, p := range res.Problems {
				t.Errorf("fixture: %s", p)
			}
			if res.Panic != "" {
				t.Fatalf("the code under test panicked: %s", res.Panic)
			}
			for _, n := range res.Notes {
				t.Logf("noted without a verdict: %s", n)
			}
			pcogVerdict(t, tt.require, tt.want, res)
		})
	}
}

// pcogVerdict walks the row's declared assertions and nothing else, and gives the row one outcome. A COMPARED
// assertion that differs from the row's expectation is a product verdict; the row's assertions NOT COMPARED are then
// logged beside it. Without such a difference, an assertion never finalized or finalized NOT COMPARED leaves the row
// UNDETERMINED: it fails, never as a product verdict, and the defects the rig measured on their own are logged, not
// judged. An assertion the row finalized or expects without declaring it, or declares without the observation having
// it, is a fixture error.
func pcogVerdict(t *testing.T, require []string, want pcogObservation, res pcogResult) {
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
	var diffs, undetermined []string
	for _, name := range require {
		wantF := wantV.FieldByName(name)
		if !wantF.IsValid() {
			t.Errorf("fixture: the row declares %s, which the observation does not have", name)
			continue
		}
		d, ok := res.Assertions[name]
		switch {
		case !ok:
			undetermined = append(undetermined, fmt.Sprintf("%s: NOT COMPARED, the row never finalized it", name))
		case !d.Compared:
			undetermined = append(undetermined, fmt.Sprintf("%s: NOT COMPARED, witness missing: %s (measured %s)", name, d.Missing, d.Measured))
		default:
			if diff := gocmp.Diff(wantF.Interface(), gotV.FieldByName(name).Interface()); diff != "" {
				diffs = append(diffs, fmt.Sprintf("%s, COMPARED (-want +got):\n%s", name, diff))
			}
		}
	}
	if len(diffs) == 0 && len(undetermined) > 0 {
		for _, u := range undetermined {
			t.Errorf("UNDETERMINED %s", u)
		}
		for _, v := range res.Violations {
			t.Logf("measured by the rig while the row is UNDETERMINED, not judged: %s", v)
		}
		return
	}
	for _, d := range diffs {
		t.Error(d)
	}
	for _, v := range res.Violations {
		t.Errorf("the code under test: %s", v)
	}
	for _, u := range undetermined {
		t.Logf("not compared beside the verdict: %s", u)
	}
}

// TestProxyOwnerGapsRow is the entry of the row process of TestProxyOwnerGaps. It acts only on its exact selector and
// argument shape under its isolated environment, and otherwise returns at once, as it does in an ordinary test run.
// The row process never returns to the test runner.
func TestProxyOwnerGapsRow(t *testing.T) {
	args := os.Args
	if len(args) == 10 && args[1] == pcogChildEntry && args[2] == "--" && args[3] == pcogRowArg &&
		slices.Equal(os.Environ(), []string{pcoTRowEnv}) {
		pcogRow(t.Context(), args[4], args[5], args[6], args[7], args[8], args[9])
	}
}

// pcogRunRow runs one row's scenario in a row process and returns its result. It reports false, after failing the
// row, when the row process failed or left no usable result.
func pcogRunRow(t *testing.T, scenario string) (pcogResult, bool) {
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
	args := append([]string{pcogChildEntry, "--", pcogRowArg, scenario, row.path}, rowID.args()...)
	cmd := exec.CommandContext(ctx, self, append(args, resultID.args()...)...)
	cmd.Dir = row.path
	cmd.Env = []string{pcoTRowEnv}
	var output strings.Builder
	cmd.Stdout, cmd.Stderr = &output, &output
	cmd.ExtraFiles = []*os.File{result}
	cmd.WaitDelay = pcoTRowWaitDelay
	// Run has reaped the row process when it returns.
	if err := cmd.Run(); err != nil {
		t.Errorf("the row process failed (%v); its output: %q", err, output.String())
		return pcogResult{}, false
	}
	data, err := ladTReadResult(result)
	if err != nil {
		t.Errorf("the row process left no usable result (output %q): %v", output.String(), err)
		return pcogResult{}, false
	}
	var res pcogResult
	if err := json.Unmarshal(data, &res); err != nil {
		t.Errorf("decode the row's result %q: %v", data, err)
		return pcogResult{}, false
	}
	return res, true
}

// pcogScenario is one row's fixture, built by the rig of TestProxyChildOwner, and its procedure. run samples into its
// own observation and publishes each assertion through rec.
type pcogScenario struct {
	fixture pcoTScenario
	run     func(ctx context.Context, rig *pcoTRig, rec *pcogRecorder)
}

// pcogScenarios are the row processes' procedures, by the name the launcher passes.
var pcogScenarios = map[string]pcogScenario{
	"expired-start":       {fixture: pcoTScenario{version: pcoTVersionGood, ignoreTerm: true, direct: true}, run: pcogExpiredStart},
	"admitted-mutation":   {fixture: pcoTScenario{version: pcoTVersionGood, direct: true}, run: pcogAdmittedMutation},
	"version-replacement": {fixture: pcoTScenario{version: pcoTVersionGood}, run: pcogVersionReplacement},
	"late-publication":    {fixture: pcoTScenario{version: pcoTVersionGood, ignoreTerm: true, direct: true}, run: pcogLatePublication},
	"finished-reference":  {fixture: pcoTScenario{version: pcoTVersionGood, direct: true}, run: pcogFinishedReference},
}

// pcogRow runs one row's scenario and writes its result to the result file. It ends itself pcoTRowLife after its own
// code started, whatever the owner is doing. It acts only when descriptor 3 is the empty regular file and both the
// directory at its row path and its working directory are the directory whose identities its launcher passed;
// otherwise it exits without writing anything.
func pcogRow(ctx context.Context, name, rowPath, rowDev, rowIno, resDev, resIno string) {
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
	scenario, ok := pcogScenarios[name]
	if !ok {
		syscall.Exit(3)
	}

	rig, err := pcoTNewRig(rowPath, rowFD, scenario.fixture)
	if err != nil {
		pcogFinish(pcogResult{Problems: []string{err.Error()}})
	}
	rec := &pcogRecorder{rig: rig, assertions: map[string]pcoTDisposition{}}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	// panicked is written before done closes, and read only after it closed.
	var panicked string
	go func() {
		defer close(done)
		defer func() {
			if v := recover(); v != nil {
				panicked = fmt.Sprint(v)
			}
		}()
		rig.build(ctx)
		scenario.run(ctx, rig, rec)
	}()
	if !pcoTAwait(done, nil, pcoTScenarioBound) {
		rig.problem("the scenario did not finish within %v", pcoTScenarioBound)
		// The overrunning scenario is cancelled, its holds and the stand-ins' release pipe are ended, and it is joined
		// within a bound. The rig's teardown, which closes the rig's abort and joins every lifetime, runs only once the
		// scenario returned, never beside it; an owner call that cannot be joined is left to the row process's
		// watchdog and its launcher's.
		cancel()
		rec.releaseAll()
		rig.releaseStandIns()
		if !pcoTAwait(done, nil, pcogOverrunJoin) {
			rig.problem("the overrunning scenario did not return within %v of its cancellation and the end of its holds, so the rig's teardown and its joins did not run", pcogOverrunJoin)
			pcogFinish(rec.result())
		}
	}
	rig.finish()
	res := rec.result()
	res.Panic = panicked
	pcogFinish(res)
}

// pcogFinish writes res to the result file and exits.
func pcogFinish(res pcogResult) {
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

// pcogRecorder holds the row's finalized assertions; the rig keeps its fixture problems, measured defects and notes.
type pcogRecorder struct {
	rig *pcoTRig

	mu sync.Mutex
	// published holds the values of the assertions finalized COMPARED, and assertions the final disposition of every
	// finalized assertion; only finalize writes them.
	published  pcogObservation
	assertions map[string]pcoTDisposition
	// releases end the holds the scenario placed; the row process calls them when the scenario overruns its bound.
	releases []func()
}

// teardown registers releases, each of which ends one hold of the scenario. Every release is safe to call more than
// once and from another goroutine.
func (r *pcogRecorder) teardown(releases ...func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.releases = append(r.releases, releases...)
}

// releaseAll calls every registered release.
func (r *pcogRecorder) releaseAll() {
	r.mu.Lock()
	releases := slices.Clone(r.releases)
	r.mu.Unlock()
	for _, release := range releases {
		release()
	}
}

// finalize is the only way into the row's snapshot. A scenario calls it once per assertion, after that assertion's
// witnesses were checked, with the measured value and the final disposition together: missing is "" for an assertion
// that is COMPARED, and otherwise names the witnesses it lacks, so that it is NOT COMPARED and its value is kept for
// the report only.
func (r *pcogRecorder) finalize(name string, value any, missing string) {
	measured, err := json.Marshal(value)
	if err != nil {
		measured = []byte("unencodable: " + err.Error())
	}
	problem := func() string {
		r.mu.Lock()
		defer r.mu.Unlock()
		if _, done := r.assertions[name]; done {
			return fmt.Sprintf("the assertion %s was finalized twice", name)
		}
		if missing != "" {
			r.assertions[name] = pcoTDisposition{Missing: missing, Measured: string(measured)}
			return ""
		}
		field, v := reflect.ValueOf(&r.published).Elem().FieldByName(name), reflect.ValueOf(value)
		if !field.IsValid() || !v.IsValid() || !v.Type().AssignableTo(field.Type()) {
			return fmt.Sprintf("the assertion %s was finalized with a %T", name, value)
		}
		field.Set(v)
		r.assertions[name] = pcoTDisposition{Compared: true}
		return ""
	}()
	if problem != "" {
		r.rig.problem("%s", problem)
	}
}

// finalizeAll finalizes each named assertion with its value in obs and the witnesses missing lacks for it.
func (r *pcogRecorder) finalizeAll(obs *pcogObservation, missing pcogMissing, names ...string) {
	v := reflect.ValueOf(obs).Elem()
	for _, name := range names {
		field := v.FieldByName(name)
		if !field.IsValid() {
			r.rig.problem("the observation has no assertion %s", name)
			continue
		}
		r.finalize(name, field.Interface(), strings.Join(missing[name], "; "))
	}
}

// result is the row's snapshot together with the rig's problems, measured defects and notes.
func (r *pcogRecorder) result() pcogResult {
	drained := r.rig.drain()
	r.mu.Lock()
	defer r.mu.Unlock()
	return pcogResult{
		Observation: r.published, Assertions: maps.Clone(r.assertions), Problems: drained.Problems,
		Violations: drained.Violations, Notes: drained.Notes,
	}
}

// pcogMissing collects, per assertion, the witnesses it lacks.
type pcogMissing map[string][]string

// add records reason as a witness that every assertion of names lacks; an empty reason lacks nothing.
func (m pcogMissing) add(reason string, names ...string) {
	if reason == "" {
		return
	}
	for _, name := range names {
		m[name] = append(m[name], reason)
	}
}

// pcogReturned is what a call into the owner on its own goroutine gave: its value, or the value it panicked with.
type pcogReturned[T any] struct {
	value     T
	recovered any
}

// pcogGo runs f, which calls the owner under test, on its own goroutine and returns the buffered channel of its one
// result, so that the call never waits for a caller that left.
func pcogGo[T any](f func() T) <-chan pcogReturned[T] {
	ch := make(chan pcogReturned[T], 1)
	go func() {
		defer func() {
			if v := recover(); v != nil {
				ch <- pcogReturned[T]{recovered: v}
			}
		}()
		ch <- pcogReturned[T]{value: f()}
	}()
	return ch
}

// pcogAwait waits at most pcoTWait for the result of what. It returns the value and "", or the missing witness when
// what panicked or did not return within the bound.
func pcogAwait[T any](ch <-chan pcogReturned[T], what string) (T, string) {
	timer := time.NewTimer(pcoTWait)
	defer timer.Stop()
	var zero T
	select {
	case r := <-ch:
		if r.recovered != nil {
			return zero, fmt.Sprintf("%s panicked: %v", what, r.recovered)
		}
		return r.value, ""
	case <-timer.C:
		return zero, fmt.Sprintf("%s did not return within %v", what, pcoTWait)
	}
}

// pcogCall calls f on its own goroutine and waits for it as pcogAwait does.
func pcogCall[T any](what string, f func() T) (T, string) {
	return pcogAwait(pcogGo(f), what)
}

// pcogLocked reads read under the owner's lock, on its own goroutine, so that a lock left held fails the read within
// pcoTWait instead of holding the row.
func pcogLocked[T any](rig *pcoTRig, what string, read func() T) (T, string) {
	return pcogCall("reading "+what+" under the owner's lock", func() T {
		rig.p.mu.Lock()
		defer rig.p.mu.Unlock()
		return read()
	})
}

// pcogLate reads the owner's late barrier under its lock; a barrier that does not exist is a missing witness, never
// an open one.
func pcogLate(rig *pcoTRig) (<-chan struct{}, string) {
	late, missing := pcogLocked(rig, "the late barrier", func() <-chan struct{} { return rig.p.late })
	if missing == "" && late == nil {
		missing = "the owner has no late barrier"
	}
	return late, missing
}

// pcogWritesIdle asks the owner for its current writes-idle barrier; none is a missing witness, never an open one.
func pcogWritesIdle(rig *pcoTRig) (<-chan struct{}, string) {
	idle, missing := pcogCall("writesIdle", rig.p.writesIdle)
	if missing == "" && idle == nil {
		missing = "writesIdle returned no barrier"
	}
	return idle, missing
}

// pcogRoot asks the owner for an effect root; a refused root is a missing witness.
func pcogRoot(rig *pcoTRig) (*proxyWork, string) {
	type root struct {
		w  *proxyWork
		ok bool
	}
	got, missing := pcogCall("rootWork", func() root {
		w, ok := rig.p.rootWork()
		return root{w: w, ok: ok}
	})
	if missing == "" && (!got.ok || got.w == nil) {
		missing = fmt.Sprintf("rootWork gave no live root: reference %v, admitted %v", got.w != nil, got.ok)
	}
	return got.w, missing
}

// pcogFinishWork finishes w on its own goroutine and returns the missing witness when that panicked or did not return.
func pcogFinishWork(w *proxyWork, what string) string {
	_, missing := pcogCall(what, func() struct{} {
		w.finish()
		return struct{}{}
	})
	return missing
}

// pcogHeld is one hold the row places on the owner. It ends at the row's explicit release, at the rig's abort or at
// its own watchdog, and records which of the three ended it.
type pcogHeld struct {
	release chan struct{}
	once    sync.Once

	mu  sync.Mutex
	end string
}

// newPcogHeld returns a hold that has not been entered.
func newPcogHeld() *pcogHeld {
	return &pcogHeld{release: make(chan struct{})}
}

// wait holds until the release, the abort or the watchdog, records which ended the hold and returns it: "release",
// "abort" or "watchdog".
func (h *pcogHeld) wait(rig *pcoTRig, what string) string {
	watchdog := time.NewTimer(pcoTFinishBound)
	defer watchdog.Stop()
	var end string
	select {
	case <-h.release:
		end = "release"
	case <-rig.abort:
		end = "abort"
	case <-watchdog.C:
		end = "watchdog"
	}
	h.mu.Lock()
	h.end = end
	h.mu.Unlock()
	if end != "release" {
		rig.problem("the hold of %s was ended by its %s, not released", what, end)
	}
	return end
}

// let releases the hold; a further call does nothing.
func (h *pcogHeld) let() { h.once.Do(func() { close(h.release) }) }

// ended reports what ended the hold, or "" while it holds or before it was entered.
func (h *pcogHeld) ended() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.end
}

// pcogPublication holds the owner's publication hook at one phase, for the row's first publication, once that
// publication's store result is a commitment without an error, and records the fixed result whatever phase it holds.
type pcogPublication struct {
	*pcogHeld
	// seen closes when the held phase was reached, and fixed when the fixed result was reported.
	seen, fixed         chan struct{}
	seenOnce, fixedOnce sync.Once

	resultMu       sync.Mutex
	refused        string
	fixedCommitted bool
	fixedErr       error
}

// pcogHoldPublication installs the row's publication hook, holding at phase.
func pcogHoldPublication(rig *pcoTRig, phase proxyPublicationPhase) *pcogPublication {
	h := &pcogPublication{
		pcogHeld: newPcogHeld(), seen: make(chan struct{}), fixed: make(chan struct{}),
	}
	rig.onPublication = func(at proxyPublicationPhase, pid int, committed bool, err error) {
		if at == proxyPublicationFixed {
			h.resultMu.Lock()
			h.fixedCommitted, h.fixedErr = committed, err
			h.resultMu.Unlock()
			h.fixedOnce.Do(func() { close(h.fixed) })
		}
		if at != phase {
			return
		}
		first := false
		h.seenOnce.Do(func() { first = true })
		if !first {
			return
		}
		if !committed || err != nil {
			h.resultMu.Lock()
			h.refused = fmt.Sprintf("the held publication's result was committed %v with error %v, not a commitment without an error", committed, err)
			h.resultMu.Unlock()
			close(h.seen)
			return
		}
		rig.capture(pid)
		close(h.seen)
		h.wait(rig, "the publication result")
	}
	return h
}

// parkedAt waits for the held phase and returns "" once the hook holds a committed result, or the missing witness.
func (h *pcogPublication) parkedAt(rig *pcoTRig) string {
	if !pcoTAwait(h.seen, rig.abort, pcoTWait) {
		return fmt.Sprintf("Start did not reach the held publication result within %v", pcoTWait)
	}
	h.resultMu.Lock()
	defer h.resultMu.Unlock()
	if h.refused != "" {
		return h.refused
	}
	return ""
}

// fixedResult reports the fixed result the hook saw.
func (h *pcogPublication) fixedResult() (bool, error) {
	h.resultMu.Lock()
	defer h.resultMu.Unlock()
	return h.fixedCommitted, h.fixedErr
}

// pcogDelivered wraps the row's delivery hook, which holdDelivery installed, so that it also records the pid of the
// first delivery; the returned function reads it, 0 before the first.
func pcogDelivered(rig *pcoTRig) func() int {
	var mu sync.Mutex
	first := 0
	inner := rig.onExit
	rig.onExit = func(pid int) {
		mu.Lock()
		if first == 0 {
			first = pid
		}
		mu.Unlock()
		if inner != nil {
			inner(pid)
		}
	}
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
}

// pcogStarted is what a direct Start returned, with its caller's context error read right after it returned.
type pcogStarted struct {
	child  proxyrecovery.Child
	err    error
	ctxErr error
}

// pcogTransfer is whether a direct Start transferred a child under the monitor's rule: a transfer is a nil error with
// a positive pid. Any error transfers nothing, whatever Child it returns beside it, and a Done channel is never itself
// a transfer. A nil error without a positive pid also transfers nothing; shape then describes that invalid success,
// for a note.
func pcogTransfer(s pcogStarted) (transfer, shape string) {
	switch {
	case s.err == nil && s.child.Record.PID > 0:
		return "transfer", ""
	case s.err == nil:
		return pcogNoTransfer, fmt.Sprintf("Start returned no error with pid %d, a success that transfers no child", s.child.Record.PID)
	}
	return pcogNoTransfer, ""
}

// pcogRegistered returns "" when, read under the owner's lock, the captured lifetime is registered under its serial
// with a published record that equals, in every field, both the authoritative pid record and the record the row kept,
// and that record names the lifetime's own positive pid with a start token; otherwise the witness that is missing. A
// valid record in the state directory alone does not prove that it names the fixture the owner tracks.
func pcogRegistered(rig *pcoTRig, run *proxyRun, committed procinfo.Record) string {
	type registration struct {
		registered, published bool
		record                procinfo.Record
	}
	reg, why := pcogLocked(rig, "the captured lifetime's registration", func() registration {
		return registration{
			registered: rig.p.children[run.child.serial] == run.child, published: run.child.published,
			record: run.child.record,
		}
	})
	if why != "" {
		return why
	}
	kind, file, err := rig.readRecord()
	switch {
	case err != nil:
		return pcoTReadFailed("the pid record", err)
	case !reg.registered:
		return "the captured lifetime is not registered under its serial"
	case !reg.published:
		return "the captured lifetime has no published record"
	case kind != "file" || file != reg.record || committed != reg.record:
		return fmt.Sprintf("the authoritative pid record (%s) is not, in every field, the lifetime's published record and the one the row kept", kind)
	case reg.record.PID <= 0 || reg.record.PID != run.child.pid:
		return fmt.Sprintf("the published record names pid %d, not the lifetime's %d", reg.record.PID, run.child.pid)
	case reg.record.StartToken == "":
		return "the published record has no start token"
	}
	return ""
}

// pcogExpiry waits for the escalation of run to end and returns "" when it ended failed with SIGTERM and SIGKILL
// attempted while done is still open and both holds are still held, or the missing witness.
func pcogExpiry(rig *pcoTRig, run *proxyRun, delivery func() string, publication *pcogPublication) string {
	if !pcoTAwait(run.child.stopped, rig.abort, pcoTWait) {
		return fmt.Sprintf("the escalation did not end within %v", pcoTWait)
	}
	outcome, attempts, open := pcoTOutcome(run), pcoTAttempts(run), !pcoTClosed(run.child.done)
	if held := pcoTHoldEnded(delivery(), "the expiry"); held != "" {
		return "the delivery: " + held
	}
	if held := pcoTHoldEnded(publication.ended(), "the expiry"); held != "" {
		return "the publication result: " + held
	}
	if outcome != "failed" || !open || !slices.Equal(attempts, []string{"SIGTERM", "SIGKILL"}) {
		return fmt.Sprintf("the expiry with the delivery withheld: outcome %q, done open %v, attempts %v", outcome, open, attempts)
	}
	return ""
}

// pcogExpiredStart parks a direct Start at its fixed committed result, stops its TERM-ignoring child with the committed
// record while its exit's delivery is held until the escalation expired failed, then releases only the start: the
// start must hand over no child. Once the delivery is released and the cleanup joined, the record the child committed
// must be kept and no start or exit journaled for it.
func pcogExpiredStart(ctx context.Context, rig *pcoTRig, rec *pcogRecorder) {
	var obs pcogObservation
	missing := pcogMissing{}
	all := []string{"StartResult", "Record", "Events"}
	defer func() { rec.finalizeAll(&obs, missing, all...) }()

	entered, releaseDelivery, deliveryEnded := rig.holdDelivery(nil)
	defer releaseDelivery()
	delivered := pcogDelivered(rig)
	publication := pcogHoldPublication(rig, proxyPublicationFixed)
	defer publication.let()
	rec.teardown(releaseDelivery, publication.let)

	startCtx, cancelStart := context.WithTimeout(ctx, pcoTScenarioBound)
	defer cancelStart()
	started := pcogGo(func() pcogStarted {
		child, err := rig.o.Start(startCtx)
		return pcogStarted{child: child, err: err, ctxErr: startCtx.Err()}
	})
	if why := publication.parkedAt(rig); why != "" {
		missing.add(why, all...)
		return
	}
	run := rig.run()
	committed, ok := rig.keepCommitted()
	if run == nil || !ok {
		missing.add("the lifetime or its committed record was not captured at the fixed result", all...)
		return
	}
	if !rig.waitReady(1) {
		missing.add("the stand-in never reported ready, so its SIGTERM was not shown ignored", all...)
		return
	}
	// No stop or signal is asked for unless, with the fixed result still held, the record is proven to name the
	// registered fixture; otherwise the fixture is released normally.
	why := pcogRegistered(rig, run, committed)
	if why == "" {
		why = pcoTHoldEnded(publication.ended(), "the registration check")
	}
	if why != "" {
		missing.add("StopOwned's target: "+why, all...)
		rig.releaseStandIns()
		return
	}
	stopped := pcogGo(func() error {
		stopCtx, cancel := context.WithTimeout(ctx, pcoTStopBound)
		defer cancel()
		return rig.o.StopOwned(stopCtx, committed)
	})
	if !pcoTAwait(entered, rig.abort, pcoTWait) {
		missing.add(fmt.Sprintf("the killed child's delivery was not reached within %v", pcoTWait), all...)
		return
	}
	if pid := delivered(); pid != run.child.pid {
		missing.add(fmt.Sprintf("the held delivery is of pid %d, not of the captured lifetime's %d", pid, run.child.pid), all...)
		return
	}
	if why := pcogExpiry(rig, run, deliveryEnded, publication); why != "" {
		missing.add(why, all...)
		return
	}

	publication.let()
	got, why := pcogAwait(started, "Start")
	switch {
	case why != "":
		missing.add(why, all...)
	case got.ctxErr != nil:
		missing.add(fmt.Sprintf("Start's caller was no longer live when Start returned: %v", got.ctxErr), all...)
	default:
		if held := pcoTHoldEnded(deliveryEnded(), "Start's return"); held != "" {
			missing.add("the delivery: "+held, all...)
		}
		var shape string
		obs.StartResult, shape = pcogTransfer(got)
		rig.note("Start returned %v", got.err)
		if shape != "" {
			rig.note("%s", shape)
		}
	}

	releaseDelivery()
	var final pcoTObservation
	f, ok := rig.settle(&final)
	if !ok {
		missing.add("no lifetime was captured for the final state", all...)
		return
	}
	final.EndedBy = pcoTEndedBy(run)
	missing.add(pcoTKillCase(&final, f), all...)
	missing.add(f.cleanup, "Record", "Events")
	missing.add(f.record, "Record")
	missing.add(f.journal, "Events")
	obs.Record, obs.Events = final.Record, final.Events
	if err, why := pcogAwait(stopped, "the stop caller"); why == "" {
		rig.note("the stop caller returned %v", err)
	} else {
		rig.note("%s", why)
	}
}

// pcogBarrier is one write barrier of the owner, named as the observation spells it.
type pcogBarrier struct {
	name string
	ch   <-chan struct{}
}

// pcogClosedAt appends to closed each barrier that is closed now, with the point at which the row looked.
func pcogClosedAt(closed []string, point string, barriers ...pcogBarrier) []string {
	for _, b := range barriers {
		if pcoTClosed(b.ch) {
			closed = append(closed, b.name+" "+point)
		}
	}
	return closed
}

// pcogAdmittedMutation admits one mutation on a fresh owner and holds its writer before the write, revokes the
// owner's writes while it is held, lets the write return and only then lets the writer release its ticket. No
// barrier may close while the ticket is live; every barrier obtained while it was live must be closed once the writer
// released it and was joined, and so must a fresh view.
func pcogAdmittedMutation(ctx context.Context, rig *pcoTRig, rec *pcogRecorder) {
	var obs pcogObservation
	missing := pcogMissing{}
	all := []string{"HeldBarriers", "ReleasedBarriers", "Mutation"}
	// A closure confirmed inside its active hold is a compared result whatever a later stage shows; only when none was
	// confirmed does a stage that was missed leave HeldBarriers NOT COMPARED.
	defer func() {
		if len(obs.HeldBarriers) > 0 {
			delete(missing, "HeldBarriers")
		}
		rec.finalizeAll(&obs, missing, all...)
	}()

	writeHold, ticketHold := newPcogHeld(), newPcogHeld()
	rec.teardown(writeHold.let, ticketHold.let)
	admitted, wrote := make(chan error, 1), make(chan error, 1)
	joined := make(chan struct{})
	// writerPanic is written before joined closes, and read only after it closed.
	var writerPanic string
	go func() {
		defer close(joined)
		defer func() {
			if v := recover(); v != nil {
				writerPanic = fmt.Sprint(v)
			}
		}()
		release, err := rig.p.admitMutation(ctx)
		admitted <- err
		if err != nil {
			return
		}
		// The ticket is released on every path out, the interrupted ones included, and only after both holds.
		defer release()
		if writeHold.wait(rig, "the admitted writer before its write") != "release" {
			return
		}
		h, err := pcoTCreate(rig.rowFD, pcogMutationEntry, []byte(pcogMutationContent), 0o600)
		if err == nil {
			err = unix.Close(h.fd)
		}
		wrote <- err
		ticketHold.wait(rig, "the admitted writer's ticket")
	}()
	defer func() {
		writeHold.let()
		ticketHold.let()
		if !pcoTAwait(joined, nil, pcoTWait) {
			rig.problem("the admitted writer did not return within %v of its release", pcoTWait)
		}
	}()

	// receive waits at most pcoTWait for the writer's report of what on ch and returns "" with the report, or the
	// missing witness; a report sent before the writer ended is used.
	receive := func(ch <-chan error, what string) (string, error) {
		timer := time.NewTimer(pcoTWait)
		defer timer.Stop()
		select {
		case err := <-ch:
			return "", err
		case <-joined:
			select {
			case err := <-ch:
				return "", err
			default:
			}
			return fmt.Sprintf("the writer ended before it reported %s: panic %q, its write hold ended by %q", what, writerPanic, writeHold.ended()), nil
		case <-timer.C:
			return fmt.Sprintf("the writer did not report %s within %v", what, pcoTWait), nil
		}
	}
	// sample keeps the barriers seen closed at point only when hold, which keeps the ticket live, had not ended when
	// the row checked it after looking; otherwise it records the missing witness for every assertion and reports
	// false, and the row goes no further.
	sample := func(point string, hold *pcogHeld, barriers ...pcogBarrier) bool {
		closed := pcogClosedAt(nil, point, barriers...)
		if end := pcoTHoldEnded(hold.ended(), "the samples "+point); end != "" {
			missing.add(end, all...)
			return false
		}
		obs.HeldBarriers = append(obs.HeldBarriers, closed...)
		return true
	}

	if why, err := receive(admitted, "its admission"); why != "" {
		missing.add(why, all...)
		return
	} else if err != nil {
		missing.add(fmt.Sprintf("admitMutation refused the mutation: %v", err), all...)
		return
	}
	admittedIdle, why := pcogWritesIdle(rig)
	if why != "" {
		missing.add(why, all...)
		return
	}
	late, why := pcogLate(rig)
	if why != "" {
		missing.add(why, all...)
		return
	}
	idle := pcogBarrier{"writes idle obtained while admitted", admittedIdle}
	lateBarrier := pcogBarrier{"late", late}
	if !sample("before the revocation", writeHold, idle, lateBarrier) {
		return
	}
	if _, why := pcogCall("revokeWrites", rig.p.revokeWrites); why != "" {
		missing.add(why, all...)
		return
	}
	revokedIdle, why := pcogWritesIdle(rig)
	if why != "" {
		missing.add(why, all...)
		return
	}
	barriers := []pcogBarrier{idle, lateBarrier, {"writes idle obtained after the revocation", revokedIdle}}
	if !sample("after the revocation", writeHold, barriers...) {
		return
	}

	writeHold.let()
	if why, err := receive(wrote, "its write's return"); why != "" {
		missing.add(why, all...)
		return
	} else if err != nil {
		missing.add(fmt.Sprintf("the admitted fixture write failed: %v", err), all...)
		return
	}
	if !sample("after the write returned", ticketHold, barriers...) {
		return
	}

	ticketHold.let()
	if !pcoTAwait(joined, nil, pcoTWait) {
		missing.add(fmt.Sprintf("the writer did not return within %v of its ticket's release", pcoTWait), "ReleasedBarriers", "Mutation")
		return
	}
	if writerPanic != "" {
		missing.add("the writer's ticket release panicked: "+writerPanic, "ReleasedBarriers", "Mutation")
	}
	if end := ticketHold.ended(); end != "release" {
		missing.add(fmt.Sprintf("the writer's ticket was released after its hold was ended by its %s", end), "ReleasedBarriers")
	}
	// Every barrier obtained while the ticket was live must complete on its own; a fresh view after the join is checked
	// as well and proves nothing about the earlier ones.
	var open []string
	for _, b := range barriers {
		if !pcoTAwait(b.ch, rig.abort, pcoTWait) {
			open = append(open, b.name)
		}
	}
	if fresh, why := pcogWritesIdle(rig); why != "" {
		missing.add(why, "ReleasedBarriers")
	} else if !pcoTAwait(fresh, rig.abort, pcoTWait) {
		open = append(open, "writes idle obtained after the join")
	}
	obs.ReleasedBarriers = pcogAllClosed
	if len(open) > 0 {
		obs.ReleasedBarriers = "open after the join: " + strings.Join(open, ", ")
	}
	kind, data, err := pcoTLookup(rig.rowFD, pcogMutationEntry)
	obs.Mutation = kind
	if kind == "file" {
		obs.Mutation = string(data)
	}
	if why := pcoTReadFailed("the private entry", err); why != "" {
		missing.add(why, "Mutation")
	}
}

// pcogVersionReplacement starts a proxy through the monitor, replaces its committed record with one that differs
// only in its version, and releases the child: its exit cleanup must keep the replacement and journal the child's
// start and then its exit.
func pcogVersionReplacement(ctx context.Context, rig *pcoTRig, rec *pcogRecorder) {
	var obs pcogObservation
	missing := pcogMissing{}
	all := []string{"Record", "Events"}
	defer func() { rec.finalizeAll(&obs, missing, all...) }()

	rig.trackPublished()
	tickCtx, cancel := context.WithTimeout(ctx, pcoTWait)
	defer cancel()
	res, err := rig.m.Recover(tickCtx)
	if err != nil || res.PID <= 0 {
		missing.add(fmt.Sprintf("the recovery tick started no child: pid %d, error %v", res.PID, err), all...)
		return
	}
	committed, ok := rig.keepCommitted()
	run := rig.run()
	if !ok || run == nil {
		missing.add("the started child's lifetime or committed record was not captured", all...)
		return
	}
	version := pcogReplacedVersion
	if committed.Version == version {
		version += "-replacement"
	}
	if !rig.replaceRecord(ctx, committed, func(r *procinfo.Record) { r.Version = version }) {
		missing.add("the replacement was not published", all...)
		return
	}
	// The readback is a setup witness only: the replacement is in place before the child exits.
	if state, why := rig.recordState(); why != "" || state != "replacement" {
		missing.add(fmt.Sprintf("the replacement's readback before the release: %q %s", state, why), all...)
		return
	}
	rig.releaseAndAwaitExit("after the record was replaced")
	if !pcoTClosed(run.child.done) {
		missing.add("the released child's exit was not delivered", all...)
	}
	var final pcoTObservation
	f, ok := rig.settle(&final)
	if !ok {
		missing.add("no lifetime was captured for the final state", all...)
		return
	}
	missing.add(f.cleanup, all...)
	missing.add(f.record, "Record")
	missing.add(f.journal, "Events")
	obs.Record, obs.Events = final.Record, final.Events
}

// pcogFailure is a copy of a stop failure the owner returned, taken as soon as the call returned.
type pcogFailure struct {
	present bool
	value   proxyStopFailure
}

// pcogRevoke revokes the owner's writes and copies the failure it returns at once.
func pcogRevoke(rig *pcoTRig, what string) (pcogFailure, string) {
	return pcogCall(what, func() pcogFailure {
		f := rig.p.revokeWrites()
		if f == nil {
			return pcogFailure{}
		}
		return pcogFailure{present: true, value: *f}
	})
}

// pcogRecordState spells a record state.
func pcogRecordState(s proxyRecordState) string {
	switch s {
	case proxyRecordUnknown:
		return "unknown"
	case proxyRecordAbsent:
		return "absent"
	case proxyRecordKept:
		return "kept"
	}
	return fmt.Sprintf("invalid (%d)", s)
}

// pcogSpell spells a whole stop failure.
func pcogSpell(f proxyStopFailure) string {
	return fmt.Sprintf("serial %d, pid %d, token %q, last signal %q, record %s", f.serial, f.pid, f.token, f.lastSignal, pcogRecordState(f.record))
}

// pcogAgainstCaptured spells a stop failure against the captured lifetime's serial.
func pcogAgainstCaptured(f pcogFailure, serial uint64) string {
	if !f.present {
		return "none"
	}
	if f.value.serial != serial {
		return fmt.Sprintf("serial %d instead of the captured %d, with its record %s", f.value.serial, serial, pcogRecordState(f.value.record))
	}
	return "the captured serial with its record " + pcogRecordState(f.value.record)
}

// pcogLatePublication parks a direct Start after its store committed and before the result is fixed, and runs the
// escalation of the captured lifetime under a root reference while the child's delivery is held until it expired
// failed. The first revocation then names the lifetime with its record state unknown. The publication's committed
// result is then fixed, and a second revocation, with the delivery still held, must return a failure equal by value
// to the copy of the first.
func pcogLatePublication(ctx context.Context, rig *pcoTRig, rec *pcogRecorder) {
	var obs pcogObservation
	missing := pcogMissing{}
	all := []string{"FirstFailure", "SecondFailure"}
	defer func() { rec.finalizeAll(&obs, missing, all...) }()

	entered, releaseDelivery, deliveryEnded := rig.holdDelivery(nil)
	defer releaseDelivery()
	delivered := pcogDelivered(rig)
	publication := pcogHoldPublication(rig, proxyPublicationReturning)
	defer publication.let()
	rec.teardown(releaseDelivery, publication.let)

	startCtx, cancelStart := context.WithTimeout(ctx, pcoTScenarioBound)
	defer cancelStart()
	started := pcogGo(func() pcogStarted {
		child, err := rig.o.Start(startCtx)
		return pcogStarted{child: child, err: err, ctxErr: startCtx.Err()}
	})
	if why := publication.parkedAt(rig); why != "" {
		missing.add(why, all...)
		return
	}
	run := rig.run()
	if run == nil {
		missing.add("no lifetime was captured at the held publication result", all...)
		return
	}
	ref, why := pcogRoot(rig)
	if why != "" {
		missing.add(why, all...)
		return
	}
	// The stop reference is finished exactly once, on every path: after the cleanup was joined, or here.
	var finishOnce sync.Once
	dropRef := func() string {
		why := ""
		finishOnce.Do(func() { why = pcogFinishWork(ref, "finishing the stop reference") })
		return why
	}
	defer dropRef()
	if !rig.waitReady(1) {
		missing.add("the stand-in never reported ready, so its SIGTERM was not shown ignored", all...)
		return
	}
	// What the returned barrier stands for is not declared; the lifetime's stopped barrier is the escalation's end.
	escalation, why := pcogCall("beginEscalation", func() <-chan struct{} { return rig.p.beginEscalation(run, ref) })
	if why != "" {
		missing.add(why, all...)
		return
	}
	if !pcoTAwait(entered, rig.abort, pcoTWait) {
		missing.add(fmt.Sprintf("the killed child's delivery was not reached within %v", pcoTWait), all...)
		return
	}
	if pid := delivered(); pid != run.child.pid {
		missing.add(fmt.Sprintf("the held delivery is of pid %d, not of the captured lifetime's %d", pid, run.child.pid), all...)
		return
	}
	if why := pcogExpiry(rig, run, deliveryEnded, publication); why != "" {
		missing.add(why, all...)
		return
	}
	rig.note("the barrier beginEscalation returned: present %v, closed at the expiry %v", escalation != nil, pcoTClosed(escalation))

	first, why := pcogRevoke(rig, "the first revocation")
	if why != "" {
		missing.add(why, all...)
		return
	}
	obs.FirstFailure = pcogAgainstCaptured(first, run.child.serial)
	if first.present {
		rig.note("the first revocation returned %s", pcogSpell(first.value))
	}
	if held := pcoTHoldEnded(deliveryEnded(), "the first revocation's return"); held != "" {
		missing.add("the delivery: "+held, all...)
	}
	if held := pcoTHoldEnded(publication.ended(), "the first revocation's return"); held != "" {
		missing.add("the publication result: "+held, all...)
	}
	if !first.present {
		missing.add("the first revocation returned no failure to compare with", "SecondFailure")
	}

	publication.let()
	if !pcoTAwait(publication.fixed, rig.abort, pcoTWait) {
		missing.add(fmt.Sprintf("the late publication result was not fixed within %v", pcoTWait), "SecondFailure")
	} else if committed, err := publication.fixedResult(); !committed || err != nil {
		missing.add(fmt.Sprintf("the late publication result was fixed as committed %v with error %v, not as a commitment", committed, err), "SecondFailure")
	}
	if got, why := pcogAwait(started, "Start"); why != "" {
		missing.add(why, "SecondFailure")
	} else {
		transfer, _ := pcogTransfer(got)
		rig.note("Start returned %v (%s)", got.err, transfer)
	}
	type fixedRecord struct {
		published bool
		record    procinfo.Record
	}
	fixed, why := pcogLocked(rig, "the lifetime's published record", func() fixedRecord {
		return fixedRecord{published: run.child.published, record: run.child.record}
	})
	if why == "" {
		kind, file, err := rig.readRecord()
		switch {
		case err != nil:
			why = pcoTReadFailed("the pid record", err)
		case !fixed.published || kind != "file" || file != fixed.record:
			why = fmt.Sprintf("the store commitment was not fixed: published %v, the pid record %q matches it %v", fixed.published, kind, file == fixed.record)
		}
	}
	if why != "" {
		missing.add(why, "SecondFailure")
	}

	second, why := pcogRevoke(rig, "the second revocation")
	switch {
	case why != "":
		missing.add(why, "SecondFailure")
	case !second.present:
		obs.SecondFailure = "none"
	case second.value == first.value:
		obs.SecondFailure = pcogEqual
	default:
		obs.SecondFailure = "differs from the first: " + pcogSpell(second.value) + " after " + pcogSpell(first.value)
	}
	if held := pcoTHoldEnded(deliveryEnded(), "the second revocation's return"); held != "" {
		missing.add("the delivery: "+held, "SecondFailure")
	}

	releaseDelivery()
	var final pcoTObservation
	f, ok := rig.settle(&final)
	if !ok {
		missing.add("no lifetime was captured for the final state", "SecondFailure")
		return
	}
	final.EndedBy = pcoTEndedBy(run)
	missing.add(pcoTKillCase(&final, f), "SecondFailure")
	if why := dropRef(); why != "" {
		rig.problem("%s", why)
	}
}

// pcogFinishedReference finishes the only root of a fresh owner after its writes were revoked, sees late close, and
// then asks that finished reference for child work: the owner must give no live reference and count no new work.
func pcogFinishedReference(_ context.Context, rig *pcoTRig, rec *pcogRecorder) {
	var obs pcogObservation
	missing := pcogMissing{}
	all := []string{"ChildWork", "WorkAdded"}
	// stray is a live reference the owner should not have returned; it is finished only after the assertions were
	// finalized.
	var stray *proxyWork
	defer func() {
		if stray != nil {
			if why := pcogFinishWork(stray, "finishing the returned child reference"); why != "" {
				rig.problem("%s", why)
			}
		}
	}()
	defer func() { rec.finalizeAll(&obs, missing, all...) }()

	ref, why := pcogRoot(rig)
	if why != "" {
		missing.add(why, all...)
		return
	}
	finished := false
	defer func() {
		if !finished {
			if why := pcogFinishWork(ref, "finishing the root"); why != "" {
				rig.problem("%s", why)
			}
		}
	}()
	if _, why := pcogCall("revokeWrites", rig.p.revokeWrites); why != "" {
		missing.add(why, all...)
		return
	}
	late, why := pcogLate(rig)
	if why != "" {
		missing.add(why, all...)
		return
	}
	if pcoTClosed(late) {
		missing.add("late was closed while the root was live, so the seal was not witnessed", all...)
		return
	}
	finished = true
	if why := pcogFinishWork(ref, "finishing the root"); why != "" {
		missing.add(why, all...)
		return
	}
	if !pcoTAwait(late, rig.abort, pcoTWait) {
		missing.add(fmt.Sprintf("late did not close within %v of the root's finish", pcoTWait), all...)
		return
	}
	before, why := pcogLocked(rig, "the counted work", func() int { return rig.p.work })
	if why != "" {
		missing.add(why, all...)
		return
	}
	var asked pcogReturned[*proxyWork]
	timer := time.NewTimer(pcoTWait)
	defer timer.Stop()
	select {
	case asked = <-pcogGo(ref.childWork):
	case <-timer.C:
		missing.add(fmt.Sprintf("childWork did not return within %v", pcoTWait), all...)
		return
	}
	type counted struct {
		work int
		live bool
	}
	// The count is read after a panic too; a panic is compared whether or not the count can be read.
	after, why := pcogLocked(rig, "the counted work and the returned reference", func() counted {
		return counted{work: rig.p.work, live: asked.value != nil && asked.value.live}
	})
	if why != "" {
		missing.add(why, "WorkAdded")
	} else {
		obs.WorkAdded = after.work - before
	}
	switch {
	case asked.recovered != nil:
		obs.ChildWork = fmt.Sprintf("a panic: %v", asked.recovered)
	case asked.value == nil:
		obs.ChildWork = pcogRefused
		rig.note("childWork refused the finished parent by returning no reference")
	case why != "":
		// Whether the returned reference is live was not read; it is finished for teardown all the same.
		missing.add(why, "ChildWork")
		stray = asked.value
	case !after.live:
		obs.ChildWork = pcogRefused
		rig.note("childWork refused the finished parent by returning a reference that is not live")
	default:
		obs.ChildWork = "a live reference"
		stray = asked.value
	}
}
