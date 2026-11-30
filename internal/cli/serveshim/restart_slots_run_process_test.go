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
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// Process ownership in the rows of TestRestartSlots that run serveshim.Run. The rows start no process themselves and
// never signal, probe, wait for or reap a process by its number. The supervisor under test starts, signals and reaps
// every process: its version commands through readVersion, which bounds each by 5 s, cancels it on the stop and is its
// only reaper, and its workers through its spawn, its ordered stop and its exit watcher, their only reaper. A worker
// is /bin/sleep 20 reached by exec from a launcher; a version command is a launcher statement or the native fixture's
// version or hang role reached by exec, each role arming its own 20 s alarm at entry. None of them has a descendant.
// The rows only accept and answer the native roles' authenticated control connection. Files: the row creates the
// state root, its logs directory, the launchers' directory, the stable binary's directory and the mark file under its
// own temporary directory and reads or writes them only through descriptors it holds, except that a counted
// launcher's shell reopens the row's own mark file by its name for each append; the supervisor writes its state
// root (records, their mirrors, the control token, the journal, locks, logs/shim.log); the native fixture writes its
// private stage directory and its socket directory, as its own package documents.

const (
	// restartSlotTEcho is a launcher's version statement that answers restartSlotTVersion.
	restartSlotTEcho = "echo " + restartSlotTVersion + "; exit 0"
	// restartSlotTNativeVersion is what the native fixture's version role prints.
	restartSlotTNativeVersion = "1.2.4"
	// restartSlotTGeneration is the startup generation of every supervisor these rows run.
	restartSlotTGeneration = "restart-slots-generation"
	// restartSlotTVersionLimit is the version reader's own limit on one version command, counted from its start.
	restartSlotTVersionLimit = 5 * time.Second
	// restartSlotTStopMargin is how much earlier than that limit a return must come for the row to tell that the stop,
	// not the limit, ended the version command.
	restartSlotTStopMargin = time.Second
	// restartSlotTMarks is the name of the file each version command of a counted configured launcher appends one byte
	// to.
	restartSlotTMarks = "version-calls"
)

// restartSlotTBuffer is a writer the supervisor and the row share.
type restartSlotTBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *restartSlotTBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *restartSlotTBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// restartSlotTInitial is the restart state Run had built when it exposed the supervisor.
type restartSlotTInitial struct {
	// Busy reports that the supervisor's mutex stayed held through the hook.
	Busy             bool
	Slot             bool
	SlotCap, SlotLen int
	Pending, Seq     uint64
}

// restartSlotTRun is one serveshim.Run of a row, with the supervisor it built as SupervisorReady exposed it.
type restartSlotTRun struct {
	t                                                   *testing.T
	home, state, work, configured, stable, stage, trial string
	marks                                               string
	workRoot, marksRoot                                 *os.Root
	configuredInfo, marksInfo                           fs.FileInfo
	stateDir                                            *atomicfile.Dir
	log                                                 *restartSlotTLog
	journal                                             *restartSlotTJournal
	shim                                                atomic.Pointer[shim]
	initial                                             restartSlotTInitial
	checks, starts, selects                             []*restartSlotTHold
	nCheck, nStart, nSelect                             atomic.Int32
	reportGate                                          chan struct{}
	openReport                                          func()
	cancel                                              context.CancelFunc
	done                                                chan struct{}
	result                                              error
	stderr                                              *restartSlotTBuffer
	calls                                               restartSlotTCalls
	trials                                              *gatewaytest.NativeTrial
}

// restartSlotTRunOptions configures one Run.
type restartSlotTRunOptions struct {
	// configured is the version statement of the configured worker executable's launcher.
	configured string
	// stable is the version statement of the stable binary's launcher, or "" when no stable binary is installed.
	stable string
	// checks, starts and selects are how many of the first launch checks, starts and stop selections are held.
	checks, starts, selects int
	// trial is staged before the launchers are written, so that a statement can exec its path; zero for none.
	trial gatewaytest.NativeRole
	// counted makes every version command of the configured launcher append one byte to the row's mark file first.
	counted bool
}

// restartSlotTLauncherBody is a launcher that fails closed: only the sole argument version runs the version statement,
// only the sole argument serve-worker runs the worker, and every other invocation exits 64 at once.
//
// The worker and the inline version answers are a narrow exception to the shared native fixture, granted because the
// fixture's worker role has no body yet: the worker is /bin/sleep 20 reached by exec in the launcher's own process,
// and a version answer is a shell echo or exit. They are not the shared native fixture. Neither starts a descendant
// (printf, echo and exit are shell builtins), both fail closed, the sleep ends by itself after 20 s, and each is
// started and reaped only by Run or its version reader. Where a native role exists, version or hang, the rows exec it.
func restartSlotTLauncherBody(version string) []byte {
	return []byte("#!/bin/sh\nif [ \"$#\" = 1 ] && [ \"$1\" = version ]; then\n" + version + "\nfi\n" +
		"if [ \"$#\" = 1 ] && [ \"$1\" = serve-worker ]; then\nexec /bin/sleep 20\nfi\nexit 64\n")
}

// restartSlotTCreate creates name exclusively in the directory root holds, writes data and gives it mode 0755 on its
// own descriptor, and returns its path under dir and the identity of the file it created.
func restartSlotTCreate(t *testing.T, root *os.Root, dir, name string, data []byte) (string, fs.FileInfo) {
	t.Helper()
	file, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o700)
	if err != nil {
		t.Fatalf("fixture error: create %s: %v", name, err)
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Chmod(0o755)
	}
	var info fs.FileInfo
	if err == nil {
		info, err = file.Stat()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatalf("fixture error: write %s: %v", name, err)
	}
	return filepath.Join(dir, name), info
}

// restartSlotTDir creates path with mode 0700, which must not exist, and opens it; the row holds it until its end.
func restartSlotTDir(t *testing.T, path string) *os.Root {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

// restartSlotTQuote quotes path for a launcher statement.
func restartSlotTQuote(t *testing.T, path string) string {
	t.Helper()
	if strings.ContainsAny(path, "'\n") {
		t.Fatalf("fixture error: path %q cannot be quoted for a launcher", path)
	}
	return "'" + path + "'"
}

// restartSlotTExec is the launcher statement that execs path with the launcher's own arguments.
func restartSlotTExec(t *testing.T, path string) string {
	t.Helper()
	return "exec " + restartSlotTQuote(t, path) + " \"$@\""
}

// restartSlotTStartRun runs serveshim.Run with a configured launcher in the row's home and returns the run; its
// cleanup releases every hold, ends Run's context and waits for its return. statement, when set, gives the version
// statements once the native role is staged.
func restartSlotTStartRun(t *testing.T, opts restartSlotTRunOptions, statement func(r *restartSlotTRun) (configured, stable string)) *restartSlotTRun {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := &restartSlotTRun{
		t: t, home: home, state: filepath.Join(home, "state"), work: filepath.Join(home, "work"), stage: filepath.Join(home, "stage"),
		log: restartSlotTNewLog(), reportGate: make(chan struct{}), done: make(chan struct{}), stderr: new(restartSlotTBuffer),
	}
	var reportOnce sync.Once
	r.openReport = func() { reportOnce.Do(func() { close(r.reportGate) }) }
	stateRoot := restartSlotTDir(t, r.state)
	if err := stateRoot.Mkdir("logs", 0o700); err != nil {
		t.Fatal(err)
	}
	r.stateDir, err = atomicfile.OpenDir(r.state)
	if err != nil {
		t.Fatalf("fixture error: open the state root: %v", err)
	}
	t.Cleanup(func() { _ = r.stateDir.Close() })
	r.journal = restartSlotTNewJournal(t, r.log, filepath.Join(r.state, "logs"))
	r.workRoot = restartSlotTDir(t, r.work)
	if opts.counted {
		marks := filepath.Join(home, "marks")
		r.marksRoot = restartSlotTDir(t, marks)
		r.marks, r.marksInfo = restartSlotTCreate(t, r.marksRoot, marks, restartSlotTMarks, nil)
	}
	if opts.trial != 0 {
		r.trial = r.stageRole(opts.trial)
	}
	configured, stable := opts.configured, opts.stable
	if statement != nil {
		configured, stable = statement(r)
	}
	if opts.counted {
		configured = r.mark() + configured
	}
	r.configured, r.configuredInfo = restartSlotTCreate(t, r.workRoot, r.work, "worker", restartSlotTLauncherBody(configured))
	if stable != "" {
		bin := filepath.Join(home, ".claude", "model-gateway", "bin")
		r.stable, _ = restartSlotTCreate(t, restartSlotTDir(t, bin), bin, "model-gateway", restartSlotTLauncherBody(stable))
	}
	for range opts.checks {
		r.checks = append(r.checks, restartSlotTNewHold())
	}
	for range opts.starts {
		r.starts = append(r.starts, restartSlotTNewHold())
	}
	for range opts.selects {
		r.selects = append(r.selects, restartSlotTNewHold())
	}
	nth := func(holds []*restartSlotTHold, n *atomic.Int32) {
		if i := int(n.Add(1)) - 1; i < len(holds) {
			holds[i].pass()
		}
	}
	hooks := Hooks{
		// The supervisor is published once, after the journal observer is installed and the initial restart state
		// is read; the event that wakes the row is logged after the publication.
		SupervisorReady: func(s *shim) {
			s.files.AppendFile = r.journal.append
			r.initial = restartSlotTCapture(s)
			r.shim.Store(s)
			r.log.add("ready")
		},
		Launching: func() {
			if r.shim.Load() == nil {
				r.log.add("launch-before-ready")
			}
			r.log.add("launching")
		},
		LaunchCheck: func() { r.log.add("check"); nth(r.checks, &r.nCheck) },
		Starting:    func() { r.log.add("starting"); nth(r.starts, &r.nStart) },
		LaunchEnded: func(started bool) { r.log.add(fmt.Sprintf("ended:%v", started)) },
		Selected:    func() { r.log.add("selected"); nth(r.selects, &r.nSelect) },
		// No worker of these rows reports a listener; the report deadline's decision waits until the stop.
		ReportExpiring: func() { <-r.reportGate },
		StopInhibited:  func() { r.log.add("stop-inhibited"); r.openReport() },
	}
	fixture := gatewaytest.NewEnv(home, nil, nil, map[string]string{"MODEL_GATEWAY_STATE_DIR": r.state, "MODEL_GATEWAY_STARTUP_GENERATION": restartSlotTGeneration})
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	ctx, cancel := context.WithCancel(t.Context())
	r.cancel = cancel
	t.Cleanup(r.cleanup)
	go func() {
		defer close(r.done)
		r.result = Run(WithHooks(ctx, hooks), Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: r.configured,
			Version: restartSlotTVersion, Stdout: io.Discard, Stderr: r.stderr,
		})
		r.log.add("returned")
	}()
	return r
}

// restartSlotTCapture reads the restart state of s under its mutex, polling for a free mutex for at most the bound so
// that a hook called under the mutex fails the row instead of freezing Run.
func restartSlotTCapture(s *shim) restartSlotTInitial {
	deadline := time.Now().Add(restartSlotTBound)
	for !s.mu.TryLock() {
		if time.Now().After(deadline) {
			return restartSlotTInitial{Busy: true}
		}
		time.Sleep(time.Millisecond)
	}
	defer s.mu.Unlock()
	return restartSlotTInitial{Slot: s.restartSlot != nil, SlotCap: cap(s.restartSlot), SlotLen: len(s.restartSlot), Pending: s.pendingStart, Seq: s.startSeq}
}

// stageRole stages role of the native fixture in the row's stage directory and returns the verified path of its image;
// the trial's close is registered at once. A missing image is an infrastructure failure of the tier, never a skip.
func (r *restartSlotTRun) stageRole(role gatewaytest.NativeRole) string {
	t := r.t
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	if err := os.Mkdir(r.stage, 0o700); err != nil {
		t.Fatal(err)
	}
	trial, err := gatewaytest.PrepareNativeFixture(gatewaytest.NewEnv(r.home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}), r.stage, role, false)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeFixture(%q): %v", rune(role), err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("fixture error: close the native fixture trial: %v", err)
		}
	})
	r.trials = trial
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath: %v", err)
	}
	return path
}

// mark is the statement that appends one byte to the row's mark file; printf is a builtin of the shell, so the
// statement starts no process. The shell reopens the row's own mark file by its name for the append, and a failed
// append ends the launcher with status 65 before anything else runs.
func (r *restartSlotTRun) mark() string {
	return "printf x >>" + restartSlotTQuote(r.t, r.marks) + " || exit 65; "
}

// versionCalls returns how many version commands of the counted launcher ran its version statement: the size of the
// mark file, read through the held directory once the row checked that the name still holds the file it created.
func (r *restartSlotTRun) versionCalls() (int64, error) {
	info, err := r.marksRoot.Lstat(restartSlotTMarks)
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() || !os.SameFile(info, r.marksInfo) {
		return 0, errors.New("the mark file is not the file the row created")
	}
	return info.Size(), nil
}

// cleanup releases every launch hold, ends Run's context, joins the row's restart calls and waits for Run's return.
// The journal holds were released by their own cleanups before it; the native trial closes after it.
func (r *restartSlotTRun) cleanup() {
	for _, holds := range [][]*restartSlotTHold{r.checks, r.starts, r.selects} {
		for _, h := range holds {
			h.release()
		}
	}
	r.cancel()
	r.calls.join(r.t)
	if _, ok := restartSlotTAwait((<-chan struct{})(r.done), restartSlotTRunBound); !ok {
		// The report gate is opened by the stop; when the stop never got that far it is opened here.
		r.openReport()
		if _, ok := restartSlotTAwait((<-chan struct{})(r.done), restartSlotTRunBound); !ok {
			r.t.Errorf("fixture error: Run did not return within %v after its context ended; the reap of its children is unconfirmed", 2*restartSlotTRunBound)
		}
	}
}

// awaitReady returns the supervisor Run exposed through SupervisorReady and checks the restart state Run had built by
// then. It fails the row at once when Run launched a worker before the hook, took a reason to stop or returned first.
func (r *restartSlotTRun) awaitReady() *shim {
	t := r.t
	t.Helper()
	terminal := func(e string) bool {
		return e == "ready" || e == "launch-before-ready" || e == "selected" || e == "returned"
	}
	events, _ := r.log.await(restartSlotTBound, func(events []string) bool { return slices.ContainsFunc(events, terminal) })
	if slices.Contains(events, "launch-before-ready") {
		t.Fatalf("Run launched a worker before it exposed the supervisor through SupervisorReady; events %q", events)
	}
	if i := slices.IndexFunc(events, terminal); i < 0 || events[i] != "ready" {
		t.Fatalf("Run did not expose the supervisor through SupervisorReady before it stopped; events %q; stderr %q", events, r.stderr.String())
	}
	// Run reserves the first launch's ticket and makes the empty slot of capacity one before it exposes the supervisor;
	// a mismatch ends the row before the supervisor is handed to it.
	want := restartSlotTInitial{Slot: true, SlotCap: 1, SlotLen: 0, Pending: 1, Seq: 1}
	if diff := gocmp.Diff(want, r.initial); diff != "" {
		t.Fatalf("restart state when Run exposed the supervisor (-want +got):\n%s", diff)
	}
	return r.shim.Load()
}

// workerRecord reads the worker's authoritative pid record through the held state root once it exists, without
// following a link or waiting on a special file, within the bound. A missing record is waited for; any other failure
// of the read or of its decoding is returned at once.
func (r *restartSlotTRun) workerRecord() (procinfo.Record, error) {
	var rec procinfo.Record
	var failure error
	found := restartSlotTPoll(restartSlotTBound, func() bool {
		data, cut, err := r.stateDir.ReadFileTail(restartSlotTRecordName, restartSlotTFileLimit)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return false
		case err != nil:
			failure = err
		case cut:
			failure = fmt.Errorf("the record is longer than %d bytes", restartSlotTFileLimit)
		default:
			failure = json.Unmarshal(data, &rec)
		}
		return true
	})
	switch {
	case failure != nil:
		return procinfo.Record{}, fmt.Errorf("read the worker's pid record: %w", failure)
	case !found:
		return procinfo.Record{}, fmt.Errorf("the worker's pid record did not appear within %v", restartSlotTBound)
	}
	return rec, nil
}

// checkWorker checks that the worker whose pid record was published runs path at version.
func (r *restartSlotTRun) checkWorker(path, version string) {
	t := r.t
	t.Helper()
	rec, err := r.workerRecord()
	if err != nil {
		t.Error(err)
		return
	}
	if rec.Command != path+" serve-worker" || rec.Image.Path != path || rec.Version != version {
		t.Errorf("the published worker runs %q (image %q, version %q); want %q at version %q", rec.Command, rec.Image.Path, rec.Version, path+" serve-worker", version)
	}
}

// stopCleanly ends Run's context and checks, once Run returned, that it returned nil and took no reason to stop before
// the row ended its context.
func (r *restartSlotTRun) stopCleanly() {
	t := r.t
	t.Helper()
	before := r.log.snapshot()
	r.cancel()
	if _, ok := restartSlotTAwait((<-chan struct{})(r.done), restartSlotTRunBound); !ok {
		t.Fatalf("Run did not return within %v after its context ended", restartSlotTRunBound)
	}
	if r.result != nil {
		t.Errorf("Run returned %v; want nil from the end of its context", r.result)
	}
	if n := restartSlotTCount(before, "selected"); n != 0 {
		t.Errorf("Run took %d reasons to stop while the row ran; events %q; stderr %q", n, before, r.stderr.String())
	}
}

// admit accepts the staged role's connection, admits it and reads its announcement, within the bound. The supervisor
// started the process; the bound pid is the one its own connection carries, and the row never signals, waits for or
// reaps it.
func (r *restartSlotTRun) admit(role gatewaytest.NativeRole) *gatewaytest.NativePeer {
	t := r.t
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), restartSlotTBound)
	defer cancel()
	peer, err := r.trials.Accept(ctx, role)
	if err != nil {
		t.Fatalf("the command of role %q did not connect: %v", rune(role), err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if err := peer.Admit(peer.PID()); err != nil {
		t.Fatalf("fixture error: Admit: %v", err)
	}
	if err := peer.ReadAnnounce(ctx); err != nil {
		t.Fatalf("fixture error: ReadAnnounce: %v", err)
	}
	return peer
}

// restartSlotTSupersede holds launch attempts at their check before the fence admits them and accepts a restart with
// each body while the next attempt is held; it returns the events once the last choice's worker started.
func restartSlotTSupersede(t *testing.T, r *restartSlotTRun, bodies ...string) ([]string, bool) {
	t.Helper()
	s := r.awaitReady()
	for i, body := range bodies {
		if !restartSlotTEntered(t, r.checks[i], fmt.Sprintf("launch attempt %d's check before the start fence", i+1)) {
			return nil, false
		}
		if err := restartSlotTRestart(t.Context(), s, body); err != nil {
			t.Errorf("restart(%s) = %v; want nil", body, err)
			return nil, false
		}
		r.checks[i].release()
	}
	events, ok := r.log.await(restartSlotTBound, restartSlotTHas("ended:true", 1))
	if !ok {
		t.Errorf("no worker started after the held attempts were released; events %q; stderr %q", events, r.stderr.String())
	}
	return events, ok
}

// restartSlotTCheckSuperseded checks that every held attempt ended without a process, that only the last attempt was
// admitted, and that one worker start was journaled.
func restartSlotTCheckSuperseded(t *testing.T, r *restartSlotTRun, events []string, superseded int) {
	t.Helper()
	if n := restartSlotTCount(events, "starting"); n != 1 {
		t.Errorf("%d launch attempts were admitted at the start fence; want only the last choice's: %q", n, events)
	}
	// A discarded attempt's end and its successor's start are not ordered against each other.
	if events, ok := r.log.await(restartSlotTBound, restartSlotTHas("ended:false", superseded)); !ok {
		t.Errorf("want %d attempts ended without a process: %q", superseded, events)
	}
	if _, ok := r.log.await(restartSlotTBound, restartSlotTHas("appended:worker-started", 1)); !ok {
		t.Errorf("the worker's start record was not appended; events %q", r.log.snapshot())
	}
	if n := len(restartSlotTEvents(r.journal.records(t), "worker-started")); n != 1 {
		t.Errorf("%d worker starts were journaled; want 1", n)
	}
}

func restartSlotTSupersededToStable(t *testing.T) {
	r := restartSlotTStartRun(t, restartSlotTRunOptions{configured: restartSlotTEcho, stable: restartSlotTEcho, checks: 1}, nil)
	events, ok := restartSlotTSupersede(t, r, restartSlotTBody(t, r.stable))
	if !ok {
		return
	}
	restartSlotTCheckSuperseded(t, r, events, 1)
	r.checkWorker(r.stable, restartSlotTVersion)
	r.stopCleanly()
}

func restartSlotTSupersededToConfigured(t *testing.T) {
	r := restartSlotTStartRun(t, restartSlotTRunOptions{configured: restartSlotTEcho, stable: restartSlotTEcho, checks: 2}, nil)
	events, ok := restartSlotTSupersede(t, r, restartSlotTBody(t, r.stable), restartSlotTBody(t, r.configured))
	if !ok {
		return
	}
	restartSlotTCheckSuperseded(t, r, events, 2)
	r.checkWorker(r.configured, restartSlotTVersion)
	r.stopCleanly()
}

func restartSlotTCachedFailure(t *testing.T) {
	r := restartSlotTStartRun(t, restartSlotTRunOptions{configured: "exit 3", selects: 1, counted: true}, nil)
	s := r.awaitReady()
	if !restartSlotTEntered(t, r.selects[0], "Run's selection of the failed preparation") {
		return
	}
	// A second version command would now succeed: the configured launcher, checked to be still the file the row
	// created, is replaced by one that answers, and that one counts its version commands as well.
	if info, err := r.workRoot.Lstat("worker"); err != nil || !info.Mode().IsRegular() || !os.SameFile(info, r.configuredInfo) {
		t.Fatalf("fixture error: the configured launcher is not the file the row created (%v)", err)
	}
	restartSlotTCreate(t, r.workRoot, r.work, "worker.next", restartSlotTLauncherBody(r.mark()+restartSlotTEcho))
	if err := r.workRoot.Rename("worker.next", "worker"); err != nil {
		t.Fatalf("fixture error: replace the configured executable: %v", err)
	}
	err := restartSlotTRestart(t.Context(), s, "{}")
	want := "the worker executable " + r.configured + " did not report its version: "
	switch {
	case err == nil:
		t.Errorf("restart(%q) after the failed preparation = nil; want that failure", "{}")
	case errors.Is(err, errRestartSlotTPanicked), errors.Is(err, workerproc.ErrCandidate), errors.Is(err, supervisor.ErrRestartStopping):
		t.Errorf("restart(%q) = %v; want the preparation's failure, neither a candidate refusal nor the stopping error", "{}", err)
	case !strings.Contains(err.Error(), want):
		t.Errorf("restart(%q) = %v; want the preparation's failure containing %q", "{}", err, want)
	}
	if n, err := r.versionCalls(); err != nil || n != 1 {
		t.Errorf("%d version commands of the configured executable ran (%v); want 1, the failed preparation's", n, err)
	}
	if recs := restartSlotTEvents(r.journal.records(t), restartSlotTRequested); len(recs) != 0 {
		t.Errorf("request records %+v; want none", recs)
	}
	r.selects[0].release()
	if _, ok := restartSlotTAwait((<-chan struct{})(r.done), restartSlotTRunBound); !ok {
		t.Fatalf("Run did not return after its failed preparation")
	}
	if events := r.log.snapshot(); restartSlotTCount(events, "launching") != 0 {
		t.Errorf("a worker launch began; events %q", events)
	}
	if r.result == nil || !strings.HasPrefix(r.result.Error(), "model-gateway: could not start the shim worker: "+want) {
		t.Errorf("Run returned %v; want the named start failure of %s", r.result, r.configured)
	}
}

func restartSlotTOnePreparation(t *testing.T) {
	r := restartSlotTStartRun(t, restartSlotTRunOptions{trial: gatewaytest.NativeVersion, counted: true}, func(r *restartSlotTRun) (string, string) {
		return restartSlotTExec(t, r.trial), ""
	})
	s := r.awaitReady()
	// The first launch's preparation is held in its version command's exchange.
	peer := r.admit(gatewaytest.NativeVersion)
	result := r.calls.async(t.Context(), s, "{}")
	if !restartSlotTPoll(restartSlotTBound, func() bool { return len(s.restartSlot) == 1 }) {
		t.Errorf("the restart did not take the slot within %v", restartSlotTBound)
	}
	ctx, cancel := context.WithTimeout(t.Context(), restartSlotTBound)
	defer cancel()
	if err := peer.RequestVersion(ctx); err != nil {
		t.Fatalf("fixture error: RequestVersion: %v", err)
	}
	if err := peer.Acknowledge(ctx); err != nil {
		t.Fatalf("fixture error: Acknowledge: %v", err)
	}
	if err, ok := restartSlotTAwait(result, restartSlotTBound+restartSlotTVersionLimit); !ok || err != nil {
		t.Fatalf("the restart that overlapped the preparation returned %v (returned: %v); want nil", err, ok)
	}
	if events, ok := r.log.await(restartSlotTBound, restartSlotTHas("ended:true", 1)); !ok {
		t.Fatalf("no worker started after the preparation; events %q; stderr %q", events, r.stderr.String())
	}
	// Both needs completed: the count of version commands is final.
	if n, err := r.versionCalls(); err != nil || n != 1 {
		t.Errorf("%d version commands of the configured executable ran (%v); want 1, shared by the first launch and the restart", n, err)
	}
	if n := len(restartSlotTEvents(r.journal.records(t), restartSlotTRequested)); n != 1 {
		t.Errorf("%d request records; want 1", n)
	}
	r.checkWorker(r.configured, restartSlotTNativeVersion)
	r.stopCleanly()
}

func restartSlotTStopInChooser(t *testing.T) {
	r := restartSlotTStartRun(t, restartSlotTRunOptions{trial: gatewaytest.NativeVersionHang}, func(r *restartSlotTRun) (string, string) {
		return restartSlotTEcho, restartSlotTExec(t, r.trial)
	})
	s := r.awaitReady()
	// The candidate's version command starts after this instant, so its own limit cannot end it before called plus
	// restartSlotTVersionLimit.
	called := time.Now()
	result := r.calls.async(t.Context(), s, restartSlotTBody(t, r.stable))
	// The candidate's version command is running: its role connected and announced itself.
	r.admit(gatewaytest.NativeVersionHang)
	r.cancel()
	err, ok := restartSlotTAwait(result, restartSlotTBound)
	took := time.Since(called)
	if !ok {
		t.Fatalf("the restart did not return within %v of the stop", restartSlotTBound)
	}
	if took >= restartSlotTVersionLimit-restartSlotTStopMargin {
		t.Errorf("inconclusive, and so a failure: the restart returned %v after its call, within %v of the version command's own limit of %v, so the row cannot tell that the stop ended it", took, restartSlotTStopMargin, restartSlotTVersionLimit)
	}
	if !errors.Is(err, supervisor.ErrRestartStopping) {
		t.Errorf("restart = %v; want an error matching supervisor.ErrRestartStopping", err)
	}
	if _, ok := restartSlotTAwait((<-chan struct{})(r.done), restartSlotTRunBound); !ok {
		t.Fatalf("Run did not return after its context ended")
	}
	if recs := restartSlotTEvents(r.journal.records(t), restartSlotTRequested); len(recs) != 0 {
		t.Errorf("request records %+v; want none", recs)
	}
}

// restartSlotTRequestBeforeStart holds the first launch at its start (atStart) or at its check, accepts a restart whose
// request record is held in its append, releases the launch and waits until the launch made its worker current, the
// last step before its start record. It then checks that the start record is appended after the request record or,
// with action set, that the action the request claimed for the admitted launch moved to that worker. It claims only the
// order of the records; whether the launch waited on the request's barrier is decided by reading.
func restartSlotTRequestBeforeStart(t *testing.T, atStart, action bool) {
	opts := restartSlotTRunOptions{configured: restartSlotTEcho}
	if atStart {
		opts.starts = 1
	} else {
		opts.checks = 1
	}
	r := restartSlotTStartRun(t, opts, nil)
	s := r.awaitReady()
	held := r.checks
	if atStart {
		held = r.starts
	}
	if !restartSlotTEntered(t, held[0], "the first launch's held point") {
		return
	}
	appendHold := restartSlotTArm(t, r.journal, restartSlotTRequested)
	result := r.calls.async(t.Context(), s, "{}")
	if !restartSlotTEntered(t, appendHold, "the append of the request record") {
		return
	}
	var claimed *restartAction
	if action {
		claimed = restartSlotTSafe(s, func() *restartAction {
			if a := s.launchAction; a != nil && a.requested == s.lastRequested {
				return a
			}
			return nil
		})
		if claimed == nil {
			t.Fatal("while the request record is appended the admitted launch carries no action of that request")
		}
	}
	held[0].release()
	var w *workerProc
	if !restartSlotTPoll(restartSlotTBound, func() bool {
		w = restartSlotTSafe(s, func() *workerProc { return s.current })
		return w != nil
	}) {
		t.Fatalf("the launch made no worker current within %v; events %q; stderr %q", restartSlotTBound, r.log.snapshot(), r.stderr.String())
	}
	if action {
		var moved, left *restartAction
		var latest chan struct{}
		restartSlotTSafe(s, func() bool { moved, left, latest = w.restart, s.launchAction, w.lastRequested; return true })
		if moved != claimed || left != nil || latest != claimed.requested {
			t.Errorf("once the admitted launch made its worker current: the worker carries the claimed action %v, an action is left on the launch %v, the worker's latest barrier is the request's %v; want the claimed action moved to the worker", moved == claimed, left != nil, latest == claimed.requested)
		}
		appendHold.release()
		if err, ok := restartSlotTAwait(result, restartSlotTBound); !ok || err != nil {
			t.Fatalf("restart returned %v (returned: %v); want nil", err, ok)
		}
		if events, ok := r.log.await(restartSlotTBound, restartSlotTHas("ended:true", 1)); !ok {
			t.Fatalf("the launch did not end with its worker started; events %q", events)
		}
		r.stopCleanly()
		return
	}
	// The worker is current, so its start record is the launch's next step. A start record appended while the request
	// record is held would precede it; the row watches for one, and the order is checked once both are appended.
	if events, _ := r.log.await(restartSlotTQuiet, restartSlotTHas("appending:worker-started", 1)); restartSlotTCount(events, "appending:worker-started") != 0 {
		t.Errorf("the worker's start record was appended while the request record was still being appended; events %q", events)
	}
	appendHold.release()
	if err, ok := restartSlotTAwait(result, restartSlotTBound); !ok || err != nil {
		t.Fatalf("restart returned %v (returned: %v); want nil", err, ok)
	}
	events, ok := r.log.await(restartSlotTBound, restartSlotTHas("appended:worker-started", 1))
	if !ok {
		t.Fatalf("the worker's start record was not appended; events %q", events)
	}
	if request, started := restartSlotTIndex(events, "appended:"+restartSlotTRequested, 1), restartSlotTIndex(events, "appending:worker-started", 1); request < 0 || started < request {
		t.Errorf("the start record was appended at event %d and the request record at %d; want the start after it: %q", started, request, events)
	}
	r.stopCleanly()
}

func restartSlotTStartAfterRequestAdmittedBefore(t *testing.T) {
	restartSlotTRequestBeforeStart(t, true, false)
}

func restartSlotTStartAfterRequestAdmittedAfter(t *testing.T) {
	restartSlotTRequestBeforeStart(t, false, false)
}

func restartSlotTActionMoves(t *testing.T) {
	restartSlotTRequestBeforeStart(t, true, true)
}
