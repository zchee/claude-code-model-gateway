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

package serveshim_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// Process ownership in the tests of the launch choice. No code of these tests signals, probes, waits for or reaps a
// process by its number.
//   - A row process: this test binary started by launchChoiceTInRowProcess with the exact row selector in its
//     environment. The parent starts it with exec.CommandContext, bounds it with launchChoiceTRowLimit and its
//     WaitDelay, and reaps it with Wait on every exit. The row's own bound is armed first and stays armed through
//     every cleanup of the row; when it fires the process exits with launchChoiceTRowExceeded and writes nothing.
//   - A supervisor: serveshim.Run in the package test process or in a row process; launchChoiceTStart cancels its
//     context in cleanup and waits for its return.
//   - A version command: started, bounded, signalled and reaped by the supervisor under test alone. It is the native
//     fixture's version or hang role, reached through a launcher whose only statements are exec: it arms its own 20 s
//     alarm before any exchange and has no child.
//   - A worker: started, signalled and reaped by the supervisor alone. Where a row needs no real worker it is the
//     native stand-in (it reports READY on its control channel, exits once the row sends Release, has no child and
//     ends at its own 15 s alarm) or /bin/sleep 20; neither enters this test binary or its venue guard. Only the
//     publication rows need a real worker, the package's owned fixture worker (this test binary entered as
//     serve-worker); it runs the venue guard first, and the guard's own probes are bounded and reaped by the guard
//     only while the guard lives: if the guard's parent dies first, nothing in these tests reaps them.
//   - The package's venue guard also runs in every row process, before its row.
//   - The child census of a row process observes, without consuming a status, whether SOME direct child of the row
//     process is live or unreaped; it does not identify which process that is. Only production holds the version
//     command's and the worker's process handles, and only production reaps them.
// Row processes are started with exec.CommandContext, as the landed adapter tests start theirs, and not through
// internal/gatewaytest, whose only launcher of this test binary does not fit: HelperCommand dispatches only to the
// package's single TestGatewayFixtureHelper entry, which these files may not change, and runs the helper under that
// entry rather than as a row of its own test with its subtests and cleanups; and RunFixtureWithin allows at most 30 s,
// while a row process needs the venue guard's 33 s and its row's own bound. The exception holds only because the
// parent alone owns the command handle, bounds it with launchChoiceTRowLimit and a 5 s WaitDelay, signals it only
// through that handle (the context's kill), reaps it only through its Wait on every path, passes an allowlisted
// environment, and decodes the row's own exit statuses; the row arms its own exit timer before anything else.
// Files: every directory a row writes or reads (its launchers' directory, the supervisor's state root, the stable
// binary's directory and the directories of foreign candidates) is created by the row with mode 0700 and opened
// before production runs, or, for a candidate's own directory, before the call that names it; it is used only
// through that descriptor, and at the row's end its pathname must still name it. A launcher is created exclusively through the held directory, given its mode on its own
// descriptor before it is closed, and its identity recorded then; a replacement checks both of its operands against
// the identities recorded at creation and renames within the held directory. No script writes a file: a launcher's
// only statements are exec or a bounded exit, and nothing is concluded from a launcher itself. Whether a version
// command or a worker ran is read from the native fixture's authenticated control channel and from the supervisor's
// own hooks. An admission shows that one invocation of a staged role happened; it never counts executions: a second
// execution of a role whose one-use capability was consumed is not admitted, but it still runs. The
// supervisor writes its state root (records and their mirrors, control token, journal, locks, logs/shim.log, the
// startup failure record); the native fixture writes its private stage directory and its own socket directory under
// /tmp (/tmp/mgwf-<trial>/s); a worker that is the owned fixture worker may write its refusal marker in the sandbox.
// The tests read the records through the held state root, without a reader that repairs a mirror.

const (
	// launchChoiceTVersionBound is the bound of one version command.
	launchChoiceTVersionBound = 5 * time.Second
	// launchChoiceTAlarm is the native version and hang roles' own alarm, armed at their entry, which cannot precede
	// the call that ran them.
	launchChoiceTAlarm = 20 * time.Second
	// launchChoiceTReportTimeout is how long a started worker has to report its listener.
	launchChoiceTReportTimeout = 5 * time.Second
	// launchChoiceTMargin is the margin added to a ceiling that a correct implementation meets by construction.
	launchChoiceTMargin = 3 * time.Second
	// launchChoiceTWait bounds the wait for one supervisor event. It includes the package's venue guard (33 s), which
	// a worker that is this test binary runs before it reports.
	launchChoiceTWait = 48 * time.Second
	// launchChoiceTQueued bounds the accept that confirms an ended watch: it takes a connection queued before the
	// watch ended.
	launchChoiceTQueued = 500 * time.Millisecond
	// launchChoiceTRowBound is a row process's own bound, armed when its row starts, after the venue guard.
	launchChoiceTRowBound = 90 * time.Second
	// launchChoiceTRowLimit is the parent's bound of a whole row process: the venue guard's budget (33 s), the row's
	// own bound and a margin.
	launchChoiceTRowLimit = 33*time.Second + launchChoiceTRowBound + 7*time.Second
	// launchChoiceTRowExceeded is the exit status of a row process whose own bound fired.
	launchChoiceTRowExceeded = 86
	// launchChoiceTGuardRefused is the exit status of the package's venue guard when it refuses the venue.
	launchChoiceTGuardRefused = 97
	// launchChoiceTRowKey selects one row of one test in a row process; its value is "<test>/<row>".
	launchChoiceTRowKey = "SERVESHIM_LAUNCH_CHOICE_ROW"
	// launchChoiceTGeneration is the startup generation every supervisor of these tests is given.
	launchChoiceTGeneration = "launch-choice-generation"
	// launchChoiceTAnswer is the version the native fixture's version role prints.
	launchChoiceTAnswer = "1.2.4"
	// launchChoiceTVersionFailure is the start of the named failure of a configured executable whose version could
	// not be read; the path and the cause follow it.
	launchChoiceTVersionFailure = "model-gateway: could not start the shim worker: the worker executable "
	// launchChoiceTVersionFailureMid separates the path from the cause in that failure.
	launchChoiceTVersionFailureMid = " did not report its version: "
	// launchChoiceTFileLimit bounds a read of a record of the state root.
	launchChoiceTFileLimit = 64 << 10
)

// launchChoiceTID is a file identity the test recorded when it created or opened the file.
type launchChoiceTID struct{ dev, ino uint64 }

func launchChoiceTIDOf(info fs.FileInfo) (launchChoiceTID, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return launchChoiceTID{}, fmt.Errorf("%s has no device and inode", info.Name())
	}
	return launchChoiceTID{uint64(st.Dev), st.Ino}, nil //nolint:unconvert // Dev is signed on some platforms.
}

// launchChoiceTDir is a directory the row created and holds open: every operation on its entries goes through the
// held descriptor, and ids are the identities of the entries the row created in it.
type launchChoiceTDir struct {
	path string
	root *os.Root
	id   launchChoiceTID
	mu   sync.Mutex
	ids  map[string]launchChoiceTID
}

// launchChoiceTNewDir creates path, which must not exist, with mode 0700 (and any missing parent), opens it and
// records its identity. At the row's end the pathname must still name the held directory.
func launchChoiceTNewDir(t *testing.T, path string) *launchChoiceTDir {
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
	info, err := root.Stat(".")
	if err == nil && !info.IsDir() {
		err = fmt.Errorf("%s is not a directory", path)
	}
	var id launchChoiceTID
	if err == nil {
		id, err = launchChoiceTIDOf(info)
	}
	if err != nil {
		_ = root.Close()
		t.Fatal(err)
	}
	d := &launchChoiceTDir{path: path, root: root, id: id, ids: map[string]launchChoiceTID{}}
	t.Cleanup(func() {
		d.check(t)
		_ = root.Close()
	})
	d.check(t)
	return d
}

// check fails the row unless d's pathname still names the directory the row holds.
func (d *launchChoiceTDir) check(t *testing.T) {
	t.Helper()
	info, err := os.Lstat(d.path)
	var id launchChoiceTID
	if err == nil {
		id, err = launchChoiceTIDOf(info)
	}
	if err != nil || !info.IsDir() || id != d.id {
		t.Errorf("fixture error: %s no longer names the directory the row holds (%v): %v", d.path, id, err)
	}
}

// entry returns the identity and mode of the entry name of d, without following a final link.
func (d *launchChoiceTDir) entry(name string) (launchChoiceTID, fs.FileMode, error) {
	info, err := d.root.Lstat(name)
	if err != nil {
		return launchChoiceTID{}, 0, err
	}
	id, err := launchChoiceTIDOf(info)
	return id, info.Mode(), err
}

// create writes the new file name in d with data, gives it mode on its own descriptor before closing it, records
// its identity and returns it as the executable the row expects production to inspect.
func (d *launchChoiceTDir) create(t *testing.T, name string, data []byte, mode os.FileMode) workerproc.Executable {
	t.Helper()
	f, err := d.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Chmod(mode)
	}
	var info fs.FileInfo
	if err == nil {
		info, err = f.Stat()
	}
	var id launchChoiceTID
	if err == nil {
		id, err = launchChoiceTIDOf(info)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	d.ids[name] = id
	d.mu.Unlock()
	st, _ := info.Sys().(*syscall.Stat_t)
	return workerproc.Executable{Image: procinfo.Image{Path: filepath.Join(d.path, name), Device: id.dev, Inode: id.ino}, Mode: info.Mode(), UID: int(st.Uid)}
}

// verify returns an error unless the entry name of d is still the regular file the row created there.
func (d *launchChoiceTDir) verify(name string) error {
	d.mu.Lock()
	want, ok := d.ids[name]
	d.mu.Unlock()
	id, mode, err := d.entry(name)
	if err != nil || !ok || id != want || !mode.IsRegular() {
		return fmt.Errorf("fixture error: %s is not the regular file the row created (%v): %w", name, id, err)
	}
	return nil
}

// replace moves the file name over target within d, after checking that both entries are still the regular files
// the row created, by the identities recorded at creation. It may run in a hook, on another goroutine than the row's.
func (d *launchChoiceTDir) replace(name, target string) error {
	if err := errors.Join(d.verify(name), d.verify(target)); err != nil {
		return err
	}
	if err := d.root.Rename(name, target); err != nil {
		return fmt.Errorf("fixture error: replace %s: %w", target, err)
	}
	d.mu.Lock()
	d.ids[target] = d.ids[name]
	delete(d.ids, name)
	d.mu.Unlock()
	return nil
}

// read reads the entry name of d without following a final link and without blocking on a special file, refusing
// anything but a regular file of at most launchChoiceTFileLimit bytes.
func (d *launchChoiceTDir) read(name string) ([]byte, error) {
	f, err := d.root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file (mode %v)", name, info.Mode())
	}
	data, err := io.ReadAll(io.LimitReader(f, launchChoiceTFileLimit+1))
	if err == nil && len(data) > launchChoiceTFileLimit {
		err = fmt.Errorf("%s holds more than %d bytes", name, launchChoiceTFileLimit)
	}
	return data, err
}

// absent fails the row unless the entry name is absent from the held directory d: only ENOENT for that leaf counts,
// and d's pathname must still name d.
func (d *launchChoiceTDir) absent(t *testing.T, name string) {
	t.Helper()
	if _, err := d.root.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s in the state root: %v; want it absent", name, err)
	}
	d.check(t)
}

// launchChoiceTQuote returns p in single quotes for a launcher, refusing a path the quoting cannot carry.
func launchChoiceTQuote(t *testing.T, p string) string {
	t.Helper()
	if strings.ContainsAny(p, "'\n") {
		t.Fatalf("fixture error: path %q cannot be quoted for a launcher", p)
	}
	return "'" + p + "'"
}

// launchChoiceTExec is the launcher statement that execs path with the launcher's own arguments.
func launchChoiceTExec(t *testing.T, path string) string {
	t.Helper()
	return "exec " + launchChoiceTQuote(t, path) + " \"$@\""
}

// launchChoiceTSleep is the statement of a worker that no row needs to observe: it has no child, never enters this
// test binary and ends by itself after 20 s.
const launchChoiceTSleep = "exec /bin/sleep 20"

// launchChoiceTOwnedWorker returns the statement that runs the package's owned fixture worker.
func launchChoiceTOwnedWorker(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return "exec " + launchChoiceTQuote(t, exe) + " serve-worker"
}

// launcher creates the configured launcher name in d. It fails closed: only the invocation whose sole argument is
// version runs the statement version, only the one whose sole argument is serve-worker (the worker invocation the
// row intends) runs the statement worker, and every other shape exits 64 at once without a child. Both statements
// are exec; the launcher writes nothing, and the rows credit its routing as no evidence of the argument list.
func (d *launchChoiceTDir) launcher(t *testing.T, name, version, worker string) workerproc.Executable {
	t.Helper()
	body := "#!/bin/sh\nif [ \"$#\" = 1 ] && [ \"$1\" = version ]; then\n" + version + "\nfi\n" +
		"if [ \"$#\" = 1 ] && [ \"$1\" = serve-worker ]; then\n" + worker + "\nfi\nexit 64\n"
	return d.create(t, name, []byte(body), 0o755)
}

// wrapper creates the launcher name in d whose only statement execs target with its arguments.
func (d *launchChoiceTDir) wrapper(t *testing.T, name, target string) workerproc.Executable {
	t.Helper()
	return d.create(t, name, []byte("#!/bin/sh\n"+launchChoiceTExec(t, target)+"\n"), 0o755)
}

// decoy creates the file name in d that is put over a launch path and must never run; its only statement execs a
// command that fails.
func (d *launchChoiceTDir) decoy(t *testing.T, name string) workerproc.Executable {
	t.Helper()
	return d.create(t, name, []byte("#!/bin/sh\nexec /usr/bin/false\n"), 0o755)
}

// launchChoiceTHome is the private tree of one row: home is the supervisor's home directory and sandbox, state its
// held state root, work the held directory of the row's launchers, and stage the native fixture's private
// directory, which only the fixture's trials write.
type launchChoiceTHome struct {
	home, stage string
	state, work *launchChoiceTDir
}

func launchChoiceTNewHome(t *testing.T) launchChoiceTHome {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := launchChoiceTHome{home: home, stage: filepath.Join(home, "stage")}
	if err := os.Mkdir(h.stage, 0o700); err != nil {
		t.Fatal(err)
	}
	h.state = launchChoiceTNewDir(t, filepath.Join(home, "state"))
	h.work = launchChoiceTNewDir(t, filepath.Join(home, "work"))
	return h
}

// stable returns the path of the stable binary under the gateway home of h's supervisor.
func (h launchChoiceTHome) stable() string {
	return filepath.Join(h.home, ".claude", "model-gateway", "bin", "model-gateway")
}

// launchChoiceTRun is one serveshim.Run of a row.
type launchChoiceTRun struct {
	cancel    context.CancelFunc
	done      chan struct{}
	result    error
	startedAt time.Time
	doneAt    time.Time
	stderr    *ownedBuffer
}

// launchChoiceTStart runs serveshim.Run with exe and version under hooks, with the environment of a sandbox at h and
// the entries of env. The report timer's decision is held for the whole row unless hooks sets ReportExpiring.
func launchChoiceTStart(t *testing.T, h launchChoiceTHome, exe, version string, env map[string]string, hooks serveshim.Hooks) *launchChoiceTRun {
	t.Helper()
	if hooks.ReportExpiring == nil {
		// The hold is released once the stop has inhibited further starts, before Run is joined; when the stop never
		// gets that far, the cleanup below releases it after the join's bounded wait, so that cleanup cannot hang.
		gate := make(chan struct{})
		var release sync.Once
		open := func() { release.Do(func() { close(gate) }) }
		hooks.ReportExpiring = func() { <-gate }
		inhibited := hooks.StopInhibited
		hooks.StopInhibited = func() {
			open()
			if inhibited != nil {
				inhibited()
			}
		}
		// Registered before the join below, so that it runs after it.
		t.Cleanup(open)
	}
	overrides := map[string]string{"MODEL_GATEWAY_STATE_DIR": h.state.path, "MODEL_GATEWAY_STARTUP_GENERATION": launchChoiceTGeneration}
	maps.Copy(overrides, env)
	fixture := gatewaytest.NewEnv(h.home, nil, nil, overrides)
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	ctx, cancel := context.WithCancel(t.Context())
	r := &launchChoiceTRun{cancel: cancel, done: make(chan struct{}), stderr: new(ownedBuffer), startedAt: time.Now()}
	go func() {
		defer close(r.done)
		r.result = serveshim.Run(serveshim.WithHooks(ctx, hooks), serveshim.Options{
			Environment: entries, Home: func() (string, error) { return h.home, nil }, Executable: exe,
			Version: version, Stdout: io.Discard, Stderr: r.stderr,
		})
		r.doneAt = time.Now()
	}()
	t.Cleanup(func() {
		cancel()
		_, _ = stopTAwait(t, (<-chan struct{})(r.done), launchChoiceTWait, "the return of Run after its context ended")
	})
	return r
}

// wait waits for Run's return and reports whether it came within bound.
func (r *launchChoiceTRun) wait(t *testing.T, bound time.Duration) bool {
	t.Helper()
	_, ok := stopTAwait(t, (<-chan struct{})(r.done), bound, "the return of Run")
	return ok
}

// launchChoiceTSignal returns a channel that receives once and a function that sends without blocking.
func launchChoiceTSignal() (chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	return ch, func() {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// launchChoiceTVersionFailed checks that err is the named start failure of the configured executable path.
func launchChoiceTVersionFailed(t *testing.T, err error, path string) {
	t.Helper()
	want := launchChoiceTVersionFailure + path + launchChoiceTVersionFailureMid
	if err == nil || !strings.HasPrefix(err.Error(), want) || len(err.Error()) == len(want) {
		t.Errorf("Run's result = %v; want the named start failure %q followed by its cause", err, want)
	}
}

// launchChoiceTFailure is the startup failure record as the supervisor writes it.
type launchChoiceTFailure struct {
	PID        int    `json:"supervisorPid"`
	Generation string `json:"generation"`
	Message    string `json:"message"`
}

// launchChoiceTFailed fails the row unless the held state root records this process's startup failure want for the
// generation of these tests.
func launchChoiceTFailed(t *testing.T, state *launchChoiceTDir, want string) {
	t.Helper()
	data, err := state.read("shim-supervisor-failure.txt")
	var got launchChoiceTFailure
	if err == nil {
		err = json.Unmarshal(data, &got)
	}
	if err != nil {
		t.Errorf("startup-failure record: %v; want %q", err, want)
		return
	}
	if diff := gocmp.Diff(launchChoiceTFailure{PID: os.Getpid(), Generation: launchChoiceTGeneration, Message: want}, got); diff != "" {
		t.Errorf("startup-failure record (-want +got):\n%s", diff)
	}
	state.check(t)
}

// launchChoiceTNoFailure fails the row unless the held state root has no startup-failure record.
func launchChoiceTNoFailure(t *testing.T, state *launchChoiceTDir) {
	t.Helper()
	state.absent(t, "shim-supervisor-failure.txt")
}

// launchChoiceTReadRecord reads the worker's authoritative pid record through the held state root, without any
// reader that repairs a mirror.
func launchChoiceTReadRecord(state *launchChoiceTDir) (procinfo.Record, error) {
	data, err := state.read("shim.pid.json")
	if err != nil {
		return procinfo.Record{}, err
	}
	var rec procinfo.Record
	err = json.Unmarshal(data, &rec)
	return rec, err
}

// launchChoiceTRecords holds the worker's pid record at its first publication, taken when the second begins, and at
// its second, once it is published.
type launchChoiceTRecords struct {
	mu            sync.Mutex
	first, second *procinfo.Record
	errs          []error
}

func (p *launchChoiceTRecords) read(state *launchChoiceTDir, into **procinfo.Record) {
	rec, err := launchChoiceTReadRecord(state)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.errs = append(p.errs, err)
		return
	}
	*into = &rec
}

// hooks returns the Recording and Published hooks that take the two readings; published is signalled after the
// second.
func (p *launchChoiceTRecords) hooks(state *launchChoiceTDir, published func()) (func(pid, port int), func(pid int)) {
	return func(_, port int) {
			if port != 0 {
				p.read(state, &p.first)
			}
		}, func(int) {
			p.read(state, &p.second)
			published()
		}
}

// launchChoiceTRecordShape is what a row compares of a worker's pid record.
type launchChoiceTRecordShape struct {
	Command    string
	Image      procinfo.Image
	Version    string
	Eligible   bool
	Generation string
}

// check compares both readings with the launch whose image is want and whose version is version: the first is the
// port-zero publication and the second the eligible one, of the same nonempty generation.
func (p *launchChoiceTRecords) check(t *testing.T, want procinfo.Image, version string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, err := range p.errs {
		t.Errorf("read the worker's pid record: %v", err)
	}
	if p.first == nil || p.second == nil {
		t.Fatalf("the worker's pid record was read at the first publication: %v, at the eligible one: %v; want both", p.first != nil, p.second != nil)
	}
	if p.first.Generation == "" {
		t.Errorf("the first publication carries no generation")
	}
	for i, r := range []*procinfo.Record{p.first, p.second} {
		w := launchChoiceTRecordShape{Command: want.Path + " serve-worker", Image: want, Version: version, Eligible: i == 1, Generation: p.first.Generation}
		got := launchChoiceTRecordShape{Command: r.Command, Image: r.Image, Version: r.Version, Eligible: r.Port != 0, Generation: r.Generation}
		if diff := gocmp.Diff(w, got); diff != "" {
			t.Errorf("the worker's pid record at publication %d (-want +got):\n%s", i+1, diff)
		}
	}
}

// launchChoiceTInRow reports whether this process is a row process for any row of test.
func launchChoiceTInRow(test string) bool {
	v, ok := os.LookupEnv(launchChoiceTRowKey)
	return ok && strings.HasPrefix(v, test+"/")
}

// launchChoiceTDone is the line a row process logs once its row ran without a failure.
const launchChoiceTDone = "launch-choice row completed: "

// launchChoiceTRunRow runs, in a row process, the row of test its selector names, looked up through find, and fails
// when no row has that name.
func launchChoiceTRunRow(t *testing.T, test string, find func(row string) func(*testing.T)) {
	t.Helper()
	row := strings.TrimPrefix(os.Getenv(launchChoiceTRowKey), test+"/")
	// The row's own bound is armed before anything else the row does and ends the row process even when its parent
	// is gone. It is stopped by the first cleanup registered, which runs after every other cleanup of the row, and it
	// exits without writing anything that could block: the parent decodes its exit status.
	watchdog := time.AfterFunc(launchChoiceTRowBound, func() { os.Exit(launchChoiceTRowExceeded) })
	t.Cleanup(func() { watchdog.Stop() })
	run := find(row)
	if run == nil {
		t.Fatalf("fixture error: the row process selects %q, which is no row of %s", row, test)
	}
	run(t)
	if !t.Failed() {
		t.Log(launchChoiceTDone + row)
	}
}

// launchChoiceTInRowProcess runs row of test in a new process of this test binary, whose only children are the
// processes its row starts, and fails the row unless that process passed.
func launchChoiceTInRowProcess(t *testing.T, test, row string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), launchChoiceTRowLimit)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+test+"$", "-test.v", "-test.count=1")
	// The environment is allowlisted: the account's home and path for the venue guard, the temporary directory, the
	// coverage directory, the native fixture's locator and the row selector.
	cmd.Env = []string{launchChoiceTRowKey + "=" + test + "/" + row}
	for _, key := range []string{"HOME", "PATH", "TMPDIR", "USER", "LOGNAME", "GOCOVERDIR", gatewaytest.NativeImageKey} {
		if v, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+v)
		}
	}
	cmd.WaitDelay = 5 * time.Second
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err = cmd.Run()
	t.Logf("row process output:\n%s", out.String())
	var exit *exec.ExitError
	switch {
	case ctx.Err() != nil:
		t.Fatalf("fixture error: the row process did not end within %v", launchChoiceTRowLimit)
	case errors.As(err, &exit) && exit.ExitCode() == launchChoiceTRowExceeded:
		t.Fatalf("fixture error: the row process exceeded its own bound %v", launchChoiceTRowBound)
	case errors.As(err, &exit) && exit.ExitCode() == launchChoiceTGuardRefused:
		t.Fatalf("infrastructure: the venue guard refused the row process")
	case err != nil:
		t.Errorf("the row process failed: %v", err)
	case !bytes.Contains(out.Bytes(), []byte("--- PASS: "+test)) || !bytes.Contains(out.Bytes(), []byte(launchChoiceTDone+row+"\n")):
		t.Errorf("the row process exited successfully without completing the row %q of %s", row, test)
	}
}

// launchChoiceTTrial stages the native fixture's role in h's stage directory and returns the trial and the verified
// path of its staged image. A missing image is an infrastructure failure of the tier, never a skip.
func launchChoiceTTrial(t *testing.T, h launchChoiceTHome, role gatewaytest.NativeRole) (*gatewaytest.NativeTrial, string) {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	trial, err := gatewaytest.PrepareNativeFixture(gatewaytest.NewEnv(h.home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}), h.stage, role, false)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeFixture(%q): %v", rune(role), err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("fixture error: close the native fixture trial: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath: %v", err)
	}
	return trial, path
}

// launchChoiceTAdmit accepts the role's connection, admits it and reads its announcement; it returns nil without
// failing when ctx ends before a connection, so that the caller can say why.
//
// Production started this process, not the test, so the test owns no process ID to bind the peer to. The bound ID is
// the one the fixture's own connection carries in the kernel's peer credentials, not one read from a file or a table;
// the usual check that the peer is the process its consumer launched therefore does not apply. The admission proves
// that the peer runs this trial's staged image and holds its one-use capability; it does not prove which launch of
// production started it. The test never signals, waits for or reaps the process.
func launchChoiceTAdmit(ctx context.Context, t *testing.T, trial *gatewaytest.NativeTrial, role gatewaytest.NativeRole) *gatewaytest.NativePeer {
	t.Helper()
	peer, err := trial.Accept(ctx, role)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		t.Fatalf("fixture error: no command of role %q connected: %v", rune(role), err)
	}
	if err := peer.Admit(peer.PID()); err != nil {
		_ = peer.Close()
		t.Fatalf("fixture error: Admit: %v", err)
	}
	if role == gatewaytest.NativeStandIn {
		return peer
	}
	if err := peer.ReadAnnounce(ctx); err != nil {
		_ = peer.Close()
		t.Fatalf("fixture error: ReadAnnounce: %v", err)
	}
	return peer
}

// launchChoiceTAdmitWorker accepts and admits a worker that is the native stand-in, started by the supervisor under
// test; as for a version command, the bound process ID is the one its own connection carries, and the test never
// signals, waits for or reaps it.
func launchChoiceTAdmitWorker(ctx context.Context, t *testing.T, trial *gatewaytest.NativeTrial) *gatewaytest.NativePeer {
	t.Helper()
	peer := launchChoiceTAdmit(ctx, t, trial, gatewaytest.NativeStandIn)
	if peer == nil {
		t.Fatalf("fixture error: the worker did not connect: %v", ctx.Err())
	}
	t.Cleanup(func() { _ = peer.Close() })
	return peer
}

// launchChoiceTUnprepared is the failure of a worker launch that began before the configured executable's version
// command printed its answer: positive evidence that the supervisor does not prepare its launch first.
const launchChoiceTUnprepared = "a worker launch began before the configured executable's version command printed its version; want the supervisor to prepare its launch first"

// launchChoiceTPrep observes a supervisor's preparation of its configured launch, whose version command is a native
// fixture role, and latches every worker launch of the supervisor's whole life through the Launching hook. The
// preparation counts only when its command printed (the row received PRINTED) before the first launch began; a
// correct supervisor cannot launch before it read the answer the row releases. A first launch without it fails the
// row at once and is held until the stop inhibited further starts, so that no worker starts on that path.
type launchChoiceTPrep struct {
	mu         sync.Mutex
	printed    bool
	launches   int
	unprepared bool
	first      chan struct{}
	ctx        context.Context
	cancel     context.CancelFunc
	gate       chan struct{}
	open       func()
}

// launchChoiceTNewPrep returns the observer of one supervisor; it must be made before the supervisor starts.
func launchChoiceTNewPrep(t *testing.T) *launchChoiceTPrep {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), launchChoiceTVersionBound+launchChoiceTWait)
	t.Cleanup(cancel)
	p := &launchChoiceTPrep{first: make(chan struct{}), ctx: ctx, cancel: cancel, gate: make(chan struct{})}
	var once sync.Once
	p.open = func() { once.Do(func() { close(p.gate) }) }
	// Registered before the supervisor's join, so that it runs after it.
	t.Cleanup(p.open)
	return p
}

// hooks returns hooks with the observer's Launching run before the row's own, and the stop's inhibition releasing
// a held unprepared launch.
func (p *launchChoiceTPrep) hooks(hooks serveshim.Hooks) serveshim.Hooks {
	launching, inhibited := hooks.Launching, hooks.StopInhibited
	hooks.Launching = func() {
		p.launching()
		if launching != nil {
			launching()
		}
	}
	hooks.StopInhibited = func() {
		p.open()
		if inhibited != nil {
			inhibited()
		}
	}
	return hooks
}

func (p *launchChoiceTPrep) launching() {
	p.mu.Lock()
	p.launches++
	n, printed := p.launches, p.printed
	if n == 1 && !printed {
		p.unprepared = true
	}
	p.mu.Unlock()
	if n != 1 {
		return
	}
	close(p.first)
	if !printed {
		p.cancel()
		<-p.gate
	}
}

// count returns the number of worker launches that began.
func (p *launchChoiceTPrep) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.launches
}

// failUnprepared fails the row at once if the first launch began before the preparation printed.
func (p *launchChoiceTPrep) failUnprepared(t *testing.T) {
	t.Helper()
	p.mu.Lock()
	unprepared := p.unprepared
	p.mu.Unlock()
	if unprepared {
		t.Fatal(launchChoiceTUnprepared)
	}
}

// admit admits the configured executable's version command of role; a first launch that begins before it ends the
// wait and fails the row at once.
func (p *launchChoiceTPrep) admit(t *testing.T, trial *gatewaytest.NativeTrial, role gatewaytest.NativeRole) *gatewaytest.NativePeer {
	t.Helper()
	peer := launchChoiceTAdmit(p.ctx, t, trial, role)
	p.failUnprepared(t)
	if peer == nil {
		t.Fatalf("fixture error: the configured executable's version command did not connect: %v", p.ctx.Err())
	}
	t.Cleanup(func() { _ = peer.Close() })
	return peer
}

// release releases the admitted version role's answer and records that it printed; Acknowledge is the caller's.
func (p *launchChoiceTPrep) release(t *testing.T, peer *gatewaytest.NativePeer) {
	t.Helper()
	err := peer.RequestVersion(p.ctx)
	p.failUnprepared(t)
	if err != nil {
		t.Fatalf("fixture error: RequestVersion: %v", err)
	}
	p.mu.Lock()
	p.printed = true
	p.mu.Unlock()
}

// answer releases and acknowledges the admitted version role's answer.
func (p *launchChoiceTPrep) answer(t *testing.T, peer *gatewaytest.NativePeer) {
	t.Helper()
	p.release(t, peer)
	if err := peer.Acknowledge(p.ctx); err != nil {
		t.Fatalf("fixture error: Acknowledge: %v", err)
	}
}

// launchChoiceTUnrun witnesses that a staged role's command never connects during a call: its connection is awaited
// from before the call until check, which the row runs once the call returned; a connection after that is not
// covered. The watch is evidence only when it was
// still pending, healthy, when the row ended it; a watch that ended by itself (its accept bound, or any other error)
// did not cover the call and is a fixture error. It witnesses a first invocation only: a second execution of a role
// whose capability was consumed is never admitted.
type launchChoiceTUnrun struct {
	trial   *gatewaytest.NativeTrial
	role    gatewaytest.NativeRole
	cancel  context.CancelFunc
	got     chan launchChoiceTWatchEnd
	checked bool
}

// launchChoiceTWatchEnd is the end of one watch.
type launchChoiceTWatchEnd struct {
	peer *gatewaytest.NativePeer
	err  error
}

// launchChoiceTWatchUnrun starts awaiting role's connection on trial; the watch is ended and joined at cleanup at the
// latest, before the trial is closed.
func launchChoiceTWatchUnrun(t *testing.T, trial *gatewaytest.NativeTrial, role gatewaytest.NativeRole) *launchChoiceTUnrun {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	w := &launchChoiceTUnrun{trial: trial, role: role, cancel: cancel, got: make(chan launchChoiceTWatchEnd, 1)}
	go func() {
		peer, err := trial.Accept(ctx, role)
		w.got <- launchChoiceTWatchEnd{peer, err}
	}()
	t.Cleanup(func() {
		if !w.checked {
			cancel()
			if r, ok := stopTAwait(t, (<-chan launchChoiceTWatchEnd)(w.got), launchChoiceTWait, "the end of a watch at cleanup"); ok && r.peer != nil {
				_ = r.peer.Close()
			}
		}
	})
	return w
}

// check ends the watch after the watched call returned and fails the row if the role's command connected. A watch
// that had already ended by itself did not cover the call: unless a connection is witnessed, that is a fixture error.
//
// An accept consumes the capability when it acquires a connection, before authentication, so an accept that ended
// with a deadline may have acquired a connection whose authentication timed out; its error does not tell. The verdict
// therefore rests on a final accept with an ended context: on a consumed capability it returns
// ErrNativeCapabilityConsumed before any listener I/O, which witnesses that an earlier accept acquired a connection;
// any other result witnesses that none did. A connection that the final accept itself acquires came after the
// confirming accept ended and is not covered.
func (w *launchChoiceTUnrun) check(t *testing.T, what string) {
	t.Helper()
	w.checked = true
	var r launchChoiceTWatchEnd
	early := false
	select {
	case r = <-w.got:
		early = true
	default:
	}
	w.cancel()
	if !early {
		var ok bool
		if r, ok = stopTAwait(t, (<-chan launchChoiceTWatchEnd)(w.got), launchChoiceTWait, "the end of the watch of "+what); !ok {
			t.FailNow()
		}
	}
	if r.peer != nil {
		_ = r.peer.Close()
		t.Errorf("%s ran: its staged command connected and authenticated", what)
		return
	}
	// The confirming accept takes a connection queued before the watch ended; its bound lets that connection
	// authenticate.
	var confirm error
	if !early {
		ctx, cancel := context.WithTimeout(t.Context(), launchChoiceTQueued)
		peer, err := w.trial.Accept(ctx, w.role)
		cancel()
		if peer != nil {
			_ = peer.Close()
			t.Errorf("%s ran: its staged command connected", what)
			return
		}
		confirm = err
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	peer, err := w.trial.Accept(ended, w.role)
	switch {
	case peer != nil:
		_ = peer.Close()
		t.Errorf("%s ran: its staged command connected", what)
	case errors.Is(err, gatewaytest.ErrNativeCapabilityConsumed):
		t.Errorf("%s ran: its staged command connected (watch: %v; confirming accept: %v)", what, r.err, confirm)
	case early:
		t.Fatalf("fixture error: the watch of %s ended before the call it covers did: %v", what, r.err)
	case !errors.Is(r.err, os.ErrDeadlineExceeded) || !errors.Is(confirm, os.ErrDeadlineExceeded):
		t.Fatalf("fixture error: the watch of %s failed instead of ending at its deadline (watch: %v; confirming accept: %v)", what, r.err, confirm)
	}
}

// launchChoiceTChildren is what the non-consuming child check observes in a row process.
type launchChoiceTChildren string

const (
	launchChoiceTNoChild       launchChoiceTChildren = "no child"
	launchChoiceTLiveChild     launchChoiceTChildren = "a live child"
	launchChoiceTUnreapedChild launchChoiceTChildren = "an unreaped child"
)

// launchChoiceTCheckChildren fails the row unless the row process's children are want. It may run only in a row
// process, whose only children are the processes its own row starts.
func launchChoiceTCheckChildren(t *testing.T, want launchChoiceTChildren, when string) {
	t.Helper()
	got, err := launchChoiceTChildState()
	if err != nil {
		t.Fatalf("fixture error: observe the children %s: %v", when, err)
	}
	if got != want {
		t.Errorf("the row process has %s %s; want %s", got, when, want)
	}
}

// launchChoiceTDeadline is what the child census establishes about a deadline. Each sample is bracketed by a moment
// taken before it and one taken after it: met when a sample that saw no child ended before the deadline, missed only
// when a sample that saw a live or unreaped child began at or after it, and otherwise undecided, as a sample that
// spans the deadline decides nothing.
type launchChoiceTDeadline string

const (
	launchChoiceTMet       launchChoiceTDeadline = "met"
	launchChoiceTMissed    launchChoiceTDeadline = "missed"
	launchChoiceTUndecided launchChoiceTDeadline = "undecided"
)

// launchChoiceTAwaitNoChild polls the child census until the row process has no child and judges deadline.
func launchChoiceTAwaitNoChild(t *testing.T, what string, deadline time.Time) launchChoiceTDeadline {
	t.Helper()
	var seenFrom, goneBy time.Time
	var stateErr error
	ok := stopTPoll(t, launchChoiceTWait, what, func() bool {
		before := time.Now()
		got, err := launchChoiceTChildState()
		after := time.Now()
		switch {
		case err != nil:
			stateErr = err
			return true
		case got == launchChoiceTNoChild:
			goneBy = after
			return true
		}
		seenFrom = before
		return false
	})
	if stateErr != nil {
		t.Fatalf("fixture error: observe the children: %v", stateErr)
	}
	switch {
	case !seenFrom.IsZero() && !seenFrom.Before(deadline):
		return launchChoiceTMissed
	case ok && goneBy.Before(deadline):
		return launchChoiceTMet
	}
	return launchChoiceTUndecided
}

// launchChoiceTIsCandidate reports whether err is a refusal of a restart candidate.
func launchChoiceTIsCandidate(err error) bool {
	return errors.Is(err, workerproc.ErrCandidate)
}
