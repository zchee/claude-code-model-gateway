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
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
)

// fcpTLaunchReason is what the error with which a failed worker start stops the supervisor says.
const fcpTLaunchReason = "could not start the shim worker"

// fcpTStartupGeneration is the startup generation the launch of these rows supplies.
const fcpTStartupGeneration = "3f2b8c1e-6d4a-4f7b-9a2e-5c1d8e7f6a90"

// fcpTRunBound is hang protection for a supervisor whose worker cannot be started, and for the cleanup's wait for it;
// it is no evidence about the product. A supervisor that ignored the failed start would still stop at its report
// deadline, well within it.
const fcpTRunBound = 30 * time.Second

// fcpTJournalLimit and fcpTFailureLimit bound the reads of the lifecycle journal and of the startup-failure file.
const (
	fcpTJournalLimit = 1 << 20
	fcpTFailureLimit = 64 << 10
)

// fcpTStopped is what a supervisor whose worker could not be started left behind once Run returned. stateDir and
// logsDir are descriptors of the state directory and of its logs directory, opened before Run started; every
// observation of what Run wrote opens names relative to them.
type fcpTStopped struct {
	stateDir int
	logsDir  int
	err      error
	stderr   string
}

// fcpTUnstartableWorker creates, in a directory of the test's own outside every directory the supervisor writes, a
// regular file that is no program and has no execute permission, so that starting it fails at once, also for root,
// and nothing ever runs. It checks the type and the mode on the open file before returning its path.
func fcpTUnstartableWorker(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "unstartable-worker")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("test infrastructure: create the unstartable worker: %v", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := io.WriteString(f, "this file is not a program\n"); err != nil {
		t.Fatalf("test infrastructure: write the unstartable worker: %v", err)
	}
	// The creation mode is narrowed by the umask only; this sets exactly the mode the test needs.
	if err := f.Chmod(0o600); err != nil {
		t.Fatalf("test infrastructure: set the unstartable worker's mode: %v", err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("test infrastructure: inspect the unstartable worker: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 != 0 {
		t.Fatalf("test infrastructure: the unstartable worker is %v; want a regular file without execute permission", info.Mode())
	}
	return path
}

// fcpTOpenDir creates the directory path, which must not exist yet, and returns a descriptor of it, after checking
// that the name still identifies the opened directory. The descriptor is closed when the test ends.
func fcpTOpenDir(t *testing.T, path string) int {
	t.Helper()
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("test infrastructure: create %s: %v", path, err)
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("test infrastructure: open %s: %v", path, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	var opened, named unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		t.Fatalf("test infrastructure: inspect the opened %s: %v", path, err)
	}
	if err := unix.Lstat(path, &named); err != nil {
		t.Fatalf("test infrastructure: inspect %s: %v", path, err)
	}
	if opened.Mode&unix.S_IFMT != unix.S_IFDIR || opened.Dev != named.Dev || opened.Ino != named.Ino {
		t.Fatalf("test infrastructure: %s is not the directory the test created", path)
	}
	return fd
}

// fcpTReadAt reads the regular file name in the directory dirFD, bounded by limit. It reports absent only when the
// name does not exist. It refuses a symbolic link, a file with more than one link and any other kind of file without
// reading it, and checks after the open that the name still identifies the opened file. Any other failure fails the test: it decides nothing.
func fcpTReadAt(t *testing.T, dirFD int, name string, limit int) (data []byte, absent bool) {
	t.Helper()
	fd, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	switch {
	case errors.Is(err, unix.ENOENT):
		return nil, true
	case errors.Is(err, unix.ELOOP):
		t.Fatalf("%s is a symbolic link; want a regular file the supervisor wrote", name)
	case err != nil:
		t.Fatalf("open %s: %v; an observation that fails decides nothing", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { _ = f.Close() }()
	var opened, named unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		t.Fatalf("inspect the opened %s: %v", name, err)
	}
	if opened.Mode&unix.S_IFMT != unix.S_IFREG {
		t.Fatalf("%s has file type %#o; want a regular file", name, opened.Mode&unix.S_IFMT)
	}
	if opened.Nlink != 1 {
		t.Fatalf("%s has %d links; want the supervisor's own file, linked once", name, opened.Nlink)
	}
	if err := unix.Fstatat(dirFD, name, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("inspect %s after opening it: %v", name, err)
	}
	if opened.Dev != named.Dev || opened.Ino != named.Ino {
		t.Fatalf("%s was replaced while it was being opened, after Run had returned", name)
	}
	data, err = io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if len(data) > limit {
		t.Fatalf("%s is longer than %d bytes", name, limit)
	}
	return data, false
}

// fcpTRunUnstartable runs serveshim.Run in this process, in a home and state directory of the test's own, with the
// startup generation fcpTStartupGeneration and a worker executable that cannot be started, and returns what it left
// once Run returned by itself.
func fcpTRunUnstartable(t *testing.T) fcpTStopped {
	t.Helper()
	worker := fcpTUnstartableWorker(t)
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(home, "state")
	stateDir := fcpTOpenDir(t, state)
	logsDir := fcpTOpenDir(t, filepath.Join(state, "logs"))
	fixture := gatewaytest.NewEnv(home, nil, nil, map[string]string{"MODEL_GATEWAY_STATE_DIR": state, "MODEL_GATEWAY_STARTUP_GENERATION": fcpTStartupGeneration})
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	stdout, stderr := new(ownedBuffer), new(ownedBuffer)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		defer func() {
			if p := recover(); p != nil {
				result = fmt.Errorf("Run panicked: %v", p)
			}
		}()
		result = serveshim.Run(ctx, serveshim.Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: worker,
			Version: fixtureVersion, Stdout: stdout, Stderr: stderr,
		})
	}()
	// awaitRun waits for Run within fcpTRunBound and reports whether it returned.
	awaitRun := func() bool {
		timer := time.NewTimer(fcpTRunBound)
		defer timer.Stop()
		select {
		case <-done:
			return true
		case <-timer.C:
			select {
			case <-done:
				return true
			default:
				return false
			}
		}
	}
	// Run is joined on every way out, within a bound of its own, so that none of its goroutines outlives the test.
	t.Cleanup(func() {
		cancel()
		if !awaitRun() {
			t.Errorf("Run did not return within %v of its cancellation; stderr: %s", fcpTRunBound, stderr)
		}
	})
	if !awaitRun() {
		t.Fatalf("Run did not return within %v although its worker could not be started; stdout: %q; stderr: %s", fcpTRunBound, stdout, stderr)
	}
	return fcpTStopped{stateDir: stateDir, logsDir: logsDir, err: result, stderr: stderr.String()}
}

// fcpTJournal is the part of one lifecycle journal record the rows read.
type fcpTJournal struct {
	Event    string `json:"event"`
	PID      int    `json:"pid"`
	ExitCode *int   `json:"exitCode"`
}

// fcpTRecords returns the parseable records of the supervisor's lifecycle journal in their order, as the journal's
// readers take them: a line that is not a JSON object of that shape is left out.
func fcpTRecords(t *testing.T, got fcpTStopped) []fcpTJournal {
	t.Helper()
	data, absent := fcpTReadAt(t, got.logsDir, "lifecycle.jsonl", fcpTJournalLimit)
	if absent {
		return nil
	}
	var records []fcpTJournal
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		var rec fcpTJournal
		if json.Unmarshal(bytes.TrimSuffix(line, []byte("\r")), &rec) == nil {
			records = append(records, rec)
		}
	}
	return records
}

// fcpTExit is one supervisor-exit record as the rows compare it.
type fcpTExit struct {
	Self     bool
	ExitCode *int
}

// fcpTFailure is the startup-failure record as the rows compare it.
type fcpTFailure struct {
	SupervisorPID *int    `json:"supervisorPid"`
	Generation    *string `json:"generation"`
	Message       *string `json:"message"`
}

// fcpTFailingListener returns, from its first Accept calls, the temporary accept errors it was given, in order, in
// the shape the system's accept reports them, and then accepts as the listener it wraps does.
type fcpTFailingListener struct {
	net.Listener
	mu   sync.Mutex
	left []unix.Errno
}

func (l *fcpTFailingListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if len(l.left) > 0 {
		errno := l.left[0]
		l.left = l.left[1:]
		l.mu.Unlock()
		return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: l.Addr(), Err: os.NewSyscallError("accept", errno)}
	}
	l.mu.Unlock()
	return l.Listener.Accept()
}

// fcpTServeBound is hang protection for a request to, and the end of, a serving loop on a loopback listener; it is no
// evidence about the product.
const fcpTServeBound = 20 * time.Second

// fcpTServeAfterAcceptErrors serves a handler that answers 200 through supervisor.Serve on a loopback listener of the
// test's own whose first accepts fail with the temporary errors given, sends one request to that listener, and returns
// the status it got. It fails the test when the serving loop returned before the request was answered, or did not
// return nil once cancelled.
func fcpTServeAfterAcceptErrors(t *testing.T, failures []unix.Errno) int {
	t.Helper()
	env := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
	ln, err := env.Listen(t.Context(), "tcp4", "127.0.0.1:0", (&net.ListenConfig{}).Listen)
	if err != nil {
		t.Fatalf("test infrastructure: bind the loopback listener: %v", err)
	}
	listener := &fcpTFailingListener{Listener: ln, left: failures}
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() {
		served <- supervisor.Serve(ctx, listener, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
	}()
	// The serving loop is joined on every way out: it is cancelled, its listener closed, so that a loop which does not
	// heed the cancellation is still released from its accept, and then waited for within a bound.
	joined := false
	t.Cleanup(func() {
		cancel()
		_ = ln.Close()
		if joined {
			return
		}
		timer := time.NewTimer(fcpTServeBound)
		defer timer.Stop()
		select {
		case <-served:
		case <-timer.C:
			select {
			case <-served:
			default:
				t.Errorf("Serve did not return within %v of its cancellation and the close of its listener", fcpTServeBound)
			}
		}
	})

	type answer struct {
		status int
		err    error
	}
	answered := make(chan answer, 1)
	reqCtx, reqCancel := context.WithTimeout(t.Context(), fcpTServeBound)
	var sent sync.WaitGroup
	// On every way out the request is cancelled first and then joined, so the join never waits out its deadline.
	defer func() {
		reqCancel()
		sent.Wait()
	}()
	sent.Go(func() {
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://"+ln.Addr().String()+"/", nil)
		if err != nil {
			answered <- answer{err: err}
			return
		}
		transport := &http.Transport{DisableKeepAlives: true}
		defer transport.CloseIdleConnections()
		resp, err := transport.RoundTrip(req)
		if err != nil {
			answered <- answer{err: err}
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		answered <- answer{status: resp.StatusCode}
	})

	var got answer
	select {
	case got = <-answered:
	case err := <-served:
		joined = true
		t.Fatalf("Serve returned %v after the temporary accept errors %v, before it answered a request; want it to retry and keep serving", err, failures)
	}
	if got.err != nil {
		t.Fatalf("the request after the temporary accept errors %v failed: %v; want it answered by a loop that kept serving", failures, got.err)
	}
	select {
	case err := <-served:
		joined = true
		t.Fatalf("Serve returned %v right after it answered; want it still serving until cancelled", err)
	default:
	}
	cancel()
	_ = ln.Close()
	timer := time.NewTimer(fcpTServeBound)
	defer timer.Stop()
	var endErr error
	select {
	case endErr = <-served:
	case <-timer.C:
		select {
		case endErr = <-served:
		default:
			t.Fatalf("Serve did not return within %v of its cancellation", fcpTServeBound)
		}
	}
	joined = true
	if endErr != nil {
		t.Errorf("Serve returned %v once cancelled; want nil: the temporary accept errors were no failure of the listener", endErr)
	}
	return got.status
}

// TestWorkerStartFailureStop checks that a worker that cannot be started stops the supervisor in order: Run returns
// an error that says it "could not start the shim worker", the journal's supervisor-exit record carries exit status 1,
// no supervisor-uncaught-failure record is written, and the startup-failure file holds this process's pid, the
// startup generation the launch supplied and the text of the error Run returned. Each row starts its own supervisor,
// whose worker is a file that cannot be started, and decides one of these. The exit status of the serve-shim command
// itself is not observed here: Run returning an error is what its caller turns into status 1.
//
// The temporary accept error rows drive supervisor.Serve, the public listener's serving loop, directly: Run's
// listener offers no way to make its accept fail with a temporary error, so they decide the loop's retry and not that
// Run serves its listener through it.
func TestWorkerStartFailureStop(t *testing.T) {
	t.Parallel()
	launches := map[string]struct {
		check func(t *testing.T, got fcpTStopped)
	}{
		// Catches a supervisor that treats a failed start as no failure and waits for the worker's report, or stops
		// with another reason.
		"error: Run returns the failed start as its error": {check: func(t *testing.T, got fcpTStopped) {
			if got.err == nil || !strings.Contains(got.err.Error(), fcpTLaunchReason) {
				t.Errorf("Run returned %v; want an error that says it %q; stderr: %s", got.err, fcpTLaunchReason, got.stderr)
			}
		}},
		// Catches a supervisor that journals the stop a failed start forces as an orderly exit with status 0, or
		// journals no exit at all.
		"error: the supervisor-exit record carries exit status 1": {check: func(t *testing.T, got fcpTStopped) {
			var exits []fcpTExit
			for _, rec := range fcpTRecords(t, got) {
				if rec.Event == "supervisor-exit" {
					exits = append(exits, fcpTExit{Self: rec.PID == os.Getpid(), ExitCode: rec.ExitCode})
				}
			}
			if diff := gocmp.Diff([]fcpTExit{{Self: true, ExitCode: new(1)}}, exits); diff != "" {
				t.Errorf("supervisor-exit records after a failed worker start (-want +got):\n%s", diff)
			}
		}},
		// Catches a supervisor that records the failed start as an uncaught failure, as the source does when it cannot
		// fork its worker. The journal must hold the supervisor's start, so that an unwritten journal does not pass.
		"error: no supervisor-uncaught-failure record is written": {check: func(t *testing.T, got fcpTStopped) {
			type journal struct {
				Started  bool
				Uncaught int
			}
			var seen journal
			for _, rec := range fcpTRecords(t, got) {
				switch rec.Event {
				case "supervisor-started":
					seen.Started = seen.Started || rec.PID == os.Getpid()
				case "supervisor-uncaught-failure":
					seen.Uncaught++
				}
			}
			if diff := gocmp.Diff(journal{Started: true, Uncaught: 0}, seen); diff != "" {
				t.Errorf("lifecycle journal after a failed worker start (-want +got):\n%s", diff)
			}
		}},
		// Catches a supervisor that writes no startup-failure file for a fatal stop after its readiness line, writes
		// another text than the reason it stops with, or records no generation or another one than its startup
		// generation.
		"error: the startup-failure file holds the reason Run returned with the startup generation": {check: func(t *testing.T, got fcpTStopped) {
			if got.err == nil {
				t.Fatalf("Run returned nil; the record cannot hold the reason it stopped with; stderr: %s", got.stderr)
			}
			data, absent := fcpTReadAt(t, got.stateDir, "shim-supervisor-failure.txt", fcpTFailureLimit)
			if absent {
				t.Fatalf("no startup-failure file after the worker could not be started; Run returned %v", got.err)
			}
			var record fcpTFailure
			if err := json.Unmarshal(data, &record); err != nil {
				t.Fatalf("the startup-failure file %q is not a failure record: %v", data, err)
			}
			want := fcpTFailure{SupervisorPID: new(os.Getpid()), Generation: new(fcpTStartupGeneration), Message: new(got.err.Error())}
			if diff := gocmp.Diff(want, record); diff != "" {
				t.Errorf("startup-failure record after a failed worker start (-want +got):\n%s", diff)
			}
			if record.Message != nil && !strings.Contains(*record.Message, fcpTLaunchReason) {
				t.Errorf("the startup-failure record holds %q; want the failed start's reason, which says it %q", *record.Message, fcpTLaunchReason)
			}
		}},
	}
	for name, tc := range launches {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tc.check(t, fcpTRunUnstartable(t))
		})
	}

	accepts := map[string]struct {
		failures []unix.Errno
		want     int
	}{
		// Catches a serving loop that ends on the first accept error, temporary or not.
		"success: one temporary accept error is retried and serving continues": {failures: []unix.Errno{unix.EMFILE}, want: http.StatusOK},
		// Catches a serving loop that gives up after a fixed number of retries, once its pause has grown, or on a
		// temporary error other than the descriptor limit of the process.
		"success: consecutive temporary accept errors are retried and serving continues": {failures: []unix.Errno{unix.ENFILE, unix.EMFILE, unix.ENFILE}, want: http.StatusOK},
	}
	for name, tc := range accepts {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if diff := gocmp.Diff(tc.want, fcpTServeAfterAcceptErrors(t, tc.failures)); diff != "" {
				t.Errorf("request after the temporary accept errors %v (-want +got):\n%s", tc.failures, diff)
			}
		})
	}
}
