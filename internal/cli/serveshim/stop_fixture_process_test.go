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
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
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

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// stopTAwait waits for a value from ch and reports whether one came. The bound is hang protection only: when it
// passes, a value that is ready by then is still taken, so that a pause of the test itself never fails a row.
func stopTAwait[T any](t *testing.T, ch <-chan T, bound time.Duration, what string) (T, bool) {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v, true
	case <-timer.C:
		select {
		case v := <-ch:
			return v, true
		default:
		}
	}
	t.Errorf("test infrastructure: %s did not happen within %v", what, bound)
	var zero T
	return zero, false
}

// stopTPoll evaluates cond until it holds and reports whether it did. The bound is hang protection only: cond is
// evaluated once more after it passes, so that a pause of the test itself never fails a row.
func stopTPoll(t *testing.T, bound time.Duration, what string, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(bound)
	for !cond() {
		if time.Now().After(deadline) {
			if cond() {
				return true
			}
			t.Errorf("test infrastructure: %s did not happen within %v", what, bound)
			return false
		}
		time.Sleep(2 * time.Millisecond)
	}
	return true
}

// stopTClosed reports whether ch is closed, without waiting.
func stopTClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// stopTControlSocket returns a listening Unix socket for worker children to greet the test on, and the name they dial.
// On Linux it is an abstract socket, which has no path; elsewhere it lives in a short private directory, as a path
// under the test's temporary directory can exceed the socket path limit. The listener and the directory are released
// in cleanup from the moment they exist.
func stopTControlSocket(t *testing.T) (net.Listener, string) {
	t.Helper()
	var name string
	if runtime.GOOS == "linux" {
		name = "@mg-stop-" + rand.Text()
	} else {
		dir, err := os.MkdirTemp("", "mg-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
		})
		name = filepath.Join(dir, "c.sock")
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln, name
}

// stopTChildKind names the worker a supervisor under test starts: the counting child of the eligibility tests, the
// ordering child of the failure-order tests, the owned fixture worker, or none the test talks to.
type stopTChildKind int

const (
	stopTNoChild stopTChildKind = iota
	stopTCounting
	stopTOrdered
	stopTOwnedWorker
)

// stopTChildren accepts the greetings of worker children on a control socket and hands each child to the test. It
// owns the socket's connections and its accept loop; both end in cleanup, registered when it starts.
type stopTChildren struct {
	counting chan *ownedChild
	ordered  chan *fixtureChild
}

func stopTAcceptChildren(t *testing.T, ln net.Listener, kind stopTChildKind) *stopTChildren {
	t.Helper()
	c := &stopTChildren{counting: make(chan *ownedChild, 8), ordered: make(chan *fixtureChild, 8)}
	stopping := make(chan struct{})
	var connsMu sync.Mutex
	var conns []net.Conn
	var accepted sync.WaitGroup
	accepted.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			connsMu.Lock()
			conns = append(conns, conn)
			connsMu.Unlock()
			// Hang protection for a child that stops talking; the rows wait for events, not for this deadline.
			_ = conn.SetDeadline(time.Now().Add(60 * time.Second))
			lines := bufio.NewScanner(conn)
			if !lines.Scan() {
				continue
			}
			v, ok := strings.CutPrefix(lines.Text(), "hello ")
			pid, err := strconv.Atoi(v)
			if !ok || err != nil {
				continue
			}
			if kind == stopTOrdered {
				select {
				case c.ordered <- &fixtureChild{pid: pid, conn: conn, lines: lines}:
				case <-stopping:
					return
				}
				continue
			}
			child := &ownedChild{pid: pid, conn: conn, lines: lines}
			if lines.Scan() {
				line := lines.Text()
				if v, ok := strings.CutPrefix(line, "inherited "); ok {
					port, gen, _ := strings.Cut(v, " ")
					child.port, _ = strconv.Atoi(port)
					child.generation = gen
				} else {
					child.refusal = line
				}
			} else {
				child.refusal = "the child ended before it published what it adopted"
				child.unpublished = true
			}
			select {
			case c.counting <- child:
			case <-stopping:
				return
			}
		}
	})
	t.Cleanup(func() {
		close(stopping)
		_ = ln.Close()
		connsMu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		connsMu.Unlock()
		accepted.Wait()
	})
	return c
}

// stopTNextCounting returns the next counting child within the watchdog, or nil once it failed the test; done ends the
// wait early when the supervisor has stopped.
func stopTNextCounting(t *testing.T, ch <-chan *ownedChild, done <-chan struct{}) *ownedChild {
	t.Helper()
	timer := time.NewTimer(stopTBound)
	defer timer.Stop()
	var c *ownedChild
	select {
	case c = <-ch:
	case <-done:
	case <-timer.C:
	}
	if c == nil {
		select {
		case c = <-ch:
		default:
			t.Errorf("test infrastructure: no worker greeted the test within %v", stopTBound)
			return nil
		}
	}
	if c.refusal != "" {
		t.Errorf("worker %d did not receive its listener and drain channel from the supervisor: %s", c.pid, c.refusal)
		return nil
	}
	return c
}

// stopTLauncher writes the script that starts the worker of kind and returns the path the supervisor executes.
func stopTLauncher(t *testing.T, home string, kind stopTChildKind) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var test string
	switch kind {
	case stopTCounting:
		test = "TestEndpointEligibility"
	case stopTOrdered:
		test = "TestReportTimeoutAgainstStop"
	default:
		// The owned fixture worker is the test binary itself, dispatched by TestMain; on macOS a version-first launcher
		// stands in front of it.
		launcher := verFirst2TLauncher(t, home, exe)
		if launcher != exe {
			t.Logf("the supervisor's worker executable is the version-first launcher %s, which execs the test binary %s", launcher, exe)
		}
		return launcher
	}
	if strings.ContainsRune(exe, '\'') {
		t.Fatalf("test infrastructure: test executable path %q cannot be quoted for the launcher script", exe)
	}
	launcher := filepath.Join(home, "worker-launcher")
	if err := os.WriteFile(launcher, []byte("#!/bin/sh\n"+verFirstTScriptGuard+"exec '"+exe+"' -test.run='^"+test+"$'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return launcher
}

// verFirst2TLauncher returns the worker executable to give a supervisor under test whose worker is the test binary exe
// itself. On Linux it is exe: the supervisor there can identify the image of its worker executable directly, and it
// needs no version question for an executable of its own image, so that path stays covered. On macOS the supervisor
// asks its worker executable for its version first, by running it with the single argument version, and the test
// binary would answer only after its venue check, whose probes a kill of that question's process at its deadline
// leaves running without the process that waits for them. There it returns a script it creates in dir: the script
// answers the version question itself, as every launcher script does, and for any other invocation replaces itself
// with exe and the same arguments, so that the worker keeps the process number and the descriptors the supervisor gave
// the script, and its environment but for what the shell adds itself. The script is created new; an existing file of
// that name fails the test.
func verFirst2TLauncher(t testing.TB, dir, exe string) string {
	t.Helper()
	if runtime.GOOS != "darwin" {
		return exe
	}
	path := filepath.Join(dir, "version-first-launcher")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o700)
	if err != nil {
		t.Fatalf("test infrastructure: create the version-first launcher: %v", err)
	}
	// exe is shell data in one single-quoted word: each apostrophe in it closes the quote, is written escaped and
	// reopens it, so that every path is passed to exec byte for byte.
	_, err = io.WriteString(f, "#!/bin/sh\n"+verFirstTScriptGuard+"exec '"+strings.ReplaceAll(exe, "'", `'\''`)+"' \"$@\"\n")
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatalf("test infrastructure: write the version-first launcher %s: %v", path, err)
	}
	return path
}

// stopTNewState makes the home and state directory of a supervisor under test, with the control token it uses, under
// the test's temporary directory.
func stopTNewState(t *testing.T) (home, state, token string) {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state = filepath.Join(home, "state")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	token = hex.EncodeToString(raw[:])
	if err := os.WriteFile(filepath.Join(state, "control-token"), []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return home, state, token
}

// stopTStartOwned runs serveshim.Run in this process, as startOwnedShim does, under hooks, with the counting child as
// its worker. It differs in what it owns: the control socket and its accept loop are released in cleanup from the
// moment they exist, and the report timer's decision is held for the whole row unless the row sets ReportExpiring
// itself, so that a pause of the test never lets the report deadline decide a row. Each prepare function runs on the
// state directory before the supervisor starts.
func stopTStartOwned(t *testing.T, env map[string]string, hooks serveshim.Hooks, prepare ...func(state string)) *ownedShim {
	t.Helper()
	home, state, token := stopTNewState(t)
	for _, p := range prepare {
		p(state)
	}
	ln, controlPath := stopTControlSocket(t)
	children := stopTAcceptChildren(t, ln, stopTCounting)
	launcher := stopTLauncher(t, home, stopTCounting)

	if hooks.ReportExpiring == nil {
		gate := make(chan struct{})
		hooks.ReportExpiring = func() { <-gate }
		// Registered before the join below, so that it runs after it: the gate opens only once Run has returned, when a
		// held callback finds the stop and decides nothing.
		t.Cleanup(func() { close(gate) })
	}

	s := &ownedShim{state: state, token: token, ready: make(chan int, 1), done: make(chan struct{}), stderr: new(ownedBuffer), children: children.counting}
	overrides := map[string]string{"MODEL_GATEWAY_STATE_DIR": state}
	maps.Copy(overrides, env)
	fixture := gatewaytest.NewEnv(home, nil, map[string]string{ownedControlKey: controlPath}, overrides)
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	s.cancel = cancel
	var watched sync.WaitGroup
	s.watched = &watched
	var watchErr error
	watched.Go(func() {
		lines := bufio.NewScanner(pr)
		for lines.Scan() {
			if v, ok := strings.CutPrefix(lines.Text(), "model-gateway shim supervisor listening on 127.0.0.1:"); ok {
				if n, err := strconv.Atoi(v); err == nil {
					select {
					case s.ready <- n:
					default:
					}
				}
			}
		}
		watchErr = lines.Err()
		_ = pr.Close()
	})
	s.startedAt = time.Now()
	go func() {
		defer close(s.done)
		s.result = serveshim.Run(serveshim.WithHooks(ctx, hooks), serveshim.Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: launcher,
			Version: fixtureVersion, Stdout: pw, Stderr: s.stderr,
		})
		s.doneAt = time.Now()
		_ = pw.Close()
	}()
	t.Cleanup(func() {
		cancel()
		// Hang protection: a supervisor that does not end on cancellation is reported and left behind rather than
		// holding the test binary.
		if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
			return
		}
		watched.Wait()
		if watchErr != nil {
			t.Errorf("read the supervisor's stdout: %v", watchErr)
		}
	})
	return s
}

// The hooked supervisor is a helper process that runs serveshim.Run under hooks the test drives through files in its
// home: a row whose supervisor might never end, as one that waits for an acknowledgment that never comes, is ended by
// the helper's launcher, which owns the process, signals it and reaps it. The test never touches the process itself.
const (
	stopTHookedHelper = "hooked-supervisor"
	// stopTHelperBound is how long the launcher lets the helper run, the longest a fixture may run.
	stopTHelperBound = 30 * time.Second
	stopTConfigFile  = "stopt-helper.json"
	stopTEventsFile  = "stopt-events.log"
	stopTStderrFile  = "stopt-stderr.log"
	stopTPIDFile     = "stopt-helper.pid"
	stopTResultFile  = "stopt-result"
	stopTAbortFile   = "stopt-abort"
	stopTRequestFile = "stopt-request."
	stopTReleased    = ".released"
	// stopTAliveLock is the file a lingering worker holds locked until it exits.
	stopTAliveLock = "worker-alive.lock"
)

// The modes of a helper hook: every call is recorded in the events file; a held hook also waits, on its first call, on
// its second call or on every call, until the test publishes its release file or Run has returned.
const (
	stopTReport     = "report"
	stopTHoldFirst  = "first"
	stopTHoldSecond = "second"
	stopTHoldEvery  = "every"
)

// stopTHelperSettings is the configuration the test writes for the helper.
type stopTHelperSettings struct {
	Executable string            `json:"executable"`
	Hooks      map[string]string `json:"hooks,omitzero"`
}

// stopTPublish writes data to the file name in dir complete or not at all: under another name in the same directory
// first, then renamed into place.
func stopTPublish(dir, name string, data []byte) error {
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path+".partial", data, 0o600); err != nil {
		return err
	}
	return os.Rename(path+".partial", path)
}

// stopTExists reports whether path exists.
func stopTExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// stopTHookedSupervisor is the helper process. It runs the supervisor with Run's stderr in a file, publishes its own
// pid, records and holds the configured hooks, carries out the test's numbered requests in its test goroutine, ends
// Run's context when the test asks it to abort, and publishes Run's result once Run has returned and no hook call is
// still under way.
func stopTHookedSupervisor(tb testing.TB, _ []string) {
	t, ok := tb.(*testing.T)
	if !ok {
		tb.Fatalf("test infrastructure: the helper runs under %T, not a test", tb)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(home, stopTConfigFile))
	if err != nil {
		t.Fatal(err)
	}
	var cfg stopTHelperSettings
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	events, err := os.OpenFile(filepath.Join(home, stopTEventsFile), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = events.Close() }()
	stderr, err := os.OpenFile(filepath.Join(home, stopTStderrFile), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stderr.Close() }()

	ended := make(chan struct{})
	var inFlight atomic.Int32
	var eventsMu sync.Mutex
	hook := func(name string) func(arg string) {
		mode, ok := cfg.Hooks[name]
		if !ok {
			return nil
		}
		// calls is guarded by eventsMu: a call's ordinal is taken with its record, so the order of the events file and
		// the call that is held agree.
		var calls int
		return func(arg string) {
			inFlight.Add(1)
			defer inFlight.Add(-1)
			eventsMu.Lock()
			_, _ = fmt.Fprintf(events, "%s %s\n", name, arg)
			calls++
			n := calls
			eventsMu.Unlock()
			if mode != stopTHoldEvery && (mode != stopTHoldFirst || n != 1) && (mode != stopTHoldSecond || n != 2) {
				return
			}
			for !stopTExists(filepath.Join(home, name+stopTReleased)) {
				select {
				case <-ended:
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
		}
	}
	var hooks serveshim.Hooks
	pidHook := func(name string) func(pid int) {
		if h := hook(name); h != nil {
			return func(pid int) { h(strconv.Itoa(pid)) }
		}
		return nil
	}
	hooks.Published = pidHook("Published")
	hooks.ExitAwaiting = pidHook("ExitAwaiting")
	hooks.ExitObserved = pidHook("ExitObserved")
	if h := hook("Recording"); h != nil {
		// Only an eligible record, one that carries a port, is recorded and held.
		hooks.Recording = func(pid, port int) {
			if port != 0 {
				h(strconv.Itoa(pid))
			}
		}
	}
	if h := hook("ExitBarriers"); h != nil {
		hooks.ExitBarriers = func(pid, count int) { h(strconv.Itoa(pid) + " " + strconv.Itoa(count)) }
	}
	if h := hook("LivenessClosing"); h != nil {
		// What the journal holds at the close itself: a close the stop has not released finds no stop record.
		state := os.Getenv("MODEL_GATEWAY_STATE_DIR")
		hooks.LivenessClosing = func(pid int) {
			h(strconv.Itoa(pid) + " " + strconv.FormatBool(slices.Contains(stopTJournalEvents(state), "supervisor-stop-requested")))
		}
	}
	// RelayLookup runs in the relay's request path, so it never waits on the events file: it queues its result for a
	// recorder goroutine, which starts once the helper's pid is published and which the helper joins after Run
	// returned. A full queue is counted and reported.
	relayRecorded := make(chan struct{})
	var relayDropped atomic.Int32
	var recordRelay func()
	if h := hook("RelayLookup"); h != nil {
		queue := make(chan string, 1024)
		hooks.RelayLookup = func(found bool) {
			select {
			case queue <- strconv.FormatBool(found):
			default:
				relayDropped.Add(1)
			}
		}
		recordRelay = func() {
			defer close(relayRecorded)
			for {
				select {
				case arg := <-queue:
					h(arg)
				case <-ended:
					for {
						select {
						case arg := <-queue:
							h(arg)
						default:
							return
						}
					}
				}
			}
		}
	} else {
		close(relayRecorded)
	}
	if h := hook("Starting"); h != nil {
		hooks.Starting = func() { h("") }
	}
	if h := hook("Launching"); h != nil {
		hooks.Launching = func() { h("") }
	}
	if h := hook("StopInhibited"); h != nil {
		hooks.StopInhibited = func() { h("") }
	}
	if h := hook("Selected"); h != nil {
		hooks.Selected = func() { h("") }
	}
	if h := hook("Waiting"); h != nil {
		hooks.Waiting = func() { h("") }
	}
	if h := hook("StopAnswered"); h != nil {
		hooks.StopAnswered = func() { h("") }
	}
	if h := hook("AwaitingAnswer"); h != nil {
		hooks.AwaitingAnswer = func() { h("") }
	}
	if h := hook("ReportExpiring"); h != nil {
		hooks.ReportExpiring = func() { h("") }
	}
	if h := hook("Escalating"); h != nil {
		hooks.Escalating = func(pid int) { h(strconv.Itoa(pid)) }
	}
	if h := hook("ServeEnded"); h != nil {
		hooks.ServeEnded = func(err error) {
			text := "nil"
			if err != nil {
				text = err.Error()
			}
			h(text)
		}
	}
	if err := stopTPublish(home, stopTPIDFile, []byte(strconv.Itoa(os.Getpid()))); err != nil {
		t.Fatal(err)
	}
	// Started only now, so a failed publication, which ends the helper before Run starts, leaves no recorder behind.
	if recordRelay != nil {
		go recordRelay()
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- serveshim.Run(serveshim.WithHooks(ctx, hooks), serveshim.Options{
			Environment: os.Environ(), Home: os.UserHomeDir, Executable: cfg.Executable, Version: fixtureVersion,
			Stdout: os.Stdout, Stderr: stderr,
		})
	}()
	for seq := 1; ; {
		select {
		case err := <-runDone:
			close(ended)
			<-relayRecorded
			if n := relayDropped.Load(); n != 0 {
				t.Errorf("test infrastructure: %d RelayLookup calls found the recorder's queue full and were not recorded", n)
			}
			// Every hook call has returned before the helper does: a held one ends on ended.
			for deadline := time.Now().Add(stopTBound); inFlight.Load() != 0 && time.Now().Before(deadline); {
				time.Sleep(time.Millisecond)
			}
			if n := inFlight.Load(); n != 0 {
				t.Errorf("test infrastructure: %d hook calls had not returned after Run returned", n)
			}
			result := "nil"
			if err != nil {
				result = "error: " + err.Error()
			}
			if err := stopTPublish(home, stopTResultFile, []byte(result)); err != nil {
				t.Error(err)
			}
			return
		case <-time.After(5 * time.Millisecond):
		}
		if stopTExists(filepath.Join(home, stopTAbortFile)) {
			cancel()
		}
		request, err := os.ReadFile(filepath.Join(home, stopTRequestFile+strconv.Itoa(seq)))
		if err != nil {
			continue
		}
		outcome := "ok"
		switch command, arg, _ := strings.Cut(string(request), " "); command {
		case "signal":
			sig := map[string]syscall.Signal{"TERM": syscall.SIGTERM, "INT": syscall.SIGINT}[arg]
			// The helper signals itself: the signal is process-directed, as one from outside would be.
			if sig == 0 {
				outcome = "unknown signal " + arg
			} else if err := syscall.Kill(os.Getpid(), sig); err != nil {
				outcome = err.Error()
			}
		case "fail-listener":
			if stopTFailListener == nil {
				outcome = "a real listener failure is not available on " + runtime.GOOS
			} else {
				stopTFailListener(t, arg)
			}
		default:
			outcome = "unknown request " + command
		}
		if err := stopTPublish(home, stopTRequestFile+strconv.Itoa(seq)+".done", []byte(outcome)); err != nil {
			t.Error(err)
		}
		seq++
	}
}

// stopTHelperOptions configures a hooked supervisor: its worker, extra environment, its hooks by name with their
// modes, and whether it gets a fixture channel.
type stopTHelperOptions struct {
	child   stopTChildKind
	env     map[string]string
	hooks   map[string]string
	channel bool
}

// stopTHelper is the test's side of a hooked supervisor.
type stopTHelper struct {
	home, state, token string
	public             string
	ready              chan string
	output             lockedBuffer
	finished           chan struct{}
	// runErr is the launcher's result, read only once finished is closed.
	runErr   error
	children *stopTChildren
	// shutdown sends the fixture channel's shutdown message.
	shutdown func()
	seq      int
}

// stopTStartHelper starts a hooked supervisor. Everything it acquires is released in cleanup, registered at once: the
// holds of every configured hook are let go, the helper is asked to abort, and the cleanup returns once the launcher
// has reaped the helper and, for a lingering worker, once that worker has exited.
func stopTStartHelper(t *testing.T, o stopTHelperOptions) *stopTHelper {
	t.Helper()
	home, state, token := stopTNewState(t)
	h := &stopTHelper{home: home, state: state, token: token, ready: make(chan string, 1), finished: make(chan struct{})}
	overrides := map[string]string{"MODEL_GATEWAY_STATE_DIR": state}
	var control map[string]string
	switch o.child {
	case stopTCounting:
		ln, name := stopTControlSocket(t)
		h.children = stopTAcceptChildren(t, ln, stopTCounting)
		control = map[string]string{ownedControlKey: name}
	case stopTOrdered:
		ln, name := stopTControlSocket(t)
		h.children = stopTAcceptChildren(t, ln, stopTOrdered)
		control = map[string]string{orderControlKey: name}
	default:
		overrides[ownedWorkerKey] = "1"
	}
	maps.Copy(overrides, o.env)
	var channel *os.File
	if o.channel {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = r.Close()
			_ = w.Close()
		})
		channel = r
		// The launcher puts the checked directory first, so the channel is the helper's descriptor 4.
		overrides["NODE_CHANNEL_FD"] = "4"
		var once sync.Once
		h.shutdown = func() {
			once.Do(func() {
				if _, err := io.WriteString(w, fixtureStop); err != nil {
					t.Errorf("send the fixture channel's shutdown message: %v", err)
				}
			})
		}
	}
	settings, err := json.Marshal(stopTHelperSettings{Executable: stopTLauncher(t, home, o.child), Hooks: o.hooks})
	if err != nil {
		t.Fatal(err)
	}
	if err := stopTPublish(home, stopTConfigFile, settings); err != nil {
		t.Fatal(err)
	}
	env := gatewaytest.NewEnv(home, nil, control, overrides)
	cmd, err := env.HelperCommand(t, stopTHookedHelper)
	if err != nil {
		t.Fatal(err)
	}
	if channel != nil {
		cmd.ExtraFiles = []*os.File{channel}
	}
	pr, pw := io.Pipe()
	cmd.Stdout = io.MultiWriter(&h.output, pw)
	cmd.Stderr = &h.output
	drained := make(chan struct{})
	var scanErr error
	go func() {
		defer close(drained)
		defer func() { _ = pr.Close() }()
		lines := bufio.NewScanner(pr)
		for lines.Scan() {
			if v, ok := strings.CutPrefix(lines.Text(), "model-gateway shim supervisor listening on "); ok {
				select {
				case h.ready <- v:
				default:
				}
			}
		}
		scanErr = lines.Err()
	}()
	go func() {
		h.runErr = env.RunFixtureWithin(cmd, stopTHelperBound)
		_ = pw.Close()
		close(h.finished)
	}()
	t.Cleanup(func() {
		for name := range o.hooks {
			h.release(t, name)
		}
		if _, linger := o.env[stopTLingerKey]; linger {
			if err := os.WriteFile(filepath.Join(home, stopTReleaseFile), nil, 0o600); err != nil {
				t.Errorf("release the lingering worker: %v", err)
			}
		}
		if err := stopTPublish(home, stopTAbortFile, nil); err != nil {
			t.Errorf("ask the helper to abort: %v", err)
		}
		// The launcher kills and reaps the helper at its bound at the latest.
		<-h.finished
		<-drained
		if scanErr != nil {
			t.Errorf("read the helper's stdout: %v", scanErr)
		}
		if _, linger := o.env[stopTLingerKey]; linger {
			h.awaitWorkerGone(t)
		}
	})
	return h
}

// awaitWorkerGone returns once the lingering worker has exited: it holds its lock until then. Its own deadline ends
// it within twenty seconds of its liveness ending, so the bound is hang protection only.
func (h *stopTHelper) awaitWorkerGone(t *testing.T) {
	t.Helper()
	lock, err := os.OpenFile(filepath.Join(h.home, stopTAliveLock), os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		t.Errorf("open the lingering worker's lock: %v", err)
		return
	}
	defer func() { _ = lock.Close() }()
	stopTPoll(t, 25*time.Second, "the exit of the lingering worker", func() bool {
		return unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB) == nil
	})
}

// awaitReady waits for the helper's readiness line and records its public address.
func (h *stopTHelper) awaitReady(t *testing.T) bool {
	t.Helper()
	timer := time.NewTimer(stopTBound)
	defer timer.Stop()
	select {
	case v := <-h.ready:
		h.public = v
		return true
	case <-h.finished:
	case <-timer.C:
	}
	select {
	case v := <-h.ready:
		h.public = v
		return true
	default:
	}
	t.Errorf("test infrastructure: the hooked supervisor announced no readiness; finished %t; output: %s; stderr: %s", stopTClosed(h.finished), h.output.String(), h.stderr())
	return false
}

// events returns the recorded hook calls, each written as the hook's name and its argument.
func (h *stopTHelper) events() []string {
	raw, err := os.ReadFile(filepath.Join(h.home, stopTEventsFile))
	if err != nil {
		return nil
	}
	return slices.DeleteFunc(strings.Split(string(raw), "\n"), func(line string) bool { return line == "" })
}

// calls returns the arguments of every recorded call of the hook name, in order.
func (h *stopTHelper) calls(name string) []string {
	var out []string
	for _, line := range h.events() {
		if hook, arg, _ := strings.Cut(line, " "); hook == name {
			out = append(out, arg)
		}
	}
	return out
}

// awaitHook waits until the hook name has been called and reports whether it was; it ends early, with a last look,
// once the helper has finished.
func (h *stopTHelper) awaitHook(t *testing.T, name string) bool {
	t.Helper()
	if !stopTPoll(t, stopTBound, "a call of the helper's "+name+" hook", func() bool {
		return len(h.calls(name)) > 0 || stopTClosed(h.finished)
	}) {
		return false
	}
	if len(h.calls(name)) == 0 {
		t.Errorf("the hooked supervisor finished (%v) before its %s hook was called; stderr: %s", h.runErr, name, h.stderr())
		return false
	}
	return true
}

// release lets the hook name go on.
func (h *stopTHelper) release(t *testing.T, name string) {
	t.Helper()
	if err := stopTPublish(h.home, name+stopTReleased, nil); err != nil && !errors.Is(err, os.ErrExist) {
		t.Errorf("release the helper's %s hook: %v", name, err)
	}
}

// request asks the helper to carry out command and waits until it has.
func (h *stopTHelper) request(t *testing.T, command string) bool {
	t.Helper()
	h.seq++
	name := stopTRequestFile + strconv.Itoa(h.seq)
	if err := stopTPublish(h.home, name, []byte(command)); err != nil {
		t.Errorf("request %q: %v", command, err)
		return false
	}
	done := filepath.Join(h.home, name+".done")
	if !stopTPoll(t, stopTBound, "the helper's answer to "+command, func() bool { return stopTExists(done) || stopTClosed(h.finished) }) {
		return false
	}
	outcome, err := os.ReadFile(done)
	if err != nil || string(outcome) != "ok" {
		t.Errorf("the helper's answer to %q: %q (%v); output: %s", command, outcome, err, h.output.String())
		return false
	}
	return true
}

// finish waits until the launcher has reaped the helper and returns Run's result as the helper published it: "nil",
// or "error: " and the error's text.
func (h *stopTHelper) finish(t *testing.T) (string, bool) {
	t.Helper()
	if _, ok := stopTAwait(t, (<-chan struct{})(h.finished), stopTHelperBound+stopTBound, "the end of the hooked supervisor"); !ok {
		return "", false
	}
	result, err := os.ReadFile(filepath.Join(h.home, stopTResultFile))
	if err != nil || h.runErr != nil {
		t.Errorf("the hooked supervisor ended with %v and published no result (%v); output: %s; stderr: %s", h.runErr, err, h.output.String(), h.stderr())
		return "", false
	}
	return string(result), true
}

// stderr returns what the helper's Run wrote on its stderr.
func (h *stopTHelper) stderr() string {
	raw, _ := os.ReadFile(filepath.Join(h.home, stopTStderrFile))
	return string(raw)
}

// pid returns the helper's own pid, as it published it.
func (h *stopTHelper) pid(t *testing.T) int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(h.home, stopTPIDFile))
	pid, convErr := strconv.Atoi(string(raw))
	if err != nil || convErr != nil {
		t.Errorf("test infrastructure: the helper's pid file: %v, %v", err, convErr)
	}
	return pid
}

// stopTAwaitStarted waits until the journal of state holds the start record of the worker pid, which the supervisor writes
// once that worker is its current one.
func stopTAwaitStarted(t *testing.T, state string, pid int, done <-chan struct{}) bool {
	t.Helper()
	if !stopTPoll(t, stopTBound, "the start record of worker "+strconv.Itoa(pid), func() bool {
		return stopTCount(t, state, "worker-started", pid) > 0 || stopTClosed(done)
	}) {
		return false
	}
	if stopTCount(t, state, "worker-started", pid) == 0 {
		t.Errorf("the supervisor stopped before it journaled the start of worker %d", pid)
		return false
	}
	return true
}

// stopTJoinHelper names the helper process of the joined-stop row of TestShutdownDecisionIsClaimedOnce, whose body
// is in the package's own tests.
const stopTJoinHelper = "stop-join"

func stopTJoinedStopHelper(tb testing.TB, _ []string) {
	t, ok := tb.(*testing.T)
	if !ok {
		tb.Fatalf("test infrastructure: the helper runs under %T, not a test", tb)
	}
	serveshim.StopTJoinedStop(t)
}

// stopTHelperServing makes the first worker of a hooked supervisor with the counting child serve and report, and checks
// that a relayed request reached it. It fails the row unless every step happened.
func stopTHelperServing(t *testing.T, h *stopTHelper) *ownedChild {
	t.Helper()
	if !h.awaitReady(t) {
		t.FailNow()
	}
	child := stopTNextCounting(t, h.children.counting, h.finished)
	if child == nil {
		t.FailNow()
	}
	child.command(t, "serve", "serving")
	child.command(t, "report", "reported")
	probe := &ownedShim{public: h.public, token: h.token}
	if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: child.pid}, probe.probe(t, rand.Text())); diff != "" {
		t.Fatalf("request to the reporting child (-want +got):\n%s", diff)
	}
	return child
}

// stopTHelperRecords waits until the journal of h holds every one of the stop sequence entries in want, in any order.
func stopTHelperRecords(t *testing.T, h *stopTHelper, want ...string) bool {
	t.Helper()
	holds := func() bool {
		got := stopTStopEvents(t, h.state)
		for _, w := range want {
			if !slices.Contains(got, w) {
				return false
			}
		}
		return true
	}
	if !stopTPoll(t, stopTBound, fmt.Sprintf("the journal records %q", want), func() bool { return holds() || stopTClosed(h.finished) }) {
		return false
	}
	if !holds() {
		t.Errorf("the hooked supervisor finished with the journal holding %q; want it to hold %q; stderr: %s", stopTStopEvents(t, h.state), want, h.stderr())
		return false
	}
	return true
}

// awaitFirstCall waits for the first call of the hook name whose argument starts with prefix and returns that argument:
// a later call, however it reads, cannot replace it.
func (h *stopTHelper) awaitFirstCall(t *testing.T, name, prefix string) (string, bool) {
	t.Helper()
	first := func() (string, bool) {
		for _, arg := range h.calls(name) {
			if strings.HasPrefix(arg, prefix) {
				return arg, true
			}
		}
		return "", false
	}
	if !stopTPoll(t, stopTBound, fmt.Sprintf("a call of the helper's %s hook starting with %q", name, prefix), func() bool {
		_, ok := first()
		return ok || stopTClosed(h.finished)
	}) {
		return "", false
	}
	arg, ok := first()
	if !ok {
		t.Errorf("the hooked supervisor finished before its %s hook was called with an argument starting with %q; calls %q; stderr: %s", name, prefix, h.calls(name), h.stderr())
	}
	return arg, ok
}

// awaitCall waits until the hook name was called with arg and reports whether it was.
func (h *stopTHelper) awaitCall(t *testing.T, name, arg string) bool {
	t.Helper()
	called := func() bool { return slices.Contains(h.calls(name), arg) }
	if !stopTPoll(t, stopTBound, fmt.Sprintf("a call of the helper's %s hook with %q", name, arg), func() bool { return called() || stopTClosed(h.finished) }) {
		return false
	}
	if !called() {
		t.Errorf("the hooked supervisor finished before its %s hook was called with %q; calls %q; stderr: %s", name, arg, h.calls(name), h.stderr())
		return false
	}
	return true
}
