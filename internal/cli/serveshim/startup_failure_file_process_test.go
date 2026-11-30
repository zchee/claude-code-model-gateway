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
	"bytes"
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
	"os/exec"
	"os/signal"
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
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// sffTGeneration is the startup generation a supervisor of these rows is given unless the row lets it choose one.
	sffTGeneration = "sfft-startup-generation-4b7e19"
	// sffTFailureName is the name of the startup-failure record in the state directory.
	sffTFailureName = "shim-supervisor-failure.txt"
	// sffTGuardianName is the name of the supervisor's own pid record in the state directory.
	sffTGuardianName = "guardian.pid.json"
	// sffTJournalName is the name of the lifecycle journal in the state directory's logs directory.
	sffTJournalName = "lifecycle.jsonl"
	// sffTStalePID, sffTStaleGeneration and sffTStaleMessage make up the record of an earlier supervisor that a row
	// plants before its supervisor starts.
	sffTStalePID        = 7
	sffTStaleGeneration = "sfft-earlier-generation-0c55a2"
	sffTStaleMessage    = "model-gateway: an earlier supervisor's failure"
	// sffTReportTimeout is the supervisor's reason when its worker did not report its listener in time.
	sffTReportTimeout = "model-gateway: shim worker did not report its listener port within 5000ms"
	// sffTBadChannel is a NODE_CHANNEL_FD value that names no descriptor, so the supervisor refuses it without touching
	// any descriptor of the test process.
	sffTBadChannel = "sfft"
	// sffTPublishPrefix starts the supervisor's error when it cannot publish its own pid record.
	sffTPublishPrefix = "model-gateway: shim supervisor could not publish its pid record: "
	// sffTListenerPrefix starts the supervisor's error for a failure of its public listener.
	sffTListenerPrefix = "model-gateway: the public listener stopped: "
	// sffTAbsent is what sffTDescribe reports for an entry that does not exist.
	sffTAbsent = "absent"

	// Bounds of the evidence these rows read, each the longest the evidence can legitimately be.
	sffTPidLimit      = 32
	sffTAnswerLimit   = 1024
	sffTRecordLimit   = 8192
	sffTJournalLimit  = 256 * 1024
	sffTCaptureLimit  = 64 * 1024
	sffTSocketPathMax = 103

	// sffTWorkerKey names the control socket on which the worker stand-in greets the test.
	sffTWorkerKey = "SFFT_WORKER_CONTROL"
	// sffTGreetingAck is the byte the test sends a worker stand-in once it has read the peer of the stand-in's greeting
	// connection; until then the stand-in does not end on its own.
	sffTGreetingAck byte = '+'
	// sffTLingerKey, when set, keeps the stand-in running after its liveness pipe ended, until the test releases it or
	// its own exit timer fires; it ignores SIGTERM meanwhile.
	sffTLingerKey = "SFFT_WORKER_LINGER"
	// sffTWorkerSelector, sffTWorkerSentinel and sffTWorkerScript start the worker stand-in; any other invocation of
	// its test entry does nothing.
	sffTWorkerSelector = "-test.run=^TestStartupFailureFileWorker$"
	sffTWorkerSentinel = "sfft-worker"
	sffTWorkerScript   = "sfft-worker"
	// sffTSupervisorSelector, sffTSupervisorSentinel and sffTSupervisorScript start the hooked supervisor; any other
	// invocation of its test entry does nothing.
	sffTSupervisorSelector = "-test.run=^TestStartupFailureFileSupervisor$"
	sffTSupervisorSentinel = "sfft-supervisor"
	sffTSupervisorScript   = "sfft-supervisor"
	// sffTWorkerBound is the stand-in's own lifetime, armed as the first statement of its entry.
	sffTWorkerBound = 40 * time.Second
	// sffTSupervisorBound is the hooked supervisor's own lifetime, armed as the first statement of its entry; the
	// guarded launcher ends it earlier, at stopTHelperBound.
	sffTSupervisorBound = stopTHelperBound + 5*time.Second
)

// sffTEntryArgs reports whether this process was started with exactly selector, "--" and sentinel, under the sandbox
// guard that gatewaytest sets for every process it prepares.
func sffTEntryArgs(selector, sentinel string) bool {
	sandbox := os.Getenv("MODEL_GATEWAY_TEST_SANDBOX")
	return slices.Equal(os.Args[1:], []string{selector, "--", sentinel}) && sandbox != "" && sandbox == os.Getenv("HOME")
}

// TestStartupFailureFileWorker is the worker stand-in's entry. Started otherwise than by the stand-in's launcher
// script under a supervisor of TestStartupFailureFile, it returns without doing anything. The stand-in arms its exit
// timer first, then greets the test with its pid on the control connection the row holds, before anything else. It
// keeps that connection open, and does not end on its own, until the test has acknowledged the greeting with one byte,
// which the test sends once it has read the connection's peer: some systems no longer name the peer of a connection
// whose other end is closed. It never reports a listener, says "parent gone" once its liveness pipe ends and then
// exits, unless it lingers. It answers "alive?" with "alive" and exits on "release" or when the test closes the
// connection.
func TestStartupFailureFileWorker(t *testing.T) {
	control := os.Getenv(sffTWorkerKey)
	if !sffTEntryArgs(sffTWorkerSelector, sffTWorkerSentinel) || control == "" || os.Getenv("MODEL_GATEWAY_CONTROL_FDS") != "3,4" {
		return
	}
	time.AfterFunc(sffTWorkerBound, func() { os.Exit(3) })
	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), "unix", control)
	if err != nil {
		os.Exit(5)
	}
	var writes sync.Mutex
	send := func(line string) {
		writes.Lock()
		defer writes.Unlock()
		_, _ = io.WriteString(conn, line+"\n")
	}
	send("hello " + strconv.Itoa(os.Getpid()))
	_, linger := os.LookupEnv(sffTLingerKey)
	if linger {
		signal.Ignore(syscall.SIGTERM)
	}
	live := os.NewFile(4, "parent liveness")
	acked := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, live)
		send("parent gone")
		if !linger {
			<-acked
			os.Exit(0)
		}
	}()
	// The acknowledgment precedes every command on the connection.
	var ack [1]byte
	if _, err := io.ReadFull(conn, ack[:]); err != nil || ack[0] != sffTGreetingAck {
		os.Exit(0)
	}
	close(acked)
	commands := bufio.NewScanner(conn)
	for commands.Scan() {
		switch commands.Text() {
		case "alive?":
			send("alive")
		case "release":
			os.Exit(0)
		}
	}
	os.Exit(0)
}

// TestStartupFailureFileSupervisor is the entry of the hooked supervisor these rows start. Started otherwise than by
// its launcher script under the guarded launcher, it returns without doing anything. It arms its own exit timer first,
// so that it ends even when the process that launched it is gone, and then runs sffTRunSupervisorHelper.
func TestStartupFailureFileSupervisor(t *testing.T) {
	if !sffTEntryArgs(sffTSupervisorSelector, sffTSupervisorSentinel) {
		return
	}
	time.AfterFunc(sffTSupervisorBound, func() { os.Exit(3) })
	sffTRunSupervisorHelper(t)
}

// sffTHelperHooks are the hooks the hooked supervisor can record and hold; any other name in its configuration ends
// it before Run starts.
var sffTHelperHooks = []string{"Starting", "ExitAwaiting", "ExitObserved", "Published", "Recording", "ReportExpiring", "Escalating", "ServeEnded"}

// sffTRunSupervisorHelper is the hooked supervisor's process. It runs the supervisor with Run's stderr in a file,
// publishes its own pid, records and holds the configured hooks, carries out the test's numbered requests in its test
// goroutine and ends Run's context when the test asks it to abort. Every record is written whole, under one lock, and
// a record that cannot be written whole ends the process at once with status 6, before its hook returns: the Starting
// hook runs just before a worker starts, so no worker starts without its record. Once Run has returned the journal is
// finalized: a hook call that arrives after that records nothing, and a Starting call ends the process with status 7.
// Run's result is published only once every admitted hook call has returned and the events file was closed without an
// error; otherwise the process fails without publishing it. A failure Run returns is a result, published as "error: "
// and its text.
func sffTRunSupervisorHelper(t *testing.T) {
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
	modes := []string{stopTReport, stopTHoldFirst, stopTHoldSecond, stopTHoldEvery}
	for name, mode := range cfg.Hooks {
		if !slices.Contains(sffTHelperHooks, name) || !slices.Contains(modes, mode) {
			t.Fatalf("test infrastructure: the hooked supervisor cannot record the hook %q in mode %q", name, mode)
		}
	}
	events, err := os.OpenFile(filepath.Join(home, stopTEventsFile), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := os.OpenFile(filepath.Join(home, stopTStderrFile), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stderr.Close() }()

	ended := make(chan struct{})
	// The journal: eventsMu guards the events file, finalized and admitted together. A hook call is admitted, counted
	// and recorded under it in one step, until the journal is finalized; finalization waits on idle until no admitted
	// call is left and closes the file under the same lock, so no record can follow the close and no admitted call is
	// cut off.
	var (
		eventsMu  sync.Mutex
		finalized bool
		admitted  int
	)
	idle := sync.NewCond(&eventsMu)
	hook := func(name string) func(arg string) {
		mode, ok := cfg.Hooks[name]
		if !ok {
			return nil
		}
		// calls is guarded by eventsMu: a call's ordinal is taken with its record, so the order of the events file and
		// the call that is held agree.
		var calls int
		return func(arg string) {
			line := name + " " + arg + "\n"
			eventsMu.Lock()
			if finalized {
				eventsMu.Unlock()
				// A call the supervisor made stale, such as its report timer's, can still arrive after Run returned; it
				// is neither evidence nor an error. A worker start is never let go without its record.
				if name == "Starting" {
					os.Exit(7)
				}
				return
			}
			admitted++
			if n, err := io.WriteString(events, line); err != nil || n != len(line) {
				os.Exit(6)
			}
			calls++
			n := calls
			eventsMu.Unlock()
			defer func() {
				eventsMu.Lock()
				admitted--
				idle.Broadcast()
				eventsMu.Unlock()
			}()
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
	pidHook := func(name string) func(pid int) {
		if h := hook(name); h != nil {
			return func(pid int) { h(strconv.Itoa(pid)) }
		}
		return nil
	}
	var hooks serveshim.Hooks
	hooks.Published = pidHook("Published")
	hooks.ExitAwaiting = pidHook("ExitAwaiting")
	hooks.ExitObserved = pidHook("ExitObserved")
	hooks.Escalating = pidHook("Escalating")
	if h := hook("Recording"); h != nil {
		// Only an eligible record, one that carries a port, is recorded and held.
		hooks.Recording = func(pid, port int) {
			if port != 0 {
				h(strconv.Itoa(pid))
			}
		}
	}
	if h := hook("Starting"); h != nil {
		hooks.Starting = func() { h("") }
	}
	if h := hook("ReportExpiring"); h != nil {
		hooks.ReportExpiring = func() { h("") }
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
			// Every admitted hook call returns before the events file is closed: a held one ends on ended. The wait is
			// bounded by the helper's own exit timer and by its launcher.
			eventsMu.Lock()
			finalized = true
			for admitted != 0 {
				idle.Wait()
			}
			closeErr := events.Close()
			eventsMu.Unlock()
			if closeErr != nil {
				t.Fatalf("test infrastructure: close the events file: %v; no result is published", closeErr)
			}
			result := "nil"
			if err != nil {
				result = "error: " + err.Error()
			}
			if err := stopTPublish(home, stopTResultFile, []byte(result)); err != nil {
				t.Fatal(err)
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

// sffTRetained keeps every scope whose cleanup did not confirm its end until the test binary exits: the listeners,
// sockets and descriptors such a scope owns stay reachable, so that no finalizer closes them while a process the scope
// started may still use them.
var (
	sffTRetainedMu sync.Mutex
	sffTRetained   []*sffTScope
)

// sffTScope owns what one supervisor of a row needs, from before its launch until every process it started has
// ended. Its cleanup first settles what was started; only when that is confirmed does it release what it owns, in the
// reverse order of acquisition. When it cannot confirm, whether its settlement returns false, stops the cleanup or
// panics, it leaves everything in place and the scope is kept in sffTRetained.
type sffTScope struct {
	releases []func()
	settle   func(t *testing.T) bool
	// confirmed reports, once the scope's cleanup has run, that everything it started was seen to end.
	confirmed bool
}

func sffTNewScope(t *testing.T) *sffTScope {
	t.Helper()
	sc := &sffTScope{}
	t.Cleanup(func() {
		// Deferred before settlement starts, so that it also runs when settlement stops the cleanup or panics.
		defer func() {
			if !sc.confirmed {
				sffTRetainedMu.Lock()
				sffTRetained = append(sffTRetained, sc)
				sffTRetainedMu.Unlock()
			}
		}()
		if sc.settle != nil && !sc.settle(t) {
			t.Error("test infrastructure: a supervisor or a process it started was not seen to end; its port reservations, directories, sockets and descriptors are left in place until the test binary exits")
			return
		}
		sc.confirmed = true
		for _, release := range slices.Backward(sc.releases) {
			release()
		}
	})
	return sc
}

func (sc *sffTScope) own(release func()) { sc.releases = append(sc.releases, release) }

// sffTOpenDir opens the directory at path, which the fixture created, without following a link, and returns the
// descriptor every later look through it uses, with the directory's identity.
func sffTOpenDir(t *testing.T, sc *sffTScope, path string) (int, unix.Stat_t) {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("test infrastructure: open the directory %s: %v", path, err)
	}
	sc.own(func() { _ = unix.Close(fd) })
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("test infrastructure: inspect the directory %s: %v", path, err)
	}
	return fd, st
}

// sffTHome is the home, state and logs directories of one supervisor, made by the fixture and held from before its
// launch, with the control token the supervisor reads.
type sffTHome struct {
	home, state             string
	homeFD, stateFD, logsFD int
	homeSt, stateSt, logsSt unix.Stat_t
}

// sffTNewHome makes the directories of one supervisor under the system's temporary directory and holds them. The
// scope removes them only once everything the supervisor started has ended.
func sffTNewHome(t *testing.T, sc *sffTScope) sffTHome {
	t.Helper()
	dir, err := os.MkdirTemp("", "sfft-home-")
	if err != nil {
		t.Fatalf("test infrastructure: make the home directory: %v", err)
	}
	sc.own(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	var h sffTHome
	if h.home, err = filepath.EvalSymlinks(dir); err != nil {
		t.Fatalf("test infrastructure: resolve the home directory: %v", err)
	}
	h.state = filepath.Join(h.home, "state")
	for _, d := range []string{h.state, filepath.Join(h.state, "logs")} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatalf("test infrastructure: make %s: %v", d, err)
		}
	}
	h.homeFD, h.homeSt = sffTOpenDir(t, sc, h.home)
	h.stateFD, h.stateSt = sffTOpenDir(t, sc, h.state)
	h.logsFD, h.logsSt = sffTOpenDir(t, sc, filepath.Join(h.state, "logs"))
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	sffTWriteNew(t, h.stateFD, "control-token", []byte(hex.EncodeToString(raw[:])+"\n"), 0o600)
	return h
}

// sffTWriteNew creates the file name in the directory dirfd exclusively, writes data, sets mode and closes it, failing
// the row on any error. Forks are held off while the file is open for writing, so that no process started meanwhile
// holds a writable copy, which would make an executable script fail to start.
func sffTWriteNew(t *testing.T, dirfd int, name string, data []byte, mode uint32) {
	t.Helper()
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fd, err := unix.Openat(dirfd, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("test infrastructure: create %s: %v", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	_, werr := f.Write(data)
	cerr := f.Chmod(os.FileMode(mode))
	if err := errors.Join(werr, cerr, f.Close()); err != nil {
		t.Fatalf("test infrastructure: write %s: %v", name, err)
	}
}

// sffTScript writes an executable script in home that runs this test binary's entry selector with sentinel.
func sffTScript(t *testing.T, homeFD int, name, selector, sentinel string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsRune(exe, '\'') {
		t.Fatalf("test infrastructure: test executable path %q cannot be quoted for a launcher script", exe)
	}
	sffTWriteNew(t, homeFD, name, []byte("#!/bin/sh\n"+verFirstTScriptGuard+"exec '"+exe+"' '"+selector+"' -- "+sentinel+"\n"), 0o700)
}

// sffTDescribe reports what the entry name in the directory dirfd is, without following a link and without opening
// it: sffTAbsent only for "no such file"; any other lookup error is reported as such, never as absence. It never fails
// the test, so that it can run inside Run's own goroutine.
func sffTDescribe(dirfd int, name string) string {
	var st unix.Stat_t
	err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	switch {
	case errors.Is(err, unix.ENOENT):
		return sffTAbsent
	case err != nil:
		return "lookup failed: " + err.Error()
	}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFREG:
		return "a regular file"
	case unix.S_IFDIR:
		return "a directory"
	default:
		return fmt.Sprintf("an entry of type %#o", st.Mode&unix.S_IFMT)
	}
}

// sffTReadEntry reads the entry name in the directory dirfd. It looks the entry up without following a link and
// requires a regular file with one link and, when want is given, want's device and inode; it then opens the name
// without following a link and without blocking and requires the opened file to be that same entry before it reads,
// at most limit bytes plus one; a longer entry is an error. present is false only for "no such file" at the lookup;
// every other failure is returned. It never fails the test, so that it can run inside Run's own goroutine.
func sffTReadEntry(dirfd int, name string, limit int, want *unix.Stat_t) (data []byte, st unix.Stat_t, present bool, err error) {
	err = unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil, st, false, nil
	}
	if err != nil {
		return nil, st, false, fmt.Errorf("look up %s: %w", name, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 {
		return nil, st, true, fmt.Errorf("%s is an entry of type %#o with %d links, not a regular file with one", name, st.Mode&unix.S_IFMT, st.Nlink)
	}
	if want != nil && (st.Dev != want.Dev || st.Ino != want.Ino) {
		return nil, st, true, fmt.Errorf("%s is now inode %d on device %v, not inode %d on device %v", name, st.Ino, st.Dev, want.Ino, want.Dev)
	}
	fd, err := unix.Openat(dirfd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, st, true, fmt.Errorf("open %s: %w", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { _ = f.Close() }()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		return nil, st, true, fmt.Errorf("inspect the opened %s: %w", name, err)
	}
	if opened.Dev != st.Dev || opened.Ino != st.Ino {
		return nil, st, true, fmt.Errorf("%s was replaced between its lookup and its opening", name)
	}
	data, err = io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return nil, st, true, fmt.Errorf("read %s: %w", name, err)
	}
	if len(data) > limit {
		return data, st, true, fmt.Errorf("%s is longer than the %d bytes expected", name, limit)
	}
	return data, st, true, nil
}

// sffTPublishAt writes data to the entry name in the directory dirfd complete or not at all: under a name of the
// fixture's own first, created exclusively, then renamed into place.
func sffTPublishAt(dirfd int, name string, data []byte) error {
	staging := name + ".sfft-staging"
	fd, err := unix.Openat(dirfd, staging, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return fmt.Errorf("create %s: %w", staging, err)
	}
	f := os.NewFile(uintptr(fd), staging)
	_, werr := f.Write(data)
	if err := errors.Join(werr, f.Close()); err != nil {
		return fmt.Errorf("write %s: %w", staging, err)
	}
	return unix.Renameat(dirfd, staging, dirfd, name)
}

// sffTRecord is the startup-failure record as the source writes it.
type sffTRecord struct {
	PID        *int    `json:"supervisorPid"`
	Generation *string `json:"generation"`
	Message    *string `json:"message"`
}

// sffTRequireRecord fails the row unless the record in the held state directory is the one the supervisor pid wrote
// for generation with exactly message. It reads at most the expected record's length plus one.
func sffTRequireRecord(t *testing.T, h sffTHome, pid int, generation, message string) {
	t.Helper()
	want := sffTRecord{PID: &pid, Generation: &generation, Message: &message}
	expected, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("test infrastructure: encode the expected record: %v", err)
	}
	data, _, present, err := sffTReadEntry(h.stateFD, sffTFailureName, len(expected), nil)
	if err != nil {
		t.Errorf("the startup-failure record: %v (%q); want %s", err, data, expected)
		return
	}
	if !present {
		t.Errorf("no startup-failure record; want %s", expected)
		return
	}
	var got sffTRecord
	if err := json.Unmarshal(data, &got); err != nil {
		t.Errorf("the startup-failure record %q is not a record: %v", data, err)
		return
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("the startup-failure record (-want +got):\n%s", diff)
	}
}

// sffTRequireAbsent fails the row unless the record does not exist in the directory dirfd.
func sffTRequireAbsent(t *testing.T, dirfd int, when string) {
	t.Helper()
	if got := sffTDescribe(dirfd, sffTFailureName); got != sffTAbsent {
		t.Errorf("%s the startup-failure record is %s; want it absent", when, got)
	}
}

// sffTPlantStale writes the record of an earlier supervisor into the state directory with the lifecycle writer and
// returns its identity, so that a row about its removal or its survival starts from a record that exists.
func sffTPlantStale(t *testing.T, h sffTHome) unix.Stat_t {
	t.Helper()
	generation := sffTStaleGeneration
	if err := (lifecycle.Files{StateDir: h.state}).WriteStartupFailure(sffTStalePID, &generation, sffTStaleMessage); err != nil {
		t.Fatalf("test infrastructure: plant the earlier supervisor's record: %v", err)
	}
	var st unix.Stat_t
	if err := unix.Fstatat(h.stateFD, sffTFailureName, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		t.Fatalf("test infrastructure: the planted record is not a regular file (%v)", err)
	}
	return st
}

// sffTPlantDirectory makes a directory at name in the directory dirfd and checks that it is there.
func sffTPlantDirectory(t *testing.T, dirfd int, name string) {
	t.Helper()
	if err := unix.Mkdirat(dirfd, name, 0o700); err != nil {
		t.Fatalf("test infrastructure: make a directory at %s: %v", name, err)
	}
	if got := sffTDescribe(dirfd, name); got != "a directory" {
		t.Fatalf("test infrastructure: the planted directory at %s is %s", name, got)
	}
}

// sffTStable is the stable command of a supervisor whose home is home.
func sffTStable(home string) string {
	return filepath.Join(home, ".claude", "model-gateway", "bin", "model-gateway")
}

// sffTListen listens on a free loopback port and returns the port. The scope that owns the supervisor binding it
// releases it, and keeps it when that supervisor is not seen to end.
func sffTListen(t *testing.T, sc *sffTScope) int {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("test infrastructure: hold a loopback port: %v", err)
	}
	sc.own(func() { _ = ln.Close() })
	return ln.Addr().(*net.TCPAddr).Port
}

// sffTHoldBound binds a loopback port without listening on it; the scope that owns the supervisor binding it releases
// it, and keeps it when that supervisor is not seen to end. It proves
// the plant from this process, where the supervisor of the row runs: a listener bound as the supervisor binds its own
// is refused with EADDRINUSE, and the listener probe identifies no holder. Any result other than an identified holder
// is one the contract treats alike, so each is accepted.
func sffTHoldBound(t *testing.T, sc *sffTScope) int {
	t.Helper()
	// The socket is made close-on-exec with forks locked out, so that no process started meanwhile inherits it.
	syscall.ForkLock.RLock()
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	if err == nil {
		unix.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("test infrastructure: make a socket: %v", err)
	}
	sc.own(func() { _ = unix.Close(fd) })
	if err := unix.Bind(fd, &unix.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("test infrastructure: bind a loopback port: %v", err)
	}
	sa, err := unix.Getsockname(fd)
	if err != nil {
		t.Fatalf("test infrastructure: read the bound port: %v", err)
	}
	inet, ok := sa.(*unix.SockaddrInet4)
	if !ok || inet.Port == 0 {
		t.Fatalf("test infrastructure: the socket is bound to %v", sa)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(inet.Port)))
	if err == nil {
		_ = ln.Close()
		t.Fatalf("test infrastructure: a listener bound port %d although this test holds it bound", inet.Port)
	}
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("test infrastructure: a listener on the bound port %d failed with %v; want EADDRINUSE", inet.Port, err)
	}
	if got := procinfo.New(nil).Listener(t.Context(), uint16(inet.Port)); got.State == procinfo.ListenerIdentified {
		t.Fatalf("test infrastructure: the listener probe identifies %+v as the holder of a port that is bound but not listening", got)
	}
	return inet.Port
}

// sffTLines is the number of complete lines in text, which must end with a newline unless it is empty.
func sffTLines(t *testing.T, text string) int {
	t.Helper()
	if text != "" && !strings.HasSuffix(text, "\n") {
		t.Errorf("stderr %q ends with an incomplete line", text)
	}
	return strings.Count(text, "\n")
}

// sffTResult is what Run returned, as the text the rows compare: "nil" or the error's text.
func sffTResult(err error) string {
	if err == nil {
		return "nil"
	}
	return err.Error()
}

// sffTControlSocket returns a listening Unix socket for worker stand-ins to greet the test on, and the name they dial.
// On Linux it is an abstract socket, which has no path. Elsewhere it lives in a private directory of its own, and a
// path too long for a socket address is a fixture error that names the cause. Only the scope's release closes it.
func sffTControlSocket(t *testing.T, sc *sffTScope) (*net.UnixListener, string) {
	t.Helper()
	var name string
	if runtime.GOOS == "linux" {
		name = "@sfft-" + rand.Text()
	} else {
		dir, err := os.MkdirTemp("", "sfft-")
		if err != nil {
			t.Fatalf("test infrastructure: make the socket directory: %v", err)
		}
		sc.own(func() {
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
		})
		name = filepath.Join(dir, "c.sock")
		if len(name) > sffTSocketPathMax {
			t.Fatalf("test infrastructure: the socket path %q is %d bytes, longer than the %d a Unix socket address holds; set a shorter TMPDIR", name, len(name), sffTSocketPathMax)
		}
	}
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "unix", name)
	if err != nil {
		t.Fatalf("test infrastructure: listen on the control socket: %v", err)
	}
	sc.own(func() { _ = l.Close() })
	ln, ok := l.(*net.UnixListener)
	if !ok {
		t.Fatalf("test infrastructure: the control socket is a %T, not a Unix listener", l)
	}
	return ln, name
}

// sffTWorkers is the test's side of the worker stand-ins of one supervisor: every stand-in greets on the control
// socket before it does anything else, and keeps its connection until its process ends. A greeting counts only when
// the pid it names is the kernel's peer pid of its connection and no other greeting named that pid; any other greeting,
// and a connection whose greeting cannot be read, is kept as a rejection, which leaves the supervisor's scope
// unconfirmed. The peer is read before the stand-in is acknowledged, and a stand-in does not end on its own before
// that, so voluntary exit cannot race the peer lookup. Admission ends once the supervisor can start no more workers: an
// expired deadline on the listener stops the accept loop without giving up the bound socket, which only a scope that
// confirmed its end closes.
type sffTWorkers struct {
	children chan *fixtureChild
	ln       *net.UnixListener
	// admitting is true until admission ends; only after that does a failed accept end the accept loop in order.
	admitting atomic.Bool
	stopOnce  sync.Once
	// stopping is closed when admission ends, so that the accept loop never waits to hand a stand-in to a row.
	stopping chan struct{}
	// acceptDone is closed when the accept loop has returned.
	acceptDone chan struct{}
	mu         sync.Mutex
	conns      []net.Conn
	greeted    map[int]*fixtureChild
	rejected   []string
	// acceptErr is a failed accept that is not the end of admission.
	acceptErr error
}

// sffTAcceptWorkers accepts the stand-ins' greetings on ln. Every connection Accept returns is classified, also one it
// returns after admission ended. The scope's release ends admission, closes the listener and the connections and joins
// the accept loop.
func sffTAcceptWorkers(sc *sffTScope, ln *net.UnixListener) *sffTWorkers {
	w := &sffTWorkers{
		children: make(chan *fixtureChild, 4), ln: ln, stopping: make(chan struct{}), acceptDone: make(chan struct{}),
		greeted: map[int]*fixtureChild{},
	}
	w.admitting.Store(true)
	go func() {
		defer close(w.acceptDone)
		for {
			conn, err := ln.Accept()
			if err != nil {
				if !w.admitting.Load() && (errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, net.ErrClosed)) {
					return
				}
				w.mu.Lock()
				w.acceptErr = err
				w.mu.Unlock()
				return
			}
			w.mu.Lock()
			w.conns = append(w.conns, conn)
			w.mu.Unlock()
			// Hang protection for a stand-in that stops talking; the rows wait for events, not for this deadline.
			_ = conn.SetDeadline(time.Now().Add(sffTWorkerBound))
			peer, peerErr := sffTPeerPID(conn)
			// The peer has been read, so the stand-in may end from now on. A stand-in that is gone already finds the
			// write failing; its greeting is still classified by the peer read above.
			_, _ = conn.Write([]byte{sffTGreetingAck})
			lines := bufio.NewScanner(conn)
			if !lines.Scan() {
				w.mu.Lock()
				w.rejected = append(w.rejected, fmt.Sprintf("a connection whose peer is %d (%v) and that sent no greeting (%v)", peer, peerErr, lines.Err()))
				w.mu.Unlock()
				continue
			}
			v, ok := strings.CutPrefix(lines.Text(), "hello ")
			pid, err := strconv.Atoi(v)
			w.mu.Lock()
			_, duplicate := w.greeted[pid]
			switch {
			case !ok || err != nil:
				w.rejected = append(w.rejected, fmt.Sprintf("a greeting %q that names no pid", lines.Text()))
			case peerErr != nil || peer != pid:
				w.rejected = append(w.rejected, fmt.Sprintf("a greeting naming pid %d from a connection whose peer is %d (%v)", pid, peer, peerErr))
			case duplicate:
				w.rejected = append(w.rejected, fmt.Sprintf("a second greeting naming pid %d", pid))
			default:
				c := &fixtureChild{pid: pid, conn: conn, lines: lines}
				w.greeted[pid] = c
				w.mu.Unlock()
				// Once admission has ended no row takes a stand-in any more; its greeting is recorded already.
				select {
				case w.children <- c:
				case <-w.stopping:
				}
				continue
			}
			w.mu.Unlock()
		}
	}()
	sc.own(func() {
		w.admitting.Store(false)
		w.stopOnce.Do(func() { close(w.stopping) })
		_ = ln.Close()
		w.mu.Lock()
		for _, conn := range w.conns {
			_ = conn.Close()
		}
		w.mu.Unlock()
		<-w.acceptDone
	})
	return w
}

// next returns the next stand-in that greeted the test, or fails the row when none did within the watchdog or the
// supervisor ended first.
func (w *sffTWorkers) next(t *testing.T, done <-chan struct{}) *fixtureChild {
	t.Helper()
	timer := time.NewTimer(stopTBound)
	defer timer.Stop()
	select {
	case c := <-w.children:
		return c
	case <-done:
	case <-timer.C:
	}
	select {
	case c := <-w.children:
		return c
	default:
	}
	t.Fatal("test infrastructure: no worker stand-in greeted the test")
	return nil
}

// account confirms, once the supervisor can start no more workers, that each worker it started has ended. started is
// how many worker processes the supervisor started, expected the pids its exit watchers were given and exited the pids
// whose exit the supervisor observed; all three come from the supervisor, not from the stand-ins. When the expected
// set does not account for every start, nothing can be confirmed. A worker whose exit the supervisor observed has
// ended. Any other expected worker is matched to the one connection whose greeting and kernel peer both name its pid;
// only then is it told to exit, and only the end of that connection is taken as its end. Admission then ends without
// closing the listener, and the greetings are checked only once the accept loop has returned, so that every connection
// Accept returned has been classified. A greeting from a pid that was not expected, a rejected greeting or connection,
// a failed accept, a worker with no matching connection, one whose end is not seen within the bound, and an accept loop
// that does not return within it leave the scope unconfirmed, and each is reported.
func (w *sffTWorkers) account(t *testing.T, started int, expected []int, exited map[int]bool) bool {
	t.Helper()
	if len(expected) != started || len(slices.Compact(slices.Sorted(slices.Values(expected)))) != started {
		t.Errorf("test infrastructure: unconfirmed end: the supervisor started %d workers but named %v to its exit watchers", started, expected)
		return false
	}
	deadline := time.Now().Add(sffTWorkerBound + stopTBound)
	confirmed := true
	for _, pid := range expected {
		if exited[pid] {
			continue
		}
		var c *fixtureChild
		stopTPoll(t, time.Until(deadline), "the greeting of worker "+strconv.Itoa(pid), func() bool {
			w.mu.Lock()
			defer w.mu.Unlock()
			c = w.greeted[pid]
			return c != nil
		})
		if c == nil {
			t.Errorf("test infrastructure: unconfirmed end of worker %d: no connection of it greeted the test", pid)
			confirmed = false
			continue
		}
		_ = c.conn.SetDeadline(deadline)
		_, _ = io.WriteString(c.conn, "release\n")
		for c.lines.Scan() {
		}
		if err := c.lines.Err(); err != nil {
			t.Errorf("test infrastructure: unconfirmed end of worker %d: %v", pid, err)
			confirmed = false
		}
	}
	w.admitting.Store(false)
	w.stopOnce.Do(func() { close(w.stopping) })
	if err := w.ln.SetDeadline(time.Now()); err != nil {
		t.Errorf("test infrastructure: end the admission of worker connections: %v", err)
		confirmed = false
	}
	if _, ok := stopTAwait(t, (<-chan struct{})(w.acceptDone), time.Until(deadline), "the end of the accept loop of worker connections"); !ok {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.acceptErr != nil {
		t.Errorf("test infrastructure: accepting worker connections failed: %v", w.acceptErr)
		confirmed = false
	}
	for pid := range w.greeted {
		if !slices.Contains(expected, pid) {
			t.Errorf("test infrastructure: a greeting from pid %d, which the supervisor never started", pid)
			confirmed = false
		}
	}
	for _, r := range w.rejected {
		t.Errorf("test infrastructure: rejected %s", r)
		confirmed = false
	}
	return confirmed
}

// sffTStarted reports whether the held journal records that the supervisor made worker pid its current worker.
func sffTStarted(h sffTHome, pid int) (bool, error) {
	data, _, present, err := sffTReadEntry(h.logsFD, sffTJournalName, sffTJournalLimit, nil)
	if err != nil || !present {
		return false, err
	}
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		var rec stopTRecord
		// The last line can be an append still under way.
		if json.Unmarshal(line, &rec) == nil && rec.Event == "worker-started" && rec.Child.PID == pid {
			return true, nil
		}
	}
	return false, nil
}

// sffTAwaitStarted waits until the supervisor has made worker pid its current worker, as its journal records, and
// fails the row unless it did.
func sffTAwaitStarted(t *testing.T, h sffTHome, pid int, done <-chan struct{}) {
	t.Helper()
	var found bool
	var err error
	stopTPoll(t, stopTBound, "the start record of worker "+strconv.Itoa(pid), func() bool {
		found, err = sffTStarted(h, pid)
		return found || err != nil || stopTClosed(done)
	})
	if !found && err == nil {
		found, err = sffTStarted(h, pid)
	}
	if err != nil || !found {
		t.Fatalf("the supervisor did not record worker %d as started (%v)", pid, err)
	}
}

// sffTStdout is Run's stdout. It finds the readiness line inside the write that completes it, on Run's own goroutine,
// runs atReadiness there before Run can go on, records the public address and then closes ready.
type sffTStdout struct {
	mu          sync.Mutex
	pending     []byte
	atReadiness func()
	public      string
	ready       chan struct{}
}

func (w *sffTStdout) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pending = append(w.pending, p...)
	for {
		line, rest, ok := bytes.Cut(w.pending, []byte("\n"))
		if !ok {
			return len(p), nil
		}
		w.pending = rest
		port, found := bytes.CutPrefix(line, []byte("model-gateway shim supervisor listening on 127.0.0.1:"))
		if !found || w.public != "" {
			continue
		}
		if w.atReadiness != nil {
			w.atReadiness()
		}
		w.public = "127.0.0.1:" + string(port)
		close(w.ready)
	}
}

// sffTOptions configures a supervisor run in this process.
type sffTOptions struct {
	// env is added to the supervisor's environment.
	env map[string]string
	// generated leaves the startup generation to the supervisor.
	generated bool
	// linger keeps the worker stand-in running after its liveness pipe ended, until the row releases it.
	linger bool
	// holdEscalation holds the supervisor's escalation of a worker that outlived its exit wait until the row lets it
	// go; otherwise the escalation is never held.
	holdEscalation bool
	// scope, when set, is the scope that already owns what the row reserved for this supervisor, such as a port; the
	// supervisor then belongs to it. Otherwise the supervisor gets a scope of its own.
	scope *sffTScope
	// plant runs on the held directories before the supervisor starts.
	plant func(s *sffTShim)
	// atReadiness runs inside the write of the readiness line.
	atReadiness func(s *sffTShim)
	// wrap derives the context Run is started with.
	wrap func(context.Context) context.Context
}

// sffTShim is a supervisor run in this process, with the worker stand-in as its worker.
type sffTShim struct {
	sffTHome
	scope   *sffTScope
	out     *sffTStdout
	stderr  *ownedBuffer
	workers *sffTWorkers
	served  chan error
	done    chan struct{}
	result  error
	cancel  context.CancelFunc
	started atomic.Int32
	// pidsMu guards awaiting, the pids the exit watchers were given, and exited, those whose exit was observed.
	pidsMu   sync.Mutex
	awaiting []int
	exited   map[int]bool
	// letReport lets the report timer decide; until then its decision is held.
	letReport func()
	// letEscalate lets a held escalation go on; when escalation is held, a lingering stand-in is escalated only once
	// the row allows it.
	letEscalate func()
}

// sffTStart runs serveshim.Run in this process. Home, state, logs, the control token and the launcher script are made
// before Run starts; the script is closed before then. The report timer's decision is held until the row lets it go,
// and so is an escalation when the row asks for that. Cleanup ends Run's context, lets a held escalation go and waits
// for Run; when Run has returned, no further worker can start, every worker the supervisor started must be seen to
// end, and only then is anything of the scope released, the row's port reservations included.
func sffTStart(t *testing.T, o sffTOptions) *sffTShim {
	t.Helper()
	sc := o.scope
	if sc == nil {
		sc = sffTNewScope(t)
	}
	if sc.settle != nil {
		t.Fatal("test infrastructure: a scope owns one supervisor")
	}
	s := &sffTShim{scope: sc, stderr: new(ownedBuffer), served: make(chan error, 1), done: make(chan struct{}), exited: map[int]bool{}}
	s.sffTHome = sffTNewHome(t, sc)
	sffTScript(t, s.homeFD, sffTWorkerScript, sffTWorkerSelector, sffTWorkerSentinel)
	ln, controlName := sffTControlSocket(t, sc)
	s.workers = sffTAcceptWorkers(sc, ln)
	if o.plant != nil {
		o.plant(s)
	}
	reportGate, escalateGate := make(chan struct{}), make(chan struct{})
	s.letReport = sync.OnceFunc(func() { close(reportGate) })
	s.letEscalate = sync.OnceFunc(func() { close(escalateGate) })
	hooks := serveshim.Hooks{
		ReportExpiring: func() { <-reportGate },
		ExitAwaiting: func(pid int) {
			s.pidsMu.Lock()
			defer s.pidsMu.Unlock()
			s.awaiting = append(s.awaiting, pid)
		},
		ExitObserved: func(pid int) {
			s.pidsMu.Lock()
			defer s.pidsMu.Unlock()
			s.exited[pid] = true
		},
		LaunchEnded: func(started bool) {
			if started {
				s.started.Add(1)
			}
		},
		ServeEnded: func(err error) {
			select {
			case s.served <- err:
			default:
			}
		},
	}
	if o.holdEscalation {
		hooks.Escalating = func(int) { <-escalateGate }
	}
	s.out = &sffTStdout{ready: make(chan struct{})}
	if o.atReadiness != nil {
		s.out.atReadiness = func() { o.atReadiness(s) }
	}
	overrides := map[string]string{"MODEL_GATEWAY_STATE_DIR": s.state}
	if !o.generated {
		overrides["MODEL_GATEWAY_STARTUP_GENERATION"] = sffTGeneration
	}
	if o.linger {
		overrides[sffTLingerKey] = "1"
	}
	maps.Copy(overrides, o.env)
	fixture := gatewaytest.NewEnv(s.home, nil, map[string]string{sffTWorkerKey: controlName}, overrides)
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	ctx, cancel := context.WithCancel(t.Context())
	s.cancel = cancel
	sc.own(cancel)
	runCtx := serveshim.WithHooks(ctx, hooks)
	if o.wrap != nil {
		runCtx = o.wrap(runCtx)
	}
	sc.settle = func(t *testing.T) bool {
		cancel()
		s.letEscalate()
		// Hang protection: a supervisor that does not end is reported, and nothing it could use is released.
		if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
			return false
		}
		// The report timer's decision is let go only once Run has returned, when it finds the stop and decides nothing.
		s.letReport()
		s.pidsMu.Lock()
		expected, exited := slices.Clone(s.awaiting), maps.Clone(s.exited)
		s.pidsMu.Unlock()
		return s.workers.account(t, int(s.started.Load()), expected, exited)
	}
	home := s.home
	go func() {
		defer close(s.done)
		s.result = serveshim.Run(runCtx, serveshim.Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: filepath.Join(home, sffTWorkerScript),
			Version: fixtureVersion, Stdout: s.out, Stderr: s.stderr,
		})
	}()
	return s
}

// awaitReady waits within the watchdog for the readiness line and fails the row unless it came. Run's result is read
// only once Run is known to have returned.
func (s *sffTShim) awaitReady(t *testing.T) {
	t.Helper()
	timer := time.NewTimer(stopTBound)
	defer timer.Stop()
	select {
	case <-s.out.ready:
		return
	case <-s.done:
		if stopTClosed(s.out.ready) {
			return
		}
		t.Fatalf("the supervisor returned %v before its readiness line; stderr: %s", s.result, s.stderr)
	case <-timer.C:
	}
	if stopTClosed(s.out.ready) {
		return
	}
	t.Fatalf("the supervisor printed no readiness line within %v and is still running; stderr: %s", stopTBound, s.stderr)
}

// awaitDone waits within bound for Run to return and fails the row unless it did.
func (s *sffTShim) awaitDone(t *testing.T, bound time.Duration) {
	t.Helper()
	if _, ok := stopTAwait(t, (<-chan struct{})(s.done), bound, "the return of Run"); !ok {
		t.FailNow()
	}
}

// public returns the address of the readiness line.
func (s *sffTShim) public() string {
	s.out.mu.Lock()
	defer s.out.mu.Unlock()
	return s.out.public
}

// sffTHelperOptions configures a supervisor run in the hooked helper process.
type sffTHelperOptions struct {
	env    map[string]string
	hooks  map[string]string
	linger bool
	// before runs on the held directories before the helper starts.
	before func(h *sffTHelper)
}

// sffTHelper is the test's side of a supervisor run in the hooked helper process, which this file's own guarded entry
// starts under the guarded launcher, with the worker stand-in as its worker. Everything it reads it reads through
// descriptors held from before the helper started.
type sffTHelper struct {
	sffTHome
	scope              *sffTScope
	eventsFD, stderrFD int
	eventsSt, stderrSt unix.Stat_t
	workers            *sffTWorkers
	public             string
	ready              chan string
	finished           chan struct{}
	runErr             error
	output             lockedBuffer
	seq                int
}

// sffTStartHelper starts the hooked helper through the guarded launcher, which bounds it and reaps it; the helper's
// entry also arms its own exit timer. The helper's Starting, ExitAwaiting and ExitObserved hooks are always recorded,
// so that the test knows from the supervisor which workers it started and which exits it observed. Before it starts,
// home, state and logs are held, the helper's configuration is written, its event and stderr files are created and
// held and its launcher scripts are written and closed. Cleanup asks the helper to abort, so that it starts no further
// worker, then lets every configured hook go, waits until the launcher has reaped it, and confirms that every worker it
// started has ended before anything is released. It confirms nothing when the helper did not exit cleanly, its stdout
// could not be read, it published no result or its events file cannot be read as the file the test created: the events
// file is the only record of the workers it started.
func sffTStartHelper(t *testing.T, o sffTHelperOptions) *sffTHelper {
	t.Helper()
	sc := sffTNewScope(t)
	h := &sffTHelper{sffTHome: sffTNewHome(t, sc), scope: sc, ready: make(chan string, 1), finished: make(chan struct{})}
	sffTScript(t, h.homeFD, sffTWorkerScript, sffTWorkerSelector, sffTWorkerSentinel)
	sffTScript(t, h.homeFD, sffTSupervisorScript, sffTSupervisorSelector, sffTSupervisorSentinel)
	ln, controlName := sffTControlSocket(t, sc)
	h.workers = sffTAcceptWorkers(sc, ln)
	h.eventsFD, h.eventsSt = sffTCreateHeld(t, sc, h.homeFD, stopTEventsFile)
	h.stderrFD, h.stderrSt = sffTCreateHeld(t, sc, h.homeFD, stopTStderrFile)
	hooks := map[string]string{"Starting": stopTReport, "ExitAwaiting": stopTReport, "ExitObserved": stopTReport}
	maps.Copy(hooks, o.hooks)
	settings, err := json.Marshal(stopTHelperSettings{Executable: filepath.Join(h.home, sffTWorkerScript), Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	if err := sffTPublishAt(h.homeFD, stopTConfigFile, settings); err != nil {
		t.Fatalf("test infrastructure: write the helper's configuration: %v", err)
	}
	if o.before != nil {
		o.before(h)
	}
	overrides := map[string]string{"MODEL_GATEWAY_STATE_DIR": h.state, "MODEL_GATEWAY_STARTUP_GENERATION": sffTGeneration}
	if o.linger {
		overrides[sffTLingerKey] = "1"
	}
	maps.Copy(overrides, o.env)
	env := gatewaytest.NewEnv(h.home, nil, map[string]string{sffTWorkerKey: controlName}, overrides)
	script := filepath.Join(h.home, sffTSupervisorScript)
	cmd := exec.Command(script) //nolint:noctx // The guarded launcher bounds the command with its own deadline.
	cmd.Dir = h.home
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
	sc.settle = func(t *testing.T) bool {
		if err := sffTPublishAt(h.homeFD, stopTAbortFile, nil); err != nil {
			t.Errorf("ask the helper to abort: %v", err)
		}
		for name := range hooks {
			h.release(t, name)
		}
		// The launcher kills and reaps the helper at its bound at the latest.
		if _, ok := stopTAwait(t, (<-chan struct{})(h.finished), stopTHelperBound+stopTBound, "the launcher's reaping of the hooked supervisor"); !ok {
			return false
		}
		<-drained
		// A helper that did not complete in order may have started a worker it recorded nowhere: nothing is confirmed.
		if h.runErr != nil {
			t.Errorf("test infrastructure: unconfirmed end: the hooked supervisor ended with %v; output: %s", h.runErr, h.output.String())
			return false
		}
		if scanErr != nil {
			t.Errorf("test infrastructure: unconfirmed end: read the helper's stdout: %v", scanErr)
			return false
		}
		if _, _, present, err := sffTReadEntry(h.homeFD, stopTResultFile, sffTRecordLimit, nil); err != nil || !present {
			t.Errorf("test infrastructure: unconfirmed end: the hooked supervisor published no result (present %t): %v", present, err)
			return false
		}
		data, _, present, err := sffTReadEntry(h.homeFD, stopTEventsFile, sffTCaptureLimit, &h.eventsSt)
		if err != nil || !present {
			t.Errorf("test infrastructure: unconfirmed end: the helper's events file (present %t): %v", present, err)
			return false
		}
		started := 0
		var expected []int
		exited := map[int]bool{}
		for line := range strings.SplitSeq(string(data), "\n") {
			switch name, arg, _ := strings.Cut(line, " "); name {
			case "Starting":
				started++
			case "ExitAwaiting", "ExitObserved":
				pid, err := strconv.Atoi(arg)
				if err != nil {
					t.Errorf("test infrastructure: unconfirmed end: the helper's %s record %q", name, arg)
					return false
				}
				if name == "ExitAwaiting" {
					expected = append(expected, pid)
				} else {
					exited[pid] = true
				}
			}
		}
		return h.workers.account(t, started, expected, exited)
	}
	return h
}

// sffTCreateHeld creates the empty file name in the directory dirfd exclusively for a process the test starts to
// write, and returns the descriptor the test reads it through, with the file's identity.
func sffTCreateHeld(t *testing.T, sc *sffTScope, dirfd int, name string) (int, unix.Stat_t) {
	t.Helper()
	fd, err := unix.Openat(dirfd, name, unix.O_RDONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("test infrastructure: create %s: %v", name, err)
	}
	sc.own(func() { _ = unix.Close(fd) })
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("test infrastructure: inspect %s: %v", name, err)
	}
	return fd, st
}

// awaitReady waits within the watchdog for the helper's readiness line and fails the row unless it came.
func (h *sffTHelper) awaitReady(t *testing.T) {
	t.Helper()
	timer := time.NewTimer(stopTBound)
	defer timer.Stop()
	select {
	case h.public = <-h.ready:
		return
	case <-h.finished:
	case <-timer.C:
	}
	select {
	case h.public = <-h.ready:
		return
	default:
	}
	t.Fatalf("the hooked supervisor printed no readiness line (finished %t); output: %s; stderr: %s", stopTClosed(h.finished), h.output.String(), h.stderr(t))
}

// readHeld reads the held file fd from its start, at most sffTCaptureLimit bytes, after checking that the descriptor
// still refers to the file the test created, by device and inode.
func (h *sffTHelper) readHeld(t *testing.T, fd int, want unix.Stat_t, what string) string {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Dev != want.Dev || st.Ino != want.Ino || st.Mode&unix.S_IFMT != unix.S_IFREG {
		t.Fatalf("test infrastructure: the helper's %s file is not the regular file the test created (%v)", what, err)
	}
	buf := make([]byte, sffTCaptureLimit+1)
	n, err := unix.Pread(fd, buf, 0)
	if err != nil {
		t.Fatalf("test infrastructure: read the helper's %s file: %v", what, err)
	}
	if n > sffTCaptureLimit {
		t.Fatalf("test infrastructure: the helper's %s file is longer than %d bytes", what, sffTCaptureLimit)
	}
	return string(buf[:n])
}

// stderr returns what the helper's Run wrote on its stderr.
func (h *sffTHelper) stderr(t *testing.T) string {
	t.Helper()
	return h.readHeld(t, h.stderrFD, h.stderrSt, "stderr")
}

// calls returns the arguments of every recorded call of the hook name, in order.
func (h *sffTHelper) calls(t *testing.T, name string) []string {
	t.Helper()
	var out []string
	for line := range strings.SplitSeq(h.readHeld(t, h.eventsFD, h.eventsSt, "events"), "\n") {
		if hook, arg, _ := strings.Cut(line, " "); hook == name && line != "" {
			out = append(out, arg)
		}
	}
	return out
}

// readPublished reads a file the helper published in its home by renaming it into place, at most limit bytes, or
// returns present false while it does not exist.
func (h *sffTHelper) readPublished(t *testing.T, name string, limit int) (string, bool) {
	t.Helper()
	data, _, present, err := sffTReadEntry(h.homeFD, name, limit, nil)
	if err != nil {
		t.Fatalf("test infrastructure: the helper's %s: %v", name, err)
	}
	return string(data), present
}

// pid returns the helper's own pid, as it published it.
func (h *sffTHelper) pid(t *testing.T) int {
	t.Helper()
	raw, present := h.readPublished(t, stopTPIDFile, sffTPidLimit)
	pid, err := strconv.Atoi(raw)
	if !present || err != nil {
		t.Fatalf("test infrastructure: the helper's pid file %q (present %t): %v", raw, present, err)
	}
	return pid
}

// release lets the hook name go on. A release marker that is already there is left as it is; a failed lookup of it
// is reported.
func (h *sffTHelper) release(t *testing.T, name string) {
	t.Helper()
	switch got := sffTDescribe(h.homeFD, name+stopTReleased); got {
	case sffTAbsent:
		if err := sffTPublishAt(h.homeFD, name+stopTReleased, nil); err != nil {
			t.Errorf("release the helper's %s hook: %v", name, err)
		}
	case "a regular file":
	default:
		t.Errorf("test infrastructure: the release marker of the helper's %s hook is %s", name, got)
	}
}

// request asks the helper to carry out command and waits until it has, failing the row unless it did.
func (h *sffTHelper) request(t *testing.T, command string) {
	t.Helper()
	h.seq++
	name := stopTRequestFile + strconv.Itoa(h.seq)
	if err := sffTPublishAt(h.homeFD, name, []byte(command)); err != nil {
		t.Fatalf("test infrastructure: request %q: %v", command, err)
	}
	var outcome string
	var answered bool
	stopTPoll(t, stopTBound, "the helper's answer to "+command, func() bool {
		outcome, answered = h.readPublished(t, name+".done", sffTAnswerLimit)
		return answered || stopTClosed(h.finished)
	})
	if !answered {
		outcome, answered = h.readPublished(t, name+".done", sffTAnswerLimit)
	}
	if !answered || outcome != "ok" {
		t.Fatalf("the helper's answer to %q: %q (answered %t); output: %s", command, outcome, answered, h.output.String())
	}
}

// awaitHook waits until the hook name has been called and fails the row unless it was.
func (h *sffTHelper) awaitHook(t *testing.T, name string) {
	t.Helper()
	stopTPoll(t, stopTBound, "a call of the helper's "+name+" hook", func() bool {
		return len(h.calls(t, name)) > 0 || stopTClosed(h.finished)
	})
	if len(h.calls(t, name)) == 0 {
		t.Fatalf("the hooked supervisor's %s hook was not called (finished %t); stderr: %s", name, stopTClosed(h.finished), h.stderr(t))
	}
}

// finish waits until the launcher has reaped the helper and returns Run's result as the helper published it: "nil",
// or "error: " and the error's text.
func (h *sffTHelper) finish(t *testing.T) string {
	t.Helper()
	if _, ok := stopTAwait(t, (<-chan struct{})(h.finished), stopTHelperBound+stopTBound, "the end of the hooked supervisor"); !ok {
		t.FailNow()
	}
	result, present := h.readPublished(t, stopTResultFile, sffTRecordLimit)
	if !present || h.runErr != nil {
		t.Fatalf("the hooked supervisor ended with %v and published no result; output: %s; stderr: %s", h.runErr, h.output.String(), h.stderr(t))
	}
	return result
}

// sffTLingerAndRelease asks a lingering stand-in whether it still runs, which proves that what the row did happened
// while the stop was still waiting for it, and then lets it exit.
func sffTLingerAndRelease(t *testing.T, child *fixtureChild) {
	t.Helper()
	if _, err := io.WriteString(child.conn, "alive?\n"); err != nil || !child.lines.Scan() || child.lines.Text() != "alive" {
		t.Fatalf("the worker stand-in did not confirm that it still runs (%v, %v); the stop may have ended before the listener failed", err, child.lines.Err())
	}
	if _, err := io.WriteString(child.conn, "release\n"); err != nil {
		t.Fatalf("release the worker stand-in: %v", err)
	}
}

// sffTGuardianGeneration returns the generation of the supervisor's own pid record, read through the held state
// directory. It never fails the test, so that it can run inside the write of the readiness line.
func sffTGuardianGeneration(h sffTHome) (string, error) {
	data, _, present, err := sffTReadEntry(h.stateFD, sffTGuardianName, sffTRecordLimit, nil)
	if err != nil {
		return "", err
	}
	if !present {
		return "", errors.New("there is no pid record")
	}
	var record struct {
		Generation string `json:"generation"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return "", fmt.Errorf("the pid record %q is not a record: %w", data, err)
	}
	if record.Generation == "" {
		return "", fmt.Errorf("the pid record %q carries no generation", data)
	}
	return record.Generation, nil
}

// sffTCompletedWrites counts the completed writes of the entry name among events: each rename onto it, told apart by
// its cookie, and each close of it after writing.
func sffTCompletedWrites(events []sffTDirEvent, name string) int {
	cookies := map[uint32]bool{}
	writes := 0
	for _, e := range events {
		switch {
		case e.name != name:
		case e.kind == sffTRenamedTo:
			cookies[e.cookie] = true
		case e.kind == sffTWritten:
			writes++
		}
	}
	return len(cookies) + writes
}

// sffTFirst returns the position of the first event of kind on the entry name, or -1.
func sffTFirst(events []sffTDirEvent, kind sffTDirEventKind, name string) int {
	return slices.IndexFunc(events, func(e sffTDirEvent) bool { return e.kind == kind && e.name == name })
}

// sffTRequireOneWrite fails the row unless the watch saw exactly one completed write of the record; where no watch
// exists it says that the point is not decided.
func sffTRequireOneWrite(t *testing.T, watch func(t *testing.T) []sffTDirEvent) {
	t.Helper()
	if watch == nil {
		t.Logf("not decided on %s: completed writes of the record are observable only on Linux", runtime.GOOS)
		return
	}
	if n := sffTCompletedWrites(watch(t), sffTFailureName); n != 1 {
		t.Errorf("the record was written %d times; want once", n)
	}
}

// sffTDirEventKind is what happened to an entry of a watched directory.
type sffTDirEventKind int

const (
	sffTRenamedTo sffTDirEventKind = iota + 1
	sffTWritten
	sffTRemoved
	sffTOther
)

// sffTDirEvent is one completed change to an entry of a watched directory.
type sffTDirEvent struct {
	kind   sffTDirEventKind
	cookie uint32
	name   string
}

// TestStartupFailureFile checks the supervisor's startup-failure record in its state directory. A record left by an
// earlier supervisor is gone by the time the readiness line is printed, and not before the supervisor's own pid record
// was committed. Every return of Run after the startup generation exists writes one record, once, with the
// supervisor's pid, that generation and exactly one message: the bind diagnostic with its remedy, the text of another
// startup failure, the reason of a fatal stop, or, after an orderly stop, the text of a listener failure that lost to
// it. An orderly stop without such a failure, and a failure before the generation exists, write nothing. Neither a
// failure to remove the old record nor a failure to write the new one stops a supervisor or replaces the error Run
// returns; each adds one warning line.
//
// The rows run one at a time: the listener probe reads every process's descriptors, and a worker that another row
// forked at that moment could hold a copy of a probed listener. Rows that need a real failure of a listening socket or
// the Linux process-table seam are registered only where those exist; the parent says which are not, and why.
func TestStartupFailureFile(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: a stale record is gone when the readiness line is printed, and only after the pid record was committed": {func(t *testing.T) {
			// Catches a supervisor that never removes the record, one that removes it only after it printed the
			// readiness line (the look happens inside the write of that line), and, where removals can be observed,
			// one that removes it before its own pid record is committed.
			atReadiness := "the readiness line was never printed"
			var watch func(t *testing.T) []sffTDirEvent
			s := sffTStart(t, sffTOptions{
				plant: func(s *sffTShim) {
					sffTPlantStale(t, s.sffTHome)
					watch = sffTWatchState(t, s.scope, s.stateFD)
				},
				atReadiness: func(s *sffTShim) { atReadiness = sffTDescribe(s.stateFD, sffTFailureName) },
			})
			s.awaitReady(t)
			s.out.mu.Lock()
			got := atReadiness
			s.out.mu.Unlock()
			if diff := gocmp.Diff(sffTAbsent, got); diff != "" {
				t.Errorf("the stale record when the readiness line was printed (-want +got):\n%s", diff)
			}
			s.cancel()
			s.awaitDone(t, stopTBound)
			if got := sffTResult(s.result); got != "nil" {
				t.Errorf("Run returned %s after its cancellation; want nil", got)
			}
			if watch == nil {
				t.Logf("not decided on %s: the order of the pid record's commit and the record's removal is observable only on Linux", runtime.GOOS)
				return
			}
			events := watch(t)
			committed, removed := sffTFirst(events, sffTRenamedTo, sffTGuardianName), sffTFirst(events, sffTRemoved, sffTFailureName)
			if committed < 0 || removed < 0 || removed < committed {
				t.Errorf("the pid record was committed at event %d and the stale record removed at event %d of %+v; want the removal after the commit", committed, removed, events)
			}
		}},
		"error: a bind failure on a port this process listens on names this process when its lookup identifies it": {func(t *testing.T) {
			// The supervisor runs in this process and the lookup is the real one. A result without the holder is the
			// legitimate outcome of a lookup that did not identify it (it may time out under load), so it is reported
			// as inconclusive, not as a defect; the controlled row on Linux decides a missing holder. Catches a
			// supervisor that writes nothing for a bind failure, one that spells the error as text instead of the
			// errno's name, and one whose remedy names another command.
			sc := sffTNewScope(t)
			port := sffTListen(t, sc)
			s := sffTStart(t, sffTOptions{scope: sc, env: map[string]string{"CODEX_GATEWAY_PORT": strconv.Itoa(port)}})
			s.awaitDone(t, stopTBound)
			stable := sffTStable(s.home)
			want := fmt.Sprintf(`model-gateway: shim supervisor cannot bind 127.0.0.1:%d: EADDRINUSE; PID %d owns 127.0.0.1:%d; run "%s" stop, then "%s" ensure.`, port, os.Getpid(), port, stable, stable)
			unidentified := fmt.Sprintf(`model-gateway: shim supervisor cannot bind 127.0.0.1:%d: EADDRINUSE; run "%s" stop, then "%s" ensure.`, port, stable, stable)
			got := sffTResult(s.result)
			if got == unidentified {
				t.Fatalf("test infrastructure: inconclusive: the supervisor's own lookup did not identify this process as the holder; Run returned %q", got)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("Run's result (-want +got):\n%s", diff)
			}
			sffTRequireRecord(t, s.sffTHome, os.Getpid(), sffTGeneration, want)
		}},
		"error: a bind failure on an address in use without a holder keeps the diagnostic without a holder": {func(t *testing.T) {
			// The port is bound but not listening, so the listener probe finds no holder. Catches a supervisor that
			// names a holder without the probe's identification, and one whose lookup replaces the bind diagnostic.
			sc := sffTNewScope(t)
			port := sffTHoldBound(t, sc)
			s := sffTStart(t, sffTOptions{scope: sc, env: map[string]string{"CODEX_GATEWAY_PORT": strconv.Itoa(port)}})
			s.awaitDone(t, stopTBound)
			stable := sffTStable(s.home)
			want := fmt.Sprintf(`model-gateway: shim supervisor cannot bind 127.0.0.1:%d: EADDRINUSE; run "%s" stop, then "%s" ensure.`, port, stable, stable)
			if diff := gocmp.Diff(want, sffTResult(s.result)); diff != "" {
				t.Errorf("Run's result (-want +got):\n%s", diff)
			}
			sffTRequireRecord(t, s.sffTHome, os.Getpid(), sffTGeneration, want)
		}},
		"error: a bind failure whose stable command cannot be resolved ends the message after the code": {func(t *testing.T) {
			// HOME is set but empty, so the gateway home cannot be resolved; the state directory is given directly. The
			// port is held listening, so a supervisor that names a holder anyway shows it. Catches a supervisor that
			// writes a remedy, or a holder, without a stable command, and one that lets the failed resolution replace
			// the bind diagnostic.
			sc := sffTNewScope(t)
			port := sffTListen(t, sc)
			s := sffTStart(t, sffTOptions{scope: sc, env: map[string]string{"CODEX_GATEWAY_PORT": strconv.Itoa(port), "HOME": ""}})
			s.awaitDone(t, stopTBound)
			want := fmt.Sprintf("model-gateway: shim supervisor cannot bind 127.0.0.1:%d: EADDRINUSE", port)
			if diff := gocmp.Diff(want, sffTResult(s.result)); diff != "" {
				t.Errorf("Run's result (-want +got):\n%s", diff)
			}
			sffTRequireRecord(t, s.sffTHome, os.Getpid(), sffTGeneration, want)
		}},
		"error: a fixture channel that cannot be opened writes its text": {func(t *testing.T) {
			// Catches a supervisor that writes the record only for a bind failure.
			s := sffTStart(t, sffTOptions{env: map[string]string{"NODE_CHANNEL_FD": sffTBadChannel}})
			s.awaitDone(t, stopTBound)
			want := `model-gateway: NODE_CHANNEL_FD names an unusable descriptor "sfft"`
			if diff := gocmp.Diff(want, sffTResult(s.result)); diff != "" {
				t.Fatalf("test infrastructure: Run's result is not the fixture channel's refusal (-want +got):\n%s", diff)
			}
			sffTRequireRecord(t, s.sffTHome, os.Getpid(), sffTGeneration, want)
		}},
		"error: a pid record that cannot be published writes the error Run returns": {func(t *testing.T) {
			// A directory at the pid record's name refuses the publication. The cause depends on the system, so the
			// record is compared with the error Run returned, which must carry the publication's own prefix. Catches a
			// supervisor that writes nothing when its own record cannot be published.
			s := sffTStart(t, sffTOptions{plant: func(s *sffTShim) { sffTPlantDirectory(t, s.stateFD, sffTGuardianName) }})
			s.awaitDone(t, stopTBound)
			got := sffTResult(s.result)
			if !strings.HasPrefix(got, sffTPublishPrefix) {
				t.Fatalf("Run returned %q; want the refusal of the pid record's publication, which starts with %q", got, sffTPublishPrefix)
			}
			sffTRequireRecord(t, s.sffTHome, os.Getpid(), sffTGeneration, got)
		}},
		"error: a report timeout writes its reason once, with the generation the supervisor chose": {func(t *testing.T) {
			// No generation is supplied; the one the supervisor chose is read from its pid record inside the write of
			// the readiness line. The report timer is held until the supervisor has made the stand-in its current
			// worker, then let go to decide. Catches a supervisor that writes the record only for startup failures, one
			// that writes a generation other than the one it chose, and, where writes can be counted, one that writes
			// the fatal reason more than once.
			var generation string
			var generationErr error
			var watch func(t *testing.T) []sffTDirEvent
			s := sffTStart(t, sffTOptions{
				generated:   true,
				plant:       func(s *sffTShim) { watch = sffTWatchState(t, s.scope, s.stateFD) },
				atReadiness: func(s *sffTShim) { generation, generationErr = sffTGuardianGeneration(s.sffTHome) },
			})
			s.awaitReady(t)
			s.out.mu.Lock()
			gen, genErr := generation, generationErr
			s.out.mu.Unlock()
			if genErr != nil {
				t.Fatalf("read the supervisor's pid record at readiness: %v", genErr)
			}
			child := s.workers.next(t, s.done)
			sffTAwaitStarted(t, s.sffTHome, child.pid, s.done)
			s.letReport()
			s.awaitDone(t, reportDeadline+stopTBound)
			if diff := gocmp.Diff(sffTReportTimeout, sffTResult(s.result)); diff != "" {
				t.Fatalf("test infrastructure: Run's result is not the report timeout (-want +got):\n%s", diff)
			}
			sffTRequireRecord(t, s.sffTHome, os.Getpid(), gen, sffTReportTimeout)
			sffTRequireOneWrite(t, watch)
		}},
		"success: an orderly stop writes nothing": {func(t *testing.T) {
			// Catches a supervisor that writes the record on every return, an orderly one included.
			s := sffTStart(t, sffTOptions{})
			s.awaitReady(t)
			s.cancel()
			s.awaitDone(t, stopTBound)
			if got := sffTResult(s.result); got != "nil" {
				t.Fatalf("test infrastructure: Run returned %s after its cancellation; want nil", got)
			}
			sffTRequireAbsent(t, s.stateFD, "after an orderly stop")
		}},
		"success: a failure before the startup generation exists leaves the record as it was": {func(t *testing.T) {
			// The worker port is configured as the public port, which is refused before the generation is chosen.
			// Catches a supervisor that writes a record before it has a generation, and one that removes the old record
			// before it knows that it will serve.
			var before []byte
			var planted unix.Stat_t
			s := sffTStart(t, sffTOptions{env: map[string]string{"CODEX_GATEWAY_PORT": "1", "CODEX_GATEWAY_WORKER_PORT": "1"}, plant: func(s *sffTShim) {
				planted = sffTPlantStale(t, s.sffTHome)
				var err error
				if before, _, _, err = sffTReadEntry(s.stateFD, sffTFailureName, sffTRecordLimit, &planted); err != nil {
					t.Fatalf("test infrastructure: read the planted record: %v", err)
				}
			}})
			s.awaitDone(t, stopTBound)
			want := "model-gateway: CODEX_GATEWAY_WORKER_PORT 1 is the public port; the worker needs a port of its own"
			if diff := gocmp.Diff(want, sffTResult(s.result)); diff != "" {
				t.Fatalf("test infrastructure: Run's result is not the refusal of the shared port (-want +got):\n%s", diff)
			}
			// The identity is compared before anything is read: the planted inode, on the planted device, with one link.
			after, _, present, err := sffTReadEntry(s.stateFD, sffTFailureName, len(before), &planted)
			if err != nil || !present {
				t.Fatalf("the earlier supervisor's record (present %t): %v; want it left as it was", present, err)
			}
			if diff := gocmp.Diff(string(before), string(after)); diff != "" {
				t.Errorf("the earlier supervisor's record changed (-before +after):\n%s", diff)
			}
		}},
		"success: a record that cannot be removed adds one warning line and the supervisor still answers": {func(t *testing.T) {
			// A control run without the plant gives the number of lines the same run prints anyway. Catches a
			// supervisor that stops when it cannot remove the old record, and one that reports that failure on more or
			// fewer than one line.
			lines := func(plant bool) int {
				o := sffTOptions{}
				if plant {
					o.plant = func(s *sffTShim) { sffTPlantDirectory(t, s.stateFD, sffTFailureName) }
				}
				s := sffTStart(t, o)
				s.awaitReady(t)
				if reply, _ := ctlTIdentity(t, s.public(), ctlTNonce(t)); reply.StatusCode != http.StatusOK {
					t.Fatalf("the supervisor answered its identity route with status %d; want 200 from a supervisor that serves (planted %t)", reply.StatusCode, plant)
				}
				s.cancel()
				s.awaitDone(t, stopTBound)
				if got := sffTResult(s.result); got != "nil" {
					t.Errorf("Run returned %s after its cancellation (planted %t); want nil", got, plant)
				}
				if plant {
					if got := sffTDescribe(s.stateFD, sffTFailureName); got != "a directory" {
						t.Errorf("the directory at the record's name is now %s; want it left as it was", got)
					}
				}
				return sffTLines(t, s.stderr.String())
			}
			control := lines(false)
			if planted := lines(true); planted != control+1 {
				t.Errorf("the run that cannot remove the record printed %d stderr lines and the control run %d; want exactly one more", planted, control)
			}
		}},
		"error: a record that cannot be written adds one warning line and Run returns the failure": {func(t *testing.T) {
			// A control run without the plant gives the number of lines the same failure prints anyway. Catches a
			// supervisor that returns the failure to write instead of the failure it was writing, and one that reports
			// the failure to write on more or fewer than one line.
			lines := func(plant bool) int {
				o := sffTOptions{env: map[string]string{"NODE_CHANNEL_FD": sffTBadChannel}}
				if plant {
					o.plant = func(s *sffTShim) { sffTPlantDirectory(t, s.stateFD, sffTFailureName) }
				}
				s := sffTStart(t, o)
				s.awaitDone(t, stopTBound)
				want := `model-gateway: NODE_CHANNEL_FD names an unusable descriptor "sfft"`
				if diff := gocmp.Diff(want, sffTResult(s.result)); diff != "" {
					t.Errorf("Run's result (planted %t) (-want +got):\n%s", plant, diff)
				}
				if plant {
					if got := sffTDescribe(s.stateFD, sffTFailureName); got != "a directory" {
						t.Errorf("the directory at the record's name is now %s; want it left as it was", got)
					}
				}
				return sffTLines(t, s.stderr.String())
			}
			control := lines(false)
			if planted := lines(true); planted != control+1 {
				t.Errorf("the run that cannot write the record printed %d stderr lines and the control run %d; want exactly one more", planted, control)
			}
		}},
	}
	var unregistered []string
	if stopTFailListener != nil {
		maps.Copy(tests, sffTListenerFailureRows())
	} else {
		unregistered = append(unregistered, "the two rows of a losing listener failure (no real failure of a listening socket here)")
	}
	platform, why := sffTPlatformRows()
	maps.Copy(tests, platform)
	if why != "" {
		unregistered = append(unregistered, why)
	}
	if len(unregistered) > 0 {
		t.Logf("not registered on %s: %s", runtime.GOOS, strings.Join(unregistered, "; "))
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}

// sffTListenerFailureRows are the rows that need a real failure of the supervisor's listening socket.
func sffTListenerFailureRows() map[string]struct{ run func(t *testing.T) } {
	return map[string]struct{ run func(t *testing.T) }{
		"success: a listener failure that loses to a signal is written once and the status stays 0": {func(t *testing.T) {
			// The supervisor runs in the hooked helper process, which signals itself on request. The signal comes only
			// once the supervisor has made the stand-in its current worker; its stop disconnects the lingering stand-in
			// before the listener fails, and the serving loop is seen to return the failure while the stand-in still
			// runs, before any orderly close. Catches a supervisor that writes nothing after an orderly stop, one that
			// writes the record twice, and one that lets the failure change the status.
			var watch func(t *testing.T) []sffTDirEvent
			h := sffTStartHelper(t, sffTHelperOptions{linger: true, hooks: map[string]string{
				"ServeEnded": stopTReport, "ReportExpiring": stopTHoldEvery, "Escalating": stopTHoldEvery,
			}, before: func(h *sffTHelper) { watch = sffTWatchState(t, h.scope, h.stateFD) }})
			h.awaitReady(t)
			child := h.workers.next(t, h.finished)
			sffTAwaitStarted(t, h.sffTHome, child.pid, h.finished)
			h.request(t, "signal TERM")
			if diff := gocmp.Diff("parent gone", child.farewell(t)); diff != "" {
				t.Fatalf("the stand-in's view of the signal's stop (-want +got):\n%s", diff)
			}
			h.release(t, "ReportExpiring")
			h.request(t, "fail-listener "+h.public)
			h.awaitHook(t, "ServeEnded")
			served := h.calls(t, "ServeEnded")
			if len(served) != 1 || served[0] == "nil" {
				t.Fatalf("results of the serving loop %q; want one failure, not an orderly end", served)
			}
			sffTLingerAndRelease(t, child)
			h.release(t, "Escalating")
			if result := h.finish(t); result != "nil" {
				t.Errorf("supervisor stopped with %s; want nil for the signal that won", result)
			}
			sffTRequireRecord(t, h.sffTHome, h.pid(t), sffTGeneration, sffTListenerPrefix+served[0])
			sffTRequireOneWrite(t, watch)
		}},
		"error: a report timeout with a losing listener failure writes the timeout only": {func(t *testing.T) {
			// The report timer is held until the supervisor has made the lingering stand-in its current worker, then
			// let go; its fatal stop disconnects the stand-in, and the listener fails while that stop waits for it.
			// Catches a supervisor that writes the listener failure, or both, instead of the fatal reason that won.
			var watch func(t *testing.T) []sffTDirEvent
			s := sffTStart(t, sffTOptions{linger: true, holdEscalation: true, plant: func(s *sffTShim) { watch = sffTWatchState(t, s.scope, s.stateFD) }})
			s.awaitReady(t)
			child := s.workers.next(t, s.done)
			sffTAwaitStarted(t, s.sffTHome, child.pid, s.done)
			s.letReport()
			if diff := gocmp.Diff("parent gone", child.farewell(t)); diff != "" {
				t.Fatalf("the stand-in's view of the report timeout's stop (-want +got):\n%s", diff)
			}
			stopTFailListener(t, s.public())
			if served, ok := stopTAwait(t, (<-chan error)(s.served), stopTBound, "the end of the serving loop"); !ok || served == nil {
				t.Fatalf("the serving loop ended with %v; want the listener's failure", served)
			}
			sffTLingerAndRelease(t, child)
			s.letEscalate()
			s.awaitDone(t, stopTBound)
			if diff := gocmp.Diff(sffTReportTimeout, sffTResult(s.result)); diff != "" {
				t.Fatalf("test infrastructure: Run's result is not the report timeout that won (-want +got):\n%s", diff)
			}
			sffTRequireRecord(t, s.sffTHome, os.Getpid(), sffTGeneration, sffTReportTimeout)
			sffTRequireOneWrite(t, watch)
		}},
	}
}
