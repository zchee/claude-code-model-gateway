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

package cli_test

import (
	"bytes"
	"context"
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
)

const (
	// cmdStopTUnconfirmedLine is the whole standard error of a stop after a proven self-stop.
	cmdStopTUnconfirmedLine = "model-gateway: stop completion unconfirmed.\n"
	// cmdStopTRefusal is the refusal of a holder that is not identified as this install, with the public port and the
	// process number the evidence reported, or "unknown".
	cmdStopTRefusal = "model-gateway: could not confirm the owner of :%d (last observed PID %s); the owning process could not be identified as this model-gateway install; left the listener untouched.\n"
	// cmdStopTWatchdog only aborts a command that never returns; it is never evidence about the product. It is above
	// the stop's thirty-second observation deadline.
	cmdStopTWatchdog = 60 * time.Second
	// cmdStopTJoinLimit bounds the wait, when a row ends, for a command its watchdog abandoned.
	cmdStopTJoinLimit = 30 * time.Second
	// cmdStopTLockProbeLimit bounds each attempt of the row's own on the lifecycle lock, its identity lookup included.
	cmdStopTLockProbeLimit = 10 * time.Second
	// cmdStopTRetryWindow is how long a self-stop fixture keeps the public port bound after its stop action ran, so
	// that a stop that repeats its request would reach the same listener again.
	cmdStopTRetryWindow = 2 * time.Second
	// cmdStopTMaxRead bounds every read of a file the stop wrote.
	cmdStopTMaxRead = 2 << 20
)

// cmdStopTRoot is one row's state root and public port, with the row's own loopback listener on that port when the
// row holds it. dir is the state root's descriptor, opened before the command runs and kept until the row ends; every
// file the row plants, inspects or reads is reached through it.
type cmdStopTRoot struct {
	t     *testing.T
	home  string
	state string
	dir   *os.Root
	port  int
	held  net.Listener
	once  sync.Once
	mu    sync.Mutex
	runs  []chan struct{}
}

// cmdStopTNewRoot makes a fresh home and state root. With hold, the row's own listener keeps the public port bound
// until release; otherwise the port is one the row bound and closed, so nothing of this root holds it.
func cmdStopTNewRoot(t *testing.T, hold bool) *cmdStopTRoot {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.OpenRoot(state)
	if err != nil {
		t.Fatal(err)
	}
	// Registered first, so that it runs last: after the listener is closed and every command is joined.
	t.Cleanup(func() { _ = dir.Close() })
	var cfg net.ListenConfig
	l, err := cfg.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &cmdStopTRoot{t: t, home: home, state: state, dir: dir, port: l.Addr().(*net.TCPAddr).Port, held: l}
	if !hold {
		r.release()
	}
	t.Cleanup(r.join)
	t.Cleanup(r.release)
	return r
}

// release closes the row's listener once.
func (r *cmdStopTRoot) release() {
	r.once.Do(func() { _ = r.held.Close() })
}

// releaseAfter returns an action that closes the row's listener d after it runs.
func (r *cmdStopTRoot) releaseAfter(d time.Duration) func() {
	return func() {
		timer := time.AfterFunc(d, r.release)
		r.t.Cleanup(func() { timer.Stop() })
	}
}

// join waits for every command the row started, within cmdStopTJoinLimit each; a command that has not ended by then
// is reported as not returned, never as joined.
func (r *cmdStopTRoot) join() {
	r.mu.Lock()
	runs := slices.Clone(r.runs)
	r.mu.Unlock()
	for _, done := range runs {
		timer := time.NewTimer(cmdStopTJoinLimit)
		select {
		case <-done:
		case <-timer.C:
			r.t.Errorf("the call did not return: a stop command had not ended %v after the row ended, so it is not joined", cmdStopTJoinLimit)
		}
		timer.Stop()
	}
}

// token writes this root's control token.
func (r *cmdStopTRoot) token() string {
	r.t.Helper()
	token, err := controlauth.EnsureToken(filepath.Join(r.state, "control-token"), rand.Reader)
	if err != nil {
		r.t.Fatalf("fixture error: control token: %v", err)
	}
	return token
}

// otherToken returns a valid control token of another state root.
func (r *cmdStopTRoot) otherToken() string {
	r.t.Helper()
	other, err := filepath.EvalSymlinks(r.t.TempDir())
	if err != nil {
		r.t.Fatal(err)
	}
	token, err := controlauth.EnsureToken(filepath.Join(other, "control-token"), rand.Reader)
	if err != nil {
		r.t.Fatalf("fixture error: control token: %v", err)
	}
	return token
}

// cmdStopTOutcome is what one run of the command left on its streams.
type cmdStopTOutcome struct {
	status         int
	stdout, stderr string
	panicked       any
}

// run runs model-gateway stop with args through cli.RunProcess against the root, in its own goroutine. A panic is
// kept as the outcome; the watchdog only gives up on a command that never returns, a result that is ready when it
// fires is still used, and an abandoned command is waited for, within a bound, when the row ends. A panic or a
// timeout ends the row here, in the row's own goroutine.
func (r *cmdStopTRoot) run(args ...string) cmdStopTOutcome {
	t := r.t
	t.Helper()
	env := map[string]string{"HOME": r.home, "MODEL_GATEWAY_STATE_DIR": r.state, "CODEX_GATEWAY_PORT": strconv.Itoa(r.port)}
	environ := make([]string, 0, len(env))
	for name, value := range env {
		environ = append(environ, name+"="+value)
	}
	// An absolute path to a file that does not exist: a stop never starts it.
	executable := filepath.Join(r.home, "model-gateway")
	done := make(chan struct{})
	r.mu.Lock()
	r.runs = append(r.runs, done)
	r.mu.Unlock()
	var out cmdStopTOutcome
	go func() {
		defer close(done)
		var stdout, stderr bytes.Buffer
		defer func() {
			if p := recover(); p != nil {
				out.panicked = p
			}
			out.stdout, out.stderr = stdout.String(), stderr.String()
		}()
		out.status = cli.RunProcess(append([]string{"model-gateway", "stop"}, args...), strings.NewReader(""), &stdout, &stderr, cli.Process{
			Lookup: func(key string) (string, bool) {
				v, ok := env[key]
				return v, ok
			},
			Environ:    func() []string { return environ },
			Home:       func() (string, error) { return r.home, nil },
			Cwd:        func() (string, error) { return r.home, nil },
			Executable: func() (string, error) { return executable, nil },
		})
	}()
	timer := time.NewTimer(cmdStopTWatchdog)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		select {
		case <-done:
		default:
			t.Fatalf("the call did not return: the stop command did not return within the watchdog of %v, so no final state is inspected; whether it ends is checked when the row ends", cmdStopTWatchdog)
		}
	}
	if out.panicked != nil {
		t.Fatalf("the stop command panicked: %v", out.panicked)
	}
	return out
}

// readRegular reads the regular file name through the root's descriptor: opened without following a final link and
// without blocking on a special file, its type checked on the open descriptor, and the read bounded by its size plus
// one. A missing file is reported as an error matching fs.ErrNotExist; when want is not nil, the opened file must be
// that file.
func (r *cmdStopTRoot) readRegular(name string, want fs.FileInfo) ([]byte, error) {
	f, err := r.dir.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	switch {
	case err != nil:
		return nil, err
	case !info.Mode().IsRegular():
		return nil, fmt.Errorf("%s is a %v, not a regular file", name, info.Mode().Type())
	case want != nil && !os.SameFile(info, want):
		return nil, fmt.Errorf("%s is no longer the file the fixture made", name)
	case info.Size() > cmdStopTMaxRead:
		return nil, fmt.Errorf("%s holds %d bytes, more than the %d a row reads", name, info.Size(), cmdStopTMaxRead)
	}
	data, err := io.ReadAll(io.LimitReader(f, info.Size()+1))
	switch {
	case err != nil:
		return nil, err
	case int64(len(data)) != info.Size():
		return nil, fmt.Errorf("%s changed size while it was read", name)
	}
	return data, nil
}

// events returns the names and outcomes of the root's journal entries, in file order. Only a missing logs directory
// or journal is an empty journal; any other lookup error, a non-regular file, a line without its line end or a line
// that is not one event fails the row.
func (r *cmdStopTRoot) events() []string {
	r.t.Helper()
	info, err := r.dir.Lstat("logs")
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		r.t.Fatalf("inspect the journal's directory: %v", err)
	case !info.IsDir():
		r.t.Fatalf("logs is a %v, not a directory", info.Mode().Type())
	}
	data, err := r.readRegular("logs/lifecycle.jsonl", nil)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		r.t.Fatalf("read the journal: %v", err)
	case len(data) == 0:
		return nil
	case data[len(data)-1] != '\n':
		r.t.Fatalf("the journal's last line has no line end: %q", data)
	}
	var got []string
	for line := range bytes.SplitSeq(data[:len(data)-1], []byte("\n")) {
		var e struct {
			Event   string `json:"event"`
			Outcome string `json:"outcome"`
		}
		if err := json.Unmarshal(line, &e); err != nil || e.Event == "" {
			r.t.Fatalf("journal line %q is not one event (%v)", line, err)
		}
		got = append(got, e.Event+"/"+e.Outcome)
	}
	return got
}

// markerPresent inspects the stop marker through the root's descriptor: only "no such file" is absence, and a present
// marker is a regular file holding one JSON object with its stoppedAt.
func (r *cmdStopTRoot) markerPresent() bool {
	r.t.Helper()
	data, err := r.readRegular("intentionally-stopped.json", nil)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false
	case err != nil:
		r.t.Fatalf("inspect the stop marker: %v", err)
	}
	var marker struct {
		StoppedAt string `json:"stoppedAt"`
	}
	if err := json.Unmarshal(data, &marker); err != nil || marker.StoppedAt == "" {
		r.t.Fatalf("the stop marker %q is not a stop record (%v)", data, err)
	}
	return true
}

// cmdStopTPlant is the directory a row made at the stop marker's name, with the identities of the directory and of
// its one entry.
type cmdStopTPlant struct {
	dir, entry fs.FileInfo
}

const cmdStopTPlantEntry = "fixture entry"

// plantMarker makes, through the root's descriptor, a directory with one entry at the stop marker's name, so that
// its publication fails.
func (r *cmdStopTRoot) plantMarker() cmdStopTPlant {
	t := r.t
	t.Helper()
	if err := r.dir.Mkdir("intentionally-stopped.json", 0o700); err != nil {
		t.Fatalf("fixture error: plant the marker directory: %v", err)
	}
	// The directory and its entry stay open until the row ends, so that the identities the verification compares
	// cannot pass to other files.
	d, err := r.dir.OpenFile("intentionally-stopped.json", os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		t.Fatalf("fixture error: open the marker directory: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	dir, err := d.Stat()
	if err != nil {
		t.Fatalf("fixture error: the marker directory's identity cannot be established: %v", err)
	}
	if named, err := r.dir.Lstat("intentionally-stopped.json"); err != nil || !os.SameFile(named, dir) {
		t.Fatalf("fixture error: the marker's name no longer names the planted directory (%v)", err)
	}
	f, err := r.dir.OpenFile("intentionally-stopped.json/kept", os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		t.Fatalf("fixture error: plant the marker directory's entry: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	entry, err := f.Stat()
	if err != nil {
		t.Fatalf("fixture error: the planted entry's identity cannot be established: %v", err)
	}
	if _, err := f.WriteString(cmdStopTPlantEntry); err != nil {
		t.Fatalf("fixture error: plant the marker directory's entry: %v", err)
	}
	return cmdStopTPlant{dir: dir, entry: entry}
}

// verifyPlant requires that the planted marker directory and its one entry are still the row's own, unchanged.
func (r *cmdStopTRoot) verifyPlant(p cmdStopTPlant) {
	t := r.t
	t.Helper()
	dir, err := r.dir.Lstat("intentionally-stopped.json")
	if err != nil || !dir.IsDir() || !os.SameFile(dir, p.dir) {
		t.Errorf("the planted marker directory was replaced or removed (%v), want it left unchanged", err)
		return
	}
	f, err := r.dir.OpenFile("intentionally-stopped.json", os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		t.Errorf("open the planted marker directory: %v", err)
		return
	}
	// The opened directory must be the planted one before it is listed.
	opened, err := f.Stat()
	if err != nil || !os.SameFile(opened, p.dir) {
		_ = f.Close()
		t.Errorf("the opened marker directory is not the planted one (%v)", err)
		return
	}
	names, err := f.Readdirnames(-1)
	_ = f.Close()
	if err != nil || !slices.Equal(names, []string{"kept"}) {
		t.Errorf("the planted marker directory holds %v (%v), want only its entry kept", names, err)
		return
	}
	// readRegular compares the opened entry with the planted one before it reads it.
	data, err := r.readRegular("intentionally-stopped.json/kept", p.entry)
	if err != nil || string(data) != cmdStopTPlantEntry {
		t.Errorf("the planted entry holds %q (%v), want %q", data, err, cmdStopTPlantEntry)
	}
}

// markerLine matches the one line of a stop whose marker could not be published because of the row's directory: the
// refused rename of the staged marker onto the marker's name, with one prefix.
func (r *cmdStopTRoot) markerLine() *regexp.Regexp {
	marker := regexp.QuoteMeta(filepath.Join(r.state, "intentionally-stopped.json"))
	return regexp.MustCompile(`^model-gateway: (?:[^\n]*: )?rename ` + marker + `\.[0-9]+\.[0-9a-f]{12}\.tmp ` + marker + `: (?:is a directory|directory not empty|file exists)\n$`)
}

// lock is the lifecycle lock of the root as this process would hold it, asking only once: its timeout is zero, so
// that an acquisition taken after a retry, or after a release that came late, does not count.
func (r *cmdStopTRoot) lock() lifecycle.Lock {
	r.t.Helper()
	host, err := os.Hostname()
	if err != nil {
		r.t.Fatal(err)
	}
	once := time.Duration(0)
	return lifecycle.Lock{StateDir: r.state, PID: os.Getpid(), Host: host, Timeout: &once}
}

// lockHeldNow reports, for a fixture callback that runs while the command waits on it, why the lifecycle lock is not
// held by the command, or the empty string when one attempt to take it is refused as busy.
func (r *cmdStopTRoot) lockHeldNow(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, cmdStopTLockProbeLimit)
	defer cancel()
	release, err := r.lock().Acquire(ctx)
	switch {
	case err == nil:
		release()
		return "the lifecycle lock was free while the command was running"
	case !strings.Contains(err.Error(), "gateway lifecycle is busy"):
		return fmt.Sprintf("the attempt to take the lifecycle lock failed with %v, want it refused as busy", err)
	}
	return ""
}

// requireLockFree requires that one attempt to take the lifecycle lock right after the command returned succeeds.
func (r *cmdStopTRoot) requireLockFree() {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.t.Context(), cmdStopTLockProbeLimit)
	defer cancel()
	release, err := r.lock().Acquire(ctx)
	if err != nil {
		r.t.Errorf("one attempt to take the lifecycle lock right after the command returned failed: %v, want it free", err)
		return
	}
	release()
}

// cmdStopTSelfStop is a supervisor that has no record of this root, served with supervisor.NewGateway on the root's
// held listener. Its stop is acknowledged, or aborted when abort is set; the port is released cmdStopTRetryWindow after
// its stop action. Stop requests are counted before the dispatcher sees them. before runs for every request before the
// dispatcher, and onStop inside the stop action, both while the command waits on them.
type cmdStopTSelfStop struct {
	abort  bool
	before func(req *http.Request)
	onStop func()
	mu     sync.Mutex
	posts  int
}

func (s *cmdStopTSelfStop) stopRequests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.posts
}

// serve serves s with token; its health reports this process as the supervisor.
func (s *cmdStopTSelfStop) serve(r *cmdStopTRoot, token string) {
	t := r.t
	t.Helper()
	release := r.releaseAfter(cmdStopTRetryWindow)
	dispatcher, err := supervisor.NewGateway(supervisor.Options{
		PublicPort: r.port,
		Token:      token,
		Relay: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/healthz" {
				rw.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(rw, `{"ok":true,"supervisorPid":%d,"supervisorVersion":"0.50.0"}`, os.Getpid())
				return
			}
			http.NotFound(rw, req)
		}),
		Stop: func() {
			if s.onStop != nil {
				s.onStop()
			}
			release()
			if s.abort {
				panic(http.ErrAbortHandler)
			}
		},
		StartupGeneration: "cmdstop-cli-fixture-generation",
		SignIdentity:      controlauth.SignSupervisorIdentity,
	})
	if err != nil {
		t.Fatalf("fixture error: supervisor.NewGateway: %v", err)
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			// The control path is the request target up to its query, exactly as the dispatcher takes it.
			if path, _, _ := strings.Cut(req.RequestURI, "?"); req.Method == http.MethodPost && path == "/internal/stop" {
				s.mu.Lock()
				s.posts++
				s.mu.Unlock()
			}
			if s.before != nil {
				s.before(req)
			}
			dispatcher.ServeHTTP(rw, req)
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(r.held)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		r.release()
		<-served
	})
}

// cmdStopTCheckRefusal checks the refusal of the row's own listener when no control token exists: the same single
// line on stdout and stderr, with one prefix and a final period, naming the public port. The process number is this
// test's own when the system resolves the listener and "unknown" when it does not; the row logs which it saw, and any
// other text fails.
func cmdStopTCheckRefusal(t *testing.T, r *cmdStopTRoot, out cmdStopTOutcome) {
	t.Helper()
	resolved := fmt.Sprintf(cmdStopTRefusal, r.port, strconv.Itoa(os.Getpid()))
	unresolved := fmt.Sprintf(cmdStopTRefusal, r.port, "unknown")
	switch out.stderr {
	case resolved:
		t.Logf("the system resolved the listener to this test's process")
	case unresolved:
		t.Logf("the system did not resolve the listener: the refusal names no process, which decides the routing but not the holder's discovery")
	default:
		t.Errorf("stderr = %q, want %q or, without a resolved holder, %q; another process number or a timed-out probe gives other text", out.stderr, resolved, unresolved)
	}
	if diff := gocmp.Diff(out.stderr, out.stdout); diff != "" {
		t.Errorf("stdout differs from stderr (-stderr +stdout), want the refusal on both streams:\n%s", diff)
	}
	if diff := gocmp.Diff(1, out.status); diff != "" {
		t.Errorf("exit status mismatch (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff([]string{"stop-owner-unknown/owner-unknown"}, r.events()); diff != "" {
		t.Errorf("journal mismatch (-want +got):\n%s", diff)
	}
	if !r.markerPresent() {
		t.Errorf("the stop marker is absent after a refused stop, want it written before the refusal")
	}
}

// cmdStopTCheckMarkerFailure checks the stop whose marker publication the row's directory refused: nothing on
// stdout, exactly the refused rename on stderr, exit status 1, no journal entry, and the directory left as it was.
func cmdStopTCheckMarkerFailure(t *testing.T, r *cmdStopTRoot, plant cmdStopTPlant, out cmdStopTOutcome) {
	t.Helper()
	if diff := gocmp.Diff("", out.stdout); diff != "" {
		t.Errorf("stdout mismatch (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(1, out.status); diff != "" {
		t.Errorf("exit status mismatch (-want +got):\n%s", diff)
	}
	if line := r.markerLine(); !line.MatchString(out.stderr) || strings.Count(out.stderr, "model-gateway: ") != 1 {
		t.Errorf("stderr = %q, want one line matching %s with exactly one \"model-gateway: \" prefix", out.stderr, line)
	}
	if got := r.events(); len(got) != 0 {
		t.Errorf("journal = %v after a failed marker publication, want nothing", got)
	}
	r.verifyPlant(plant)
}

// cmdStopTCheckUnconfirmed checks the fixed report after a proven self-stop: one line on stderr, nothing on stdout,
// exit status 1, and exactly one stop request although the listener kept the port bound for the retry window.
func cmdStopTCheckUnconfirmed(t *testing.T, s *cmdStopTSelfStop, out cmdStopTOutcome) {
	t.Helper()
	want := cmdStopTOutcome{status: 1, stderr: cmdStopTUnconfirmedLine}
	if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(cmdStopTOutcome{})); diff != "" {
		t.Errorf("stop outcome mismatch (-want +got):\n%s", diff)
	}
	if n := s.stopRequests(); n != 1 {
		t.Errorf("the supervisor got %d stop request(s), want exactly 1", n)
	}
}

func TestLifecycleCommandStreams(t *testing.T) { cmdStopTStreams(t) }

// cmdStopTStreams decides the stop command's streams, prefixes, final period and exit statuses.
func cmdStopTStreams(t *testing.T) {
	tests := map[string]struct {
		hold bool
		args []string
		run  func(t *testing.T, r *cmdStopTRoot, args []string)
	}{
		// Catches a successful stop that writes `stopped` elsewhere than the Log stream, adds a period or a prefix,
		// exits other than 0, rejects an unknown flag, or does not publish the stop marker.
		"success: nothing to stop prints stopped on stdout and ignores unknown flags": {
			args: []string{"--unknown", "value"},
			run: func(t *testing.T, r *cmdStopTRoot, args []string) {
				out := r.run(args...)
				want := cmdStopTOutcome{stdout: "stopped\n"}
				if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(cmdStopTOutcome{})); diff != "" {
					t.Errorf("stop outcome mismatch (-want +got):\n%s", diff)
				}
				if !r.markerPresent() {
					t.Errorf("the stop marker is absent after a complete stop, want it published")
				}
			},
		},
		// Catches `stopped` written to stdout under --json, where the Log stream is stderr.
		"success: with --json stopped goes to stderr and stdout stays empty": {
			args: []string{"--json"},
			run: func(t *testing.T, r *cmdStopTRoot, args []string) {
				out := r.run(args...)
				want := cmdStopTOutcome{stderr: "stopped\n"}
				if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(cmdStopTOutcome{})); diff != "" {
					t.Errorf("stop outcome mismatch (-want +got):\n%s", diff)
				}
			},
		},
		// Catches a refusal printed on one stream only, without its final period, with a doubled prefix, or without
		// its journal entry.
		"error: an unidentified holder is refused on stdout and stderr with one prefix and a final period": {
			hold: true,
			run: func(t *testing.T, r *cmdStopTRoot, args []string) {
				cmdStopTCheckRefusal(t, r, r.run(args...))
			},
		},
		// Catches a refusal routed through the Log stream instead of the Output stream: under --json it would reach
		// stderr twice and stdout not at all.
		"error: with --json the refusal still reaches stdout and stderr once each": {
			hold: true,
			args: []string{"--json"},
			run: func(t *testing.T, r *cmdStopTRoot, args []string) {
				cmdStopTCheckRefusal(t, r, r.run(args...))
			},
		},
		// Catches `stopped`, a success, a line on stdout, the line written twice, or a second stop request after a
		// proven and acknowledged self-stop.
		"error: a proven self-stop reports completion unconfirmed once on stderr": {
			hold: true,
			run: func(t *testing.T, r *cmdStopTRoot, args []string) {
				s := &cmdStopTSelfStop{}
				s.serve(r, r.token())
				cmdStopTCheckUnconfirmed(t, s, r.run(args...))
			},
		},
		// Catches `stopped` written to the Log stream, which is stderr under --json, after a proven self-stop.
		"error: with --json a proven self-stop still writes only the unconfirmed line": {
			hold: true,
			args: []string{"--json"},
			run: func(t *testing.T, r *cmdStopTRoot, args []string) {
				s := &cmdStopTSelfStop{}
				s.serve(r, r.token())
				cmdStopTCheckUnconfirmed(t, s, r.run(args...))
			},
		},
		// Catches a proven stop without an acknowledgment that the handler renders as a failure of its own, as a
		// refusal or as `stopped`, or that is requested again while the listener still answers.
		"error: an unacknowledged proven self-stop reports completion unconfirmed once on stderr": {
			hold: true,
			run: func(t *testing.T, r *cmdStopTRoot, args []string) {
				s := &cmdStopTSelfStop{abort: true}
				s.serve(r, r.token())
				cmdStopTCheckUnconfirmed(t, s, r.run(args...))
			},
		},
		// Catches a stop marker that cannot be published and is ignored, reported with another error, printed twice,
		// with two prefixes, or on stdout.
		"error: a stop marker that cannot be published is reported once on stderr": {
			run: func(t *testing.T, r *cmdStopTRoot, args []string) {
				plant := r.plantMarker()
				cmdStopTCheckMarkerFailure(t, r, plant, r.run(args...))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t, cmdStopTNewRoot(t, tt.hold), tt.args)
		})
	}
}

func TestFatalCommandReleasesLock(t *testing.T) { cmdStopTReleasesLock(t) }

// cmdStopTReleasesLock decides that a stop that fails or is refused held the lifecycle lock while it worked, where a
// fixture callback can look, and has released it by the time the command returns: one attempt to take it then
// succeeds.
func cmdStopTReleasesLock(t *testing.T) {
	// heldDuring records, from a fixture callback that runs while the command waits on it, whether the command held
	// the lifecycle lock; once records only the first look.
	type heldDuring struct {
		mu     sync.Mutex
		looked bool
		why    string
	}
	look := func(r *cmdStopTRoot, h *heldDuring) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.looked {
			return
		}
		h.looked = true
		h.why = r.lockHeldNow(r.t.Context())
	}
	requireHeld := func(t *testing.T, h *heldDuring) {
		t.Helper()
		h.mu.Lock()
		defer h.mu.Unlock()
		switch {
		case !h.looked:
			t.Errorf("inconclusive: the fixture never ran while the command was waiting on it, so the lock was not looked at")
		case h.why != "":
			t.Errorf("%s, want the command to hold it while it works", h.why)
		}
	}
	tests := map[string]struct {
		hold bool
		run  func(t *testing.T, r *cmdStopTRoot)
	}{
		// Catches a refusal returned from inside the lock without its release. The listener cannot prove this root's
		// token, so the refusal names the process its health reports, this test's own.
		"error: a refused stop leaves the lifecycle lock free": {hold: true, run: func(t *testing.T, r *cmdStopTRoot) {
			r.token()
			var held heldDuring
			s := &cmdStopTSelfStop{before: func(req *http.Request) {
				if req.URL.Path == "/internal/identity" {
					look(r, &held)
				}
			}}
			s.serve(r, r.otherToken())
			out := r.run()
			line := fmt.Sprintf(cmdStopTRefusal, r.port, strconv.Itoa(os.Getpid()))
			want := cmdStopTOutcome{status: 1, stdout: line, stderr: line}
			if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(cmdStopTOutcome{})); diff != "" {
				t.Errorf("stop outcome mismatch (-want +got):\n%s", diff)
			}
			if n := s.stopRequests(); n != 0 {
				t.Errorf("the unproven listener got %d stop request(s), want none", n)
			}
			requireHeld(t, &held)
			r.requireLockFree()
		}},
		// Catches a marker failure returned without the lock's release. No fixture runs while this command works, so
		// the row does not look at the lock during it.
		"error: a failed marker publication leaves the lifecycle lock free": {run: func(t *testing.T, r *cmdStopTRoot) {
			plant := r.plantMarker()
			cmdStopTCheckMarkerFailure(t, r, plant, r.run())
			r.requireLockFree()
			t.Logf("not decided by this row: it proves that the lifecycle lock is free after the command returned, not that the command held it during the marker failure")
		}},
		// Catches the fixed report after a proven self-stop returned without the lock's release.
		"error: a stop reported unconfirmed leaves the lifecycle lock free": {hold: true, run: func(t *testing.T, r *cmdStopTRoot) {
			var held heldDuring
			s := &cmdStopTSelfStop{onStop: func() { look(r, &held) }}
			s.serve(r, r.token())
			cmdStopTCheckUnconfirmed(t, s, r.run())
			requireHeld(t, &held)
			r.requireLockFree()
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t, cmdStopTNewRoot(t, tt.hold))
		})
	}
}
