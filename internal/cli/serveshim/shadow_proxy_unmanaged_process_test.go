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
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// Process ownership in these rows. No test code signals or probes a process by its number. A row starts one process,
// the supervisor: this test binary as the package's "supervisor" helper, which runs serveshim.Run. The gatewaytest
// launcher alone starts it, bounds it (hprTSupervisorLimit) and reaps it; the row asks it to stop through the fixture
// channel from the test function, before the test's context is cancelled. The supervisor starts the package's owned
// fixture worker, which ends when its liveness pipe reaches end of file; the kernel delivers that when the supervisor
// ends, however it ends. The installed proxy executable is an inert regular file without execute permission, so no
// process can be started from it: a supervisor that tries gets a refusal from the system and nothing runs.

const (
	// hprTSupervisorLimit is the guarded launcher's bound on one supervisor run, the largest it accepts.
	hprTSupervisorLimit = 30 * time.Second
	// hprTRecoveryInterval is the smallest recovery interval the configuration accepts, in milliseconds.
	hprTRecoveryInterval = "1000"
	// hprTRequestTimeout bounds the requests the holder serves and the health request.
	hprTRequestTimeout = 2 * time.Second
	// hprTMaxJournal bounds the lifecycle journal the test reads.
	hprTMaxJournal = 1 << 20
	// hprTMaxOutput bounds the supervisor output the test keeps for diagnostics; the rest is drained and dropped.
	hprTMaxOutput = 64 << 10
	// hprTJournalName is the lifecycle journal under <state>/logs.
	hprTJournalName = "lifecycle.jsonl"
	// hprTDecided is how many health requests must reach the holder before a row concludes. A recovery tick sends at
	// most two and a new tick starts only after the previous one finished, so the fifth arrival belongs to at least the
	// third tick: at least two decisions about the held port have completed.
	hprTDecided = 5
)

// hprTProxyEffects are the lifecycle events that an attempt, a start, a stop request or an exit of a proxy journals.
// An unmanaged supervisor makes none of them.
var hprTProxyEffects = []string{"proxy-recovery-started", "proxy-recovery-finished", "proxy-started", "proxy-stop-requested", "proxy-exit"}

// hprTValidPort reports whether port is one a row may use: a TCP port that is none of the reserved gateway ports.
func hprTValidPort(port int) bool {
	return port > 0 && port <= 65535 && port != 80 && port != 18764 && port != 18765
}

// hprTCapped keeps the first hprTMaxOutput bytes written to it and drops the rest, reporting every write as complete
// so that the writer is drained.
type hprTCapped struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *hprTCapped) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if room := hprTMaxOutput - c.buf.Len(); room > 0 {
		c.buf.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

func (c *hprTCapped) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// hprTSupervisor is the row's supervisor. launched is set only once the guarded launcher owns the process; finished
// is closed after the launcher reaped it.
type hprTSupervisor struct {
	launched bool
	// pid is the supervisor's process number; it is only compared, never addressed.
	pid int
	// port is the public port of its readiness line.
	port     int
	finished chan struct{}
	// result is read only after finished is closed.
	result         error
	stdout, stderr hprTCapped
	send           *os.File
}

// stop sends the fixture channel's shutdown message unless the supervisor already ended, and waits for the launcher
// to reap it. A supervisor that was never launched has nothing to stop.
func (s *hprTSupervisor) stop() {
	if !s.launched {
		return
	}
	select {
	case <-s.finished:
		return
	default:
	}
	_, _ = io.WriteString(s.send, fixtureStop)
	<-s.finished
}

// hprTRecord is the part of a lifecycle record these tests compare.
type hprTRecord struct {
	Event    string `json:"event"`
	PID      int    `json:"pid"`
	ExitCode *int   `json:"exitCode"`
}

// hprTRow is one row's fixtures: its home, the state root and the journal it created and holds from before the
// supervisor started, the port its holder keeps bound, and its supervisor.
type hprTRow struct {
	home, state string
	stateRoot   *os.Root
	journal     *os.File
	journalInfo fs.FileInfo
	proxyPort   int
	sup         hprTSupervisor
	tornDown    sync.Once
}

// hprTNewRow returns a row whose supervisor handle exists before anything can fail; the caller defers its teardown at
// once, then calls setup.
func hprTNewRow() *hprTRow {
	return &hprTRow{sup: hprTSupervisor{finished: make(chan struct{})}}
}

// setup creates the row's fixtures in a fresh temporary home: the state root, with logs/lifecycle.jsonl and the inert
// bin/claude-code-proxy, all created exclusively through the state root's handle, and a reserved ephemeral port,
// returned still bound.
func (r *hprTRow) setup(t *testing.T) net.Listener {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r.home, r.state = home, filepath.Join(home, "state")
	t.Cleanup(r.release)
	if err := os.Mkdir(r.state, 0o700); err != nil {
		t.Fatal(err)
	}
	if r.stateRoot, err = os.OpenRoot(r.state); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"logs", "bin"} {
		if err := r.stateRoot.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if r.journal, err = r.stateRoot.OpenFile(filepath.Join("logs", hprTJournalName), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600); err != nil {
		t.Fatal(err)
	}
	if r.journalInfo, err = r.journal.Stat(); err != nil {
		t.Fatal(err)
	}
	// The installed proxy: a regular file, so the executable counts as installed, without execute permission, so
	// nothing can run from it.
	inert, err := r.stateRoot.OpenFile(filepath.Join("bin", "claude-code-proxy"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(inert, "inert stand-in for the installed proxy; never executed\n"); err != nil {
		_ = inert.Close()
		t.Fatal(err)
	}
	if err := inert.Close(); err != nil {
		t.Fatal(err)
	}
	var lc net.ListenConfig
	ln, err := gatewaytest.NewEnv(home, nil, nil, nil).Listen(t.Context(), "tcp4", "127.0.0.1:0", lc.Listen)
	if err != nil {
		t.Fatal(err)
	}
	r.proxyPort = ln.Addr().(*net.TCPAddr).Port
	if !hprTValidPort(r.proxyPort) {
		_ = ln.Close()
		t.Fatalf("the system handed out the reserved port %d", r.proxyPort)
	}
	return ln
}

// release closes the row's descriptors after the row ended.
func (r *hprTRow) release() {
	if r.journal != nil {
		_ = r.journal.Close()
	}
	if r.stateRoot != nil {
		_ = r.stateRoot.Close()
	}
}

// start runs the row's supervisor in its home with the row's state root, proxy port and recovery interval plus extra,
// and the package's owned fixture worker, and returns once it printed a readiness line naming a valid port other than
// the proxy port.
func (r *hprTRow) start(t *testing.T, extra map[string]string) *hprTSupervisor {
	t.Helper()
	s := &r.sup
	overrides := map[string]string{
		"NODE_CHANNEL_FD": "4", "MODEL_GATEWAY_STARTUP_GENERATION": "fixture-generation", ownedWorkerKey: "1",
		"MODEL_GATEWAY_STATE_DIR":                  r.state,
		"CODEX_GATEWAY_PROXY_PORT":                 strconv.Itoa(r.proxyPort),
		"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": hprTRecoveryInterval,
	}
	maps.Copy(overrides, extra)
	env := gatewaytest.NewEnv(r.home, nil, nil, overrides)
	cmd, err := env.HelperCommand(t, "supervisor")
	if err != nil {
		t.Fatal(err)
	}
	ctl, send, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	s.send = send
	cmd.ExtraFiles = []*os.File{ctl} // The helper launcher inserts its checked directory before this descriptor.
	pr, pw := io.Pipe()
	cmd.Stdout = io.MultiWriter(&s.stdout, pw)
	cmd.Stderr = &s.stderr
	ready := make(chan int, 1)
	drained := make(chan struct{})
	var scanErr error // written before drained is closed
	go func() {
		defer close(drained)
		defer func() { _ = pr.Close() }()
		lines := bufio.NewScanner(pr)
		for lines.Scan() {
			if v, ok := strings.CutPrefix(lines.Text(), "model-gateway shim supervisor listening on 127.0.0.1:"); ok {
				if n, err := strconv.Atoi(v); err == nil {
					select {
					case ready <- n:
					default:
					}
				}
			}
		}
		scanErr = lines.Err()
		_, _ = io.Copy(io.Discard, pr)
	}()
	s.launched = true
	go func() {
		s.result = env.RunFixtureWithin(cmd, hprTSupervisorLimit)
		_ = pw.Close()
		close(s.finished)
	}()
	t.Cleanup(func() {
		<-s.finished
		<-drained
		_ = send.Close()
		_ = ctl.Close()
	})
	select {
	case s.port = <-ready:
	case <-s.finished:
		select {
		case s.port = <-ready:
		default:
			<-drained
			t.Fatalf("no readiness line: %v; reading stdout: %v; stdout=%s stderr=%s", s.result, scanErr, &s.stdout, &s.stderr)
		}
	}
	if !hprTValidPort(s.port) || s.port == r.proxyPort {
		t.Fatalf("the readiness line names port %d", s.port)
	}
	s.pid = cmd.Process.Pid
	return s
}

// teardown asks the supervisor to stop in order and waits for its launcher to reap it. It runs once, from the test
// function, before the test's context is cancelled.
func (r *hprTRow) teardown() {
	r.tornDown.Do(r.sup.stop)
}

// records reads the journal through the descriptor the row created before the supervisor started, after checking
// that its name still identifies that file. Every line must be a lifecycle record. While the supervisor runs, an
// unterminated last line is an append in progress and is left out; once it ended (ended true) it is malformed. The
// journal must begin with this supervisor's start, and once it ended, end with its orderly exit.
func (r *hprTRow) records(t *testing.T, ended bool) []hprTRecord {
	t.Helper()
	info, err := r.stateRoot.Lstat(filepath.Join("logs", hprTJournalName))
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(info, r.journalInfo) {
		t.Fatalf("the lifecycle journal is no longer the file the row created: %v", err)
	}
	buf := make([]byte, hprTMaxJournal+1)
	n, err := r.journal.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read the lifecycle journal: %v", err)
	}
	if n > hprTMaxJournal {
		t.Fatalf("the lifecycle journal is longer than %d bytes", hprTMaxJournal)
	}
	lines := bytes.Split(buf[:n], []byte("\n"))
	if last := lines[len(lines)-1]; len(last) > 0 && ended {
		t.Fatalf("the lifecycle journal ends in an unterminated line %q", last)
	}
	var out []hprTRecord
	for _, line := range lines[:len(lines)-1] {
		var rec hprTRecord
		if err := json.Unmarshal(line, &rec); err != nil || rec.Event == "" {
			t.Fatalf("lifecycle journal line %q is not a record: %v", line, err)
		}
		out = append(out, rec)
	}
	if len(out) == 0 || out[0].Event != "supervisor-started" || out[0].PID != r.sup.pid {
		t.Fatalf("the lifecycle journal does not begin with this supervisor's start (pid %d): %+v", r.sup.pid, out)
	}
	if ended {
		last := out[len(out)-1]
		if last.Event != "supervisor-exit" || last.PID != r.sup.pid || last.ExitCode == nil || *last.ExitCode != 0 {
			t.Fatalf("the lifecycle journal does not end with this supervisor's orderly exit: %+v", last)
		}
	}
	return out
}

// absent fails the test unless name is absent from the state root, looked up through the handle the row holds. Only
// "no such file" proves absence; any other error fails the observation.
func (r *hprTRow) absent(t *testing.T, name string) {
	t.Helper()
	_, err := r.stateRoot.Lstat(name)
	switch {
	case err == nil:
		t.Errorf("%s exists in the state root", name)
	case !errors.Is(err, fs.ErrNotExist):
		t.Errorf("cannot tell whether %s exists: %v", name, err)
	}
}

// hprTHolder is the row's own listener on the proxy port, bound before the supervisor starts and kept until the row
// ends. It answers every health request with one status and counts the requests as they arrive.
type hprTHolder struct {
	probes atomic.Int64
}

// hprTServeHolder serves ln until the row ends; its cleanup, which runs after the row's teardown, closes the server
// and joins its goroutine.
func hprTServeHolder(t *testing.T, ln net.Listener, status int) *hprTHolder {
	t.Helper()
	h := &hprTHolder{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		h.probes.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"ok":%t}`, status == http.StatusOK)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: hprTRequestTimeout}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("close the port holder: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("port holder: %v", err)
		}
	})
	return h
}

// hprTWaitUntil polls check every 50 ms until it reports true, and fails the test with what when it has not by the
// ceiling or when the supervisor ended first, adding what each detail reports. check runs once more after the ceiling
// passed, so a condition that holds by then is not failed for its timing.
func hprTWaitUntil(t *testing.T, s *hprTSupervisor, ceiling time.Duration, what string, check func() bool, detail ...func() string) {
	t.Helper()
	deadline := time.Now().Add(ceiling)
	for {
		if check() {
			return
		}
		if time.Now().After(deadline) {
			for _, d := range detail {
				what += "; " + d()
			}
			t.Fatalf("%s: not within %v", what, ceiling)
		}
		select {
		case <-s.finished:
			if check() {
				return
			}
			t.Fatalf("%s: the supervisor ended first: %v; stdout=%s stderr=%s", what, s.result, &s.stdout, &s.stderr)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// hprTNoEffects fails the test when records hold a proxy effect.
func hprTNoEffects(t *testing.T, records []hprTRecord, when string) {
	t.Helper()
	var effects []string
	for _, rec := range records {
		if slices.Contains(hprTProxyEffects, rec.Event) {
			effects = append(effects, rec.Event)
		}
	}
	if diff := gocmp.Diff([]string(nil), effects); diff != "" {
		t.Errorf("proxy lifecycle records of a shadow supervisor %s (-want +got):\n%s", when, diff)
	}
}

// TestShadowProxyUnmanaged decides that a supervisor in shadow mode (MODEL_GATEWAY_SHADOW=1) with a nonzero proxy port
// and the proxy executable installed in its state root leaves a holder of the port alone, whether the holder fails or
// answers the probe: no attempt, start, stop request or exit is journaled and no proxy record is published, while the
// supervisor runs and after its orderly stop. Each row waits for hprTDecided probes, so at least two of the
// supervisor's recovery decisions about the held port have completed. A free port, a holder named by a full record of
// the state root, and a launch that journals nothing are not decided here: these fixtures can witness none of them.
func TestShadowProxyUnmanaged(t *testing.T) {
	tests := map[string]struct {
		// status is what the holder answers every models request with.
		status int
	}{
		// Catches a supervisor that manages the proxy in shadow mode: its tick finds a live holder that fails the
		// probe twice and journals a recovery attempt on it.
		"success: a holder that fails the probe is left alone": {status: http.StatusServiceUnavailable},
		// Catches a supervisor in shadow mode that adopts a holder that answers: it publishes a proxy record for the
		// holder while it runs.
		"success: a holder that answers the probe is left alone": {status: http.StatusOK},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := hprTNewRow()
			defer r.teardown()
			ln := r.setup(t)
			holder := hprTServeHolder(t, ln, tt.status)
			s := r.start(t, map[string]string{"MODEL_GATEWAY_SHADOW": "1"})

			hprTWaitUntil(t, s, 15*time.Second, "the supervisor's recovery decided about the held port twice", func() bool {
				return holder.probes.Load() >= hprTDecided
			}, func() string { return fmt.Sprintf("%d health requests seen", holder.probes.Load()) })
			hprTNoEffects(t, r.records(t, false), "while it runs")
			r.absent(t, "proxy.pid.json")
			r.absent(t, "proxy.pid")

			r.teardown()
			if s.result != nil {
				t.Errorf("orderly stop: %v; stderr=%s", s.result, &s.stderr)
			}
			hprTNoEffects(t, r.records(t, true), "after its stop")
			r.absent(t, "proxy.pid.json")
			r.absent(t, "proxy.pid")
		})
	}
}
