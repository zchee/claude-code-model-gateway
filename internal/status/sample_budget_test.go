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

package status

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

// These rows build the inputs of one status sample from a call, as Read does, and replace only the sources of
// ownership evidence: the authority's Processes for the classification of the public port and the reader's Processes
// for the identity sample of the recorded supervisor. The budget of both stays with the authority the status inputs
// built, so what the rows decide is the probe that the status call gave that authority. Nothing here reads the native
// process tables or starts a child process: an auth status command is replaced too where a proxy file exists. Every
// listener a row talks to is the row's own, on an ephemeral loopback port, created outside any fake-clock bubble and
// joined before the row ends.
//
// The rows that need a supervisor record live in a file built only where records work (Linux and macOS); these rows
// need none and build everywhere.

const (
	// statusBudgetTVariable is the documented variable that configures the ownership probe budget.
	statusBudgetTVariable = "CODEX_GATEWAY_PROBE_TIMEOUT_MS"
	// statusBudgetTAmbientShort is a value put in the test process's own environment for the same variable. A sample
	// that reads the process environment instead of the call's lookup shows a 7 ms budget, which ends before any
	// scripted answer of the deadline rows.
	statusBudgetTAmbientShort = "7"
	// statusBudgetTAmbientLong is the value put in the process environment by the late-evidence rows: 100 ms is later
	// than every late answer they script, so a sample that reads it accepts the late answer.
	statusBudgetTAmbientLong = "100"
	// statusBudgetTVersion is the installed version every fixture call reports.
	statusBudgetTVersion = "1.2.3"
	// statusBudgetTPublicPort is the public port of the rows whose evidence is scripted; nothing listens there for
	// them, since the classification never reaches the native probe.
	statusBudgetTPublicPort = uint16(18764)
	// statusBudgetTQueryLimit aborts an implementation that keeps querying: no correct classification comes near it.
	statusBudgetTQueryLimit = 100
	// statusBudgetTWatchdog bounds, on the real clock, how long a row may keep its own loopback peer in use; its expiry
	// stops the test binary while the peer still holds its listener. It proves nothing about the product.
	statusBudgetTWatchdog = 10 * time.Second
	// statusBudgetTJoinBound bounds a fixture's whole teardown on the real clock; its expiry stops the test binary.
	statusBudgetTJoinBound = 10 * time.Second
)

// statusBudgetTDefault is the budget of an unconfigured probe on the platform the test runs on: 8000 ms on Windows
// and 2000 ms everywhere else.
func statusBudgetTDefault() time.Duration {
	if runtime.GOOS == "windows" {
		return 8 * time.Second
	}
	return 2 * time.Second
}

// statusBudgetTAbort stops the test binary from a goroutine of its own and never returns, so that no later row runs
// while work a row started is still running.
func statusBudgetTAbort(why string) {
	go func() { panic("status probe budget rows: " + why) }()
	select {}
}

// statusBudgetTTeardown is a real-clock hard bound on one fixture's whole teardown, armed before its first stage. Its
// expiry stops the test binary and names the fixture and the stage that had not finished; it reads only an atomic, so
// a stalled stage cannot keep it from stopping the binary.
type statusBudgetTTeardown struct {
	what  string
	stage atomic.Pointer[string]
	timer *time.Timer
}

// statusBudgetTArmTeardown arms the bound of what's teardown, whose first stage is first.
func statusBudgetTArmTeardown(what, first string) *statusBudgetTTeardown {
	b := &statusBudgetTTeardown{what: what}
	b.stage.Store(&first)
	b.timer = time.AfterFunc(statusBudgetTJoinBound, func() {
		statusBudgetTAbort(fmt.Sprintf("the teardown of %s did not finish within %v; unfinished stage: %s", what, statusBudgetTJoinBound, *b.stage.Load()))
	})
	return b
}

// enter records the stage the teardown is about to run.
func (b *statusBudgetTTeardown) enter(stage string) { b.stage.Store(&stage) }

// done ends the bound after every stage finished. A Stop that reports false is an expiry, even when the callback has
// not started yet, and stops the test binary too, so no teardown counts as finished after its bound.
func (b *statusBudgetTTeardown) done() {
	if !b.timer.Stop() {
		statusBudgetTAbort(fmt.Sprintf("the teardown of %s finished only after its %v bound expired", b.what, statusBudgetTJoinBound))
	}
}

// statusBudgetTBuffer is an output stream that the unit may write from more than one goroutine.
type statusBudgetTBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *statusBudgetTBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *statusBudgetTBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// take returns what was written and empties the buffer.
func (b *statusBudgetTBuffer) take() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.buf.String()
	b.buf.Reset()
	return s
}

// statusBudgetTFixture is one row's own home, project directory, state root, configuration and streams. The paths
// are resolved through symbolic links, so that the state root the inputs name is the one a record is written for.
// The configuration lookup counts how often the probe budget variable was asked for.
type statusBudgetTFixture struct {
	root, home, project, state string
	// env is the call's configuration and environment; the paths read their home from it too. A call takes a copy
	// when it is made.
	env map[string]string
	// noLookup gives the call no configuration lookup at all; the paths still read env.
	noLookup bool
	// budgetReads counts the lookups of statusBudgetTVariable.
	budgetReads       atomic.Int64
	log, output, errs statusBudgetTBuffer
}

func statusBudgetTNewFixture(t *testing.T) *statusBudgetTFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve the fixture's temporary directory: %v", err)
	}
	f := &statusBudgetTFixture{root: root, home: filepath.Join(root, "home"), project: filepath.Join(root, "project")}
	f.state = filepath.Join(f.home, ".claude", "model-gateway")
	for _, dir := range []string{f.project, f.state} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("create the fixture directory %s: %v", dir, err)
		}
	}
	f.env = map[string]string{"HOME": f.home, "USERPROFILE": f.home}
	return f
}

// call returns the invocation the status sample is built from, over a copy of the fixture's configuration.
func (f *statusBudgetTFixture) call() cmdctx.Call {
	env := maps.Clone(f.env)
	lookupEnv := func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}
	var lookup func(string) (string, bool)
	if !f.noLookup {
		lookup = func(name string) (string, bool) {
			if name == statusBudgetTVariable {
				f.budgetReads.Add(1)
			}
			return lookupEnv(name)
		}
	}
	cwd := func() (string, error) { return f.project, nil }
	noHome := func() (string, error) { return "", errors.New("the fixture's home comes only from its environment") }
	return cmdctx.Call{
		Paths:  paths.New(lookupEnv, noHome, cwd),
		Lookup: lookup,
		Environ: func() []string {
			environ := make([]string, 0, len(env))
			for _, name := range slices.Sorted(maps.Keys(env)) {
				environ = append(environ, name+"="+env[name])
			}
			return environ
		},
		Executable: func() (string, error) { return filepath.Join(f.root, "bin", "model-gateway"), nil },
		Version:    func() string { return statusBudgetTVersion },
		Cwd:        cwd,
		Stdin:      strings.NewReader(""),
		ReadInput:  func(context.Context) ([]byte, error) { return nil, errors.New("status reads no input") },
		Streams:    argscan.Streams{Log: &f.log, Output: &f.output, Error: &f.errs},
	}
}

// statusBudgetTInputs builds the sample's inputs from the fixture's call, or fails the row.
func statusBudgetTInputs(t *testing.T, f *statusBudgetTFixture) inputs {
	t.Helper()
	in, err := sampleInputs(f.call())
	if err != nil {
		t.Fatalf("sampleInputs() error = %v, want nil", err)
	}
	return in
}

// statusBudgetTCallerKey marks the caller's context, so that an evidence call can tell whether its context derives
// from the caller's.
type statusBudgetTCallerKey struct{}

// statusBudgetTHold makes the first evidence call it is given publish its context and entry, and, when release is
// set, wait for release whatever its context says, as a native read that cannot be interrupted would.
type statusBudgetTHold struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	// ctx is the context of the held call; it is set before entered is closed.
	ctx context.Context
}

func statusBudgetTNewHold(held bool) *statusBudgetTHold {
	h := &statusBudgetTHold{entered: make(chan struct{})}
	if held {
		h.release = make(chan struct{})
	}
	return h
}

// enter publishes ctx and, for a held call, waits for the release.
func (h *statusBudgetTHold) enter(ctx context.Context) {
	h.ctx = ctx
	close(h.entered)
	if h.release != nil {
		<-h.release
	}
}

// free releases the held call; it may run more than once.
func (h *statusBudgetTHold) free() {
	if h.release != nil {
		h.once.Do(func() { close(h.release) })
	}
}

// statusBudgetTAnswer is one scripted listener answer, given after delay has passed on the caller's goroutine.
type statusBudgetTAnswer struct {
	delay    time.Duration
	listener procinfo.Listener
	err      error
}

// statusBudgetTQuery is what one listener query was asked under: when it came and when its answer was returned, for
// which port, its context's deadline, and whether that context derives from the caller's.
type statusBudgetTQuery struct {
	at, returned time.Time
	port         uint16
	deadline     time.Time
	hasDeadline  bool
	fromCaller   bool
}

// statusBudgetTPort is the classification's evidence. It answers listener queries from a script and records the
// context of each; it is never asked for an identity, a table or an existence check, since no scripted answer names
// a holder. When hold is set, query number holdAt (the first when holdAt is zero) is handed to it before its answer.
type statusBudgetTPort struct {
	mu sync.Mutex
	// answers holds the answer of each query in order; the last one repeats.
	answers    []statusBudgetTAnswer
	hold       *statusBudgetTHold
	holdAt     int
	queries    []statusBudgetTQuery
	unexpected []string
}

func (e *statusBudgetTPort) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	deadline, ok := ctx.Deadline()
	e.mu.Lock()
	e.queries = append(e.queries, statusBudgetTQuery{at: time.Now(), port: port, deadline: deadline, hasDeadline: ok, fromCaller: ctx.Value(statusBudgetTCallerKey{}) != nil})
	n := len(e.queries)
	answer := e.answers[min(n-1, len(e.answers)-1)]
	hold, holdAt := e.hold, max(e.holdAt, 1)
	e.mu.Unlock()
	if n > statusBudgetTQueryLimit {
		panic(fmt.Sprintf("more than %d listener queries; the classification does not converge", statusBudgetTQueryLimit))
	}
	if hold != nil && n == holdAt {
		hold.enter(ctx)
	}
	if answer.delay > 0 {
		time.Sleep(answer.delay)
	}
	e.mu.Lock()
	e.queries[n-1].returned = time.Now()
	e.mu.Unlock()
	return answer.listener, answer.err
}

func (e *statusBudgetTPort) Identity(_ context.Context, pid int) (procinfo.Identity, error) {
	e.note(fmt.Sprintf("identity %d", pid))
	return procinfo.Identity{}, fmt.Errorf("%w: no identity is scripted for the classification", procinfo.ErrUnknown)
}

func (e *statusBudgetTPort) Table(context.Context) (map[int]procinfo.Identity, error) {
	e.note("table")
	return nil, fmt.Errorf("%w: no table is scripted for the classification", procinfo.ErrUnknown)
}

func (e *statusBudgetTPort) Alive(_ context.Context, pid int) (bool, error) {
	e.note(fmt.Sprintf("alive %d", pid))
	return false, fmt.Errorf("%w: no existence check is scripted for the classification", procinfo.ErrUnknown)
}

func (e *statusBudgetTPort) note(call string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.unexpected = append(e.unexpected, call)
}

func (e *statusBudgetTPort) recorded() (queries []statusBudgetTQuery, unexpected []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.queries), slices.Clone(e.unexpected)
}

// statusBudgetTSampled is one identity sample of the recorded supervisor: when it was asked and when it answered,
// its deadline, and whether its context derives from the caller's.
type statusBudgetTSampled struct {
	pid             int
	entry, answered time.Time
	deadline        time.Time
	hasDeadline     bool
	fromCaller      bool
}

// statusBudgetTSampler is the reader's sampler of the recorded supervisor. It answers after delay, on the caller's
// goroutine, whatever its context says meanwhile, as a native read that cannot be interrupted would. When hold is
// set, the first sample is handed to it before its answer.
type statusBudgetTSampler struct {
	mu         sync.Mutex
	delay      time.Duration
	id         procinfo.Identity
	err        error
	hold       *statusBudgetTHold
	samples    []statusBudgetTSampled
	unexpected []string
}

func (s *statusBudgetTSampler) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	deadline, ok := ctx.Deadline()
	s.mu.Lock()
	s.samples = append(s.samples, statusBudgetTSampled{pid: pid, entry: time.Now(), deadline: deadline, hasDeadline: ok, fromCaller: ctx.Value(statusBudgetTCallerKey{}) != nil})
	n := len(s.samples)
	delay, id, err, hold := s.delay, s.id, s.err, s.hold
	s.mu.Unlock()
	if hold != nil && n == 1 {
		hold.enter(ctx)
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	s.mu.Lock()
	s.samples[n-1].answered = time.Now()
	s.mu.Unlock()
	return id, err
}

func (s *statusBudgetTSampler) Table(context.Context) (map[int]procinfo.Identity, error) {
	s.note("table")
	return nil, fmt.Errorf("%w: the reader reads no table", procinfo.ErrUnknown)
}

func (s *statusBudgetTSampler) Alive(_ context.Context, pid int) (bool, error) {
	s.note(fmt.Sprintf("alive %d", pid))
	return false, fmt.Errorf("%w: the reader checks no existence", procinfo.ErrUnknown)
}

func (s *statusBudgetTSampler) ListenerEvidence(_ context.Context, port uint16) (procinfo.Listener, error) {
	s.note(fmt.Sprintf("listener %d", port))
	return procinfo.Listener{State: procinfo.ListenerUnknown}, fmt.Errorf("%w: the reader queries no listener", procinfo.ErrUnknown)
}

func (s *statusBudgetTSampler) note(call string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unexpected = append(s.unexpected, call)
}

func (s *statusBudgetTSampler) recorded() (samples []statusBudgetTSampled, unexpected []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.samples), slices.Clone(s.unexpected)
}

// statusBudgetTPeer is a loopback listener the row owns, on an ephemeral port, created on the real clock outside any
// bubble. It accepts every connection and closes it at once without reading, so a health exchange with it ends
// without a document and nothing else on the machine is asked. A real-clock watchdog, armed at creation, stops the
// test binary if the row has not finished with the peer in time; it never releases the listener, so no late dial of
// the row can reach a port someone else has since taken.
type statusBudgetTPeer struct {
	port     string
	ln       net.Listener
	accepted atomic.Int64
	watchdog *time.Timer
	done     chan struct{}
	once     sync.Once
}

func statusBudgetTClosingPeer(t *testing.T) *statusBudgetTPeer {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on a loopback port: %v", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		t.Fatalf("listener address %v is not TCP", ln.Addr())
	}
	p := &statusBudgetTPeer{port: strconv.Itoa(addr.Port), ln: ln, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			p.accepted.Add(1)
			_ = conn.Close()
		}
	}()
	p.watchdog = time.AfterFunc(statusBudgetTWatchdog, func() {
		statusBudgetTAbort(fmt.Sprintf("the loopback peer :%s was still in use %v after it was created; a health exchange with it did not end", p.port, statusBudgetTWatchdog))
	})
	t.Cleanup(func() { p.finish(t) })
	return p
}

// finish runs once the row's sample and its bubble have returned. It stops the watchdog; a Stop that reports false is
// an expiry, even when the callback has not started yet, and stops the test binary with the listener still held.
// Otherwise it arms the teardown bound, closes the listener, joins its accept loop and only then returns how many
// connections the peer accepted. It may run more than once.
func (p *statusBudgetTPeer) finish(t *testing.T) int64 {
	t.Helper()
	p.once.Do(func() {
		if !p.watchdog.Stop() {
			statusBudgetTAbort(fmt.Sprintf("the watchdog of the loopback peer :%s expired before its row finished with it", p.port))
		}
		bound := statusBudgetTArmTeardown("the loopback peer :"+p.port, "close the listener")
		if err := p.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close the loopback peer :%s: %v", p.port, err)
		}
		bound.enter("join the accept loop")
		<-p.done
		bound.done()
	})
	return p.accepted.Load()
}

// statusBudgetTServer is an HTTP listener the row owns on an ephemeral loopback port. It counts every request by
// path and notes when it began writing its answer to its path. Its teardown joins the accept loop and every
// connection it accepted, the handlers included. A count read after the unit returned covers only the requests the
// server had read by then.
type statusBudgetTServer struct {
	port string
	srv  *http.Server
	// stop ends every handler that is still waiting.
	stop    chan struct{}
	served  chan struct{}
	mu      sync.Mutex
	paths   map[string]int
	started time.Time
	open    int
	closing bool
	drained chan struct{}
	once    sync.Once
}

// statusBudgetTServe starts a server that answers path with body and every other path with 404. Before it answers
// path, gate, when set, is waited for; delay then passes on the real clock. A request whose connection ends, or a
// teardown, ends the wait without an answer.
func statusBudgetTServe(t *testing.T, path, body string, gate <-chan struct{}, delay time.Duration) *statusBudgetTServer {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on a loopback port: %v", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		t.Fatalf("listener address %v is not TCP", ln.Addr())
	}
	s := &statusBudgetTServer{port: strconv.Itoa(addr.Port), stop: make(chan struct{}), served: make(chan struct{}), paths: map[string]int{}, drained: make(chan struct{})}
	s.srv = &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.mu.Lock()
			s.paths[r.URL.Path]++
			s.mu.Unlock()
			if r.URL.Path != path {
				http.NotFound(w, r)
				return
			}
			if gate != nil {
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				case <-s.stop:
					return
				}
			}
			if delay > 0 {
				timer := time.NewTimer(delay)
				defer timer.Stop()
				select {
				case <-timer.C:
				case <-r.Context().Done():
					return
				case <-s.stop:
					return
				}
			}
			s.mu.Lock()
			s.started = time.Now()
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, body)
		}),
		ReadHeaderTimeout: 10 * time.Second,
		ConnState: func(_ net.Conn, state http.ConnState) {
			s.mu.Lock()
			defer s.mu.Unlock()
			switch state {
			case http.StateNew:
				s.open++
			case http.StateClosed, http.StateHijacked:
				s.open--
				if s.closing && s.open == 0 {
					close(s.drained)
				}
			}
		},
	}
	go func() {
		defer close(s.served)
		if err := s.srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("serve the loopback server :%s: %v", s.port, err)
		}
	}()
	t.Cleanup(func() { s.finish(t) })
	return s
}

// finish ends every waiting handler, shuts the server down, joins its accept loop and waits until every connection
// it accepted has closed. One hard bound, armed before any of it, covers the whole teardown, the graceful shutdown's
// own shorter limit included; the teardown counts as finished only when the bound was stopped before its expiry. It
// may run more than once.
func (s *statusBudgetTServer) finish(t *testing.T) {
	t.Helper()
	s.once.Do(func() {
		bound := statusBudgetTArmTeardown("the loopback server :"+s.port, "end the waiting handlers")
		close(s.stop)
		bound.enter("shut the server down")
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), statusBudgetTJoinBound/2)
		err := s.srv.Shutdown(ctx)
		cancel()
		if err != nil {
			t.Errorf("shut the loopback server :%s down: %v", s.port, err)
			bound.enter("close the server after its graceful shutdown failed")
			if err := s.srv.Close(); err != nil {
				t.Errorf("close the loopback server :%s: %v", s.port, err)
			}
		}
		bound.enter("join the accept loop")
		<-s.served
		// The accept loop, which counted every connection, has ended; wait for the last connection to close.
		bound.enter("wait for every accepted connection to close")
		s.mu.Lock()
		s.closing = true
		if s.open == 0 {
			close(s.drained)
		}
		s.mu.Unlock()
		<-s.drained
		bound.done()
	})
}

// requests returns a copy of the request counts by path.
func (s *statusBudgetTServer) requests() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.paths)
}

// answerStarted returns when the server began writing its answer to its path, or the zero time. It says nothing
// about whether the client received the answer.
func (s *statusBudgetTServer) answerStarted() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started
}

// statusBudgetTWorld is one row's call, the inputs built from it, and the two evidence sources put in their place.
type statusBudgetTWorld struct {
	f       *statusBudgetTFixture
	in      inputs
	port    *statusBudgetTPort
	sampler *statusBudgetTSampler
}

// statusBudgetTScriptedFixture is a fixture whose probe budget setting is value, or absent when value is nil, whose
// public port is statusBudgetTPublicPort and whose listing and proxy ports are peer, the row's own loopback listener.
// No proxy file is placed, so the readiness half asks nothing of the proxy port.
func statusBudgetTScriptedFixture(t *testing.T, value *string, peer string) *statusBudgetTFixture {
	t.Helper()
	f := statusBudgetTNewFixture(t)
	f.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(int(statusBudgetTPublicPort))
	f.env["CODEX_GATEWAY_WORKER_PORT"] = peer
	f.env["CODEX_GATEWAY_PROXY_PORT"] = peer
	if value != nil {
		f.env[statusBudgetTVariable] = *value
	}
	return f
}

// statusBudgetTNewWorld builds the inputs of a statusBudgetTScriptedFixture call. The classification's evidence
// answers from answers; the recorded supervisor's sampler answers as the row sets it.
func statusBudgetTNewWorld(t *testing.T, value *string, peer string, answers ...statusBudgetTAnswer) *statusBudgetTWorld {
	t.Helper()
	return statusBudgetTWorldOf(t, statusBudgetTScriptedFixture(t, value, peer), answers...)
}

// statusBudgetTWorldOf builds the inputs of f's call and puts the scripted evidence sources in place of the native
// ones; the authority's probe stays the one the inputs built.
func statusBudgetTWorldOf(t *testing.T, f *statusBudgetTFixture, answers ...statusBudgetTAnswer) *statusBudgetTWorld {
	t.Helper()
	w := &statusBudgetTWorld{f: f, port: &statusBudgetTPort{answers: answers}, sampler: &statusBudgetTSampler{}}
	w.in = statusBudgetTInputs(t, f)
	w.in.shim.Authority.Processes = w.port
	w.in.shim.Processes = w.sampler
	return w
}

// statusBudgetTResult is what one sample returned, or its panic.
type statusBudgetTResult struct {
	snapshot Snapshot
	err      error
	panicked any
}

// statusBudgetTSample runs the sample and keeps a panic for the row instead of failing the package.
func statusBudgetTSample(ctx context.Context, in inputs) (r statusBudgetTResult) {
	defer func() { r.panicked = recover() }()
	r.snapshot, r.err = in.sample(ctx)
	return r
}

// statusBudgetTCaller returns the row's caller context, marked so that evidence calls can tell it, with a deadline
// parent after entry when parent is positive.
func statusBudgetTCaller(t *testing.T, name string, entry time.Time, parent time.Duration) context.Context {
	t.Helper()
	ctx := context.WithValue(t.Context(), statusBudgetTCallerKey{}, name)
	if parent > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, entry.Add(parent))
		t.Cleanup(cancel)
	}
	return ctx
}

// statusBudgetTZeroDiff compares a snapshot with the zero snapshot, every field included.
func statusBudgetTZeroDiff(s Snapshot) string {
	return gocmp.Diff(Snapshot{}, s, gocmp.Exporter(func(reflect.Type) bool { return true }))
}

// statusBudgetTShimView is what these rows decide of a sampled shim reading.
type statusBudgetTShimView struct {
	State shimstate.State
	PID   int
	Since string
	Class ownership.Class
	Cause string
}

func statusBudgetTViewOf(s shimstate.Shim) statusBudgetTShimView {
	return statusBudgetTShimView{State: s.State, PID: s.PID, Since: s.Since, Class: s.Owner.Class, Cause: s.Owner.Cause}
}

// statusBudgetTInputsView is what the inputs of one status sample carry for the ownership probe budget.
type statusBudgetTInputsView struct {
	// ProbeSet reports whether the authority has a probe of its own rather than the shared default.
	ProbeSet bool
	// ProbeBudget is that probe's budget, or zero when there is none.
	ProbeBudget time.Duration
	// NativeBudget is the budget every consumer of the authority uses.
	NativeBudget time.Duration
	// AuthorityProcesses and ReaderProcesses report evidence overrides; the status inputs set neither.
	AuthorityProcesses bool
	ReaderProcesses    bool
}

func statusBudgetTViewInputs(in inputs) statusBudgetTInputsView {
	a := in.shim.Authority
	v := statusBudgetTInputsView{
		ProbeSet:           a.Probe != nil,
		NativeBudget:       a.NativeProbe().Timeout(),
		AuthorityProcesses: a.Processes != nil,
		ReaderProcesses:    in.shim.Processes != nil,
	}
	if a.Probe != nil {
		v.ProbeBudget = a.Probe.Timeout()
	}
	return v
}

// statusBudgetTCheckPeer finishes the row's loopback peer and requires that it accepted want connections: one for
// each health exchange the sample started. The count is read after the peer's accept loop was joined, and an
// exchange with the peer ends only once the peer closed the connection, so the count covers every exchange.
func statusBudgetTCheckPeer(t *testing.T, peer *statusBudgetTPeer, want int64) {
	t.Helper()
	if got := peer.finish(t); got != want {
		t.Errorf("the row's loopback peer :%s accepted %d connections; want %d health exchanges", peer.port, got, want)
	}
}

// TestStatusProbeBudgetInputs decides the probe the status inputs give the ownership authority: one constructed
// probe that reads the call's own configuration, whatever the test process's environment says. A configured value is
// the budget; no lookup, a missing value, an empty one, zero and NaN select the platform default (8 s on Windows,
// 2 s elsewhere) through that same probe. The status inputs replace no evidence: both the classification and the
// reader's identity sample use the authority's probe.
func TestStatusProbeBudgetInputs(t *testing.T) {
	tests := map[string]struct {
		// noLookup gives the call no configuration lookup.
		noLookup bool
		// value is the call's setting; nil leaves it absent.
		value *string
		// want is the budget; zero is the platform default.
		want time.Duration
	}{
		// Catches inputs that leave the authority on the shared default probe, that put the configured probe in
		// Processes only (which replaces the evidence and keeps the default budget) or in Processes beside Probe, and
		// that read the process environment, which says 7 ms.
		"error: the call's configured budget reaches the authority's own probe": {value: new("40"), want: 40 * time.Millisecond},
		// Catches the same with a value that is neither 40 nor the default, so that neither can be hard-coded.
		"error: another configured budget reaches the authority's own probe": {value: new("1250"), want: 1250 * time.Millisecond},
		// Catches inputs that fall back to the process environment, or to no probe of their own, without a lookup.
		"error: a call without a lookup gives the authority's own probe the platform default": {noLookup: true},
		// Catches inputs that read a missing setting from the process environment, or keep the shared default probe.
		"error: a missing setting gives the authority's own probe the platform default": {},
		// Catches an empty setting read as zero milliseconds or from the process environment.
		"error: an empty setting gives the authority's own probe the platform default": {value: new("")},
		// Catches a zero setting taken as a zero budget.
		"error: a zero setting gives the authority's own probe the platform default": {value: new("0")},
		// Catches a NaN setting taken as a zero budget or from the process environment.
		"error: a NaN setting gives the authority's own probe the platform default": {value: new("NaN")},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientShort)
			want := tt.want
			if want == 0 {
				want = statusBudgetTDefault()
			}
			f := statusBudgetTNewFixture(t)
			f.noLookup = tt.noLookup
			if tt.value != nil {
				f.env[statusBudgetTVariable] = *tt.value
			}
			got := statusBudgetTViewInputs(statusBudgetTInputs(t, f))
			if diff := gocmp.Diff(statusBudgetTInputsView{ProbeSet: true, ProbeBudget: want, NativeBudget: want}, got); diff != "" {
				t.Errorf("the status inputs' ownership probe (-want +got):\n%s", diff)
			}
		})
	}
}

// TestStatusProbeBudgetReadAtConsumption decides that the status inputs keep the call's lookup in the probe and read
// the budget from it each time the budget is consumed, not once when the inputs are built and not once for every
// call: building the inputs of two calls reads neither call's setting, and each probe then shows its own call's value
// and reads it again on every consumption.
func TestStatusProbeBudgetReadAtConsumption(t *testing.T) {
	tests := map[string]struct {
		first, second string
		want          [2]time.Duration
	}{
		// Catches a budget parsed while the inputs are built, and one probe or duration kept for every call after the
		// first.
		"error: each call's probe reads its own setting when its budget is consumed": {first: "40", second: "70", want: [2]time.Duration{40 * time.Millisecond, 70 * time.Millisecond}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientShort)
			fixtures := [2]*statusBudgetTFixture{statusBudgetTNewFixture(t), statusBudgetTNewFixture(t)}
			fixtures[0].env[statusBudgetTVariable] = tt.first
			fixtures[1].env[statusBudgetTVariable] = tt.second
			built := [2]inputs{statusBudgetTInputs(t, fixtures[0]), statusBudgetTInputs(t, fixtures[1])}
			for i, f := range fixtures {
				if n := f.budgetReads.Load(); n != 0 {
					t.Errorf("building the inputs of call %d read %s %d times; want 0, the budget is read when it is consumed", i+1, statusBudgetTVariable, n)
				}
			}
			for i, in := range built {
				probe := in.shim.Authority.Probe
				if probe == nil {
					t.Errorf("the inputs of call %d give the authority no probe of its own; its budget is the shared default %v", i+1, in.shim.Authority.NativeProbe().Timeout())
					continue
				}
				before := fixtures[i].budgetReads.Load()
				for round := range 2 {
					if got := probe.Timeout(); got != tt.want[i] {
						t.Errorf("call %d's probe budget on consumption %d = %v, want %v", i+1, round+1, got, tt.want[i])
					}
				}
				if n := fixtures[i].budgetReads.Load() - before; n < 2 {
					t.Errorf("two consumptions of call %d's probe budget read %s %d times; want at least once each", i+1, statusBudgetTVariable, n)
				}
			}
		})
	}
}

// statusBudgetTInconclusive is an answer that establishes no holder and invites the one retry.
var statusBudgetTInconclusive = procinfo.Listener{State: procinfo.ListenerAmbiguous}

// statusBudgetTAbsent is an answer that nobody holds the public port.
var statusBudgetTAbsent = procinfo.Listener{State: procinfo.ListenerAbsent}

// TestStatusProbeBudgetClassification decides the one deadline of the status sample's classification of the public
// port on the fake clock: the earlier of the caller's deadline and the classification's entry plus the status call's
// budget, the same for the first inspection and its retry, under a context derived from the caller's. The first
// answer comes 10 ms after entry, so that a deadline derived again at the retry (entry plus 50 ms under a 40 ms
// budget) is told apart from the one fixed at entry. Every candidate deadline is a distinct instant: entry plus
// 40 ms, plus 50 ms, plus 20 ms, plus the platform default (8 s on Windows, 2 s elsewhere), plus 7 ms from the process
// environment, and plus 30 s. The sample's entry is the classification's entry: nothing before it takes time on the
// fake clock.
func TestStatusProbeBudgetClassification(t *testing.T) {
	const between = 10 * time.Millisecond
	tests := map[string]struct {
		value *string
		// parent, when positive, is the caller's own deadline from entry.
		parent time.Duration
		// want is the effective deadline from entry; zero is the platform default.
		want time.Duration
	}{
		// Catches a status sample that leaves the classification on the shared default budget.
		"error: the configured budget bounds the classification and its retry when the caller has no deadline": {value: new("40"), want: 40 * time.Millisecond},
		// Catches the same under a later caller deadline, and a configured budget that gives way to that deadline.
		"error: the configured budget caps a later caller deadline for the classification and its retry": {value: new("40"), parent: 30 * time.Second, want: 40 * time.Millisecond},
		// Control: passes on the shared default too. Catches a status sample whose probe reads the process
		// environment (7 ms, which ends before the first answer at 10 ms, so the retry never comes).
		"success: without a configured budget the platform default caps a later caller deadline": {parent: 30 * time.Second},
		// Control: passes on the shared default too. Catches a status probe or a status-wide timeout whose context drops
		// the caller's earlier deadline or its value. A detachment that keeps both is caught by the cancellation rows.
		"success: an earlier caller deadline bounds the classification and its retry under a longer configured budget": {value: new("40"), parent: 20 * time.Millisecond, want: 20 * time.Millisecond},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientShort)
			peer := statusBudgetTClosingPeer(t)
			synctest.Test(t, func(t *testing.T) {
				want := tt.want
				if want == 0 {
					want = statusBudgetTDefault()
				}
				w := statusBudgetTNewWorld(t, tt.value, peer.port, statusBudgetTAnswer{delay: between, listener: statusBudgetTInconclusive}, statusBudgetTAnswer{listener: statusBudgetTInconclusive})
				entry := time.Now()
				ctx := statusBudgetTCaller(t, name, entry, tt.parent)
				r := statusBudgetTSample(ctx, w.in)
				queries, unexpected := w.port.recorded()
				samples, sampled := w.sampler.recorded()
				switch {
				case r.panicked != nil:
					t.Fatalf("the sample panicked: %v", r.panicked)
				case r.err != nil:
					t.Fatalf("the sample returned %v with its caller live at +%v; want a snapshot", r.err, time.Since(entry))
				}
				if diff := gocmp.Diff(statusBudgetTShimView{State: shimstate.RunningForeign, Class: ownership.Unknown, Cause: "unidentified"}, statusBudgetTViewOf(r.snapshot.Shim)); diff != "" {
					t.Errorf("the sampled shim reading (-want +got):\n%s", diff)
				}
				if len(unexpected) != 0 || len(samples) != 0 || len(sampled) != 0 {
					t.Errorf("the sample made evidence calls the script does not provide for: classification %v, identity samples %d, sampler %v", unexpected, len(samples), sampled)
				}
				if len(queries) != 2 {
					t.Fatalf("the classification made %d listener queries; want the first inspection and its one retry", len(queries))
				}
				wantDeadline := entry.Add(want)
				for i, q := range queries {
					switch {
					case q.port != statusBudgetTPublicPort:
						t.Errorf("listener query %d asked for :%d; want the public port :%d", i+1, q.port, statusBudgetTPublicPort)
					case !q.fromCaller:
						t.Errorf("listener query %d at +%v ran under a context that does not derive from the caller's", i+1, q.at.Sub(entry))
					case !q.hasDeadline:
						t.Errorf("listener query %d at +%v ran without a deadline; want the effective deadline +%v", i+1, q.at.Sub(entry), want)
					case !q.deadline.Equal(wantDeadline):
						t.Errorf("listener query %d at +%v ran under the deadline +%v; want the effective deadline fixed at entry, +%v", i+1, q.at.Sub(entry), q.deadline.Sub(entry), want)
					}
				}
			})
			statusBudgetTCheckPeer(t, peer, 1)
		})
	}
}

// statusBudgetTTimed is one listener query as these rows decide it: when it came, when its answer was returned and
// the deadline it ran under, each from the sample's entry, the port it asked for, and whether its context derives
// from the caller's.
type statusBudgetTTimed struct {
	At, Returned, Deadline time.Duration
	Port                   uint16
	FromCaller             bool
}

// TestStatusProbeBudgetClassificationLateEvidence decides on the fake clock that an absent listener reported at or
// after the classification's configured deadline proves nothing: the status sample's reading is a timed-out holder
// that could not be established, not an unowned port, and the reader samples no recorded supervisor for it. Each row
// requires the scripted queries to have been made, under entry plus 40 ms, and their answers, the late one included,
// to have been returned when scripted. The process environment says 100 ms, later than every late answer, so a probe
// that reads it accepts the answer. No record is seeded: whether a store operation is started for the timed-out
// holder is decided by reading, not here.
func TestStatusProbeBudgetClassificationLateEvidence(t *testing.T) {
	const budget = 40 * time.Millisecond
	tests := map[string]struct {
		answers []statusBudgetTAnswer
		want    []statusBudgetTTimed
	}{
		// Catches a classification under the shared default budget, which still takes an answer at 50 ms as evidence.
		"error: an absent listener reported after the configured budget is not an unowned port": {
			answers: []statusBudgetTAnswer{{delay: 50 * time.Millisecond, listener: statusBudgetTAbsent}},
			want:    []statusBudgetTTimed{{Returned: 50 * time.Millisecond}},
		},
		// Catches the same on the retry, and a retry whose deadline was derived again from its own start (entry plus
		// 50 ms, after the answer at 45 ms).
		"error: an absent listener reported on the retry after the configured budget is not an unowned port": {
			answers: []statusBudgetTAnswer{{delay: 10 * time.Millisecond, listener: statusBudgetTInconclusive}, {delay: 35 * time.Millisecond, listener: statusBudgetTAbsent}},
			want:    []statusBudgetTTimed{{Returned: 10 * time.Millisecond}, {At: 10 * time.Millisecond, Returned: 45 * time.Millisecond}},
		},
		// Catches a classification under the shared default budget, and one that takes an answer at exactly its
		// deadline as evidence.
		"error: an absent listener reported at the configured deadline is not an unowned port": {
			answers: []statusBudgetTAnswer{{delay: 40 * time.Millisecond, listener: statusBudgetTAbsent}},
			want:    []statusBudgetTTimed{{Returned: 40 * time.Millisecond}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientLong)
			peer := statusBudgetTClosingPeer(t)
			synctest.Test(t, func(t *testing.T) {
				w := statusBudgetTNewWorld(t, new("40"), peer.port, tt.answers...)
				entry := time.Now()
				r := statusBudgetTSample(statusBudgetTCaller(t, name, entry, 0), w.in)
				switch {
				case r.panicked != nil:
					t.Fatalf("the sample panicked: %v", r.panicked)
				case r.err != nil:
					t.Fatalf("the sample returned %v with its caller live at +%v; want a snapshot", r.err, time.Since(entry))
				}
				if diff := gocmp.Diff(statusBudgetTShimView{State: shimstate.RunningForeign, Class: ownership.Unknown, Cause: "timeout"}, statusBudgetTViewOf(r.snapshot.Shim)); diff != "" {
					t.Errorf("the sampled shim reading (-want +got):\n%s", diff)
				}
				queries, unexpected := w.port.recorded()
				got := make([]statusBudgetTTimed, 0, len(queries))
				for _, q := range queries {
					timed := statusBudgetTTimed{At: q.at.Sub(entry), Returned: q.returned.Sub(entry), Port: q.port, FromCaller: q.fromCaller}
					if q.hasDeadline {
						timed.Deadline = q.deadline.Sub(entry)
					}
					got = append(got, timed)
				}
				want := slices.Clone(tt.want)
				for i := range want {
					want[i].Deadline, want[i].Port, want[i].FromCaller = budget, statusBudgetTPublicPort, true
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("the classification's listener queries, times from the sample's entry (-want +got):\n%s", diff)
				}
				if samples, sampled := w.sampler.recorded(); len(unexpected) != 0 || len(samples) != 0 || len(sampled) != 0 {
					t.Errorf("the sample made evidence calls the script does not provide for: classification %v, identity samples %d, sampler %v; a late absence samples no recorded supervisor", unexpected, len(samples), sampled)
				}
				if got := w.f.errs.String(); got != "" {
					t.Errorf("the sample warned %q; a late answer retires nothing", got)
				}
			})
			statusBudgetTCheckPeer(t, peer, 1)
		})
	}
}

// TestStatusProbeBudgetCancelDuringClassification decides on the fake clock that cancelling a caller without a
// deadline reaches a classification evidence call that is already running, the first inspection's or its retry's:
// the held call's own context reports the cancellation before the call returns and before any fake time has passed
// since the sample's entry, so before the configured budget, and the status sample then gives no snapshot. The held
// call is released whatever the row saw, and the sample is joined before its result is decided.
func TestStatusProbeBudgetCancelDuringClassification(t *testing.T) {
	tests := map[string]struct {
		// answers are the listener answers, all immediate; query number holdAt is held.
		answers []statusBudgetTAnswer
		holdAt  int
	}{
		// Control: passes today, where the classification's context derives from the caller's. Catches a
		// classification whose evidence context is detached from the caller's cancellation, for example built on
		// context.WithoutCancel with the same deadline and value, while the status sample's own checks still use the
		// caller's context.
		"success: a caller cancelled while the classification's evidence runs cancels that evidence and gets no snapshot": {
			answers: []statusBudgetTAnswer{{listener: statusBudgetTAbsent}},
			holdAt:  1,
		},
		// Control: passes today. Catches a classification that detaches only its retry's evidence context from the
		// caller's cancellation, copying the deadline and values, while the first inspection and the status sample's
		// own checks still use the caller's context.
		"success: a caller cancelled while the classification's retry runs cancels that retry and gets no snapshot": {
			answers: []statusBudgetTAnswer{{listener: statusBudgetTInconclusive}, {listener: statusBudgetTAbsent}},
			holdAt:  2,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv(statusBudgetTVariable, statusBudgetTAmbientLong)
			peer := statusBudgetTClosingPeer(t)
			synctest.Test(t, func(t *testing.T) {
				w := statusBudgetTNewWorld(t, new("40"), peer.port, tt.answers...)
				hold := statusBudgetTNewHold(true)
				defer hold.free()
				w.port.hold, w.port.holdAt = hold, tt.holdAt
				entry := time.Now()
				ctx, cancel := context.WithCancel(statusBudgetTCaller(t, name, entry, 0))
				defer cancel()
				done := make(chan statusBudgetTResult, 1)
				go func() { done <- statusBudgetTSample(ctx, w.in) }()
				select {
				case <-hold.entered:
				case r := <-done:
					queries, _ := w.port.recorded()
					t.Fatalf("UNDETERMINED: the sample returned (error %v, panic %v) after %d listener queries, before its classification made query %d; the cancellation of running evidence was not observed", r.err, r.panicked, len(queries), tt.holdAt)
				}
				// The health exchange, which takes no fake time, ends before the cancellation, so that it is always made.
				synctest.Wait()
				cancel()
				synctest.Wait()
				var heldErr error
				select {
				case <-hold.ctx.Done():
					heldErr = hold.ctx.Err()
				default:
				}
				waited := time.Since(entry)
				hold.free()
				r := <-done
				if !errors.Is(heldErr, context.Canceled) {
					t.Errorf("held listener query %d saw %v once the caller was cancelled (+%v); want context.Canceled while it is still running", tt.holdAt, heldErr, waited)
				}
				if waited != 0 {
					t.Errorf("fake time advanced %v from the sample's entry before the held query was looked at; want none, so that the cancellation and not a budget ended it", waited)
				}
				if r.panicked != nil {
					t.Fatalf("the sample panicked: %v", r.panicked)
				}
				if !errors.Is(r.err, context.Canceled) {
					t.Errorf("the sample returned %v; want context.Canceled", r.err)
				}
				if diff := statusBudgetTZeroDiff(r.snapshot); diff != "" {
					t.Errorf("the sample returned a snapshot beside its error (-zero +got):\n%s", diff)
				}
				if queries, _ := w.port.recorded(); len(queries) != tt.holdAt {
					t.Errorf("the classification made %d listener queries; want %d, the last of them the held one", len(queries), tt.holdAt)
				}
			})
			statusBudgetTCheckPeer(t, peer, 1)
		})
	}
}

// TestStatusProbeBudgetOuterContext decides on the fake clock that a status sample whose caller has ended gives no
// snapshot, whether the caller ended before the sample or during its classification, and that a caller cancelled
// before the sample asks for no ownership evidence and opens no health exchange.
func TestStatusProbeBudgetOuterContext(t *testing.T) {
	tests := map[string]struct {
		// cancelled cancels the caller before the sample.
		cancelled bool
		// parent, when positive, is the caller's own deadline from entry.
		parent  time.Duration
		answers []statusBudgetTAnswer
		wantErr error
		// wantQueries is the number of listener queries the classification makes; wantExchanges the number of health
		// exchanges.
		wantQueries   int
		wantExchanges int64
	}{
		// Control: passes today. Catches a status sample or probe built on a context detached from the caller's,
		// which would ask for evidence and return a snapshot.
		"success: a caller cancelled before the sample gets no snapshot and asks for no evidence": {cancelled: true, answers: []statusBudgetTAnswer{{listener: statusBudgetTAbsent}}, wantErr: context.Canceled},
		// Control: passes today. Catches a status sample that returns the reading of a classification its caller's
		// deadline cut short, as when a status-wide context replaces the caller's.
		"success: a caller deadline that passes during the classification gets no snapshot": {parent: 20 * time.Millisecond, answers: []statusBudgetTAnswer{{delay: 25 * time.Millisecond, listener: statusBudgetTAbsent}}, wantErr: context.DeadlineExceeded, wantQueries: 1, wantExchanges: 1},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			peer := statusBudgetTClosingPeer(t)
			synctest.Test(t, func(t *testing.T) {
				w := statusBudgetTNewWorld(t, new("40"), peer.port, tt.answers...)
				entry := time.Now()
				ctx := statusBudgetTCaller(t, name, entry, tt.parent)
				if tt.cancelled {
					var cancel context.CancelFunc
					ctx, cancel = context.WithCancel(ctx)
					cancel()
				}
				r := statusBudgetTSample(ctx, w.in)
				if r.panicked != nil {
					t.Fatalf("the sample panicked: %v", r.panicked)
				}
				if !errors.Is(r.err, tt.wantErr) {
					t.Errorf("the sample returned %v; want %v", r.err, tt.wantErr)
				}
				if diff := statusBudgetTZeroDiff(r.snapshot); diff != "" {
					t.Errorf("the sample returned a snapshot beside its error (-zero +got):\n%s", diff)
				}
				if queries, _ := w.port.recorded(); len(queries) != tt.wantQueries {
					t.Errorf("the classification made %d listener queries; want %d", len(queries), tt.wantQueries)
				}
			})
			statusBudgetTCheckPeer(t, peer, tt.wantExchanges)
		})
	}
}

// TestStatusProbeBudgetOneSample decides that the status call's own budget changes nothing else of one status sample
// and its report, on the real clock with loopback listeners the row owns: one sample asks the listing port, not the
// public one, for /healthz once, the proxy for /v1/models once and the auth status once, classifies the public port
// once, and asks nothing else of any listener; the report of that snapshot is the same with and without the setting,
// starts with the expected status lines, and leaves every listener's request counts as they were. The counts cover
// the requests each server had read when they were taken; that Report has no dial or command path at all is decided
// by reading.
func TestStatusProbeBudgetOneSample(t *testing.T) {
	tests := map[string]struct {
		value string
	}{
		// Control: passes today. Catches a status change that reads the shim a second time or adds a request of any
		// kind to find the budget, the ownership or the readiness, that classifies the listing port, or that makes the
		// report depend on the setting.
		"success: a configured budget keeps one sample with one request of each kind and the same report": {value: "40"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			proxy := statusBudgetTServe(t, "/v1/models", `{"object":"list","data":[]}`, nil, 0)
			listing := statusBudgetTServe(t, "/healthz", `{"ok":true,"version":"1.2.3","models":7,"proxyRecovery":true}`, nil, 0)
			public := statusBudgetTServe(t, "/healthz", `{"ok":false,"version":"0.0.1","models":1}`, nil, 0)
			f := statusBudgetTNewFixture(t)
			f.env[statusBudgetTVariable] = tt.value
			f.env["CODEX_GATEWAY_PROXY_PORT"] = proxy.port
			f.env["CODEX_GATEWAY_PORT"] = public.port
			f.env["CODEX_GATEWAY_WORKER_PORT"] = listing.port
			if err := os.MkdirAll(filepath.Join(f.state, "bin"), 0o700); err != nil {
				t.Fatalf("create the proxy directory: %v", err)
			}
			if err := os.WriteFile(proxyBinary(f.state), nil, 0o600); err != nil {
				t.Fatalf("place the proxy file: %v", err)
			}
			call := f.call()
			in := statusBudgetTInputs(t, f)
			port := &statusBudgetTPort{answers: []statusBudgetTAnswer{{listener: statusBudgetTAbsent}}}
			sampler := &statusBudgetTSampler{}
			in.shim.Authority.Processes = port
			in.shim.Processes = sampler
			var auths atomic.Int64
			in.probe.RunAuthStatus = func(context.Context, string, []string) (stdout, stderr []byte, err error) {
				auths.Add(1)
				return []byte("Signed in with a ChatGPT account\n"), nil, nil
			}
			r := statusBudgetTSample(statusBudgetTCaller(t, name, time.Now(), 0), in)
			switch {
			case r.panicked != nil:
				t.Fatalf("the sample panicked: %v", r.panicked)
			case r.err != nil:
				t.Fatalf("the sample returned %v with its caller live; want a snapshot", r.err)
			}
			if !r.snapshot.Codex.Ready || r.snapshot.Codex.State != "ready" {
				t.Errorf("the sampled readiness is %q (ready %v); want ready from one proxy, auth and listing answer", r.snapshot.Codex.State, r.snapshot.Codex.Ready)
			}
			type observed struct {
				Proxy, Listing, Public map[string]int
				Auth                   int64
				ClassifiedPorts        []uint16
				IdentitySamples        int
				Unexpected             []string
			}
			observe := func() observed {
				queries, unexpected := port.recorded()
				samples, sampled := sampler.recorded()
				o := observed{Proxy: proxy.requests(), Listing: listing.requests(), Public: public.requests(), Auth: auths.Load(), IdentitySamples: len(samples), Unexpected: slices.Concat(unexpected, sampled)}
				for _, q := range queries {
					o.ClassifiedPorts = append(o.ClassifiedPorts, q.port)
				}
				return o
			}
			publicPort, err := strconv.ParseUint(public.port, 10, 16)
			if err != nil {
				t.Fatalf("parse the public port %s: %v", public.port, err)
			}
			want := observed{
				Proxy:           map[string]int{"/v1/models": 1},
				Listing:         map[string]int{"/healthz": 1},
				Public:          map[string]int{},
				Auth:            1,
				ClassifiedPorts: []uint16{uint16(publicPort)},
			}
			sampled := observe()
			if diff := gocmp.Diff(want, sampled); diff != "" {
				t.Errorf("the requests and evidence calls of one sample (-want +got):\n%s", diff)
			}

			if err := Report(call, r.snapshot); err != nil {
				t.Errorf("Report() error = %v, want nil", err)
			}
			configured := f.log.take()
			delete(f.env, statusBudgetTVariable)
			if err := Report(f.call(), r.snapshot); err != nil {
				t.Errorf("Report() without the setting error = %v, want nil", err)
			}
			unconfigured := f.log.take()
			if diff := gocmp.Diff(sampled, observe()); diff != "" {
				t.Errorf("the two reports changed the listeners' request counts or made evidence calls (-after the sample +after the reports):\n%s", diff)
			}
			if got := f.output.String(); got != "" {
				t.Errorf("Report() wrote %q to the direct output, want nothing", got)
			}
			if got := f.errs.String(); got != "" {
				t.Errorf("the sample and report wrote %q to the diagnostics, want nothing", got)
			}
			if diff := gocmp.Diff(unconfigured, configured); diff != "" {
				t.Errorf("the report with the setting differs from the report of the same snapshot without it (-without +with):\n%s", diff)
			}
			lines := strings.Split(strings.TrimSuffix(configured, "\n"), "\n")
			wantHead := []string{
				"proxy (claude-code-proxy) on :" + proxy.port + ": answering /v1/models",
				"models advertised to Claude Code: 7",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :" + listing.port + ": stopped",
				"Codex readiness: ready",
			}
			if len(lines) < len(wantHead) {
				t.Fatalf("Report() wrote %d lines, want at least %d:\n%s", len(lines), len(wantHead), configured)
			}
			if diff := gocmp.Diff(wantHead, lines[:len(wantHead)]); diff != "" {
				t.Errorf("Report() status lines (-want +got):\n%s", diff)
			}
		})
	}
}
