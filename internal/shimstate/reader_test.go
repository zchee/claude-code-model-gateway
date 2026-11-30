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

package shimstate_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

const (
	shimTRecordName = "guardian"
	// shimTHolder is the process that holds the public port; shimTRecordedPID is a recorded supervisor that does not,
	// and shimTReplacementPID the supervisor whose record replaces it.
	shimTHolder         = 701
	shimTRecordedPID    = 900
	shimTReplacementPID = 901
	shimTTokenA         = procinfo.StartToken("2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/880701")
	shimTTokenB         = procinfo.StartToken("2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/990701")
	shimTNotOKBody      = `{"ok":false,"supervisorVersion":"0.50.0","proxyRecovery":true}`
	// The refusals the reading shows, with <port> standing for the public port of the case.
	shimTUnidentified = "could not confirm the owner of :<port> (last observed PID %s); the owning process could not be identified as this model-gateway install; left the listener untouched"
	shimTHidden       = "could not confirm the owner of :<port> (last observed PID 701); the owning process did not expose its command line. It may be elevated or otherwise protected, so run stop or setup from a session with the same privileges; left the listener untouched"
	shimTForeignText  = "refusing to stop PID 701 on :<port>; it belongs to a different install root (" + shimTOtherRoot + "), not " + shimTThisRoot
	shimTLegacyText   = "refusing to stop PID 701 on :<port>; it is the Node model-gateway of this install, not this gateway; stop it with its own command; left the listener untouched"
)

// shimTBirth is the supervisor's birth; its legacy start text is shimTSince.
var shimTBirth = time.Date(2026, time.September, 9, 23, 24, 12, 0, time.Local)

var shimTImage = procinfo.Image{Path: shimTGatewayExe, Device: 64769, Inode: 4242}

// shimTProcess is one simulated process.
type shimTProcess struct {
	id procinfo.Identity
	// err is returned by an identity sample instead of id.
	err error
	// hidden makes the identity inconclusive and lists the process in the table without arguments, as a protected
	// process looks.
	hidden bool
}

// shimTHost answers the evidence calls of one side of a reading: the classification's (Authority.Processes) or the
// sample of the recorded supervisor (Reader.Processes). Every identity sample is logged, and the context of the first
// evidence call is kept: for the classification it is the context Resolve runs under.
type shimTHost struct {
	mu        sync.Mutex
	listener  procinfo.Listener
	processes map[int]shimTProcess
	sampled   []int
	firstCtx  context.Context
	// called is closed by the first evidence call, after firstCtx is kept.
	called chan struct{}
	// onListener and onIdentity run before the answer, without the lock, in the caller's goroutine.
	onListener func(ctx context.Context)
	onIdentity func(ctx context.Context, pid int)
}

func shimTNewHost() *shimTHost {
	return &shimTHost{listener: procinfo.Listener{State: procinfo.ListenerAbsent}, processes: map[int]shimTProcess{}, called: make(chan struct{})}
}

func (h *shimTHost) observe(ctx context.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.firstCtx == nil {
		h.firstCtx = ctx
		close(h.called)
	}
}

// evidenceContext returns the context of the first evidence call, or nil before it.
func (h *shimTHost) evidenceContext() context.Context {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.firstCtx
}

func (h *shimTHost) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	h.observe(ctx)
	if h.onIdentity != nil {
		h.onIdentity(ctx, pid)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sampled = append(h.sampled, pid)
	p, ok := h.processes[pid]
	switch {
	case !ok:
		return procinfo.Identity{}, os.ErrNotExist
	case p.hidden:
		return procinfo.Identity{}, fmt.Errorf("%w: pid sample incomplete", procinfo.ErrUnknown)
	case p.err != nil:
		return procinfo.Identity{}, p.err
	}
	id := p.id
	id.Argv = slices.Clone(p.id.Argv)
	return id, nil
}

func (h *shimTHost) Table(ctx context.Context) (map[int]procinfo.Identity, error) {
	h.observe(ctx)
	h.mu.Lock()
	defer h.mu.Unlock()
	table := map[int]procinfo.Identity{}
	for pid, p := range h.processes {
		row := p.id
		if p.hidden {
			row.Argv = nil
		}
		table[pid] = row
	}
	return table, nil
}

func (h *shimTHost) Alive(ctx context.Context, pid int) (bool, error) {
	h.observe(ctx)
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.processes[pid]
	return ok, nil
}

func (h *shimTHost) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	h.observe(ctx)
	if h.onListener != nil {
		h.onListener(ctx)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.listener, nil
}

func (h *shimTHost) samples() []int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.sampled)
}

// shimTReading is one reading's world inside a synctest bubble: a state root with a real record store and the two
// evidence hosts. Its health exchange runs through the dial seam on in-memory pipes; no socket is opened, and a dial
// of any address but the health port's is a read of the wrong port.
type shimTReading struct {
	t         *testing.T
	root      string
	auth      *shimTHost
	sampler   *shimTHost
	authority ownership.Authority
	// pubPort and healthPort are the reading's ports; no socket serves either, and a row may give healthPort a port
	// it owns.
	pubPort, healthPort uint16
	// ready is closed once the case is prepared; the health handler reads the case's fields only after it.
	ready chan struct{}
	// released is closed by stop and unblocks every wait of the health handlers.
	released    chan struct{}
	releaseOnce sync.Once
	// health answers the health requests; nil answers 503 with a body that is not JSON.
	health    http.HandlerFunc
	ctx       context.Context
	cancel    context.CancelFunc
	warn      bytes.Buffer
	nilWarn   bool
	legacy    func()
	signalled atomic.Int32
	mu        sync.Mutex
	failures  []string
}

// shimTNewReading prepares a reading; it is called inside the row's bubble.
func shimTNewReading(t *testing.T) *shimTReading {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := &shimTReading{t: t, root: root, auth: shimTNewHost(), sampler: shimTNewHost(), ready: make(chan struct{}), released: make(chan struct{})}
	s.ctx, s.cancel = context.WithCancel(t.Context())
	t.Cleanup(s.cancel)
	s.authority = s.newAuthority()
	s.pubPort, s.healthPort = 18764, shimTPipePort
	return s
}

func (s *shimTReading) newAuthority() ownership.Authority {
	return ownership.Authority{
		Records:   ownership.Store{Root: s.root},
		Processes: s.auth,
		Signal: func(context.Context, procinfo.Identity, os.Signal) error {
			s.signalled.Add(1)
			return errors.New("a reading never signals")
		},
		Legacy: func(argv []string) (string, string, bool) {
			if s.legacy != nil {
				s.legacy()
			}
			for _, arg := range argv {
				if strings.HasSuffix(arg, "/bin/model-gateway.js") {
					root := filepath.Dir(filepath.Dir(arg))
					return root, shimTThisRoot, root == shimTThisRoot
				}
			}
			return "", shimTThisRoot, false
		},
	}
}

// failf records a failure seen off the test goroutine; the row reports it after the reading returned and its
// handlers were joined.
func (s *shimTReading) failf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures = append(s.failures, fmt.Sprintf(format, args...))
}

func (s *shimTReading) publicPort() uint16 { return s.pubPort }

// stop unblocks every wait of the health handlers.
func (s *shimTReading) stop() {
	s.releaseOnce.Do(func() { close(s.released) })
}

// answerAtOnce answers the one request on the server end of a pipe, once the case is prepared, with the whole of what
// s.health writes, the instant the request was read; with no s.health, 503 with a body that is not JSON. An immediate
// answer lets no timer run, so every legal phase timeout of the client returns the document.
func (s *shimTReading) answerAtOnce(conn net.Conn, _ <-chan struct{}) {
	select {
	case <-s.ready:
	case <-s.released:
		return
	}
	rec := httptest.NewRecorder()
	if s.health != nil {
		s.health(rec, httptest.NewRequestWithContext(s.ctx, http.MethodGet, "/healthz", nil))
	} else {
		rec.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(rec, "starting\n")
	}
	_, _ = io.WriteString(conn, shimTResponse(fmt.Sprintf("%d %s", rec.Code, http.StatusText(rec.Code)), nil, rec.Body.String(), rec.Body.Len()))
}

func (s *shimTReading) record(pid int, token procinfo.StartToken, generation string) procinfo.Record {
	return procinfo.Record{
		PID:        pid,
		Command:    shimTGatewayExe + " serve-shim",
		StartedAt:  shimTSince,
		Role:       "supervisor",
		StateRoot:  s.root,
		Generation: generation,
		Port:       s.publicPort(),
		Version:    "0.50.0",
		Image:      shimTImage,
		StartToken: token,
	}
}

func shimTSample(pid int, token procinfo.StartToken, argv ...string) procinfo.Identity {
	if len(argv) == 0 {
		argv = []string{shimTGatewayExe, "serve-shim"}
	}
	return procinfo.Identity{
		PID:        pid,
		ParentPID:  1,
		Argv:       argv,
		Birth:      shimTBirth,
		Image:      procinfo.ImageEvidence{Image: shimTImage, DirectFromExecutable: true},
		StartToken: token,
	}
}

func (s *shimTReading) seed(r procinfo.Record) {
	s.t.Helper()
	if err := procinfo.WriteRecord(s.root, shimTRecordName, r); err != nil {
		s.t.Fatalf("seed the record: %v", err)
	}
}

func (s *shimTReading) jsonPath() string   { return filepath.Join(s.root, shimTRecordName+".pid.json") }
func (s *shimTReading) mirrorPath() string { return filepath.Join(s.root, shimTRecordName+".pid") }

func (s *shimTReading) removeMirror() {
	if err := os.Remove(s.mirrorPath()); err != nil && !errors.Is(err, fs.ErrNotExist) {
		s.failf("remove the mirror: %v", err)
	}
}

// breakMirror replaces the decimal mirror with a directory that holds a file, so that neither a read can repair it
// nor a removal can remove it.
func (s *shimTReading) breakMirror() {
	s.t.Helper()
	s.removeMirror()
	if err := os.Mkdir(s.mirrorPath(), 0o700); err != nil {
		s.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.mirrorPath(), "kept"), []byte("x"), 0o600); err != nil {
		s.t.Fatal(err)
	}
}

// ours makes the holder of the public port this root's recorded supervisor.
func (s *shimTReading) ours() {
	s.auth.listener = procinfo.Listener{State: procinfo.ListenerIdentified, PID: shimTHolder}
	s.auth.processes[shimTHolder] = shimTProcess{id: shimTSample(shimTHolder, shimTTokenA)}
	s.seed(s.record(shimTHolder, shimTTokenA, "generation-1"))
}

// holder makes the public port's holder a process running argv that no record of this root names; a supervisor
// record of another process is kept, so that a reading that reads the record again can be told.
func (s *shimTReading) holder(argv ...string) {
	s.auth.listener = procinfo.Listener{State: procinfo.ListenerIdentified, PID: shimTHolder}
	s.auth.processes[shimTHolder] = shimTProcess{id: shimTSample(shimTHolder, shimTTokenA, argv...)}
	s.seed(s.record(shimTRecordedPID, shimTTokenA, "generation-1"))
}

// recorded publishes the record of a supervisor that holds no port and gives the sampler its process.
func (s *shimTReading) recorded(recordToken procinfo.StartToken, live *shimTProcess) {
	s.seed(s.record(shimTRecordedPID, recordToken, "generation-1"))
	if live != nil {
		s.sampler.processes[shimTRecordedPID] = *live
	}
}

func (s *shimTReading) healthy(w http.ResponseWriter, _ *http.Request) {
	_, _ = io.WriteString(w, shimTHealthyBody)
}

// shimTStillOpen reports, from the connection's close observer, whether the client still holds its side of the
// exchange open.
func shimTStillOpen(closed <-chan struct{}) func() error {
	return func() error {
		if shimTClosed(closed) {
			return errors.New("the client has closed the exchange")
		}
		return nil
	}
}

// awaitResolved waits, in the health server, until the classification has returned while the caller and the health
// request are both still live. Resolve runs under a context of its own when the caller's has no deadline, and cancels
// it when it returns; so that context ending Canceled while the caller's has not ended is the classification's actual
// return. requestLive reports whether the health request is still live. It reports whether the return was seen.
func (s *shimTReading) awaitResolved(requestLive func() error) bool {
	deadline := shimTDeadline(shimTWatchdog)
	if !shimTEither(s.auth.called, deadline) {
		s.failf("the classification made no evidence call within %v of the health request", shimTWatchdog)
		return false
	}
	resolveCtx := s.auth.evidenceContext()
	if !shimTEither(resolveCtx.Done(), deadline) {
		s.failf("the classification had not returned within %v of the health request", shimTWatchdog)
		return false
	}
	switch {
	case s.ctx.Err() != nil:
		s.failf("the caller's context had ended before the classification returned: %v", s.ctx.Err())
		return false
	case !errors.Is(resolveCtx.Err(), context.Canceled):
		s.failf("the classification's context ended with %v, not by the classification returning", resolveCtx.Err())
		return false
	case requestLive() != nil:
		s.failf("the health request had ended before the classification returned: %v", requestLive())
		return false
	}
	return true
}

// shimTDeadline returns a channel that is closed once d has passed and stays closed, so that several waits can share
// one deadline.
func shimTDeadline(d time.Duration) <-chan struct{} {
	ch := make(chan struct{})
	time.AfterFunc(d, func() { close(ch) })
	return ch
}

// shimTEither waits until event or deadline is closed and reports whether event is; when both are, the event wins.
func shimTEither(event, deadline <-chan struct{}) bool {
	select {
	case <-event:
		return true
	case <-deadline:
		return shimTClosed(event)
	}
}

// await waits for ch to close, at most for the watchdog or until the reading is stopped, and reports whether it
// closed.
func (s *shimTReading) await(ch <-chan struct{}) bool {
	deadline := shimTDeadline(shimTWatchdog)
	select {
	case <-ch:
		return true
	case <-s.released:
	case <-deadline:
	}
	return shimTClosed(ch)
}

// shimTConsole points the process's standard output and standard error variables and the default logger (which the
// default slog logger writes through) at pipes until the returned function or the test's cleanup restores them; the
// returned function also reports what was written. File descriptors 1 and 2 are left alone, so the test binary's own
// output is not swallowed. The rows that use it run one at a time.
func shimTConsole(t *testing.T) func() (stdout, stderr string) {
	t.Helper()
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = outR.Close()
		_ = outW.Close()
		t.Fatal(err)
	}
	oldOut, oldErr, oldLog, oldFlags := os.Stdout, os.Stderr, log.Writer(), log.Flags()
	os.Stdout, os.Stderr = outW, errW
	log.SetOutput(errW)
	var out, errOut bytes.Buffer
	var wg sync.WaitGroup
	wg.Go(func() { _, _ = io.Copy(&out, outR) })
	wg.Go(func() { _, _ = io.Copy(&errOut, errR) })
	var once sync.Once
	restore := func() {
		once.Do(func() {
			os.Stdout, os.Stderr = oldOut, oldErr
			log.SetOutput(oldLog)
			log.SetFlags(oldFlags)
			_ = outW.Close()
			_ = errW.Close()
			wg.Wait()
			_ = outR.Close()
			_ = errR.Close()
		})
	}
	t.Cleanup(restore)
	return func() (string, string) {
		restore()
		return out.String(), errOut.String()
	}
}

// shimTRead runs Read in a goroutine and waits for it. A Read still running at the watchdog fails the row; the caller
// is then cancelled and stop is called, and Read is waited for once more. A Read that does not return even then is
// reported and left running: an in-process wait cannot join it.
func shimTRead(t *testing.T, r shimstate.Reader, ctx context.Context, cancel, stop func()) (shimstate.Shim, bool) {
	t.Helper()
	type result struct {
		shim     shimstate.Shim
		panicked any
	}
	done := make(chan result, 1)
	go func() {
		var res result
		defer func() {
			res.panicked = recover()
			done <- res
		}()
		res.shim = r.Read(ctx)
	}()
	res, ok := shimTReceive(done, shimTWatchdog)
	if !ok {
		t.Errorf("Reader.Read was still running after %v", shimTWatchdog)
		cancel()
		stop()
		if res, ok = shimTReceive(done, shimTWatchdog); !ok {
			t.Errorf("Reader.Read was still running after its caller was cancelled and its servers stopped; it is left running")
			return shimstate.Shim{}, false
		}
	}
	if res.panicked != nil {
		t.Errorf("Reader.Read panicked: %v", res.panicked)
		return shimstate.Shim{}, false
	}
	return res.shim, true
}

// shimTOwner is the part of the reading's owner a case decides.
type shimTOwner struct {
	Class  ownership.Class
	PID    int
	Reason string
	Image  string
	Root   string
	Cause  string
}

// shimTView is the part of a reading a case decides; Health is the carried health document, or nil.
type shimTView struct {
	State      shimstate.State
	PID        int
	HasVersion bool
	Version    string
	Image      string
	Since      string
	Owner      shimTOwner
	Health     *shimTParsed
}

func shimTViewOf(s shimstate.Shim) shimTView {
	var health *shimTParsed
	if s.Health != nil {
		p := shimTParsedOf(*s.Health)
		health = &p
	}
	return shimTView{
		State:      s.State,
		PID:        s.PID,
		HasVersion: s.HasVersion,
		Version:    s.Version,
		Image:      s.Image,
		Since:      s.Since,
		Owner:      shimTOwner{Class: s.Owner.Class, PID: s.Owner.PID, Reason: s.Owner.Reason, Image: s.Owner.Image, Root: s.Owner.Root, Cause: s.Owner.Cause},
		Health:     health,
	}
}

// shimTFiles is which of the record's two files exist after the reading.
type shimTFiles struct {
	JSON   bool
	Mirror bool
}

// exists reports whether path exists; only fs.ErrNotExist counts as absence, and any other error fails the row.
func (s *shimTReading) exists(t *testing.T, path string) bool {
	t.Helper()
	_, err := os.Lstat(path)
	switch {
	case err == nil:
		return true
	case errors.Is(err, fs.ErrNotExist):
		return false
	}
	t.Errorf("inspect %s: %v", path, err)
	return false
}

func (s *shimTReading) files(t *testing.T) shimTFiles {
	t.Helper()
	return shimTFiles{JSON: s.exists(t, s.jsonPath()), Mirror: s.exists(t, s.mirrorPath())}
}

func (s *shimTReading) readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Errorf("read %s: %v", path, err)
	}
	return string(data)
}

// TestReaderRead decides one reading: the classification and the health read run at the same time and both finish
// before the record is consulted; a Resolve error becomes one unidentified holder with the synthesized refusal and no
// image or root; a classification that already returned stands when the caller cancels during the health read; no
// record is read again for a healthy supervisor of this root or for a holder that is refused; a starting supervisor's
// start comes from its record, a valid record with an unrepairable mirror included; and on an unowned port the
// recorded supervisor is sampled once and its record retired, with one line on Warn and nothing on the console, only
// when the process is gone or another lifetime holds its number.
func TestReaderRead(t *testing.T) {
	retired := func(reason string) string {
		return "model-gateway: pid record guardian retired because " + reason + "\n"
	}
	live := func(token procinfo.StartToken, argv ...string) *shimTProcess {
		return &shimTProcess{id: shimTSample(shimTRecordedPID, token, argv...)}
	}
	unidentified := func(pid string) string { return fmt.Sprintf(shimTUnidentified, pid) }
	healthy := func() *shimTParsed {
		return &shimTParsed{OK: true, HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true, Document: shimTHealthyBody}
	}
	notOK := func() *shimTParsed {
		return &shimTParsed{HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true, Document: shimTNotOKBody}
	}
	stopped := func() shimTView {
		return shimTView{State: shimstate.Stopped, Owner: shimTOwner{Class: ownership.Unowned}}
	}
	starting := func() shimTView {
		return shimTView{State: shimstate.Starting, PID: shimTRecordedPID, Since: shimTSince, Owner: shimTOwner{Class: ownership.Unowned}}
	}
	ours := func() shimTOwner { return shimTOwner{Class: ownership.Ours, PID: shimTHolder, Image: shimTGatewayExe} }
	oursStarting := func(health *shimTParsed) shimTView {
		return shimTView{State: shimstate.Starting, PID: shimTHolder, Since: shimTSince, Owner: ours(), Health: health}
	}

	tests := map[string]struct {
		prepare func(*shimTReading)
		want    shimTView
		// ignoreHealth leaves the carried health undecided where the case's rule does not fix it.
		ignoreHealth bool
		// warn is everything the reading wrote on Warn; it never writes on the console.
		warn string
		// files is which record files exist afterwards; nil when the case has no state root of its own.
		files *shimTFiles
		// unchanged lists record files whose bytes the reading must leave as they were.
		unchanged []string
		// samples is every process number sampled through Reader.Processes.
		samples []int
		// check decides what else the case requires of the files.
		check func(*testing.T, *shimTReading)
	}{
		"success: a supervisor of this root that answers not ok is starting since its record's start": {
			prepare: func(s *shimTReading) {
				s.ours()
				s.health = func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, shimTNotOKBody) }
			},
			want:  oursStarting(notOK()),
			files: &shimTFiles{JSON: true, Mirror: true},
		},
		"success: a supervisor of this root without a health document is starting since its record's start": {
			prepare: func(s *shimTReading) { s.ours() },
			want:    oursStarting(nil),
			files:   &shimTFiles{JSON: true, Mirror: true},
		},
		"success: a valid record whose mirror cannot be repaired still gives a starting supervisor its start": {
			prepare: func(s *shimTReading) {
				s.ours()
				s.breakMirror()
			},
			want:  oursStarting(nil),
			files: &shimTFiles{JSON: true, Mirror: true},
		},
		"error: cancelling the classification itself reads an unidentified holder with the synthesized refusal": {
			prepare: func(s *shimTReading) {
				s.ours()
				s.health = s.healthy
				s.auth.onIdentity = func(_ context.Context, pid int) {
					if pid == shimTHolder {
						s.cancel()
					}
				}
			},
			want:         shimTView{State: shimstate.RunningForeign, PID: shimTHolder, Owner: shimTOwner{Class: ownership.Unknown, PID: shimTHolder, Reason: unidentified("701"), Cause: "unidentified"}},
			ignoreHealth: true,
			files:        &shimTFiles{JSON: true, Mirror: true},
		},
		"error: cancelling after the classification observed the holder's executable synthesizes an owner without it": {
			prepare: func(s *shimTReading) {
				s.holder("/usr/bin/python3", "-m", "http.server")
				s.health = s.healthy
				s.legacy = s.cancel
			},
			want:         shimTView{State: shimstate.RunningForeign, PID: shimTHolder, Owner: shimTOwner{Class: ownership.Unknown, PID: shimTHolder, Reason: unidentified("701"), Cause: "unidentified"}},
			ignoreHealth: true,
			files:        &shimTFiles{JSON: true, Mirror: true},
		},
		"error: an invalid request reads an unidentified holder with the synthesized refusal, though healthy": {
			prepare: func(s *shimTReading) {
				s.authority.Records.Root = "relative/state"
				s.health = s.healthy
			},
			want: shimTView{State: shimstate.RunningForeign, Owner: shimTOwner{Class: ownership.Unknown, Reason: unidentified("unknown"), Cause: "unidentified"}, Health: healthy()},
		},
		"success: another install's Node gateway is refused, though healthy, and its record is not read again": {
			prepare: func(s *shimTReading) {
				s.holder("/usr/bin/node", shimTOtherRoot+"/bin/model-gateway.js", "serve-shim")
				s.legacy = s.removeMirror
				s.health = s.healthy
			},
			want:  shimTView{State: shimstate.RunningForeign, PID: shimTHolder, Image: shimTOtherRoot, Owner: shimTOwner{Class: ownership.Foreign, PID: shimTHolder, Reason: shimTForeignText, Image: shimTGatewayExe, Root: shimTOtherRoot}, Health: healthy()},
			files: &shimTFiles{JSON: true},
		},
		"success: this install's Node gateway is refused, though healthy, and its record is not read again": {
			prepare: func(s *shimTReading) {
				s.holder("/usr/bin/node", shimTThisRoot+"/bin/model-gateway.js", "serve-shim")
				s.legacy = s.removeMirror
				s.health = s.healthy
			},
			want:  shimTView{State: shimstate.RunningForeign, PID: shimTHolder, Image: shimTThisRoot, Owner: shimTOwner{Class: ownership.LegacyNode, PID: shimTHolder, Reason: shimTLegacyText, Image: shimTGatewayExe, Root: shimTThisRoot}, Health: healthy()},
			files: &shimTFiles{JSON: true},
		},
		"error: an unidentified holder is refused, though healthy, and no record is read or sampled for it": {
			prepare: func(s *shimTReading) {
				s.holder("/usr/bin/python3", "-m", "http.server")
				s.sampler.processes[shimTRecordedPID] = *live(shimTTokenA)
				s.legacy = s.removeMirror
				s.health = s.healthy
			},
			want:  shimTView{State: shimstate.RunningForeign, PID: shimTHolder, Owner: shimTOwner{Class: ownership.Unknown, PID: shimTHolder, Reason: unidentified("701"), Image: shimTGatewayExe, Cause: "unidentified"}, Health: healthy()},
			files: &shimTFiles{JSON: true},
		},
		"error: a holder that hides its command line is refused with its cause, its health still read, and no record is read for it": {
			prepare: func(s *shimTReading) {
				s.holder()
				s.auth.processes[shimTHolder] = shimTProcess{id: shimTSample(shimTHolder, shimTTokenA), hidden: true}
				s.removeMirror()
				s.health = s.healthy
			},
			want:  shimTView{State: shimstate.RunningForeign, PID: shimTHolder, Owner: shimTOwner{Class: ownership.Unknown, PID: shimTHolder, Reason: shimTHidden, Cause: "unreadable-command"}, Health: healthy()},
			files: &shimTFiles{JSON: true},
		},
		"error: a bound port without a resolved holder is refused and no record is read for it": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, live(shimTTokenA))
				s.auth.listener = procinfo.Listener{State: procinfo.ListenerUnresolved}
				s.removeMirror()
				s.health = s.healthy
			},
			want:  shimTView{State: shimstate.RunningForeign, Owner: shimTOwner{Class: ownership.PortOwned, Reason: unidentified("unknown"), Cause: "unidentified"}, Health: healthy()},
			files: &shimTFiles{JSON: true},
		},
		"success: an unowned port without a record is stopped": {
			want:  stopped(),
			files: &shimTFiles{},
		},
		"success: a healthy document from an unowned port without a record is stopped, not running-ours": {
			prepare: func(s *shimTReading) { s.health = s.healthy },
			want:    shimTView{State: shimstate.Stopped, Owner: shimTOwner{Class: ownership.Unowned}, Health: healthy()},
			files:   &shimTFiles{},
		},
		"success: an unusable record on an unowned port is stopped and left as it is": {
			prepare: func(s *shimTReading) {
				if err := os.WriteFile(s.jsonPath(), []byte(`{"pid":900,`), 0o600); err != nil {
					s.t.Fatal(err)
				}
				if err := os.WriteFile(s.mirrorPath(), []byte("900"), 0o600); err != nil {
					s.t.Fatal(err)
				}
			},
			want:      stopped(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json", "guardian.pid"},
		},
		"success: a recorded supervisor alive in its recorded lifetime is starting since its record's start": {
			prepare:   func(s *shimTReading) { s.recorded(shimTTokenA, live(shimTTokenA)) },
			want:      starting(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json"},
			samples:   []int{shimTRecordedPID},
		},
		// The source's "a matching start-time record identifies a command-hidden process without retiring it": the
		// recorded lifetime alone identifies the supervisor, so a live sample whose command line is empty keeps it.
		"success: a recorded supervisor alive in its recorded lifetime with an empty command line is starting and its record is kept": {
			prepare: func(s *shimTReading) {
				// shimTSample substitutes a command for an empty argv, so the sample's argv is emptied after it.
				hidden := shimTSample(shimTRecordedPID, shimTTokenA)
				hidden.Argv = []string{}
				s.recorded(shimTTokenA, &shimTProcess{id: hidden})
			},
			want:      starting(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json", "guardian.pid"},
			samples:   []int{shimTRecordedPID},
		},
		"success: a recorded supervisor whose live sample has no start token is kept": {
			prepare:   func(s *shimTReading) { s.recorded(shimTTokenA, live("")) },
			want:      starting(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json"},
			samples:   []int{shimTRecordedPID},
		},
		"success: a record without a start token is kept while its process lives": {
			prepare:   func(s *shimTReading) { s.recorded("", live(shimTTokenB)) },
			want:      starting(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json"},
			samples:   []int{shimTRecordedPID},
		},
		"success: a record without a start token is kept when the live sample has none either": {
			prepare:   func(s *shimTReading) { s.recorded("", live("")) },
			want:      starting(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json"},
			samples:   []int{shimTRecordedPID},
		},
		"success: an inconclusive sample keeps the record": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, &shimTProcess{err: fmt.Errorf("%w: pid sample incomplete", procinfo.ErrUnknown)})
			},
			want:      starting(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json"},
			samples:   []int{shimTRecordedPID},
		},
		"success: a sample refused by permissions keeps the record": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, &shimTProcess{err: fmt.Errorf("open /proc/900/stat: %w", os.ErrPermission)})
			},
			want:      starting(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json"},
			samples:   []int{shimTRecordedPID},
		},
		"success: a valid record whose mirror cannot be repaired is evidence of a live supervisor": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, live(shimTTokenA))
				s.breakMirror()
			},
			want:      starting(),
			files:     &shimTFiles{JSON: true, Mirror: true},
			unchanged: []string{"guardian.pid.json"},
			samples:   []int{shimTRecordedPID},
		},
		"error: the record of a gone supervisor is retired with one line": {
			prepare: func(s *shimTReading) { s.recorded(shimTTokenA, nil) },
			want:    stopped(),
			warn:    retired("PID 900 is gone"),
			files:   &shimTFiles{},
			samples: []int{shimTRecordedPID},
		},
		"error: the record of a number that another lifetime holds is retired with its command line": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, live(shimTTokenB, "/usr/bin/python3", "-m", "http.server"))
			},
			want:    stopped(),
			warn:    retired("PID 900 no longer belongs to this gateway: /usr/bin/python3 -m http.server"),
			files:   &shimTFiles{},
			samples: []int{shimTRecordedPID},
		},
		"error: the record of a number that another lifetime without a command line holds is retired": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, &shimTProcess{id: procinfo.Identity{PID: shimTRecordedPID, ParentPID: 1, Birth: shimTBirth, StartToken: shimTTokenB}})
			},
			want:    stopped(),
			warn:    retired("PID 900 no longer belongs to this gateway: not a gateway process"),
			files:   &shimTFiles{},
			samples: []int{shimTRecordedPID},
		},
		"error: a retirement that removed the record but not its mirror prints its line once": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, nil)
				s.breakMirror()
			},
			want:    stopped(),
			warn:    retired("PID 900 is gone"),
			files:   &shimTFiles{Mirror: true},
			samples: []int{shimTRecordedPID},
		},
		"error: a record replaced before the retirement is kept and nothing is printed": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, nil)
				s.sampler.onIdentity = func(context.Context, int) {
					if err := procinfo.WriteRecord(s.root, shimTRecordName, s.record(shimTRecordedPID, shimTTokenB, "generation-2")); err != nil {
						s.failf("publish the replacement: %v", err)
					}
				}
			},
			want:    stopped(),
			files:   &shimTFiles{JSON: true, Mirror: true},
			samples: []int{shimTRecordedPID},
			check: func(t *testing.T, s *shimTReading) {
				r, err := procinfo.ReadRecord(s.root, shimTRecordName)
				if err != nil {
					t.Fatalf("read the replacement: %v", err)
				}
				if diff := gocmp.Diff(s.record(shimTRecordedPID, shimTTokenB, "generation-2"), r); diff != "" {
					t.Errorf("the replacement record (-want +got):\n%s", diff)
				}
			},
		},
		"error: a retirement without a Warn writer still retires the record and writes nothing anywhere": {
			prepare: func(s *shimTReading) {
				s.recorded(shimTTokenA, nil)
				s.nilWarn = true
			},
			want:    stopped(),
			files:   &shimTFiles{},
			samples: []int{shimTRecordedPID},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// A row that requires a health document reads it from a port the test owns, so that a client that
			// ignores its port fails the address check.
			port := shimTPipePort
			if tt.want.Health != nil {
				port = shimTOwnedPort(t)
			}
			// The console capture's readers run outside the bubble, so that they never hold its fake time still.
			console := shimTConsole(t)
			synctest.Test(t, func(t *testing.T) {
				s := shimTNewReading(t)
				s.healthPort = port
				s.auth.listener = procinfo.Listener{State: procinfo.ListenerAbsent}
				if tt.prepare != nil {
					tt.prepare(s)
				}
				before := map[string]string{}
				for _, f := range tt.unchanged {
					before[f] = s.readFile(t, filepath.Join(s.root, f))
				}
				r := shimstate.Reader{
					Authority:  s.authority,
					Processes:  s.sampler,
					PublicPort: s.publicPort(),
					HealthPort: s.healthPort,
				}
				if !s.nilWarn {
					r.Warn = &s.warn
				}
				p := shimTServePipe(t, 0, s.answerAtOnce)
				close(s.ready)
				got, ok := shimTRead(t, r, s.ctx, s.cancel, func() { s.stop(); p.closeAll() })
				s.stop()
				p.finish()
				if !ok {
					return
				}
				s.mu.Lock()
				failures := slices.Clone(s.failures)
				s.mu.Unlock()
				for _, f := range failures {
					t.Error(f)
				}
				view := shimTViewOf(got)
				want := tt.want
				want.Owner.Reason = strings.ReplaceAll(want.Owner.Reason, "<port>", strconv.Itoa(int(s.publicPort())))
				if tt.ignoreHealth {
					view.Health, want.Health = nil, nil
				}
				if diff := gocmp.Diff(want, view); diff != "" {
					t.Errorf("reading (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.warn, s.warn.String()); diff != "" {
					t.Errorf("lines written on Warn (-want +got):\n%s", diff)
				}
				// At most one dial and one GET, each of the health port and never of the public one.
				p.check(t, 1, s.healthPort)
				if tt.files != nil {
					if diff := gocmp.Diff(*tt.files, s.files(t)); diff != "" {
						t.Errorf("record files after the reading (-want +got):\n%s", diff)
					}
				}
				for _, f := range tt.unchanged {
					if diff := gocmp.Diff(before[f], s.readFile(t, filepath.Join(s.root, f))); diff != "" {
						t.Errorf("%s changed (-before +after):\n%s", f, diff)
					}
				}
				if diff := gocmp.Diff(tt.samples, s.sampler.samples()); diff != "" {
					t.Errorf("process numbers sampled through Reader.Processes (-want +got):\n%s", diff)
				}
				if n := s.signalled.Load(); n != 0 {
					t.Errorf("the reading sent %d signals; it never signals", n)
				}
				if tt.check != nil {
					tt.check(t, s)
				}
			})
			if stdout, stderr := console(); stdout != "" || stderr != "" {
				t.Errorf("the reading wrote on the console; stdout %q, stderr %q", stdout, stderr)
			}
		})
	}

	t.Run("controlled time", func(t *testing.T) {
		// healthyResponse is a complete healthy answer on the wire.
		healthyResponse := shimTResponse("200 OK", nil, shimTHealthyBody, len(shimTHealthyBody))
		tests := map[string]struct {
			// prepare sets the case up and returns how the health server answers the one request on the server end
			// of an in-memory pipe; closed is closed when the server reads the end of the client's input.
			prepare func(s *shimTReading) func(conn net.Conn, closed <-chan struct{})
			want    shimTView
			files   shimTFiles
			samples []int
			// peerClosed requires that the client has closed every connection the seam handed it by the time Read
			// returned and every goroutine of the bubble settled, before the pipes are closed or any time passes.
			peerClosed bool
		}{
			"success: a healthy supervisor of this root is running-ours and its record is not read again": {
				prepare: func(s *shimTReading) func(net.Conn, <-chan struct{}) {
					s.ours()
					return func(conn net.Conn, closed <-chan struct{}) {
						// A further read of the record would repair the mirror this removes.
						if s.awaitResolved(shimTStillOpen(closed)) {
							s.removeMirror()
						}
						_, _ = io.WriteString(conn, healthyResponse)
					}
				},
				want:  shimTView{State: shimstate.RunningOurs, PID: shimTHolder, HasVersion: true, Version: "0.50.0", Owner: ours(), Health: healthy()},
				files: shimTFiles{JSON: true},
			},
			"success: the classification and the health read run at the same time": {
				prepare: func(s *shimTReading) func(net.Conn, <-chan struct{}) {
					s.ours()
					classifying, fetching := make(chan struct{}), make(chan struct{})
					var once sync.Once
					s.auth.onListener = func(context.Context) {
						once.Do(func() { close(classifying) })
						if !s.await(fetching) {
							s.failf("the classification was not running while the health read was: the health server was not asked within %v", shimTWatchdog)
						}
					}
					return func(conn net.Conn, closed <-chan struct{}) {
						close(fetching)
						if !s.await(classifying) {
							s.failf("the health read was not running while the classification was: no listener query within %v", shimTWatchdog)
						}
						_, _ = io.WriteString(conn, healthyResponse)
					}
				},
				want:  shimTView{State: shimstate.RunningOurs, PID: shimTHolder, HasVersion: true, Version: "0.50.0", Owner: ours(), Health: healthy()},
				files: shimTFiles{JSON: true, Mirror: true},
			},
			"success: a classification that returned before the caller cancelled the held exchange is still starting": {
				prepare: func(s *shimTReading) func(net.Conn, <-chan struct{}) {
					s.ours()
					return func(conn net.Conn, closed <-chan struct{}) {
						if s.awaitResolved(shimTStillOpen(closed)) {
							s.cancel()
						}
						<-closed
					}
				},
				want:       oursStarting(nil),
				files:      shimTFiles{JSON: true, Mirror: true},
				peerClosed: true,
			},
			"success: the record is consulted only after the whole health body arrived, so its replacement is read": {
				prepare: func(s *shimTReading) func(net.Conn, <-chan struct{}) {
					s.recorded(shimTTokenA, live(shimTTokenA))
					s.sampler.processes[shimTReplacementPID] = shimTProcess{id: shimTSample(shimTReplacementPID, shimTTokenB)}
					// Any read of the record through the store repairs the mirror; it must still be absent at the
					// barrier below.
					s.removeMirror()
					return func(conn net.Conn, closed <-chan struct{}) {
						if !s.awaitResolved(shimTStillOpen(closed)) {
							return
						}
						if _, err := io.WriteString(conn, "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{\"ok\":false,"); err != nil {
							s.failf("send the headers and the start of the body: %v", err)
							return
						}
						synctest.Wait()
						if early := s.sampler.samples(); len(early) != 0 {
							s.failf("PID %v was sampled after the headers, before the end of the health body", early)
						}
						switch _, err := os.Lstat(s.mirrorPath()); {
						case err == nil:
							s.failf("the record was read through the store after the headers, before the end of the health body: its mirror was repaired")
						case !errors.Is(err, fs.ErrNotExist):
							s.failf("inspect the mirror: %v", err)
						}
						replacement := s.record(shimTReplacementPID, shimTTokenB, "generation-2")
						replacement.StartedAt = shimTOtherSince
						if err := procinfo.WriteRecord(s.root, shimTRecordName, replacement); err != nil {
							s.failf("publish the replacement: %v", err)
						}
						_, _ = io.WriteString(conn, `"supervisorVersion":"0.50.0"}`)
					}
				},
				want: shimTView{
					State: shimstate.Starting, PID: shimTReplacementPID, Since: shimTOtherSince, Owner: shimTOwner{Class: ownership.Unowned},
					Health: &shimTParsed{HasServingVersion: true, ServingVersion: "0.50.0", Document: `{"ok":false,"supervisorVersion":"0.50.0"}`},
				},
				files:   shimTFiles{JSON: true, Mirror: true},
				samples: []int{shimTReplacementPID},
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				port := shimTPipePort
				if tt.want.Health != nil {
					port = shimTOwnedPort(t)
				}
				synctest.Test(t, func(t *testing.T) {
					s := shimTNewReading(t)
					s.healthPort = port
					serve := tt.prepare(s)
					p := shimTServePipe(t, 0, func(conn net.Conn, closed <-chan struct{}) {
						select {
						case <-s.ready:
						case <-s.released:
							return
						}
						serve(conn, closed)
					})
					r := shimstate.Reader{Authority: s.authority, Processes: s.sampler, PublicPort: s.pubPort, HealthPort: s.healthPort, Warn: &s.warn}
					close(s.ready)
					got, ok := shimTRead(t, r, s.ctx, s.cancel, func() { s.stop(); p.closeAll() })
					if tt.peerClosed {
						synctest.Wait()
						if dialling, open := p.settled(); dialling > 0 || open > 0 {
							t.Errorf("Read returned after the cancellation with %d dials in progress and %d connections the seam handed out still not closed by the client", dialling, open)
						}
					}
					s.stop()
					p.finish()
					if !ok {
						return
					}
					s.mu.Lock()
					failures := slices.Clone(s.failures)
					s.mu.Unlock()
					for _, f := range failures {
						t.Error(f)
					}
					if diff := gocmp.Diff(tt.want, shimTViewOf(got)); diff != "" {
						t.Errorf("reading (-want +got):\n%s", diff)
					}
					if w := s.warn.String(); w != "" {
						t.Errorf("lines written on Warn: %q; want none", w)
					}
					p.check(t, 1, s.healthPort)
					if diff := gocmp.Diff(tt.files, s.files(t)); diff != "" {
						t.Errorf("record files after the reading (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(tt.samples, s.sampler.samples()); diff != "" {
						t.Errorf("process numbers sampled through Reader.Processes (-want +got):\n%s", diff)
					}
					if n := s.signalled.Load(); n != 0 {
						t.Errorf("the reading sent %d signals; it never signals", n)
					}
				})
			})
		}
	})
}
