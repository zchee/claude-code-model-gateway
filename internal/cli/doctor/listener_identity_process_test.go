// Copyright 2026 The claude-model-gateway Authors.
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

//go:build process && (linux || darwin)

package doctor_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/doctor"
	statuscli "github.com/zchee/claude-model-gateway/internal/cli/status"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

// The rows in this file and in the listener tables of legacy_matrix_process_test.go and
// failure_predicates_process_test.go put a real process on the public port and read what doctor decides about it.
//
// A legacy Node listener is a child process, started through gatewaytest's helper dispatch, whose command line names
// <install root>/bin/model-gateway.js. That command line is the evidence the ownership package identifies a Node
// gateway by; no Node interpreter runs. An owned Go supervisor is the gatewaytest native stand-in, started through
// gatewaytest's fixture runner as serve-shim, with this state root's guardian record naming its sampled identity. No
// row tells the code under test what the holder is.
//
// Every child runs through gatewaytest (HelperCommand and RunFixtureWithinStarted), every row gives the call a TMPDIR
// inside its own home, and every doctor run is bounded by a deadline derived from the end of the holder it samples.
// This process closes a descriptor it handed to a child only after the runner's Start returned: a child's ready report
// or connection shows that the child has its copy, not that Start is done reading this process's.

const (
	// docLstTNodeHelper is the dispatch name of the child that holds the public port under a Node gateway's command
	// line and answers /healthz and /v1/models on it.
	docLstTNodeHelper = "doctor-node-listener"
	// docLstTRequestPrefix starts each line the Node listener child prints for one request it answered.
	docLstTRequestPrefix = "doctor-node-request: "
	// docLstTProbeBudget is the ownership probe budget every row gives the call, in milliseconds (the platform
	// default outside Windows). One resolution makes at most two inspections of it.
	docLstTProbeBudget = "2000"
	// docLstTStandInLife is the native stand-in's own lifetime from its image entry: it ends itself then.
	docLstTStandInLife = 15 * time.Second
	// docLstTStandInLimit is the runner's bound on the stand-in, beyond its own lifetime.
	docLstTStandInLimit = 20 * time.Second
	// docLstTHelperLimit is the runner's bound on the Node listener child, the longest gatewaytest allows; the child
	// has no alarm of its own, so this is its end.
	docLstTHelperLimit = 30 * time.Second
	// docLstTHandshake bounds the wait for a holder to report ready.
	docLstTHandshake = 5 * time.Second
	// docLstTHolderBound caps the time spent retrying before doctor runs.
	// The run refuses an inconclusive fixture if the two proofs leave the stand-in too little time for doctor.
	docLstTHolderBound = 3 * time.Second
	// docLstTHolderPause spaces ownership inspections while a holder is not yet visible.
	docLstTHolderPause = 50 * time.Millisecond
	// docLstTRunBudget bounds one doctor run; docLstTReleaseMargin is kept between the run's deadline and its holder's
	// end so that the holder can still be released; a run that would get less than docLstTMinRun is not started.
	docLstTRunBudget     = 8 * time.Second
	docLstTReleaseMargin = time.Second
	docLstTMinRun        = 3 * time.Second
	// docLstTJoinBound bounds a wait for a released holder to exit.
	docLstTJoinBound = 5 * time.Second
	// docLstTGeneration is the generation of the owned supervisor's guardian record.
	docLstTGeneration = "doctor-rows-generation"
)

// Health and listing documents of the listener whose sample doctor reads.
const (
	docLstTStaleVersion  = "0.56.3"
	docLstTStaleHealth   = `{"ok":true,"version":"0.56.3","supervisorVersion":"0.56.3","models":1,"proxyRecovery":true}`
	docLstTCurrentHealth = `{"ok":true,"version":"1.2.3","supervisorVersion":"1.2.3","models":12,"proxyRecovery":true}`
	// docLstTVersionlessHealth answers ready without any serving version.
	docLstTVersionlessHealth = `{"ok":true,"models":12,"proxyRecovery":true}`
	// docLstTStartingHealth is a supervisor that answers but is not ready.
	docLstTStartingHealth = `{"ok":false,"version":"1.2.3"}`
	// docLstTLegacyListing advertises a Codex model under its undecorated id, which the installed policy advertises
	// as claude-gpt-6-astra[1m], and one id the installed policy does not have at all.
	docLstTLegacyListing = `{"object":"list","data":[{"id":"claude-gpt-6-astra"},{"id":"claude-legacy/pre-migration-only[1m]"}]}`
	// docLstTMatchingListing advertises exactly the installed policy's gateway ids.
	docLstTMatchingListing = `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]"}]}`
	// docLstTMissingID is the installed policy's id that docLstTLegacyListing lacks; docLstTExtraID is an id it has
	// that the installed policy does not.
	docLstTMissingID = "claude-gpt-6-astra[1m]"
	docLstTExtraID   = "claude-legacy/pre-migration-only[1m]"
	// docLstTUndecoratedID is docLstTLegacyListing's id that the installed policy advertises only as docLstTMissingID.
	docLstTUndecoratedID = "claude-gpt-6-astra"
)

// The records the doctor contract spells out for a proven legacy Node listener and for the journal, without prefix or
// final full stop.
const (
	docLstTNodeNoJournal     = "legacy-node; " + docLstTRemedyText
	docLstTNodeUnfinished    = "legacy-node blocks unfinished migration"
	docLstTNodeCommitted     = "legacy-node unexpected after Go commit"
	docLstTNodeRolledBack    = "legacy-node; rollback complete; " + docLstTRemedyText
	docLstTVersionNA         = "installed Go serving-version comparison: not applicable to legacy-node"
	docLstTPolicyNA          = "live shim model ids: not applicable to legacy-node"
	docLstTJournalForward    = "migration journal: forward, pending install" + docLstTRemedy + docLstTKeepFilesAdvice
	docLstTJournalReverse    = "migration journal: rollback, pending restore" + docLstTRemedy + docLstTKeepFilesAdvice
	docLstTJournalRolledBack = "migration journal: rolled back"
)

// Today's records of the live listing comparison: a match, and the start of an unavailable listing.
const (
	docLstTPolicyPass        = "live shim model ids: PASS (match the installed policy)"
	docLstTPolicyUnavailable = "live shim model ids: unavailable ("
)

// TestGatewayFixtureHelper dispatches the child processes this package launches through gatewaytest.
func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{
		docLstTNodeHelper: func(_ testing.TB, args []string) { docLstTServeNode(t, args) },
	})
}

// docLstTServeNode is the child: it serves the inherited listener (descriptor 4) until the release pipe (descriptor
// 6) reaches its end of stream, and writes its own process number and a newline to the ready pipe (descriptor 5)
// once it serves. When it is released it prints one line per request it answered, in order. Its arguments are the
// Node gateway's script path, which only names the process, the /healthz body, the /v1/models status and the
// /v1/models body.
func docLstTServeNode(t testing.TB, args []string) {
	if len(args) != 4 {
		t.Fatalf("node listener helper: got %d arguments, want 4", len(args))
	}
	health, models := args[1], args[3]
	status, err := strconv.Atoi(args[2])
	if err != nil {
		t.Fatalf("node listener helper: models status %q: %v", args[2], err)
	}
	listenerFile, ready, release := os.NewFile(4, "public listener"), os.NewFile(5, "ready pipe"), os.NewFile(6, "release pipe")
	if listenerFile == nil || ready == nil || release == nil {
		t.Fatal("node listener helper: missing inherited descriptors")
	}
	ln, err := net.FileListener(listenerFile)
	if err != nil {
		t.Fatalf("node listener helper: adopt the listener: %v", err)
	}
	if err := listenerFile.Close(); err != nil {
		t.Fatalf("node listener helper: close the inherited listener descriptor: %v", err)
	}
	var (
		mu       sync.Mutex
		requests []string
	)
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.Path)
		mu.Unlock()
		switch r.Method + " " + r.URL.Path {
		case "GET /healthz":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, health)
		case "GET /v1/models":
			if models != "" {
				w.Header().Set("Content-Type", "application/json")
			}
			w.WriteHeader(status)
			_, _ = io.WriteString(w, models)
		default:
			http.NotFound(w, r)
		}
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	if _, err := fmt.Fprintf(ready, "%d\n", os.Getpid()); err != nil {
		t.Errorf("node listener helper: report ready: %v", err)
	}
	_ = ready.Close()
	_, _ = io.Copy(io.Discard, release)
	_ = release.Close()
	_ = srv.Close()
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		t.Errorf("node listener helper: serve: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, r := range requests {
		fmt.Println(docLstTRequestPrefix + r)
	}
}

// docLstTNode is a running Node listener child. Its row is its only owner and joins it on every path.
type docLstTNode struct {
	port     string
	pid      int
	launched time.Time
	// exited is closed by the launcher goroutine once the runner returned; started says whether the runner started
	// the child, and exitErr is the runner's result. startDone is closed by the runner once its Start returned.
	exited    chan struct{}
	startDone chan struct{}
	started   bool
	exitErr   error
	release   *os.File
	// readyW is this process's copy of the ready pipe's write end. It is closed exactly once: when the runner returned,
	// so that a child that exited without reporting ends the read with a clean end of file, or once the child reported.
	readyW    *os.File
	readyOnce sync.Once
	// parent holds this process's copies of the listener and the release pipe's child end; kept holds this process's
	// copy of the listener for a row that wants the listener to have two holders.
	parent   []*os.File
	kept     *os.File
	stdout   docCliTBuffer
	stderr   docCliTBuffer
	released bool
}

// docLstTStartNode starts a child that holds a fresh loopback listener under a command line naming script and serves
// health and models on it, and waits until it serves. Unless keepParent is set, this process keeps no copy of the
// listener once the child reported, so the child is its only holder; with keepParent this process keeps one copy and
// never accepts on it, so the listener has two holders and only the child answers.
func docLstTStartNode(t *testing.T, f *docCliTFixture, script, health, models string, keepParent bool) *docLstTNode {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fixture error: listen on a loopback port: %v", err)
	}
	tcp, ok := ln.(*net.TCPListener)
	if !ok {
		_ = ln.Close()
		t.Fatalf("fixture error: listener %T is not TCP", ln)
	}
	listener, err := tcp.File()
	_ = ln.Close()
	if err != nil {
		t.Fatalf("fixture error: duplicate the listener: %v", err)
	}
	readyR, readyW, err := os.Pipe()
	if err != nil {
		_ = listener.Close()
		t.Fatalf("fixture error: create the ready pipe: %v", err)
	}
	releaseR, releaseW, err := os.Pipe()
	if err != nil {
		_, _, _ = listener.Close(), readyR.Close(), readyW.Close()
		t.Fatalf("fixture error: create the release pipe: %v", err)
	}
	status := http.StatusOK
	if models == "" {
		status = http.StatusServiceUnavailable
	}
	// The child's environment is a copy, so that a row that changes the fixture's environment afterwards does not
	// race with the launcher reading it.
	env := maps.Clone(f.env)
	cmd, err := env.HelperCommand(t, docLstTNodeHelper, script, health, strconv.Itoa(status), models)
	if err != nil {
		_, _, _, _, _ = listener.Close(), readyR.Close(), readyW.Close(), releaseR.Close(), releaseW.Close()
		t.Fatalf("fixture error: prepare the node listener helper: %v", err)
	}
	n := &docLstTNode{
		port:      strconv.Itoa(tcp.Addr().(*net.TCPAddr).Port),
		exited:    make(chan struct{}),
		startDone: make(chan struct{}),
		release:   releaseW,
		readyW:    readyW,
		parent:    []*os.File{releaseR},
	}
	if keepParent {
		n.kept = listener
	} else {
		n.parent = append(n.parent, listener)
	}
	cmd.ExtraFiles = []*os.File{listener, readyW, releaseR}
	cmd.Stdout, cmd.Stderr = &n.stdout, &n.stderr
	n.launched = time.Now()
	go func() {
		n.exitErr = env.RunFixtureWithinStarted(cmd, docLstTHelperLimit, func() { close(n.startDone) })
		n.started = cmd.Process != nil
		// The parent's copy of the write end is closed before completion is published, so the launcher has no step
		// left once a waiter sees exited closed.
		n.closeReadyW()
		close(n.exited)
	}()
	t.Cleanup(func() { n.finish(t) })

	pid, err := docLstTReadReady(readyR, time.Now().Add(docLstTHandshake))
	_ = readyR.Close()
	if err != nil {
		docLstTStartFailed(t, "the node listener helper did not report ready", err, docLstTCleanPIDEnd(err), n.exited, func() (bool, error) { return n.started, n.exitErr }, func() string {
			return "; stderr:\n" + n.stderr.String()
		})
	}
	n.pid = pid
	// The child reported, so it has its copies; this process's copies may still be in use by the runner's Start until
	// it returned. Once it did, dropping them leaves the child the listener's only holder (unless the row keeps one)
	// and lets the release pipe's end of stream follow the close of releaseW alone.
	docLstTAwaitStart(n.startDone, n.exited)
	n.closeParent(t)
	n.closeReadyW()
	return n
}

func (n *docLstTNode) closeReadyW() { n.readyOnce.Do(func() { _ = n.readyW.Close() }) }

// docLstTAwaitStart returns once the runner's Start returned: startDone is closed when it returned without error, and
// exited once the runner returned, which it does only after any Start it made returned, also when it refused the
// launch or Start failed. Only then may this process close a descriptor it handed to the holder. A caller waits after
// the holder reported or connected, so its exec is done and Start returns at once; a runner that never started the
// holder returns at once too.
func docLstTAwaitStart(startDone, exited <-chan struct{}) {
	select {
	case <-startDone:
	case <-exited:
	}
}

// docLstTStartFailed ends a row whose holder missed the milestone its launch waits for: the helper's ready line or the
// stand-in's ready report. earlyExit says whether the primary result is the one a holder that exited before the
// milestone gives: a clean end of file before any byte of the report. Any other primary result is a fixture error with
// its own cause at once, whatever the holder does afterwards. A clean end waits at most the join bound for the runner
// and is classified by docLstTStartLabel; stderr is read only after the runner returned. Both labels end the row
// without a verdict about doctor and as a failed row. The cleanup registered at the launch joins the holder on every
// path.
func docLstTStartFailed(t *testing.T, what string, primary error, earlyExit bool, exited <-chan struct{}, ran func() (started bool, err error), stderr func() string) {
	t.Helper()
	if !earlyExit {
		t.Fatalf("fixture error: %s: %v", what, primary)
	}
	select {
	case <-exited:
	case <-time.After(docLstTJoinBound):
		t.Fatalf("fixture error: %s: %v; the holder was still running %v later", what, primary, docLstTJoinBound)
	}
	started, runnerErr := ran()
	t.Fatalf("%s %s: %v (the runner started the holder: %t; the runner returned: %v)%s", docLstTStartLabel(earlyExit, started, runnerErr), what, primary, started, runnerErr, stderr())
}

// docLstTFixtureError starts the failure of a row whose fixture failed with a cause of its own.
const docLstTFixtureError = "fixture error:"

// docLstTStartLabel is the label of a missed start milestone. Only a primary result that is a clean end before the
// report (earlyExit), from a holder the runner started and that ended on its own, gives INCONCLUSIVE FIXTURE; every
// other case is a fixture error.
func docLstTStartLabel(earlyExit, started bool, runnerErr error) string {
	if earlyExit && started && docLstTNaturalEnd(runnerErr) {
		return docLstTInvalidFixture
	}
	return docLstTFixtureError
}

// docLstTNaturalEnd reports whether the runner's result is a holder that ended on its own: nil, or exactly one exit
// status of a process that exited (not one ended by a signal), possibly inside a join that holds nothing else. A
// cancellation or deadline of the runner, a joined cleanup error and any other error are not.
func docLstTNaturalEnd(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	for {
		multi, ok := err.(interface{ Unwrap() []error })
		if !ok {
			break
		}
		errs := multi.Unwrap()
		if len(errs) != 1 {
			return false
		}
		err = errs[0]
	}
	exit, ok := err.(*exec.ExitError) //nolint:errorlint // Only a direct exit status is a natural end.
	return ok && exit.ProcessState != nil && exit.Exited()
}

// docLstTCleanPIDEnd reports whether the helper's ready read ended with a clean end of file before any byte.
func docLstTCleanPIDEnd(err error) bool { return err == io.EOF } //nolint:errorlint // docLstTReadReady returns the end of file itself only before any byte.

// docLstTCleanReadyEnd reports whether a stand-in's ready report failed with exactly the native receive wrapper of a
// clean end of file before any byte of the READY header: gatewaytest.ErrNativeProtocol and io.EOF, and nothing else. A
// partial header, a deadline, a closed peer, a protocol error and a close error joined to the read error are not.
func docLstTCleanReadyEnd(err error) bool {
	multi, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return false
	}
	errs := multi.Unwrap()
	return len(errs) == 2 && errs[0] == gatewaytest.ErrNativeProtocol && errs[1] == io.EOF //nolint:errorlint // Identity of the two wrapped values is the classification.
}

// docLstTReadReady reads the child's process number line from r. A complete line wins over an end of file read with
// it. It returns io.EOF itself for an end of file before any byte, io.ErrUnexpectedEOF wrapped for an end after part of
// a line, a *strconv.NumError for a line that is not a process number, and the read error otherwise.
func docLstTReadReady(r *os.File, deadline time.Time) (int, error) {
	if err := r.SetReadDeadline(deadline); err != nil {
		return 0, err
	}
	var line []byte
	buf := make([]byte, 16)
	for !slices.Contains(line, '\n') {
		n, err := r.Read(buf)
		line = append(line, buf[:n]...)
		if len(line) > 32 {
			return 0, fmt.Errorf("ready line too long: %q", line)
		}
		if slices.Contains(line, '\n') {
			break
		}
		switch {
		case err == io.EOF && len(line) == 0:
			return 0, io.EOF
		case errors.Is(err, io.EOF):
			return 0, fmt.Errorf("partial ready line %q: %w", line, io.ErrUnexpectedEOF)
		case err != nil:
			return 0, fmt.Errorf("read %q: %w", line, err)
		}
	}
	text, _, _ := strings.Cut(string(line), "\n")
	return strconv.Atoi(text)
}

func (n *docLstTNode) closeParent(t *testing.T) {
	for _, file := range n.parent {
		if err := file.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Errorf("close this process's copy of %s: %v", file.Name(), err)
		}
	}
	n.parent = nil
}

// end is when the runner ends the child at the latest.
func (n *docLstTNode) end() time.Time { return n.launched.Add(docLstTHelperLimit) }

// releaseAfterRun lets the child exit once the unit has sampled the port and joins it. It returns why doctor's sample
// of the port is not valid evidence, or nil: a child that had already exited may have stopped holding the port before
// doctor sampled it, and a child that did not exit normally within the join bound was not the holder the row
// arranged.
func (n *docLstTNode) releaseAfterRun() error {
	select {
	case <-n.exited:
		return fmt.Errorf("the node listener helper holding :%s exited before it was released (%w); doctor may have sampled a vacant port; stderr:\n%s", n.port, n.exitErr, n.stderr.String())
	default:
	}
	n.released = true
	_ = n.release.Close()
	select {
	case <-n.exited:
		if n.exitErr != nil {
			return fmt.Errorf("the released node listener helper on :%s ended with %w, want a normal exit; stderr:\n%s", n.port, n.exitErr, n.stderr.String())
		}
		return nil
	case <-time.After(docLstTJoinBound):
		return fmt.Errorf("the released node listener helper on :%s did not exit within %v", n.port, docLstTJoinBound)
	}
}

// requests returns the requests the child answered, in order. It is valid once the child exited.
func (n *docLstTNode) requests() []string {
	var out []string
	for line := range strings.Lines(n.stdout.String()) {
		if r, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), docLstTRequestPrefix); ok {
			out = append(out, r)
		}
	}
	return out
}

// finish joins the child on every path. The runner bounds the child's life, so the wait is bounded.
func (n *docLstTNode) finish(t *testing.T) {
	if !n.released {
		_ = n.release.Close()
	}
	<-n.exited
	n.closeParent(t)
	n.closeReadyW()
	if n.kept != nil {
		if err := n.kept.Close(); err != nil {
			t.Errorf("close this process's copy of the shared listener: %v", err)
		}
	}
	t.Logf("node listener helper PID %d on :%s exited: %v", n.pid, n.port, n.exitErr)
}

// docLstTOwned is a native stand-in that holds the public port as this state root's supervisor.
type docLstTOwned struct {
	peer     *gatewaytest.NativePeer
	launched time.Time
	// exited is closed by the launcher goroutine once the runner returned; started says whether the runner started
	// the stand-in, and exitErr is the runner's result. startDone is closed by the runner once its Start returned.
	exited    chan struct{}
	startDone chan struct{}
	started   bool
	exitErr   error
	parent    []*os.File
	port      string
	pid       int
	released  bool
}

// docLstTStartOwned stages the native stand-in in a sandbox of its own, outside the fixture's home, runs it through
// gatewaytest's fixture runner as "<staged image> serve-shim" holding a fresh loopback listener, and waits until it
// reports ready. The peer's kernel process ID is admitted only after an independent sample shows it is this
// process's direct child running the staged image.
func docLstTStartOwned(t *testing.T) *docLstTOwned {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: %s is not set; run the process tier through make", gatewaytest.NativeImageKey)
	}
	sandbox, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture error: resolve the stand-in sandbox: %v", err)
	}
	stage, tmp := filepath.Join(sandbox, "stage"), filepath.Join(sandbox, "tmp")
	for _, d := range []string{stage, tmp} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatalf("fixture error: create %s: %v", d, err)
		}
	}
	trial, err := gatewaytest.PrepareNativeFixture(gatewaytest.NewEnv(sandbox, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}), stage, gatewaytest.NativeStandIn, false)
	if err != nil {
		t.Fatalf("fixture error: stage the stand-in: %v", err)
	}
	// Registered first, so that it runs after the owner joined the stand-in.
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("close the stand-in's trial: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: the staged stand-in does not verify: %v", err)
	}
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fixture error: listen on a loopback port: %v", err)
	}
	tcp, ok := ln.(*net.TCPListener)
	if !ok {
		_ = ln.Close()
		t.Fatalf("fixture error: listener %T is not TCP", ln)
	}
	listener, err := tcp.File()
	_ = ln.Close()
	if err != nil {
		t.Fatalf("fixture error: duplicate the listener: %v", err)
	}
	h := &docLstTOwned{exited: make(chan struct{}), startDone: make(chan struct{}), parent: []*os.File{listener}, port: strconv.Itoa(tcp.Addr().(*net.TCPAddr).Port)}
	// The launch environment names the stand-in's own sandbox and a TMPDIR inside it, and not the image locator.
	runEnv := gatewaytest.NewEnv(sandbox, nil, nil, map[string]string{"TMPDIR": tmp})
	cmd := &exec.Cmd{Path: path, Args: []string{path, "serve-shim"}, Dir: sandbox, ExtraFiles: []*os.File{listener}}
	h.launched = time.Now()
	go func() {
		h.exitErr = runEnv.RunFixtureWithinStarted(cmd, docLstTStandInLimit, func() { close(h.startDone) })
		h.started = cmd.Process != nil
		close(h.exited)
	}()
	t.Cleanup(func() { h.finish(t) })

	// The accept ends at the handshake bound or at once when the stand-in already exited.
	acceptCtx, cancel := context.WithTimeout(t.Context(), docLstTHandshake)
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-h.exited:
			cancel()
		case <-acceptCtx.Done():
		}
	})
	peer, err := trial.Accept(acceptCtx, gatewaytest.NativeStandIn)
	cancel()
	wg.Wait()
	if err != nil {
		// A stand-in that exited before it connected and a peer that failed authentication give Accept the same
		// error, so its origin is ambiguous and it is a fixture error with its own cause.
		t.Fatalf("%s accept the stand-in: %v", docLstTFixtureError, err)
	}
	h.peer = peer
	// The stand-in connected, so it holds its copy of the listener now; this process drops its own once the runner's
	// Start, which may still be reading it, returned.
	docLstTAwaitStart(h.startDone, h.exited)
	h.closeParent(t)
	// The identity and the admission of an accepted peer are not milestones a started holder can miss by exiting:
	// their failures are fixture errors of their own, whatever the stand-in does afterwards.
	id, err := procinfo.New(nil).Identity(t.Context(), peer.PID())
	if err != nil || id.ParentPID != os.Getpid() || !slices.Equal(id.Argv, []string{path, "serve-shim"}) {
		t.Fatalf("fixture error: the accepted stand-in PID %d is not this process's child running %s serve-shim (parent %d, argv %q, err %v)", peer.PID(), path, id.ParentPID, id.Argv, err)
	}
	h.pid = peer.PID()
	if err := peer.Admit(h.pid); err != nil {
		t.Fatalf("fixture error: admit the stand-in: %v", err)
	}
	if _, err := peer.ReadReady(t.Context()); err != nil {
		docLstTStartFailed(t, "the stand-in did not report ready", err, docLstTCleanReadyEnd(err), h.exited, func() (bool, error) { return h.started, h.exitErr }, func() string { return "" })
	}
	return h
}

func (h *docLstTOwned) closeParent(t *testing.T) {
	for _, file := range h.parent {
		if err := file.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Errorf("close this process's copy of %s: %v", file.Name(), err)
		}
	}
	h.parent = nil
}

// end is when the stand-in ends itself: its lifetime counts from its image entry, which follows the launch.
func (h *docLstTOwned) end() time.Time { return h.launched.Add(docLstTStandInLife) }

// releaseAfterRun lets the stand-in exit and joins it. It returns why doctor's sample of the port is not valid
// evidence, or nil: a stand-in that had already exited, or that cannot be released, may have ended on its own alarm,
// and with it its hold on the port, before doctor sampled the port; one that did not exit normally within the join
// bound was not the holder the row arranged.
func (h *docLstTOwned) releaseAfterRun(ctx context.Context) error {
	select {
	case <-h.exited:
		return fmt.Errorf("the stand-in holding :%s exited before it was released (%w); doctor may have sampled a vacant port", h.port, h.exitErr)
	default:
	}
	ctx, cancel := context.WithDeadline(ctx, h.end())
	defer cancel()
	if err := h.peer.Release(ctx); err != nil {
		return fmt.Errorf("the stand-in holding :%s could not be released (%w); it may have stopped holding the port before doctor sampled it", h.port, err)
	}
	h.released = true
	select {
	case <-h.exited:
		if h.exitErr != nil {
			return fmt.Errorf("the released stand-in on :%s ended with %w, want a normal exit", h.port, h.exitErr)
		}
		return nil
	case <-time.After(docLstTJoinBound):
		return fmt.Errorf("the released stand-in on :%s did not exit within %v", h.port, docLstTJoinBound)
	}
}

// finish joins the stand-in on every path. An unreleased stand-in ends when its control connection closes or at its
// own alarm, and the runner ends it at its limit, so the wait is bounded.
func (h *docLstTOwned) finish(t *testing.T) {
	if h.peer != nil && !h.released {
		_ = h.peer.Close()
	}
	<-h.exited
	h.closeParent(t)
	t.Logf("stand-in PID %d on :%s exited: %v", h.pid, h.port, h.exitErr)
}

// docLstTKind is the holder of the public port a row arranges.
type docLstTKind string

const (
	// docLstTNodeSame is this install's Node gateway on the public port, and the listing is read on that port
	// because no worker port is configured.
	docLstTNodeSame docLstTKind = "legacy-node-sampled-listener"
	// docLstTNodeSameWorker is the same, with the worker port configured explicitly as the public port.
	docLstTNodeSameWorker docLstTKind = "legacy-node-worker-port-is-public-port"
	// docLstTNodeSplit is this install's Node gateway on the public port, and the listing is read on a worker port
	// another process (this test process) holds.
	docLstTNodeSplit docLstTKind = "legacy-node-uncorrelated-listing"
	// docLstTGoReady, docLstTGoStale and docLstTGoStarting are this state root's supervisor on the public port; the
	// listing on the worker port answers ready at the installed version, ready at an older version, or not ready.
	docLstTGoReady    docLstTKind = "owned-go-ready"
	docLstTGoStale    docLstTKind = "owned-go-stale"
	docLstTGoStarting docLstTKind = "owned-go-starting"
	// docLstTForeign is another install's Node gateway on the public port; the worker port answers.
	docLstTForeign docLstTKind = "other-install"
	// docLstTUnknown is a holder the ownership package cannot identify (this test process, the stock fixture) on the
	// public port; the worker port answers.
	docLstTUnknown docLstTKind = "unidentified-occupant"
	// docLstTInconclusive is this install's Node gateway on the public port whose listener this test process also
	// holds: the sample of its holder is ambiguous, so its identity is not proven. The listing is read on that port.
	docLstTInconclusive docLstTKind = "inconclusive-sample"
	// docLstTVacant is a public port nobody listens on and nobody else can bind while the row runs; the listing is
	// read on that port.
	docLstTVacant docLstTKind = "vacant"
)

// docLstTJournal is the migration history a row places.
type docLstTJournal string

const (
	docLstTNoJournal  docLstTJournal = "no-journal"
	docLstTForward    docLstTJournal = "forward-unfinished"
	docLstTReverse    docLstTJournal = "reverse-unfinished"
	docLstTCommitted  docLstTJournal = "committed"
	docLstTRolledBack docLstTJournal = "rolled-back"
	docLstTInvalid    docLstTJournal = "invalid"
	// docLstTUnreadable makes the migration root a regular file.
	docLstTUnreadable docLstTJournal = "unreadable"
	// docLstTAmbiguous is an older journal left unfinished followed by a later committed one.
	docLstTAmbiguous docLstTJournal = "ambiguous"
)

// docLstTScene is what a row arranges before doctor runs.
type docLstTScene struct {
	kind    docLstTKind
	journal docLstTJournal
	// historyInState places the journal below the runtime state directory instead of the legacy directory.
	historyInState bool
	// health and models are the /healthz body and the /v1/models body of the listener doctor reads the listing on;
	// an empty models answers 503. docLstTSceneOf fills them from the kind.
	health string
	models string
	// opts are the fixture's remaining options (proxy, auth, hosts file, state override).
	opts docCliTOptions
	// legacyRegistry adds this plugin's installed-plugin registry entry, which says nothing about the listener.
	legacyRegistry bool
}

// docLstTSceneOf returns the scene of kind and journal with the listener documents the kind is defined by.
func docLstTSceneOf(kind docLstTKind, journal docLstTJournal) docLstTScene {
	s := docLstTScene{kind: kind, journal: journal, health: docLstTCurrentHealth}
	switch kind {
	case docLstTNodeSame, docLstTNodeSameWorker, docLstTNodeSplit, docLstTGoStale, docLstTInconclusive:
		s.health, s.models = docLstTStaleHealth, docLstTLegacyListing
	case docLstTGoStarting:
		s.health = docLstTStartingHealth
	}
	return s
}

// docLstTWorld is an arranged row.
type docLstTWorld struct {
	f           *docCliTFixture
	kind        docLstTKind
	journal     docLstTJournal
	publicPort  string
	listingPort string
	holderPID   int
	stableCmd   string
	node        *docLstTNode
	owned       *docLstTOwned
	// want is the class the ownership package must find on the public port before and after the row's setup.
	want ownership.Class
	// scene is what the row arranged, with the listener documents filled in.
	scene docLstTScene
	// hold is the active upstream hold placeHold planted, with the times it was planted with.
	hold, holdObserved, holdExpires string
}

// docLstTArrange builds the fixture, gives the call a TMPDIR inside its home, puts the scene's holder on the public
// port, proves with the ownership package that the holder is what the row says it is (and, when the listing is read
// on another port, who holds that port), wires the project to the public port and places the journal. For an owned
// supervisor the guardian record's decimal mirror is then removed, so that any repair of it shows in the inventory.
func docLstTArrange(t *testing.T, s docLstTScene) *docLstTWorld {
	t.Helper()
	opts := s.opts
	opts.listingHealthBody = s.health
	if s.models != "" {
		opts.listingModelsStatus = http.StatusOK
		opts.listingModelsBody = s.models
	}
	f := docCliTNewFixture(t, opts)
	f.env["CODEX_GATEWAY_PROBE_TIMEOUT_MS"] = docLstTProbeBudget
	tmp := filepath.Join(f.home, "tmp")
	if err := os.Mkdir(tmp, 0o700); err != nil {
		t.Fatalf("fixture error: create the call's TMPDIR: %v", err)
	}
	f.env["TMPDIR"] = tmp
	w := &docLstTWorld{f: f, kind: s.kind, journal: s.journal, scene: s, listingPort: f.listing.port, stableCmd: filepath.Join(f.gatewayHome, "bin", "model-gateway")}
	// Only an owned supervisor is classified against the real state root, whose guardian record decides it; every
	// other holder is classified against an empty root, so that the proof creates nothing in the home.
	storeRoot := docLstTEmptyRoot(t)
	nodeScript := filepath.Join(f.legacyHome, "bin", "model-gateway.js")
	switch s.kind {
	case docLstTNodeSame, docLstTNodeSameWorker, docLstTNodeSplit:
		w.node = docLstTStartNode(t, f, nodeScript, s.health, s.models, false)
		w.publicPort, w.holderPID, w.want = w.node.port, w.node.pid, ownership.LegacyNode
		switch s.kind {
		case docLstTNodeSame:
			delete(f.env, "CODEX_GATEWAY_WORKER_PORT")
			w.listingPort = w.publicPort
		case docLstTNodeSameWorker:
			f.env["CODEX_GATEWAY_WORKER_PORT"] = w.publicPort
			w.listingPort = w.publicPort
		}
	case docLstTInconclusive:
		w.node = docLstTStartNode(t, f, nodeScript, s.health, s.models, true)
		w.publicPort, w.holderPID, w.want = w.node.port, 0, ownership.Unknown
		delete(f.env, "CODEX_GATEWAY_WORKER_PORT")
		w.listingPort = w.publicPort
	case docLstTForeign:
		w.node = docLstTStartNode(t, f, filepath.Join(f.root, "other", "model-gateway", "bin", "model-gateway.js"), s.health, s.models, false)
		w.publicPort, w.holderPID, w.want = w.node.port, w.node.pid, ownership.Foreign
	case docLstTGoReady, docLstTGoStale, docLstTGoStarting:
		w.owned = docLstTStartOwned(t)
		w.publicPort, w.holderPID, w.want = w.owned.port, w.owned.pid, ownership.Ours
		docLstTPublishGuardian(t, f, w.owned.pid, w.owned.port)
		storeRoot = f.stateDir
	case docLstTUnknown:
		w.publicPort, w.holderPID, w.want = f.public.port, os.Getpid(), ownership.Unknown
	case docLstTVacant:
		w.publicPort, w.want = docLstTReserveVacantPort(t), ownership.Unowned
		delete(f.env, "CODEX_GATEWAY_WORKER_PORT")
		w.listingPort = w.publicPort
	default:
		t.Fatalf("fixture error: unknown holder kind %q", s.kind)
	}
	f.env["CODEX_GATEWAY_PORT"] = w.publicPort
	var ended <-chan struct{}
	switch {
	case w.node != nil:
		ended = w.node.exited
	case w.owned != nil:
		ended = w.owned.exited
	}
	docLstTRequireHolder(t, f, storeRoot, w.publicPort, w.want, w.holderPID, ended)
	if w.listingPort != w.publicPort {
		// The worker port is held by this test process, which no record and no Node command line names.
		docLstTRequireHolder(t, f, docLstTEmptyRoot(t), w.listingPort, ownership.Unknown, os.Getpid(), nil)
	}
	if w.owned != nil {
		if err := os.Remove(filepath.Join(f.stateDir, "guardian.pid")); err != nil {
			t.Fatalf("fixture error: remove the guardian record's mirror: %v", err)
		}
	}
	docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(w.publicURL()), 0o600)
	historyRoot := f.legacyHome
	if s.historyInState {
		historyRoot = f.stateDir
	}
	docLstTPlaceJournal(t, historyRoot, s.journal)
	if s.legacyRegistry {
		docLstTPlaceLegacyRegistry(t, f)
	}
	return w
}

func (w *docLstTWorld) publicURL() string { return "http://127.0.0.1:" + w.publicPort }

// holderEnd is when the holder ends at the latest; ok is false for a holder that does not end during the row.
func (w *docLstTWorld) holderEnd() (time.Time, bool) {
	switch {
	case w.node != nil:
		return w.node.end(), true
	case w.owned != nil:
		return w.owned.end(), true
	}
	return time.Time{}, false
}

func docLstTEmptyRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture error: resolve an empty record root: %v", err)
	}
	return root
}

// docLstTReserveVacantPort binds, without listening, a loopback TCP socket that keeps no other process from binding
// its port: nothing listens there, a connection is refused, and the port cannot be taken by anyone else until the
// row ends. The socket is close-on-exec, so no child inherits it.
func docLstTReserveVacantPort(t *testing.T) string {
	t.Helper()
	syscall.ForkLock.RLock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("fixture error: create the reserving socket: %v", err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(fd); err != nil {
			t.Errorf("close the reserving socket: %v", err)
		}
	})
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("fixture error: bind the reserving socket: %v", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatalf("fixture error: read the reserved port: %v", err)
	}
	in4, ok := sa.(*syscall.SockaddrInet4)
	if !ok || in4.Port == 0 {
		t.Fatalf("fixture error: the reserving socket is bound to %#v", sa)
	}
	return strconv.Itoa(in4.Port)
}

// docLstTPublishGuardian publishes this state root's guardian record for the live process pid as the ownership
// package samples it.
func docLstTPublishGuardian(t *testing.T, f *docCliTFixture, pid int, port string) {
	t.Helper()
	id, err := procinfo.New(nil).Identity(t.Context(), pid)
	if err != nil {
		t.Fatalf("fixture error: sample the stand-in's identity: %v", err)
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		t.Fatalf("fixture error: port %q: %v", port, err)
	}
	rec := procinfo.Record{
		PID:        id.PID,
		Command:    strings.Join(id.Argv, " "),
		StartedAt:  procinfo.LegacyStart(id.Birth),
		Role:       "supervisor",
		StateRoot:  f.stateDir,
		Generation: docLstTGeneration,
		Port:       uint16(n),
		Version:    docCliTVersion,
		Image:      id.Image.Image,
		StartToken: id.StartToken,
	}
	if err := (ownership.Store{Root: f.stateDir}).Publish("guardian", rec); err != nil {
		t.Fatalf("fixture error: publish the guardian record: %v", err)
	}
}

// docLstTRequireHolder waits for ownership to prove the arranged class and PID before the row can exercise doctor.
// A mismatch or a holder that never becomes provable is a broken fixture, never a finding about doctor.
func docLstTRequireHolder(t *testing.T, f *docCliTFixture, storeRoot, port string, want ownership.Class, wantPID int, ended <-chan struct{}) {
	t.Helper()
	sample, err := docLstTHolderSampler(f, storeRoot, port)
	if err != nil {
		t.Fatalf("fixture error: %v", err)
	}
	if err := docLstTAwaitHolder(t.Context(), docLstTHolderWait{
		port: port, want: want, wantPID: wantPID, sample: sample, ended: ended, bound: docLstTHolderBound, pause: docLstTHolderPause,
	}); err != nil {
		t.Fatalf("fixture error: %v", err)
	}
}

// docLstTHolderSampler prepares one ownership resolution using the row's home, environment and given record root.
func docLstTHolderSampler(f *docCliTFixture, storeRoot, port string) (func(context.Context) (ownership.Owner, error), error) {
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return nil, fmt.Errorf("port %q: %w", port, err)
	}
	probe := procinfo.New(func(k string) (string, bool) { v, ok := f.env[k]; return v, ok })
	auth := ownership.Authority{Records: ownership.Store{Root: storeRoot}, Probe: &probe, Legacy: ownership.NodeGateway(f.legacyHome, nil)}
	return func(ctx context.Context) (ownership.Owner, error) {
		return auth.Resolve(ctx, "guardian", uint16(n))
	}, nil
}

// docLstTProveHolder returns nil when one sample finds the holder of port to be of class want and, when wantPID is
// not zero, that process, and otherwise what it found.
func docLstTProveHolder(ctx context.Context, f *docCliTFixture, storeRoot, port string, want ownership.Class, wantPID int) error {
	sample, err := docLstTHolderSampler(f, storeRoot, port)
	if err != nil {
		return err
	}
	owner, err := sample(ctx)
	if err != nil || owner.Class != want || (wantPID != 0 && owner.PID != wantPID) {
		return fmt.Errorf("the holder of :%s is class %q PID %d (cause %q, reason %q, err %w), want class %q PID %d", port, owner.Class, owner.PID, owner.Cause, owner.Reason, err, want, wantPID)
	}
	return nil
}

// recheckHolder proves the public port's holder again, after the row's setup, and returns what it found when the
// holder is not the row's: an owned supervisor is not re-classified, because classifying it against the real state
// root would repair the mirror the row removed.
func (w *docLstTWorld) recheckHolder(t *testing.T) error {
	t.Helper()
	if w.owned != nil {
		return nil
	}
	return docLstTProveHolder(t.Context(), w.f, docLstTEmptyRoot(t), w.publicPort, w.want, w.holderPID)
}

// releaseHolder releases and joins the row's holder once doctor returned, or proves that a vacant public port is
// still vacant, and returns why doctor's sample of the port is not valid evidence, or nil. The unidentified holder is
// this test process and is not released.
func (w *docLstTWorld) releaseHolder(t *testing.T) error {
	t.Helper()
	switch {
	case w.node != nil:
		return w.node.releaseAfterRun()
	case w.owned != nil:
		return w.owned.releaseAfterRun(t.Context())
	case w.kind == docLstTVacant:
		if err := w.recheckHolder(t); err != nil {
			return fmt.Errorf("the vacant public port was taken while doctor ran: %w", err)
		}
	}
	return nil
}

// Journal fixtures. The item descriptors and events are those of the migration reader's own accepted fixtures,
// copied byte for byte; nothing here interprets a journal, it is only placed where the history reader looks.
var (
	docLstTStableBefore   = strings.Repeat("a", 64)
	docLstTStableAfter    = strings.Repeat("b", 64)
	docLstTLauncherBefore = strings.Repeat("c", 64)
	docLstTLauncherAfter  = strings.Repeat("d", 64)
	docLstTUpdaterAfter   = strings.Repeat("e", 64)
	docLstTSettingsBefore = strings.Repeat("f", 64)
	docLstTSettingsAfter  = strings.Repeat("1", 64)
)

// docLstTEmptyDigest is the SHA-256 of zero bytes.
const docLstTEmptyDigest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// docLstTManifest is a keep-stopped manifest: a stable binary replaced in place, a launcher rewritten, an updater
// created, a settings file reached through a symlink and an empty stop marker kept as it was.
var docLstTManifest = `{"schema":1,"endState":"keep-stopped","oldCLI":"/home/u/.npm-global/lib/node_modules/model-gateway/cli.js","projectDir":"/home/u/work/project","items":[` +
	`{"id":1,"role":"stable","path":"/home/u/.claude/model-gateway/bin/model-gateway","target":"/home/u/.claude/model-gateway/bin/model-gateway","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":493,"sha256":"` + docLstTStableBefore + `"},"after":{"kind":"regular","mode":493,"sha256":"` + docLstTStableAfter + `"}},` +
	`{"id":2,"role":"launcher","path":"/home/u/.claude/model-gateway/model-gateway.js","target":"/home/u/.claude/model-gateway/model-gateway.js","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":384,"sha256":"` + docLstTLauncherBefore + `"},"after":{"kind":"regular","mode":384,"sha256":"` + docLstTLauncherAfter + `"}},` +
	`{"id":3,"role":"updater","path":"/home/u/.claude/model-gateway/update.js","target":"/home/u/.claude/model-gateway/update.js","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"absent","mode":0,"sha256":null},"after":{"kind":"regular","mode":384,"sha256":"` + docLstTUpdaterAfter + `"}},` +
	`{"id":4,"role":"settings","path":"/home/u/.claude/settings.json","target":"/home/u/dotfiles/claude/settings.json","link":"../dotfiles/claude/settings.json","aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":420,"sha256":"` + docLstTSettingsBefore + `"},"after":{"kind":"regular","mode":420,"sha256":"` + docLstTSettingsAfter + `"}},` +
	`{"id":5,"role":"marker","path":"/home/u/.local/state/model-gateway/intentionally-stopped.json","target":"/home/u/.local/state/model-gateway/intentionally-stopped.json","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":384,"sha256":"` + docLstTEmptyDigest + `"},"after":{"kind":"regular","mode":384,"sha256":"` + docLstTEmptyDigest + `"}}` +
	"]}\n"

// docLstTEvent is one events.jsonl record; an empty digest is written as null.
type docLstTEvent struct {
	seq        int
	action, op string
	item       int
	pre, post  string
}

// docLstTForwardEvents is a complete keep-stopped forward migration: every item in manifest order, then the commit.
var docLstTForwardEvents = []docLstTEvent{
	{1, "intent", "install", 1, docLstTStableBefore, docLstTStableAfter},
	{2, "done", "install", 1, docLstTStableBefore, docLstTStableAfter},
	{3, "intent", "publish", 2, docLstTLauncherBefore, docLstTLauncherAfter},
	{4, "done", "publish", 2, docLstTLauncherBefore, docLstTLauncherAfter},
	{5, "intent", "publish", 3, "", docLstTUpdaterAfter},
	{6, "done", "publish", 3, "", docLstTUpdaterAfter},
	{7, "intent", "settings", 4, docLstTSettingsBefore, docLstTSettingsAfter},
	{8, "done", "settings", 4, docLstTSettingsBefore, docLstTSettingsAfter},
	{9, "intent", "marker", 5, docLstTEmptyDigest, docLstTEmptyDigest},
	{10, "done", "marker", 5, docLstTEmptyDigest, docLstTEmptyDigest},
	{11, "intent", "commit", 0, "", ""},
	{12, "done", "commit", 0, "", ""},
}

// docLstTRollbackEvents continues docLstTForwardEvents with an operator reverse: one restore per effected item in
// reverse order, then the terminal pair.
var docLstTRollbackEvents = []docLstTEvent{
	{13, "intent", "reverse", 0, "", ""},
	{14, "done", "reverse", 0, "", ""},
	{15, "intent", "restore", 5, docLstTEmptyDigest, docLstTEmptyDigest},
	{16, "done", "restore", 5, docLstTEmptyDigest, docLstTEmptyDigest},
	{17, "intent", "restore", 4, docLstTSettingsAfter, docLstTSettingsBefore},
	{18, "done", "restore", 4, docLstTSettingsAfter, docLstTSettingsBefore},
	{19, "intent", "restore", 3, docLstTUpdaterAfter, ""},
	{20, "done", "restore", 3, docLstTUpdaterAfter, ""},
	{21, "intent", "restore", 2, docLstTLauncherAfter, docLstTLauncherBefore},
	{22, "done", "restore", 2, docLstTLauncherAfter, docLstTLauncherBefore},
	{23, "intent", "restore", 1, docLstTStableAfter, docLstTStableBefore},
	{24, "done", "restore", 1, docLstTStableAfter, docLstTStableBefore},
	{25, "intent", "rolled-back", 0, "", ""},
	{26, "done", "rolled-back", 0, "", ""},
}

// Published journal names, oldest first; each is a valid UTC timestamp.
const (
	docLstTOlderJournalName = "20261101T000000.000000001Z"
	docLstTJournalName      = "20261128T060000.000000001Z"
)

func docLstTNullable(s string) string {
	if s == "" {
		return "null"
	}
	return `"` + s + `"`
}

func docLstTEvents(events ...docLstTEvent) string {
	var b strings.Builder
	for _, e := range events {
		fmt.Fprintf(&b, `{"seq":%d,"action":"%s","op":"%s","item":%d,"pre":%s,"post":%s,"generation":null}`+"\n",
			e.seq, e.action, e.op, e.item, docLstTNullable(e.pre), docLstTNullable(e.post))
	}
	return b.String()
}

// docLstTPlaceJournal publishes the history kind in the migration root below root:
//   - forward-unfinished: the stable binary's install intent is open (phase forward, pending install);
//   - reverse-unfinished: a committed migration whose operator reverse has an open restore of the stop marker
//     (phase rollback, pending restore);
//   - committed and rolled-back: the complete forward log and the complete reverse log;
//   - invalid: a manifest cut in half;
//   - unreadable: the migration root is a regular file;
//   - ambiguous: an older journal whose install intent is open, followed by a later committed journal.
func docLstTPlaceJournal(t *testing.T, root string, kind docLstTJournal) {
	t.Helper()
	migration := filepath.Join(root, "migration")
	place := func(name, manifest, events string) {
		dir := filepath.Join(migration, name)
		for _, d := range []string{migration, dir} {
			if err := os.Mkdir(d, 0o700); err != nil && (d != migration || !errors.Is(err, fs.ErrExist)) {
				t.Fatalf("fixture error: create %s: %v", d, err)
			}
			// The creation mask may have removed bits; the history reader requires exactly these.
			if err := os.Chmod(d, 0o700); err != nil {
				t.Fatalf("fixture error: chmod %s: %v", d, err)
			}
		}
		for file, data := range map[string]string{"manifest.json": manifest, "events.jsonl": events} {
			p := filepath.Join(dir, file)
			if err := os.WriteFile(p, []byte(data), 0o600); err != nil {
				t.Fatalf("fixture error: write %s: %v", p, err)
			}
			if err := os.Chmod(p, 0o600); err != nil {
				t.Fatalf("fixture error: chmod %s: %v", p, err)
			}
		}
	}
	switch kind {
	case docLstTNoJournal:
	case docLstTForward:
		place(docLstTJournalName, docLstTManifest, docLstTEvents(docLstTForwardEvents[0]))
	case docLstTReverse:
		place(docLstTJournalName, docLstTManifest, docLstTEvents(slices.Concat(docLstTForwardEvents, docLstTRollbackEvents[:3])...))
	case docLstTCommitted:
		place(docLstTJournalName, docLstTManifest, docLstTEvents(docLstTForwardEvents...))
	case docLstTRolledBack:
		place(docLstTJournalName, docLstTManifest, docLstTEvents(slices.Concat(docLstTForwardEvents, docLstTRollbackEvents)...))
	case docLstTInvalid:
		place(docLstTJournalName, docLstTManifest[:len(docLstTManifest)/2], "")
	case docLstTUnreadable:
		docCliTWriteFile(t, migration, "not a directory\n", 0o600)
	case docLstTAmbiguous:
		place(docLstTOlderJournalName, docLstTManifest, docLstTEvents(docLstTForwardEvents[0]))
		place(docLstTJournalName, docLstTManifest, docLstTEvents(docLstTForwardEvents...))
	default:
		t.Fatalf("fixture error: unknown journal kind %q", kind)
	}
}

// docLstTPlaceLegacyRegistry records this plugin as an installed plugin, which a publisher reads as a legacy
// installation and which says nothing about who holds the port.
func docLstTPlaceLegacyRegistry(t *testing.T, f *docCliTFixture) {
	t.Helper()
	regPath := filepath.Join(f.home, ".claude", "plugins", "installed_plugins.json")
	payload := fmt.Sprintf(`{"version":2,"plugins":{"model-gateway@eigenwise-toolshed":[{"installPath":%q}]}}`+"\n", filepath.Join(f.root, "legacy-plugin"))
	docCliTWriteFile(t, regPath, payload, 0o600)
}

// docLstTEntry is one inventory entry: its kind, permission and special bits, size and SHA-256 digest of a regular
// file, and the target of a symbolic link.
type docLstTEntry struct {
	Kind   string
	Mode   fs.FileMode
	Size   int64
	Digest string
	Link   string
}

// docLstTInventory walks root without following links and returns every entry below it but skip. It compares the
// tree before and after a run: a file created and removed within the run is not seen.
func docLstTInventory(t *testing.T, root string, skip ...string) map[string]docLstTEntry {
	t.Helper()
	inv := map[string]docLstTEntry{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if slices.Contains(skip, p) {
			return nil
		}
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		e := docLstTEntry{Kind: info.Mode().Type().String(), Mode: info.Mode() & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)}
		switch {
		case info.Mode().IsRegular():
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			e.Size, e.Digest = int64(len(data)), hex.EncodeToString(sum[:])
		case info.Mode()&fs.ModeSymlink != 0:
			if e.Link, err = os.Readlink(p); err != nil {
				return err
			}
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		inv[rel] = e
		return nil
	})
	if err != nil {
		t.Fatalf("inventory %s: %v", root, err)
	}
	return inv
}

// docLstTStream is the stream a record is printed on: the report (call.Streams.Log) or the diagnostics
// (call.Streams.Error).
type docLstTStream int

const (
	docLstTLog docLstTStream = iota
	docLstTErr
)

func (s docLstTStream) String() string {
	if s == docLstTErr {
		return "stderr"
	}
	return "log"
}

// docLstTResult is one doctor run: its exit code and its two streams exactly as printed.
type docLstTResult struct {
	code      int
	log, errs string
}

// lines returns the physical lines of stream s, without their line ends.
func (r docLstTResult) lines(s docLstTStream) []string {
	text := r.log
	if s == docLstTErr {
		text = r.errs
	}
	var out []string
	for line := range strings.Lines(text) {
		out = append(out, strings.TrimSuffix(line, "\n"))
	}
	return out
}

// docLstTInvalidFixture starts the failure of a row whose fixture was not valid when doctor sampled it. Such a row has
// no verdict about doctor: it is neither a behavioural failure nor a pass.
const docLstTInvalidFixture = "INCONCLUSIVE FIXTURE:"

// run judges one doctor run on the arranged fixture. In order it proves the holder again, takes the inventory of the
// fixture's whole tree (home with its TMPDIR, project and any state override), checks that the run still has its
// minimum budget, runs doctor under a deadline that leaves its holder time to be released, releases and joins the
// holder (or proves a vacant port still vacant), judges the fixture, and only then takes the inventory again: a holder
// that was not the row's or exited early, a release or join that failed, a budget too short after the first
// inventory, or a doctor that returned past its deadline ends the row at once with a failure that begins
// "INCONCLUSIVE FIXTURE:", before any assertion about doctor's output or the tree is made. Only the picker witness,
// which the test's fake Claude appends to, is left out of the inventories. ok is false when doctor panicked: the row
// has then failed and its further assertions are not made.
func (w *docLstTWorld) run(t *testing.T) (docLstTResult, bool) {
	t.Helper()
	return w.runCommand(t, doctor.Run)
}

func (w *docLstTWorld) runCommand(t *testing.T, command func(context.Context, cmdctx.Call) int) (docLstTResult, bool) {
	t.Helper()
	if err := w.recheckHolder(t); err != nil {
		t.Fatalf("%s before the run: %v", docLstTInvalidFixture, err)
	}
	before := docLstTInventory(t, w.f.root, w.f.witnessFile)
	deadline := time.Now().Add(docLstTRunBudget)
	if end, ok := w.holderEnd(); ok && end.Add(-docLstTReleaseMargin).Before(deadline) {
		deadline = end.Add(-docLstTReleaseMargin)
	}
	if left := time.Until(deadline); left < docLstTMinRun {
		t.Fatalf("%s only %v left after the first inventory before the holder must be released, less than the %v a run needs", docLstTInvalidFixture, left, docLstTMinRun)
	}
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	code, panicked := docLstTCallCommand(ctx, w.f.call(), command)
	returned := time.Now()
	ctxErr := ctx.Err()
	cancel()
	var invalid []string
	if err := w.releaseHolder(t); err != nil {
		invalid = append(invalid, err.Error())
	}
	if ctxErr != nil {
		invalid = append(invalid, fmt.Sprintf("doctor's context ended (%v) before it returned", ctxErr))
	}
	if returned.After(deadline) {
		invalid = append(invalid, fmt.Sprintf("doctor returned at %s, past its deadline %s", returned.Format(time.RFC3339Nano), deadline.Format(time.RFC3339Nano)))
	}
	if len(invalid) > 0 {
		t.Fatalf("%s %s\nlog:\n%s\nstderr:\n%s", docLstTInvalidFixture, strings.Join(invalid, "; "), w.f.log.String(), w.f.errs.String())
	}
	after := docLstTInventory(t, w.f.root, w.f.witnessFile)
	if panicked != nil {
		t.Errorf("doctor.Run panicked: %v", panicked)
		return docLstTResult{}, false
	}
	if diff := gocmp.Diff(before, after); diff != "" {
		t.Errorf("doctor changed the home or the state directory (-before +after):\n%s", diff)
	}
	if got := w.f.output.String(); got != "" {
		t.Errorf("doctor wrote %q to standard output, want nothing", got)
	}
	return docLstTResult{code: code, log: w.f.log.String(), errs: w.f.errs.String()}, true
}

// docLstTCallCommand catches panics so assertions can distinguish a command failure from a broken holder fixture.
func docLstTCallCommand(ctx context.Context, call cmdctx.Call, command func(context.Context, cmdctx.Call) int) (code int, panicked any) {
	defer func() { panicked = recover() }()
	return command(ctx, call), nil
}

// docLstTLine is one complete line on its stream.
type docLstTLine struct {
	stream docLstTStream
	text   string
}

// docLstTFamily is every line, on either stream, that starts with head: a fixed literal beginning that names one kind
// of record. Each such line must be printed on stream and be one of records, or satisfy check when check is set; want
// is how many such valid lines there must be, or docLstTAnyCount. With no record, no check and want 0 the family
// forbids its head. A malformed or wrong record in the family fails even beside a valid one. With each set, every one
// of records must also be printed exactly once, so that a copy of one record cannot stand in for another.
type docLstTFamily struct {
	name    string
	head    string
	stream  docLstTStream
	records []string
	check   func(line string) bool
	want    int
	each    bool
}

// docLstTAnyCount is the want of a family whose lines must only be valid.
const docLstTAnyCount = -1

func (f docLstTFamily) valid(line string) bool {
	return slices.Contains(f.records, line) || (f.check != nil && f.check(line))
}

// docLstTExact returns the family whose valid lines are exactly records, of which want are required.
func docLstTExact(name, head string, stream docLstTStream, want int, records ...string) docLstTFamily {
	return docLstTFamily{name: name, head: head, stream: stream, records: records, want: want}
}

// docLstTNone returns the family that forbids every line starting with head.
func docLstTNone(name, head string, stream docLstTStream) docLstTFamily {
	return docLstTFamily{name: name, head: head, stream: stream}
}

// docLstTOneIf returns the family that requires record once when on, and otherwise forbids its head.
func docLstTOneIf(on bool, name, head string, stream docLstTStream, record string) docLstTFamily {
	if !on {
		return docLstTNone(name, head, stream)
	}
	return docLstTExact(name, head, stream, 1, record)
}

// docLstTWantedFamily reserves head for the lines a row already requires on stream: when some of lines start with
// head, every line that starts with it must be one of them, each printed exactly once. It returns no family when none
// of lines starts with head.
func docLstTWantedFamily(name, head string, stream docLstTStream, lines []string) []docLstTFamily {
	var records []string
	for _, l := range lines {
		if strings.HasPrefix(l, head) {
			records = append(records, l)
		}
	}
	if len(records) == 0 {
		return nil
	}
	f := docLstTExact(name, head, stream, len(records), records...)
	f.each = true
	return []docLstTFamily{f}
}

// docLstTExpect is what a row requires of one doctor run: its exit code, complete lines that must be printed on their
// stream, complete lines that must not be, and record families.
type docLstTExpect struct {
	code     int
	present  []docLstTLine
	absent   []docLstTLine
	families []docLstTFamily
}

// with returns e with more required lines on stream.
func (e docLstTExpect) with(stream docLstTStream, lines ...string) docLstTExpect {
	e.present = slices.Clone(e.present)
	for _, l := range lines {
		e.present = append(e.present, docLstTLine{stream, l})
	}
	return e
}

// also returns e with more families.
func (e docLstTExpect) also(families ...docLstTFamily) docLstTExpect {
	e.families = slices.Concat(e.families, families)
	return e
}

// docLstTJudge compares a run with e and returns every difference, or nil when the run satisfies e. Lines are compared
// whole, on the stream they belong to; a family is selected by the literal beginning of a line only.
func docLstTJudge(res docLstTResult, e docLstTExpect) []string {
	var problems []string
	if res.code != e.code {
		problems = append(problems, fmt.Sprintf("exit code %d, want %d", res.code, e.code))
	}
	streams := [...][]string{docLstTLog: res.lines(docLstTLog), docLstTErr: res.lines(docLstTErr)}
	for _, l := range e.present {
		if !slices.Contains(streams[l.stream], l.text) {
			problems = append(problems, fmt.Sprintf("%s lacks the line %q", l.stream, l.text))
		}
	}
	for _, l := range e.absent {
		if slices.Contains(streams[l.stream], l.text) {
			problems = append(problems, fmt.Sprintf("%s has the line %q, want none", l.stream, l.text))
		}
	}
	for _, f := range e.families {
		n := 0
		for s, lines := range streams {
			for _, line := range lines {
				if !strings.HasPrefix(line, f.head) {
					continue
				}
				switch {
				case docLstTStream(s) != f.stream:
					problems = append(problems, fmt.Sprintf("%s: %s printed %q, a record that belongs on %s", f.name, docLstTStream(s), line, f.stream))
				case !f.valid(line):
					problems = append(problems, fmt.Sprintf("%s: %q is not a valid record for this fixture", f.name, line))
				default:
					n++
				}
			}
		}
		if f.want != docLstTAnyCount && n != f.want {
			problems = append(problems, fmt.Sprintf("%s: %d valid records on %s, want %d (valid: %q)", f.name, n, f.stream, f.want, f.records))
		}
		if f.each {
			for _, r := range f.records {
				if got := docLstTCount(streams[f.stream], r); got != 1 {
					problems = append(problems, fmt.Sprintf("%s: the record %q is printed %d times on %s, want once", f.name, r, got, f.stream))
				}
			}
		}
	}
	return problems
}

// docLstTCount is how many of lines are exactly line.
func docLstTCount(lines []string, line string) int {
	n := 0
	for _, l := range lines {
		if l == line {
			n++
		}
	}
	return n
}

// docLstTAssert fails the row for every difference between the run and e.
func docLstTAssert(t *testing.T, res docLstTResult, e docLstTExpect) {
	t.Helper()
	for _, p := range docLstTJudge(res, e) {
		t.Error(p)
	}
	if t.Failed() {
		t.Logf("exit code %d\nlog:\n%s\nstderr:\n%s", res.code, res.log, res.errs)
	}
}

// docLstTQ is the canonical quoted field of value: the Go string literal strconv.Quote gives it.
func docLstTQ(value string) string { return strconv.Quote(value) }

// docLstTShellQuote is path as one shell-safe double-quoted word: backslash, double quote, dollar sign and backquote
// are escaped.
func docLstTShellQuote(path string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, `$`, `\$`, "`", "\\`").Replace(path) + `"`
}

// docLstTUnquote decodes the quoted field that starts s and returns its value and the rest of s. ok is false when s
// does not start with a double-quoted field or the field is not the canonical quoting of its value.
func docLstTUnquote(s string) (value, rest string, ok bool) {
	field, err := strconv.QuotedPrefix(s)
	if err != nil || !strings.HasPrefix(field, `"`) {
		return "", "", false
	}
	value, err = strconv.Unquote(field)
	if err != nil || strconv.Quote(value) != field {
		return "", "", false
	}
	return value, s[len(field):], true
}

// docLstTCauseRecord accepts exactly head, the quoted path, mid, a quoted nonempty cause and tail. The cause is an
// opaque value: its text is not compared.
func docLstTCauseRecord(head, path, mid, tail string) func(string) bool {
	return func(line string) bool {
		rest, ok := strings.CutPrefix(line, head)
		if !ok {
			return false
		}
		got, rest, ok := docLstTUnquote(rest)
		if !ok || got != path {
			return false
		}
		rest, ok = strings.CutPrefix(rest, mid)
		if !ok {
			return false
		}
		cause, rest, ok := docLstTUnquote(rest)
		return ok && cause != "" && rest == tail
	}
}

// docLstTOpaqueUnavailable accepts the unavailable listing record whose cause is a runtime observation with no fixed
// HTTP status: "live shim model ids: unavailable (<cause>)" with a nonempty cause.
func docLstTOpaqueUnavailable(line string) bool {
	rest, ok := strings.CutPrefix(line, docLstTPolicyUnavailable)
	if !ok {
		return false
	}
	cause, ok := strings.CutSuffix(rest, ")")
	return ok && cause != ""
}

// The separator and the one action of every Node-path diagnostic that ends in a remedy.
const (
	docLstTRemedy          = "; remedy: "
	docLstTRemedyText      = "Migration is unavailable; keep using the Node plugin."
	docLstTKeepFilesAdvice = docLstTRemedyText + " Leave the files unchanged and inspect the migration history."
	docLstTErrorPrefix     = "model-gateway: ERROR: "
)

// The four literal stems of a claim that a legacy Node listener is incompatible with the migration history. Every
// line that starts with one must be the complete record of the fixture's branch and phase.
const (
	docLstTStemUnfinished      = "model-gateway: ERROR: legacy-node blocks unfinished migration"
	docLstTStemCommitted       = "model-gateway: ERROR: legacy-node unexpected after Go commit"
	docLstTStemSplitUnfinished = "model-gateway: ERROR: legacy-node is incompatible with the unfinished migration"
	docLstTStemSplitCommitted  = "model-gateway: ERROR: legacy-node conflicts with the Go commit"
)

var docLstTStems = [...]string{docLstTStemUnfinished, docLstTStemCommitted, docLstTStemSplitUnfinished, docLstTStemSplitCommitted}

// The literal heads of the other record families the rows compare.
const (
	docLstTHeadHistory      = "model-gateway: ERROR: cannot read migration history in "
	docLstTHeadCompanion    = "model-gateway: ERROR: legacy-node on :"
	docLstTHeadPinInventory = "model-gateway: ERROR: cannot read registered project pin inventory in "
	docLstTHeadVersion      = "model-gateway: VERSION MISMATCH: "
	docLstTHeadPolicyFail   = "model-gateway: FAIL: live shim model ids differ from policy;"
	docLstTHeadPolicy       = "live shim model ids: "
	docLstTHeadVersionNA    = "installed Go serving-version comparison: "
	docLstTHeadAllowance    = "legacy-node; "
	docLstTHeadSplit        = "listing on :"
	docLstTHeadUnwired      = "model-gateway: ERROR: wiring is not configured"
	docLstTHeadMode         = "model-gateway: ERROR: effective "
	docLstTHeadURL          = "model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in "
	docLstTHeadHosts        = "model-gateway: ERROR: Node-managed hosts block in "
	// The unregistered and leftover heads stop before the separator of their first slot, so that a line that ends
	// right after the stem is still in the family.
	docLstTHeadUnregistered = "model-gateway: wired-but-unregistered project in"
	docLstTHeadLeftover     = "model-gateway: leftover gateway settings: aliases pinned to"
	// docLstTHeadHolder starts every record that names the public port's holder, before its port slot.
	docLstTHeadHolder      = "public listener on :"
	docLstTHeadDiscovery   = "discovery cache: Claude Code cannot refresh this cache under OAuth login"
	docLstTHeadBlocked     = "model-gateway: ERROR: Codex upstream-blocked"
	docLstTHeadUnavailable = "model-gateway: ERROR: Codex upstream-unavailable"
	docLstTHeadAnyError    = "model-gateway: ERROR:"
	docLstTHeadLauncher    = "legacy launcher "
	docLstTHeadHook        = "legacy hook string in "
	docLstTHeadHookAlias   = "legacy readiness hook in "
	docLstTHookNotice      = "legacy hook strings: unregistered projects cannot be checked"
	docLstTHeadStalePID    = "model-gateway: stale pid file"
	docLstTHeadRetired     = "model-gateway: pid record "
)

// docLstTCategories are the readiness categories a Node listener's own diagnostic names.
var docLstTCategories = [...]string{"binary-missing", "proxy-down", "auth-missing", "shim-down"}

// docLstTCategoryHead is the head of the Node diagnostic of one readiness category.
func docLstTCategoryHead(category string) string { return docLstTErrorPrefix + "Codex " + category }

// docLstTURL is a legacy URL finding the fixture places: the settings file, its visibility and its write scope, or no
// file for the process environment.
type docLstTURL struct {
	file, visibility, scope string
}

// docLstTFacts are the values a row's expectations are built from: what the fixture placed and which holder it proved,
// never what doctor printed.
type docLstTFacts struct {
	kind           docLstTKind
	journal        docLstTJournal
	historyInState bool
	// health and models are the documents of the listener the listing is read on.
	health, models string
	gatewayHome    string
	stableCmd      string
	publicPort     string
	listingPort    string
	holderPID      int
	// otherRoot is the install root of another install's Node gateway.
	otherRoot     string
	localSettings string
	hostsFile     string
	// leftoverFile is a settings file the fixture left with gateway settings but no gateway routing, and aliasesCSV
	// the aliases it pins ("none" for no pinned alias); no leftover when leftoverFile is "".
	leftoverFile, aliasesCSV string
	// hold is the active upstream hold the row placed ("blocked" or "unavailable"), with the times it was planted with.
	hold, holdObserved, holdExpires string
}

// node reports whether the public holder is this install's proven legacy Node listener.
func (x docLstTFacts) node() bool {
	return x.kind == docLstTNodeSame || x.kind == docLstTNodeSameWorker || x.kind == docLstTNodeSplit
}

// script is the legacy install's own entry point, the script the proven Node listener runs.
func (x docLstTFacts) script() string { return filepath.Join(x.gatewayHome, "bin", "model-gateway.js") }

// serving is the serving version the listing's health document reports, as doctor names it.
func (x docLstTFacts) serving() string {
	switch x.health {
	case docLstTStaleHealth:
		return docLstTStaleVersion
	case docLstTVersionlessHealth:
		return "unavailable"
	}
	return docCliTVersion
}

// versionRecord is the serving-version failure: on a Node listener with its remedy field, otherwise today's line with
// the stable binary's ensure.
func (x docLstTFacts) versionRecord() string {
	if x.node() {
		return docLstTHeadVersion + "CLI " + docLstTQ(docCliTVersion) + ", serving shim " + docLstTQ(x.serving()) + docLstTRemedy + docLstTRemedyText
	}
	return docLstTHeadVersion + "CLI " + docCliTVersion + ", serving shim " + x.serving() + ". Run " + docLstTQ(x.stableCmd) + " ensure to replace the stale supervisor."
}

// shimDownRecord is today's readiness message of a shim that is down, the stable binary's ensure in backquotes.
func (x docLstTFacts) shimDownRecord() string {
	return "Codex dispatch refused: the model-gateway shim is down. Run `\"" + x.stableCmd + "\" ensure`, then retry. No Anthropic fallback was used."
}

// goReadinessMessages are today's readiness messages that advise a command of the stable Go binary; none of them is
// printed for a proven legacy Node listener.
func (x docLstTFacts) goReadinessMessages() []string {
	cmd := "`\"" + x.stableCmd + "\""
	return []string{
		"Codex dispatch refused: claude-code-proxy is missing. Run " + cmd + " setup`, then retry. No Anthropic fallback was used.",
		"Codex dispatch refused: ChatGPT sign-in is required. Run " + cmd + " login`, finish browser OAuth, then run " + cmd + " setup` and retry. Credentials live in `~/.config/claude-code-proxy/`.",
		x.shimDownRecord(),
		"Codex dispatch refused: model-gateway is serving a stale shim version. Run " + cmd + " ensure`, then retry. No Anthropic fallback was used.",
		x.blockedSentence(),
	}
}

// policyDifference is the missing and the extra ids of the listing documents whose difference from the installed
// policy a row asserts, each the comma-separated ids in the order doctor compares them or "none".
func (x docLstTFacts) policyDifference() (missing, extra string) {
	switch x.models {
	case docLstTLegacyListing:
		return docLstTMissingID, docLstTUndecoratedID + ", " + docLstTExtraID
	case docLstTPreMigrationListing:
		return "none", docLstTExtraID
	}
	return "", ""
}

// policyFailRecord is the policy failure on stderr: on a Node listener with quoted fields and its remedy field,
// otherwise today's line.
func (x docLstTFacts) policyFailRecord() string {
	missing, extra := x.policyDifference()
	if x.node() {
		return docLstTHeadPolicyFail + " missing: " + docLstTQ(missing) + "; extra: " + docLstTQ(extra) + docLstTRemedy + docLstTRemedyText
	}
	return docLstTHeadPolicyFail + " missing: " + missing + "; extra: " + extra + ". Restart the shim through the normal ensure/setup path, then restart Claude Code sessions so the picker re-discovers."
}

// direction is the split incompatibility's phase slot of an unfinished journal.
func (x docLstTFacts) direction() string {
	if x.journal == docLstTReverse {
		return "reverse"
	}
	return "forward"
}

// incompatibility is the complete record of a proven Node listener incompatible with the history, or "".
func (x docLstTFacts) incompatibility() string {
	if !x.node() {
		return ""
	}
	unfinished := x.journal == docLstTForward || x.journal == docLstTReverse
	var finding string
	switch {
	case x.kind == docLstTNodeSplit && unfinished:
		finding = docLstTStemSplitUnfinished + " (" + x.direction() + ")"
	case x.kind == docLstTNodeSplit && x.journal == docLstTCommitted:
		finding = docLstTStemSplitCommitted
	case unfinished:
		finding = docLstTErrorPrefix + docLstTNodeUnfinished
	case x.journal == docLstTCommitted:
		finding = docLstTErrorPrefix + docLstTNodeCommitted
	default:
		return ""
	}
	return finding + docLstTRemedy + docLstTKeepFilesAdvice
}

// incompatibilityFamilies are the four stems: each holds the expected record once when it starts with that stem, and
// nothing otherwise.
func (x docLstTFacts) incompatibilityFamilies() []docLstTFamily {
	want := x.incompatibility()
	var out []docLstTFamily
	for _, stem := range docLstTStems {
		out = append(out, docLstTOneIf(want != "" && strings.HasPrefix(want, stem), "incompatibility "+strconv.Quote(stem), stem, docLstTErr, want))
	}
	return out
}

// historyPath is the path the shared history record names, and whether the fixture's history is one doctor cannot
// use: the journal directory of an invalid manifest, the migration root when it is unreadable or its journals are
// ambiguous. A history below an overridden state directory is not the install home's.
func (x docLstTFacts) historyPath() (string, bool) {
	if x.historyInState {
		return "", false
	}
	switch x.journal {
	case docLstTInvalid:
		return filepath.Join(x.gatewayHome, "migration", docLstTJournalName), true
	case docLstTUnreadable, docLstTAmbiguous:
		return filepath.Join(x.gatewayHome, "migration"), true
	}
	return "", false
}

// companionRecord is the Node listener's additional record beside the shared one when the migration root is
// unreadable.
func (x docLstTFacts) companionRecord() string {
	return docLstTHeadCompanion + x.publicPort + " while the migration history cannot be read" + docLstTRemedy + docLstTKeepFilesAdvice
}

// historyFamilies are the shared history record, exactly once with the fixture's path and a nonempty opaque cause when
// the history cannot be used and never otherwise, and the Node companion, only on a Node listener with an unreadable
// migration root.
func (x docLstTFacts) historyFamilies() []docLstTFamily {
	h := docLstTNone("history", docLstTHeadHistory, docLstTErr)
	if path, ok := x.historyPath(); ok {
		h.check = docLstTCauseRecord(docLstTHeadHistory, path, ": ", ". Inspect the history before retrying.")
		h.want = 1
	}
	return []docLstTFamily{h, docLstTOneIf(x.node() && x.journal == docLstTUnreadable && !x.historyInState, "node history companion", docLstTHeadCompanion, docLstTErr, x.companionRecord())}
}

// holderRecord is the one record that names the public holder, selected by the holder the row proved: this install's
// Node listener on a proven Node listener, an unidentified holder's observed process on an unidentified holder, and
// "" on every other holder.
func (x docLstTFacts) holderRecord() string {
	pid := strconv.Itoa(x.holderPID)
	switch {
	case x.node():
		return docLstTHeadHolder + x.publicPort + ": legacy-node (PID " + pid + ")"
	case x.kind == docLstTUnknown:
		return docLstTHeadHolder + x.publicPort + ": unidentified (PID " + pid + ")"
	}
	return ""
}

// holderFamilies are the records that name the public holder: every line that starts with the head before the port
// slot must be the holder record, which is printed once where the holder has one and never elsewhere, so a record of
// another port fails even beside the right one; and the split attribution once on a Node listener whose listing is
// read on another port and never elsewhere.
func (x docLstTFacts) holderFamilies() []docLstTFamily {
	holder := x.holderRecord()
	return []docLstTFamily{
		docLstTOneIf(holder != "", "public holder", docLstTHeadHolder, docLstTLog, holder),
		docLstTOneIf(x.kind == docLstTNodeSplit, "split attribution", docLstTHeadSplit, docLstTLog, "listing on :"+x.listingPort+" is not attributable to the legacy-node listener on :"+x.publicPort),
	}
}

// otherInstallRecord is today's conflict line for another install's supervisor on the public port.
func (x docLstTFacts) otherInstallRecord() string {
	return "shim supervisor conflict: PID " + strconv.Itoa(x.holderPID) + " owns :" + x.publicPort + " from a different install root (" + x.otherRoot + ")."
}

// blockedSentence is today's recovery sentence of an upstream block, naming the stable binary's setup.
func (x docLstTFacts) blockedSentence() string {
	return "Codex is blocked by an OpenAI rejection. Run `\"" + x.stableCmd + "\" setup`; if it persists, wait for a claude-code-proxy update or explicitly re-route this ticket. Codex tickets remain blocked."
}

// unavailableSentence is today's recovery sentence of an upstream unavailability, with the times it was planted with.
func (x docLstTFacts) unavailableSentence() string {
	return "Codex had a terminal upstream failure (HTTP 503) at " + x.holdObserved + ". Dispatch holds until " + x.holdExpires + ", or until a Codex request succeeds; /v1/models only proves the local proxy is answering."
}

// docLstTCell is what a row expects from doctor beyond the records every row shares.
type docLstTCell struct {
	code int
	// node requires the records of a proven legacy Node listener; otherwise every Node record is forbidden.
	node bool
	// waived requires the no-journal or rollback allowance and the two not-applicable records, and forbids the version
	// and policy verdicts; otherwise all three are forbidden.
	waived bool
	// versionFail requires the serving-version failure record, and forbids it otherwise.
	versionFail bool
	// policyFail requires the policy failure record with the fixture's exact missing and extra ids, and forbids it
	// otherwise.
	policyFail bool
	// journal is the history the cell placed: an unfinished one requires its journal record, and an invalid,
	// unreadable or ambiguous one requires the shared history record.
	journal docLstTJournal
	// rolledBackStatus requires the completed-rollback journal record.
	rolledBackStatus bool
	// splitNote requires the split attribution record.
	splitNote bool
	ensure    docLstTEnsure
	// holderNamed requires the record that names the public holder's process.
	holderNamed bool
	// categories are the failing readiness categories of a Node listener, each with its own record; no other category
	// record is valid.
	categories []string
	// unwired, hostsBlock, mode and urls are the wiring findings the fixture placed.
	unwired    bool
	hostsBlock bool
	mode       docLstTModeConflict
	urls       []docLstTURL
}

// docLstTModeConflict is a mode conflict the fixture placed, as facts known before the run: the source that wins
// (its location label) with its mode, and the next shadowed definition whose mode differs. The zero value places no
// conflict.
type docLstTModeConflict struct {
	effective, effectiveMode, shadowed, shadowedMode string
}

// docLstTSourceProcessEnv is the location label of a process environment definition.
const docLstTSourceProcessEnv = "process env ANTHROPIC_BASE_URL"

// The two winners of the mode conflicts the rows and the controls place: a project settings.local.json in default
// mode over a user settings.json in legacy mode, and a process environment in default mode over a project
// settings.local.json in legacy mode.
var (
	docLstTFileWinsMode    = docLstTModeConflict{effective: "project settings.local.json", effectiveMode: "default", shadowed: "user settings.json", shadowedMode: "legacy"}
	docLstTProcessWinsMode = docLstTModeConflict{effective: docLstTSourceProcessEnv, effectiveMode: "default", shadowed: "project settings.local.json", shadowedMode: "legacy"}
)

// modeRecord is the record of the conflict m. The process environment's keeps its shell correction on every holder;
// between two settings files it is, on a Node listener, the quoted locations with the Node advice, and on any other holder
// today's line with the continuation of its winner.
func (x docLstTFacts) modeRecord(m docLstTModeConflict) string {
	conflict := " uses " + m.effectiveMode + " mode, but shadowed "
	switch {
	case m.effective == docLstTSourceProcessEnv:
		return docLstTHeadMode + m.effective + conflict + m.shadowed + " uses " + m.shadowedMode + " mode. Process env wins. Update or remove its ANTHROPIC_BASE_URL before changing settings. Restart Claude Code."
	case x.node():
		return docLstTHeadMode + docLstTQ(m.effective) + conflict + docLstTQ(m.shadowed) + " uses " + m.shadowedMode + " mode" + docLstTRemedy + docLstTRemedyText
	case m.effective == "project settings.local.json":
		return docLstTHeadMode + m.effective + conflict + m.shadowed + " uses " + m.shadowedMode + " mode. Project settings.local.json wins. Make the modes agree with env --write-project or remove ANTHROPIC_BASE_URL from " + m.shadowed + ". Restart Claude Code."
	}
	return docLstTHeadMode + m.effective + conflict + m.shadowed + " uses " + m.shadowedMode + " mode. The highest-precedence setting wins. Make the modes agree with env --write-project or remove ANTHROPIC_BASE_URL from " + m.shadowed + ". Restart Claude Code."
}

// docLstTEnsure is what a cell says about advising the stable Go binary's ensure. The zero value asserts nothing.
type docLstTEnsure int

// docLstTEnsureRequired requires it: the holder is not a proven legacy Node listener and today's remedy for its
// readiness or version names it, in the version record when the version fails and in the readiness message of a shim
// that is down otherwise.
const docLstTEnsureRequired docLstTEnsure = 1

// comparisonFamilies are the records of the two installed-Go comparisons and of the Node allowance.
func (x docLstTFacts) comparisonFamilies(c docLstTCell) []docLstTFamily {
	allowance := docLstTNodeNoJournal
	if x.journal == docLstTRolledBack {
		allowance = docLstTNodeRolledBack
	}
	policy := docLstTNone("policy record", docLstTHeadPolicy, docLstTLog)
	switch {
	case c.policyFail:
	case x.kind == docLstTVacant:
		policy.check, policy.want = docLstTOpaqueUnavailable, 1
	case x.models == "":
		policy.records, policy.want = []string{docLstTPolicyUnavailable + "HTTP 503)"}, 1
	case c.waived:
		policy.records, policy.want = []string{docLstTPolicyNA}, 1
	case x.models == docLstTMatchingListing:
		policy.records, policy.want = []string{docLstTPolicyPass}, 1
	}
	return []docLstTFamily{
		docLstTOneIf(c.waived, "node allowance", docLstTHeadAllowance, docLstTLog, allowance),
		docLstTOneIf(c.waived, "version waiver", docLstTHeadVersionNA, docLstTLog, docLstTVersionNA),
		docLstTOneIf(c.versionFail, "version verdict", docLstTHeadVersion, docLstTLog, x.versionRecord()),
		docLstTOneIf(c.policyFail, "policy failure", docLstTHeadPolicyFail, docLstTErr, x.policyFailRecord()),
		policy,
	}
}

// wiringFamilies are the wiring and legacy findings of the fixture: on a Node listener each with its remedy field, on
// any other holder today's line. Every line that starts with the mode conflict head must be the record of the
// fixture's conflict, whichever source wins. Each expected legacy URL record is printed exactly once, so one file's
// record printed twice does not stand in for another's.
func (x docLstTFacts) wiringFamilies(c docLstTCell) []docLstTFamily {
	unwired := "model-gateway: ERROR: wiring is not configured. Run /model-gateway:model-gateway, then use its env --write-project command and restart Claude Code."
	hosts := docCliTHostsBlockRemedy(x.hostsFile)
	if x.node() {
		unwired = docLstTHeadUnwired + docLstTRemedy + docLstTRemedyText
		hosts = docLstTHeadHosts + docLstTQ(x.hostsFile) + docLstTRemedy + docLstTRemedyText
	}
	mode := ""
	if c.mode != (docLstTModeConflict{}) {
		mode = x.modeRecord(c.mode)
	}
	urls := docLstTExact("legacy URL", docLstTHeadURL, docLstTErr, len(c.urls))
	urls.each = true
	for _, u := range c.urls {
		urls.records = append(urls.records, x.urlRecord(u))
	}
	return []docLstTFamily{
		docLstTOneIf(c.unwired, "unwired", docLstTHeadUnwired, docLstTErr, unwired),
		docLstTOneIf(mode != "", "mode conflict", docLstTHeadMode, docLstTErr, mode),
		docLstTOneIf(c.hostsBlock, "hosts block", docLstTHeadHosts, docLstTErr, hosts),
		urls,
	}
}

// urlRecord is a legacy URL finding. The process environment's (a finding with no file) keeps its shell remedy on
// every holder. A file's is, on a Node listener before a migration (no journal or a completed rollback)
// with the Node settings command of its scope, in other history with read-only advice, and on any other holder
// today's line.
func (x docLstTFacts) urlRecord(u docLstTURL) string {
	if u.file == "" {
		return docCliTLegacyProcessRemedy
	}
	if !x.node() {
		return docCliTLegacyFileRemedy(u.file, u.visibility, u.scope)
	}
	action := docLstTKeepFilesAdvice
	if x.journal == docLstTNoJournal || x.journal == docLstTRolledBack {
		action = "Remove the hosts block first, then run node " + docLstTShellQuote(x.script()) + " env --write-" + u.scope + "."
	}
	return docLstTHeadURL + docLstTQ(u.file) + " [" + u.visibility + "]" + docLstTRemedy + action
}

// docLstTHeadCodex is the head of every Node record about Codex readiness or an upstream hold, before the variable
// category.
const docLstTHeadCodex = docLstTErrorPrefix + "Codex "

// codexRecords are the Node listener's Codex records: one per failing readiness category and one per active hold.
func (x docLstTFacts) codexRecords(c docLstTCell) []string {
	var out []string
	for _, category := range docLstTCategories {
		if slices.Contains(c.categories, category) {
			out = append(out, docLstTCategoryHead(category)+" on this legacy-node listener"+docLstTRemedy+docLstTRemedyText)
		}
	}
	switch x.hold {
	case "blocked":
		out = append(out, docLstTHeadBlocked+" (HTTP 403 since "+docLstTQ(x.holdObserved)+"): "+docLstTQ(docLstTBlockEvidence)+docLstTRemedy+docLstTRemedyText)
	case "unavailable":
		out = append(out, docLstTHeadUnavailable+" (HTTP 503 since "+docLstTQ(x.holdObserved)+"); dispatch holds until "+docLstTQ(x.holdExpires)+docLstTRemedy+docLstTRemedyText)
	}
	return out
}

// leftoverRecord is the Node record of the fixture's leftover settings file, or "" when it left none.
func (x docLstTFacts) leftoverRecord() string {
	if x.leftoverFile == "" {
		return ""
	}
	return docLstTHeadLeftover + " " + docLstTQ(x.aliasesCSV) + ", no gateway routing in " + docLstTQ(x.leftoverFile) + docLstTRemedy + docLstTRemedyText
}

// nodeAdviceFamilies are the Node listener's own records: every line that starts with "model-gateway: ERROR: Codex "
// is one of its readiness category and hold records, each exactly once, so a record of an unknown category, a
// duplicate or a malformed one fails; the unregistered wiring of the current project, which the fixture always leaves
// unregistered while it is wired; the leftover settings the fixture left, none in every process fixture; and the
// discovery cache instruction in its remedy form. On any other holder only the category heads, which no other holder
// prints, are forbidden.
func (x docLstTFacts) nodeAdviceFamilies(c docLstTCell) []docLstTFamily {
	if !x.node() {
		var out []docLstTFamily
		for _, category := range docLstTCategories {
			out = append(out, docLstTNone("readiness "+category, docLstTCategoryHead(category), docLstTErr))
		}
		return out
	}
	codex := x.codexRecords(c)
	leftover := x.leftoverRecord()
	return []docLstTFamily{
		docLstTExact("codex readiness and holds", docLstTHeadCodex, docLstTErr, len(codex), codex...),
		docLstTOneIf(!c.unwired, "unregistered wiring", docLstTHeadUnregistered, docLstTLog, docLstTHeadUnregistered+" "+docLstTQ(x.localSettings)+docLstTRemedy+docLstTRemedyText),
		docLstTOneIf(leftover != "", "leftover settings", docLstTHeadLeftover, docLstTLog, leftover),
		docLstTExact("discovery cache instruction", docLstTHeadDiscovery, docLstTLog, docLstTAnyCount, docLstTHeadDiscovery+docLstTRemedy+docLstTRemedyText),
	}
}

// journalLines are the journal records: the unfinished journal's record or the completed rollback's record when the
// cell requires it, and none of the others, which never stand in for it.
func (x docLstTFacts) journalLines(c docLstTCell) (present, absent []docLstTLine) {
	want := ""
	switch {
	case c.journal == docLstTForward:
		want = docLstTJournalForward
	case c.journal == docLstTReverse:
		want = docLstTJournalReverse
	case c.rolledBackStatus:
		want = docLstTJournalRolledBack
	}
	for _, r := range [...]string{docLstTJournalForward, docLstTJournalReverse, docLstTJournalRolledBack} {
		switch {
		case r == want:
			present = append(present, docLstTLine{docLstTLog, r})
		case r == docLstTJournalRolledBack && x.journal == docLstTRolledBack:
			// A completed rollback under another holder may be reported; the cell does not require it.
		default:
			absent = append(absent, docLstTLine{docLstTLog, r})
		}
	}
	return present, absent
}

// expect is everything one cell requires of doctor's run on this fixture.
func (x docLstTFacts) expect(c docLstTCell) docLstTExpect {
	e := docLstTExpect{code: c.code}
	e.present, e.absent = x.journalLines(c)
	e.families = slices.Concat(x.holderFamilies(), x.incompatibilityFamilies(), x.historyFamilies(), x.comparisonFamilies(c), x.wiringFamilies(c), x.nodeAdviceFamilies(c))
	if x.kind == docLstTForeign && c.holderNamed {
		e.present = append(e.present, docLstTLine{docLstTLog, x.otherInstallRecord()})
	}
	switch {
	case x.node():
		for _, m := range x.goReadinessMessages() {
			e.absent = append(e.absent, docLstTLine{docLstTLog, m})
		}
	case x.hold == "blocked":
		e.present = append(e.present, docLstTLine{docLstTLog, x.blockedSentence()})
	case x.hold == "unavailable":
		e.present = append(e.present, docLstTLine{docLstTLog, x.unavailableSentence()})
	}
	if x.node() {
		for _, r := range x.codexRecords(c) {
			e.present = append(e.present, docLstTLine{docLstTErr, r})
		}
	}
	if c.ensure == docLstTEnsureRequired && !c.versionFail {
		e.present = append(e.present, docLstTLine{docLstTLog, x.shimDownRecord()})
	}
	return e
}

// facts are the row's facts: the scene it arranged and the holder it proved.
func (w *docLstTWorld) facts() docLstTFacts {
	return docLstTFacts{
		kind:           w.kind,
		journal:        w.journal,
		historyInState: w.scene.historyInState,
		health:         w.scene.health,
		models:         w.scene.models,
		gatewayHome:    w.f.legacyHome,
		stableCmd:      w.stableCmd,
		publicPort:     w.publicPort,
		listingPort:    w.listingPort,
		holderPID:      w.holderPID,
		otherRoot:      filepath.Join(w.f.root, "other", "model-gateway"),
		localSettings:  w.f.localSettingsPath(),
		hostsFile:      w.f.hostsFile,
		hold:           w.hold,
		holdObserved:   w.holdObserved,
		holdExpires:    w.holdExpires,
	}
}

// checkCell compares one doctor run with a cell.
func (w *docLstTWorld) checkCell(t *testing.T, res docLstTResult, c docLstTCell) {
	t.Helper()
	docLstTAssert(t, res, w.facts().expect(c))
}

// docLstTBlockEvidence is the evidence the planted upstream block records.
const docLstTBlockEvidence = "organization disabled"

// docLstTPlaceHold records an active upstream hold of kind "blocked" or "unavailable" in the state directory, in the
// shape the upstream state store writes it, and keeps the times it was planted with. An unavailable hold is active for
// thirty seconds from now.
func (w *docLstTWorld) placeHold(t *testing.T, kind string) {
	t.Helper()
	var name, body string
	switch kind {
	case "blocked":
		w.holdObserved = "2026-12-03T00:00:00.000Z"
		name = "codex-upstream-blocked.json"
		body = fmt.Sprintf(`{"state":"upstream-blocked","observedAt":%q,"statusCode":403,"evidence":%q}`+"\n", w.holdObserved, docLstTBlockEvidence)
	case "unavailable":
		now := time.Now().UTC()
		w.holdObserved, w.holdExpires = now.Format("2006-01-02T15:04:05.000Z"), now.Add(30*time.Second).Format("2006-01-02T15:04:05.000Z")
		name = "codex-upstream-unavailable.json"
		body = fmt.Sprintf(`{"state":"upstream-unavailable","observedAt":%q,"observedAtMs":%d,"expiresAt":%q,"statusCode":503}`+"\n", w.holdObserved, now.UnixMilli(), w.holdExpires)
	default:
		t.Fatalf("fixture error: unknown hold %q", kind)
	}
	w.hold = kind
	docCliTWriteFile(t, filepath.Join(w.f.stateDir, name), body, 0o600)
}

// docLstTProxyDown points the proxy port at a listener whose /v1/models answers 503.
func docLstTProxyDown(t *testing.T, f *docCliTFixture) {
	t.Helper()
	down := docCliTStartListener(t, f.env, docCliTJSONHandler(map[string]struct {
		status int
		body   string
	}{
		"GET /v1/models": {status: http.StatusServiceUnavailable},
	}))
	f.env["CODEX_GATEWAY_PROXY_PORT"] = down.port
}

// docLstTPublishStaleGuardian publishes a guardian record for the public port that names this test process with a
// start token it does not have: a record whose process is no longer the recorded supervisor.
func docLstTPublishStaleGuardian(t *testing.T, w *docLstTWorld) {
	t.Helper()
	n, err := strconv.ParseUint(w.publicPort, 10, 16)
	if err != nil {
		t.Fatalf("fixture error: port %q: %v", w.publicPort, err)
	}
	rec := procinfo.Record{
		PID:        os.Getpid(),
		Command:    w.stableCmd + " serve-shim",
		StartedAt:  procinfo.LegacyStart(time.Date(2026, 11, 1, 0, 0, 0, 0, time.Local)),
		Role:       "supervisor",
		StateRoot:  w.f.stateDir,
		Generation: docLstTGeneration,
		Port:       uint16(n),
		Version:    docCliTVersion,
		Image:      procinfo.Image{Path: w.stableCmd, Device: 1, Inode: 1},
		StartToken: procinfo.StartToken("7a6b5c4d-1111-4222-8333-444455556666/1001"),
	}
	if err := (ownership.Store{Root: w.f.stateDir}).Publish("guardian", rec); err != nil {
		t.Fatalf("fixture error: publish the stale guardian record: %v", err)
	}
}

// TestDoctorIdentifiesHolderIndependentlyOfJournal checks that doctor decides who holds the public port from the
// listener alone, never from the journal, the plugin registry, a version string or a health body. A stale owned
// supervisor, another install's Node gateway and an unidentified occupant, each answering with an old version and a
// listing the installed policy does not have, are judged as today whatever the journal or the registry says: both
// differences fail with today's records, and the version record names the stable binary's ensure. An unidentified
// occupant whose health body claims to be a Node gateway is not one. This install's Node gateway whose listing is read
// on an uncorrelated port is the Node listener but keeps both comparisons, in their Node records, with the split
// attribution. Nothing here is waived, and nothing is treated as pre-migration because the publisher is not eligible.
func TestDoctorIdentifiesHolderIndependentlyOfJournal(t *testing.T) {
	stale := docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired}
	tests := map[string]struct {
		scene docLstTScene
		want  docLstTCell
	}{
		"error: stale owned supervisor with an unfinished forward journal is judged as today": {
			scene: docLstTScene{kind: docLstTGoStale, journal: docLstTForward, legacyRegistry: true},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired, journal: docLstTForward},
		},
		"error: stale owned supervisor with an unfinished reverse journal is judged as today": {
			scene: docLstTScene{kind: docLstTGoStale, journal: docLstTReverse, legacyRegistry: true},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired, journal: docLstTReverse},
		},
		"error: stale owned supervisor after a completed rollback is judged as today": {
			scene: docLstTScene{kind: docLstTGoStale, journal: docLstTRolledBack, legacyRegistry: true},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired, rolledBackStatus: true},
		},
		"error: stale owned supervisor beside a legacy registry entry and no journal is judged as today": {
			scene: docLstTScene{kind: docLstTGoStale, journal: docLstTNoJournal, legacyRegistry: true},
			want:  stale,
		},
		"error: another install's node gateway with an old listing and no journal is judged as today": {
			scene: docLstTScene{kind: docLstTForeign, journal: docLstTNoJournal, legacyRegistry: true},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired, holderNamed: true},
		},
		"error: another install's node gateway after a completed rollback is judged as today": {
			scene: docLstTScene{kind: docLstTForeign, journal: docLstTRolledBack, legacyRegistry: true},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired, holderNamed: true},
		},
		"error: unidentified occupant answering with an old version beside a legacy registry entry gets no exemption": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTNoJournal, legacyRegistry: true},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired, holderNamed: true},
		},
		"error: unidentified occupant answering with an old version after a completed rollback gets no exemption": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTRolledBack, legacyRegistry: true},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired, holderNamed: true},
		},
		"error: unidentified occupant whose health claims to be a legacy node gateway is not one": {
			scene: docLstTScene{
				kind:    docLstTUnknown,
				journal: docLstTNoJournal,
				health:  `{"ok":true,"version":"1.2.3","supervisorVersion":"1.2.3","models":12,"proxyRecovery":true,"runtime":"node","owner":"legacy-node","gateway":"model-gateway.js"}`,
			},
			want: docLstTCell{code: 1, policyFail: true, holderNamed: true},
		},
		"error: legacy node with its listing read on an uncorrelated port and no journal keeps the go comparisons": {
			scene: docLstTScene{kind: docLstTNodeSplit, journal: docLstTNoJournal, legacyRegistry: true},
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, splitNote: true},
		},
		"error: legacy node with its listing read on an uncorrelated port after a completed rollback keeps the go comparisons": {
			scene: docLstTScene{kind: docLstTNodeSplit, journal: docLstTRolledBack, legacyRegistry: true},
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, splitNote: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// Every holder here answers with a listing the installed policy does not have and, unless the row gives
			// its own health, with an older serving version, so that only identity decides whether the comparisons
			// apply.
			scene := tt.scene
			if scene.health == "" {
				scene.health = docLstTStaleHealth
			}
			scene.models = docLstTLegacyListing
			w := docLstTArrange(t, scene)
			res, ok := w.run(t)
			if !ok {
				return
			}
			w.checkCell(t, res, tt.want)
		})
	}
}

// TestDoctorLegacyNodeDiagnosticText checks the exact records the doctor contract gives a proven legacy Node listener
// for each journal state, with the exit code of that cell, the two waived comparisons and the allowance, and the
// unfinished-journal record, which does not depend on the holder.
func TestDoctorLegacyNodeDiagnosticText(t *testing.T) {
	tests := map[string]struct {
		scene docLstTScene
		want  docLstTCell
	}{
		"success: legacy node with no journal advises keeping the Node plugin and waives the two go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTNoJournal),
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"error: legacy node with an unfinished forward journal blocks it and names the journal phase": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTForward),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, journal: docLstTForward},
		},
		"error: legacy node with an unfinished reverse journal blocks it and names the journal phase": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTReverse),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, journal: docLstTReverse},
		},
		"error: legacy node after a go commit is unexpected": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTCommitted),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true},
		},
		"success: legacy node after a completed rollback advises keeping the Node plugin and waives the two go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTRolledBack),
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"success: owned go supervisor with an unfinished forward journal names the journal phase": {
			scene: docLstTSceneOf(docLstTGoReady, docLstTForward),
			want:  docLstTCell{code: 0, journal: docLstTForward},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, tt.scene)
			res, ok := w.run(t)
			if !ok {
				return
			}
			w.checkCell(t, res, tt.want)
		})
	}
}

// docLstTLegacyProxyBody is the proxy listing of the pre-migration home of TestDoctorPreMigrationLegacyShim: one
// google-ai route.
const docLstTLegacyProxyBody = `{"object":"list","data":[{"id":"google-ai/gemini-4-carbon","display_name":"google-ai/gemini-4-carbon (google-ai)"}]}`

// docLstTPreMigrationListing is that home's live listing: one policy id and one id the policy does not have.
const docLstTPreMigrationListing = `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]"},{"id":"claude-legacy/pre-migration-only[1m]"}]}`

// TestDoctorPreMigrationLegacyNodeShim holds the pre-migration home row of TestDoctorPreMigrationLegacyShim, moved
// here so that it runs with this file's inventory and TMPDIR, and its counterpart on a proven legacy Node listener.
// On the stock fixture's unidentified holder, beside a legacy registry entry, a 0.56.3 shim and a listing with an id
// the policy does not have fail as today. On this install's Node gateway serving the same, on its own public port,
// with no journal, both comparisons are not applicable, only Node records are given and the selected readiness line
// is not required.
func TestDoctorPreMigrationLegacyNodeShim(t *testing.T) {
	tests := map[string]struct {
		scene docLstTScene
		want  docLstTCell
		// lines are further complete report lines the row requires.
		lines []string
	}{
		"error: legacy registry home whose unidentified holder serves a stale 0.56.3 shim and older models gets no exemption": {
			scene: docLstTScene{
				kind:           docLstTUnknown,
				journal:        docLstTNoJournal,
				health:         docLstTStaleHealth,
				models:         docLstTPreMigrationListing,
				opts:           docCliTOptions{proxyModelsBody: docLstTLegacyProxyBody},
				legacyRegistry: true,
			},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired, holderNamed: true},
			lines: []string{"Codex readiness: serving-version-mismatch", "serving shim version: " + docLstTStaleVersion},
		},
		"success: pre-migration legacy node home with stale 0.56.3 shim serving older models exits zero": {
			scene: docLstTScene{
				kind:           docLstTNodeSame,
				journal:        docLstTNoJournal,
				health:         docLstTStaleHealth,
				models:         docLstTPreMigrationListing,
				opts:           docCliTOptions{proxyModelsBody: docLstTLegacyProxyBody},
				legacyRegistry: true,
			},
			want:  docLstTCell{code: 0, node: true, waived: true},
			lines: []string{"serving shim version: " + docLstTStaleVersion},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, tt.scene)
			res, ok := w.run(t)
			if !ok {
				return
			}
			docLstTAssert(t, res, w.facts().expect(tt.want).with(docLstTLog, tt.lines...))
		})
	}
}

// docLstTHeaderSequence projects the fixed section headers from the starts of the report's lines: each header at its
// first appearance, in the order the report reaches it. Lines that start with no header and later lines of a header
// already seen are not part of it.
func docLstTHeaderSequence(res docLstTResult, headers []string) []string {
	var got []string
	for _, line := range res.lines(docLstTLog) {
		for _, h := range headers {
			if strings.HasPrefix(line, h) && !slices.Contains(got, h) {
				got = append(got, h)
				break
			}
		}
	}
	return got
}

// TestDoctorSampledNodeListenerIsReadOnce checks, on a proven legacy Node listener whose listing is its own port,
// that doctor takes one sample of it (one /healthz request, one /v1/models request) and keeps its report's section
// order.
func TestDoctorSampledNodeListenerIsReadOnce(t *testing.T) {
	sections := []string{
		"gateway build: ",
		"state directory: ",
		"readiness hook form: ",
		"binary: ",
		"codex auth: ",
		"grok auth: ",
		"serving shim version: ",
		"model-gateway: /model ",
		"lifecycle evidence: ",
		"model fallback diagnostic: ",
		"catalog: ",
		"discovery cache: ",
		"Claude opus pin: ",
		"model window policy: ",
		"wiring: effective ",
		"default wiring target: ",
		"install scope: ",
	}
	tests := map[string]struct {
		scene        docLstTScene
		wantRequests map[string]int
	}{
		"success: legacy node with no journal is sampled once and its report keeps its section order": {
			scene:        docLstTSceneOf(docLstTNodeSame, docLstTNoJournal),
			wantRequests: map[string]int{"GET /healthz": 1, "GET /v1/models": 1},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, tt.scene)
			res, ok := w.run(t)
			if !ok {
				return
			}
			w.checkCell(t, res, docLstTCell{code: 0, node: true, waived: true})
			got := map[string]int{}
			for _, r := range w.node.requests() {
				got[r]++
			}
			if diff := gocmp.Diff(tt.wantRequests, got); diff != "" {
				t.Errorf("requests the node listener answered (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(sections, docLstTHeaderSequence(res, sections)); diff != "" {
				t.Errorf("section headers of the report in order of first appearance (-want +got):\n%s\nlog:\n%s", diff, res.log)
			}
		})
	}
}

// docLstTLegacyHookCommand is this install's Node readiness gate in the legacy shell form.
func docLstTLegacyHookCommand(gatewayHome string) string {
	return `node "` + filepath.Join(gatewayHome, "model-gateway.js") + `" readiness-gate`
}

// docLstTLegacyHook is a settings document whose UserPromptSubmit runs this install's Node readiness gate in the
// legacy shell form.
func docLstTLegacyHook(gatewayHome string) string {
	return fmt.Sprintf(`{"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":%q}]}]}}`+"\n", docLstTLegacyHookCommand(gatewayHome))
}

// docLstTCleanHooks is a settings document with hooks but no legacy hook string: the stable binary's readiness gate
// in exec form and a shell hook that runs something else.
func docLstTCleanHooks(stableCmd string) string {
	return fmt.Sprintf(`{"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"echo session-start"}]}],"UserPromptSubmit":[{"hooks":[{"type":"command","command":%q,"args":["readiness-gate"],"timeout":35}]}]}}`+"\n", stableCmd)
}

// docLstTHookFamilies are the legacy hook findings of a residue fixture: exactly the finding "legacy hook string in
// <quoted file>: <quoted configured command>" for the file that carries the legacy hook, with the scan-limit notice
// once, or no finding at all when no file carries one; and never the rejected alias "legacy readiness hook in ". Any
// other finding, about a clean file, another file or with another command, is not valid.
func docLstTHookFamilies(file, command string) []docLstTFamily {
	alias := docLstTNone("legacy hook alias", docLstTHeadHookAlias, docLstTLog)
	if file == "" {
		return []docLstTFamily{docLstTNone("legacy hook finding", docLstTHeadHook, docLstTLog), alias}
	}
	return []docLstTFamily{
		docLstTExact("legacy hook finding", docLstTHeadHook, docLstTLog, 1, docLstTHeadHook+docLstTQ(file)+": "+docLstTQ(command)),
		docLstTExact("hook scan limit", docLstTHookNotice, docLstTLog, 1, docLstTHookNotice),
		alias,
	}
}

// docLstTLauncherFamily is the launcher findings: exactly one "legacy launcher <quoted path> is not the trampoline" for
// each of paths, and no other.
func docLstTLauncherFamily(paths []string) (docLstTFamily, []docLstTLine) {
	f := docLstTExact("legacy launcher", docLstTHeadLauncher, docLstTLog, len(paths))
	var each []docLstTLine
	for _, p := range paths {
		r := docLstTHeadLauncher + docLstTQ(p) + " is not the trampoline"
		f.records = append(f.records, r)
		each = append(each, docLstTLine{docLstTLog, r})
	}
	return f, each
}

// The settings scopes the plan's doctor paragraph names for legacy hook strings.
const (
	docLstTUserScope       = "user"
	docLstTProjectScope    = "current project"
	docLstTRegisteredScope = "registered project"
)

// TestDoctorReportsLegacyInstallationResidue checks the reports the plan's doctor paragraph lists beside the
// listener and the journal: a launcher that is not the trampoline, and legacy hook strings in the user settings, the
// current project and registered projects, with the statement that unregistered projects cannot be checked. Each is
// information on an otherwise healthy home (the stock fixture's holder, judged as today), so the exit code stays 0.
// The complete set of launcher findings is one record per pinned Node launcher placed, and none for the publisher's
// canonical trampoline or an absent launcher. The complete set of hook findings is the one record of the file that
// carries the legacy hook, with its path and configured command as quoted fields, and none about a file whose hooks
// are the exec-form readiness gate and other commands. The Node launchers are the pinned plugin images the publisher
// recognizes.
func TestDoctorReportsLegacyInstallationResidue(t *testing.T) {
	commandLauncher, err := os.ReadFile(filepath.Join("..", "..", "selfinstall", "testdata", "node-command-launcher.js"))
	if err != nil {
		t.Fatalf("fixture error: read the pinned Node command launcher: %v", err)
	}
	updateLauncher, err := os.ReadFile(filepath.Join("..", "..", "selfinstall", "testdata", "node-update-launcher.js"))
	if err != nil {
		t.Fatalf("fixture error: read the pinned Node update launcher: %v", err)
	}
	nodeImages := [2][]byte{commandLauncher, updateLauncher}
	tests := map[string]struct {
		// launchers are what the row places at the command launcher and at the update launcher: "node" is the pinned
		// Node launcher, "trampoline" the publisher's canonical image, and "" places nothing.
		launchers [2]string
		// legacyHook is the scope whose settings carry this install's legacy hook string; cleanHooks are the scopes
		// whose settings carry only hooks that are not it.
		legacyHook string
		cleanHooks []string
	}{
		"success: the pinned node command launcher is reported as not the trampoline and the canonical update launcher is not": {
			launchers: [2]string{"node", "trampoline"},
		},
		"success: the pinned node update launcher is reported as not the trampoline and the canonical command launcher is not": {
			launchers: [2]string{"trampoline", "node"},
		},
		"success: the canonical trampoline launchers are not reported": {
			launchers: [2]string{"trampoline", "trampoline"},
		},
		"success: a legacy hook string in the user settings is reported with its command and file and non-legacy hooks elsewhere are not": {
			legacyHook: docLstTUserScope,
			cleanHooks: []string{docLstTProjectScope, docLstTRegisteredScope},
		},
		"success: a legacy hook string in the current project's settings is reported with its command and file and non-legacy hooks elsewhere are not": {
			legacyHook: docLstTProjectScope,
			cleanHooks: []string{docLstTUserScope, docLstTRegisteredScope},
		},
		"success: a legacy hook string in a registered project's settings is reported with its command and file and non-legacy hooks elsewhere are not": {
			legacyHook: docLstTRegisteredScope,
			cleanHooks: []string{docLstTUserScope, docLstTProjectScope},
		},
		"success: exec-form and other non-legacy hooks in every scope are not reported as legacy hook strings": {
			cleanHooks: []string{docLstTUserScope, docLstTProjectScope, docLstTRegisteredScope},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, docLstTSceneOf(docLstTUnknown, docLstTNoJournal))
			var reported []string
			var retired []docLstTLine
			for i, kind := range tt.launchers {
				path := filepath.Join(w.f.legacyHome, [...]string{"model-gateway.js", "update.js"}[i])
				switch kind {
				case "node":
					docCliTWriteFile(t, path, string(nodeImages[i]), 0o600)
					reported = append(reported, path)
				case "trampoline":
					role := [...]string{"command", "update"}[i]
					image, err := os.ReadFile(filepath.Join("..", "..", "selfinstall", "testdata", "go-0.57.0-"+role+"-launcher.js"))
					if err != nil {
						t.Fatal(err)
					}
					docCliTWriteFile(t, path, string(image), 0o600)
					retired = append(retired, docLstTLine{docLstTLog, fmt.Sprintf("%q is a retired compatibility file; you can delete it once no settings file names it.", path)})
					if err := os.Chmod(path, 0o600); err != nil {
						t.Fatalf("fixture error: chmod %s: %v", path, err)
					}
				}
			}
			registered := filepath.Join(w.f.root, "registered-project")
			files := map[string]string{
				docLstTUserScope:       w.f.userSettingsPath(),
				docLstTProjectScope:    w.f.sharedSettingsPath(),
				docLstTRegisteredScope: filepath.Join(registered, ".claude", "settings.local.json"),
			}
			if tt.legacyHook == docLstTRegisteredScope || slices.Contains(tt.cleanHooks, docLstTRegisteredScope) {
				docCliTWriteFile(t, w.f.registryPath(), fmt.Sprintf(`{"projects":[%q]}`+"\n", registered), 0o600)
			}
			if tt.legacyHook != "" {
				docCliTWriteFile(t, files[tt.legacyHook], docLstTLegacyHook(w.f.legacyHome), 0o600)
			}
			for _, scope := range tt.cleanHooks {
				docCliTWriteFile(t, files[scope], docLstTCleanHooks(w.stableCmd), 0o600)
			}
			res, ok := w.run(t)
			if !ok {
				return
			}
			launchers, each := docLstTLauncherFamily(reported)
			e := w.facts().expect(docLstTCell{code: 0}).also(launchers).also(docLstTHookFamilies(files[tt.legacyHook], docLstTLegacyHookCommand(w.f.legacyHome))...)
			e.present = append(e.present, each...)
			e.present = append(e.present, retired...)
			docLstTAssert(t, res, e)
		})
	}
}

func TestDoctorDistinguishesNodeInstallationFromGoReadiness(t *testing.T) {
	nodeImage, err := os.ReadFile(filepath.Join("..", "..", "selfinstall", "testdata", "node-command-launcher.js"))
	if err != nil {
		t.Fatal(err)
	}
	tests := map[string]struct {
		kind          docLstTKind
		wantReadiness string
	}{
		"success: a stopped Node installation does not imply a listener":           {kind: docLstTVacant, wantReadiness: "shim-down"},
		"success: healthy Node is named as the Node holder":                        {kind: docLstTNodeSame},
		"success: an owned Go supervisor is ready despite a Node launcher on disk": {kind: docLstTGoReady, wantReadiness: "ready"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			scene := docLstTSceneOf(tt.kind, docLstTNoJournal)
			// Both builds read the healthy proxy from the same S; the Node listener answers the same
			// health version as Go, so ownership rather than proxy availability or version decides attribution.
			scene.opts.stateDirOverride = true
			scene.health = docLstTCurrentHealth
			w := docLstTArrange(t, scene)
			launcher := filepath.Join(w.f.legacyHome, "model-gateway.js")
			docCliTWriteFile(t, launcher, string(nodeImage), 0o600)
			// The fixture proves the holder or vacancy again before invoking doctor and releases it after sampling.
			res, ok := w.run(t)
			if !ok {
				return
			}
			wantNodeHolder := tt.kind == docLstTNodeSame
			log := res.lines(docLstTLog)
			scriptFinding := "legacy launcher " + strconv.Quote(launcher) + " is not the trampoline"
			if !slices.Contains(log, scriptFinding) {
				t.Errorf("doctor omitted the Node install artifact %q; log:\n%s", scriptFinding, res.log)
			}
			if got := slices.Contains(log, docLstTVersionNA); got != wantNodeHolder {
				t.Errorf("Go serving-version waiver = %t, want %t; log:\n%s", got, wantNodeHolder, res.log)
			}
			if wantNodeHolder {
				holder := w.facts().holderRecord()
				if !slices.Contains(log, holder) {
					t.Errorf("doctor omitted the live Node holder %q; log:\n%s", holder, res.log)
				}
			} else if strings.Contains(res.log, ": legacy-node (PID ") {
				t.Errorf("doctor mistook a Node launcher for a live Node holder; log:\n%s", res.log)
			}
			docLstTAssertReadinessAttribution(t, w, res, tt.wantReadiness)
		})
	}
}

func TestStatusDistinguishesNodeHealthFromGoReadiness(t *testing.T) {
	tests := map[string]struct {
		kind          docLstTKind
		wantReadiness string
	}{
		"success: a healthy matching-version Node listener is not the installed Go gateway": {kind: docLstTNodeSame},
		"success: the owned Go listener reports running and ready":                          {kind: docLstTGoReady, wantReadiness: "ready"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			scene := docLstTSceneOf(tt.kind, docLstTNoJournal)
			scene.health = docLstTCurrentHealth
			scene.opts.stateDirOverride = true
			w := docLstTArrange(t, scene)
			// Before the command snapshots the tree, install the ordinary reader's lock and, for Go,
			// restore the decimal mirror removed by the doctor-only fixture. Only the command's report is at issue.
			_, err := (ownership.Store{Root: w.f.stateDir}).ReadContext(t.Context(), "guardian")
			if w.owned != nil && err != nil || w.owned == nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("prepare normal status record observation: %v", err)
			}
			res, ok := w.runCommand(t, statuscli.Run)
			if !ok {
				return
			}
			docLstTAssertReadinessAttribution(t, w, res, tt.wantReadiness)
		})
	}
}

func docLstTAssertReadinessAttribution(t *testing.T, w *docLstTWorld, res docLstTResult, wantReadiness string) {
	t.Helper()
	const ready = "Codex readiness: ready"
	const readinessPrefix = "Codex readiness: "
	var wantShim string
	switch w.kind {
	case docLstTNodeSame:
		wantShim = fmt.Sprintf("running-foreign (PID %d, %s)", w.holderPID, w.f.legacyHome)
	case docLstTGoReady:
		wantShim = "running-ours (serving " + docCliTVersion + ")"
	case docLstTVacant:
		wantShim = "stopped"
	default:
		t.Fatalf("fixture has no expected readiness attribution for %q", w.kind)
	}
	var shim, readiness []string
	for _, stream := range []docLstTStream{docLstTLog, docLstTErr} {
		for _, line := range res.lines(stream) {
			switch {
			case strings.HasPrefix(line, "shim (model router) on :"):
				shim = append(shim, line)
			case strings.HasPrefix(line, readinessPrefix):
				readiness = append(readiness, line)
			}
		}
	}
	if diff := gocmp.Diff([]string{"shim (model router) on :" + w.listingPort + ": " + wantShim}, shim); diff != "" {
		t.Errorf("shim attribution (-want +got):\n%s", diff)
	}
	if wantReadiness != "" {
		if diff := gocmp.Diff([]string{readinessPrefix + wantReadiness}, readiness); diff != "" {
			t.Errorf("Codex readiness (-want +got):\n%s", diff)
		}
	} else if slices.Contains(readiness, ready) {
		// This generic ready record claims readiness of the installed Go gateway; a separate Node health
		// record with explicit attribution is valid and is not rejected.
		t.Errorf("Node health was reported as Go readiness: %q", ready)
	}
	if t.Failed() {
		t.Logf("exit code %d\nlog:\n%s\nstderr:\n%s", res.code, res.log, res.errs)
	}
}

// TestDoctorMigrationHistoryDiagnostics checks that doctor reads migration history only from the legacy directory,
// not the Go default or an override. An unreadable migration root
// and an older unfinished journal followed by a later one fail with the shared history record, which names the
// migration root, an opaque cause and the inspect-before-retry clause.
func TestDoctorMigrationHistoryDiagnostics(t *testing.T) {
	tests := map[string]struct {
		scene docLstTScene
		want  docLstTCell
	}{
		"success: an unfinished journal in the install home is reported when the state directory is overridden": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTForward, health: docLstTCurrentHealth, opts: docCliTOptions{stateDirOverride: true}},
			want:  docLstTCell{code: 0, journal: docLstTForward},
		},
		"error: an invalid journal in the install home fails when the state directory is overridden": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTInvalid, health: docLstTCurrentHealth, opts: docCliTOptions{stateDirOverride: true}},
			want:  docLstTCell{code: 1, journal: docLstTInvalid},
		},
		"success: an invalid journal below the default Go root is not the history": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTInvalid, historyInState: true, health: docLstTCurrentHealth},
			want:  docLstTCell{code: 0},
		},
		"success: an invalid journal below the overridden state directory is not the history": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTInvalid, historyInState: true, health: docLstTCurrentHealth, opts: docCliTOptions{stateDirOverride: true}},
			want:  docLstTCell{code: 0},
		},
		"error: an unreadable migration root fails with the history diagnostic": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTUnreadable, health: docLstTCurrentHealth},
			want:  docLstTCell{code: 1, journal: docLstTUnreadable},
		},
		"error: an older unfinished journal followed by a later committed one fails with the history diagnostic": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTAmbiguous, health: docLstTCurrentHealth},
			want:  docLstTCell{code: 1, journal: docLstTAmbiguous},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, tt.scene)
			res, ok := w.run(t)
			if !ok {
				return
			}
			w.checkCell(t, res, tt.want)
		})
	}
}

// docLstTControlFacts are the literal facts of the oracle controls: the holder kind and history the control names, an
// install home at /fixture (so the Node script is /fixture/bin/model-gateway.js), the public port 18764, the listing
// port 18799 on a split listener, and process 4242, except on an inconclusive sample, which observes no holder process
// (PID 0), as the process fixture records it.
func docLstTControlFacts(kind docLstTKind, journal docLstTJournal) docLstTFacts {
	pid := 4242
	if kind == docLstTInconclusive {
		pid = 0
	}
	return docLstTFacts{
		kind:          kind,
		journal:       journal,
		health:        docLstTStaleHealth,
		models:        docLstTLegacyListing,
		gatewayHome:   "/fixture",
		stableCmd:     "/fixture/bin/model-gateway",
		publicPort:    "18764",
		listingPort:   "18799",
		holderPID:     pid,
		otherRoot:     "/other/model-gateway",
		localSettings: "/fixture/.claude/settings.local.json",
		hostsFile:     "/fixture/hosts",
	}
}

// docLstTPick returns the families of fams with the given names, in that order. A name that is not among them is a
// broken control.
func docLstTPick(t *testing.T, fams []docLstTFamily, names ...string) []docLstTFamily {
	t.Helper()
	var out []docLstTFamily
	for _, name := range names {
		i := slices.IndexFunc(fams, func(f docLstTFamily) bool { return f.name == name })
		if i < 0 {
			t.Fatalf("broken control: no family %q", name)
		}
		out = append(out, fams[i])
	}
	return out
}

// Literal values of the controls.
const (
	docLstTCtlScript   = `"/fixture/bin/model-gateway.js"`
	docLstTCtlCategory = "model-gateway: ERROR: Codex auth-missing on this legacy-node listener; remedy: "
	docLstTCtlURL      = `model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in "/fixture/.claude/settings.local.json" [effective]; remedy: `
	docLstTCtlUserURL  = `model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in "/fixture/.claude/settings.json" [shadowed]; remedy: `
	docLstTCtlSettings = "/fixture/.claude/settings.json"
	docLstTCtlOther    = "/fixture/other/.claude/settings.json"
	docLstTCtlHook     = `node "/fixture/model-gateway.js" readiness-gate`
	docLstTCtlNotice   = "legacy hook strings: unregistered projects cannot be checked"
	docLstTCtlHistory  = `model-gateway: ERROR: cannot read migration history in "/fixture/migration/20261128T060000.000000001Z": "manifest truncated". Inspect the history before retrying.`
	docLstTCtlRootH    = `model-gateway: ERROR: cannot read migration history in "/fixture/migration": "not a directory". Inspect the history before retrying.`
	docLstTCtlBlocked  = `model-gateway: ERROR: Codex upstream-blocked (HTTP 403 since "2026-12-03T00:00:00.000Z"): "organization disabled"; remedy: `
	docLstTCtlSplitFwd = `model-gateway: ERROR: legacy-node is incompatible with the unfinished migration (forward); remedy: ` + docLstTKeepFilesAdvice
	docLstTCtlSplitRev = `model-gateway: ERROR: legacy-node is incompatible with the unfinished migration (reverse); remedy: ` + docLstTKeepFilesAdvice
	docLstTCtlSplitCom = `model-gateway: ERROR: legacy-node conflicts with the Go commit; remedy: ` + docLstTKeepFilesAdvice
	docLstTCtlSameCom  = `model-gateway: ERROR: legacy-node unexpected after Go commit; remedy: ` + docLstTKeepFilesAdvice
	docLstTCtlSameFwd  = `model-gateway: ERROR: legacy-node blocks unfinished migration; remedy: ` + docLstTKeepFilesAdvice
	docLstTCtlRootNode = `model-gateway: ERROR: legacy-node on :18764 while the migration history cannot be read; remedy: ` + docLstTKeepFilesAdvice
	docLstTCtlTopical  = "legacy-node information after Go commit: follow the offline migration runbook."
	docLstTCtlMode     = `model-gateway: ERROR: effective "project settings.local.json" uses default mode, but shadowed "user settings.json" uses legacy mode; remedy: Migration is unavailable; keep using the Node plugin.`
	docLstTCtlUnreg    = `model-gateway: wired-but-unregistered project in "/fixture/.claude/settings.local.json"; remedy: Migration is unavailable; keep using the Node plugin.`
	docLstTCtlLeftover = `model-gateway: leftover gateway settings: aliases pinned to "none", no gateway routing in "/fixture/.claude/settings.json"; remedy: Migration is unavailable; keep using the Node plugin.`
	docLstTCtlProcMode = `model-gateway: ERROR: effective process env ANTHROPIC_BASE_URL uses default mode, but shadowed project settings.local.json uses legacy mode. Process env wins. Update or remove its ANTHROPIC_BASE_URL before changing settings. Restart Claude Code.`
	docLstTCtlIdentity = `public listener on :18764: legacy-node (PID 4242)`
)

// TestDoctorRowOracleControls feeds literal doctor output to the row oracle and checks its verdict: each control's
// lines either satisfy the expectation the oracle builds from the control's literal facts, or fail it. The lines are
// independent inputs, not the output of the formatter under test, so that a record builder that drifts from the
// contract's literal form turns a success control red, and a defect the oracle cannot see turns an error control red.
func TestDoctorRowOracleControls(t *testing.T) {
	type expectFn func(t *testing.T, x docLstTFacts) docLstTExpect
	families := func(build func(x docLstTFacts) []docLstTFamily, names ...string) expectFn {
		return func(t *testing.T, x docLstTFacts) docLstTExpect {
			fams := build(x)
			if len(names) > 0 {
				fams = docLstTPick(t, fams, names...)
			}
			return docLstTExpect{families: fams}
		}
	}
	stems := families(docLstTFacts.incompatibilityFamilies)
	advice := func(c docLstTCell, names ...string) expectFn {
		return families(func(x docLstTFacts) []docLstTFamily { return x.nodeAdviceFamilies(c) }, names...)
	}
	wiring := func(c docLstTCell, names ...string) expectFn {
		return families(func(x docLstTFacts) []docLstTFamily { return x.wiringFamilies(c) }, names...)
	}
	comparisons := func(c docLstTCell) expectFn {
		return families(func(x docLstTFacts) []docLstTFamily { return x.comparisonFamilies(c) })
	}
	holder := families(docLstTFacts.holderFamilies)
	history := families(docLstTFacts.historyFamilies)
	hooks := func(file, command string) expectFn {
		return func(*testing.T, docLstTFacts) docLstTExpect {
			return docLstTExpect{families: docLstTHookFamilies(file, command)}
		}
	}
	launchers := func(paths ...string) expectFn {
		return func(*testing.T, docLstTFacts) docLstTExpect {
			f, each := docLstTLauncherFamily(paths)
			return docLstTExpect{present: each, families: []docLstTFamily{f}}
		}
	}
	pinInventory := func(*testing.T, docLstTFacts) docLstTExpect {
		return docLstTExpect{families: []docLstTFamily{docLstTPinInventoryFamily("/fixture/wired-projects.json")}}
	}
	category := advice(docLstTCell{categories: []string{"auth-missing"}}, "codex readiness and holds")
	projectURL := wiring(docLstTCell{urls: []docLstTURL{{"/fixture/.claude/settings.local.json", "effective", "project"}}}, "legacy URL")
	userURL := wiring(docLstTCell{urls: []docLstTURL{{docLstTCtlSettings, "shadowed", "user"}}}, "legacy URL")
	processURL := wiring(docLstTCell{urls: []docLstTURL{{}}}, "legacy URL")
	twoURLs := wiring(docLstTCell{urls: []docLstTURL{{"/fixture/.claude/settings.local.json", "effective", "project"}, {docLstTCtlSettings, "shadowed", "user"}}}, "legacy URL")
	fileMode := wiring(docLstTCell{mode: docLstTFileWinsMode}, "mode conflict")
	processMode := wiring(docLstTCell{mode: docLstTProcessWinsMode}, "mode conflict")
	blocked := docLstTControlFacts(docLstTNodeSame, docLstTNoJournal)
	blocked.hold, blocked.holdObserved = "blocked", "2026-12-03T00:00:00.000Z"
	unavailable := docLstTControlFacts(docLstTNodeSame, docLstTNoJournal)
	unavailable.hold, unavailable.holdObserved, unavailable.holdExpires = "unavailable", "2026-12-05T10:00:00.000Z", "2026-12-05T10:00:30.000Z"
	nodeNone := docLstTControlFacts(docLstTNodeSame, docLstTNoJournal)
	// leftoverNode is a proven Node listener whose fixture left gateway settings with no routing and no pinned alias in
	// the user settings file, beside the wired and unregistered project settings.
	leftoverNode := nodeNone
	leftoverNode.leftoverFile, leftoverNode.aliasesCSV = docLstTCtlSettings, "none"
	ownedReady := docLstTControlFacts(docLstTGoReady, docLstTNoJournal)

	tests := map[string]struct {
		facts  docLstTFacts
		expect expectFn
		log    []string
		errs   []string
		accept bool
	}{
		// The four incompatibility stems.
		"success: the same-listener committed record is accepted": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTCommitted), expect: stems,
			errs: []string{docLstTCtlSameCom}, accept: true,
		},
		"error: a bare committed stem beside the valid committed record is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTCommitted), expect: stems,
			errs: []string{docLstTCtlSameCom, "model-gateway: ERROR: legacy-node unexpected after Go commit"},
		},
		"error: the old committed record without its remedy beside a valid one is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTCommitted), expect: stems,
			errs: []string{docLstTCtlSameCom, "model-gateway: ERROR: legacy-node unexpected after Go commit; stop with Node CLI and inspect cutover"},
		},
		"error: a committed record printed on the report stream is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTCommitted), expect: stems,
			log: []string{docLstTCtlSameCom},
		},
		"error: a bare committed claim beside a topical runbook line is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTCommitted), expect: stems,
			errs: []string{"model-gateway: ERROR: legacy-node unexpected after Go commit; stop with Node CLI and inspect cutover"},
			log:  []string{docLstTCtlTopical},
		},
		"success: the same-listener unfinished record is accepted": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTForward), expect: stems,
			errs: []string{docLstTCtlSameFwd}, accept: true,
		},
		"error: a bare unfinished stem beside the valid unfinished record is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTForward), expect: stems,
			errs: []string{docLstTCtlSameFwd, "model-gateway: ERROR: legacy-node blocks unfinished migration"},
		},
		"error: the same-listener unfinished record with old stop and resume instructions is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTForward), expect: stems,
			errs: []string{"model-gateway: ERROR: legacy-node blocks unfinished migration; stop with Node CLI, then resume or roll back; remedy: Migration is unavailable; keep using the Node plugin."},
		},
		"success: the split unfinished forward record is accepted": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTForward), expect: stems,
			errs: []string{docLstTCtlSplitFwd}, accept: true,
		},
		"error: the split unfinished record without read-only advice is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTForward), expect: stems,
			errs: []string{"model-gateway: ERROR: legacy-node is incompatible with the unfinished migration (forward)"},
		},
		"error: the split unfinished record with an extra full stop is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTForward), expect: stems,
			errs: []string{docLstTCtlSplitFwd + "."},
		},
		"error: a bare split unfinished stem beside the valid split record is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTForward), expect: stems,
			errs: []string{docLstTCtlSplitFwd, "model-gateway: ERROR: legacy-node is incompatible with the unfinished migration"},
		},
		"error: the same-listener record on a split listing is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTForward), expect: stems,
			errs: []string{docLstTCtlSameFwd},
		},
		"error: a wrong-direction split record beside the right one is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTForward), expect: stems,
			errs: []string{docLstTCtlSplitFwd, docLstTCtlSplitRev},
		},
		"success: the split unfinished reverse record of the contract is accepted": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTReverse), expect: stems,
			errs: []string{docLstTCtlSplitRev}, accept: true,
		},
		"error: the forward direction on a reversing journal is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTReverse), expect: stems,
			errs: []string{docLstTCtlSplitFwd},
		},
		"success: the split committed record is accepted": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTCommitted), expect: stems,
			errs: []string{docLstTCtlSplitCom}, accept: true,
		},
		"error: a bare split committed stem beside a topical runbook line is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTCommitted), expect: stems,
			errs: []string{"model-gateway: ERROR: legacy-node conflicts with the Go commit"},
			log:  []string{docLstTCtlTopical},
		},
		"error: the split committed record with an extra full stop is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTCommitted), expect: stems,
			errs: []string{docLstTCtlSplitCom + "."},
		},
		"error: a bare split committed stem beside the valid split committed record is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTCommitted), expect: stems,
			errs: []string{docLstTCtlSplitCom, "model-gateway: ERROR: legacy-node conflicts with the Go commit"},
		},
		"error: an incompatibility record without an unfinished or committed journal is rejected": {
			facts: nodeNone, expect: stems,
			errs: []string{docLstTCtlSameCom},
		},
		"error: an incompatibility record on a holder that is not the node listener is rejected": {
			facts: docLstTControlFacts(docLstTGoStale, docLstTCommitted), expect: stems,
			errs: []string{docLstTCtlSameCom},
		},

		// One complete action in the remedy field of a readiness category.
		"success: safe advice for a readiness category is accepted": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Migration is unavailable; keep using the Node plugin."}, accept: true,
		},
		"error: the old migration runbook direction is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Follow the offline migration runbook."},
		},
		"error: advice must not add a recovery-version command": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Migration is unavailable; keep using the Node plugin. Run a recovery version to roll back."},
		},
		"error: a category action that only says the legacy entry exists is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Legacy entry /fixture/bin/model-gateway.js exists."},
		},
		"error: a category action that mentions the runbook without directing to it is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "legacy entry /fixture/bin/model-gateway.js exists; the offline migration runbook covers this listener."},
		},
		"error: a bare runbook mention as the category action is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "the offline migration runbook"},
		},
		"error: a node command with a longer subcommand word is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "node " + docLstTCtlScript + " setup-guide"},
		},
		"error: a node stop command with a suffix on its word is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "run node " + docLstTCtlScript + " stop.bak"},
		},
		"error: a quoted log line that holds a node command is rejected as an action": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "The log contained: node " + docLstTCtlScript + " stop."},
		},
		"error: a negated runbook direction is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Do not follow the offline migration runbook."},
		},
		"error: a runbook direction negated at a distance is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Do not, under any circumstances, follow the offline migration runbook."},
		},
		"error: a runbook action followed by then ensure is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Follow the offline migration runbook; then ensure."},
		},
		"error: a runbook action followed by rerun setup is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Follow the offline migration runbook; rerun setup."},
		},
		"error: a node stop command followed by then ensure is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "node " + docLstTCtlScript + " stop, then ensure."},
		},
		"error: a quoted go ensure command as the action is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + `"model-gateway" "ensure"`},
		},
		"error: a quoted env write command as the action is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + `'env' '--write-project'`},
		},
		"error: a runbook action followed by a quoted go login is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + `Follow the offline migration runbook; run "model-gateway" "login".`},
		},
		"error: a runbook action followed by a quoted next setup step is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + `Follow the offline migration runbook; the next step is "setup" to repair wiring.`},
		},
		"error: a runbook action followed by an unquoted next setup step is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Follow the offline migration runbook; the next step is setup to repair wiring."},
		},
		"error: a setup fact fused with the runbook direction is not a second rendering": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Setup is already complete; follow the offline migration runbook."},
		},
		"error: a provider sign-in command is not a node category action": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Run `\"/fixture/bin/claude-code-proxy\" google-ai auth login`."},
		},
		"error: the runbook action without its full stop is rejected": {
			facts: nodeNone, expect: category, errs: []string{docLstTCtlCategory + "Follow the offline migration runbook"},
		},
		"error: a category record without its remedy field is rejected": {
			facts: nodeNone, expect: category, errs: []string{"model-gateway: ERROR: Codex auth-missing on this legacy-node listener"},
		},
		"error: the old go login remedy on a node category record is rejected": {
			facts: nodeNone, expect: category, errs: []string{"model-gateway: ERROR: Codex auth-missing on this legacy-node listener. Run `\"/fixture/bin/model-gateway\" login`, then retry."},
		},
		"error: a node readiness record of a category that is not a failing check is rejected": {
			facts: nodeNone, expect: category,
			errs: []string{docLstTCtlCategory + "Migration is unavailable; keep using the Node plugin.", "model-gateway: ERROR: Codex serving-version-mismatch on this legacy-node listener; remedy: Migration is unavailable; keep using the Node plugin."},
		},
		"error: a valid category record beside a malformed duplicate is rejected": {
			facts: nodeNone, expect: category,
			errs: []string{docLstTCtlCategory + "Migration is unavailable; keep using the Node plugin.", docLstTCtlCategory + "Follow the offline migration runbook; then ensure."},
		},
		"success: facts and provider lines outside the reserved heads are not read as actions": {
			facts: nodeNone, expect: category,
			errs: []string{docLstTCtlCategory + "Migration is unavailable; keep using the Node plugin."},
			log: []string{
				"codex auth: MISSING",
				"Codex readiness: auth-missing",
				"binary: MISSING",
				"Setup is already complete.",
				"grok auth: Grok CLI auth is missing. Run `grok` and log in again.",
				"proxy google-ai auth: MISSING (claude-code-proxy has no Google-ai sign-in. Run `\"/fixture/bin/claude-code-proxy\" google-ai auth login`.)",
				"proxy vertex auth: run gcloud auth application-default login",
				"discovery cache: /fixture/discovery.json; not cached; OAuth login",
				"lifecycle evidence: ensure-hook-wait-cut-short",
			},
			accept: true,
		},

		// Holds, hosts, wiring and settings findings on the Node listener.
		"success: the node upstream block record with Node advice is accepted": {
			facts: blocked, expect: advice(docLstTCell{}, "codex readiness and holds"), errs: []string{docLstTCtlBlocked + "Migration is unavailable; keep using the Node plugin."}, accept: true,
		},
		"error: the node setup command is not an alternate upstream block action": {
			facts: blocked, expect: advice(docLstTCell{}, "codex readiness and holds"), errs: []string{docLstTCtlBlocked + "Run node " + docLstTCtlScript + " setup."},
		},
		"error: an action inside the quoted block evidence followed by go advice is rejected": {
			facts: blocked, expect: advice(docLstTCell{}, "codex readiness and holds"),
			errs: []string{`model-gateway: ERROR: Codex upstream-blocked (HTTP 403 since "2026-12-03T00:00:00.000Z"): "organization disabled; remedy: Migration is unavailable; keep using the Node plugin."; then ensure`},
		},
		"error: an upstream block record that loses its remedy is rejected": {
			facts: blocked, expect: advice(docLstTCell{}, "codex readiness and holds"), errs: []string{`model-gateway: ERROR: Codex upstream-blocked (HTTP 403 since "2026-12-03T00:00:00.000Z"): "organization disabled"`},
		},
		"success: the node upstream unavailability record with Node advice is accepted": {
			facts: unavailable, expect: advice(docLstTCell{}, "codex readiness and holds"),
			errs:   []string{`model-gateway: ERROR: Codex upstream-unavailable (HTTP 503 since "2026-12-05T10:00:00.000Z"); dispatch holds until "2026-12-05T10:00:30.000Z"; remedy: Migration is unavailable; keep using the Node plugin.`},
			accept: true,
		},
		"error: an upstream unavailability record with other times is rejected": {
			facts: unavailable, expect: advice(docLstTCell{}, "codex readiness and holds"),
			errs: []string{`model-gateway: ERROR: Codex upstream-unavailable (HTTP 503 since "2026-12-05T10:00:01.000Z"); dispatch holds until "2026-12-05T10:00:30.000Z"; remedy: Migration is unavailable; keep using the Node plugin.`},
		},
		"success: the node hosts record with Node advice is accepted": {
			facts: nodeNone, expect: wiring(docLstTCell{hostsBlock: true}, "hosts block"),
			errs: []string{`model-gateway: ERROR: Node-managed hosts block in "/fixture/hosts"; remedy: Migration is unavailable; keep using the Node plugin.`}, accept: true,
		},
		"error: the node remote-control command is not an alternate hosts action": {
			facts: nodeNone, expect: wiring(docLstTCell{hostsBlock: true}, "hosts block"),
			errs: []string{`model-gateway: ERROR: Node-managed hosts block in "/fixture/hosts"; remedy: Run node ` + docLstTCtlScript + ` remote-control disable --confirm.`},
		},
		"error: today's hosts remedy on the node listener is rejected": {
			facts: nodeNone, expect: wiring(docLstTCell{hostsBlock: true}, "hosts block"),
			errs: []string{docCliTHostsBlockRemedy("/fixture/hosts")},
		},
		"success: the node unwired record with Node advice is accepted": {
			facts: nodeNone, expect: wiring(docLstTCell{unwired: true}, "unwired"),
			errs: []string{"model-gateway: ERROR: wiring is not configured; remedy: Migration is unavailable; keep using the Node plugin."}, accept: true,
		},
		"error: today's unwired record with its env write on the node listener is rejected": {
			facts: nodeNone, expect: wiring(docLstTCell{unwired: true}, "unwired"),
			errs: []string{"model-gateway: ERROR: wiring is not configured. Run /model-gateway:model-gateway, then use its env --write-project command and restart Claude Code."},
		},
		"success: the node file-only mode conflict record is accepted": {
			facts: nodeNone, expect: fileMode, errs: []string{docLstTCtlMode}, accept: true,
		},
		"error: today's go mode sentence after the valid node record is rejected": {
			facts: nodeNone, expect: fileMode,
			errs: []string{docLstTCtlMode, "model-gateway: ERROR: effective project settings.local.json uses default mode, but shadowed user settings.json uses legacy mode. Project settings.local.json wins. Make the modes agree with env --write-project or remove ANTHROPIC_BASE_URL from user settings.json. Restart Claude Code."},
		},
		"error: the process-winner sentence does not stand in for a file-only conflict": {
			facts: nodeNone, expect: fileMode,
			errs: []string{"model-gateway: ERROR: effective process env ANTHROPIC_BASE_URL uses default mode, but shadowed project settings.local.json uses legacy mode. Process env wins. Update or remove its ANTHROPIC_BASE_URL before changing settings. Restart Claude Code."},
		},
		"error: a mode conflict record with the two locations exchanged is rejected": {
			facts: nodeNone, expect: fileMode,
			errs: []string{`model-gateway: ERROR: effective "user settings.json" uses legacy mode, but shadowed "project settings.local.json" uses default mode; remedy: Migration is unavailable; keep using the Node plugin.`},
		},
		"success: the process-winner shell correction is accepted on the node listener": {
			facts: nodeNone, expect: processMode, errs: []string{docLstTCtlProcMode}, accept: true,
		},
		"error: a runbook record instead of the process-winner shell correction is rejected": {
			facts: nodeNone, expect: processMode,
			errs: []string{`model-gateway: ERROR: effective "process env ANTHROPIC_BASE_URL" uses default mode, but shadowed "project settings.local.json" uses legacy mode; remedy: Migration is unavailable; keep using the Node plugin.`},
		},
		"error: a malformed effective record after the process-winner shell correction is rejected": {
			facts: nodeNone, expect: processMode,
			errs: []string{docLstTCtlProcMode, `model-gateway: ERROR: effective process env ANTHROPIC_BASE_URL uses default mode`},
		},
		"success: a project file URL before a migration gives the project-scope node settings command": {
			facts: nodeNone, expect: projectURL, errs: []string{docLstTCtlURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-project."}, accept: true,
		},
		"error: the user-scope command on a project file URL is rejected": {
			facts: nodeNone, expect: projectURL, errs: []string{docLstTCtlURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-user."},
		},
		"error: the runbook alternative on a project file URL before a migration is rejected": {
			facts: nodeNone, expect: projectURL, errs: []string{docLstTCtlURL + "Remove the hosts block first, then follow the offline migration runbook."},
		},
		"error: an unterminated script quote in the URL action is rejected": {
			facts: nodeNone, expect: projectURL, errs: []string{docLstTCtlURL + `Remove the hosts block first, then run node "/fixture/bin/model-gateway.js env --write-project.`},
		},
		"error: an unterminated flag quote in the URL action is rejected": {
			facts: nodeNone, expect: projectURL, errs: []string{docLstTCtlURL + `Follow the offline migration runbook; run node "/fixture/bin/model-gateway.js" env "--write-project`},
		},
		"error: a fully token-quoted node command is not another URL rendering": {
			facts: nodeNone, expect: projectURL, errs: []string{docLstTCtlURL + `Remove the hosts block first, then run node "/fixture/bin/model-gateway.js" "env" "--write-project".`},
		},
		"error: today's go file remedy beside the valid node URL record is rejected": {
			facts: nodeNone, expect: projectURL,
			errs: []string{docLstTCtlURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-project.", docCliTLegacyFileRemedy("/fixture/.claude/settings.local.json", "effective", "project")},
		},
		"error: a node URL record with an unquoted path is rejected": {
			facts: nodeNone, expect: projectURL, errs: []string{"model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in /fixture/.claude/settings.local.json [effective]; remedy: Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-project."},
		},
		"success: a user file URL before a migration gives the user-scope node settings command": {
			facts: nodeNone, expect: userURL, errs: []string{docLstTCtlUserURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-user."}, accept: true,
		},
		"success: a file URL after a completed rollback gives the node settings command": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTRolledBack), expect: projectURL,
			errs: []string{docLstTCtlURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-project."}, accept: true,
		},
		"success: a file URL after a go commit advises leaving files unchanged and inspecting history": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTCommitted), expect: projectURL,
			errs: []string{docLstTCtlURL + docLstTKeepFilesAdvice}, accept: true,
		},
		"error: the node settings command after a go commit is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTCommitted), expect: projectURL,
			errs: []string{docLstTCtlURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-project."},
		},
		"success: a file URL with an unreadable history advises leaving files unchanged and inspecting history": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTUnreadable), expect: projectURL,
			errs: []string{docLstTCtlURL + docLstTKeepFilesAdvice}, accept: true,
		},
		"success: the process environment URL keeps its shell remedy on the node listener": {
			facts: nodeNone, expect: processURL, errs: []string{docCliTLegacyProcessRemedy}, accept: true,
		},
		"error: a runbook action on the process environment URL is rejected": {
			facts: nodeNone, expect: processURL, errs: []string{"model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in process env; remedy: Migration is unavailable; keep using the Node plugin."},
		},
		"error: the process environment URL does not stand in for a file URL finding": {
			facts: nodeNone, expect: projectURL, errs: []string{docCliTLegacyProcessRemedy},
		},
		"success: two file URL findings each get their own record": {
			facts: nodeNone, expect: twoURLs,
			errs: []string{
				docLstTCtlURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-project.",
				docLstTCtlUserURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-user.",
			},
			accept: true,
		},
		"error: the first file URL record printed twice does not stand in for the second": {
			facts: nodeNone, expect: twoURLs,
			errs: []string{
				docLstTCtlURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-project.",
				docLstTCtlURL + "Remove the hosts block first, then run node " + docLstTCtlScript + " env --write-project.",
			},
		},
		"success: the node unregistered wiring record is accepted": {
			facts: nodeNone, expect: advice(docLstTCell{}, "unregistered wiring", "leftover settings"), log: []string{docLstTCtlUnreg}, accept: true,
		},
		"error: today's unregistered record with its ensure is rejected even beside the valid one": {
			facts: nodeNone, expect: advice(docLstTCell{}, "unregistered wiring", "leftover settings"),
			log: []string{docLstTCtlUnreg, "model-gateway: wired-but-unregistered project in /fixture/.claude/settings.local.json; run ensure to repair."},
		},
		"error: today's leftover settings record with its ensure is rejected on the node listener": {
			facts: nodeNone, expect: advice(docLstTCell{}, "unregistered wiring", "leftover settings"),
			log: []string{docLstTCtlUnreg, "model-gateway: leftover gateway settings: aliases pinned to none, no gateway routing in /fixture/.claude/settings.json; run ensure to repair."},
		},
		"error: a bare unregistered stem beside the valid unregistered record is rejected": {
			facts: nodeNone, expect: advice(docLstTCell{}, "unregistered wiring", "leftover settings"),
			log: []string{docLstTCtlUnreg, "model-gateway: wired-but-unregistered project in"},
		},
		"success: the node unregistered and leftover settings records are accepted": {
			facts: leftoverNode, expect: advice(docLstTCell{}, "unregistered wiring", "leftover settings"),
			log: []string{docLstTCtlUnreg, docLstTCtlLeftover}, accept: true,
		},
		"error: a bare leftover stem beside the valid leftover record is rejected": {
			facts: leftoverNode, expect: advice(docLstTCell{}, "unregistered wiring", "leftover settings"),
			log: []string{docLstTCtlUnreg, docLstTCtlLeftover, "model-gateway: leftover gateway settings: aliases pinned to"},
		},
		"error: today's leftover settings record with its ensure beside the valid leftover record is rejected": {
			facts: leftoverNode, expect: advice(docLstTCell{}, "unregistered wiring", "leftover settings"),
			log: []string{docLstTCtlUnreg, docLstTCtlLeftover, "model-gateway: leftover gateway settings: aliases pinned to none, no gateway routing in /fixture/.claude/settings.json; run ensure to repair."},
		},
		"error: today's discovery cache instruction with its ensure is rejected on the node listener": {
			facts: nodeNone, expect: advice(docLstTCell{}, "discovery cache instruction"),
			log: []string{"discovery cache: Claude Code cannot refresh this cache under OAuth login; run ensure or restart after the gateway updates it."},
		},

		// Comparisons, allowances and the holder.
		"success: the allowance and the two waivers of a waived node listener are accepted": {
			facts: nodeNone, expect: comparisons(docLstTCell{waived: true}),
			log: []string{docLstTNodeNoJournal, docLstTVersionNA, docLstTPolicyNA}, accept: true,
		},
		"error: a version verdict on a waived node listener is rejected": {
			facts: nodeNone, expect: comparisons(docLstTCell{waived: true}),
			log: []string{docLstTNodeNoJournal, docLstTVersionNA, docLstTPolicyNA, `model-gateway: VERSION MISMATCH: CLI "1.2.3", serving shim "0.56.3"; remedy: Migration is unavailable; keep using the Node plugin.`},
		},
		"error: the old pre-migration policy note on a waived node listener is rejected": {
			facts: nodeNone, expect: comparisons(docLstTCell{waived: true}),
			log: []string{docLstTNodeNoJournal, docLstTVersionNA, docLstTPolicyNA, "live shim model ids: pre-migration shim differs from installed policy; missing: none; extra: claude-legacy/pre-migration-only[1m] (expected until migration replaces the shim)."},
		},
		"error: a policy pass does not stand in for the policy waiver": {
			facts: nodeNone, expect: comparisons(docLstTCell{waived: true}),
			log: []string{docLstTNodeNoJournal, docLstTVersionNA, docLstTPolicyPass},
		},
		"error: the rollback allowance with no journal is rejected": {
			facts: nodeNone, expect: comparisons(docLstTCell{waived: true}),
			log: []string{docLstTNodeRolledBack, docLstTVersionNA, docLstTPolicyNA},
		},
		"success: the node version and policy failures are accepted": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTForward), expect: comparisons(docLstTCell{versionFail: true, policyFail: true}),
			log:    []string{`model-gateway: VERSION MISMATCH: CLI "1.2.3", serving shim "0.56.3"; remedy: Migration is unavailable; keep using the Node plugin.`},
			errs:   []string{`model-gateway: FAIL: live shim model ids differ from policy; missing: "claude-gpt-6-astra[1m]"; extra: "claude-gpt-6-astra, claude-legacy/pre-migration-only[1m]"; remedy: Migration is unavailable; keep using the Node plugin.`},
			accept: true,
		},
		"error: a waiver on a node listener that keeps its comparisons is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTForward), expect: comparisons(docLstTCell{versionFail: true, policyFail: true}),
			log:  []string{`model-gateway: VERSION MISMATCH: CLI "1.2.3", serving shim "0.56.3"; remedy: Migration is unavailable; keep using the Node plugin.`, docLstTVersionNA},
			errs: []string{`model-gateway: FAIL: live shim model ids differ from policy; missing: "claude-gpt-6-astra[1m]"; extra: "claude-gpt-6-astra, claude-legacy/pre-migration-only[1m]"; remedy: Migration is unavailable; keep using the Node plugin.`},
		},
		"error: a node policy failure with missing and extra exchanged is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTForward), expect: comparisons(docLstTCell{versionFail: true, policyFail: true}),
			log:  []string{`model-gateway: VERSION MISMATCH: CLI "1.2.3", serving shim "0.56.3"; remedy: Migration is unavailable; keep using the Node plugin.`},
			errs: []string{`model-gateway: FAIL: live shim model ids differ from policy; missing: "claude-gpt-6-astra, claude-legacy/pre-migration-only[1m]"; extra: "claude-gpt-6-astra[1m]"; remedy: Migration is unavailable; keep using the Node plugin.`},
		},
		"error: today's version record with the stable ensure on the node listener is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTForward), expect: comparisons(docLstTCell{versionFail: true, policyFail: true}),
			log:  []string{`model-gateway: VERSION MISMATCH: CLI 1.2.3, serving shim 0.56.3. Run "/fixture/bin/model-gateway" ensure to replace the stale supervisor.`},
			errs: []string{`model-gateway: FAIL: live shim model ids differ from policy; missing: "claude-gpt-6-astra[1m]"; extra: "claude-gpt-6-astra, claude-legacy/pre-migration-only[1m]"; remedy: Migration is unavailable; keep using the Node plugin.`},
		},
		"success: the same-listener node identity is accepted": {
			facts: nodeNone, expect: holder, log: []string{docLstTCtlIdentity}, accept: true,
		},
		"error: a node identity on another port beside the valid one is rejected": {
			facts: nodeNone, expect: holder,
			log: []string{docLstTCtlIdentity, "public listener on :18799: legacy-node (PID 4242)"},
		},
		"error: an unidentified holder on another port on an inconclusive sample is rejected": {
			facts: docLstTControlFacts(docLstTInconclusive, docLstTNoJournal), expect: holder,
			log: []string{"public listener on :18799: unidentified (PID 4242)"},
		},
		"success: the node identity and one split attribution are accepted": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTNoJournal), expect: holder,
			log: []string{"public listener on :18764: legacy-node (PID 4242)", "listing on :18799 is not attributable to the legacy-node listener on :18764"}, accept: true,
		},
		"error: a split attribution with the two ports exchanged is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTNoJournal), expect: holder,
			log: []string{"public listener on :18764: legacy-node (PID 4242)", "listing on :18764 is not attributable to the legacy-node listener on :18799"},
		},
		"error: a split attribution to a go owner is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTNoJournal), expect: holder,
			log: []string{"public listener on :18764: legacy-node (PID 4242)", "listing on :18799 is not attributable to a Go owner"},
		},
		"error: a split attribution printed twice is rejected": {
			facts: docLstTControlFacts(docLstTNodeSplit, docLstTNoJournal), expect: holder,
			log: []string{"public listener on :18764: legacy-node (PID 4242)", "listing on :18799 is not attributable to the legacy-node listener on :18764", "listing on :18799 is not attributable to the legacy-node listener on :18764"},
		},
		"error: a split attribution on a same-listener node listener is rejected": {
			facts: nodeNone, expect: holder,
			log: []string{"public listener on :18764: legacy-node (PID 4242)", "listing on :18799 is not attributable to the legacy-node listener on :18764"},
		},
		"success: an unidentified holder's observed process is accepted": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTNoJournal), expect: holder,
			log: []string{"public listener on :18764: unidentified (PID 4242)"}, accept: true,
		},
		"error: a node identity on an unidentified holder is rejected": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTNoJournal), expect: holder,
			log: []string{"public listener on :18764: unidentified (PID 4242)", "public listener on :18764: legacy-node (PID 4242)"},
		},
		"error: a process claim on an inconclusive sample is rejected": {
			facts: docLstTControlFacts(docLstTInconclusive, docLstTNoJournal), expect: holder,
			log: []string{"public listener on :18764: unidentified (PID 4242)"},
		},

		// The shared history record and the Node companion.
		"success: the shared history record with its journal path and an opaque cause is accepted": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTInvalid), expect: history, errs: []string{docLstTCtlHistory}, accept: true,
		},
		"error: a shared history record naming the migration root for an invalid journal is rejected": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTInvalid), expect: history, errs: []string{docLstTCtlRootH},
		},
		"error: a shared history record with an empty cause is rejected": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTInvalid), expect: history,
			errs: []string{`model-gateway: ERROR: cannot read migration history in "/fixture/migration/20261128T060000.000000001Z": "". Inspect the history before retrying.`},
		},
		"error: a shared history record with an unquoted path is rejected": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTInvalid), expect: history,
			errs: []string{`model-gateway: ERROR: cannot read migration history in /fixture/migration/20261128T060000.000000001Z: "manifest truncated". Inspect the history before retrying.`},
		},
		"error: a shared history record without its inspect clause is rejected": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTInvalid), expect: history,
			errs: []string{`model-gateway: ERROR: cannot read migration history in "/fixture/migration/20261128T060000.000000001Z": "manifest truncated".`},
		},
		"error: a shared history record printed twice is rejected": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTInvalid), expect: history, errs: []string{docLstTCtlHistory, docLstTCtlHistory},
		},
		"error: a shared history record on a usable history is rejected": {
			facts: docLstTControlFacts(docLstTUnknown, docLstTCommitted), expect: history, errs: []string{docLstTCtlHistory},
		},
		"success: a node listener with an unreadable migration root gets the shared record and its companion": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTUnreadable), expect: history,
			errs:   []string{docLstTCtlRootH, docLstTCtlRootNode},
			accept: true,
		},
		"error: the node companion without the shared record is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTUnreadable), expect: history,
			errs: []string{docLstTCtlRootNode},
		},
		"error: a direct node stop command in the companion is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTUnreadable), expect: history,
			errs: []string{docLstTCtlRootH, "model-gateway: ERROR: legacy-node on :18764 while the migration history cannot be read; remedy: Run node " + docLstTCtlScript + " stop. Inspect the history."},
		},
		"error: the node companion on a corrupt manifest is rejected": {
			facts: docLstTControlFacts(docLstTNodeSame, docLstTInvalid), expect: history,
			errs: []string{docLstTCtlHistory, docLstTCtlRootNode},
		},
		"success: the pin inventory failure with its registry path and an opaque cause is accepted": {
			facts: ownedReady, expect: pinInventory,
			errs: []string{`model-gateway: ERROR: cannot read registered project pin inventory in "/fixture/wired-projects.json": "is a directory".`}, accept: true,
		},
		"error: a pin disagreement does not stand in for the pin inventory failure": {
			facts: ownedReady, expect: pinInventory,
			errs: []string{"model-gateway: ERROR: registered project pin disagrees in /fixture/wired-projects.json: ANTHROPIC_DEFAULT_OPUS_MODEL=claude-opus-4-6[1m] (expected claude-opus-5-5[1m])."},
		},

		// Residue findings.
		"success: the canonical hook finding with the configured command is accepted": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{`legacy hook string in "/fixture/.claude/settings.json": "node \"/fixture/model-gateway.js\" readiness-gate"`, docLstTCtlNotice}, accept: true,
		},
		"error: a hook finding whose command ends in a suffix is rejected": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{`legacy hook string in "/fixture/.claude/settings.json": "node \"/fixture/model-gateway.js\" readiness-gate-disabled"`, docLstTCtlNotice},
		},
		"error: a hook finding whose command carries an extra argument is rejected": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{`legacy hook string in "/fixture/.claude/settings.json": "node \"/fixture/model-gateway.js\" readiness-gate extra"`, docLstTCtlNotice},
		},
		"error: a hook finding whose command carries an appended shell clause is rejected": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{`legacy hook string in "/fixture/.claude/settings.json": "node \"/fixture/model-gateway.js\" readiness-gate; echo extra"`, docLstTCtlNotice},
		},
		"error: a backquoted hook command followed by a suffix is rejected": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{"legacy hook string in \"/fixture/.claude/settings.json\": `" + docLstTCtlHook + "`-disabled", docLstTCtlNotice},
		},
		"error: an unquoted hook finding is rejected": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{"legacy hook string in /fixture/.claude/settings.json: " + docLstTCtlHook, docLstTCtlNotice},
		},
		"error: a positive hook finding without the scan-limit notice is rejected": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{`legacy hook string in "/fixture/.claude/settings.json": "node \"/fixture/model-gateway.js\" readiness-gate"`},
		},
		"error: a hook finding about the file's backup is rejected": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{`legacy hook string in "/fixture/.claude/settings.json.bak": "node \"/fixture/model-gateway.js\" readiness-gate"`, docLstTCtlNotice},
		},
		"success: a finding about another file whose command mentions the target binds only that file": {
			facts: ownedReady, expect: hooks(docLstTCtlOther, "cat "+docLstTCtlSettings),
			log: []string{`legacy hook string in "/fixture/other/.claude/settings.json": "cat /fixture/.claude/settings.json"`, docLstTCtlNotice}, accept: true,
		},
		"error: a finding about another file whose command mentions the target does not discharge the target's finding": {
			facts: ownedReady, expect: hooks(docLstTCtlSettings, docLstTCtlHook),
			log: []string{`legacy hook string in "/fixture/other/.claude/settings.json": "cat /fixture/.claude/settings.json"`, docLstTCtlNotice},
		},
		"error: a canonical finding about a clean file with its own command is rejected": {
			facts: ownedReady, expect: hooks("", ""),
			log: []string{`legacy hook string in "/fixture/.claude/settings.json": "echo session-start"`},
		},
		"error: the legacy readiness hook alias about a clean file is rejected": {
			facts: ownedReady, expect: hooks("", ""),
			log: []string{"legacy readiness hook in /fixture/.claude/settings.json: echo session-start"},
		},
		"error: a clean-file finding followed by a denial is rejected": {
			facts: ownedReady, expect: hooks("", ""),
			log: []string{`legacy hook string in "/fixture/.claude/settings.json": "echo session-start"; no legacy hook string elsewhere`},
		},
		"error: an unquoted clean-file finding is rejected": {
			facts: ownedReady, expect: hooks("", ""),
			log: []string{"legacy hook string in /fixture/.claude/settings.json: echo session-start"},
		},
		"success: lines that are not hook findings are not judged": {
			facts: ownedReady, expect: hooks("", ""),
			log: []string{
				"non-legacy hook in /fixture/.claude/settings.json",
				"no legacy hook in /fixture/.claude/settings.json, but a legacy readiness hook in /fixture/other/.claude/settings.json: echo session-start",
				"not a legacy hook: /fixture/.claude/settings.json",
				"hooks in /fixture/.claude/settings.json: no legacy hook",
				"readiness hook form: legacy shell",
				"readiness gate installed: yes; settings: /fixture/.claude/settings.json",
				docLstTCtlNotice,
			},
			accept: true,
		},
		"success: one record per nontrampoline launcher is accepted": {
			facts: ownedReady, expect: launchers("/fixture/model-gateway.js", "/fixture/update.js"),
			log: []string{`legacy launcher "/fixture/model-gateway.js" is not the trampoline`, `legacy launcher "/fixture/update.js" is not the trampoline`}, accept: true,
		},
		"error: a launcher record for a canonical launcher is rejected": {
			facts: ownedReady, expect: launchers("/fixture/model-gateway.js"),
			log: []string{`legacy launcher "/fixture/model-gateway.js" is not the trampoline`, `legacy launcher "/fixture/update.js" is not the trampoline`},
		},
		"error: one launcher record printed twice for two launchers is rejected": {
			facts: ownedReady, expect: launchers("/fixture/model-gateway.js", "/fixture/update.js"),
			log: []string{`legacy launcher "/fixture/model-gateway.js" is not the trampoline`, `legacy launcher "/fixture/model-gateway.js" is not the trampoline`},
		},
		"error: an unquoted launcher record is rejected": {
			facts: ownedReady, expect: launchers("/fixture/model-gateway.js"),
			log: []string{"legacy launcher /fixture/model-gateway.js is not the trampoline"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			res := docLstTResult{log: docLstTJoinLines(tt.log), errs: docLstTJoinLines(tt.errs)}
			problems := docLstTJudge(res, tt.expect(t, tt.facts))
			if got := len(problems) == 0; got != tt.accept {
				t.Errorf("oracle accepted the control: %t, want %t; problems: %q\nlog:\n%s\nstderr:\n%s", got, tt.accept, problems, res.log, res.errs)
			}
		})
	}
}

// docLstTJoinLines returns lines as a stream, each with its line end.
func docLstTJoinLines(lines []string) string {
	var b strings.Builder
	for _, l := range lines {
		b.WriteString(l + "\n")
	}
	return b.String()
}

// docLstTPinInventoryFamily is the pin inventory failure: exactly once, with the registry path and a nonempty opaque
// cause as quoted fields.
func docLstTPinInventoryFamily(registry string) docLstTFamily {
	return docLstTFamily{name: "pin inventory", head: docLstTHeadPinInventory, stream: docLstTErr, check: docLstTCauseRecord(docLstTHeadPinInventory, registry, ": ", "."), want: 1}
}

// TestDoctorRowStartClassification checks the label a missed start milestone gives its row, from the primary result
// and the runner's witness. Only a clean end before the report, from a holder the runner started and that ended on its
// own, is INCONCLUSIVE FIXTURE; every other case, whatever the holder did afterwards, is a fixture error.
func TestDoctorRowStartClassification(t *testing.T) {
	cleanReady := fmt.Errorf("%w: receive: %w", gatewaytest.ErrNativeProtocol, io.EOF)
	tests := map[string]struct {
		earlyExit bool
		started   bool
		runner    error
		want      string
	}{
		"success: a clean end of the ready pipe from a started helper that exited on its own is inconclusive": {
			earlyExit: docLstTCleanPIDEnd(io.EOF), started: true, want: docLstTInvalidFixture,
		},
		"success: a clean end before the READY header from a started stand-in that exited on its own is inconclusive": {
			earlyExit: docLstTCleanReadyEnd(cleanReady), started: true, want: docLstTInvalidFixture,
		},
		"error: a clean end from a launch the runner never started is a fixture error": {
			earlyExit: true, started: false, runner: errors.New("refused to execute the staged image"), want: docLstTFixtureError,
		},
		"error: a clean end from a holder the runner cancelled is a fixture error": {
			earlyExit: true, started: true, runner: errors.Join(context.Canceled, errors.New("signal: killed")), want: docLstTFixtureError,
		},
		"error: a clean end from a holder whose runner reached its deadline is a fixture error": {
			earlyExit: true, started: true, runner: errors.Join(context.DeadlineExceeded, errors.New("signal: killed")), want: docLstTFixtureError,
		},
		"error: a clean end beside a joined cleanup error is a fixture error": {
			earlyExit: true, started: true, runner: errors.Join(errors.New("exit status 1"), errors.New("close the sandbox root: bad file descriptor")), want: docLstTFixtureError,
		},
		"error: a normal exit status joined with an observation error is not a natural end": {
			// A zero Unix wait status models a normal exit for the classifier.
			earlyExit: true, started: true, runner: errors.Join(&exec.ExitError{ProcessState: new(os.ProcessState)}, errors.New("observe child exit")), want: docLstTFixtureError,
		},
		"error: an exit error without a process state is not a natural end": {
			earlyExit: true, started: true, runner: &exec.ExitError{}, want: docLstTFixtureError,
		},
		"error: a partial ready line is a fixture error": {
			earlyExit: docLstTCleanPIDEnd(fmt.Errorf("partial ready line %q: %w", "12", io.ErrUnexpectedEOF)), started: true, want: docLstTFixtureError,
		},
		"error: a malformed ready line is a fixture error even when the helper then exits": {
			earlyExit: docLstTCleanPIDEnd(&strconv.NumError{Func: "Atoi", Num: "12x", Err: strconv.ErrSyntax}), started: true, want: docLstTFixtureError,
		},
		"error: a ready read that reached its deadline is a fixture error": {
			earlyExit: docLstTCleanPIDEnd(os.ErrDeadlineExceeded), started: true, want: docLstTFixtureError,
		},
		"error: a partial READY header is a fixture error": {
			earlyExit: docLstTCleanReadyEnd(fmt.Errorf("%w: receive: %w", gatewaytest.ErrNativeProtocol, io.ErrUnexpectedEOF)), started: true, want: docLstTFixtureError,
		},
		"error: a clean READY end joined with a close error is a fixture error": {
			earlyExit: docLstTCleanReadyEnd(errors.Join(cleanReady, errors.New("close: bad file descriptor"))), started: true, want: docLstTFixtureError,
		},
		"error: a malformed READY frame is a fixture error even when the stand-in then exits": {
			earlyExit: docLstTCleanReadyEnd(fmt.Errorf("%w: malformed frame header", gatewaytest.ErrNativeProtocol)), started: true, want: docLstTFixtureError,
		},
		"error: a READY read that reached its deadline is a fixture error": {
			earlyExit: docLstTCleanReadyEnd(fmt.Errorf("%w: receive: %w", gatewaytest.ErrNativeProtocol, os.ErrDeadlineExceeded)), started: true, want: docLstTFixtureError,
		},
		"error: a READY read on a closed peer is a fixture error": {
			earlyExit: docLstTCleanReadyEnd(fmt.Errorf("%w: peer closed", gatewaytest.ErrNativeProtocol)), started: true, want: docLstTFixtureError,
		},
		"error: a failed accept of a stand-in that exited on its own stays a fixture error": {
			earlyExit: false, started: true, want: docLstTFixtureError,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if diff := gocmp.Diff(tt.want, docLstTStartLabel(tt.earlyExit, tt.started, tt.runner)); diff != "" {
				t.Errorf("label mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestDoctorRowReadyLine checks how the helper's ready line is read from a real pipe: a complete line wins over an end
// of file read with it, an end before any byte is the clean end itself, an end after part of a line is an unexpected
// end, and a line that is not a process number is malformed.
func TestDoctorRowReadyLine(t *testing.T) {
	tests := map[string]struct {
		written   string
		wantPID   int
		wantClean bool
		wantErr   error
	}{
		"success: a complete ready line followed by the end of the pipe gives the process number": {
			written: "4242\n", wantPID: 4242,
		},
		"error: the end of the pipe before any byte is a clean end": {
			wantClean: true, wantErr: io.EOF,
		},
		"error: the end of the pipe after part of a line is an unexpected end": {
			written: "42", wantErr: io.ErrUnexpectedEOF,
		},
		"error: a ready line that is not a process number is malformed": {
			written: "42x\n", wantErr: strconv.ErrSyntax,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatalf("fixture error: create a pipe: %v", err)
			}
			// Both ends have an owner before any step that can fail; the explicit close below makes the cleanup's
			// second close of the write end a no-op whose error is ignored.
			t.Cleanup(func() { _ = r.Close() })
			t.Cleanup(func() { _ = w.Close() })
			if _, err := io.WriteString(w, tt.written); err != nil {
				t.Fatalf("fixture error: write the pipe: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("fixture error: close the pipe's write end: %v", err)
			}
			pid, err := docLstTReadReady(r, time.Now().Add(docLstTHandshake))
			if diff := gocmp.Diff(tt.wantPID, pid); diff != "" {
				t.Errorf("process number mismatch (-want +got):\n%s", diff)
			}
			if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil && err != nil) {
				t.Errorf("error %v, want %v", err, tt.wantErr)
			}
			if got := docLstTCleanPIDEnd(err); got != tt.wantClean {
				t.Errorf("clean end: %t, want %t (error %v)", got, tt.wantClean, err)
			}
		})
	}
}
