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
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// drgTStartWithExecutable starts serveshim.Run in this process with the executable returned by prepare, so tests can
// cover development-checkout executables and alternative install roots beside worker-launcher.
func drgTStartWithExecutable(t *testing.T, j *xrsTJournal, prepare func(home, state string) string) (*ownedShim, string) {
	t.Helper()
	home, state, token := stopTNewState(t)
	j.open(t, state)
	executable := prepare(home, state)

	ln, controlPath := stopTControlSocket(t)
	children := stopTAcceptChildren(t, ln, stopTCounting)

	gate := make(chan struct{})
	hooks := serveshim.Hooks{ReportExpiring: func() { <-gate }}
	t.Cleanup(func() { close(gate) })

	s := &ownedShim{state: state, token: token, ready: make(chan int, 1), done: make(chan struct{}), stderr: new(ownedBuffer), children: children.counting}
	fixture := gatewaytest.NewEnv(home, nil, map[string]string{ownedControlKey: controlPath}, map[string]string{"MODEL_GATEWAY_STATE_DIR": state})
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
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: executable,
			Version: fixtureVersion, Stdout: pw, Stderr: s.stderr,
		})
		s.doneAt = time.Now()
		_ = pw.Close()
	}()
	t.Cleanup(func() {
		cancel()
		if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
			return
		}
		watched.Wait()
		if watchErr != nil {
			t.Errorf("read the supervisor's stdout: %v", watchErr)
		}
	})
	return s, home
}

// drgTReadShimState reads shim.pid.json and shim.pid from state and requires both to agree on the active worker PID.
func drgTReadShimState(t *testing.T, state string) procinfo.Record {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(state, "shim.pid.json"))
	if err != nil {
		t.Fatalf("read shim.pid.json: %v", err)
	}
	var rec procinfo.Record
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("decode shim.pid.json %q: %v", raw, err)
	}
	mirror, err := os.ReadFile(filepath.Join(state, "shim.pid"))
	if err != nil {
		t.Fatalf("read shim.pid: %v", err)
	}
	if got := strings.TrimSpace(string(mirror)); got != strconv.Itoa(rec.PID) {
		t.Fatalf("shim.pid = %q, shim.pid.json pid = %d; want equal", got, rec.PID)
	}
	return rec
}

// drgTPostFull sends one POST request to the supervisor public port and returns its status, headers, and body.
func drgTPostFull(ctx context.Context, public, token, path, body string) (int, http.Header, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+public+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Model-Gateway-Control-Token", token)
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return 0, nil, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	return resp.StatusCode, resp.Header, string(data), err
}

// TestRestartRejectsOlderAndForeignInstallWithoutRestarting checks that POST /restart returns HTTP 400 without
// restarting the worker or changing shim.pid / version when asked for an older installed script, a downgrade after
// upgrading to a newer stable binary, or a switch from a development checkout to a different install root.
func TestRestartRejectsOlderAndForeignInstallWithoutRestarting(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: older stable script returns 400 without restarting worker": {run: func(t *testing.T) {
			j := new(xrsTJournal)
			s, child := xrsTStart(t, j, serveshim.Hooks{}, func(state string) {
				home := xrsTHome(state)
				xrsTWriteWorker(t, xrsTStable(home), xrsTOlder, "")
			})
			before := drgTReadShimState(t, s.state)
			if before.PID != child.pid || before.Version != fixtureVersion {
				t.Fatalf("initial shim record = %+v; want pid=%d version=%q", before, child.pid, fixtureVersion)
			}

			r := xrsTAuthenticated(s.public, s.token, `{"script":`+xrsTString(t, xrsTStable(xrsTHome(s.state)))+`}`)
			status, _, body := xrsTExchange(t, s.public, r.method, r.raw(), len(xrsTRefusedBody))
			if status != http.StatusBadRequest {
				t.Fatalf("POST /restart older stable status = %d body=%q; want 400", status, body)
			}
			if diff := gocmp.Diff(xrsTRefusedBody, string(body)); diff != "" {
				t.Errorf("POST /restart refusal body (-want +got):\n%s", diff)
			}

			after := drgTReadShimState(t, s.state)
			if after.PID != child.pid || after.Version != fixtureVersion {
				t.Errorf("shim record changed after refused restart: before=%+v after=%+v", before, after)
			}
			if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: child.pid}, s.probe(t, rand.Text())); diff != "" {
				t.Errorf("worker changed after refused restart (-want +got):\n%s", diff)
			}
			if n := j.count(t, "restart-worker-requested"); n != 0 {
				t.Errorf("restart-worker-requested count = %d; want 0", n)
			}
			if n := j.count(t, "worker-started"); n != 1 {
				t.Errorf("worker-started count = %d; want 1", n)
			}
			_ = xrsTJoin(t, s)
		}},
		"error: downgrade to older configured launcher after stable upgrade returns 400 without restarting": {run: func(t *testing.T) {
			j := new(xrsTJournal)
			s, first := xrsTStart(t, j, serveshim.Hooks{}, func(state string) {
				home := xrsTHome(state)
				xrsTWriteWorker(t, xrsTStable(home), xrsTNewer, "")
			})
			stablePath := xrsTStable(xrsTHome(s.state))
			launcherPath := xrsTLauncher(xrsTHome(s.state))

			// Upgrade to the newer stable binary first so the configured launcher becomes strictly older.
			xrsTRestart(t, s, `{"script":`+xrsTString(t, stablePath)+`}`)
			xroTAwaitDrained(t, first)
			first.command(t, "exit", "closed")
			first.exited(t)
			upgraded := stopTNextChild(t, s)
			if upgraded == nil {
				t.FailNow()
			}
			upgraded.command(t, "serve", "serving")
			upgraded.command(t, "report", "reported")
			if !j.awaitStarted(t, upgraded.pid, s.done) {
				t.FailNow()
			}
			if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: upgraded.pid}, s.probe(t, rand.Text())); diff != "" {
				t.Fatalf("upgraded worker not serving before downgrade (-want +got):\n%s", diff)
			}
			before := drgTReadShimState(t, s.state)
			if before.PID != upgraded.pid || before.Version != xrsTNewer {
				t.Fatalf("upgraded shim record = %+v; want pid=%d version=%q", before, upgraded.pid, xrsTNewer)
			}

			// Attempt to downgrade back to the configured launcher (1.2.3 < 1.3.0).
			r := xrsTAuthenticated(s.public, s.token, `{"script":`+xrsTString(t, launcherPath)+`}`)
			status, _, body := xrsTExchange(t, s.public, r.method, r.raw(), len(xrsTRefusedBody))
			if status != http.StatusBadRequest {
				t.Fatalf("POST /restart downgrade status = %d body=%q; want 400", status, body)
			}
			if diff := gocmp.Diff(xrsTRefusedBody, string(body)); diff != "" {
				t.Errorf("POST /restart downgrade refusal body (-want +got):\n%s", diff)
			}

			after := drgTReadShimState(t, s.state)
			if after.PID != upgraded.pid || after.Version != xrsTNewer {
				t.Errorf("shim record changed after refused downgrade: before=%+v after=%+v", before, after)
			}
			if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: upgraded.pid}, s.probe(t, rand.Text())); diff != "" {
				t.Errorf("worker changed after refused downgrade (-want +got):\n%s", diff)
			}
			if n := j.count(t, "worker-started"); n != 2 {
				t.Errorf("worker-started count = %d; want 2", n)
			}
			_ = xrsTJoin(t, s)
		}},
		"error: development checkout refuses switch to different install script without restarting": {run: func(t *testing.T) {
			j := new(xrsTJournal)
			var installedScript, linkedCandidate string
			s, _ := drgTStartWithExecutable(t, j, func(home, _ string) string {
				devExe := filepath.Join(home, "dev-checkout", "bin", "model-gateway")
				installedScript = filepath.Join(home, "other-install", "plugins", "cache", "market", "model-gateway", xrsTNewer, "bin", "model-gateway")
				linkedCandidate = filepath.Join(home, ".claude", "plugins", "cache", "market", "model-gateway", xrsTNewer, "bin", "model-gateway")
				xrsTWriteWorker(t, devExe, fixtureVersion, "")
				xrsTWriteWorker(t, installedScript, xrsTNewer, "")
				if err := os.MkdirAll(filepath.Dir(filepath.Dir(linkedCandidate)), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Dir(filepath.Dir(installedScript)), filepath.Dir(linkedCandidate)); err != nil {
					t.Fatal(err)
				}
				return devExe
			})

			child := stopTServing(t, s)
			if !j.awaitStarted(t, child.pid, s.done) {
				t.FailNow()
			}
			before := drgTReadShimState(t, s.state)

			for _, candidate := range []string{installedScript, linkedCandidate} {
				req := xrsTAuthenticated(s.public, s.token, `{"script":`+xrsTString(t, candidate)+`}`)
				status, _, body := xrsTExchange(t, s.public, req.method, req.raw(), len(xrsTRefusedBody))
				if status != http.StatusBadRequest {
					t.Errorf("POST /restart(%q) status = %d body=%q; want 400", candidate, status, body)
				}
				if diff := gocmp.Diff(xrsTRefusedBody, string(body)); diff != "" {
					t.Errorf("POST /restart(%q) refusal body (-want +got):\n%s", candidate, diff)
				}
			}

			after := drgTReadShimState(t, s.state)
			if after.PID != child.pid || after.Version != before.Version {
				t.Errorf("shim record changed after refused dev-checkout switch: before=%+v after=%+v", before, after)
			}
			if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: child.pid}, s.probe(t, rand.Text())); diff != "" {
				t.Errorf("worker changed after refused dev-checkout switch (-want +got):\n%s", diff)
			}
			if n := j.count(t, "restart-worker-requested"); n != 0 {
				t.Errorf("restart-worker-requested count = %d; want 0", n)
			}
			_ = xrsTJoin(t, s)
		}},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// TestLostRequestRetryRefusalAndUndeliveredRecovery checks that a worker that takes a request body and drops the
// connection yields 503 with X-Should-Retry: false, the "after this request reached the model" message, and a
// worker-request-lost journal event naming that worker, whereas after an authenticated public drain retires that
// worker's admission before any replacement is ready, a new request yields retryable 503 without X-Should-Retry and
// the "could not deliver this request to the shim worker" message.
func TestLostRequestRetryRefusalAndUndeliveredRecovery(t *testing.T) {
	if control := os.Getenv(lwtTControlKey); control != "" {
		time.AfterFunc(lwtTChildBound, func() { os.Exit(2) })
		if err := lwtTLaneChild(t.Context(), control); err != nil {
			t.Fatal(err)
		}
		return
	}
	s, journal := lwtTStart(t, serveshim.Hooks{})
	child := lwtTServing(t, s)

	// Worker accepts and reads the request body, then drops the connection unanswered.
	status, hdr, body, err := drgTPostFull(t.Context(), s.public, s.token, "/v1/messages", `{"probe":"taken-body"}`)
	if err != nil {
		t.Fatalf("POST /v1/messages taken request: %v; stderr: %s", err, s.stderr)
	}
	if status != http.StatusServiceUnavailable {
		t.Errorf("taken request status = %d; want 503 (body=%q)", status, body)
	}
	if diff := gocmp.Diff([]string{"false"}, hdr.Values("X-Should-Retry")); diff != "" {
		t.Errorf("taken request X-Should-Retry (-want +got):\n%s", diff)
	}
	if !strings.Contains(body, "after this request reached the model") {
		t.Errorf("taken request body = %q; want substring %q", body, "after this request reached the model")
	}
	data, snapErr := journal.snapshot()
	if j, ok := lwtTParse(t, "after taken request lost,", data, snapErr); ok {
		lwtTCheckOneLost(t, "after taken request lost,", j, child.pid, "")
	}
	if diff := gocmp.Diff("requests 1 1 0", child.command(t, "requests", "requests ")); diff != "" {
		t.Errorf("worker request counts after taken loss (-want +got):\n%s", diff)
	}

	// An authenticated public drain retires the active worker's reservation while its drain recovery bound keeps any
	// replacement unspawned across the attempt window, leaving a new request undeliverable and retryable.
	drainStatus, _, drainBody, drainErr := drgTPostFull(t.Context(), s.public, s.token, "/drain", `{"timeout":30000}`)
	if drainErr != nil {
		t.Fatalf("POST /drain retire worker: %v; stderr: %s", drainErr, s.stderr)
	}
	if drainStatus != http.StatusAccepted {
		t.Fatalf("POST /drain status = %d; want 202 (body=%q)", drainStatus, drainBody)
	}

	status2, hdr2, body2, err2 := drgTPostFull(t.Context(), s.public, s.token, "/v1/messages", `{"probe":"undelivered-body"}`)
	if err2 != nil {
		t.Fatalf("POST /v1/messages undelivered request: %v; stderr: %s", err2, s.stderr)
	}
	if status2 != http.StatusServiceUnavailable {
		t.Errorf("undelivered request status = %d; want 503 (body=%q)", status2, body2)
	}
	if gotRetry := hdr2.Values("X-Should-Retry"); len(gotRetry) != 0 {
		t.Errorf("undelivered request X-Should-Retry = %q; want absent", gotRetry)
	}
	if !strings.Contains(body2, "could not deliver this request to the shim worker") {
		t.Errorf("undelivered request body = %q; want substring %q", body2, "could not deliver this request to the shim worker")
	}
	if diff := gocmp.Diff("requests 1 1 1", child.command(t, "requests", "requests ")); diff != "" {
		t.Errorf("worker counts changed after public drain retirement (-want +got):\n%s", diff)
	}

	s.cancel()
	_, _ = stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after cancellation")
}

const (
	// drgTLogCeiling bounds each wait for one of the recovery monitor's own stderr lines. The recovery interval is 1 s,
	// so the tick after the one whose check missed a fresh proxy's bind comes well within it.
	drgTLogCeiling = 8 * time.Second
	// drgTScriptedInterval is the scripted supervisor's tick interval; its rows synchronise on barriers, not on it.
	drgTScriptedInterval = 10 * time.Millisecond
	// drgTScriptedStopBound bounds the scripted supervisor's stop of its monitor.
	drgTScriptedStopBound = 5 * time.Second
	// drgTScriptedPort is the scripted monitor's configured proxy port. Every collaborator is scripted, so nothing dials
	// or binds it.
	drgTScriptedPort uint16 = 9
	// drgTScriptedFirstPID is the process number of the scripted monitor's first proxy; each later start takes the next
	// one. No process carries it.
	drgTScriptedFirstPID = 4001
	// drgTUnboundedReads is how many reads of the scripted stderr the bound row allows a wait before it stops the
	// scripted supervisor itself, so that a wait without a bound ends instead of hanging.
	drgTUnboundedReads = 3
)

var (
	// drgTOutageRe and drgTRecoveredRe match the recovery monitor's outage line for the first attempt since the proxy
	// last answered and its healthy line, as the supervisor writes them on stderr: an ISO time, a space, the message and
	// the newline that ends the line, so that a line still being written at the end of a read does not count.
	drgTOutageRe    = regexp.MustCompile(`(?m)^\d{4}-\d{2}-\d{2}T\S+ model-gateway: proxy /v1/models unavailable; restart attempt 1\n`)
	drgTRecoveredRe = regexp.MustCompile(`(?m)^\d{4}-\d{2}-\d{2}T\S+ model-gateway: proxy recovered and /v1/models is ready\n`)

	// errDrgTBound ends a wait for stderr lines whose ceiling passed while the supervisor ran; errDrgTEnded ends one
	// whose supervisor ended first.
	errDrgTBound = errors.New("not within the wait's bound")
	errDrgTEnded = errors.New("the supervisor ended first")
)

// drgTInOrder reports whether s holds a match of each of want, each one after the end of the previous one's.
func drgTInOrder(s string, want []*regexp.Regexp) bool {
	for _, re := range want {
		loc := re.FindStringIndex(s)
		if loc == nil {
			return false
		}
		s = s[loc[1]:]
	}
	return true
}

// drgTAwaitLog waits until the part of the supervisor's stderr after byte offset holds a match of each of want, in
// that order, and returns that part. logs returns the stderr written so far. It is read at once and then every 50 ms
// and sooner when ended is closed. Only a read that the supervisor outlived can satisfy the wait: a read after which
// ended is closed ends it with errDrgTEnded, whatever it holds, and that read is returned for diagnostics only. A read
// after the ceiling passed that does not satisfy it ends it with errDrgTBound. Either way the part read last is
// returned.
func drgTAwaitLog(ended <-chan struct{}, logs func() string, offset int, ceiling time.Duration, want ...*regexp.Regexp) (string, error) {
	deadline := time.Now().Add(ceiling)
	for {
		suffix := logs()[offset:]
		if stopTClosed(ended) {
			return suffix, fmt.Errorf("%w; stderr after byte %d, read once it ended:\n%s", errDrgTEnded, offset, suffix)
		}
		if drgTInOrder(suffix, want) {
			return suffix, nil
		}
		if time.Now().After(deadline) {
			return suffix, fmt.Errorf("%w of %v; stderr after byte %d:\n%s", errDrgTBound, ceiling, offset, suffix)
		}
		select {
		case <-ended:
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// drgTConfirmRecovery waits, within ceiling and while the supervisor runs, until its stderr after byte offset holds
// the monitor's outage line of a first restart attempt and after it the monitor's healthy line, and only then stops the
// supervisor with teardown, whatever the wait found. When the check right after the replacement's start finds it not
// yet bound, the healthy line comes from a later recovery tick, which runs only while the supervisor runs; so the wait
// comes before the stop. It returns the part of stderr after offset that the wait read last, and the wait's error.
func drgTConfirmRecovery(ended <-chan struct{}, logs func() string, teardown func(), offset int, ceiling time.Duration) (string, error) {
	suffix, err := drgTAwaitLog(ended, logs, offset, ceiling, drgTOutageRe, drgTRecoveredRe)
	teardown()
	return suffix, err
}

// drgTLine returns msg as the supervisor writes a recovery monitor line on stderr: the UTC time at, a space, msg and a
// newline.
func drgTLine(at time.Time, msg string) string {
	return at.UTC().Format("2006-01-02T15:04:05.000Z") + " " + msg + "\n"
}

// drgTMessages returns the lines of stderr without the time that leads each one.
func drgTMessages(stderr string) []string {
	var out []string
	for line := range strings.Lines(stderr) {
		_, msg, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		out = append(out, msg)
	}
	return out
}

// TestPostStartupProxyDeathAutonomousRecovery verifies that an unexpected post-startup proxy exit is recovered
// autonomously by the supervisor with zero new client sessions or /healthz probes, and checks the recovery monitor's
// own stderr lines. The monitor reports the first stand-in healthy once it answers, which restarts its attempt count;
// in what the supervisor writes after that report, and while it still runs, the row requires the outage line of a
// first restart attempt and after it the healthy line about the replacement. That healthy line comes from a later
// recovery tick than the start when the check right after the start found the replacement not yet bound, so the row
// stops the supervisor only once it has read the line.
func TestPostStartupProxyDeathAutonomousRecovery(t *testing.T) {
	r := hprTNewRestartRow()
	defer r.teardown(t)
	r.setup(t)
	s := r.start(t, nil)

	first := r.awaitStandIn(t, s)
	startIndex, _ := r.awaitRecord(t, s, -1, "proxy-started", first.PID)
	status, _, err := hprTGetPublic(t.Context(), r.proxyPort, "/v1/models")
	if err != nil || status != http.StatusOK {
		t.Fatalf("initial stand-in /v1/models = %d (%v); want 200", status, err)
	}
	if _, err := drgTAwaitLog(s.finished, s.stderr.String, 0, drgTLogCeiling, drgTRecoveredRe); err != nil {
		t.Fatalf("the monitor's report that the first stand-in answers: %v", err)
	}
	// offset is a capture boundary, not the instant of the exit request: only stderr captured after this read counts
	// for the replacement. Bytes the supervisor wrote before the request but that arrive after this read count too;
	// the healthy line about the first stand-in, which they cannot repeat without an outage first, is already read.
	offset := len(s.stderr.String())

	// Send zero client requests or /healthz checks to s.port; only terminate the proxy stand-in.
	next, _, _ := r.replace(t, s, first, startIndex, -1, 0, []string{first.Nonce})
	if next.PID == first.PID {
		t.Fatalf("replacement PID = %d; want new process distinct from %d", next.PID, first.PID)
	}
	status2, _, err2 := hprTGetPublic(t.Context(), r.proxyPort, "/v1/models")
	if err2 != nil || status2 != http.StatusOK {
		t.Fatalf("recovered stand-in /v1/models = %d (%v); want 200", status2, err2)
	}

	var seenAttempt, seenRecovered bool
	for _, rec := range r.records(t, false) {
		switch rec.Event {
		case "proxy-recovery-started":
			seenAttempt = true
		case "proxy-recovery-finished":
			seenRecovered = true
		}
	}
	if !seenAttempt || !seenRecovered {
		t.Errorf("journal missing autonomous recovery events: started=%v finished=%v", seenAttempt, seenRecovered)
	}

	if _, err := drgTConfirmRecovery(s.finished, s.stderr.String, func() { r.teardown(t) }, offset, drgTLogCeiling); err != nil {
		t.Errorf("the monitor's reports of the first stand-in's exit and of its replacement's recovery: %v", err)
	}
	if s.result != nil {
		t.Errorf("orderly stop failed: %v; stderr=%s", s.result, &s.stderr)
	}
}

// drgTScripted is a supervisor stand-in inside the test process for the rows that decide the recovery wait itself:
// the real proxy recovery monitor, run by a tick loop like the supervisor's (a recovery at once, then one per
// interval), with scripted collaborators and no process, listener or port. Its stderr holds the monitor's lines as the
// supervisor writes them. Every start gives a proxy whose check right after the start finds it not yet bound; the
// first proxy answers every later check, and the replacement's first later check waits at a barrier until the row
// releases it or the monitor stops.
type drgTScripted struct {
	stderr hprTCapped
	// ended is closed once the monitor stopped and the tick loop returned; stop does both, once.
	ended chan struct{}
	stop  func()
	// held is closed when the replacement's first check after its start reached the barrier; closing release opens it.
	held, release         chan struct{}
	heldOnce, releaseOnce sync.Once

	mu      sync.Mutex
	proxies []*drgTProxy
}

// drgTProxy is one scripted proxy: its process number, its exit and how many checks it received.
type drgTProxy struct {
	pid    int
	done   chan struct{}
	probes int
}

// drgTStartScripted starts the scripted supervisor; its cleanup stops it and joins its tick loop.
func drgTStartScripted(t *testing.T) *drgTScripted {
	t.Helper()
	w := &drgTScripted{ended: make(chan struct{}), held: make(chan struct{}), release: make(chan struct{})}
	m, err := proxyrecovery.New(proxyrecovery.Options{
		Managed: true, Port: drgTScriptedPort, Now: time.Now, Probe: w.probe,
		Listening:    func(context.Context) (bool, error) { return false, nil },
		BinaryExists: func() bool { return true },
		Resolve: func(context.Context) (ownership.Owner, error) {
			return ownership.Owner{}, errors.New("scripted: the port is never held")
		},
		Start: w.start, StopOwned: w.stopOwned,
		Recorded: func(context.Context, int) (procinfo.Record, error) {
			return procinfo.Record{}, errors.New("scripted: no record is read")
		},
		WaitRelease: func(context.Context) bool { return true },
		Log: func(msg string) {
			_, _ = w.stderr.Write([]byte(drgTLine(time.Now(), msg)))
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	loop := make(chan struct{})
	go func() {
		defer close(loop)
		ticker := time.NewTicker(drgTScriptedInterval)
		defer ticker.Stop()
		for {
			_, _ = m.Recover(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	// The barrier stays shut until the bounded Stop returns: Stop cancels the held check, and once Stop has marked the
	// monitor stopped its log admits no line, so a release after that cannot write the healthy line. Only when the
	// bounded Stop fails is the barrier opened, for a held check that did not return on cancellation; the second Stop,
	// on a context nothing cancels, then joins the monitor's own stop work, ticks included, before the end is
	// published. The test binary's timeout is the backstop for a stop that never finishes.
	w.stop = sync.OnceFunc(func() {
		stopCtx, cancelStop := context.WithTimeout(context.WithoutCancel(t.Context()), drgTScriptedStopBound)
		err := m.Stop(stopCtx)
		cancelStop()
		if err != nil {
			t.Errorf("stop the scripted monitor within %v: %v", drgTScriptedStopBound, err)
			w.releaseOnce.Do(func() { close(w.release) })
			if err := m.Stop(context.WithoutCancel(t.Context())); err != nil {
				t.Errorf("join the scripted monitor's stop: %v", err)
			}
		}
		cancel()
		<-loop
		close(w.ended)
	})
	t.Cleanup(w.stop)
	return w
}

// probe is the scripted check of the proxy's models request. Without a live proxy it fails; a proxy's first check,
// the one right after its start, finds it not yet bound; the replacement's second check waits at the barrier and
// answers once it is released, or fails when the monitor's lifetime ends first; every other check answers.
func (w *drgTScripted) probe(ctx context.Context) bool {
	w.mu.Lock()
	n := len(w.proxies)
	if n == 0 || stopTClosed(w.proxies[n-1].done) {
		w.mu.Unlock()
		return false
	}
	p := w.proxies[n-1]
	p.probes++
	checks, replacement := p.probes, n == 2
	w.mu.Unlock()
	switch {
	case checks == 1:
		return false
	case replacement && checks == 2:
		w.heldOnce.Do(func() { close(w.held) })
		select {
		case <-w.release:
			return true
		case <-ctx.Done():
			return false
		}
	}
	return true
}

// start starts the next scripted proxy and returns its record and exit.
func (w *drgTScripted) start(context.Context) (proxyrecovery.Child, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := &drgTProxy{pid: drgTScriptedFirstPID + len(w.proxies), done: make(chan struct{})}
	w.proxies = append(w.proxies, p)
	return proxyrecovery.Child{Record: procinfo.Record{PID: p.pid, Role: "proxy", Port: drgTScriptedPort}, Done: p.done}, nil
}

// exit ends the scripted proxy with process number pid, once.
func (w *drgTScripted) exit(pid int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, p := range w.proxies {
		if p.pid == pid && !stopTClosed(p.done) {
			close(p.done)
		}
	}
}

// stopOwned ends the scripted proxy that rec names.
func (w *drgTScripted) stopOwned(_ context.Context, rec procinfo.Record) error {
	w.exit(rec.PID)
	return nil
}

// TestProxyRecoveryLogWaitBeforeStop decides the order and the bound of the wait that
// TestPostStartupProxyDeathAutonomousRecovery makes for the monitor's recovery lines, on the real recovery monitor with
// scripted collaborators. In both rows the monitor has reported the first proxy healthy before that proxy exits, the
// replacement's check right after its start finds it not yet bound, and the replacement's next check is held at a
// barrier, so its healthy line cannot exist before the wait reads stderr: the barrier opens, in the row that opens it,
// right after the wait's first read.
func TestProxyRecoveryLogWaitBeforeStop(t *testing.T) {
	tests := map[string]struct {
		// release opens the barrier right after the wait's first read.
		release bool
		ceiling time.Duration
		wantErr error
		// want is the part of stderr after the offset that the wait read last, as messages without their times.
		want []string
	}{
		// Catches a wait that stops the supervisor before it reads, so that the held healthy line is never written, a
		// wait that counts the healthy line written about the first proxy before its exit, and a wait that does not
		// require the healthy line at all.
		"success: the healthy line a later check writes after the replacement's start is read before the supervisor stops": {
			release: true, ceiling: drgTLogCeiling,
			want: []string{
				"model-gateway: proxy /v1/models unavailable; restart attempt 1",
				"model-gateway: proxy restart started; /v1/models is not ready yet",
				"model-gateway: proxy recovered and /v1/models is ready",
			},
		},
		// Catches a wait without a bound, a wait that reads only after the supervisor stopped, a wait that counts the
		// healthy line written about the first proxy before its exit, and a wait that does not require the healthy
		// line at all.
		"error: a healthy line that never comes ends the wait at its bound while the supervisor runs": {
			ceiling: 0, wantErr: errDrgTBound,
			want: []string{
				"model-gateway: proxy /v1/models unavailable; restart attempt 1",
				"model-gateway: proxy restart started; /v1/models is not ready yet",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := drgTStartScripted(t)
			if _, err := drgTAwaitLog(w.ended, w.stderr.String, 0, drgTLogCeiling, drgTRecoveredRe); err != nil {
				t.Fatalf("the monitor's report that the first proxy answers: %v", err)
			}
			offset := len(w.stderr.String())
			w.exit(drgTScriptedFirstPID)
			select {
			case <-w.held:
			case <-time.After(drgTLogCeiling):
				t.Fatalf("the replacement's check after its start did not reach the barrier within %v; stderr:\n%s", drgTLogCeiling, &w.stderr)
			}

			// alive records, for each read of stderr by the wait, whether the supervisor still ran.
			var alive []bool
			logs := func() string {
				out := w.stderr.String()
				alive = append(alive, !stopTClosed(w.ended))
				if tt.release {
					w.releaseOnce.Do(func() { close(w.release) })
				} else if len(alive) >= drgTUnboundedReads {
					w.stop()
				}
				return out
			}
			suffix, err := drgTConfirmRecovery(w.ended, logs, w.stop, offset, tt.ceiling)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("wait error = %v; want %v", err, tt.wantErr)
			}
			if diff := gocmp.Diff(tt.want, drgTMessages(suffix)); diff != "" {
				t.Errorf("stderr the wait read last, after the first proxy's healthy line (-want +got):\n%s", diff)
			}
			for i, ok := range alive {
				if !ok {
					t.Errorf("read %d of %d of stderr came after the supervisor stopped", i+1, len(alive))
				}
			}
			if !stopTClosed(w.ended) {
				t.Error("the supervisor still runs after the wait returned")
			}
		})
	}
}

// TestProxyRecoveryLogWaitVerdicts decides which stderr the recovery wait of
// TestPostStartupProxyDeathAutonomousRecovery accepts, on scripted captures that no monitor writes, so that each holds
// exactly the lines its row gives. Every capture starts with the monitor's lines about the first proxy's startup,
// outage line included, which the offset excludes; each read of the wait returns them and the row's next suffix.
func TestProxyRecoveryLogWaitVerdicts(t *testing.T) {
	const (
		outage    = "model-gateway: proxy /v1/models unavailable; restart attempt 1"
		notReady  = "model-gateway: proxy restart started; /v1/models is not ready yet"
		recovered = "model-gateway: proxy recovered and /v1/models is ready"
	)
	at := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	lines := func(msgs ...string) string {
		var b strings.Builder
		for i, msg := range msgs {
			b.WriteString(drgTLine(at.Add(time.Duration(i)*time.Millisecond), msg))
		}
		return b.String()
	}
	baseline := lines(outage, notReady, recovered)
	complete := lines(outage, notReady, recovered)

	tests := map[string]struct {
		// suffixes are what the wait's reads find after the offset, in turn; the last one repeats.
		suffixes []string
		// endedBefore closes ended before the wait starts; endAt closes it during that read, counted from 1. Rows whose
		// wait must end at its bound set endAt to drgTUnboundedReads, so that a wait without a bound ends.
		endedBefore bool
		endAt       int
		ceiling     time.Duration
		wantErr     error
	}{
		// The control for the rows below: their captures differ from this one only in what they name.
		"success: the outage line and after it the healthy line, read while the supervisor runs, confirm the recovery": {
			suffixes: []string{complete}, endAt: drgTUnboundedReads, ceiling: 0,
		},
		// Catches a wait that accepts a matching read without knowing that the supervisor outlived it.
		"error: a complete suffix read once the supervisor ended does not confirm the recovery": {
			suffixes: []string{complete}, endedBefore: true, ceiling: drgTLogCeiling, wantErr: errDrgTEnded,
		},
		// Catches a wait that takes one more read once the supervisor ended and accepts it.
		"error: a complete suffix that appears only once the supervisor ended does not confirm the recovery": {
			suffixes: []string{lines(outage, notReady), complete}, endAt: 1, ceiling: drgTLogCeiling, wantErr: errDrgTEnded,
		},
		// Catches a wait that does not require the outage line, and a wait that counts the outage line written before
		// the offset.
		"error: a healthy line after the offset without the outage line before it ends the wait at its bound": {
			suffixes: []string{lines(notReady, recovered)}, endAt: drgTUnboundedReads, ceiling: 0, wantErr: errDrgTBound,
		},
		// Catches a wait that counts a healthy line whose newline is not yet written, and a wait that does not require
		// the healthy line at all.
		"error: a healthy line whose newline is not yet written ends the wait at its bound": {
			suffixes: []string{strings.TrimSuffix(complete, "\n")}, endAt: drgTUnboundedReads, ceiling: 0, wantErr: errDrgTBound,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ended := make(chan struct{})
			if tt.endedBefore {
				close(ended)
			}
			var reads, teardowns int
			logs := func() string {
				reads++
				out := baseline + tt.suffixes[min(reads, len(tt.suffixes))-1]
				if reads == tt.endAt && !stopTClosed(ended) {
					close(ended)
				}
				return out
			}
			_, err := drgTConfirmRecovery(ended, logs, func() { teardowns++ }, len(baseline), tt.ceiling)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("wait error after %d reads = %v; want %v", reads, err, tt.wantErr)
			}
			if teardowns != 1 {
				t.Errorf("teardown ran %d times; want 1", teardowns)
			}
		})
	}
}
