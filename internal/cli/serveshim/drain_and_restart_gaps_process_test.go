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
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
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

// TestPostStartupProxyDeathAutonomousRecovery verifies that an unexpected post-startup proxy exit is recovered
// autonomously by the supervisor with zero new client sessions or /healthz probes, and checks the source's
// proxy-unavailable and proxy-recovered stderr log lines (test-first on current Go code which journals those
// transitions without writing the two stderr lines).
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

	r.teardown(t)
	if s.result != nil {
		t.Errorf("orderly stop failed: %v; stderr=%s", s.result, &s.stderr)
	}
	stderr := s.stderr.String()
	unavailableRe := regexp.MustCompile(`(?m)^\d{4}-\d{2}-\d{2}T.* model-gateway: proxy /v1/models unavailable; restart attempt 1`)
	if !unavailableRe.MatchString(stderr) {
		t.Errorf("supervisor stderr missing %q:\n%s", unavailableRe.String(), stderr)
	}
	if !strings.Contains(stderr, "proxy recovered and /v1/models is ready") {
		t.Errorf("supervisor stderr missing %q:\n%s", "proxy recovered and /v1/models is ready", stderr)
	}
}
