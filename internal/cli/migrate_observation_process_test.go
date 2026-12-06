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

package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	engmigrate "github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// mobTJournalGeneration is the generation the migration journal expects.
	mobTJournalGeneration = "3f9a1c52-6d4e-4b8a-9f21-0c7e5a4b2d18"
	// mobTOtherGeneration is a generation that disagrees with the journal.
	mobTOtherGeneration = "b6e2d0f4-1a3c-4e58-8d97-5f0a2c4e6b13"
	// mobTLimit is the deadline of one row: every handshake, record write, observation and shutdown runs under it.
	mobTLimit = 30 * time.Second
	// mobTRelayNotReady is the body the supervisor relay answers, with HTTP 503, while it cannot deliver to a worker
	// (undeliveredBody in internal/supervisor/relay).
	mobTRelayNotReady = `{"type":"error","error":{"type":"api_error","message":"model-gateway could not deliver this request to the shim worker; retry it shortly"}}`
	// mobTRelayLost is the body the supervisor relay answers, with HTTP 503 and the header X-Should-Retry: false, when
	// it lost the worker connection after the request reached it (lostBody in internal/supervisor/relay).
	mobTRelayLost = `{"type":"error","error":{"type":"api_error","message":"model-gateway lost the shim worker connection after this request reached the model; that answer cannot be recovered, and retrying automatically would pay for a second inference, so send it again yourself if you still want one"}}`
	// mobTUntrusted marks raw bytes of an untrusted answer that no cause may repeat.
	mobTUntrusted = "UNTRUSTED-PAYLOAD-7f3a"
)

// mobTAnswer is the readiness answer a row serves on the worker port: its status, its X-Should-Retry header (none
// when empty) and its body. In body, @PID@ becomes the stand-in's process ID and @SELF@ the test process's own.
type mobTAnswer struct {
	status int
	retry  string
	body   string
}

// mobTLost is the relay's lost-reply answer with status, retry header and body each replaceable for a near miss.
func mobTLost(status int, retry, body string) *mobTAnswer {
	return &mobTAnswer{status: status, retry: retry, body: body}
}

// mobTExpiring is a caller's context whose deadline the row makes pass at the moment it chooses: until expire it is
// live, and from then on Done is closed and Err is context.DeadlineExceeded, as after a deadline that passed. It also
// expires when the row's own context ends.
type mobTExpiring struct {
	context.Context
	deadline time.Time
	done     chan struct{}
	once     sync.Once
}

func (c *mobTExpiring) Deadline() (time.Time, bool) { return c.deadline, true }

func (c *mobTExpiring) Done() <-chan struct{} { return c.done }

func (c *mobTExpiring) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func (c *mobTExpiring) expire() { c.once.Do(func() { close(c.done) }) }

// mobTCanonical is a healthy answer of generation gen naming the supervisor @PID@.
func mobTCanonical(gen string) *mobTAnswer {
	return &mobTAnswer{status: http.StatusOK, body: `{"ok":true,"version":"0.57.0","supervisorVersion":"0.57.0","supervisorPid":@PID@,"supervisorGeneration":"` + gen + `"}`}
}

// mobTReservedPort binds a loopback TCP socket that never listens and keeps it until the test ends: a connection to
// its port is refused, and no other test can take the port meanwhile.
func mobTReservedPort(t *testing.T) int {
	t.Helper()
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("fixture: socket: %v", err)
	}
	unix.CloseOnExec(fd)
	t.Cleanup(func() { _ = unix.Close(fd) })
	if err := unix.Bind(fd, &unix.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("fixture: bind: %v", err)
	}
	sa, err := unix.Getsockname(fd)
	if err != nil {
		t.Fatalf("fixture: getsockname: %v", err)
	}
	return sa.(*unix.SockaddrInet4).Port
}

// mobTHolder is one native stand-in and the one place that ends it: released and reaped once, or killed and reaped
// once at cleanup.
type mobTHolder struct {
	cmd     *exec.Cmd
	peer    *gatewaytest.NativePeer
	once    sync.Once
	release error
	wait    error
	state   *os.ProcessState
}

// end releases the stand-in and reaps it, once. A stand-in whose release fails is killed before the reap, so that the
// reap is bounded on every path.
func (h *mobTHolder) end(ctx context.Context) {
	h.once.Do(func() {
		h.release = h.peer.Release(ctx)
		if h.release != nil {
			_ = h.cmd.Process.Kill()
		}
		h.state, h.wait = h.cmd.Process.Wait()
	})
}

// mobTStartStandIn starts the verified native stand-in with argv, holding listener when it is not nil, and admits
// it. Every path reaps it.
func mobTStartStandIn(t *testing.T, ctx context.Context, env gatewaytest.Environment, stage, work string, argv []string, listener *os.File) *mobTHolder {
	t.Helper()
	trial, err := gatewaytest.PrepareNativeFixture(env, stage, gatewaytest.NativeStandIn, false)
	if err != nil {
		if listener != nil {
			_ = listener.Close()
		}
		t.Fatalf("fixture: PrepareNativeFixture: %v", err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("trial Close: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		if listener != nil {
			_ = listener.Close()
		}
		t.Fatalf("fixture: VerifiedPath: %v", err)
	}
	cmd := &exec.Cmd{Path: path, Args: argv, Env: []string{}, Dir: work}
	if listener != nil {
		cmd.ExtraFiles = []*os.File{listener}
	}
	startErr := cmd.Start()
	if listener != nil {
		_ = listener.Close()
	}
	if startErr != nil {
		t.Fatalf("fixture: start the stand-in: %v", startErr)
	}
	h := &mobTHolder{cmd: cmd}
	t.Cleanup(func() {
		h.once.Do(func() {
			_ = cmd.Process.Kill()
			h.state, h.wait = cmd.Process.Wait()
		})
	})
	peer, err := trial.Accept(ctx, gatewaytest.NativeStandIn)
	if err != nil {
		t.Fatalf("fixture: Accept: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	h.peer = peer
	if peer.PID() != cmd.Process.Pid {
		t.Fatalf("fixture: peer PID %d, started PID %d", peer.PID(), cmd.Process.Pid)
	}
	if err := peer.Admit(cmd.Process.Pid); err != nil {
		t.Fatalf("fixture: Admit: %v", err)
	}
	if _, err := peer.ReadReady(ctx); err != nil {
		t.Fatalf("fixture: ReadReady: %v", err)
	}
	return h
}

// mobTServer serves one readiness answer and counts and joins its exchanges. A gate, armed after the calibration,
// runs inside each exchange before the answer; it returns whether the answer is still written.
type mobTServer struct {
	requests atomic.Int32
	mu       sync.Mutex
	sealed   bool
	handlers sync.WaitGroup
	gate     atomic.Pointer[func(r *http.Request) bool]
}

// mobTServe serves answer for the process pid on ln until the test ends. At cleanup the server stops enrolling
// handlers before its bounded shutdown, every enrolled handler is joined within the row's deadline, and the results of
// the shutdown and of the serve loop are checked.
func mobTServe(t *testing.T, ctx context.Context, ln net.Listener, answer *mobTAnswer, pid int) *mobTServer {
	t.Helper()
	s := &mobTServer{}
	body := strings.NewReplacer("@PID@", strconv.Itoa(pid), "@SELF@", strconv.Itoa(os.Getpid())).Replace(answer.body)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.mu.Lock()
			if s.sealed {
				s.mu.Unlock()
				return
			}
			s.handlers.Add(1)
			s.mu.Unlock()
			defer s.handlers.Done()
			if r.URL.Path != "/healthz" {
				http.NotFound(w, r)
				return
			}
			s.requests.Add(1)
			if gate := s.gate.Load(); gate != nil && !(*gate)(r) {
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if answer.retry != "" {
				w.Header().Set("X-Should-Retry", answer.retry)
			}
			w.WriteHeader(answer.status)
			_, _ = io.WriteString(w, body)
		}),
		ReadHeaderTimeout: mobTLimit,
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	t.Cleanup(func() {
		s.mu.Lock()
		s.sealed = true
		s.mu.Unlock()
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), mobTLimit)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			t.Errorf("readiness server Shutdown: %v", err)
		}
		if err := srv.Close(); err != nil {
			t.Errorf("readiness server Close: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("readiness server Serve: %v", err)
		}
		s.handlers.Wait()
	})
	return s
}

// mobTGet reads the readiness answer once, as the calibration of the fixture: its status, its X-Should-Retry header
// and its body.
func mobTGet(ctx context.Context, port int) (int, string, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort("127.0.0.1", strconv.Itoa(port))+"/healthz", nil)
	if err != nil {
		return 0, "", "", err
	}
	client := &http.Client{Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header.Get("X-Should-Retry"), string(body), err
}

// TestMigrationObservationKeepsHealthyMismatchSeparate runs the migrate command's own observation effect against a
// real public listener and real records, and reads the result through migrate.ReadObservation. Every row first
// calibrates its fixture independently of the classifier: an authenticated holder must resolve as this home's
// supervisor with the published record, and a served answer must read back as served; a calibration failure is
// reported with the prefix "fixture:", so that it is never taken for a diagnosis. A gate armed after the calibration
// acts inside the readiness exchange: it ends the authenticated owner before the answer, withholds the answer until
// the client gives up, or ends the caller's context while the exchange is under way. The raw result of the effect is
// logged before the classification.
func TestMigrationObservationKeepsHealthyMismatchSeparate(t *testing.T) {
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: missing %s", gatewaytest.NativeImageKey)
	}
	type row struct {
		// holder is who holds the public port: "ours" (a stand-in this home's supervisor record names), "foreign"
		// (another install's Node gateway), "stale" (nobody; the record names an exited process) or "unknown"
		// (the test process, which no record names).
		holder           string
		recordGeneration string
		// answer is the readiness answer on the worker port; nil leaves the port refusing connections.
		answer *mobTAnswer
		// generation is the generation observed for; empty is a journal that records none.
		generation string
		// gate acts inside the readiness exchange once the fixture is calibrated: "exit" ends the holder and reaps it
		// before the answer; "stall" withholds the answer until the client gives up; "cancel" cancels the caller's
		// context and "deadline" makes the caller's deadline pass, each then withholding the answer likewise.
		gate       string
		want       []engmigrate.ObservationCategory
		observed   string
		sameRecord bool
		requests   int32
		// reason is the evidence the observation must carry, when the row states it.
		reason engmigrate.RefusalReason
		// cause is the error that errors.Is must find in the cause of an Error observation; causeText is the exact
		// text of a fixed safe cause, which never repeats the answer's bytes.
		cause     error
		causeText string
	}
	tests := map[string]row{
		"success: control/a coupled canonical answer of the journaled generation matches": {
			holder: "ours", recordGeneration: mobTJournalGeneration, answer: mobTCanonical(mobTJournalGeneration), generation: mobTJournalGeneration,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationMatch}, sameRecord: true, requests: 1,
		},
		"error: unrelated/a canonical answer that names another supervisor is not a match": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusOK, body: `{"ok":true,"version":"0.57.0","supervisorVersion":"0.57.0","supervisorPid":@SELF@,"supervisorGeneration":"` + mobTJournalGeneration + `"}`},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: record/the supervisor record carries another generation": {
			holder: "ours", recordGeneration: mobTOtherGeneration, answer: mobTCanonical(mobTOtherGeneration), generation: mobTJournalGeneration,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationOther}, observed: mobTOtherGeneration, reason: engmigrate.RefusalOtherRecord,
		},
		"error: health/a healthy answer of another generation is other, never pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration, answer: mobTCanonical(mobTOtherGeneration), generation: mobTJournalGeneration,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationOther}, observed: mobTOtherGeneration, reason: engmigrate.RefusalOtherHealth,
		},
		"error: missing/a healthy answer without supervisorGeneration is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusOK, body: `{"ok":true,"version":"0.57.0","supervisorVersion":"0.57.0","supervisorPid":@PID@}`},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: legacy-field/a healthy answer with only the legacy generation member is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusOK, body: `{"ok":true,"version":"0.57.0","supervisorPid":@PID@,"generation":"` + mobTJournalGeneration + `"}`},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: non-200/a truthy body behind another status is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusServiceUnavailable, body: mobTCanonical(mobTJournalGeneration).body},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"success: pending/the relay's own not-ready answer of an authenticated owner is pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusServiceUnavailable, body: mobTRelayNotReady},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationPending}, sameRecord: true,
		},
		"success: pending/a refused readiness connection of an authenticated owner is pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationPending}, sameRecord: true,
		},
		"error: not-ready-looking/another non-200 answer is error, not pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusServiceUnavailable, body: `{"ok":false,"status":"starting"}`},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: malformed/a non-200 answer that is not JSON is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusServiceUnavailable, body: "not json"},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: no-ok/a 200 answer without a boolean ok is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusOK, body: `{"version":"0.57.0","supervisorPid":@PID@,"supervisorGeneration":"` + mobTJournalGeneration + `"}`},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: truthy-ok/a 200 answer whose ok is the number 1 is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusOK, body: `{"ok":1,"version":"0.57.0","supervisorPid":@PID@,"supervisorGeneration":"` + mobTJournalGeneration + `"}`},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: generation-type/a numeric supervisorGeneration is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusOK, body: `{"ok":true,"version":"0.57.0","supervisorPid":@PID@,"supervisorGeneration":42}`},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: empty-generation/an empty supervisorGeneration is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: mobTCanonical(""),
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: redaction/the raw body of an unverifiable answer stays out of the cause": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusServiceUnavailable, body: `{"ok":true,"note":"` + mobTUntrusted + `"}`},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError}, reason: engmigrate.RefusalProbeFailed, causeText: "invalid gateway readiness response",
		},
		"error: lifetime/an owner that exits during the readiness exchange is not a match": {
			holder: "ours", recordGeneration: mobTJournalGeneration, answer: mobTCanonical(mobTJournalGeneration), generation: mobTJournalGeneration,
			gate: "exit", requests: 1,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationError, engmigrate.ObservationEmpty},
		},
		"error: lifetime-not-ready/an owner that exits during a not-ready exchange is not pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusServiceUnavailable, body: mobTRelayNotReady},
			gate:   "exit", requests: 1,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationError, engmigrate.ObservationEmpty},
		},
		"success: lost-reply/the relay's exact lost-reply answer of an authenticated owner is pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: mobTLost(http.StatusServiceUnavailable, "false", mobTRelayLost),
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationPending}, sameRecord: true, requests: 1,
		},
		"error: lost-reply-no-header/the lost-reply body without its retry header is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: mobTLost(http.StatusServiceUnavailable, "", mobTRelayLost),
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: lost-reply-wrong-header/the lost-reply body with another retry header is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: mobTLost(http.StatusServiceUnavailable, "true", mobTRelayLost),
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: lost-reply-other-body/the retry header with another body is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: mobTLost(http.StatusServiceUnavailable, "false", `{"ok":false,"status":"starting"}`),
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: lost-reply-other-status/the lost-reply body and header behind another status is error": {
			holder: "ours", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			answer: mobTLost(http.StatusBadGateway, "false", mobTRelayLost),
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"success: stalled/an answer that outlasts the exchange's own deadline while the caller is live is pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration, answer: mobTCanonical(mobTJournalGeneration), generation: mobTJournalGeneration,
			gate: "stall", requests: 1,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationPending}, sameRecord: true,
		},
		"error: caller-cancelled/a caller cancelled during the readiness exchange is error with its cause": {
			holder: "ours", recordGeneration: mobTJournalGeneration, answer: mobTCanonical(mobTJournalGeneration), generation: mobTJournalGeneration,
			gate: "cancel", requests: 1, cause: context.Canceled, reason: engmigrate.RefusalCallerCancelled,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: caller-deadline/a caller deadline that passes during the readiness exchange is error with its cause": {
			holder: "ours", recordGeneration: mobTJournalGeneration, answer: mobTCanonical(mobTJournalGeneration), generation: mobTJournalGeneration,
			gate: "deadline", requests: 1, cause: context.DeadlineExceeded, reason: engmigrate.RefusalCallerDeadline,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: unidentified-lost-reply/the lost-reply answer behind an unidentified holder is error": {
			holder: "unknown", generation: mobTJournalGeneration,
			answer: mobTLost(http.StatusServiceUnavailable, "false", mobTRelayLost),
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: unidentified-stalled/a stalled answer behind an unidentified holder is error": {
			holder: "unknown", answer: mobTCanonical(mobTJournalGeneration), generation: mobTJournalGeneration,
			gate: "stall",
			want: []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: no-generation-not-ready/without a journaled generation an owner answering not ready is neither match nor pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration,
			answer: &mobTAnswer{status: http.StatusServiceUnavailable, body: mobTRelayNotReady},
			want:   []engmigrate.ObservationCategory{engmigrate.ObservationOther, engmigrate.ObservationError},
		},
		"error: no-generation/without a journaled generation a healthy owner is neither match nor pending": {
			holder: "ours", recordGeneration: mobTJournalGeneration, answer: mobTCanonical(mobTJournalGeneration),
			want: []engmigrate.ObservationCategory{engmigrate.ObservationOther, engmigrate.ObservationError},
		},
		"success: stale/a record whose process has exited, with the port unbound, is empty": {
			holder: "stale", recordGeneration: mobTJournalGeneration, generation: mobTJournalGeneration,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationEmpty},
		},
		"error: unknown/a holder that no record names is error": {
			holder: "unknown", generation: mobTJournalGeneration,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationError},
		},
		"error: foreign/another install's Node gateway is foreign": {
			holder: "foreign", generation: mobTJournalGeneration,
			want: []engmigrate.ObservationCategory{engmigrate.ObservationForeign}, reason: engmigrate.RefusalForeignHolder,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), mobTLimit)
			defer cancel()
			home, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			state := filepath.Join(home, ".claude", "model-gateway")
			stage := filepath.Join(home, "stage")
			work := filepath.Join(home, "work")
			for _, dir := range []string{filepath.Join(state, "bin"), stage, work} {
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			stable := filepath.Join(state, "bin", "model-gateway")
			lookupEnv := map[string]string{"HOME": home, "MODEL_GATEWAY_STATE_DIR": state, "CODEX_GATEWAY_PROBE_TIMEOUT_MS": "5000"}
			lookup := func(k string) (string, bool) { v, ok := lookupEnv[k]; return v, ok }
			probe := procinfo.New(lookup)
			store := ownership.Store{Root: state}
			env := gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image})

			// The public port and its holder.
			var publicPort int
			var holder *mobTHolder
			var published procinfo.Record
			var lc net.ListenConfig
			listen := func() *os.File {
				ln, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				publicPort = ln.Addr().(*net.TCPAddr).Port
				file, err := ln.(*net.TCPListener).File()
				_ = ln.Close()
				if err != nil {
					t.Fatal(err)
				}
				return file
			}
			switch tt.holder {
			case "ours":
				holder = mobTStartStandIn(t, ctx, env, stage, work, []string{stable, "serve-shim"}, listen())
			case "foreign":
				root := filepath.Join(home, "elsewhere", "model-gateway")
				script := filepath.Join(root, "bin", "model-gateway.js")
				if err := os.MkdirAll(filepath.Dir(script), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(script, []byte("// fixture\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				holder = mobTStartStandIn(t, ctx, env, stage, work, []string{"node", script, "serve-shim"}, listen())
			case "stale":
				publicPort = mobTReservedPort(t)
				holder = mobTStartStandIn(t, ctx, env, stage, work, []string{stable, "serve-shim"}, nil)
			case "unknown":
				ln, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = ln.Close() })
				publicPort = ln.Addr().(*net.TCPAddr).Port
			default:
				t.Fatalf("fixture: unknown holder %q", tt.holder)
			}
			lookupEnv["CODEX_GATEWAY_PORT"] = strconv.Itoa(publicPort)

			// This home's authoritative supervisor record names the holder as a fresh sample shows it.
			if tt.holder == "ours" || tt.holder == "stale" {
				id, err := probe.Identity(ctx, holder.cmd.Process.Pid)
				if err != nil {
					t.Fatalf("fixture: Identity(stand-in): %v", err)
				}
				published = procinfo.Record{
					PID:        holder.cmd.Process.Pid,
					Command:    strings.Join(id.Argv, " "),
					StartedAt:  procinfo.LegacyStart(id.Birth),
					Role:       "supervisor",
					StateRoot:  state,
					Generation: tt.recordGeneration,
					Port:       uint16(publicPort),
					Version:    "0.57.0",
					Image:      id.Image.Image,
					StartToken: id.StartToken,
				}
				if tt.holder == "stale" {
					holder.end(ctx)
					if holder.release != nil || holder.wait != nil || !holder.state.Exited() {
						t.Fatalf("fixture: the stand-in did not exit: release=%v wait=%v state=%v", holder.release, holder.wait, holder.state)
					}
				}
				if _, err := store.PublishContext(ctx, "guardian", published); err != nil {
					t.Fatalf("fixture: publish the supervisor record: %v", err)
				}
			}

			// The readiness answer is served on the worker port; a row without one leaves that port refusing.
			var server *mobTServer
			var workerPort int
			if tt.answer == nil {
				workerPort = mobTReservedPort(t)
			} else {
				ln, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				workerPort = ln.Addr().(*net.TCPAddr).Port
				pid := 0
				if holder != nil {
					pid = holder.cmd.Process.Pid
				}
				server = mobTServe(t, ctx, ln, tt.answer, pid)
			}
			lookupEnv["CODEX_GATEWAY_WORKER_PORT"] = strconv.Itoa(workerPort)

			// Calibrate the fixture independently of the classifier under test.
			calibrate := ownership.Authority{Records: store, Probe: &probe}
			switch tt.holder {
			case "ours":
				owner, err := calibrate.Resolve(ctx, "guardian", uint16(publicPort))
				if err != nil || owner.Class != ownership.Ours || owner.Record != published {
					t.Fatalf("fixture: the stand-in does not resolve as this home's supervisor: class %q, record %+v, error %v", owner.Class, owner.Record, err)
				}
			case "foreign":
				calibrate.Legacy = ownership.NodeGateway(state, nil)
				if owner, err := calibrate.Resolve(ctx, "guardian", uint16(publicPort)); err != nil || owner.Class != ownership.Foreign {
					t.Fatalf("fixture: the Node stand-in does not resolve as foreign: class %q, error %v", owner.Class, err)
				}
			case "stale":
				if l, err := probe.ListenerEvidence(ctx, uint16(publicPort)); err != nil || l.State != procinfo.ListenerAbsent {
					t.Fatalf("fixture: the public port is not unbound: %+v, %v", l, err)
				}
			case "unknown":
				if owner, err := calibrate.Resolve(ctx, "guardian", uint16(publicPort)); err != nil || (owner.Class != ownership.Unknown && owner.Class != ownership.PortOwned) {
					t.Fatalf("fixture: the test's own listener does not resolve as unidentified: class %q, error %v", owner.Class, err)
				}
			}
			if server != nil {
				status, retry, body, err := mobTGet(ctx, workerPort)
				pid := 0
				if holder != nil {
					pid = holder.cmd.Process.Pid
				}
				wantBody := strings.NewReplacer("@PID@", strconv.Itoa(pid), "@SELF@", strconv.Itoa(os.Getpid())).Replace(tt.answer.body)
				if err != nil || status != tt.answer.status || retry != tt.answer.retry || body != wantBody {
					t.Fatalf("fixture: the readiness answer reads back as (%d, %q, %q, %v), want (%d, %q, %q)", status, retry, body, err, tt.answer.status, tt.answer.retry, wantBody)
				}
				server.requests.Store(0)
			}

			// The gates act inside the exchange; each releases the handler on the client's departure or at the row's
			// deadline, and a withheld exchange is joined before the category is judged.
			callerCtx := ctx
			var exited atomic.Bool
			var gateDone chan struct{}
			switch tt.gate {
			case "":
			case "exit":
				gate := func(*http.Request) bool {
					holder.end(ctx)
					exited.Store(holder.release == nil && holder.wait == nil && holder.state != nil && holder.state.Exited())
					return true
				}
				server.gate.Store(&gate)
			case "stall", "cancel", "deadline":
				var before func()
				switch tt.gate {
				case "cancel":
					c, cancelCaller := context.WithCancel(ctx)
					defer cancelCaller()
					callerCtx, before = c, cancelCaller
				case "deadline":
					exp := &mobTExpiring{Context: context.WithoutCancel(ctx), deadline: time.Now().Add(mobTLimit), done: make(chan struct{})}
					stop := context.AfterFunc(ctx, exp.expire)
					defer stop()
					defer exp.expire()
					callerCtx, before = exp, exp.expire
				}
				done := make(chan struct{})
				var once sync.Once
				gate := func(r *http.Request) bool {
					defer once.Do(func() { close(done) })
					if before != nil {
						before()
					}
					select {
					case <-r.Context().Done():
					case <-ctx.Done():
					}
					return false
				}
				server.gate.Store(&gate)
				gateDone = done
			default:
				t.Fatalf("fixture: unknown gate %q", tt.gate)
			}

			p := Process{
				Lookup:     lookup,
				Environ:    func() []string { return nil },
				Home:       func() (string, error) { return home, nil },
				Cwd:        func() (string, error) { return work, nil },
				Executable: func() (string, error) { return stable, nil },
			}
			opts := engmigrate.Options{Home: home, ProjectDir: work, StateDir: state, StableBinary: stable, Version: "0.57.0", EndState: "start"}
			journalDir := filepath.Join(state, "migration", "20261203T000000.000000000Z")
			gotState, gotRecord, gotErr := buildMigrateEffects(p, opts).Observe(callerCtx, tt.generation, journalDir)
			t.Logf("raw observation: state %q, record %+v, error %v", gotState, gotRecord, gotErr)
			if gateDone != nil && server.requests.Load() > 0 {
				select {
				case <-gateDone:
				case <-ctx.Done():
					t.Errorf("the withheld readiness exchange was not given up by its client within %s", mobTLimit)
				}
			}
			if tt.gate == "exit" && !exited.Load() {
				t.Errorf("the owner's exit did not complete inside the readiness exchange (exchanges: %d)", server.requests.Load())
			}
			obs := engmigrate.ReadObservation(tt.generation, gotState, gotRecord, gotErr)

			if !slices.Contains(tt.want, obs.Category) {
				t.Errorf("category = %q, want one of %q", obs.Category, tt.want)
			}
			if obs.Expected != tt.generation {
				t.Errorf("expected generation = %q, want %q", obs.Expected, tt.generation)
			}
			if tt.observed != "" && obs.Observed != tt.observed {
				t.Errorf("observed generation = %q, want %q", obs.Observed, tt.observed)
			}
			if tt.sameRecord {
				if diff := gocmp.Diff(published, gotRecord); diff != "" {
					t.Errorf("observed owner record mismatch (-published +observed):\n%s", diff)
				}
			}
			if tt.requests > 0 {
				if got := server.requests.Load(); got != tt.requests {
					t.Errorf("readiness exchanges = %d, want %d", got, tt.requests)
				}
			}
			if tt.reason != "" && obs.Reason != tt.reason {
				t.Errorf("reason = %q, want %q", obs.Reason, tt.reason)
			}
			if tt.cause != nil && !errors.Is(obs.Cause, tt.cause) {
				t.Errorf("cause = %v, want %v in its chain", obs.Cause, tt.cause)
			}
			if tt.causeText != "" && (obs.Cause == nil || obs.Cause.Error() != tt.causeText) {
				t.Errorf("cause = %v, want the fixed safe cause %q", obs.Cause, tt.causeText)
			}

			// The observation signals nothing: a holder that was not ended by the row exits only on its release.
			if holder != nil && tt.holder != "stale" && tt.gate != "exit" {
				holder.end(ctx)
				if holder.release != nil || holder.wait != nil || !holder.state.Exited() || holder.state.ExitCode() != 0 {
					t.Errorf("holder did not survive unsignalled: release=%v wait=%v state=%v", holder.release, holder.wait, holder.state)
				}
			}
		})
	}
}

// mobTRuntime is the scripted runtime of the handoff rows: a fake clock and observations scripted by its time.
type mobTRuntime struct {
	mu       sync.Mutex
	off      time.Duration
	entry    time.Duration
	script   func(at time.Duration) (string, procinfo.Record)
	started  string
	starts   []string
	startAt  []time.Duration
	startIdx []int
	seenAt   []time.Duration
	seen     []string
}

func (r *mobTRuntime) now() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC).Add(r.off)
}

func (r *mobTRuntime) wait(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.off += max(d, 0)
	return nil
}

func (r *mobTRuntime) record(gen string) procinfo.Record {
	return procinfo.Record{PID: 4242, Command: "model-gateway serve-shim", Role: "supervisor", Generation: gen, StartToken: procinfo.StartToken("tok-" + gen)}
}

// TestMigrationHandoffWaitUsesLaunchAllowance runs the engine through the migrate command's own options and effects,
// with only the effects that act on the host replaced, on a rerun that finds the start intent open and the port
// empty. The wait before the one launch is the launch's own allowance for this command, launch.StartupLimit for a
// non-quiet start with the configured drain: 42 s with the default 30000 ms drain and 17 s with 5000 ms. It is
// measured on the injected clock from the rerun's entry, pinned from below and above with a poll slack of
// mobTPollSlack, and the empty port is read again near the deadline rather than reused from the admission.
func TestMigrationHandoffWaitUsesLaunchAllowance(t *testing.T) {
	const mobTPollSlack = 2 * time.Second
	tests := map[string]struct {
		drain     string
		allowance time.Duration
		change    string
		want      string
	}{
		"success: default drain/an empty port for the whole allowance launches once at its end": {
			allowance: 42 * time.Second,
			want:      "launch",
		},
		"success: default drain/a match shortly before the deadline is adopted, so the empty port was read again": {
			allowance: 42 * time.Second,
			change:    "match",
			want:      "adopt",
		},
		"error: default drain/another holder shortly before the deadline is refused, never replaced": {
			allowance: 42 * time.Second,
			change:    "other",
			want:      "refuse",
		},
		"success: 5000 ms drain/an empty port for the whole allowance launches once at its end": {
			drain:     "5000",
			allowance: 17 * time.Second,
			want:      "launch",
		},
		"success: 5000 ms drain/a match shortly before the deadline is adopted, so the empty port was read again": {
			drain:     "5000",
			allowance: 17 * time.Second,
			change:    "match",
			want:      "adopt",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), mobTLimit)
			defer cancel()
			base, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			home := filepath.Join(base, "home")
			work := filepath.Join(base, "work")
			state := filepath.Join(home, ".claude", "model-gateway")
			source := filepath.Join(base, "src-model-gateway")
			nodeCLI := filepath.Join(base, "legacy", "bin", "model-gateway.js")
			for _, dir := range []string{work, filepath.Join(state, "bin"), filepath.Dir(nodeCLI)} {
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			for path, data := range map[string]string{source: "new-go-binary\n", nodeCLI: "// legacy\n"} {
				if err := os.WriteFile(path, []byte(data), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			lookupEnv := map[string]string{"HOME": home}
			if tt.drain != "" {
				lookupEnv["CODEX_GATEWAY_DRAIN_TIMEOUT_MS"] = tt.drain
			}
			p := Process{
				Lookup:     func(k string) (string, bool) { v, ok := lookupEnv[k]; return v, ok },
				Environ:    func() []string { return nil },
				Home:       func() (string, error) { return home, nil },
				Cwd:        func() (string, error) { return work, nil },
				Executable: func() (string, error) { return source, nil },
			}
			opts := buildMigrateOptions(p)
			opts.EndState = "start"
			if opts.Home != home || opts.StateDir != state || opts.ProjectDir != work || opts.SourceBinary != source {
				t.Fatalf("fixture: the command's options are %+v, want home %s, state %s, project %s, source %s", opts, home, state, work, source)
			}

			rt := &mobTRuntime{script: func(time.Duration) (string, procinfo.Record) { return "absent", procinfo.Record{} }}
			fx := buildMigrateEffects(p, opts)
			fx.Check = func(context.Context, engmigrate.Options, string) (engmigrate.Snapshot, error) {
				return engmigrate.Snapshot{NodeCLI: nodeCLI}, nil
			}
			fx.HookImage = func(_ string, data []byte) ([]byte, error) { return data, nil }
			fx.RestoreHooks = func(_ string, cur, _, _ []byte) ([]byte, bool, error) { return cur, true, nil }
			fx.Install = func(_ context.Context, src, dst, _ string) error {
				data, err := os.ReadFile(src)
				if err != nil {
					return err
				}
				tmp := dst + ".install-tmp"
				if err := os.WriteFile(tmp, data, 0o755); err != nil {
					return err
				}
				if err := os.Chmod(tmp, 0o755); err != nil {
					return err
				}
				return os.Rename(tmp, dst)
			}
			fx.Start = func(_ context.Context, gen, _ string) error {
				rt.mu.Lock()
				defer rt.mu.Unlock()
				rt.starts = append(rt.starts, gen)
				rt.startAt = append(rt.startAt, rt.off-rt.entry)
				rt.startIdx = append(rt.startIdx, len(rt.seen))
				rt.started = gen
				return nil
			}
			fx.Observe = func(context.Context, string, string) (string, procinfo.Record, error) {
				rt.mu.Lock()
				at, started := rt.off-rt.entry, rt.started
				rt.mu.Unlock()
				answer, rec := "serving", rt.record(started)
				if started == "" {
					answer, rec = rt.script(at)
				}
				rt.mu.Lock()
				rt.seenAt, rt.seen = append(rt.seenAt, at), append(rt.seen, answer)
				rt.mu.Unlock()
				return answer, rec, nil
			}
			fx.Stop = func(context.Context, procinfo.Record) error { return errors.New("no stop is expected") }
			clocked := engmigrate.WithClock(ctx, engmigrate.Clock{Now: rt.now, Wait: rt.wait})

			var out, errOut bytes.Buffer
			if code := engmigrate.Forward(clocked, opts, fx, &out, &errOut); code != 0 {
				t.Fatalf("setup: the first Forward = %d, stderr %q", code, errOut.String())
			}
			migRoot := filepath.Join(state, "migration")
			entries, err := os.ReadDir(migRoot)
			if err != nil || len(entries) != 1 {
				t.Fatalf("setup: journals = %v, %v", entries, err)
			}
			eventsPath := filepath.Join(migRoot, entries[0].Name(), "events.jsonl")
			events, err := os.ReadFile(eventsPath)
			if err != nil {
				t.Fatal(err)
			}
			lines := bytes.SplitAfter(events, []byte{'\n'})
			cut := slices.IndexFunc(lines, func(l []byte) bool { return bytes.Contains(l, []byte(`"action":"intent","op":"start"`)) })
			if cut < 0 {
				t.Fatalf("setup: no start intent in:\n%s", events)
			}
			_, after, _ := bytes.Cut(lines[cut], []byte(`"generation":"`))
			gen, _, _ := bytes.Cut(after, []byte(`"`))
			if err := os.WriteFile(eventsPath, bytes.Join(lines[:cut+1], nil), 0o600); err != nil {
				t.Fatal(err)
			}

			rt.mu.Lock()
			rt.entry, rt.started, rt.starts, rt.startAt, rt.startIdx, rt.seenAt, rt.seen = rt.off, "", nil, nil, nil, nil, nil
			rt.script = func(at time.Duration) (string, procinfo.Record) {
				if tt.change == "" || at < tt.allowance-time.Second {
					return "absent", procinfo.Record{}
				}
				if tt.change == "match" {
					return "serving", rt.record(string(gen))
				}
				return "serving", rt.record(mobTOtherGeneration)
			}
			rt.mu.Unlock()
			out.Reset()
			errOut.Reset()
			var refusal engmigrate.Refusal
			code := engmigrate.Forward(engmigrate.WithRefusal(clocked, &refusal), opts, fx, &out, &errOut)

			switch tt.want {
			case "launch":
				if code != 0 || out.String() != "migration committed: start\n" {
					t.Errorf("rerun = (%d, %q, %q), want a commit", code, out.String(), errOut.String())
				}
				if diff := gocmp.Diff([]string{string(gen)}, rt.starts); diff != "" {
					t.Fatalf("launches mismatch (-want +got):\n%s", diff)
				}
				if at := rt.startAt[0]; at < tt.allowance || at > tt.allowance+mobTPollSlack {
					t.Errorf("launched %s after the rerun's entry, want within [%s, %s]", at, tt.allowance, tt.allowance+mobTPollSlack)
				}
				last := rt.startIdx[0]
				if last == 0 || rt.seenAt[last-1] < rt.startAt[0]-mobTPollSlack || rt.seen[last-1] != "absent" {
					t.Errorf("the last observation before the launch was not an empty port read within %s of it: %v at %v", mobTPollSlack, rt.seen, rt.seenAt)
				}
			case "adopt":
				if code != 0 || out.String() != "migration committed: start\n" {
					t.Errorf("rerun = (%d, %q, %q), want a commit", code, out.String(), errOut.String())
				}
				if len(rt.starts) != 0 {
					t.Errorf("launches = %v, want the generation that appeared before the deadline adopted", rt.starts)
				}
			case "refuse":
				// The holder is an authenticated record of another generation: the refusal names the generation parsed
				// from the staged start intent as expected and the fixture's other generation as observed.
				if code != 1 || out.Len() != 0 {
					t.Errorf("rerun = (%d, %q), want status 1 and empty stdout", code, out.String())
				}
				wantStderr := "model-gateway: migration refused: the supervisor record names another generation: expected generation " + string(gen) + "; observed generation " + mobTOtherGeneration + "; the listener was left untouched.\n"
				if diff := gocmp.Diff(wantStderr, errOut.String()); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
				fields := refusal
				fields.Cause = nil
				if diff := gocmp.Diff(engmigrate.Refusal{Reason: engmigrate.RefusalOtherRecord, ExpectedGeneration: string(gen), ObservedGeneration: mobTOtherGeneration}, fields); diff != "" {
					t.Errorf("refusal value mismatch, Cause aside (-want +got):\n%s", diff)
				}
				if refusal.Cause != nil {
					t.Errorf("refusal cause = %v, want nil", refusal.Cause)
				}
				if len(rt.starts) != 0 {
					t.Errorf("launches = %v, want the holder left in place", rt.starts)
				}
			}
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Errorf("real-time cap: the row was still running after %s", mobTLimit)
			}
		})
	}
}
