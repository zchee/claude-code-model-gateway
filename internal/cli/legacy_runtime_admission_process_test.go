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

//go:build process && (darwin || linux)

package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/cli/version"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

const legacyAdmissionLine = "model-gateway: legacy installation detected; keep using the Node plugin.\n"

const legacyMoreCausesHint = ` (more causes exist; "model-gateway doctor" lists every cause)`

func legacyRefusalWithCause(cause string) string {
	return legacyAdmissionLine + "model-gateway: cause: " + cause + ".\n"
}

func legacyRuntimeCause(f configLinkHome, name string) string {
	return fmt.Sprintf("%q is a Node gateway runtime file", filepath.Join(f.logicalGateway(), name))
}

func legacyRegistryCause(registry, row string) string {
	return fmt.Sprintf("%q registers model-gateway@eigenwise-toolshed (%s)", registry, row)
}

func linkedLegacyUserCause(f configLinkHome) string {
	return legacyRegistryCause(filepath.Join(f.config, "plugins", "installed_plugins.json"),
		fmt.Sprintf("scope user, install path %q is present", filepath.Join(f.base, "old-plugin")))
}

func runSetupBeforeFetch(t *testing.T, f configLinkHome) (code int, stdout, stderr string, executableCalls int) {
	t.Helper()
	p := f.process()
	// Setup resolves the source immediately before stable installation and before entering
	// the release stage. Both a clean run and a missing admission guard stop here.
	p.Executable = func() (string, error) {
		executableCalls++
		return "", errors.New("fixture stopped setup before fetching a release")
	}
	var out, errOut bytes.Buffer
	code = cli.RunProcessContext(t.Context(), []string{"model-gateway", "setup"}, nil, &out, &errOut, p)
	return code, out.String(), errOut.String(), executableCalls
}

func legacyRuntimeFixture(t *testing.T) (configLinkHome, string) {
	t.Helper()
	f := newConfigLinkHome(t, true)
	state := filepath.Join(f.base, "state")
	f.env["MODEL_GATEWAY_STATE_DIR"] = state
	f.env["CODEX_GATEWAY_WORKER_PORT"] = "0"
	configLinkWrite(t, filepath.Join(state, "bin", "claude-code-proxy"), configLinkProxy, 0o700)
	configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
	return f, state
}

func forbidSupervisorLaunch(t *testing.T, f configLinkHome) {
	t.Helper()
	// Leave executable lookup and ownership checks intact. If admission falls through,
	// starting serve-shim fails synchronously instead of yielding a PID to the health wait.
	configLinkWrite(t, f.source, "#!"+filepath.Join(f.base, "missing-supervisor-interpreter")+"\n", 0o700)
}

func TestCommandsLeaveRunningNodeAlone(t *testing.T) {
	tests := map[string]struct {
		command  string
		residue  string
		body     string
		register bool
		goHome   bool
		live     bool
		badType  bool
		later    string
		socket   bool
	}{
		"error: setup on stopped registered Node":                          {command: "setup", register: true},
		"error: ensure on stopped registered Node":                         {command: "ensure", register: true},
		"error: start with Node running on another port":                   {command: "start", live: true},
		"error: recover with both installation roots":                      {command: "recover", goHome: true, live: true},
		"error: start with stopped guardian record":                        {command: "start", residue: "guardian.pid.json", body: `{"pid":0}`},
		"error: start with malformed shim record":                          {command: "start", residue: "shim.pid.json", body: "{invalid"},
		"error: start with guardian pid mirror":                            {command: "start", residue: "guardian.pid", body: "0\n"},
		"error: start with shim pid mirror":                                {command: "start", residue: "shim.pid", body: "0\n"},
		"error: start with proxy pid mirror":                               {command: "start", residue: "proxy.pid", body: "0\n"},
		"error: start with proxy pid record":                               {command: "start", residue: "proxy.pid.json", body: "null\n"},
		"error: start with stale lock":                                     {command: "start", residue: "lifecycle.lock", body: "{}\n"},
		"error: start with non-listening socket inode":                     {command: "start", residue: "gateway.sock", socket: true},
		"error: start with wrong-type socket entry":                        {command: "start", residue: "gateway.sock"},
		"error: start with legacy stop marker":                             {command: "start", residue: "intentionally-stopped.json", body: "{}\n"},
		"error: start with legacy proxy executable":                        {command: "start", residue: "bin/claude-code-proxy", body: configLinkProxy},
		"error: recover names the legacy stop marker":                      {command: "recover", residue: "intentionally-stopped.json", body: "{}\n"},
		"error: stop names the legacy shim record":                         {command: "stop", residue: "shim.pid.json", body: "null\n"},
		"error: recover names the legacy proxy binary":                     {command: "recover", residue: "bin/claude-code-proxy", body: configLinkProxy},
		"error: start with unobservable proxy leaf":                        {command: "start", residue: "bin", badType: true},
		"error: start with guardian mirror before unobservable proxy leaf": {command: "start", residue: "guardian.pid", body: "0\n", later: "bin"},
		"error: start with both guardian files reports only the mirror":    {command: "start", residue: "guardian.pid", body: "0\n", later: "guardian.pid.json"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f, _ := legacyRuntimeFixture(t)
			if tc.command != "setup" {
				forbidSupervisorLaunch(t, f)
			}
			if tc.goHome {
				configLinkWrite(t, filepath.Join(f.physical, "claude-model-gateway", "bin", "model-gateway"), "Go image canary\n", 0o700)
			}
			if tc.register {
				f.legacyInstall(t, false)
			}
			if tc.later != "" {
				configLinkWrite(t, filepath.Join(f.gateway, tc.later), "{}\n", 0o600)
			}
			if tc.socket {
				leaveClosedLegacySocket(t, f.base, filepath.Join(f.gateway, tc.residue))
			} else if tc.residue != "" {
				configLinkWrite(t, filepath.Join(f.gateway, tc.residue), tc.body, 0o700)
			}
			if tc.live {
				// Wait for the private helper's listener and PID record before dispatch. Its
				// port is deliberately not the configured Go public, worker, or proxy port.
				child, _ := cliPhase4StartShimProc(t, f.base, f.gateway, "0", "", version.String())
				t.Cleanup(func() { assertLegacyProcessLive(t, child.pid, child.done) })
			}
			before := configLinkSnapshot(t, f.base)
			var code int
			var out, stderr string
			if tc.command == "setup" {
				var executableCalls int
				code, out, stderr, executableCalls = runSetupBeforeFetch(t, f)
				if executableCalls != 0 {
					t.Errorf("setup executable lookup calls = %d; want 0", executableCalls)
				}
			} else {
				code, out, stderr = f.run(t.Context(), tc.command)
			}
			var matched bool
			switch {
			case tc.badType:
				matched = strings.Contains(stderr, filepath.Join("model-gateway", "bin"))
			case tc.register:
				matched = stderr == legacyRefusalWithCause(linkedLegacyUserCause(f))
			case tc.live:
				matched = stderr == legacyRefusalWithCause(legacyRuntimeCause(f, "guardian.pid"))
			default:
				matched = stderr == legacyRefusalWithCause(legacyRuntimeCause(f, tc.residue))
			}
			if code != 1 || !matched {
				t.Errorf("%s = (%d, %q, %q); want legacy refusal or failed observation for unsafe bin", tc.command, code, out, stderr)
			}
			configLinkUnchanged(t, f.base, before)
			configLinkAbsent(t, f.serveInvocations())
		})
	}
}

func leaveClosedLegacySocket(t *testing.T, base, path string) {
	t.Helper()
	configLinkMkdir(t, filepath.Dir(path))
	// The trusted base guarantees this shorter path fits the native socket-address limit.
	// Moving the closed inode does not introduce a listener at the legacy path.
	short := filepath.Join(base, "gateway.sock")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", short)
	if err != nil {
		t.Fatal(err)
	}
	listener.(*net.UnixListener).SetUnlinkOnClose(false)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if conn, err := (&net.Dialer{}).DialContext(t.Context(), "unix", short); !errors.Is(err, syscall.ECONNREFUSED) {
		if conn != nil {
			_ = conn.Close()
		}
		t.Fatalf("dial closed fixture socket = %v; want connection refused", err)
	}
	if err := os.Rename(short, path); err != nil {
		t.Fatal(err)
	}
	if entry, err := os.Lstat(path); err != nil || entry.Mode()&os.ModeSocket == 0 {
		t.Fatalf("closed legacy socket entry = %v, %v", entry, err)
	}
}

func TestStartRefusesUnprovenListeners(t *testing.T) {
	tests := map[string]struct {
		occupied string
	}{
		"error: public port occupied without Go records": {occupied: "CODEX_GATEWAY_PORT"},
		"error: proxy port occupied without Go records":  {occupied: "CODEX_GATEWAY_PROXY_PORT"},
		"success: recorded Go on the public port":        {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f, state := legacyRuntimeFixture(t)
			// A retired Go executable alone is not evidence of a Node runtime.
			configLinkWrite(t, filepath.Join(f.gateway, "bin", "model-gateway"), "retired image\n", 0o700)
			if tc.occupied == "" {
				child, _ := cliPhase4StartShimProc(t, f.base, state, f.env["CODEX_GATEWAY_PORT"], "", version.String())
				before := configLinkSnapshot(t, f.gateway)
				code, out, stderr := f.run(t.Context(), "start")
				if code != 0 {
					t.Errorf("start = (%d, %q, %q); want the proven Go gateway retained", code, out, stderr)
				}
				assertLegacyProcessLive(t, child.pid, child.done)
				configLinkUnchanged(t, f.gateway, before)
				configLinkAbsent(t, f.serveInvocations())
				return
			}
			forbidSupervisorLaunch(t, f)
			var posts atomic.Int32
			endpoint := f.env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					posts.Add(1)
				}
				_, _ = io.WriteString(w, `{"ok":true}`)
			}))
			f.env[tc.occupied] = cliPhase4PortFromURL(t, endpoint)
			before := configLinkSnapshot(t, f.gateway)
			code, out, stderr := f.run(t.Context(), "start")
			port := f.env[tc.occupied]
			portToken := regexp.MustCompile(`(?:^|[ :])` + regexp.QuoteMeta(port) + `(?:\b|$)`)
			ownershipRefusal := strings.Contains(stderr, "could not confirm the owner") ||
				strings.Contains(stderr, "different install root") || strings.Contains(stderr, "unverified") ||
				strings.Contains(stderr, "unproven") || strings.Contains(stderr, "ownership") ||
				(strings.Contains(stderr, "refus") && strings.Contains(stderr, "occupied"))
			if code != 1 || !portToken.MatchString(stderr) || !ownershipRefusal || posts.Load() != 0 {
				t.Errorf("start = (%d, %q, %q), POSTs=%d; want refusal identifying occupied %s=%s", code, out, stderr, posts.Load(), tc.occupied, f.env[tc.occupied])
			}
			configLinkAbsent(t, filepath.Join(state, "logs", "guardian.log"))
			configLinkUnchanged(t, f.gateway, before)
			configLinkAbsent(t, f.serveInvocations())
		})
	}
}

func assertLegacyProcessLive(t *testing.T, pid int, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
		t.Errorf("legacy fixture process %d exited before cleanup", pid)
	default:
	}
	// Cleanup runs after testing cancels t.Context.
	if alive, err := procinfo.New(nil).Alive(context.WithoutCancel(t.Context()), pid); err != nil || !alive {
		t.Errorf("legacy fixture process %d alive=%t, err=%v", pid, alive, err)
	}
}

func TestStopDoesNotPublishNodeStopIntent(t *testing.T) {
	tests := map[string]struct{ node bool }{
		"error: conflicting legacy process": {node: true},
		"success: proven Go process stops":  {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f, state := legacyRuntimeFixture(t)
			root := state
			if tc.node {
				root = f.gateway
			}
			port := f.env["CODEX_GATEWAY_PORT"]
			var gets, posts atomic.Int32
			if tc.node {
				// The private public holder does not match the record at L. Observe both
				// proofs and shutdown requests, even if token checks would reject them.
				url := f.env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.Method {
					case http.MethodGet:
						gets.Add(1)
					case http.MethodPost:
						posts.Add(1)
					}
					w.WriteHeader(http.StatusNotFound)
				}))
				f.env["CODEX_GATEWAY_PORT"] = cliPhase4PortFromURL(t, url)
				port = "0"
				configLinkWrite(t, filepath.Join(state, "control-token"), strings.Repeat("a", 64)+"\n", 0o600)
			}
			child, _ := cliPhase4StartShimProc(t, f.base, root, port, "", version.String())
			before := configLinkSnapshot(t, f.physical)
			if tc.node {
				beforeState := configLinkSnapshot(t, state)
				code, out, stderr := f.run(t.Context(), "stop")
				want := legacyRefusalWithCause(legacyRuntimeCause(f, "guardian.pid"))
				if code != 1 || stderr != want || gets.Load() != 0 || posts.Load() != 0 {
					t.Errorf("stop = (%d, %q, %q), GETs=%d, POSTs=%d; want legacy refusal without control", code, out, stderr, gets.Load(), posts.Load())
				}
				assertLegacyProcessLive(t, child.pid, child.done)
				configLinkUnchanged(t, f.physical, before)
				configLinkUnchanged(t, state, beforeState)
				return
			}
			code, out, stderr := f.run(t.Context(), "stop")
			if code != 0 || !strings.Contains(out, "stopped") {
				t.Errorf("stop = (%d, %q, %q); want stopped", code, out, stderr)
			}
			// Cleanup has not closed stdin or signalled the helper. Its wait status must
			// prove it received the stop signal, not that cleanup or its deadline reaped it.
			watchdog, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			select {
			case <-child.done:
				err := child.join()
				exit, ok := errors.AsType[*exec.ExitError](err)
				if !ok || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					t.Errorf("Go helper exit = %v; want SIGTERM from stop", err)
				} else if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGTERM {
					t.Errorf("Go helper wait status = %v; want SIGTERM from stop", exit.Sys())
				}
			case <-watchdog.Done():
				t.Error("stop returned without ending the recorded Go helper")
			}
			if present, err := (lifecycle.Files{StateDir: state}).StopMarkerPresent(); err != nil || !present {
				t.Errorf("Go stop marker present = %v, %v; want present", present, err)
			}
			configLinkUnchanged(t, f.physical, before)
		})
	}
}

func TestReadinessDoesNotAcceptHealthyNode(t *testing.T) {
	tests := map[string]struct {
		event  string
		legacy bool
		code   int
	}{
		"error: prompt submit refuses before health": {event: "UserPromptSubmit", legacy: true, code: 2},
		"error: session start refuses before health": {event: "SessionStart", legacy: true, code: 1},
		"success: prompt submit accepts proven Go":   {event: "UserPromptSubmit"},
		"success: session start accepts proven Go":   {event: "SessionStart"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f, state := legacyRuntimeFixture(t)
			trace := filepath.Join(f.base, "health-requests")
			// The helper publishes its S guardian record and binds the exact private public
			// port before its handshake. Both controls exercise the actual owner check.
			child, _ := cliPhase4StartShimProc(t, f.base, state, f.env["CODEX_GATEWAY_PORT"], "", version.String(), trace)
			if tc.legacy {
				forbidSupervisorLaunch(t, f)
				configLinkWrite(t, filepath.Join(f.gateway, "bin", "claude-code-proxy"), configLinkProxy, 0o700)
			}
			before := configLinkSnapshot(t, f.base)
			var stderr bytes.Buffer
			input := fmt.Sprintf(`{"hook_event_name":%q,"cwd":%q}`, tc.event, f.project)
			code := cli.RunProcessContext(t.Context(), []string{"model-gateway", "readiness-gate"}, strings.NewReader(input), io.Discard, &stderr, f.process())
			if tc.legacy {
				want := legacyRefusalWithCause(legacyRuntimeCause(f, "bin/claude-code-proxy"))
				if code != tc.code || stderr.String() != want {
					t.Errorf("readiness = (%d, %q); want legacy refusal with exit %d", code, &stderr, tc.code)
				}
				configLinkAbsent(t, trace)
			} else {
				if code != 0 || stderr.Len() != 0 {
					t.Errorf("readiness = (%d, %q); want only the healthy fast path", code, &stderr)
				}
				configLinkBytes(t, trace, "health\n", 0o600)
				// Only the fixture request trace may change; compare the role trees
				// without the sandbox parent mtime affected by that trace.
				for _, path := range []string{f.physical, f.project, state} {
					roleBefore := make(map[string]configLinkTreeEntry)
					for name, entry := range before {
						if name == path || strings.HasPrefix(name, path+string(filepath.Separator)) {
							roleBefore[name] = entry
						}
					}
					configLinkUnchanged(t, path, roleBefore)
				}
			}
			if tc.legacy {
				configLinkUnchanged(t, f.base, before)
			}
			assertLegacyProcessLive(t, child.pid, child.done)
			configLinkAbsent(t, f.serveInvocations())
		})
	}
}
