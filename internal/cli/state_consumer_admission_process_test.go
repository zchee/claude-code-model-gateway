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
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
)

func TestStateConsumersRejectLegacyOverride(t *testing.T) {
	tests := map[string]struct {
		args     []string
		event    string
		disabled bool
	}{
		"error: setup":                      {args: []string{"setup"}},
		"error: ensure":                     {args: []string{"ensure"}},
		"error: quiet ensure":               {args: []string{"ensure", "--quiet"}},
		"error: disabled ensure":            {args: []string{"ensure", "--quiet"}, disabled: true},
		"error: login":                      {args: []string{"login", "--device"}},
		"error: start":                      {args: []string{"start"}},
		"error: stop":                       {args: []string{"stop"}},
		"error: recover":                    {args: []string{"recover"}},
		"error: disabled recover":           {args: []string{"recover"}, disabled: true},
		"error: SessionStart readiness":     {args: []string{"readiness-gate"}, event: "SessionStart"},
		"error: prompt readiness":           {args: []string{"readiness-gate"}, event: "UserPromptSubmit"},
		"error: disabled session readiness": {args: []string{"readiness-gate"}, event: "SessionStart", disabled: true},
		"error: disabled prompt readiness":  {args: []string{"readiness-gate"}, event: "UserPromptSubmit", disabled: true},
		"error: direct supervisor":          {args: []string{"serve-shim"}},
		"error: direct worker":              {args: []string{"serve-worker"}},
		"error: status":                     {args: []string{"status", "--json"}},
		"error: doctor":                     {args: []string{"doctor"}},
		"error: catalog inspection":         {args: []string{"catalog", "--json"}},
		"error: catalog refresh":            {args: []string{"catalog", "--refresh"}},
		"error: pin inspection":             {args: []string{"pin"}},
		"error: pin write":                  {args: []string{"pin", "--opus", "fixture-new-opus"}},
		"error: context-window inspection":  {args: []string{"context-window"}},
		"error: context-window write":       {args: []string{"context-window", "--codex", "200000"}},
		"error: env inspection":             {args: []string{"env"}},
		"error: env project write":          {args: []string{"env", "--write-project"}},
		"error: env user write":             {args: []string{"env", "--write-user"}},
		"error: env removal":                {args: []string{"env", "--remove"}},
		"error: session-start publisher":    {args: []string{"hook", "session-start"}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			var network, effects, reads, policy atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				network.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			t.Cleanup(server.Close)
			port := strconv.Itoa(server.Listener.Addr().(*net.TCPAddr).Port)
			settings := fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q}}`, server.URL)
			if tc.disabled {
				settings = stateAdmissionDisabled
			}
			f.projectSettings(t, settings)
			stateAdmissionWrite(t, filepath.Join(f.legacy, "bin", "claude-code-proxy"), "#!/bin/sh\nprintf 'unexpected login child\\n'\nexit 37\n", 0o700)
			before := stateAdmissionSnapshot(t, f.base)
			input := strings.NewReader("")
			if tc.event != "" {
				input.Reset(fmt.Sprintf(`{"hook_event_name":%q,"cwd":%q}`, tc.event, f.project))
			}
			p := f.process()
			p.Lookup = func(key string) (string, bool) {
				switch key {
				case stateAdmissionKey:
					// The input must have been consumed before the override can affect the event-specific exit.
					if reads.Add(1) == 1 && tc.event != "" && input.Len() != 0 {
						t.Error("readiness read the state override before reading its hook input")
					}
					return f.legacy, true
				case "CODEX_GATEWAY_PORT":
					if tc.event != "" {
						policy.Add(1)
					}
					return port, true
				case "CODEX_GATEWAY_WORKER_PORT", "CODEX_GATEWAY_PROXY_PORT":
					return port, true
				case "ANTHROPIC_BASE_URL":
					if tc.event != "" {
						policy.Add(1)
					}
					return server.URL, true
				case "CLAUDE_PLUGIN_ROOT":
					if tc.args[0] == "hook" {
						effects.Add(1)
					}
				}
				return "", false
			}
			p.Executable = func() (string, error) {
				effects.Add(1)
				return "", errors.New("unexpected executable lookup in refused command")
			}
			p.Environ = func() []string {
				effects.Add(1)
				return []string{stateAdmissionKey + "=" + f.legacy}
			}
			p.Exit = func(int) { effects.Add(1) }

			got := runStateConsumer(t.Context(), tc.args, input, p)
			want := stateConsumerResult{status: 1, stderr: stateAdmissionMessage}
			if tc.event == "UserPromptSubmit" {
				want.status = 2
			}
			if diff := gocmp.Diff(want, got, gocmp.AllowUnexported(stateConsumerResult{})); diff != "" {
				t.Errorf("command result (-want +got):\n%s", diff)
			}
			if reads.Load() != 1 || effects.Load() != 0 || network.Load() != 0 || policy.Load() != 0 {
				t.Errorf("override reads = %d, effect callbacks = %d, requests = %d, readiness policy lookups = %d; want 1, 0, 0, 0", reads.Load(), effects.Load(), network.Load(), policy.Load())
			}
			if diff := gocmp.Diff(before, stateAdmissionSnapshot(t, f.base)); diff != "" {
				t.Errorf("fixture changed (-before +after):\n%s", diff)
			}
		})
	}
}

func TestServicesUseAdmittedState(t *testing.T) {
	tests := map[string]struct{ command string }{
		"error: supervisor uses admitted state for control token": {command: "serve-shim"},
		"error: worker uses admitted state for control token":     {command: "serve-worker"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			for _, state := range []string{f.legacy, f.goHome, f.state} {
				// Whichever root is selected, the directory at the token pathname forces an error before a bind.
				shadowPathMkdir(t, filepath.Join(state, "control-token"))
				shadowPathMkdir(t, filepath.Join(state, "logs"))
			}
			before := stateAdmissionSnapshot(t, f.base)
			publicPort := strconv.Itoa(reserveContractPort(t))
			workerPort := strconv.Itoa(reserveContractPort(t))
			proxyPort := strconv.Itoa(reserveContractPort(t))
			p := f.process()
			var reads atomic.Int32
			p.Lookup = func(key string) (string, bool) {
				switch key {
				case stateAdmissionKey:
					if reads.Add(1) == 1 {
						return f.state, true
					}
					return f.legacy, true
				case "CODEX_GATEWAY_PORT":
					return publicPort, true
				case "CODEX_GATEWAY_WORKER_PORT":
					return workerPort, true
				case "CODEX_GATEWAY_PROXY_PORT":
					return proxyPort, true
				}
				return "", false
			}
			p.Environ = func() []string {
				return []string{
					stateAdmissionKey + "=" + f.legacy,
					"CODEX_GATEWAY_PORT=" + publicPort,
					"CODEX_GATEWAY_WORKER_PORT=" + workerPort,
					"CODEX_GATEWAY_PROXY_PORT=" + proxyPort,
				}
			}
			p.Executable = func() (string, error) { return filepath.Join(f.base, "no-worker"), nil }
			p.Exit = func(status int) { t.Errorf("worker requested process exit %d", status) }
			got := runStateConsumer(t.Context(), []string{tc.command}, strings.NewReader(""), p)
			cause := &fs.PathError{Op: "read", Path: filepath.Join(f.state, "control-token"), Err: syscall.EISDIR}
			if got.status != 1 || got.stdout != "" || !strings.Contains(got.stderr, cause.Error()) || reads.Load() != 1 {
				t.Errorf("result = %+v, override reads = %d; want one lookup and startup refused at %v", got, reads.Load(), cause)
			}
			if diff := gocmp.Diff(before, stateAdmissionSnapshot(t, f.base)); diff != "" {
				t.Errorf("fixture changed (-before +after):\n%s", diff)
			}
		})
	}
}

func TestStateAdmissionPrecedesSettingsRead(t *testing.T) {
	tests := map[string]struct {
		args  []string
		event string
	}{
		"success: ensure sees settings disabled during admission":    {args: []string{"ensure", "--quiet"}},
		"success: readiness sees settings disabled during admission": {args: []string{"readiness-gate"}, event: "UserPromptSubmit"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			t.Cleanup(srv.Close)
			port := strconv.Itoa(srv.Listener.Addr().(*net.TCPAddr).Port)
			settings := `{"env":{"ANTHROPIC_BASE_URL":%q},"enabledPlugins":{"model-gateway@claude-model-gateway":%t}}`
			f.projectSettings(t, fmt.Sprintf(settings, srv.URL, true))
			// A stale enabled decision cannot reach ensure's startup; readiness recovery has an executable poison too.
			stateAdmissionWrite(t, filepath.Join(f.state, "intentionally-stopped.json"), `{}`, 0o600)
			wantTree := stateAdmissionSnapshot(t, f.base)
			settingsKey := filepath.Join("p", ".claude", "settings.local.json")
			disabled := fmt.Sprintf(settings, srv.URL, false)
			wantTree[settingsKey] = stateAdmissionEntry{Mode: wantTree[settingsKey].Mode, Data: disabled}
			p := f.process()
			reads := 0
			p.Lookup = func(key string) (string, bool) {
				switch key {
				case stateAdmissionKey:
					reads++
					if reads == 1 {
						// Commit the only fixture mutation synchronously, before the command obtains admitted S.
						f.projectSettings(t, disabled)
					}
					return f.state, true
				case "CODEX_GATEWAY_PORT", "CODEX_GATEWAY_WORKER_PORT", "CODEX_GATEWAY_PROXY_PORT":
					return port, true
				}
				return "", false
			}
			p.Executable = func() (string, error) {
				t.Error("disabled command reached recovery")
				return "", errors.New("fixture stopped before launch")
			}
			input := strings.NewReader("")
			if tc.event != "" {
				input.Reset(fmt.Sprintf(`{"hook_event_name":%q,"cwd":%q}`, tc.event, f.project))
			}
			got := runStateConsumer(t.Context(), tc.args, input, p)
			want := stateConsumerResult{stderr: stateAdmissionDisabledNotice}
			if diff := gocmp.Diff(want, got, gocmp.AllowUnexported(stateConsumerResult{})); diff != "" {
				t.Errorf("command result (-want +got):\n%s", diff)
			}
			if reads != 1 || requests.Load() != 0 {
				t.Errorf("override reads = %d, endpoint requests = %d; want 1, 0", reads, requests.Load())
			}
			if diff := gocmp.Diff(wantTree, stateAdmissionSnapshot(t, f.base)); diff != "" {
				t.Errorf("changes beyond fixture-owned settings edit (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReadinessAdmissionUsesHookWorkingDirectory(t *testing.T) {
	tests := map[string]struct {
		legacyIsHookCwd bool
		status          int
		stderr          string
	}{
		"error: hook cwd resolves relative override to legacy": {legacyIsHookCwd: true, status: 2, stderr: stateAdmissionMessage},
		"success: inherited cwd is not the override base":      {stderr: stateAdmissionDisabledNotice},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			configDir := filepath.Dir(f.legacy)
			f.projectSettings(t, stateAdmissionDisabled)
			stateAdmissionWrite(t, filepath.Join(configDir, ".claude", "settings.local.json"), stateAdmissionDisabled, 0o600)
			inherited, hookCwd := configDir, f.project
			if tc.legacyIsHookCwd {
				inherited, hookCwd = hookCwd, inherited
			}
			before := stateAdmissionSnapshot(t, f.base)
			p := f.process()
			p.Cwd = func() (string, error) { return inherited, nil }
			input := strings.NewReader(fmt.Sprintf(`{"hook_event_name":"UserPromptSubmit","cwd":%q}`, hookCwd))
			reads, policy := 0, 0
			p.Lookup = func(key string) (string, bool) {
				switch key {
				case "CODEX_GATEWAY_PORT":
					policy++
					return "0", true
				case "ANTHROPIC_BASE_URL":
					policy++
					return "http://127.0.0.1:0", true
				case stateAdmissionKey:
					reads++
					if input.Len() != 0 {
						t.Error("state override was read before the hook input")
					}
					// The same relative spelling names legacy from only one of the two working directories.
					return "model-gateway", true
				}
				return "", false
			}
			got := runStateConsumer(t.Context(), []string{"readiness-gate"}, input, p)
			if got.status != tc.status || got.stdout != "" || got.stderr != tc.stderr || reads != 1 {
				t.Errorf("result = %+v with %d override reads; want exit %d, no stdout, stderr %q, and one read", got, reads, tc.status, tc.stderr)
			}
			if tc.legacyIsHookCwd && policy != 0 {
				t.Errorf("readiness policy lookups on reserved state = %d, want 0", policy)
			}
			if diff := gocmp.Diff(before, stateAdmissionSnapshot(t, f.base)); diff != "" {
				t.Errorf("fixture changed (-before +after):\n%s", diff)
			}
		})
	}
}

func TestReadinessRepairKeepsAdmittedState(t *testing.T) {
	tests := map[string]struct{ nonclean bool }{
		"success: repair records the hook project in admitted state": {},
		"success: repair keeps the normalized override":              {nonclean: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			publicPort := strconv.Itoa(reserveContractPort(t))
			workerPort := strconv.Itoa(reserveContractPort(t))
			proxyPort := strconv.Itoa(reserveContractPort(t))
			f.projectSettings(t, fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q}}`, "http://127.0.0.1:"+publicPort))
			stateAdmissionWrite(t, filepath.Join(f.state, "intentionally-stopped.json"), `{}`, 0o600)
			raw := f.state
			if tc.nonclean {
				// The raw spelling reaches a different, also allowed directory before lexical normalization.
				branch, decoy := filepath.Join(f.home, "branch"), filepath.Join(f.home, "s")
				shadowPathMkdir(t, branch)
				stateAdmissionWrite(t, filepath.Join(decoy, "sentinel"), "raw state", 0o600)
				shadowPathLink(t, branch, filepath.Join(f.base, "detour"))
				raw = f.base + "/detour/../s"
				if got, want := stateAdmissionStat(t, raw), stateAdmissionStat(t, decoy); !os.SameFile(got, want) {
					t.Fatalf("fixture %q did not resolve to %q", raw, decoy)
				}
			}
			before := stateAdmissionSnapshot(t, f.base)
			p := f.process()
			p.Cwd = func() (string, error) { return f.home, nil }
			reads, recovery := 0, 0
			changing := f.changingLookup(&reads)
			p.Lookup = func(key string) (string, bool) {
				switch key {
				case "CODEX_GATEWAY_PORT":
					return publicPort, true
				case "CODEX_GATEWAY_WORKER_PORT":
					return workerPort, true
				case "CODEX_GATEWAY_PROXY_PORT":
					return proxyPort, true
				}
				value, ok := changing(key)
				if ok && reads == 1 {
					return raw, true
				}
				return value, ok
			}
			registry := filepath.Join("s", "wired-projects.json")
			wantRegistry := map[string][]string{"projects": {f.project}}
			checkRegistry := func(when string, data []byte) {
				var got map[string][]string
				if err := json.Unmarshal(data, &got); err != nil {
					t.Errorf("decode admitted registry %s: %v", when, err)
					return
				}
				if diff := gocmp.Diff(wantRegistry, got); diff != "" {
					t.Errorf("admitted registry %s (-want +got):\n%s", when, diff)
				}
			}
			p.Executable = func() (string, error) {
				recovery++
				// Recovery must see the committed repair, not just call it before returning.
				data, err := os.ReadFile(filepath.Join(f.base, registry))
				if err != nil {
					t.Errorf("read admitted registry at recovery entry: %v", err)
				} else {
					checkRegistry("at recovery entry", data)
				}
				// Stop before the recover path could launch a process.
				return "", errors.New("fixture stopped before launch")
			}
			input := strings.NewReader(fmt.Sprintf(`{"hook_event_name":"UserPromptSubmit","cwd":%q}`, f.project))
			got := runStateConsumer(t.Context(), []string{"readiness-gate"}, input, p)
			if got.status != 2 || got.stdout != "" || !strings.Contains(got.stderr, "fixture stopped before launch") || reads != 1 || recovery != 1 {
				t.Errorf("result = %+v, override reads = %d, recovery calls = %d; want controlled recovery refusal and one of each", got, reads, recovery)
			}
			after := stateAdmissionSnapshot(t, f.base)
			checkRegistry("after return", []byte(after[registry].Data))
			delete(after, registry)
			if diff := gocmp.Diff(before, after); diff != "" {
				t.Errorf("changes outside the admitted registry (-before +after):\n%s", diff)
			}
		})
	}
}

func TestStateConsumersKeepAdmittedState(t *testing.T) {
	tests := map[string]struct {
		args      []string
		wantLine  string
		wantWrite int
	}{
		"success: context-window reads admitted file": {
			args:     []string{"context-window"},
			wantLine: "context window codex: 200000 cap [saved]; compacts past 115000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double",
		},
		"success: context-window writes admitted file": {args: []string{"context-window", "--codex", "270000"}, wantWrite: 270000},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			for dir, data := range map[string]string{f.legacy: `{"codex":210000}`, f.goHome: `{"codex":220000}`, f.state: `{"codex":200000}`} {
				stateAdmissionWrite(t, filepath.Join(dir, "context-window.json"), data, 0o600)
			}
			before := stateAdmissionSnapshot(t, f.base)
			p := f.process()
			reads := 0
			p.Lookup = f.changingLookup(&reads)
			got := runStateConsumer(t.Context(), tc.args, strings.NewReader(""), p)
			if got.status != 0 || got.stderr != "" || reads != 1 {
				t.Errorf("result = %+v with %d override reads; want success, empty stderr and one read", got, reads)
			}
			after := stateAdmissionSnapshot(t, f.base)
			wantLine := tc.wantLine
			if tc.wantWrite != 0 {
				path := filepath.Join(f.state, "context-window.json")
				wantLine = "saved context windows to " + path
				rel, err := filepath.Rel(f.base, path)
				if err != nil {
					t.Fatal(err)
				}
				var window map[string]int
				if err := json.Unmarshal([]byte(after[rel].Data), &window); err != nil {
					t.Errorf("decode admitted window file %s: %v", path, err)
				} else if diff := gocmp.Diff(map[string]int{"codex": tc.wantWrite}, window); diff != "" {
					t.Errorf("admitted window (-want +got):\n%s", diff)
				}
				delete(before, rel)
				delete(after, rel)
			}
			if !slices.Contains(strings.Split(got.stdout, "\n"), wantLine) {
				t.Errorf("stdout %q lacks exact line %q", got.stdout, wantLine)
			}
			if diff := gocmp.Diff(before, after); diff != "" {
				t.Errorf("unexpected fixture changes (-before +after):\n%s", diff)
			}
		})
	}
}

func TestLoginPassesAdmittedStateToProxy(t *testing.T) {
	tests := map[string]struct{ convenience bool }{
		"success: injected process environment": {},
		"success: lookup-only convenience run":  {convenience: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			// The exit code skips post-login health sampling. Distinct scripts and an environment echo prove which
			// file the command ran and what state its child actually saw, even when enumeration reports legacy.
			for dir, label := range map[string]string{f.legacy: "legacy", f.goHome: "default", f.state: "admitted"} {
				script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' %s \"$MODEL_GATEWAY_STATE_DIR\" \"$1 $2 $3\" \"$CODEX_GATEWAY_REQUEST_LOG_PATH\"\nexit 37\n", label)
				stateAdmissionWrite(t, filepath.Join(dir, "bin", "claude-code-proxy"), script, 0o700)
			}
			before := stateAdmissionSnapshot(t, f.base)
			reads := 0
			p := f.process()
			lookup := f.changingLookup(&reads)
			requestLog := filepath.Join(f.base, "custom-requests.jsonl")
			p.Lookup = func(key string) (string, bool) {
				if key == "CODEX_GATEWAY_REQUEST_LOG_PATH" {
					return requestLog, true
				}
				return lookup(key)
			}
			p.Environ = func() []string {
				return []string{"CODEX_GATEWAY_REQUEST_LOG_PATH=" + requestLog, stateAdmissionKey + "=" + f.legacy}
			}
			args := []string{"login", "--device"}
			var got stateConsumerResult
			if tc.convenience {
				var stdout, stderr bytes.Buffer
				status := cli.Run(slices.Concat([]string{"model-gateway"}, args), strings.NewReader(""), &stdout, &stderr, p.Lookup, p.Home)
				got = stateConsumerResult{status, stdout.String(), stderr.String()}
			} else {
				got = runStateConsumer(t.Context(), args, strings.NewReader(""), p)
			}
			want := stateConsumerResult{status: 37, stdout: "admitted\n" + f.state + "\ncodex auth device\n" + requestLog + "\n"}
			if diff := gocmp.Diff(want, got, gocmp.AllowUnexported(stateConsumerResult{})); diff != "" {
				t.Errorf("proxy result (-want +got):\n%s", diff)
			}
			if reads != 1 {
				t.Errorf("raw override reads = %d, want 1", reads)
			}
			if diff := gocmp.Diff(before, stateAdmissionSnapshot(t, f.base)); diff != "" {
				t.Errorf("fixture changed (-before +after):\n%s", diff)
			}
		})
	}
}

func TestModelsDoesNotConsultStateOverride(t *testing.T) {
	tests := map[string]struct{ jsonFlag bool }{
		"success: listing with reserved override":      {},
		"success: JSON listing with reserved override": {jsonFlag: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != "/v1/models" {
					t.Errorf("request = %s %s, want GET /v1/models", r.Method, r.URL.Path)
				}
				_, _ = io.WriteString(w, `{"data":[{"id":"fixture-model"}]}`)
			}))
			t.Cleanup(srv.Close)
			before := stateAdmissionSnapshot(t, f.base)
			p := f.process()
			reads := 0
			p.Lookup = func(key string) (string, bool) {
				switch key {
				case stateAdmissionKey:
					reads++
					return f.legacy, true
				case "CODEX_GATEWAY_WORKER_PORT":
					return strconv.Itoa(srv.Listener.Addr().(*net.TCPAddr).Port), true
				}
				return "", false
			}
			args := []string{"models"}
			if tc.jsonFlag {
				args = append(args, "--json")
			}
			got := runStateConsumer(t.Context(), args, strings.NewReader(""), p)
			output, other := got.stdout, got.stderr
			if tc.jsonFlag {
				output, other = other, output
			}
			if got.status != 0 || other != "" || reads != 0 || requests.Load() != 1 {
				t.Errorf("result = %+v, raw override reads = %d, requests = %d; want success, other stream empty, zero reads, one request", got, reads, requests.Load())
			}
			var listing map[string][]map[string]string
			want := map[string][]map[string]string{"data": {{"id": "fixture-model"}}}
			if err := json.Unmarshal([]byte(output), &listing); err != nil {
				t.Errorf("decode listing from selected stream: %v", err)
			} else if diff := gocmp.Diff(want, listing); diff != "" {
				t.Errorf("models listing (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(before, stateAdmissionSnapshot(t, f.base)); diff != "" {
				t.Errorf("fixture changed (-before +after):\n%s", diff)
			}
		})
	}
}

type stateConsumerFixture struct {
	base, home, project, legacy, goHome, state string
}

func newStateConsumerFixture(t *testing.T) stateConsumerFixture {
	t.Helper()
	f := stateConsumerFixture{base: shadowTrustedFixtureBase(t)}
	f.home, f.project, f.state = filepath.Join(f.base, "h"), filepath.Join(f.base, "p"), filepath.Join(f.base, "s")
	c := filepath.Join(f.home, ".claude")
	f.legacy, f.goHome = filepath.Join(c, "model-gateway"), filepath.Join(c, "claude-model-gateway")
	for _, dir := range []string{f.legacy, f.goHome, f.state} {
		stateAdmissionWrite(t, filepath.Join(dir, "sentinel"), filepath.Base(dir), 0o600)
	}
	stateAdmissionWrite(t, filepath.Join(c, "settings.json"), `{"statusLine":{"type":"command","command":"user-status"}}`, 0o600)
	f.projectSettings(t, `{}`)
	return f
}

func (f stateConsumerFixture) process() cli.Process {
	return cli.Process{
		Home: func() (string, error) { return f.home, nil },
		Cwd:  func() (string, error) { return f.project, nil },
	}
}

func (f stateConsumerFixture) projectSettings(t *testing.T, settings string) {
	t.Helper()
	stateAdmissionWrite(t, filepath.Join(f.project, ".claude", "settings.local.json"), settings, 0o600)
}

func (f stateConsumerFixture) changingLookup(reads *int) func(string) (string, bool) {
	return func(key string) (string, bool) {
		if key != stateAdmissionKey {
			return "", false
		}
		// Make any second operator lookup disagree with the admitted value without a filesystem race.
		*reads++
		if *reads == 1 {
			return f.state, true
		}
		return f.legacy, true
	}
}

type stateConsumerResult struct {
	status         int
	stdout, stderr string
}

func runStateConsumer(ctx context.Context, args []string, input io.Reader, p cli.Process) stateConsumerResult {
	var stdout, stderr bytes.Buffer
	status := cli.RunProcessContext(ctx, slices.Concat([]string{"model-gateway"}, args), input, &stdout, &stderr, p)
	return stateConsumerResult{status, stdout.String(), stderr.String()}
}
