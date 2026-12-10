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
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
)

// cmdStopProxyTMalformed is a proxy port no listener can have; only a launch needs the proxy port.
const cmdStopProxyTMalformed = "70000"

// cmdStopProxyTRun runs one lifecycle command against the row's root with a valid public port and a malformed proxy
// port, synchronously: a command that refuses the setting returns before any wait of its own.
func cmdStopProxyTRun(t *testing.T, r *cmdStopTRoot, command string) cmdStopTOutcome {
	t.Helper()
	env := map[string]string{
		"HOME":                     r.home,
		"MODEL_GATEWAY_STATE_DIR":  r.state,
		"CODEX_GATEWAY_PORT":       strconv.Itoa(r.port),
		"CODEX_GATEWAY_PROXY_PORT": cmdStopProxyTMalformed,
	}
	environ := make([]string, 0, len(env))
	for name, value := range env {
		environ = append(environ, name+"="+value)
	}
	// An absolute path to a file that does not exist: neither command may start it.
	executable := filepath.Join(r.home, "model-gateway")
	var stdout, stderr bytes.Buffer
	status := cli.RunProcessContext(t.Context(), []string{"model-gateway", command}, strings.NewReader(""), &stdout, &stderr, cli.Process{
		Lookup: func(key string) (string, bool) {
			v, ok := env[key]
			return v, ok
		},
		Environ:    func() []string { return environ },
		Home:       func() (string, error) { return r.home, nil },
		Cwd:        func() (string, error) { return r.home, nil },
		Executable: func() (string, error) { return executable, nil },
	})
	return cmdStopTOutcome{status: status, stdout: stdout.String(), stderr: stderr.String()}
}

func TestStopIgnoresMalformedProxyPort(t *testing.T) {
	tests := map[string]struct {
		hold bool
		run  func(t *testing.T, r *cmdStopTRoot)
	}{
		// Catches a stop that parses the proxy port: nothing is listening, so the stop must publish its marker and
		// report a complete stop instead of the port diagnostic.
		"success: stop with nothing running ignores the proxy port": {
			run: func(t *testing.T, r *cmdStopTRoot) {
				out := cmdStopProxyTRun(t, r, "stop")
				want := cmdStopTOutcome{stdout: "stopped\n"}
				if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(cmdStopTOutcome{})); diff != "" {
					t.Errorf("stop outcome mismatch (-want +got):\n%s", diff)
				}
				if !r.markerPresent() {
					t.Error("the stop marker is absent after a complete stop, want it published")
				}
			},
		},
		// Catches a stop that refuses before asking a proven Go supervisor to stop: the signed self-stop must be
		// requested exactly once. The stop action releases the port synchronously, so no timer decides the outcome.
		"success: stop of a proven Go supervisor ignores the proxy port": {
			hold: true,
			run: func(t *testing.T, r *cmdStopTRoot) {
				s := &cmdStopTSelfStop{onStop: r.release}
				s.serve(r, r.token())
				out := cmdStopProxyTRun(t, r, "stop")
				cmdStopTCheckUnconfirmed(t, s, out)
				if !r.markerPresent() {
					t.Error("the stop marker is absent after a proven self-stop, want it published before the request")
				}
			},
		},
		// Keeps the launch side strict: start still refuses the malformed proxy port with the port diagnostic and
		// publishes nothing.
		"error: start still refuses the malformed proxy port": {
			run: func(t *testing.T, r *cmdStopTRoot) {
				out := cmdStopProxyTRun(t, r, "start")
				want := cmdStopTOutcome{status: 1, stderr: "model-gateway: CODEX_GATEWAY_PROXY_PORT is not a valid port\n"}
				if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(cmdStopTOutcome{})); diff != "" {
					t.Errorf("start outcome mismatch (-want +got):\n%s", diff)
				}
				if r.markerPresent() {
					t.Error("start published a stop marker")
				}
				if got := r.events(); len(got) != 0 {
					t.Errorf("journal = %v after a refused start, want nothing", got)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t, cmdStopTNewRoot(t, tt.hold))
		})
	}
}
