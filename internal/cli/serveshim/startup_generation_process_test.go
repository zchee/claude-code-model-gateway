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
	"errors"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// stopTFreshGeneration is the form of a generation the supervisor chooses itself: 16 random bytes in lowercase hex.
var stopTFreshGeneration = regexp.MustCompile(`^[0-9a-f]{32}$`)

// stopTGuardianGeneration starts a supervisor with env, waits until it is ready and returns the generation its own pid
// record carries.
func stopTGuardianGeneration(t *testing.T, env map[string]string) string {
	t.Helper()
	s := stopTStartOwned(t, env, serveshim.Hooks{})
	if !stopTReady(t, s) {
		t.FailNow()
	}
	record, err := procinfo.ReadRecord(s.state, "guardian")
	if err != nil {
		t.Fatalf("read the supervisor's pid record: %v", err)
	}
	return record.Generation
}

// TestStartupGenerationChosenOnce checks the one startup generation a supervisor chooses before it binds: a supplied
// MODEL_GATEWAY_STARTUP_GENERATION is the one its pid record carries; an empty or absent setting gets a fresh
// generation, a different one for each supervisor; and a supplied value that is not valid UTF-8 ends Run with its own
// message before the bind, which a port held by the test would fail, and before the publication of the pid record. Whether the identity proof carries the same value is
// decided by the control route's test, which compares an independently verified proof with the record.
func TestStartupGenerationChosenOnce(t *testing.T) {
	const invalidText = "model-gateway: MODEL_GATEWAY_STARTUP_GENERATION is not valid UTF-8"
	fresh := func(env map[string]string) func(t *testing.T) {
		return func(t *testing.T) {
			first, second := stopTGuardianGeneration(t, env), stopTGuardianGeneration(t, env)
			for _, g := range []string{first, second} {
				if !stopTFreshGeneration.MatchString(g) {
					t.Errorf("the supervisor's pid record carries the generation %q; want 32 lowercase hex characters", g)
				}
			}
			if first == second {
				t.Errorf("two supervisors chose the same generation %q; want a fresh one each", first)
			}
		}
	}
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: a supplied generation is the guardian's": {func(t *testing.T) {
			if diff := gocmp.Diff("supplied-generation", stopTGuardianGeneration(t, map[string]string{"MODEL_GATEWAY_STARTUP_GENERATION": "supplied-generation"})); diff != "" {
				t.Errorf("generation of the supervisor's pid record (-want +got):\n%s", diff)
			}
		}},
		"success: an empty setting gets a fresh generation":  {fresh(map[string]string{"MODEL_GATEWAY_STARTUP_GENERATION": ""})},
		"success: an absent setting gets a fresh generation": {fresh(nil)},
		"error: a supplied generation that is not valid UTF-8 ends Run before the bind and the guardian publication": {func(t *testing.T) {
			// The public port asked for is held by the test: a Run that binds before it judges the generation fails on
			// the bind instead, with another error.
			var lc net.ListenConfig
			held, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = held.Close() })
			port := strconv.Itoa(held.Addr().(*net.TCPAddr).Port)
			// The harness seeds the control token; it is removed before Run, so that a token found afterwards is the one
			// this run created before it refused the generation.
			env := map[string]string{"MODEL_GATEWAY_STARTUP_GENERATION": "gen-\xff\xfe", "CODEX_GATEWAY_PORT": port}
			s := stopTStartOwned(t, env, serveshim.Hooks{}, func(state string) {
				if err := os.Remove(filepath.Join(state, "control-token")); err != nil {
					t.Fatal(err)
				}
			})
			// A watchdog only: a supervisor that serves despite the value is stopped by the harness's cleanup.
			if _, ok := stopTAwait(t, (<-chan struct{})(s.done), stopTBound, "the return of Run after a supplied generation that is not valid UTF-8"); !ok {
				t.FailNow()
			}
			got := ""
			if s.result != nil {
				got = s.result.Error()
			}
			if diff := gocmp.Diff(invalidText, got); diff != "" {
				t.Errorf("Run's result (-want +got):\n%s", diff)
			}
			// Run has returned and closed its stdout; once the reader is done, a readiness line would be in ready.
			s.watched.Wait()
			select {
			case port := <-s.ready:
				t.Errorf("the supervisor announced readiness on port %d; want none", port)
			default:
			}
			for _, name := range []string{"guardian.pid.json", "guardian.pid"} {
				if _, err := os.Lstat(filepath.Join(s.state, name)); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s after the refusal: %v; want it absent", name, err)
				}
			}
			if info, err := os.Lstat(filepath.Join(s.state, "control-token")); err != nil || !info.Mode().IsRegular() {
				t.Errorf("control-token after the refusal: %v, %v; want the regular file this run created before it chose the generation", info, err)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}
