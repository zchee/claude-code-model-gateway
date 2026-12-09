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
	"bytes"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"

	"go.uber.org/goleak"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

const (
	fixtureVersion = "1.2.3"
	workerStderr   = "fixture worker stderr"
	fixtureStop    = "{\"type\":\"fixture-shutdown\"}\n"
)

// ownedWorkerKey selects the fixture worker that takes its listener and drain channel from the supervisor. It is set
// only in the environment of a supervisor whose test expects that worker.
const ownedWorkerKey = "SERVESHIM_OWNED_FIXTURE_WORKER"

// verFirstTScriptGuard is the first statement after the shebang of every launcher script a test hands to Run as the
// worker executable. A supervisor may ask its worker executable for its version, by running it with the single
// argument version, before it launches it as a worker; the guard answers with fixtureVersion on one line and exit
// status 0, so that the question never runs the script's worker command, which starts this test binary under a test
// selector. An invocation whose first argument is not version runs the worker command as before.
const verFirstTScriptGuard = `[ "$1" = version ] && { echo ` + fixtureVersion + `; exit 0; }` + "\n"

func TestMain(m *testing.M) {
	venue.Require()
	// A copy of this binary installed as the proxy executable is the proxy stand-in; it never runs the tests.
	if hprTStandInInvoked() {
		hprTStandInMain()
	}
	// A supervisor whose worker executable is this test binary may ask it for its version, by running it with the
	// single argument version, before it launches it as a worker. That invocation never runs the package's tests:
	// without the sandbox guard it is refused with a nonzero status and runs nothing; under the guard it prints
	// fixtureVersion on one line and exits 0.
	if slices.Equal(os.Args[1:], []string{"version"}) {
		if os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") == "" {
			fmt.Fprintln(os.Stderr, "serveshim test binary: refusing the version invocation: MODEL_GATEWAY_TEST_SANDBOX is not set")
			os.Exit(2)
		}
		if _, err := fmt.Println(fixtureVersion); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	if slices.Equal(os.Args[1:], []string{"serve-worker"}) && os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") != "" {
		worker := ownedFixtureWorker
		if os.Getenv(realRecoveryWorkerKey) == "1" {
			worker = runRealRecoveryWorker
		}
		if err := worker(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	goleak.VerifyTestMain(m)
}

func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{"supervisor": func(t testing.TB, _ []string) {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		// On macOS the worker executable is a version-first launcher in the sandbox home, in front of the test binary.
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		exe = verFirst2TLauncher(t, home, exe)
		var output bytes.Buffer
		opts := serveshim.Options{
			Environment: os.Environ(), Home: os.UserHomeDir, Executable: exe, Version: fixtureVersion,
			Stdout: io.MultiWriter(os.Stdout, &output), Stderr: os.Stderr,
		}
		if err := serveshim.Run(t.Context(), opts); err != nil {
			t.Fatal(err)
		}
		if line, ok := strings.CutSuffix(output.String(), "\n"); !ok || strings.Contains(line, "\n") {
			t.Error("supervisor stdout must contain exactly one complete readiness line")
		}
	}, stopTHookedHelper: stopTHookedSupervisor, stopTJoinHelper: stopTJoinedStopHelper})
}
