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

package cli_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

func TestMain(m *testing.M) {
	venue.Require()
	if os.Getenv("PHASE4_SHIM_HELPER") == "1" || os.Getenv("CLI_CONTRACT_SHIM_HELPER") == "1" || slices.Equal(os.Args[1:], []string{"serve-shim"}) {
		sandboxOK := os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") != ""
		argsOK := slices.Equal(os.Args[1:], []string{"serve-shim"})
		switch {
		case argsOK && sandboxOK && os.Getenv("PHASE4_SHIM_HELPER") == "1":
			os.Exit(cliPhase4RunShimChild())
		case argsOK && sandboxOK && os.Getenv("CLI_CONTRACT_SHIM_HELPER") == "1":
			os.Exit(cliContractRunShimChild())
		default:
			fmt.Fprintf(os.Stderr, "cli test binary: refusing a serve-shim invocation with %d arguments\n", len(os.Args[1:]))
			os.Exit(2)
		}
	}
	// A supervisor that a test runs in a row process starts this binary as its worker, or asks it for its version.
	// An invocation is dedicated when it carries CLI_REAL_SERVE_WORKER or is exactly one of those two command lines.
	// A dedicated invocation reaches the production command only when it is exactly serve-worker or version and both
	// the sandbox guard and the dedicated key are set; any other dedicated invocation is refused, so that a child
	// never runs this package's tests instead. An ordinary test invocation carries neither and is left alone.
	_, dedicated := os.LookupEnv("CLI_REAL_SERVE_WORKER")
	command := slices.Equal(os.Args[1:], []string{"serve-worker"}) || slices.Equal(os.Args[1:], []string{"version"})
	if dedicated || command {
		if !command || os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") == "" || os.Getenv("CLI_REAL_SERVE_WORKER") == "" {
			fmt.Fprintf(os.Stderr, "cli test binary: refusing a dedicated invocation with %d arguments: a dedicated invocation is exactly serve-worker or version, with MODEL_GATEWAY_TEST_SANDBOX and CLI_REAL_SERVE_WORKER set\n", len(os.Args[1:]))
			os.Exit(2)
		}
		if os.Args[1] == "serve-worker" {
			// Only this dispatch gives the worker this retry count; its supervisor runs with another one.
			if err := os.Setenv(cliWTRetriesKey, strconv.Itoa(cliWTWorkerRetries)); err != nil {
				fmt.Fprintf(os.Stderr, "cli test binary: set %s: %v\n", cliWTRetriesKey, err)
				os.Exit(2)
			}
			cliWTSendImage()
		}
		// The production process of main.go, with its working directory resolved the same way.
		os.Exit(cli.RunProcess(os.Args, os.Stdin, os.Stdout, os.Stderr, cli.Process{
			Lookup: os.LookupEnv, Environ: os.Environ, Home: os.UserHomeDir, Executable: os.Executable, Exit: os.Exit,
			Cwd: func() (string, error) {
				dir, err := os.Getwd()
				if err != nil {
					return "", err
				}
				return filepath.EvalSymlinks(dir)
			},
		}))
	}
	os.Exit(m.Run())
}
