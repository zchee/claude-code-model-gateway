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

package gatewaytest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestFixtureProcessGroupObservationDiagnostic(t *testing.T) {
	injected := errors.New("injected exit observation failure")
	observe := func(pid int) error {
		if err := observeChildExit(pid); err != nil {
			return err
		}
		return injected
	}
	tests := map[string]struct{ exitCode int }{
		"success: exit zero stays successful":   {exitCode: 0},
		"error: exit seven retains both causes": {exitCode: 7},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "fixture")
			if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit "+strconv.Itoa(tt.exitCode)+"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), fixtureTimeout)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin)
			cmd.Dir = dir
			cmd.Env = []string{}

			res := runCommandWithProcessGroupObserving(ctx, cmd, observe)
			if !res.started {
				t.Fatalf("start fixture: %v", res.err)
			}
			if !errors.Is(res.observationErr, injected) {
				t.Fatalf("observation error = %v, want injected cause", res.observationErr)
			}
			// The diagnostic names the child, so a failure in a log can be tied to one process.
			wantText := fmt.Sprintf("observe child %d exit: %v", cmd.Process.Pid, injected)
			if diff := gocmp.Diff(wantText, res.observationErr.Error()); diff != "" {
				t.Errorf("observation diagnostic mismatch (-want +got):\n%s", diff)
			}
			mapped := fixtureWaitError(ctx, res)
			if tt.exitCode == 0 {
				if mapped != nil {
					t.Errorf("fixture error = %v, want nil", mapped)
				}
				return
			}
			if !errors.Is(mapped, injected) {
				t.Errorf("fixture error = %v, want injected cause", mapped)
			}
			exit, ok := errors.AsType[*exec.ExitError](mapped)
			if !ok {
				t.Fatalf("fixture error = %v, want an exit error", mapped)
			}
			if diff := gocmp.Diff(tt.exitCode, exit.ExitCode()); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
