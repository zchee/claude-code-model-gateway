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

//go:build process && (linux || darwin)

package launch_test

import (
	"context"
	"os"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

func TestEnsureRecoveryFailureJournal(t *testing.T) {
	tests := map[string]struct {
		failure string
	}{
		"error: unsuccessful launch records started then failed without claiming readiness": {
			failure: "worker exited before becoming ready",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := startRecTNewWorld(t, true)
			const generation = "ensure-failed-launch"
			w.newGenFunc = func() string { return generation }
			w.spawnFunc = func(string, []string, string) (int, error) {
				files := lifecycle.Files{StateDir: w.state}
				if err := files.WriteStartupFailure(startRecTSpawnedPID, new(generation), tt.failure); err != nil {
					return 0, err
				}
				return startRecTSpawnedPID, nil
			}

			ctx, cancel := context.WithTimeout(t.Context(), startRecTWatchdog)
			defer cancel()
			got, err, ok := w.start(ctx, launch.StartRequest{Operation: "ensure"})
			if !ok {
				return
			}
			if err != nil {
				t.Fatalf("Start(ensure) error = %v; want a reported recovery failure", err)
			}
			if !got.RecoveryAttempted || got.OK || got.Reason != tt.failure {
				t.Errorf("Start(ensure) = %+v; want recovery attempted, not ready, reason %q", got, tt.failure)
			}

			pid := os.Getpid()
			wantEvents := []startRecTEvent{
				{Event: "ensure-recovery-started", Component: "ensure", PID: pid},
				{Event: "ensure-recovery-finished", Component: "ensure", PID: pid, Outcome: "failed"},
			}
			if diff := gocmp.Diff(wantEvents, w.events(), cmpopts.IgnoreFields(startRecTEvent{}, "StartedAt", "Signal", "Child")); diff != "" {
				t.Errorf("ensure lifecycle journal (-want +got):\n%s", diff)
			}
		})
	}
}
