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
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/launch"
)

func TestLinkedLaunchPreservesExplicitLogicalState(t *testing.T) {
	tests := map[string]struct{ resume bool }{
		"success: ordinary start passes the logical override": {},
		"success: resumed start passes the logical override":  {resume: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			f.env["MODEL_GATEWAY_STATE_DIR"] = f.logicalGoGateway()
			// Observe the environment in the launched child, not in its caller or
			// through a resolver that would silently derive the same default.
			configLinkWrite(t, f.source, "#!/bin/sh\nprintf '%s\\n' \"$1\" \"${MODEL_GATEWAY_STATE_DIR-unset}\"\n", 0o700)
			ctx, g, reaped := linkedFixtureLaunch(t, f)
			if _, err := g.Start(ctx, launch.StartRequest{ResumeIntent: tc.resume}); err != nil || *reaped != 1 {
				t.Fatalf("linked launch = %v, %d children; want one child", err, *reaped)
			}
			body, err := os.ReadFile(filepath.Join(g.StateDir, "logs", "guardian.log"))
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff("serve-shim\n"+f.logicalGoGateway()+"\n", string(body)); diff != "" {
				t.Errorf("child argv and state environment (-want +got):\n%s", diff)
			}
		})
	}
}
