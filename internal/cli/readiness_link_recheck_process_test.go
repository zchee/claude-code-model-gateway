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
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/readinessgate"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

// TestReadinessRefusesConfigRetargetBeforeRepair retargets the supported configuration link to another trusted,
// clean directory while the readiness gate reads health, after the gate admitted the original binding. A gate
// that takes a fresh observation before repair accepts the new directory and repairs and recovers there.
func TestReadinessRefusesConfigRetargetBeforeRepair(t *testing.T) {
	tests := map[string]struct {
		event       string
		change      bool
		wantCode    int
		wantEffects int
	}{
		"error: prompt refuses the new binding before repair":  {event: "UserPromptSubmit", change: true, wantCode: 2},
		"error: startup refuses the new binding before repair": {event: "SessionStart", change: true, wantCode: 1},
		"success: prompt repairs the admitted binding":         {event: "UserPromptSubmit", wantEffects: 1},
		"success: startup repairs the admitted binding":        {event: "SessionStart", wantEffects: 1},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			other := filepath.Join(f.base, "other")
			configLinkMkdir(t, f.physicalGoGateway(), filepath.Join(other, paths.GoGatewayDirName))
			configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
			admittedBefore := configLinkSnapshot(t, f.physical)
			otherBefore := configLinkSnapshot(t, other)
			projectBefore := configLinkSnapshot(t, f.project)
			var stderr bytes.Buffer
			call := f.call(io.Discard, &stderr)
			call.ReadInput = func(context.Context) ([]byte, error) {
				return fmt.Appendf(nil, `{"hook_event_name":%q,"cwd":%q}`, tc.event, f.project), nil
			}
			health, repairs, recoveries := 0, 0, 0
			var fixtureErr error
			ctx := readinessgate.WithLifecycle(t.Context(), readinessgate.Lifecycle{
				ReadHealth: func(context.Context, int) (*shimstate.Health, error) {
					health++
					if tc.change && health == 1 {
						// Same relative spelling as the fixture's own link, so the new target passes every trust
						// check and only the changed identity can refuse it.
						tmp := filepath.Join(f.home, "replacement")
						fixtureErr = errors.Join(os.Symlink("../other", tmp), os.Rename(tmp, f.config))
					}
					return &shimstate.Health{OK: false}, nil
				},
				Repair: func(context.Context, wiring.Store, func(string)) error {
					repairs++
					return nil
				},
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					recoveries++
					return launch.Outcome{OK: true}, nil
				},
			})
			code := readinessgate.Run(ctx, call)
			if fixtureErr != nil {
				t.Fatalf("retarget the configuration link: %v", fixtureErr)
			}
			if code != tc.wantCode || strings.Contains(stderr.String(), configanchor.ErrChanged.Error()) != tc.change {
				t.Errorf("readiness after health preparation = (%d, %q); want exit %d, changed-binding refusal=%t", code, &stderr, tc.wantCode, tc.change)
			}
			if diff := gocmp.Diff([]int{1, tc.wantEffects, tc.wantEffects}, []int{health, repairs, recoveries}); diff != "" {
				t.Errorf("health, repair and recovery calls (-want +got):\n%s", diff)
			}
			configLinkUnchanged(t, f.physical, admittedBefore)
			configLinkUnchanged(t, other, otherBefore)
			configLinkUnchanged(t, f.project, projectBefore)
		})
	}
}
