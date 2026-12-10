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
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

// linkedFixtureLaunch returns a Gateway for the default Go state directory of a linked fixture home, the context
// that carries the observed configuration anchor, and the number of launched children the readiness wait reaped.
// The public and proxy ports are zero, so no listener is classified or dialed.
func linkedFixtureLaunch(t *testing.T, f configLinkHome) (context.Context, launch.Gateway, *int) {
	t.Helper()
	state := f.logicalGoGateway()
	proxy := paths.ProxyBinary(state)
	configLinkWrite(t, proxy, configLinkProxy, 0o700)
	configLinkMkdir(t, f.gateway)
	anchor, err := configanchor.Observe(f.home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := anchor.Close(); err != nil {
			t.Error(err)
		}
	})
	p := f.process()
	resolver := paths.New(p.Lookup, p.Home, p.Cwd)
	// The fixture script exits on its own and never binds a listener. Advance
	// the injected readiness clock to reach the exact launched PID and reap it.
	var now time.Time
	reaped := new(int)
	g := launch.Gateway{
		StateDir:    state,
		ProxyBinary: proxy,
		Executable:  f.source,
		Cwd:         p.Cwd,
		Environ:     p.Environ(),
		CheckLegacy: func(ctx context.Context) error { return selfinstall.CheckLegacy(ctx, resolver) },
		Lock:        lifecycle.Lock{StateDir: state, PID: os.Getpid(), Host: "linked-launch-fixture"},
		Authority:   ownership.Authority{Records: ownership.Store{Root: state}},
		Readiness: launch.Readiness{
			Files: lifecycle.Files{StateDir: state},
			Probe: func(context.Context) bool { return false },
			Now:   func() time.Time { return now },
			Wait: func(context.Context, time.Duration) error {
				now = now.Add(time.Hour)
				return nil
			},
			Alive: func(_ context.Context, pid int) (bool, error) {
				child, err := os.FindProcess(pid)
				if err != nil {
					return false, err
				}
				status, err := child.Wait()
				if err != nil {
					return false, err
				}
				if !status.Success() {
					t.Errorf("detached fixture exit = %v; want success", status)
				}
				*reaped++
				return false, nil
			},
		},
	}
	return configanchor.With(t.Context(), anchor), g, reaped
}

// TestLinkedLaunchRechecksLegacyAfterCwdPreparation plants legacy evidence after the last synchronous collaborator
// of a native linked launch: whichever of startup generation selection and working-directory resolution runs
// second. A launch that admits only before those collaborators starts the child anyway.
func TestLinkedLaunchRechecksLegacyAfterCwdPreparation(t *testing.T) {
	tests := map[string]struct {
		resume bool
		legacy bool
	}{
		"error: ordinary start sees late legacy residue": {legacy: true},
		"error: resumed start sees late legacy residue":  {resume: true, legacy: true},
		"success: ordinary start with clean preparation": {},
		"success: resumed start with clean preparation":  {resume: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			configLinkWrite(t, f.source, "#!/bin/sh\nprintf '%s\\n' \"$1\"\n", 0o700)
			ctx, g, reaped := linkedFixtureLaunch(t, f)
			const residueBody = "incomplete legacy guardian record\n"
			residue := filepath.Join(f.gateway, "guardian.pid.json")
			files := lifecycle.Files{StateDir: g.StateDir}
			if tc.resume {
				if err := files.Stop(); err != nil {
					t.Fatal(err)
				}
			}
			// The residue lands in the existing legacy directory, so no directory binding changes; only a
			// legacy check after both collaborators can see it.
			generated, resolved, planted := false, false, false
			plant := func() {
				if tc.legacy && !planted {
					planted = true
					configLinkWrite(t, residue, residueBody, 0o600)
				}
			}
			g.NewGeneration = func() string {
				generated = true
				if resolved {
					plant()
				}
				return "linked-launch-generation"
			}
			g.Cwd = func() (string, error) {
				resolved = true
				if generated {
					plant()
				}
				return f.project, nil
			}
			_, err := g.Start(ctx, launch.StartRequest{Operation: "start", ResumeIntent: tc.resume})
			logPath := filepath.Join(g.StateDir, "logs", "guardian.log")
			if tc.legacy {
				if !planted {
					t.Fatalf("launch = %v before reaching both generation and working-directory preparation; the residue was never planted", err)
				}
				if !errors.Is(err, migrate.ErrLegacy) || *reaped != 0 {
					t.Errorf("launch after late residue = %v, %d children; want legacy refusal and no child", err, *reaped)
				}
				configLinkAbsent(t, logPath)
				configLinkBytes(t, residue, residueBody, 0o600)
			} else {
				if err != nil || *reaped != 1 {
					t.Errorf("clean launch = %v, %d children; want one child", err, *reaped)
				}
				body, err := os.ReadFile(logPath)
				if err != nil {
					t.Fatal(err)
				}
				if diff := gocmp.Diff("serve-shim\n", string(body)); diff != "" {
					t.Errorf("child invocation (-want +got):\n%s", diff)
				}
			}
			if marked, err := files.StopMarkerPresent(); err != nil || marked != (tc.resume && tc.legacy) {
				t.Errorf("stop marker after start = %t, %v; want present only on refused resume", marked, err)
			}
		})
	}
}
