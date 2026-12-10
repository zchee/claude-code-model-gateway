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
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// How the supported configuration link moves while a public command waits for its lifecycle lock.
const (
	lockLinkKept = iota
	// The link is retargeted to another trusted directory before the lock parent is opened and stays there.
	lockLinkRetargeted
	// The link is retargeted before the lock parent is opened and the original link entry is renamed back once
	// the lock is installed, so every later pathname observation names the admitted directory again.
	lockLinkRestored
)

// TestLifecycleLockBelongsToAdmittedConfig moves the configuration link between a public command's admission and
// its lifecycle lock. The lock that is held must be in the admitted default Go state directory and every state
// effect must go there; otherwise the command refuses with the changed-binding error and writes nothing in either
// directory. Starting the supervisor fails synchronously, so a launch is observed by its log, not by a readiness
// wait.
func TestLifecycleLockBelongsToAdmittedConfig(t *testing.T) {
	tests := map[string]struct {
		command string
		link    int
	}{
		"error: start refuses a link retargeted during the lock wait":                  {command: "start", link: lockLinkRetargeted},
		"error: start keeps its lock and effects in the admitted directory on restore": {command: "start", link: lockLinkRestored},
		"success: start reaches its launch under the admitted lock":                    {command: "start"},
		"error: recover refuses a link retargeted during the lock wait":                {command: "recover", link: lockLinkRetargeted},
		"error: recover keeps its lock and effects in the admitted directory":          {command: "recover", link: lockLinkRestored},
		"success: recover reaches its launch under the admitted lock":                  {command: "recover"},
		"error: stop refuses a link retargeted during the lock wait":                   {command: "stop", link: lockLinkRetargeted},
		"error: stop keeps its lock and marker in the admitted directory on restore":   {command: "stop", link: lockLinkRestored},
		"success: stop records its marker under the admitted lock":                     {command: "stop"},
		"error: readiness refuses a link retargeted during the recovery lock wait":     {command: "readiness-gate", link: lockLinkRetargeted},
		"error: readiness keeps its recovery lock and effects in the admitted directory": {
			command: "readiness-gate", link: lockLinkRestored,
		},
		"success: readiness reaches recovery under the admitted lock": {command: "readiness-gate"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			admitted := f.physicalGoGateway()
			other := filepath.Join(f.base, "other")
			alternate := filepath.Join(other, paths.GoGatewayDirName)
			// Both directories are complete, legal default state directories: a launch, a stop marker or a
			// readiness recovery can proceed in either, and no repair is pending for the project.
			for _, dir := range []string{admitted, alternate} {
				configLinkWrite(t, filepath.Join(dir, "bin", "claude-code-proxy"), configLinkProxy, 0o700)
				configLinkWrite(t, filepath.Join(dir, "wired-projects.json"), fmt.Sprintf("{\"projects\":[%q]}\n", f.project), 0o600)
			}
			configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
			forbidSupervisorLaunch(t, f)
			admittedInfo, err := os.Stat(admitted)
			if err != nil {
				t.Fatal(err)
			}
			admittedBefore := configLinkSnapshot(t, f.physical)
			otherBefore := configLinkSnapshot(t, other)

			aside := filepath.Join(f.home, "admitted-link")
			retargeted := filepath.Join(f.home, "retargeted-link")
			opened, acquired := 0, 0
			var parents []os.FileInfo
			var fixtureErr error
			ctx := lifecycle.WithLockObservation(t.Context(), func() {
				opened++
				if opened != 1 || tc.link == lockLinkKept {
					return
				}
				// Keep the original link entry so it can be renamed back with its identity intact.
				fixtureErr = errors.Join(fixtureErr, os.Rename(f.config, aside), os.Symlink("../other", f.config))
			}, func(parent *os.File) {
				acquired++
				info, err := parent.Stat()
				fixtureErr = errors.Join(fixtureErr, err)
				if info != nil {
					parents = append(parents, info)
				}
				if acquired != 1 || tc.link != lockLinkRestored {
					return
				}
				fixtureErr = errors.Join(fixtureErr, os.Rename(f.config, retargeted), os.Rename(aside, f.config))
			})

			var code int
			var stderr string
			if tc.command == "readiness-gate" {
				var errOut bytes.Buffer
				input := fmt.Sprintf(`{"hook_event_name":"UserPromptSubmit","cwd":%q}`, f.project)
				code = cli.RunProcessContext(ctx, []string{"model-gateway", "readiness-gate"}, strings.NewReader(input), io.Discard, &errOut, f.process())
				stderr = errOut.String()
			} else {
				code, _, stderr = f.run(ctx, tc.command)
			}
			if fixtureErr != nil {
				t.Fatalf("move the configuration link: %v", fixtureErr)
			}
			if opened == 0 {
				t.Fatalf("%s = (%d, %q) without opening a lifecycle lock parent; the observation never reached the lock", tc.command, code, stderr)
			}

			outside := false
			for _, info := range parents {
				outside = outside || !os.SameFile(info, admittedInfo)
			}
			refused := code != 0 && strings.Contains(stderr, configanchor.ErrChanged.Error())
			switch {
			case tc.link == lockLinkKept:
				if acquired == 0 || outside {
					t.Errorf("%s with an unchanged link = (%d, %q), locks installed=%d, outside the admitted directory=%t; want one admitted lock", tc.command, code, stderr, acquired, outside)
				}
				lockBindingEffect(t, f, tc.command, code, stderr)
			case tc.link == lockLinkRetargeted || refused || outside:
				// The lock may have been installed and removed again; only the two state directories' own
				// timestamps may show that.
				if !refused {
					t.Errorf("%s after the link moved = (%d, %q), lock outside the admitted directory=%t; want the changed-binding refusal", tc.command, code, stderr, outside)
				}
				lockBindingUnchanged(t, f.physical, admittedBefore, admitted)
			default:
				if acquired == 0 {
					t.Errorf("%s = (%d, %q) without installing a lifecycle lock", tc.command, code, stderr)
				}
				lockBindingEffect(t, f, tc.command, code, stderr)
			}
			lockBindingUnchanged(t, other, otherBefore, alternate)
			configLinkAbsent(t, f.serveInvocations())
		})
	}
}

// lockBindingEffect checks that command reached its locked work in the admitted default Go state directory.
func lockBindingEffect(t *testing.T, f configLinkHome, command string, code int, stderr string) {
	t.Helper()
	state := f.physicalGoGateway()
	if command == "stop" {
		marked, err := lifecycle.Files{StateDir: state}.StopMarkerPresent()
		if code != 0 || err != nil || !marked {
			t.Errorf("stop = (%d, %q), marker in the admitted directory = %t, %v; want a recorded stop", code, stderr, marked, err)
		}
		return
	}
	body, err := os.ReadFile(filepath.Join(state, "logs", "guardian.log"))
	if code == 0 || !strings.Contains(stderr, "produced no process id") || err != nil || !strings.Contains(string(body), "launch error") {
		t.Errorf("%s = (%d, %q), admitted launch log = %q, %v; want the synchronous launch failure in the admitted directory", command, code, stderr, body, err)
	}
}

// lockBindingUnchanged compares root with its earlier snapshot, ignoring only the modification time of the state
// directory itself, which installing and removing a lifecycle lock changes.
func lockBindingUnchanged(t *testing.T, root string, before map[string]configLinkTreeEntry, state string) {
	t.Helper()
	ignoreState := func(tree map[string]configLinkTreeEntry) map[string]configLinkTreeEntry {
		out := maps.Clone(tree)
		if entry, ok := out[state]; ok {
			entry.mtime = time.Time{}
			out[state] = entry
		}
		return out
	}
	if diff := gocmp.Diff(ignoreState(before), ignoreState(configLinkSnapshot(t, root)), gocmp.AllowUnexported(configLinkTreeEntry{})); diff != "" {
		t.Errorf("state tree %s changed (-before +after):\n%s", root, diff)
	}
}
