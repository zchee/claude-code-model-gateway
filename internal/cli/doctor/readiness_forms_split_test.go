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

package doctor_test

import (
	"bytes"
	json "encoding/json/v2"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/doctor"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

func TestReadinessFormsAcrossGatewayDirectories(t *testing.T) {
	f := newDoctorReadinessSplitFixture(t)
	goBin := filepath.Join(f.goHome, "bin", "model-gateway")
	legacyBin := filepath.Join(f.legacyHome, "bin", "model-gateway")
	legacyCmd := `node "` + filepath.Join(f.legacyHome, "model-gateway.js") + `" readiness-gate`
	args := []string{"readiness-gate"}
	command := func(path string, args any) map[string]any {
		return map[string]any{"type": "command", "command": path, "args": args}
	}
	legacyHook := map[string]any{"type": "command", "command": legacyCmd, "timeout": 7}
	tests := map[string]struct {
		start, prompt map[string]any
		want          string
	}{
		"success: Go is recognized at SessionStart independently of the running executable":       {start: command(goBin, args), want: "exec"},
		"success: Node is recognized at UserPromptSubmit independently of the running executable": {prompt: legacyHook, want: "legacy shell"},
		"success: the two live forms are reported as mixed":                                       {start: legacyHook, prompt: command(goBin, args), want: "mixed"},
		"success: the previous Go install path is not authoritative":                              {start: command(legacyBin, args), want: "absent"},
		"success: the running executable is not authoritative":                                    {prompt: command(f.executable, args), want: "absent"},
		"success: the override-state binary is not authoritative":                                 {prompt: command(filepath.Join(f.state, "bin", "model-gateway"), args), want: "absent"},
		"success: the Go directory cannot supply a Node hook":                                     {prompt: map[string]any{"type": "command", "command": `node "` + filepath.Join(f.goHome, "model-gateway.js") + `" readiness-gate`}, want: "absent"},
		"success: explicit empty Node args are not the shell form":                                {start: command(legacyCmd, []string{}), want: "absent"},
		"success: Node command with trailing whitespace is not the shell form":                    {prompt: map[string]any{"type": "command", "command": legacyCmd + " "}, want: "absent"},
		"success: Node command with a shell alias is not the shell form":                          {prompt: map[string]any{"type": "command", "command": "/usr/bin/env " + legacyCmd}, want: "absent"},
		"success: explicit null Node args are not the shell form":                                 {start: command(legacyCmd, nil), want: "absent"},
		"success: extra Go args are not the exec form":                                            {prompt: command(goBin, []string{"readiness-gate", "--user-option"}), want: "absent"},
		"success: a prompt is not a command hook":                                                 {start: map[string]any{"type": "prompt", "command": goBin, "args": args}, want: "absent"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f.write(t, filepath.Join(f.project, ".claude", "settings.local.json"), readinessSplitSettings(tt.start, tt.prompt))
			log, diagnostics := f.run(t)
			var forms []string
			for line := range strings.SplitSeq(log, "\n") {
				if form, ok := strings.CutPrefix(line, "readiness hook form: "); ok {
					forms = append(forms, form)
				}
			}
			if diff := gocmp.Diff([]string{tt.want}, forms); diff != "" {
				t.Errorf("doctor hook form (-want +got):\n%s\nlog:\n%s", diff, log)
			}
			if tt.want == "absent" && (strings.Contains(log, "legacy hook string in ") || strings.Contains(diagnostics, "legacy hook string in ")) {
				t.Errorf("unowned hook reported as legacy residue:\n%s\n%s", log, diagnostics)
			}
		})
	}
}

func TestDoctorInspectsBothProjectRegistriesWithoutRepair(t *testing.T) {
	tests := map[string]struct{ override bool }{
		"success: default Go registry and legacy registry are distinct": {},
		"success: override registry and legacy registry are distinct":   {override: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newDoctorReadinessSplitFixture(t)
			if !tt.override {
				delete(f.env, "MODEL_GATEWAY_STATE_DIR")
				f.state = f.goHome
			}
			legacyCmd := `node "` + filepath.Join(f.legacyHome, "model-gateway.js") + `" readiness-gate`
			siblings := []string{"active-only", "legacy-only", "both", "unregistered"}
			if tt.override {
				siblings = append(siblings, "go-default-only")
			}
			projects := make(map[string]string, len(siblings))
			for _, name := range siblings {
				project := filepath.Join(f.root, name)
				projects[name] = project
				f.write(t, filepath.Join(project, ".claude", "settings.local.json"),
					readinessSplitSettings(nil, map[string]any{"type": "command", "command": legacyCmd}))
			}
			// Nonexistent projects are intentionally recorded. A repairing registry reader would prune them.
			f.write(t, filepath.Join(f.state, "wired-projects.json"), map[string][]string{"projects": {
				projects["active-only"], projects["both"], filepath.Join(f.root, "missing-active"),
			}})
			f.write(t, filepath.Join(f.legacyHome, "wired-projects.json"), map[string][]string{"projects": {
				projects["legacy-only"], projects["both"], filepath.Join(f.root, "missing-legacy"),
			}})
			if tt.override {
				f.write(t, filepath.Join(f.goHome, "wired-projects.json"), map[string][]string{"projects": {projects["go-default-only"]}})
			}
			log, _ := f.run(t)
			var got []string
			for line := range strings.SplitSeq(log, "\n") {
				if strings.HasPrefix(line, "legacy hook string in ") {
					got = append(got, line)
				}
			}
			slices.Sort(got)
			var want []string
			for _, name := range []string{"active-only", "both", "legacy-only"} {
				file := filepath.Join(projects[name], ".claude", "settings.local.json")
				want = append(want, "legacy hook string in "+strconv.Quote(file)+": "+strconv.Quote(legacyCmd))
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("registered legacy hooks (-want +got):\n%s\nlog:\n%s", diff, log)
			}
			const limit = "legacy hook strings: unregistered projects cannot be checked"
			if strings.Count(log, limit) != 1 {
				t.Errorf("expected one scope limit %q in:\n%s", limit, log)
			}
		})
	}
}

func readinessSplitSettings(start, prompt map[string]any) map[string]any {
	hooks := map[string]any{}
	for event, hook := range map[string]map[string]any{"SessionStart": start, "UserPromptSubmit": prompt} {
		if hook != nil {
			hooks[event] = []any{map[string]any{"matcher": "custom", "hooks": []any{hook}}}
		}
	}
	return map[string]any{"hooks": hooks, "statusLine": map[string]any{"type": "command", "command": "user-status"}}
}

type doctorReadinessSplitFixture struct {
	root, project, goHome, legacyHome, state, executable string
	env                                                  gatewaytest.Environment
}

func newDoctorReadinessSplitFixture(t *testing.T) doctorReadinessSplitFixture {
	t.Helper()
	root := t.TempDir()
	home, project := filepath.Join(root, "home"), filepath.Join(root, "project")
	config := filepath.Join(home, ".claude")
	state, goHome, legacyHome := filepath.Join(root, "state"), filepath.Join(config, "claude-model-gateway"), filepath.Join(config, "model-gateway")
	for _, dir := range []string{project, state, goHome, legacyHome} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// Independent S; the isolated environment has zero ports, an absent proxy and an absent Claude binary.
	env := gatewaytest.NewEnv(home, nil, nil, map[string]string{"MODEL_GATEWAY_STATE_DIR": state, "TMPDIR": root})
	return doctorReadinessSplitFixture{
		root: root, project: project, goHome: goHome, legacyHome: legacyHome, state: state,
		executable: filepath.Join(root, "outside", "bin", "model-gateway"), env: env,
	}
}

func (f doctorReadinessSplitFixture) write(t *testing.T, file string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f doctorReadinessSplitFixture) run(t *testing.T) (log, diagnostics string) {
	t.Helper()
	type entry struct {
		Mode fs.FileMode
		Data string
	}
	snapshot := func() map[string]entry {
		t.Helper()
		entries := map[string]entry{}
		err := filepath.WalkDir(f.root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			var data []byte
			if info.Mode().IsRegular() {
				data, err = os.ReadFile(path)
				if err != nil {
					return err
				}
			}
			entries[path] = entry{Mode: info.Mode(), Data: string(data)}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return entries
	}
	before := snapshot()
	lookup := func(key string) (string, bool) { value, ok := f.env[key]; return value, ok }
	cwd := func() (string, error) { return f.project, nil }
	var stdout, stderr bytes.Buffer
	call := cmdctx.Call{
		Paths:      paths.New(lookup, nil, cwd),
		Lookup:     lookup,
		Cwd:        cwd,
		Executable: func() (string, error) { return f.executable, nil },
		Version:    func() string { return "1.2.3" },
		Streams:    argscan.Streams{Log: &stdout, Output: &stdout, Error: &stderr},
	}
	_ = doctor.Run(t.Context(), call)
	if diff := gocmp.Diff(before, snapshot()); diff != "" {
		t.Errorf("doctor changed the synthetic tree (-before +after):\n%s", diff)
	}
	return stdout.String(), stderr.String()
}
