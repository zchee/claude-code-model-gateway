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

//go:build unix && (darwin || linux)

package cli_test

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/cli/version"
)

const (
	stateAdmissionKey            = "MODEL_GATEWAY_STATE_DIR"
	stateAdmissionMessage        = "model-gateway: MODEL_GATEWAY_STATE_DIR must not name the legacy model-gateway directory.\n"
	stateAdmissionDisabledNotice = "Model Gateway recovery is explicitly disabled; re-enable model-gateway@claude-model-gateway in enabledPlugins or unwire with env --remove.\n"
)

func TestReservedStateDirectoryAliases(t *testing.T) {
	base := shadowTrustedFixtureBase(t)
	home, target, independent := filepath.Join(base, "h"), filepath.Join(base, "c"), filepath.Join(base, "s")
	publicConfig := filepath.Join(home, ".claude")
	publicLegacy, physicalLegacy := filepath.Join(publicConfig, "model-gateway"), filepath.Join(target, "model-gateway")
	otherLegacyName := filepath.Join(independent, "model-gateway")
	absentHome, brokenHome := filepath.Join(base, "missing-h"), filepath.Join(base, "broken-h")
	absentTarget := filepath.Join(base, "missing-c")
	for _, dir := range []string{
		home, physicalLegacy, filepath.Join(target, "child"), filepath.Join(independent, "child"),
		otherLegacyName, absentHome, absentTarget, brokenHome,
	} {
		shadowPathMkdir(t, dir)
	}
	shadowPathLink(t, target, publicConfig)
	shadowPathLink(t, absentTarget, filepath.Join(absentHome, ".claude"))
	shadowPathLink(t, filepath.Join(base, "dangling"), filepath.Join(brokenHome, ".claude"))
	shadowPathLink(t, physicalLegacy, filepath.Join(base, "alias"))
	shadowPathLink(t, filepath.Join(independent, "child"), filepath.Join(publicConfig, "away"))
	shadowPathLink(t, filepath.Join(target, "child"), filepath.Join(independent, "toward"))

	// Preserve the parent components so the kernel and a lexical clean resolve different directories.
	cleanOnly := publicConfig + "/away/../model-gateway"
	rawOnly := independent + "/toward/../model-gateway"
	for _, pair := range [][2]string{{cleanOnly, otherLegacyName}, {rawOnly, physicalLegacy}} {
		if got, want := stateAdmissionStat(t, pair[0]), stateAdmissionStat(t, pair[1]); !os.SameFile(got, want) {
			t.Fatalf("fixture %q did not resolve to %q", pair[0], pair[1])
		}
	}
	project := filepath.Join(base, "p")
	stateAdmissionWrite(t, filepath.Join(project, ".claude", "settings.local.json"), stateAdmissionDisabled, 0o600)
	stateAdmissionWrite(t, filepath.Join(physicalLegacy, "sentinel"), "legacy state", 0o600)

	type row struct {
		raw, home, cwd string
		wantErr        string
	}
	tests := map[string]row{
		"error: public spelling":             {raw: publicLegacy, wantErr: stateAdmissionMessage},
		"error: physical spelling":           {raw: physicalLegacy, wantErr: stateAdmissionMessage},
		"error: relative spelling":           {raw: "../h/.claude/./model-gateway", cwd: project, wantErr: stateAdmissionMessage},
		"error: symlink spelling":            {raw: filepath.Join(base, "alias"), wantErr: stateAdmissionMessage},
		"error: absent legacy leaf":          {raw: filepath.Join(absentTarget, "model-gateway"), home: absentHome, wantErr: stateAdmissionMessage},
		"error: only effective path aliases": {raw: cleanOnly, wantErr: stateAdmissionMessage},
		"error: only raw path aliases":       {raw: rawOnly, wantErr: stateAdmissionMessage},
		"error: cannot observe config route": {raw: independent, home: brokenHome, wantErr: "configuration link target is missing"},
		"success: separate override":         {raw: otherLegacyName},
		"success: descendant of legacy":      {raw: filepath.Join(publicLegacy, "separate-state")},
	}
	upper := filepath.Join(target, "MODEL-GATEWAY")
	if info, err := os.Stat(upper); err == nil && os.SameFile(info, stateAdmissionStat(t, physicalLegacy)) {
		tests["error: case-folded spelling"] = row{raw: upper, wantErr: stateAdmissionMessage}
	} else if errors.Is(err, fs.ErrNotExist) {
		tests["success: case-sensitive spelling is distinct"] = row{raw: upper}
	} else {
		t.Fatalf("observe case-folding in fixture: %v", err)
	}

	before := stateAdmissionSnapshot(t, base)
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			p := cli.Process{
				Home: func() (string, error) {
					if tc.home != "" {
						return tc.home, nil
					}
					return home, nil
				},
				Cwd: func() (string, error) {
					if tc.cwd != "" {
						return tc.cwd, nil
					}
					return project, nil
				},
			}
			reads := 0
			p.Lookup = func(key string) (string, bool) {
				if key != stateAdmissionKey {
					return "", false
				}
				reads++
				return tc.raw, true
			}
			// A disabled project would return success if ensure consulted its policy before state admission.
			var stdout, stderr bytes.Buffer
			code := cli.RunProcessContext(t.Context(), []string{"model-gateway", "ensure", "--quiet"}, strings.NewReader(""), &stdout, &stderr, p)
			switch tc.wantErr {
			case "":
				if code != 0 || stderr.String() != stateAdmissionDisabledNotice {
					t.Errorf("ensure = %d, stderr %q; want successful disabled result", code, &stderr)
				}
			case stateAdmissionMessage:
				if code != 1 || stderr.String() != tc.wantErr {
					t.Errorf("ensure = %d, stderr %q; want refusal %q", code, &stderr, tc.wantErr)
				}
			default:
				if code != 1 || !strings.Contains(stderr.String(), tc.wantErr) {
					t.Errorf("ensure = %d, stderr %q; want refusal with cause %q", code, &stderr, tc.wantErr)
				}
			}
			if stdout.Len() != 0 || reads != 1 {
				t.Errorf("stdout = %q, override reads = %d; want empty stdout and one read", &stdout, reads)
			}
			if diff := gocmp.Diff(before, stateAdmissionSnapshot(t, base)); diff != "" {
				t.Errorf("fixture changed (-before +after):\n%s", diff)
			}
		})
	}
}

func TestStateAdmissionFollowsArgumentDispatch(t *testing.T) {
	tests := map[string]struct {
		args       []string
		status     int
		output     string
		diagnostic string
		refusal    string
	}{
		"success: version": {args: []string{"version"}, output: version.String() + "\n"},
		"success: raw completion": {
			args: []string{"__completeNoDesc", "set"}, output: "setup\n:4\n",
			diagnostic: "Completion ended with directive: ShellCompDirectiveNoFileComp\n",
		},
		"error: invalid hook action": {args: []string{"hook", "not-a-hook"}, status: 2, refusal: "usage: model-gateway hook session-start\n"},
		"error: unknown pin flag":    {args: []string{"pin", "--unknown", "value"}, status: 2, refusal: "model-gateway: pin expects"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			p := cli.Process{
				Lookup: func(key string) (string, bool) {
					if key == stateAdmissionKey {
						t.Error("read a state override for an exempt or rejected invocation")
						return "unused/.claude/model-gateway", true
					}
					return "", false
				},
				Home: func() (string, error) {
					t.Error("resolved home for an exempt or rejected invocation")
					return "", errors.New("unexpected home lookup")
				},
			}
			var stdout, stderr bytes.Buffer
			code := cli.RunProcessContext(t.Context(), slices.Concat([]string{"model-gateway"}, tc.args), strings.NewReader(""), &stdout, &stderr, p)
			if code != tc.status {
				t.Errorf("exit = %d, want %d (stdout=%q, stderr=%q)", code, tc.status, &stdout, &stderr)
			}
			if tc.status == 0 {
				if diff := gocmp.Diff([2]string{tc.output, tc.diagnostic}, [2]string{stdout.String(), stderr.String()}); diff != "" {
					t.Errorf("stdout and stderr (-want +got):\n%s", diff)
				}
			} else if stdout.Len() != 0 || !strings.HasPrefix(stderr.String(), tc.refusal) {
				t.Errorf("stdout = %q, stderr = %q; want no output and diagnostic starting with %q", &stdout, &stderr, tc.refusal)
			}
		})
	}
}

const stateAdmissionDisabled = `{"enabledPlugins":{"model-gateway@claude-model-gateway":false}}`

func stateAdmissionWrite(t *testing.T, name, contents string, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(contents), mode); err != nil {
		t.Fatal(err)
	}
}

func stateAdmissionStat(t *testing.T, name string) fs.FileInfo {
	t.Helper()
	info, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

type stateAdmissionEntry struct {
	Mode fs.FileMode
	Data string
}

func stateAdmissionSnapshot(t *testing.T, base string) map[string]stateAdmissionEntry {
	t.Helper()
	out := make(map[string]stateAdmissionEntry)
	if err := fs.WalkDir(os.DirFS(base), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		var data string
		name := filepath.Join(base, path)
		switch mode := info.Mode(); {
		case mode.IsRegular():
			var raw []byte
			raw, err = os.ReadFile(name)
			data = string(raw)
		case mode.Type() == fs.ModeSymlink:
			data, err = os.Readlink(name)
		}
		out[path] = stateAdmissionEntry{Mode: info.Mode(), Data: data}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return out
}
