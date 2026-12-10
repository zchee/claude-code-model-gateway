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

//go:build process && unix

package env_test

import (
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

const (
	envCLITRestartLine   = "new Claude Code sessions now use this wiring. Restart Claude Code, then open /model to see the Codex rows.\n"
	envCLITLegacyRefusal = "model-gateway: legacy installation detected; keep using the Node plugin.\n"

	envCLITJournalOlder  = "20261101T000000.000000001Z"
	envCLITJournalLatest = "20261128T060000.000000001Z"
)

type envCLITEntry struct {
	Mode       fs.FileMode
	Dev, Inode uint64
	Digest     string
	Target     string
}

type envCLITFixture struct {
	root           string
	home           string
	gatewayHome    string
	legacyHome     string
	proj           string
	userSettings   string
	localSettings  string
	sharedSettings string
	cacheRegistry  string
	configRegistry string
	launcher       string
	hosts          string
	registry       string
	modeConfig     string
	extraEnv       map[string]string
}

func envCLITNewFixture(t *testing.T) *envCLITFixture {
	t.Helper()
	root := envCLITTempBase(t)
	f := &envCLITFixture{
		root:           root,
		home:           filepath.Join(root, "home"),
		gatewayHome:    filepath.Join(root, "home", ".claude", "claude-model-gateway"),
		legacyHome:     filepath.Join(root, "home", ".claude", "model-gateway"),
		proj:           filepath.Join(root, "proj"),
		userSettings:   filepath.Join(root, "home", ".claude", "settings.json"),
		localSettings:  filepath.Join(root, "proj", ".claude", "settings.local.json"),
		sharedSettings: filepath.Join(root, "proj", ".claude", "settings.json"),
		cacheRegistry:  filepath.Join(root, "plugin-cache", "installed_plugins.json"),
		configRegistry: filepath.Join(root, "home", ".claude", "plugins", "installed_plugins.json"),
		launcher:       filepath.Join(root, "home", ".claude", "model-gateway", "model-gateway.js"),
		hosts:          filepath.Join(root, "hosts"),
		registry:       filepath.Join(root, "home", ".claude", "claude-model-gateway", "wired-projects.json"),
		modeConfig:     filepath.Join(root, "home", ".claude", "claude-model-gateway", "wiring.json"),
		extraEnv:       map[string]string{},
	}
	f.mkdir(t, f.home, 0o700)
	f.mkdir(t, f.proj, 0o700)
	return f
}

func (f *envCLITFixture) run(t *testing.T, args []string, flags map[string]bool) envCLITOutcome {
	t.Helper()
	return envCLITRun(t, f.root, f.extraEnv, args, flags, false)
}

func (f *envCLITFixture) mkdir(t *testing.T, dir string, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, mode); err != nil {
		t.Fatal(err)
	}
}

func (f *envCLITFixture) writeFile(t *testing.T, path, content string, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func (f *envCLITFixture) readBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

func (f *envCLITFixture) readJSON(t *testing.T, path string) map[string]any {
	t.Helper()
	raw := strings.TrimPrefix(string(f.readBytes(t, path)), "\xef\xbb\xbf")
	var doc map[string]any
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("unmarshal %s: %v\nbody: %s", path, err, raw)
	}
	return doc
}

func (f *envCLITFixture) readEnvMap(t *testing.T, path string) map[string]any {
	t.Helper()
	doc := f.readJSON(t, path)
	raw, ok := doc["env"].(map[string]any)
	if !ok {
		return nil
	}
	return raw
}

func (f *envCLITFixture) readProjects(t *testing.T) []string {
	t.Helper()
	doc := f.readJSON(t, f.registry)
	list, ok := doc["projects"].([]any)
	if !ok {
		t.Fatalf("registry projects is %T, want []any", doc["projects"])
	}
	out := make([]string, 0, len(list))
	for _, item := range list {
		s, ok := item.(string)
		if !ok {
			t.Fatalf("registry element is %T, want string", item)
		}
		out = append(out, s)
	}
	return out
}

func (f *envCLITFixture) tree(t *testing.T) map[string]envCLITEntry {
	t.Helper()
	out := map[string]envCLITEntry{}
	err := filepath.WalkDir(f.root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(f.root, path)
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return fmt.Errorf("stat %s: missing Stat_t", path)
		}
		entry := envCLITEntry{Mode: info.Mode(), Dev: uint64(st.Dev), Inode: st.Ino}
		switch {
		case info.Mode().IsRegular():
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			entry.Digest = hex.EncodeToString(sum[:])
		case info.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			entry.Target = target
		}
		out[rel] = entry
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", f.root, err)
	}
	return out
}

func (f *envCLITFixture) checkUnchanged(t *testing.T, label string, before map[string]envCLITEntry) {
	t.Helper()
	if diff := gocmp.Diff(before, f.tree(t)); diff != "" {
		t.Errorf("%s modified tree (-before +after):\n%s", label, diff)
	}
}

func (f *envCLITFixture) checkLauncherPublished(t *testing.T) {
	t.Helper()
	images, err := selfinstall.PublisherFiles(selfinstall.Publication{Home: f.home, Version: "1.2.3"})
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(f.launcher)
	if err != nil {
		t.Fatalf("command launcher %s: %v", f.launcher, err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		t.Errorf("launcher mode = %v, want regular 0600", info.Mode())
	}
	got := f.readBytes(t, f.launcher)
	if diff := gocmp.Diff(string(images[0].Data), string(got)); diff != "" {
		t.Errorf("launcher bytes (-want +got):\n%s", diff)
	}
	if _, err := os.Lstat(filepath.Join(f.legacyHome, "update.js")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("update.js stat = %v, want absent", err)
	}
}

func (f *envCLITFixture) placeLegacyRegistry(t *testing.T) {
	t.Helper()
	const legacy = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]}}`
	f.writeFile(t, f.cacheRegistry, legacy, 0o600)
}

func (f *envCLITFixture) placeJournal(t *testing.T, rolledBack, invalid bool) {
	t.Helper()
	shaA := strings.Repeat("a", 64)
	shaB := strings.Repeat("b", 64)
	shaC := strings.Repeat("c", 64)
	shaD := strings.Repeat("d", 64)
	shaE := strings.Repeat("e", 64)
	shaF := strings.Repeat("f", 64)
	sha1 := strings.Repeat("1", 64)
	emptySHA := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	manifest := `{"schema":1,"endState":"keep-stopped","oldCLI":"/home/u/.npm-global/lib/node_modules/model-gateway/cli.js","projectDir":"/home/u/work/project","items":[` +
		`{"id":1,"role":"stable","path":"/home/u/.claude/model-gateway/bin/model-gateway","target":"/home/u/.claude/model-gateway/bin/model-gateway","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":493,"sha256":"` + shaA + `"},"after":{"kind":"regular","mode":493,"sha256":"` + shaB + `"}},` +
		`{"id":2,"role":"launcher","path":"/home/u/.claude/model-gateway/model-gateway.js","target":"/home/u/.claude/model-gateway/model-gateway.js","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":384,"sha256":"` + shaC + `"},"after":{"kind":"regular","mode":384,"sha256":"` + shaD + `"}},` +
		`{"id":3,"role":"updater","path":"/home/u/.claude/model-gateway/update.js","target":"/home/u/.claude/model-gateway/update.js","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"absent","mode":0,"sha256":null},"after":{"kind":"regular","mode":384,"sha256":"` + shaE + `"}},` +
		`{"id":4,"role":"settings","path":"/home/u/.claude/settings.json","target":"/home/u/dotfiles/claude/settings.json","link":"../dotfiles/claude/settings.json","aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":420,"sha256":"` + shaF + `"},"after":{"kind":"regular","mode":420,"sha256":"` + sha1 + `"}},` +
		`{"id":5,"role":"marker","path":"/home/u/.local/state/model-gateway/intentionally-stopped.json","target":"/home/u/.local/state/model-gateway/intentionally-stopped.json","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":384,"sha256":"` + emptySHA + `"},"after":{"kind":"regular","mode":384,"sha256":"` + emptySHA + `"}}` +
		`]}` + "\n"

	forward := []string{
		`{"seq":1,"action":"intent","op":"install","item":1,"pre":"` + shaA + `","post":"` + shaB + `","generation":null}`,
		`{"seq":2,"action":"done","op":"install","item":1,"pre":"` + shaA + `","post":"` + shaB + `","generation":null}`,
		`{"seq":3,"action":"intent","op":"publish","item":2,"pre":"` + shaC + `","post":"` + shaD + `","generation":null}`,
		`{"seq":4,"action":"done","op":"publish","item":2,"pre":"` + shaC + `","post":"` + shaD + `","generation":null}`,
		`{"seq":5,"action":"intent","op":"publish","item":3,"pre":null,"post":"` + shaE + `","generation":null}`,
		`{"seq":6,"action":"done","op":"publish","item":3,"pre":null,"post":"` + shaE + `","generation":null}`,
		`{"seq":7,"action":"intent","op":"settings","item":4,"pre":"` + shaF + `","post":"` + sha1 + `","generation":null}`,
		`{"seq":8,"action":"done","op":"settings","item":4,"pre":"` + shaF + `","post":"` + sha1 + `","generation":null}`,
		`{"seq":9,"action":"intent","op":"marker","item":5,"pre":"` + emptySHA + `","post":"` + emptySHA + `","generation":null}`,
		`{"seq":10,"action":"done","op":"marker","item":5,"pre":"` + emptySHA + `","post":"` + emptySHA + `","generation":null}`,
		`{"seq":11,"action":"intent","op":"commit","item":0,"pre":null,"post":null,"generation":null}`,
		`{"seq":12,"action":"done","op":"commit","item":0,"pre":null,"post":null,"generation":null}`,
	}
	rollback := []string{
		`{"seq":13,"action":"intent","op":"reverse","item":0,"pre":null,"post":null,"generation":null}`,
		`{"seq":14,"action":"done","op":"reverse","item":0,"pre":null,"post":null,"generation":null}`,
		`{"seq":15,"action":"intent","op":"restore","item":5,"pre":"` + emptySHA + `","post":"` + emptySHA + `","generation":null}`,
		`{"seq":16,"action":"done","op":"restore","item":5,"pre":"` + emptySHA + `","post":"` + emptySHA + `","generation":null}`,
		`{"seq":17,"action":"intent","op":"restore","item":4,"pre":"` + sha1 + `","post":"` + shaF + `","generation":null}`,
		`{"seq":18,"action":"done","op":"restore","item":4,"pre":"` + sha1 + `","post":"` + shaF + `","generation":null}`,
		`{"seq":19,"action":"intent","op":"restore","item":3,"pre":"` + shaE + `","post":null,"generation":null}`,
		`{"seq":20,"action":"done","op":"restore","item":3,"pre":"` + shaE + `","post":null,"generation":null}`,
		`{"seq":21,"action":"intent","op":"restore","item":2,"pre":"` + shaD + `","post":"` + shaC + `","generation":null}`,
		`{"seq":22,"action":"done","op":"restore","item":2,"pre":"` + shaD + `","post":"` + shaC + `","generation":null}`,
		`{"seq":23,"action":"intent","op":"restore","item":1,"pre":"` + shaB + `","post":"` + shaA + `","generation":null}`,
		`{"seq":24,"action":"done","op":"restore","item":1,"pre":"` + shaB + `","post":"` + shaA + `","generation":null}`,
		`{"seq":25,"action":"intent","op":"rolled-back","item":0,"pre":null,"post":null,"generation":null}`,
		`{"seq":26,"action":"done","op":"rolled-back","item":0,"pre":null,"post":null,"generation":null}`,
	}
	writeJournal := func(name, m, ev string) {
		dir := filepath.Join(f.legacyHome, "migration", name)
		f.mkdir(t, dir, 0o700)
		f.writeFile(t, filepath.Join(dir, "manifest.json"), m, 0o600)
		f.writeFile(t, filepath.Join(dir, "events.jsonl"), ev, 0o600)
	}
	switch {
	case invalid:
		writeJournal(envCLITJournalOlder, manifest, strings.Join(forward, "\n")+"\n")
		writeJournal(envCLITJournalLatest, manifest[:len(manifest)/2], "")
	case rolledBack:
		events := slices.Concat(forward, rollback)
		writeJournal(envCLITJournalOlder, manifest, strings.Join(events, "\n")+"\n")
	default:
		writeJournal(envCLITJournalOlder, manifest, strings.Join(forward, "\n")+"\n")
	}
}
