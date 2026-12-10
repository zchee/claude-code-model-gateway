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

//go:build unix

package selfinstall

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/migrate"
)

// bhlTNodeRegistration registers the Node plugin in a plugin registry, as the registry reader's own tests do.
const bhlTNodeRegistration = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]}}`

// bhlTFixture is a home whose configuration directory holds an empty compatibility directory and no Go directory,
// with the plugin cache override pointing at a directory outside the home.
type bhlTFixture struct {
	home, gateway, legacy, registry string
	env                             map[string]string
}

func bhlTNewFixture(t *testing.T) bhlTFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := bhlTFixture{home: filepath.Join(root, "home")}
	f.gateway = filepath.Join(f.home, ".claude", "claude-model-gateway")
	f.legacy = filepath.Join(f.home, ".claude", "model-gateway")
	f.registry = filepath.Join(root, "plugin-cache", "installed_plugins.json")
	// No state override: the default Go directory is the operation's state directory, so the bootstrap must create
	// it under the short home lock.
	f.env = map[string]string{"HOME": f.home, "CLAUDE_CODE_PLUGIN_CACHE_DIR": filepath.Dir(f.registry)}
	sinsTMkdir(t, f.home, 0o700)
	sinsTMkdir(t, filepath.Join(f.home, ".claude"), 0o700)
	sinsTMkdir(t, f.legacy, 0o700)
	return f
}

// writeRegistration registers the Node plugin in the plugin cache registry.
func (f bhlTFixture) writeRegistration() error {
	if err := os.MkdirAll(filepath.Dir(f.registry), 0o700); err != nil {
		return err
	}
	return os.WriteFile(f.registry, []byte(bhlTNodeRegistration), 0o600)
}

// bhlTBootstrap runs BootstrapHome with change installed immediately before the short home lock and returns its
// error and how often that point was reached. The observation the bootstrap returns is released before returning.
func bhlTBootstrap(t *testing.T, f bhlTFixture, change func() error) (calls int, changeErr, err error) {
	t.Helper()
	ctx := context.WithValue(t.Context(), beforeInitializeHomeLockKey{}, func() error {
		calls++
		if calls == 1 && change != nil {
			changeErr = change()
		}
		return nil
	})
	_, release, err := BootstrapHome(ctx, sinsTResolver(f.env))
	release()
	return calls, changeErr, err
}

// bhlTEntries lists the names in dir.
func bhlTEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	names := []string{}
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// TestBootstrapHomeRechecksEvidenceUnderHomeLock drives the short home lock of setup and ensure through
// BootstrapHome on a home whose compatibility directory exists and is quiet and whose Go directory is absent. The
// bootstrap decides the evidence read-only first; evidence that appears after that decision and before the short
// home lock, Node runtime residue in the compatibility directory or a Node registration in the plugin cache
// registry, must refuse under the lock with the legacy installation refusal and leave the Go directory absent. A
// registration present before the run is refused by the read-only decision without reaching the lock, with the same
// refusal.
func TestBootstrapHomeRechecksEvidenceUnderHomeLock(t *testing.T) {
	tests := map[string]struct {
		before      bool // register the Node plugin before the run
		change      func(f bhlTFixture) error
		wantCalls   int
		wantRefusal bool
		wantLegacy  []string
		// sameAsReadOnly compares the refusal with the one the read-only decision gives for a registration present
		// before the run, decided on a fresh home in the same row.
		sameAsReadOnly bool
	}{
		"success: a quiet home lets the bootstrap create the Go directory": {
			wantCalls:  1,
			wantLegacy: []string{},
		},
		"error: runtime residue written before the home lock refuses": {
			change: func(f bhlTFixture) error {
				return os.WriteFile(filepath.Join(f.legacy, "guardian.pid"), []byte("fixture residue\n"), 0o600)
			},
			wantCalls:   1,
			wantRefusal: true,
			wantLegacy:  []string{"guardian.pid"},
		},
		"error: a Node registration written before the home lock refuses as the read-only decision does": {
			change:         bhlTFixture.writeRegistration,
			wantCalls:      1,
			wantRefusal:    true,
			wantLegacy:     []string{},
			sameAsReadOnly: true,
		},
		"error: a Node registration present before the run is refused before the home lock": {
			before:      true,
			wantCalls:   0,
			wantRefusal: true,
			wantLegacy:  []string{},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := bhlTNewFixture(t)
			if tt.before {
				if err := f.writeRegistration(); err != nil {
					t.Fatalf("fixture: register the Node plugin: %v", err)
				}
			}
			var change func() error
			if tt.change != nil {
				change = func() error { return tt.change(f) }
			}

			calls, changeErr, err := bhlTBootstrap(t, f, change)

			if changeErr != nil {
				t.Fatalf("fixture: change before the home lock: %v", changeErr)
			}
			switch {
			case tt.wantCalls > 0 && calls != tt.wantCalls:
				t.Fatalf("fixture: the point before the short home lock was reached %d times; want %d", calls, tt.wantCalls)
			case tt.wantCalls == 0 && calls != 0:
				t.Errorf("the bootstrap reached the short home lock %d times with a Node registration present; want a refusal before it", calls)
			}
			_, statErr := os.Lstat(f.gateway)
			if diff := gocmp.Diff(tt.wantLegacy, bhlTEntries(t, f.legacy)); diff != "" {
				t.Errorf("compatibility directory entries (-want +got):\n%s", diff)
			}
			if !tt.wantRefusal {
				if err != nil {
					t.Fatalf("BootstrapHome() = %v; want nil", err)
				}
				if statErr != nil {
					t.Errorf("Go directory was not created: %v", statErr)
				}
				return
			}
			if !errors.Is(err, migrate.ErrLegacy) {
				t.Errorf("BootstrapHome() = %v; want the legacy installation refusal", err)
			}
			if !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("Go directory after the refusal: Lstat err=%v; want it absent", statErr)
			}
			if !tt.sameAsReadOnly || err == nil {
				return
			}
			control := bhlTNewFixture(t)
			if err := control.writeRegistration(); err != nil {
				t.Fatalf("fixture: register the Node plugin on the control home: %v", err)
			}
			if _, statErr := os.Stat(control.registry); statErr != nil {
				t.Fatalf("fixture: control registry: %v", statErr)
			}
			controlCalls, _, controlErr := bhlTBootstrap(t, control, nil)
			if controlCalls != 0 || controlErr == nil {
				t.Fatalf("control: BootstrapHome() reached the home lock %d times and returned %v; want a refusal before it", controlCalls, controlErr)
			}
			if diff := gocmp.Diff(controlErr.Error(), err.Error()); diff != "" {
				t.Errorf("refusal under the home lock differs from the read-only refusal (-read-only +under lock):\n%s", diff)
			}
		})
	}
}
