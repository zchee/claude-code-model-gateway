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

//go:build darwin || linux

package configanchor

import (
	"errors"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestConfigAnchorPinsGatewaySiblings(t *testing.T) {
	const goName, legacyName = "claude-model-gateway", "model-gateway"
	tests := map[string]struct {
		link       string
		initial    []string
		initialize []string
		unlocked   bool
		change     string
		add        bool
		badChild   string
		unsafeMode bool
	}{
		"success: linked configuration with neither child remains empty":         {link: "relative"},
		"success: linked configuration with only the Go child":                   {link: "absolute", initial: []string{goName}},
		"success: linked configuration with only the legacy child":               {link: "relative", initial: []string{legacyName}},
		"success: direct configuration with both children":                       {initial: []string{goName, legacyName}},
		"success: initialize only the Go child under the home lock":              {initialize: []string{goName}},
		"success: initialize only the legacy child under the home lock":          {link: "relative", initialize: []string{legacyName}},
		"success: initialize both children under one home lock":                  {initialize: []string{goName, legacyName}},
		"error: cannot initialize the Go child without the home lock":            {initialize: []string{goName}, unlocked: true},
		"error: cannot initialize the legacy child without the home lock":        {initialize: []string{legacyName}, unlocked: true},
		"error: refuse an externally created Go child after initializing legacy": {initialize: []string{legacyName}, change: goName, add: true},
		"error: refuse an externally created legacy child after initializing Go": {initialize: []string{goName}, change: legacyName, add: true},
		"error: refuse an unsafe mode on the linked Go child":                    {link: "relative", badChild: goName, unsafeMode: true},
		"error: refuse an unsafe mode on the linked legacy child":                {link: "absolute", badChild: legacyName, unsafeMode: true},
		"error: refuse a symlink at the Go child":                                {initial: []string{legacyName}, badChild: goName},
		"error: refuse a symlink at the legacy child when Go is absent":          {badChild: legacyName},
		"error: refuse a replacement Go child under the lock":                    {initial: []string{goName, legacyName}, change: goName},
		"error: refuse a replacement legacy child under the lock":                {initial: []string{goName, legacyName}, change: legacyName},
		"error: refuse appearance of the initially absent Go child":              {initial: []string{legacyName}, change: goName, add: true},
		"error: refuse appearance of the initially absent legacy child":          {initial: []string{goName}, change: legacyName, add: true},
		"error: refuse a retargeted config link under the lock":                  {link: "relative", initial: []string{goName, legacyName}, change: ".claude"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			base := siblingFixtureRoot(t, tt.link != "")
			home := filepath.Join(base, "home")
			public := filepath.Join(home, ".claude")
			physical := public
			mkdir := func(path string) {
				t.Helper()
				if err := os.MkdirAll(path, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			mkdir(home)
			if tt.link != "" {
				physical = filepath.Join(base, "storage")
				raw := physical
				if tt.link == "relative" {
					raw = "../storage"
				}
				if err := os.Symlink(raw, public); err != nil {
					t.Fatal(err)
				}
			}
			// Leave configuration absent for direct initialization to exercise creation of the parent as well.
			if len(tt.initialize) == 0 || tt.link != "" {
				mkdir(physical)
			}
			present := map[string]bool{goName: false, legacyName: false}
			for _, child := range tt.initial {
				mkdir(filepath.Join(physical, child))
				present[child] = true
			}
			if tt.badChild != "" {
				child := filepath.Join(physical, tt.badChild)
				if tt.unsafeMode {
					mkdir(child)
					if err := os.Chmod(child, 0o770); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Symlink(base, child); err != nil {
					t.Fatal(err)
				}
			}
			a, err := Observe(home)
			if a != nil {
				t.Cleanup(func() {
					if err := a.Close(); err != nil {
						t.Error(err)
					}
				})
			}
			if tt.badChild != "" {
				if err == nil || a != nil {
					t.Fatalf("Observe(%s) = %v, %v; want no anchor and a refusal for %s", home, a, err, tt.badChild)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if a.Linked() != (tt.link != "") {
				t.Errorf("Linked() = %v; link fixture %q", a.Linked(), tt.link)
			}
			boundPaths := []string{a.GoGatewayPath(), a.LegacyGatewayPath(), a.PhysicalGoGateway(), a.PhysicalLegacyGateway()}
			wantPaths := []string{filepath.Join(public, goName), filepath.Join(public, legacyName), filepath.Join(physical, goName), filepath.Join(physical, legacyName)}
			if diff := gocmp.Diff(wantPaths, boundPaths); diff != "" {
				t.Errorf("gateway paths (-want +got):\n%s", diff)
			}
			assertChildren := func() {
				t.Helper()
				for child, fd := range map[string]*os.File{goName: a.GoGateway(), legacyName: a.LegacyGateway()} {
					path := filepath.Join(physical, child)
					if !present[child] {
						if _, err := os.Lstat(path); fd != nil || !errors.Is(err, fs.ErrNotExist) {
							t.Errorf("absent %s: descriptor = %v, lstat error = %v", child, fd, err)
						}
						continue
					}
					assertSiblingDescriptor(t, fd, path)
				}
			}
			assertSiblingDescriptor(t, a.Home(), home)
			if len(tt.initialize) == 0 || tt.link != "" {
				assertSiblingDescriptor(t, a.Config(), physical)
			} else if _, err := os.Lstat(public); a.Config() != nil || !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("read initialized configuration: descriptor = %v, lstat error = %v", a.Config(), err)
			}
			assertChildren()

			if len(tt.initialize) == 0 && tt.change == "" {
				return
			}
			// Hold the original home before initialization or mutation. A separate writer ignores this flock.
			if !tt.unlocked {
				if err := a.LockHome(true); err != nil {
					t.Fatal(err)
				}
			}
			initializer := func(child string) func() error {
				if child == goName {
					return a.InitializeGoGateway
				}
				return a.InitializeLegacyGateway
			}
			for _, child := range tt.initialize {
				err := initializer(child)()
				if tt.unlocked {
					if err == nil {
						t.Error("initialization succeeded without the home lock")
					}
					if _, err := os.Lstat(public); a.Config() != nil || !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("unlocked initializer created configuration: descriptor = %v, lstat error = %v", a.Config(), err)
					}
				} else if err != nil {
					t.Fatal(err)
				} else {
					present[child] = true
					info, err := a.Config().Stat()
					if err != nil || info.Mode().Perm() != 0o700 {
						t.Fatalf("created configuration stat = %v, %v; want private directory", info, err)
					}
					info = assertSiblingDescriptor(t, map[string]*os.File{goName: a.GoGateway(), legacyName: a.LegacyGateway()}[child], filepath.Join(physical, child))
					if info.Mode().Perm() != 0o700 {
						t.Errorf("created %s mode = %v; want 0700", child, info.Mode().Perm())
					}
				}
				assertChildren()
			}
			if tt.change == "" {
				return
			}
			var checkFirst func()
			if len(tt.initialize) != 0 {
				first := filepath.Join(physical, tt.initialize[0])
				if err := os.WriteFile(filepath.Join(first, "keep"), []byte("first child canary"), 0o600); err != nil {
					t.Fatal(err)
				}
				checkFirst = preserveSiblingCanary(t, first, "first child canary")
			}
			changed := filepath.Join(physical, tt.change)
			if tt.change == ".claude" {
				changed = public
			}
			moved := filepath.Join(base, "original")
			if !tt.add {
				if err := os.Rename(changed, moved); err != nil {
					t.Fatal(err)
				}
			}
			replacement := changed
			if tt.change == ".claude" {
				replacement = filepath.Join(base, "replacement-storage")
				mkdir(filepath.Join(replacement, goName))
				mkdir(filepath.Join(replacement, legacyName))
				if err := os.Symlink(replacement, changed); err != nil {
					t.Fatal(err)
				}
			} else {
				mkdir(replacement)
			}
			canary := filepath.Join(replacement, "keep")
			if err := os.WriteFile(canary, []byte("replacement canary"), 0o600); err != nil {
				t.Fatal(err)
			}
			if checkFirst != nil {
				checkExternal := preserveSiblingCanary(t, replacement, "replacement canary")
				// The first initializer succeeded under this flock. The second sees the external child
				// directly, without a prior Check marking the observation lost.
				if err := initializer(tt.change)(); !errors.Is(err, ErrChanged) {
					t.Errorf("initialize %s after external creation = %v; want ErrChanged", tt.change, err)
				}
				checkFirst()
				checkExternal()
				// Restore the original mapping before Check so only the initializer can have recorded the loss.
				retired := filepath.Join(base, "retired")
				if err := os.Rename(changed, retired); err != nil {
					t.Fatal(err)
				}
				if err := a.Check(); !errors.Is(err, ErrChanged) {
					t.Errorf("Check() after restoring the original mapping = %v; want sticky ErrChanged", err)
				}
				if err := a.InitializeLegacyGateway(); !errors.Is(err, ErrChanged) {
					t.Errorf("InitializeLegacyGateway() on lost anchor = %v; want ErrChanged", err)
				}
				if got, err := os.ReadFile(filepath.Join(retired, "keep")); err != nil || string(got) != "replacement canary" {
					t.Errorf("moved replacement canary = %q, %v", got, err)
				}
				checkFirst()
				return
			}
			if err := a.Check(); !errors.Is(err, ErrChanged) {
				t.Errorf("Check() after changing %s = %v; want ErrChanged", changed, err)
			}
			if err := a.InitializeLegacyGateway(); !errors.Is(err, ErrChanged) {
				t.Errorf("InitializeLegacyGateway() on lost anchor = %v; want ErrChanged", err)
			}
			if got, err := os.ReadFile(canary); err != nil || string(got) != "replacement canary" {
				t.Errorf("replacement canary = %q, %v", got, err)
			}
			// Restore the original mapping without unlinking the canary. Loss must remain sticky.
			if err := os.Rename(changed, filepath.Join(base, "retired")); err != nil {
				t.Fatal(err)
			}
			if !tt.add {
				if err := os.Rename(moved, changed); err != nil {
					t.Fatal(err)
				}
			}
			if err := a.Check(); !errors.Is(err, ErrChanged) {
				t.Errorf("Check() after restoring the original mapping = %v; want sticky ErrChanged", err)
			}
		})
	}
}

func preserveSiblingCanary(t *testing.T, dir, want string) func() {
	t.Helper()
	path := filepath.Join(dir, "keep")
	stat := func(path string) fs.FileInfo {
		t.Helper()
		info, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	beforeDir, beforeFile := stat(dir), stat(path)
	return func() {
		t.Helper()
		directory, file := stat(dir), stat(path)
		if !os.SameFile(beforeDir, directory) || beforeDir.Mode() != directory.Mode() ||
			!os.SameFile(beforeFile, file) || beforeFile.Mode() != file.Mode() {
			t.Errorf("initializer changed a directory or canary identity or mode at %s", dir)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 || entries[0].Name() != "keep" {
			t.Errorf("entries in %s after refusal: %v, %v; want only keep", dir, entries, err)
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			t.Errorf("canary %s = %q, %v; want %q", path, got, err, want)
		}
	}
}

func assertSiblingDescriptor(t *testing.T, fd *os.File, path string) fs.FileInfo {
	t.Helper()
	if fd == nil {
		t.Fatalf("missing descriptor for %s", path)
	}
	held, err := fd.Stat()
	if err != nil {
		t.Fatal(err)
	}
	named, err := os.Stat(path)
	if err != nil || !held.IsDir() || !os.SameFile(held, named) {
		t.Fatalf("descriptor of %s is not its named directory: %v", path, err)
	}
	return held
}

func siblingFixtureRoot(t *testing.T, linked bool) string {
	t.Helper()
	var root string
	var err error
	if linked {
		// Linked observations require a trusted route; system temporary directories may be shared and writable.
		account, err := user.LookupId(strconv.Itoa(os.Geteuid()))
		if err != nil || !filepath.IsAbs(account.HomeDir) || account.HomeDir == "/" {
			t.Fatalf("resolve trusted fixture parent: %v", err)
		}
		root, err = os.MkdirTemp(account.HomeDir, ".gateway-anchor-test-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(root); err != nil {
				t.Error(err)
			}
		})
	} else {
		root = t.TempDir()
	}
	physical, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	return physical
}
