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

//go:build unix

package selfinstall

import (
	"context"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// cpeTPublishFailure starts the one diagnostic of a failed command-only publication; the target path follows it, and
// its *fs.PathError reports that target.
const cpeTPublishFailure = "cannot publish model-gateway command launcher at "

// cpeTAged is the modification time every fixture entry is given before a row observes it, so that a rewrite with
// the same bytes within the file system's coarse timestamp tick still shows.
var cpeTAged = time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)

// cpeTAge gives every entry below root, root included and symbolic links excluded, the aged modification time.
func cpeTAge(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&fs.ModeSymlink != 0 {
			return err
		}
		return os.Chtimes(path, cpeTAged, cpeTAged)
	})
	if err != nil {
		t.Fatalf("age %s: %v", root, err)
	}
}

// cpeTOutcome is what a row observes of the target after a command-only publication. Each is a final state: whether
// the file was written once and renamed, or a stage was synced, is not observed here.
type cpeTOutcome int

const (
	// cpeTCreated finds the absent target present, a regular file of the renderer's bytes and mode, and no other new
	// entry but missing directories above it.
	cpeTCreated cpeTOutcome = iota
	// cpeTKept finds the whole tree as it was: the target's inode, mode, bytes and modification time, and the entries
	// and modification time of its directory.
	cpeTKept
	// cpeTReplaced finds a new inode at the target holding the renderer's bytes and mode, while the prior inode, held
	// open, keeps its own mode and bytes.
	cpeTReplaced
	// cpeTRefused finds the publication diagnostic reporting the target and the whole tree as it was.
	cpeTRefused
)

func TestCommandOnlyPublication(t *testing.T) {
	tests := map[string]struct {
		// history is the history at the normal gateway home.
		history cpeTHistory
		// launcher is what sits at the target before publication; mode, when not zero, is its permission instead of 0600.
		launcher cpeTImage
		mode     fs.FileMode
		// sentinels places the updater, the breadcrumb, the stable binary, the catalog, the settings, a hook and both
		// registries, none of which a command-only publication may change.
		sentinels bool
		// stray places a regular file holding the Go command image beside the target, as an interrupted publication
		// might leave under another name.
		stray bool
		// pluginRoot publishes with an installed plugin root and its manifest, for which the renderer adds a breadcrumb.
		pluginRoot bool
		// unreadableRegistry places a directory at the config registry path: legacy-only evidence a commit ignores.
		unreadableRegistry bool
		// rerun publishes a second time after the first and expects the second to change nothing.
		rerun bool
		want  cpeTOutcome
	}{
		// Catches a launcher written with another mode or other bytes than the renderer's, directories created with
		// the creation mask's default permission, or the updater published beside it.
		"success: an absent launcher in a fresh home is created with the renderer's bytes, mode 0600 and private directories": {
			want: cpeTCreated,
		},
		// Catches a publication that needs a fresh home.
		"success: an absent launcher beside a committed history is created": {
			history: cpeTCommitted, want: cpeTCreated,
		},
		// Catches a target whose inode, mode, bytes or modification time changed, and an entry added to or removed
		// from its directory.
		"success: equal bytes and mode keep the inode and modification time": {
			history: cpeTCommitted, launcher: cpeTGoCommand, want: cpeTKept,
		},
		// Catches a command-only home refused or rewritten on a second setup.
		"success: a second publication in a command-only home is a no-op": {
			launcher: cpeTGoCommand, want: cpeTKept,
		},
		// Catches a rerun whose result is not the unchanged tree: a target whose inode, mode, bytes or modification
		// time changed, or an entry added to or removed from its directory.
		"success: a rerun after a completed publication changes nothing": {
			rerun: true, want: cpeTCreated,
		},
		// Catches a target left at mode 0644 or at the prior inode, and a prior inode whose mode or bytes changed.
		"success: identical bytes with mode 0644 end as a new private file": {
			history: cpeTCommitted, launcher: cpeTGoCommand, mode: 0o644, want: cpeTReplaced,
		},
		// Catches a target that keeps its executable bit or its inode because the bytes are equal.
		"success: identical bytes with mode 0700 end as a new private file": {
			history: cpeTCommitted, launcher: cpeTGoCommand, mode: 0o700, want: cpeTReplaced,
		},
		// Catches a read-only prior file left at the target, and a prior inode whose mode or bytes changed.
		"success: identical bytes with mode 0400 end as a new private file": {
			history: cpeTCommitted, launcher: cpeTGoCommand, mode: 0o400, want: cpeTReplaced,
		},
		// Catches a target left at the prior inode, and a prior inode whose bytes changed.
		"success: the Node command launcher is replaced after a commit": {
			history: cpeTCommitted, launcher: cpeTNodeCommand, want: cpeTReplaced,
		},
		// Catches a prefix of the image taken for a completed publication.
		"success: partial Go bytes left by an interrupted publication are replaced": {
			history: cpeTCommitted, launcher: cpeTGoCommandPart, want: cpeTReplaced,
		},
		// Catches a publication judged complete from a file other than the target.
		"success: a stray copy beside an absent target is not a completed publication": {
			history: cpeTCommitted, stray: true, want: cpeTCreated,
		},
		// Catches an entry added or removed, or a recorded mode, bytes, inode or modification time that changed, anywhere
		// but at the command launcher and the directories above it; the existing consumer inputs are among them.
		"success: the updater, the breadcrumb and other gateway files stay as they were": {
			history: cpeTCommitted, sentinels: true, want: cpeTCreated,
		},
		// Catches a publication after which any other image the renderer returns is present.
		"success: a publication naming a plugin root changes only the command launcher": {
			history: cpeTCommitted, pluginRoot: true, want: cpeTCreated,
		},
		// Catches a target validation skipped because a commit authorized publication, and a link followed.
		"error: a symlinked target is refused beside an unreadable legacy-only registry": {
			history: cpeTCommitted, unreadableRegistry: true, launcher: cpeTLinkToGoCommand, want: cpeTRefused,
		},
		// Catches a directory at the target removed or published into.
		"error: a directory at the target is refused": {
			history: cpeTCommitted, launcher: cpeTDirectory, want: cpeTRefused,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			command, _ := h.goImages(t)
			if command.Mode != 0o600 {
				t.Fatalf("fixture precondition: the renderer's command launcher mode is %v, want 0600", command.Mode)
			}
			cpeTPlaceHistory(t, h.gatewayHome, tt.history)
			h.place(t, h.launcher, tt.launcher)
			if tt.mode != 0 {
				if err := os.Chmod(h.launcher, tt.mode); err != nil {
					t.Fatal(err)
				}
			}
			if tt.unreadableRegistry {
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{directory: true})
			}
			if tt.sentinels {
				h.place(t, h.updater, cpeTNodeUpdater)
				sinsTWrite(t, h.breadcrumb, []byte(`{"schemaVersion":1,"name":"model-gateway"}`+"\n"), 0o600)
				sinsTWrite(t, filepath.Join(h.gatewayHome, "bin", "model-gateway"), []byte("stable sentinel\n"), 0o755)
				sinsTWrite(t, filepath.Join(h.gatewayHome, "catalog.json"), []byte("{}\n"), 0o600)
				hook := filepath.Join(h.home, ".claude", "hooks", "session-start.sh")
				sinsTWrite(t, hook, []byte("#!/bin/sh\necho hook sentinel\n"), 0o700)
				sinsTWrite(t, filepath.Join(h.home, ".claude", "settings.json"),
					[]byte(`{"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"`+hook+`"}]}]}}`+"\n"), 0o600)
				// A commit ignores the registries, so legacy entries in both stay what they are.
				h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
			}
			stray := filepath.Join(h.gatewayHome, ".model-gateway.js.interrupted")
			if tt.stray {
				sinsTWrite(t, stray, command.Data, 0o600)
			}
			p := h.publication()
			if tt.pluginRoot {
				p.PluginRoot = filepath.Join(h.root, "plugin")
				p.Manifest = []byte(`{"name":"model-gateway","version":"` + cpeTVersion + `"}`)
				if images, err := PublisherFiles(p); err != nil || len(images) != 3 || images[2].Path != h.breadcrumb {
					t.Fatalf("fixture precondition: PublisherFiles() with a plugin root = %d images, %v; want three ending in %s", len(images), err, h.breadcrumb)
				}
			}
			cpeTAge(t, h.root)

			// The prior target stays open, so that what became of its inode can be observed after a replacement.
			var prior *os.File
			var priorData []byte
			if info, err := os.Lstat(h.launcher); err == nil && info.Mode().IsRegular() {
				priorData = h.imageBytes(t, tt.launcher)
				if prior, err = os.OpenFile(h.launcher, os.O_RDONLY|syscall.O_NOFOLLOW, 0); err != nil {
					t.Fatalf("fixture: open the prior target: %v", err)
				}
				defer func() { _ = prior.Close() }()
			}
			before := cpeTTree(t, h.root)
			resolver := h.resolver()
			publish := func() error {
				return cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
					return cpeTPublishCommandCall(t, ctx, resolver, p)
				})
			}

			err := publish()
			if tt.want == cpeTRefused {
				cpeTCheckDiagnostic(t, "publication", err, cpeTPublishFailure, h.launcher, h.competitors()...)
				cpeTUnchanged(t, "a refused publication", h.root, before)
				return
			}
			if err != nil {
				t.Fatalf("publication = %v; want nil", err)
			}
			after := cpeTTree(t, h.root)
			rel := func(path string) string {
				r, err := filepath.Rel(h.root, path)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			target := rel(h.launcher)

			// The target holds exactly the renderer's command image as a regular 0600 file.
			got := after[target]
			if got.Mode != command.Mode || got.Digest != sinsTDigest(command.Data) {
				t.Errorf("target = mode %v digest %s; want mode %v digest %s", got.Mode, got.Digest, command.Mode, sinsTDigest(command.Data))
			}

			// Every entry the publication may change, and every entry it may add: the target, each missing directory
			// above it, created private, and the nearest directory that already existed.
			mayChange := []string{target}
			added := []string{target}
			for dir := h.gatewayHome; ; dir = filepath.Dir(dir) {
				if _, existed := before[rel(dir)]; existed {
					mayChange = append(mayChange, rel(dir))
					break
				}
				added = append(added, rel(dir))
				if entry := after[rel(dir)]; entry.Mode != fs.ModeDir|0o700 {
					t.Errorf("created directory %s has mode %v; want %v", dir, entry.Mode, fs.ModeDir|0o700)
				}
			}
			switch tt.want {
			case cpeTCreated:
				if _, existed := before[target]; existed {
					t.Fatalf("fixture: the target existed before a row that expects its creation")
				}
				if tt.stray && got.Inode == before[rel(stray)].Inode && got.Dev == before[rel(stray)].Dev {
					t.Errorf("the target is the stray file's inode; want a publication of its own")
				}
			case cpeTKept:
				mayChange = nil
				if diff := gocmp.Diff(before[target], got); diff != "" {
					t.Errorf("an equal target changed (-before +after):\n%s", diff)
				}
			case cpeTReplaced:
				old := before[target]
				if got.Dev == old.Dev && got.Inode == old.Inode {
					t.Errorf("the target keeps inode %d; want a new file renamed over it", got.Inode)
				}
				// The prior inode was neither chmodded nor rewritten.
				info, err := prior.Stat()
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(io.NewSectionReader(prior, 0, info.Size()+1))
				if err != nil {
					t.Fatal(err)
				}
				if info.Mode() != old.Mode || string(data) != string(priorData) {
					t.Errorf("the prior inode now has mode %v and %d bytes; want its own mode %v and %d bytes unchanged", info.Mode(), len(data), old.Mode, len(priorData))
				}
			}

			// No entry outside mayChange changed, and none but the expected ones appeared or disappeared.
			wantKeys := slices.Sorted(maps.Keys(before))
			for _, key := range added {
				if !slices.Contains(wantKeys, key) {
					wantKeys = append(wantKeys, key)
				}
			}
			slices.Sort(wantKeys)
			if diff := gocmp.Diff(wantKeys, slices.Sorted(maps.Keys(after))); diff != "" {
				t.Errorf("entries after the publication (-want +got):\n%s", diff)
			}
			for key, entry := range before {
				if slices.Contains(mayChange, key) {
					continue
				}
				if diff := gocmp.Diff(entry, after[key]); diff != "" {
					t.Errorf("publication changed %s (-before +after):\n%s", key, diff)
				}
			}

			if tt.rerun {
				// The tree is aged again, so that a file created and removed by the second publication within the
				// file system's timestamp tick still changes its directory's modification time.
				cpeTAge(t, h.root)
				after = cpeTTree(t, h.root)
				err := publish()
				if err != nil {
					t.Fatalf("second publication = %v; want nil", err)
				}
				cpeTUnchanged(t, "a second publication", h.root, after)
			}
		})
	}
}
