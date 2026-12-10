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
	"os"
	"path/filepath"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// sinsTUnversioned is the exact refusal of a build that is not a release.
const sinsTUnversioned = "cannot install an unversioned model-gateway build"

func TestInstallReleaseRequired(t *testing.T) {
	t.Run("CheckRelease", func(t *testing.T) {
		tests := map[string]struct {
			version string
			valid   bool
		}{
			// Catches a check that refuses an ordinary release.
			"success: release": {version: "1.2.3", valid: true},
			// Catches a check that refuses a zero major version.
			"success: first Go release": {version: "0.57.0", valid: true},
			// Catches a check that takes every 0.0.0 for a development build.
			"success: zero release": {version: "0.0.0", valid: true},
			// Catches a check that allows one digit per component.
			"success: multi-digit components": {version: "10.20.300", valid: true},
			// Catches a check that refuses every prerelease.
			"success: prerelease": {version: "1.2.3-rc.1", valid: true},
			// Catches a check that refuses a single 0, a hyphen or a leading zero in an alphanumeric identifier.
			"success: single zero and alphanumeric identifier": {version: "1.2.3-0.x-y.0a", valid: true},
			// Catches a check that refuses build metadata.
			"success: metadata": {version: "1.2.3+build.5", valid: true},
			// Catches a check that applies the numeric leading-zero rule to metadata or refuses dirty as a substring.
			"success: metadata with leading zeros and dirty as a substring": {version: "1.2.3+001.0dirty.dirtyx", valid: true},
			// Catches a check that refuses a prerelease and metadata together.
			"success: prerelease and metadata": {version: "1.2.3-alpha.1+exp.sha.5114f85", valid: true},
			// Catches a check that refuses every dev prerelease rather than the development version alone.
			"success: dev prerelease of a real release": {version: "1.2.3-dev", valid: true},
			// Catches a check that takes fourteen digits without a revision for a pseudo-version.
			"success: timestamp-like prerelease": {version: "1.2.3-20240101000000", valid: true},
			// Catches a check that accepts a build without any version.
			"error: empty": {version: ""},
			// Catches a check that strips a leading v, as the build-info path does.
			"error: leading v": {version: "v1.2.3"},
			// Catches a check that accepts fewer than three components.
			"error: two components": {version: "1.2"},
			// Catches a check that accepts a prefix of three components.
			"error: four components": {version: "1.2.3.4"},
			// Catches a check that uses the substring match of install.ParseVersion.
			"error: text around": {version: "release 1.2.3"},
			// Catches a check that trims the version first.
			"error: leading space": {version: " 1.2.3"},
			// Catches a check that trims a line end.
			"error: trailing LF": {version: "1.2.3\n"},
			// Catches a check that accepts a leading zero in the major component.
			"error: leading zero major": {version: "01.2.3"},
			// Catches a check that accepts a leading zero in the minor component.
			"error: leading zero minor": {version: "1.02.3"},
			// Catches a check that accepts a leading zero in the patch component.
			"error: leading zero patch": {version: "1.2.03"},
			// Catches a check that accepts a numeric prerelease identifier with a leading zero.
			"error: numeric prerelease leading zero": {version: "1.2.3-01"},
			// Catches a check that accepts a hyphen without a prerelease.
			"error: empty prerelease": {version: "1.2.3-"},
			// Catches a check that accepts a plus without metadata.
			"error: empty metadata": {version: "1.2.3+"},
			// Catches a check that accepts an empty prerelease identifier.
			"error: empty prerelease identifier": {version: "1.2.3-rc..1"},
			// Catches a check that accepts an empty metadata identifier.
			"error: empty metadata identifier": {version: "1.2.3+a..b"},
			// Catches a check that accepts characters outside [0-9A-Za-z-].
			"error: underscore in identifier": {version: "1.2.3-rc_1"},
			// Catches a check that splits metadata at the last plus.
			"error: second plus in metadata": {version: "1.2.3+a+b"},
			// Catches a check that accepts Unicode digits.
			"error: non-ASCII digit": {version: "1.2.\u0663"},
			// Catches a check that accepts Unicode letters.
			"error: non-ASCII prerelease": {version: "1.2.3-\u00e9"},
			// Catches a check that accepts the development version.
			"error: development version": {version: "0.0.0-dev"},
			// Catches a check that accepts the development version once it carries a revision.
			"error: development version with commit": {version: "0.0.0-dev+0123456789abcdef0123456789abcdef01234567"},
			// Catches a check that accepts a linker-supplied dirty release, as version.String does.
			"error: dirty linker version": {version: "1.2.3+dirty"},
			// Catches a check that refuses dirty only as the whole metadata.
			"error: dirty metadata component": {version: "1.2.3+build.dirty"},
			// Catches a check that accepts the dirty form of an incompatible module.
			"error: incompatible dirty metadata": {version: "2.0.0+incompatible.dirty"},
			// Catches a check that accepts the pseudo-version of an untagged module.
			"error: pseudo-version without a tag": {version: "0.0.0-20240101000000-abcdef123456"},
			// Catches a check that recognizes pseudo-versions only on a zero base.
			"error: pseudo-version on a major base": {version: "2.0.0-20240101000000-abcdef123456"},
			// Catches a check that misses the pseudo-version form after a release.
			"error: pseudo-version after a release": {version: "1.2.4-0.20240101000000-abcdef123456"},
			// Catches a check that misses the pseudo-version form after a prerelease.
			"error: pseudo-version after prerelease": {version: "1.2.4-rc.1.0.20240101000000-abcdef123456"},
			// Catches a check that matches pseudo-versions without first removing metadata.
			"error: pseudo-version with its metadata": {version: "1.2.4-0.20240101000000-abcdef123456+incompatible"},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				err := sinsTCheckReleaseCall(t, tt.version)
				if tt.valid {
					if err != nil {
						t.Errorf("CheckRelease(%q) = %v; want nil", tt.version, err)
					}
					return
				}
				if err == nil || err.Error() != sinsTUnversioned {
					t.Errorf("CheckRelease(%q) = %v; want %q", tt.version, err, sinsTUnversioned)
				}
			})
		}
	})

	t.Run("Install", func(t *testing.T) {
		// Both homes: a fresh home with nothing below it, and a home that already holds an installed executable, a
		// retained backup and the publication directory but no lock file yet.
		homes := map[string]func(t *testing.T, home string){
			"fresh": func(*testing.T, string) {},
			"populated": func(t *testing.T, home string) {
				bin := filepath.Join(home, ".claude", "claude-model-gateway", "bin")
				sinsTWrite(t, filepath.Join(bin, "model-gateway"), []byte("installed image bytes\n"), 0o755)
				sinsTWrite(t, filepath.Join(bin, "model-gateway.old-0.9.0-1"), []byte("retained image bytes\n"), 0o755)
			},
		}
		// Each row catches an installer that creates the gateway home, the publication directory or the lock file, or
		// reaches a barrier or a sync, before it has refused the build; the comment names what else it catches.
		tests := map[string]struct {
			home    string
			version string
		}{
			// Catches an installer that trusts version.String, which keeps a linker-supplied dirty release verbatim, on a fresh home.
			"error: linker-supplied dirty release on a fresh home": {home: "fresh", version: "1.2.3+dirty"},
			// Catches an installer that refuses the development version only without its revision, on a fresh home.
			"error: development build on a fresh home": {home: "fresh", version: "0.0.0-dev+0123456789abcdef0123456789abcdef01234567"},
			// Catches an installer that misses a pseudo-version supplied by the linker, on a fresh home.
			"error: pseudo-version on a fresh home": {home: "fresh", version: "0.0.0-20240101000000-abcdef123456"},
			// Catches an installer that treats a missing version as a release, on a fresh home.
			"error: no version on a fresh home": {home: "fresh", version: ""},
			// Catches an installer that trusts version.String, which keeps a linker-supplied dirty release verbatim, on a populated home.
			"error: linker-supplied dirty release on a populated home": {home: "populated", version: "1.2.3+dirty"},
			// Catches an installer that refuses the development version only without its revision, on a populated home.
			"error: development build on a populated home": {home: "populated", version: "0.0.0-dev+0123456789abcdef0123456789abcdef01234567"},
			// Catches an installer that misses a pseudo-version supplied by the linker, on a populated home.
			"error: pseudo-version on a populated home": {home: "populated", version: "0.0.0-20240101000000-abcdef123456"},
			// Catches an installer that treats a missing version as a release, on a populated home.
			"error: no version on a populated home": {home: "populated", version: ""},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				version := tt.version
				root := t.TempDir()
				home := filepath.Join(root, "home")
				sinsTMkdir(t, home, 0o700)
				homes[tt.home](t, home)
				// Not an executable: even a wrong installer that ran it could not take it for a release.
				source := filepath.Join(root, "source", "model-gateway")
				sinsTWrite(t, source, []byte("not an executable image\n"), 0o644)
				opts := Options{
					Paths:      sinsTResolver(map[string]string{"HOME": home}),
					Executable: source,
					Version:    version,
					Environ:    []string{"SINST_FIXTURE_TOKEN=unused"},
				}
				before := sinsTTree(t, root)

				replaced, err := sinsTInstallCall(t, t.Context(), opts)
				if replaced || err == nil || err.Error() != sinsTUnversioned {
					t.Errorf("Install(%q) = %v, %v; want false, %q", version, replaced, err, sinsTUnversioned)
				}
				if diff := gocmp.Diff(before, sinsTTree(t, root)); diff != "" {
					t.Errorf("Install(%q) touched the filesystem before refusing (-before +after):\n%s", version, diff)
				}

				var mu sync.Mutex
				var calls []string
				transition := func(point string) error {
					mu.Lock()
					defer mu.Unlock()
					calls = append(calls, "transition "+point)
					return nil
				}
				syncFile := func(f *os.File) error {
					mu.Lock()
					calls = append(calls, "sync")
					mu.Unlock()
					return f.Sync()
				}
				replaced, err = sinsTTransactionCall(t, t.Context(), opts, transition, syncFile)
				if replaced || err == nil || err.Error() != sinsTUnversioned {
					t.Errorf("install(%q) = %v, %v; want false, %q", version, replaced, err, sinsTUnversioned)
				}
				if diff := gocmp.Diff([]string(nil), calls); diff != "" {
					t.Errorf("install(%q) reached the transaction before refusing (-want +got):\n%s", version, diff)
				}
				if diff := gocmp.Diff(before, sinsTTree(t, root)); diff != "" {
					t.Errorf("install(%q) touched the filesystem before refusing (-before +after):\n%s", version, diff)
				}
			})
		}
	})
}
