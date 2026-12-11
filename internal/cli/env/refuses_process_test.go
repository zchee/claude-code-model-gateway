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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestEnvRefusesBeforeWriting(t *testing.T) {
	type refusalMode int
	const (
		legacyRegistry refusalMode = iota
		rolledBackJournal
		truncatedRegistry
		symlinkedLauncher
		invalidJournal
	)

	tests := map[string]struct {
		mode         refusalMode
		flags        map[string]bool
		alsoRegistry bool
	}{
		"error: --write-project refuses legacy registry before any write": {
			mode:  legacyRegistry,
			flags: map[string]bool{"--write-project": true},
		},
		"error: --write-user preview refuses legacy registry before any write": {
			mode:  legacyRegistry,
			flags: map[string]bool{"--write-user": true},
		},
		"error: --write-user --reconcile refuses legacy registry before any write": {
			mode:  legacyRegistry,
			flags: map[string]bool{"--write-user": true, "--reconcile": true},
		},
		"error: --remove with absent settings refuses legacy registry before any write": {
			mode:  legacyRegistry,
			flags: map[string]bool{"--remove": true},
		},
		"error: --remove --write-user with absent settings refuses legacy registry before any write": {
			mode:  legacyRegistry,
			flags: map[string]bool{"--remove": true, "--write-user": true},
		},
		"error: --write-project refuses rolled-back journal without legacy registry": {
			mode:  rolledBackJournal,
			flags: map[string]bool{"--write-project": true},
		},
		"error: --write-user preview refuses rolled-back journal without legacy registry": {
			mode:  rolledBackJournal,
			flags: map[string]bool{"--write-user": true},
		},
		"error: --write-user --reconcile refuses rolled-back journal without legacy registry": {
			mode:  rolledBackJournal,
			flags: map[string]bool{"--write-user": true, "--reconcile": true},
		},
		"error: --remove with absent settings refuses rolled-back journal before any write": {
			mode:  rolledBackJournal,
			flags: map[string]bool{"--remove": true},
		},
		"error: --write-project reports only rolled-back history beside a legacy registration": {
			mode:         rolledBackJournal,
			flags:        map[string]bool{"--write-project": true},
			alsoRegistry: true,
		},
		"error: truncated registry reports failing input without contents or writes": {
			mode:  truncatedRegistry,
			flags: map[string]bool{"--write-project": true},
		},
		"error: symlinked launcher reports failing launcher without writes": {
			mode:  symlinkedLauncher,
			flags: map[string]bool{"--write-user": true},
		},
		"error: invalid journal reports gateway home without writes": {
			mode:  invalidJournal,
			flags: map[string]bool{"--remove": true},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := envCLITNewFixture(t)
			var wantErr string
			switch tt.mode {
			case legacyRegistry:
				f.placeLegacyRegistry(t)
				wantErr = envCLITLegacyRefusal + fmt.Sprintf("model-gateway: cause: %q registers model-gateway@eigenwise-toolshed (scope user, install path \"/installs/0.52.0\" is missing).\n", f.cacheRegistry)
			case rolledBackJournal:
				f.placeJournal(t, true, false)
				if tt.alsoRegistry {
					f.placeLegacyRegistry(t)
				}
				wantErr = envCLITLegacyRefusal + fmt.Sprintf("model-gateway: cause: migration history at %q is rolled-back.\n", filepath.Join(f.legacyHome, "migration"))
			case truncatedRegistry:
				f.writeFile(t, f.cacheRegistry, `{"plugins":{"model-gateway@eigenwise-toolshed":[`, 0o600)
				wantErr = "model-gateway: cannot verify model-gateway installation at " + f.cacheRegistry
			case symlinkedLauncher:
				elsewhere := filepath.Join(f.root, "elsewhere-launcher.js")
				f.writeFile(t, elsewhere, "#!/usr/bin/env node\n", 0o600)
				f.mkdir(t, f.legacyHome, 0o700)
				if err := os.Symlink(elsewhere, f.launcher); err != nil {
					t.Fatal(err)
				}
				wantErr = "model-gateway: cannot verify model-gateway installation at " + f.launcher
			case invalidJournal:
				f.placeJournal(t, false, true)
				wantErr = "model-gateway: cannot verify model-gateway installation at " + f.legacyHome
			}
			before := f.tree(t)

			got := f.run(t, nil, tt.flags)
			if got.Code != 1 {
				t.Errorf("exit code = %d, want 1 (stderr: %q)", got.Code, got.Stderr)
			}
			if got.Stdout != "" {
				t.Errorf("stdout = %q, want empty", got.Stdout)
			}
			switch tt.mode {
			case legacyRegistry, rolledBackJournal:
				if diff := gocmp.Diff(wantErr, got.Stderr); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			default:
				if !strings.HasPrefix(got.Stderr, wantErr) || !strings.HasSuffix(got.Stderr, "\n") {
					t.Errorf("stderr = %q, want prefix %q ending in LF", got.Stderr, wantErr)
				}
				if strings.Contains(got.Stderr, `model-gateway@eigenwise-toolshed`) {
					t.Errorf("stderr leaked file contents: %q", got.Stderr)
				}
			}
			f.checkUnchanged(t, "refused env mutation", before)
		})
	}
}
