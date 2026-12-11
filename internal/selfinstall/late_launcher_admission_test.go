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
	"fmt"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
)

func TestGoStateInitializationRechecksLateLauncherEvidence(t *testing.T) {
	tests := map[string]struct {
		linked, updater, replaced, wrongMode bool
	}{
		"error: Node command appears at the absent name":                     {},
		"error: Node updater appears at the absent name under linked config": {linked: true, updater: true},
		"error: retired command is replaced by Node":                         {replaced: true},
		"error: retired updater appears at an unsafe mode":                   {updater: true, wrongMode: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := racePublicationHome(t, tc.linked)
			sinsTMkdir(t, h.gatewayHome, 0o700)
			path, image := h.launcher, cpeTNodeCommand
			if tc.updater {
				path, image = h.updater, cpeTNodeUpdater
			}
			if tc.replaced {
				h.place(t, path, cpeTGoCommand)
			}
			var before map[string]cpeTEntry
			r := h.resolver()
			err := WithEligibleHome(t.Context(), r, func(ctx context.Context) error {
				if tc.replaced {
					if err := os.Rename(path, path+".old"); err != nil {
						t.Fatal(err)
					}
				}
				if tc.wrongMode {
					h.place(t, path, cpeTGoUpdater)
					if err := os.Chmod(path, 0o640); err != nil {
						t.Fatal(err)
					}
				} else {
					h.place(t, path, image)
				}
				before = cpeTTree(t, h.root)
				return cpeTInitializeGoState(ctx, r)
			})
			if before == nil {
				t.Fatalf("fixture did not reach the locked operation: %v", err)
			}
			if tc.wrongMode {
				if !errors.Is(err, fs.ErrPermission) {
					t.Errorf("initialize Go state = %v; want permission error", err)
				}
			} else {
				cpeTCheckRefusal(t, "initialize Go state", err)
				cause, more := FormatLegacyCause(err)
				if diff := gocmp.Diff(fmt.Sprintf("%q is the Node plugin's launcher", path), cause); diff != "" || more {
					t.Errorf("legacy cause (-want +got):\n%s; more=%v", diff, more)
				}
			}
			if errors.Is(err, configanchor.ErrChanged) {
				t.Errorf("launcher evidence should be classified, got %v", err)
			}
			cpeTUnchanged(t, "late launcher refusal", h.root, before)
		})
	}
}

func racePublicationHome(t *testing.T, linked bool) *cpeTHome {
	t.Helper()
	if !linked {
		return cpeTNewHome(t)
	}
	account, err := user.LookupId(strconv.Itoa(os.Geteuid()))
	if err != nil || !filepath.IsAbs(account.HomeDir) || account.HomeDir == "/" {
		t.Fatalf("resolve trusted fixture parent: %v", err)
	}
	base, err := os.MkdirTemp(account.HomeDir, ".gateway-publish-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(base); err != nil {
			t.Error(err)
		}
	})
	h := cpeTNewHomeAt(t, base)
	sinsTMkdir(t, filepath.Join(h.root, "storage"), 0o700)
	if err := os.Symlink("../storage", filepath.Join(h.home, ".claude")); err != nil {
		t.Fatal(err)
	}
	return h
}
