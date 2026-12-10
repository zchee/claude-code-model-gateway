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

package venue

import (
	"io/fs"
	"path/filepath"
	"syscall"
	"testing"
	"testing/fstest"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestCheck(t *testing.T) {
	home := "/account"
	if !filepath.IsAbs(home) {
		home = `C:\account`
	}
	calls := []string{
		"home",
		filepath.Join(home, ".model-gateway-test-venue"),
		filepath.Join(home, ".claude", "model-gateway"),
		filepath.Join(home, ".claude", "claude-model-gateway"),
		"18764", "18765",
	}
	tests := map[string]struct {
		homeErr, attestErr, stateErr, portErr error
		badHome                               string
		statePresent                          bool
		mode                                  fs.FileMode
		busy                                  string
		reason                                string
		steps                                 int
	}{
		"success: attested and idle":             {steps: 6},
		"error: home lookup":                     {homeErr: fs.ErrPermission, reason: "cannot establish account home", steps: 1},
		"error: relative home":                   {badHome: "relative", reason: "account home is not a clean absolute path", steps: 1},
		"error: dot component":                   {badHome: home + "/./user", reason: "account home is not a clean absolute path", steps: 1},
		"error: symlink before parent component": {badHome: home + "/link/../user", reason: "account home is not a clean absolute path", steps: 1},
		"error: doubled separator":               {badHome: home + "//user", reason: "account home is not a clean absolute path", steps: 1},
		"error: trailing separator":              {badHome: home + "/", reason: "account home is not a clean absolute path", steps: 1},
		"error: missing attestation":             {attestErr: fs.ErrNotExist, reason: "attestation missing", steps: 2},
		"error: inaccessible attestation":        {attestErr: fs.ErrPermission, reason: "cannot inspect attestation", steps: 2},
		"error: symlink attestation":             {mode: fs.ModeSymlink, reason: "attestation is not a regular file", steps: 2},
		"error: directory attestation":           {mode: fs.ModeDir, reason: "attestation is not a regular file", steps: 2},
		"error: gateway state":                   {statePresent: true, reason: "gateway state present", steps: 3},
		"error: inaccessible state":              {stateErr: fs.ErrPermission, reason: "cannot inspect gateway state", steps: 3},
		"error: first port busy":                 {busy: "18764", reason: "TCP port 18764 has a listener", steps: 5},
		"error: second port busy":                {busy: "18765", reason: "TCP port 18765 has a listener", steps: 6},
		"error: port table unavailable":          {portErr: fs.ErrPermission, reason: "cannot inspect TCP port 18764", steps: 5},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var gotCalls []string
			lookup := func() (string, error) {
				gotCalls = append(gotCalls, "home")
				if tc.badHome != "" {
					return filepath.FromSlash(tc.badHome), nil
				}
				return home, tc.homeErr
			}
			lstat := func(path string) (fs.FileInfo, error) {
				gotCalls = append(gotCalls, path)
				if path == calls[1] {
					if tc.attestErr != nil {
						return nil, tc.attestErr
					}
					return fs.Lstat(fstest.MapFS{"marker": {Mode: tc.mode}}, "marker")
				}
				if tc.stateErr != nil || tc.statePresent {
					return nil, tc.stateErr
				}
				return nil, fs.ErrNotExist
			}
			listen := func(port string) (bool, error) {
				gotCalls = append(gotCalls, port)
				return port == tc.busy, tc.portErr
			}
			if diff := gocmp.Diff(tc.reason, check(lookup, lstat, listen)); diff != "" {
				t.Errorf("reason (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(calls[:tc.steps], gotCalls); diff != "" {
				t.Errorf("probe order (-want +got):\n%s", diff)
			}
		})
	}
}

func TestVenueRejectsEitherGatewayHome(t *testing.T) {
	home := "/account"
	if !filepath.IsAbs(home) {
		home = `C:\account`
	}
	marker := filepath.Join(home, ".model-gateway-test-venue")
	legacy := filepath.Join(home, ".claude", "model-gateway")
	goHome := filepath.Join(home, ".claude", "claude-model-gateway")
	tests := map[string]struct {
		path string
		mode fs.FileMode
		err  error
		want string
	}{
		"success: both absent":        {},
		"error: legacy directory":     {legacy, fs.ModeDir, nil, "gateway state present"},
		"error: Go directory":         {goHome, fs.ModeDir, nil, "gateway state present"},
		"error: legacy regular file":  {legacy, 0, nil, "gateway state present"},
		"error: Go regular file":      {goHome, 0, nil, "gateway state present"},
		"error: legacy dangling link": {legacy, fs.ModeSymlink, nil, "gateway state present"},
		"error: Go dangling link":     {goHome, fs.ModeSymlink, nil, "gateway state present"},
		"error: legacy lstat denied":  {legacy, 0, syscall.EACCES, "cannot inspect gateway state"},
		"error: Go lstat denied":      {goHome, 0, syscall.EACCES, "cannot inspect gateway state"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			entries := fstest.MapFS{"marker": {}, "gateway": {Mode: tc.mode, Data: []byte("missing-target")}}
			var paths, ports []string
			lstat := func(path string) (fs.FileInfo, error) {
				paths = append(paths, path)
				switch path {
				case marker:
					return fs.Lstat(entries, "marker")
				case tc.path:
					if tc.err != nil {
						return nil, &fs.PathError{Op: "lstat", Path: path, Err: tc.err}
					}
					return fs.Lstat(entries, "gateway")
				default:
					return nil, fs.ErrNotExist
				}
			}
			listen := func(port string) (bool, error) {
				// A port probe before both directory observations must fail even if the guard refuses later.
				if tc.want != "" {
					t.Fatalf("probed port %s before refusing unsafe state", port)
				}
				if diff := gocmp.Diff([]string{marker, legacy, goHome}, paths); diff != "" {
					t.Fatalf("lstat before port %s (-want +got):\n%s", port, diff)
				}
				ports = append(ports, port)
				return false, nil
			}
			if diff := gocmp.Diff(tc.want, check(func() (string, error) { return home, nil }, lstat, listen)); diff != "" {
				t.Errorf("reason (-want +got):\n%s", diff)
			}
			if tc.want == "" {
				if diff := gocmp.Diff([]string{"18764", "18765"}, ports); diff != "" {
					t.Errorf("ports (-want +got):\n%s", diff)
				}
			}
		})
	}
}
