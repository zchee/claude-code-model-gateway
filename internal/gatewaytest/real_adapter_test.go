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

//go:build process

package gatewaytest_test

import (
	"crypto/sha256"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

func TestRealAdapterNodeLifecycleEnvVectors(t *testing.T) {
	sandbox, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(sandbox, "home")
	cwd := filepath.Join(sandbox, "project")
	binDir := filepath.Join(sandbox, "bin")
	for _, dir := range []string{home, cwd, binDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	writePinned := func(rel string, body []byte, mode os.FileMode) gatewaytest.PinnedFile {
		t.Helper()
		full := filepath.Join(sandbox, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, body, mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(full, mode.Perm()); err != nil {
			t.Fatal(err)
		}
		return gatewaytest.PinnedFile{
			Path:   full,
			Mode:   mode.Perm(),
			SHA256: sha256.Sum256(body),
		}
	}

	nodeBytes := []byte("#!/bin/sh\necho node-ok\n")
	oldCLIBody := []byte("// old cli fixture\n")
	if runtime.GOOS == "linux" {
		loadedNode := false
		if sysNode, lookErr := exec.LookPath("node"); lookErr == nil {
			if resolved, evalErr := filepath.EvalSymlinks(sysNode); evalErr == nil {
				sysNode = resolved
			}
			if data, readErr := os.ReadFile(sysNode); readErr == nil && len(data) >= 4 && string(data[:4]) == "\x7fELF" {
				nodeBytes = data
				oldCLIBody = []byte("process.exit(0);\n")
				loadedNode = true
			}
		}
		if !loadedNode {
			shPath := "/bin/sh"
			if resolved, evalErr := filepath.EvalSymlinks(shPath); evalErr == nil {
				shPath = resolved
			}
			shBytes, readErr := os.ReadFile(shPath)
			if readErr != nil {
				t.Fatalf("read %s for staged fixture executable: %v", shPath, readErr)
			}
			nodeBytes = shBytes
			oldCLIBody = []byte("true\n")
		}
	}

	nodePin := writePinned(filepath.Join("bin", "node"), nodeBytes, 0o755)
	oldCLIPin := writePinned(filepath.Join("legacy", "bin", "model-gateway.js"), oldCLIBody, 0o644)
	stablePin := writePinned(filepath.Join("home", ".claude", "model-gateway", "bin", "model-gateway"), []byte("#!/bin/sh\necho stable-ok\n"), 0o755)

	pin := gatewaytest.RealFixturePin{
		CandidateRevision: "0123456789abcdef0123456789abcdef01234567",
		SourceCommit:      "abcdef0123456789abcdef0123456789abcdef01",
		OS:                runtime.GOOS,
		Arch:              runtime.GOARCH,
		SandboxRoot:       sandbox,
		Roles: map[gatewaytest.RealRole]gatewaytest.PinnedFile{
			gatewaytest.RealRoleNode:     nodePin,
			gatewaytest.RealRoleOldCLI:   oldCLIPin,
			gatewaytest.RealRoleStableGo: stablePin,
		},
	}
	adapter := gatewaytest.RealAdapter{Pin: pin}

	env := gatewaytest.Environment{
		"HOME":                         home,
		"PATH":                         binDir,
		"MODEL_GATEWAY_TEST_SANDBOX":   sandbox,
		"CODEX_GATEWAY_USAGE_ENDPOINT": "0",
	}
	if runtime.GOOS == "windows" {
		env["USERPROFILE"] = home
	}

	nodePath := nodePin.Path
	oldCLIPath := oldCLIPin.Path

	admitted := [][]string{
		{"start"},
		{"stop"},
		{"remote-control", "disable", "--confirm"},
		{"env", "--remove"},
		{"env", "--write-user"},
		{"env", "--remove", "--write-user"},
		{"env", "--write-project"},
		{"env", "--remove", "--write-project"},
		{"env", "--write-user", "--reconcile"},
	}

	for _, vec := range admitted {
		cmd := exec.Command(nodePath, append([]string{oldCLIPath}, vec...)...) //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
		cmd.Dir = cwd
		obs, err := adapter.Run(t.Context(), env, gatewaytest.RealRequest{
			Kind:    gatewaytest.RealInvokeNodeLifecycle,
			Cmd:     cmd,
			Timeout: gatewaytest.LifecycleRealFixtureTimeout,
		})
		if errors.Is(err, gatewaytest.ErrRealAdapterVector) {
			t.Fatalf("vector %v unexpectedly rejected as unallowlisted: %v", vec, err)
		}
		if runtime.GOOS != "linux" {
			if !errors.Is(err, gatewaytest.ErrRealAdapterUnsupported) || !obs.PreStartRefusal {
				t.Fatalf("vector %v non-linux result = (%+v, %v), want ErrRealAdapterUnsupported with PreStartRefusal", vec, obs, err)
			}
		} else if err != nil || obs.PreStartRefusal || obs.ExitCode == nil || *obs.ExitCode != 0 {
			t.Fatalf("vector %v linux result = (%+v, %v), want exit 0", vec, obs, err)
		}
	}

	rejected := [][]string{
		{"env"},
		{"env", "--remove", "--write-user", "--extra"},
		{"env", "--write-project", "--reconcile"},
		{"env", "--write-user", "--remove"},
		{"env", "--mode", "user"},
		{"status"},
		{"remote-control", "disable"},
		{"start", "--extra"},
	}

	for _, vec := range rejected {
		cmd := exec.Command(nodePath, append([]string{oldCLIPath}, vec...)...) //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
		cmd.Dir = cwd
		obs, err := adapter.Run(t.Context(), env, gatewaytest.RealRequest{
			Kind:    gatewaytest.RealInvokeNodeLifecycle,
			Cmd:     cmd,
			Timeout: gatewaytest.LifecycleRealFixtureTimeout,
		})
		if !errors.Is(err, gatewaytest.ErrRealAdapterVector) || !obs.PreStartRefusal || obs.PID != 0 {
			t.Fatalf("rejected vector %v = (%+v, %v), want ErrRealAdapterVector with PreStartRefusal and zero PID", vec, obs, err)
		}
	}

	t.Run("preserves environment and digest guards on env vectors", func(t *testing.T) {
		badEnv := maps.Clone(env)
		badEnv["CODEX_GATEWAY_USAGE_ENDPOINT"] = "https://example.invalid"
		cmd := exec.Command(nodePath, oldCLIPath, "env", "--remove") //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
		cmd.Dir = cwd
		obs, err := adapter.Run(t.Context(), badEnv, gatewaytest.RealRequest{
			Kind:    gatewaytest.RealInvokeNodeLifecycle,
			Cmd:     cmd,
			Timeout: gatewaytest.LifecycleRealFixtureTimeout,
		})
		if !errors.Is(err, gatewaytest.ErrUsageEndpoint) || !obs.PreStartRefusal {
			t.Fatalf("usage endpoint guard = (%+v, %v), want ErrUsageEndpoint", obs, err)
		}

		outsideHome := maps.Clone(env)
		outsideHome["HOME"] = filepath.Dir(sandbox)
		cmd2 := exec.Command(nodePath, oldCLIPath, "env", "--write-user") //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
		cmd2.Dir = cwd
		obs, err = adapter.Run(t.Context(), outsideHome, gatewaytest.RealRequest{
			Kind:    gatewaytest.RealInvokeNodeLifecycle,
			Cmd:     cmd2,
			Timeout: gatewaytest.LifecycleRealFixtureTimeout,
		})
		if !errors.Is(err, gatewaytest.ErrRealAdapterContext) || !obs.PreStartRefusal {
			t.Fatalf("HOME containment guard = (%+v, %v), want ErrRealAdapterContext", obs, err)
		}

		tampered := oldCLIPin.Path
		if err := os.WriteFile(tampered, []byte("// tampered\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd3 := exec.Command(nodePath, oldCLIPath, "env", "--write-user", "--reconcile") //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
		cmd3.Dir = cwd
		obs, err = adapter.Run(t.Context(), env, gatewaytest.RealRequest{
			Kind:    gatewaytest.RealInvokeNodeLifecycle,
			Cmd:     cmd3,
			Timeout: gatewaytest.LifecycleRealFixtureTimeout,
		})
		if !errors.Is(err, gatewaytest.ErrRealAdapterDigest) || !obs.PreStartRefusal {
			t.Fatalf("digest guard = (%+v, %v), want ErrRealAdapterDigest", obs, err)
		}
	})
}
