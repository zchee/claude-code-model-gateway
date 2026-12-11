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

//go:build (linux || darwin) && process

package setup_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/release"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
)

const (
	lateCleanRegistry       = `{"plugins":{}}`
	lateConflictingRegistry = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]}}`
	lateStopPreserved       = "intentional stop preserved"
	lateStopMarker          = `{"stoppedAt":"2026-12-01T00:00:00Z"}` + "\n"
)

// The evidence that appears after setup admitted the home and before it replaces the proxy.
const (
	lateNoEvidence = iota
	// lateResidueDuringDownload writes Node runtime residue into the existing legacy directory from the download
	// callback, before the staged proxy exists.
	lateResidueDuringDownload
	// lateRegistryDuringProbe has the installed proxy's own --version answer, the last version probe before the
	// replacement, write a Node registration into the plugin registry before it prints its version.
	lateRegistryDuringProbe
	// lateResidueDuringProbe has the same last probe write Node runtime residue into the legacy directory instead.
	lateResidueDuringProbe
)

func lateRegistryCause(registry string) string {
	return fmt.Sprintf("%q registers model-gateway@eigenwise-toolshed (scope user, install path \"/installs/0.52.0\" is missing)", registry)
}

// TestSetupRefusesNewEvidenceBeforeProxyInstall stages a newer proxy over an installed one in both staging branches
// (the default directory and an independent state directory) and on both exits (an active setup and a setup that
// preserves an intentional stop). Evidence that appears during the download or the last version probe must leave the
// installed proxy, its backups and the serving marker exactly as they were, and must not end in a start or in the
// preserved-stop success.
func TestSetupRefusesNewEvidenceBeforeProxyInstall(t *testing.T) {
	tests := map[string]struct {
		independent bool
		stopped     bool
		evidence    int
	}{
		"success: default directory, active setup installs the staged proxy":                   {},
		"success: default directory, preserved stop installs the staged proxy":                 {stopped: true},
		"success: independent state, active setup installs the staged proxy":                   {independent: true},
		"success: independent state, preserved stop installs the staged proxy":                 {independent: true, stopped: true},
		"error: default directory, active setup, residue during download":                      {evidence: lateResidueDuringDownload},
		"error: default directory, preserved stop, residue during download":                    {stopped: true, evidence: lateResidueDuringDownload},
		"error: independent state, active setup, residue during download":                      {independent: true, evidence: lateResidueDuringDownload},
		"error: independent state, preserved stop, residue during download":                    {independent: true, stopped: true, evidence: lateResidueDuringDownload},
		"error: default directory, active setup, registration during the last version probe":   {evidence: lateRegistryDuringProbe},
		"error: default directory, preserved stop, registration during the last version probe": {stopped: true, evidence: lateRegistryDuringProbe},
		"error: independent state, active setup, registration during the last version probe":   {independent: true, evidence: lateRegistryDuringProbe},
		"error: independent state, preserved stop, registration during the last version probe": {independent: true, stopped: true, evidence: lateRegistryDuringProbe},
		"error: default directory, active setup, residue during the last version probe":        {evidence: lateResidueDuringProbe},
		"error: default directory, preserved stop, residue during the last version probe":      {stopped: true, evidence: lateResidueDuringProbe},
		"error: independent state, active setup, residue during the last version probe":        {independent: true, evidence: lateResidueDuringProbe},
		"error: independent state, preserved stop, residue during the last version probe":      {independent: true, stopped: true, evidence: lateResidueDuringProbe},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			if tt.independent {
				f.stateDir = filepath.Join(f.root, "independent")
				f.env["MODEL_GATEWAY_STATE_DIR"] = f.stateDir
				f.proxyBin = filepath.Join(f.stateDir, "bin", "claude-code-proxy")
				f.servingMarker = filepath.Join(f.stateDir, "proxy-serving-version.txt")
				f.stopMarker = filepath.Join(f.stateDir, "intentionally-stopped.json")
			}
			f.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(int(setupMatTFreePort(t)))
			f.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(int(setupMatTFreePort(t)))
			legacy := filepath.Join(f.home, ".claude", "model-gateway")
			setupCliTMkdir(t, legacy, 0o700)
			setupCliTWriteFile(t, f.cacheRegistry, lateCleanRegistry, 0o600)
			if tt.stopped {
				setupCliTWriteFile(t, f.stopMarker, lateStopMarker, 0o600)
			}
			stageSrc := filepath.Join(f.root, "staged-proxy")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			witness := filepath.Join(f.root, "installed-proxy-probed")
			writeEvidence := ":"
			switch tt.evidence {
			case lateRegistryDuringProbe:
				writeEvidence = "printf '%s' " + setupCliTShellQuote(lateConflictingRegistry) + " > " + setupCliTShellQuote(f.cacheRegistry)
			case lateResidueDuringProbe:
				writeEvidence = "printf '%s' residue > " + setupCliTShellQuote(filepath.Join(legacy, "guardian.pid"))
			}
			setupCliTWriteFile(t, f.proxyBin, lateVersionScript("--version", "claude-code-proxy 0.8.0", witness, writeEvidence), 0o700)
			backup := filepath.Join(filepath.Dir(f.proxyBin), "claude-code-proxy.old-0.7.0-1")
			setupCliTWriteFile(t, backup, "existing backup\n", 0o700)
			setupCliTWriteFile(t, f.servingMarker, "0.7.1\n", 0o600)
			beforeProxy := readLateInstallFile(t, f.proxyBin)
			beforeMarker := readLateInstallFile(t, f.servingMarker)
			beforeBackup := readLateInstallFile(t, backup)
			beforeBackups := lateInstallEntries(t, filepath.Dir(f.proxyBin), "claude-code-proxy.old-*")

			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			// A zero snapshot ends the active route at its sign-in hint, before any pin or catalog work.
			lc.ReadStatus = func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) { return statuscore.Snapshot{}, nil }
			stage := lc.StageProxy
			var (
				stageCalls, starts int
				residueErr         error
			)
			lc.StageProxy = func(ctx context.Context, client release.Client, stageDir, goos, goarch string) (string, error) {
				stageCalls++
				if tt.evidence == lateResidueDuringDownload {
					residueErr = os.WriteFile(filepath.Join(legacy, "guardian.pid"), []byte("fixture residue\n"), 0o600)
				}
				return stage(ctx, client, stageDir, goos, goarch)
			}
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				starts++
				return launch.Outcome{OK: true}, nil
			}

			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), true)
			if !ok {
				return
			}

			if stageCalls != 1 || residueErr != nil {
				t.Fatalf("fixture: stage calls=%d residue write=%v; exit=%d stderr=%q", stageCalls, residueErr, code, f.errs.String())
			}
			if _, err := os.Stat(witness); tt.evidence >= lateRegistryDuringProbe && err != nil {
				t.Fatalf("fixture: the installed proxy was never probed: %v; exit=%d stderr=%q", err, code, f.errs.String())
			}
			if tt.evidence != lateNoEvidence {
				assertLateInstallUnchanged(t, f.proxyBin, beforeProxy)
				assertLateInstallUnchanged(t, f.servingMarker, beforeMarker)
				assertLateInstallUnchanged(t, backup, beforeBackup)
				if diff := gocmp.Diff(beforeBackups, lateInstallEntries(t, filepath.Dir(f.proxyBin), "claude-code-proxy.old-*")); diff != "" {
					t.Errorf("backup names changed (-want +got):\n%s", diff)
				}
				if code != 1 || starts != 0 || strings.Contains(f.log.String(), lateStopPreserved) {
					t.Errorf("want an explicit refusal with no start and no preserved-stop success: exit=%d starts=%d log=%q stderr=%q", code, starts, f.log.String(), f.errs.String())
				}
				cause := fmt.Sprintf("%q is a Node gateway runtime file", filepath.Join(legacy, "guardian.pid"))
				if tt.evidence == lateRegistryDuringProbe {
					cause = lateRegistryCause(f.cacheRegistry)
				}
				if want := migrate.LegacyInstallationMessage + "\nmodel-gateway: cause: " + cause + ".\n"; !strings.Contains(f.errs.String(), want) {
					t.Errorf("stderr %q does not contain %q", f.errs.String(), want)
				}
				return
			}
			wantStarts := 1
			if tt.stopped {
				wantStarts = 0
			}
			if code != 0 || starts != wantStarts || strings.Contains(f.log.String(), lateStopPreserved) != tt.stopped {
				t.Fatalf("clean setup did not complete: exit=%d starts=%d log=%q stderr=%q", code, starts, f.log.String(), f.errs.String())
			}
			got := readLateInstallFile(t, f.proxyBin)
			if diff := gocmp.Diff(readLateInstallFile(t, stageSrc).bytes, got.bytes); diff != "" {
				t.Errorf("clean setup installed another proxy (-want +got):\n%s", diff)
			}
			if os.SameFile(beforeProxy.info, got.info) {
				t.Error("clean setup did not replace the proxy entry")
			}
		})
	}
}

// TestSetupRefusesNewEvidenceBeforeStableBinaryReplacement seeds an older stable executable in the default directory
// whose version answer, which installation reads after verifying the staged copy and while it holds the home lock,
// first writes new Node evidence. The stable executable must stay the same file with the same bytes, and no backup of
// it may appear.
func TestSetupRefusesNewEvidenceBeforeStableBinaryReplacement(t *testing.T) {
	tests := map[string]struct {
		residue, registry bool
	}{
		"success: clean version verification replaces the stable executable": {},
		"error: runtime residue during stable version verification":          {residue: true},
		"error: registration during stable version verification":             {registry: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			f.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(int(setupMatTFreePort(t)))
			f.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(int(setupMatTFreePort(t)))
			legacy := filepath.Join(f.home, ".claude", "model-gateway")
			setupCliTMkdir(t, legacy, 0o700)
			setupCliTWriteFile(t, f.cacheRegistry, lateCleanRegistry, 0o600)
			bin := filepath.Join(f.gatewayHome, "bin")
			stable := filepath.Join(bin, "model-gateway")
			witness := filepath.Join(f.root, "stable-probed")
			writeEvidence := ":"
			switch {
			case tt.residue:
				writeEvidence = "printf '%s' residue > " + setupCliTShellQuote(filepath.Join(legacy, "guardian.pid"))
			case tt.registry:
				writeEvidence = "printf '%s' " + setupCliTShellQuote(lateConflictingRegistry) + " > " + setupCliTShellQuote(f.cacheRegistry)
			}
			setupCliTWriteFile(t, stable, lateVersionScript("version", "0.9.0", witness, writeEvidence), 0o700)
			// The preserved stop ends a clean run right after the proxy install, before any start.
			setupCliTWriteFile(t, f.stopMarker, lateStopMarker, 0o600)
			stageSrc := filepath.Join(f.root, "staged-proxy")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			before := readLateInstallFile(t, stable)

			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), true)
			if !ok {
				return
			}

			if _, err := os.Stat(witness); err != nil {
				t.Fatalf("fixture: the stable executable was never asked its version: %v; exit=%d stderr=%q", err, code, f.errs.String())
			}
			if tt.residue || tt.registry {
				assertLateInstallUnchanged(t, stable, before)
				if got := lateInstallEntries(t, bin, "model-gateway.old-*"); len(got) != 0 {
					t.Errorf("a backup of the stable executable appeared: %v", got)
				}
				if code != 1 {
					t.Errorf("want an explicit refusal: exit=%d stderr=%q", code, f.errs.String())
				}
				cause := fmt.Sprintf("%q is a Node gateway runtime file", filepath.Join(legacy, "guardian.pid"))
				if tt.registry {
					cause = lateRegistryCause(f.cacheRegistry)
				}
				if want := migrate.LegacyInstallationMessage + "\nmodel-gateway: cause: " + cause + ".\n"; !strings.Contains(f.errs.String(), want) {
					t.Errorf("stderr %q does not contain %q", f.errs.String(), want)
				}
				return
			}
			if code != 0 {
				t.Fatalf("clean setup failed: exit=%d stderr=%q", code, f.errs.String())
			}
			got := readLateInstallFile(t, stable)
			if diff := gocmp.Diff(readLateInstallFile(t, f.executable).bytes, got.bytes); diff != "" {
				t.Errorf("clean setup installed another gateway (-want +got):\n%s", diff)
			}
			if os.SameFile(before.info, got.info) {
				t.Error("clean setup did not replace the stable executable entry")
			}
		})
	}
}

// lateVersionScript answers exactly one argument with version, after running writeEvidence and leaving a witness.
// It uses shell built-ins only, because version probes run with the caller's environment and no PATH.
func lateVersionScript(arg, version, witness, writeEvidence string) string {
	return "#!/bin/sh\nset -eu\n[ \"$1\" = " + setupCliTShellQuote(arg) + " ]\n" + writeEvidence +
		"\nprintf verified > " + setupCliTShellQuote(witness) + "\nprintf '%s\\n' " + setupCliTShellQuote(version) + "\n"
}

type lateInstallFile struct {
	bytes []byte
	info  os.FileInfo
}

func readLateInstallFile(t *testing.T, path string) lateInstallFile {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return lateInstallFile{bytes: data, info: info}
}

func assertLateInstallUnchanged(t *testing.T, path string, before lateInstallFile) {
	t.Helper()
	got := readLateInstallFile(t, path)
	if diff := gocmp.Diff(before.bytes, got.bytes); diff != "" {
		t.Errorf("%s bytes changed (-want +got):\n%s", path, diff)
	}
	if !os.SameFile(before.info, got.info) {
		t.Errorf("%s is no longer the same file", path)
	}
}

func lateInstallEntries(t *testing.T, dir, pattern string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, pattern))
	if err != nil {
		t.Fatal(err)
	}
	return paths
}
