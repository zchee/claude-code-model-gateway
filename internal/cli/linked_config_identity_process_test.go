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

//go:build process && (linux || darwin)

package cli_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	gatewayenv "github.com/zchee/claude-model-gateway/internal/cli/env"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

func configLinkMove(t testing.TB, from, to string) {
	t.Helper()
	if err := os.Rename(from, to); err != nil {
		t.Fatalf("rename %s to %s: %v", from, to, err)
	}
}

func configLinkReplace(t testing.TB, f configLinkHome, target string) {
	t.Helper()
	tmp := filepath.Join(f.home, "replacement")
	configLinkSymlink(t, target, tmp)
	configLinkMove(t, tmp, f.config)
}

func configLinkExpectChange(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "configuration anchor changed") {
		t.Errorf("operation returned %v; want configuration anchor changed", err)
	}
}

func TestConfigLinkPublisherIdentity(t *testing.T) {
	tests := map[string]struct {
		replace func(*testing.T, configLinkHome) string
	}{
		"error: a different target is rejected under the home lock": {replace: func(t *testing.T, f configLinkHome) string {
			destination := filepath.Join(f.base, "other")
			configLinkMkdir(t, destination)
			configLinkReplace(t, f, "../other")
			return destination
		}},
		"error: a new link inode to the same target is rejected under the home lock": {replace: func(t *testing.T, f configLinkHome) string {
			before, err := os.Lstat(f.config)
			if err != nil {
				t.Fatal(err)
			}
			configLinkReplace(t, f, "../storage")
			after, err := os.Lstat(f.config)
			if err != nil {
				t.Fatal(err)
			}
			if os.SameFile(before, after) {
				t.Fatal("fixture did not replace the link inode")
			}
			return f.physical
		}},
		"error: a new directory inode at the same pathname is rejected under the home lock": {replace: func(t *testing.T, f configLinkHome) string {
			configLinkMove(t, f.physical, f.physical+"-original")
			configLinkMkdir(t, f.physical)
			return f.physical
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			p := f.process()
			resolver := paths.New(p.Lookup, p.Home, p.Cwd)
			run := false
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			err := selfinstall.WithEligibleHome(ctx, resolver, func(ctx context.Context) error {
				run = true
				_ = tt.replace(t, f)
				boundary := configLinkSnapshot(t, f.base)
				defer configLinkUnchanged(t, f.base, boundary)
				return selfinstall.PublishCommand(ctx, resolver, selfinstall.Publication{Home: f.home, Version: "1.2.3"})
			})
			if !run {
				t.Fatalf("did not reach the operation under the home lock: %v", err)
			}
			configLinkExpectChange(t, err)
			for _, dir := range []string{"storage", "storage-original", "other"} {
				configLinkAbsent(t, filepath.Join(f.base, dir, "model-gateway", "model-gateway.js"))
			}
			if err := configLinkTryHomeLock(f.home); err != nil {
				t.Errorf("home lock not released after refusal: %v", err)
			}
		})
	}
}

func configLinkTryHomeLock(home string) error {
	fd, err := syscall.Open(home, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	return errors.Join(syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB), syscall.Close(fd))
}

func TestConfigLinkLockedEligibility(t *testing.T) {
	f := newConfigLinkHome(t, true)
	configLinkMkdir(t, filepath.Join(f.base, "other"))
	p := f.process()
	baseline := paths.New(p.Lookup, p.Home, p.Cwd)
	if allowed, err := selfinstall.Eligible(baseline); !allowed || err != nil {
		t.Fatalf("eligible read before lock = %v, %v; want true, nil", allowed, err)
	}
	var swapped, ran bool
	var boundary map[string]configLinkTreeEntry
	lookup := func(key string) (string, bool) {
		if !swapped {
			err := configLinkTryHomeLock(f.home)
			if errors.Is(err, syscall.EWOULDBLOCK) {
				swapped = true
				configLinkReplace(t, f, "../other")
				boundary = configLinkSnapshot(t, f.base)
			} else if err != nil {
				t.Fatalf("lock witness: %v", err)
			}
		}
		return p.Lookup(key)
	}
	resolver := paths.New(lookup, p.Home, p.Cwd)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := selfinstall.WithEligibleHome(ctx, resolver, func(context.Context) error { ran = true; return nil })
	if swapped {
		configLinkUnchanged(t, f.base, boundary)
	}
	if !swapped || ran {
		t.Errorf("lock boundary reached=%v operation ran=%v (err=%v); want true, false", swapped, ran, err)
	}
	configLinkExpectChange(t, err)
	configLinkAbsent(t, filepath.Join(f.base, "other", "model-gateway"))
	if err := configLinkTryHomeLock(f.home); err != nil {
		t.Errorf("home lock not released: %v", err)
	}
}

const configLinkPinProbeReceipt = "pin probe invoked\n"

func configLinkEnvProbe(t *testing.T, f configLinkHome) string {
	t.Helper()
	probe := filepath.Join(f.env["PATH"], "claude-fixture")
	receipt := filepath.Join(f.base, "pin-probe-receipt")
	configLinkWrite(t, probe, "#!/bin/sh\nprintf %s "+configLinkQuote(configLinkPinProbeReceipt)+" > "+configLinkQuote(receipt)+" || exit 1\n"+
		"[ \"$1\" = --version ] || exit 0\nprintf 'claude 2.1.0\\n'\n", 0o700)
	f.env["CODEX_GATEWAY_CLAUDE_BIN"] = probe
	configLinkAbsent(t, receipt)
	return receipt
}

func TestConfigLinkEnvBoundaryDirectControl(t *testing.T) {
	f := newConfigLinkHome(t, false)
	configLinkMkdir(t, f.physicalGoGateway())
	configLinkWrite(t, f.userSettings(), "{\"theme\":\"dark\",\"env\":{\"PERSONAL\":\"retain\"}}\n", 0o600)
	receipt := configLinkEnvProbe(t, f)
	var out, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	code := gatewayenv.Run(ctx, f.call(&out, &stderr), map[string]bool{"--write-user": true})
	configLinkSuccess(t, code, out.String(), stderr.String())
	configLinkCheckWiring(t, f.userSettings(), f.publicURL(), filepath.Join(f.logicalGoGateway(), "bin", "model-gateway"))
	if got, err := os.ReadFile(receipt); err != nil || string(got) != configLinkPinProbeReceipt {
		t.Errorf("pin probe receipt %s = %q, %v; want %q", receipt, got, err, configLinkPinProbeReceipt)
	}
}

func TestConfigLinkEnvBoundary(t *testing.T) {
	f := newConfigLinkHome(t, true)
	receipt := configLinkEnvProbe(t, f)
	other := filepath.Join(f.base, "other")
	const sentinel = "{\"theme\":\"light\"}\n"
	configLinkWrite(t, filepath.Join(other, "settings.json"), sentinel, 0o600)
	configLinkMkdir(t, filepath.Join(other, "model-gateway"))
	var out, stderr bytes.Buffer
	call := f.call(&out, &stderr)
	environ := call.Environ
	reached := false
	var boundary map[string]configLinkTreeEntry
	call.Environ = func() []string {
		if !reached {
			configLinkLauncher(t, filepath.Join(f.gateway, "model-gateway.js"))
			configLinkAbsent(t, receipt)
			reached = true
			configLinkReplace(t, f, "../other")
			boundary = configLinkSnapshot(t, f.base)
		}
		return environ()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	code := gatewayenv.Run(ctx, call, map[string]bool{"--write-user": true})
	configLinkAbsent(t, receipt)
	if reached {
		configLinkUnchanged(t, f.base, boundary)
	}
	if !reached || code != 1 || !strings.Contains(stderr.String(), "configuration anchor changed") {
		t.Errorf("env boundary reached=%v exit=%d stdout=%q stderr=%q; want anchor-change refusal after launcher publication", reached, code, out.String(), stderr.String())
	}
	configLinkBytes(t, filepath.Join(other, "settings.json"), sentinel, 0o600)
	entries, err := os.ReadDir(filepath.Join(other, "model-gateway"))
	if err != nil || len(entries) != 0 {
		t.Errorf("replacement gateway entries=%v, err=%v; want empty", entries, err)
	}
}

func TestConfigLinkSetupBoundary(t *testing.T) {
	f := newConfigLinkHome(t, true)
	other := filepath.Join(f.base, "other")
	var reached, started bool
	var replacement, original map[string]configLinkTreeEntry
	var allowedRemoved map[string]bool
	oldReceipt := filepath.Join(f.base, "original-version-probed")
	newReceipt := filepath.Join(f.base, "replacement-version-probed")
	versionFixture := func(receipt string) string {
		return "#!/bin/sh\nprintf 'unexpected version probe\\n' > " + configLinkQuote(receipt) + "\nprintf 'claude-code-proxy 2.0.0\\n'\n"
	}
	code, out, stderr := configLinkSetup(t, f, false, func(staged string) {
		reached = true
		configLinkLauncher(t, filepath.Join(f.gateway, "model-gateway.js"))
		goGateway := f.physicalGoGateway()
		rel, err := filepath.Rel(f.logicalGoGateway(), staged)
		if err != nil || !filepath.IsLocal(rel) {
			rel, err = filepath.Rel(goGateway, staged)
			if err != nil || !filepath.IsLocal(rel) {
				t.Fatalf("staged path %q is outside the fixture gateway: %v", staged, err)
			}
		}
		physicalStage := filepath.Join(goGateway, rel)
		configLinkWrite(t, physicalStage, versionFixture(oldReceipt), 0o700)
		configLinkWrite(t, filepath.Join(other, "claude-model-gateway", rel), versionFixture(newReceipt), 0o700)
		configLinkReplace(t, f, "../other")
		replacement = configLinkSnapshot(t, other)
		original = configLinkSnapshot(t, f.physical)
		lockDir := filepath.Join(goGateway, "lifecycle.lock")
		children, err := os.ReadDir(lockDir)
		if err != nil || len(children) != 1 {
			t.Fatalf("stage callback did not observe one lifecycle lock owner entry in %s: %v, %v", lockDir, children, err)
		}
		owner := filepath.Join(lockDir, children[0].Name())
		var record struct {
			Token string `json:"token"`
		}
		if err := json.Unmarshal([]byte(original[owner].data), &record); err != nil || record.Token != children[0].Name() {
			t.Fatalf("observed lifecycle owner entry %s does not name its token: %v", owner, err)
		}
		allowedRemoved = map[string]bool{
			filepath.Dir(physicalStage): true,
			physicalStage:               true,
			lockDir:                     true,
			owner:                       true,
		}
		for path, directory := range map[string]bool{
			goGateway:                       true,
			filepath.Join(goGateway, "bin"): true,
			filepath.Dir(physicalStage):     true,
			physicalStage:                   false,
			lockDir:                         true,
			owner:                           false,
		} {
			entry, ok := original[path]
			if !ok || (directory && !entry.mode.IsDir()) || (!directory && !entry.mode.IsRegular()) {
				t.Fatalf("unexpected original setup boundary entry %s: present=%v mode=%v", path, ok, entry.mode)
			}
		}
	}, &started)
	if !reached || started || code != 1 || !strings.Contains(stderr, "configuration anchor changed") {
		t.Errorf("setup stage=%v start=%v exit=%d stdout=%q stderr=%q; want anchor-change refusal at stage return", reached, started, code, out, stderr)
	}
	if reached {
		configLinkUnchanged(t, other, replacement)
		after := configLinkSnapshot(t, f.physical)
		cleanupParents := make(map[string]bool)
		for path := range allowedRemoved {
			if _, present := after[path]; !present {
				cleanupParents[filepath.Dir(path)] = true
			}
		}
		for path, want := range original {
			got, present := after[path]
			if !present && allowedRemoved[path] {
				continue
			}
			if cleanupParents[path] && want.mode.IsDir() {
				got.mtime = want.mtime
			}
			if !present || got != want {
				t.Errorf("original setup entry %s changed outside permitted cleanup: before=%+v after=%+v present=%v", path, want, got, present)
			}
		}
		for path := range after {
			if _, existed := original[path]; !existed {
				t.Errorf("new original setup entry after refusal: %s", path)
			}
		}
		configLinkAbsent(t, oldReceipt)
		configLinkAbsent(t, newReceipt)
		configLinkAbsent(t, filepath.Join(f.physicalGoGateway(), "bin", "claude-code-proxy"))
	}
}

func configLinkQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }

func TestConfigLinkFreshEligibility(t *testing.T) {
	f := newConfigLinkHome(t, false)
	p := f.process()
	resolver := paths.New(p.Lookup, p.Home, p.Cwd)
	if allowed, err := selfinstall.Eligible(resolver); !allowed || err != nil {
		t.Fatalf("eligible fresh home = %v, %v", allowed, err)
	}
	configLinkAbsent(t, f.config)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := selfinstall.WithEligibleHome(ctx, resolver, func(ctx context.Context) error {
		return selfinstall.PublishCommand(ctx, resolver, selfinstall.Publication{Home: f.home, Version: "1.2.3"})
	})
	if err != nil {
		t.Fatalf("publish in fresh home: %v", err)
	}
	for _, dir := range []string{f.config, f.gateway} {
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			t.Errorf("%s = %v, %v; want a real directory", dir, info, err)
		}
	}
	configLinkLauncher(t, filepath.Join(f.gateway, "model-gateway.js"))
}
