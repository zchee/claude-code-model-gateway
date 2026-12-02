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

//go:build process && (linux || darwin)

package ensure_test

import (
	"context"
	json "encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
)

func TestEnsureCatalogPinRefreshAndSync(t *testing.T) {
	f := setupCliTNewEnsureFixture(t)
	wiredProj := filepath.Join(f.root, "wired-project")
	wiredSettings := filepath.Join(wiredProj, ".claude", "settings.local.json")
	setupCliTWriteFile(t, wiredSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764","ANTHROPIC_DEFAULT_FABLE_MODEL":"claude-fable-5-1[1m]","USER_SETTING":"keep"}}`+"\n", 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "wired-projects.json"), fmt.Sprintf(`{"projects":[%q]}`+"\n", wiredProj), 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "anthropic-models.json"), `{"data":[{"id":"claude-fable-5-2","display_name":"Fable 5.2"},{"id":"claude-fable-9-9","display_name":"Fable 9.9","lifecycle":"retired"}],"updatedAt":1000}`+"\n", 0o600)

	var startCalls int
	lc := setupCliTBaseLifecycle()
	lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
		startCalls++
		return launch.Outcome{OK: true}, nil
	}

	code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), true)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("first quiet exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, f.stdout.String(), f.stderr.String())
	}
	if startCalls != 0 {
		t.Fatalf("unwired missing-proxy ensure invoked Start %d times; want 0", startCalls)
	}

	var firstDoc setupCliTQuietDoc
	if err := json.Unmarshal(f.stdout.Bytes(), &firstDoc); err != nil {
		t.Fatalf("first quiet JSON unmarshal: %v (%q)", err, f.stdout.String())
	}
	firstCtx := ""
	if firstDoc.HookSpecificOutput != nil {
		firstCtx = firstDoc.HookSpecificOutput.AdditionalContext
	}
	for _, want := range []string{
		"model-gateway: fable pin moved claude-fable-5-1[1m] -> claude-fable-5-2[1m]",
		"updated gateway pins in " + wiredSettings,
	} {
		if !strings.Contains(firstCtx, want) {
			t.Errorf("first additionalContext missing %q\ngot: %q", want, firstCtx)
		}
	}

	rawWired, err := os.ReadFile(wiredSettings)
	if err != nil {
		t.Fatal(err)
	}
	var wiredDoc struct {
		Env map[string]string `json:"env"`
	}
	if err := json.Unmarshal(rawWired, &wiredDoc); err != nil {
		t.Fatalf("parse wired settings: %v", err)
	}
	if got := wiredDoc.Env["ANTHROPIC_DEFAULT_FABLE_MODEL"]; got != "claude-fable-5-2[1m]" {
		t.Errorf("wired fable pin = %q; want claude-fable-5-2[1m]", got)
	}
	if got := wiredDoc.Env["USER_SETTING"]; got != "keep" {
		t.Errorf("USER_SETTING = %q; want keep", got)
	}

	// An older explicit override emits an outdated override warning and stays preserved in pins.json.
	f.stdout.Reset()
	f.stderr.Reset()
	pinsPath := filepath.Join(f.stateDir, "pins.json")
	setupCliTWriteFile(t, pinsPath, `{"fable":"claude-fable-5-1[1m]"}`+"\n", 0o600)
	code, ok = setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), true)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("override quiet exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, f.stdout.String(), f.stderr.String())
	}
	var overrideDoc setupCliTQuietDoc
	if err := json.Unmarshal(f.stdout.Bytes(), &overrideDoc); err != nil {
		t.Fatalf("override quiet JSON unmarshal: %v (%q)", err, f.stdout.String())
	}
	overrideCtx := ""
	if overrideDoc.HookSpecificOutput != nil {
		overrideCtx = overrideDoc.HookSpecificOutput.AdditionalContext
	}
	const wantOverrideWarn = "fable pinned by override to claude-fable-5-1[1m]; catalog has claude-fable-5-2[1m]; pin --fable default follows the catalog"
	if !strings.Contains(overrideCtx, wantOverrideWarn) {
		t.Errorf("override additionalContext missing %q\ngot: %q", wantOverrideWarn, overrideCtx)
	}
	rawPins, err := os.ReadFile(pinsPath)
	if err != nil {
		t.Fatal(err)
	}
	var pinsDoc map[string]string
	if err := json.Unmarshal(rawPins, &pinsDoc); err != nil {
		t.Fatalf("parse pins.json: %v", err)
	}
	if got := pinsDoc["fable"]; got != "claude-fable-5-1[1m]" {
		t.Errorf("pins.json fable = %q; want claude-fable-5-1[1m]", got)
	}

	// Removing the override and feeding an older + retired catalog never regresses the saved newer catalog pin.
	f.stdout.Reset()
	f.stderr.Reset()
	if err := os.Remove(pinsPath); err != nil {
		t.Fatal(err)
	}
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "anthropic-models.json"), `{"data":[{"id":"claude-fable-5-1","display_name":"Fable 5.1"},{"id":"claude-fable-9-9","display_name":"Fable 9.9","lifecycle":"retired"}],"updatedAt":2000}`+"\n", 0o600)
	code, ok = setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), true)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("older-catalog quiet exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, f.stdout.String(), f.stderr.String())
	}
	rawDetected, err := os.ReadFile(filepath.Join(f.stateDir, "detected-pins.json"))
	if err != nil {
		t.Fatal(err)
	}
	var detectedDoc struct {
		CatalogPins map[string]string `json:"catalogPins"`
	}
	if err := json.Unmarshal(rawDetected, &detectedDoc); err != nil {
		t.Fatalf("parse detected-pins.json: %v", err)
	}
	if got := detectedDoc.CatalogPins["fable"]; got != "claude-fable-5-2[1m]" {
		t.Errorf("detected-pins.json catalogPins.fable = %q; want claude-fable-5-2[1m]", got)
	}
}

func TestEnsureSyncsSavedClaudeWindowToRegisteredProjects(t *testing.T) {
	f := setupCliTNewEnsureFixture(t)
	setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
	setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)

	proj2 := filepath.Join(f.root, "second-project")
	proj2Settings := filepath.Join(proj2, ".claude", "settings.local.json")
	setupCliTWriteFile(t, proj2Settings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "wired-projects.json"), fmt.Sprintf(`{"projects":[%q,%q]}`+"\n", f.project, proj2), 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "context-window.json"), `{"claude":200000}`+"\n", 0o600)

	code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), setupCliTBaseLifecycle()), f.call(), false)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, f.stdout.String(), f.stderr.String())
	}
	for _, file := range []string{f.localSettings, proj2Settings} {
		wantLine := "updated autoCompactWindow in " + file
		if !strings.Contains(f.stdout.String(), wantLine) {
			t.Errorf("stdout missing %q\ngot: %q", wantLine, f.stdout.String())
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			AutoCompactWindow int `json:"autoCompactWindow"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		if doc.AutoCompactWindow != 200000 {
			t.Errorf("%s autoCompactWindow = %d; want 200000", file, doc.AutoCompactWindow)
		}
	}
}
