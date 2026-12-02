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

//go:build process && rehearsal && linux

package migrate_test

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestMigrationKillRecovery(t *testing.T) {
	ctx := t.Context()

	rawStage := strings.TrimSpace(os.Getenv("REHEARSAL_STAGE"))
	if rawStage == "" {
		t.Fatal("REHEARSAL_STAGE is required")
	}
	stageRoot, err := filepath.EvalSymlinks(rawStage)
	if err != nil {
		t.Fatalf("resolve REHEARSAL_STAGE %q: %v", rawStage, err)
	}
	nodeSrc := strings.TrimSpace(os.Getenv("REHEARSAL_NODE"))
	if nodeSrc == "" {
		t.Fatal("REHEARSAL_NODE is required")
	}

	pinnedDir := filepath.Join(stageRoot, "pinned-kill")
	shPath := filepath.Join(pinnedDir, "bin", "sh")
	nodePath := filepath.Join(pinnedDir, "bin", "node")
	goCLIPath := filepath.Join(pinnedDir, "bin", "model-gateway")
	psSrc, err := exec.LookPath("ps")
	if err != nil {
		t.Fatalf("resolve ps: %v", err)
	}
	lsofSrc, err := exec.LookPath("lsof")
	if err != nil {
		t.Fatalf("resolve lsof: %v", err)
	}
	rehCopyFile(t, "/bin/sh", shPath, 0o755)
	rehCopyFile(t, nodeSrc, nodePath, 0o755)
	rehCopyFile(t, filepath.Join(stageRoot, "claude-code-model-gateway"), goCLIPath, 0o755)
	rehCopyFile(t, psSrc, filepath.Join(pinnedDir, "bin", "ps"), 0o755)
	rehCopyFile(t, lsofSrc, filepath.Join(pinnedDir, "bin", "lsof"), 0o755)

	assets := &rehStageAssets{
		sandboxRoot:       stageRoot,
		shPath:            shPath,
		nodePath:          nodePath,
		goCLIPath:         goCLIPath,
		legacyRoot:        filepath.Join(stageRoot, "legacy"),
		oldCLIPath:        filepath.Join(stageRoot, "legacy", "bin", "model-gateway.js"),
		claudeVersionLine: "2.1.332 (Claude Code)",
	}

	t.Run("kill_before_journaled_effect", func(t *testing.T) {
		slot := newRehSlot(t, ctx, assets, "kill-recovery", "keep-stopped", "before-effect", "control")
		defer slot.shutdown(t, ctx)

		seedInitialSlotState(t, slot, "neither")
		slot.setOldPluginEnabled(t, false)
		rehWriteFile(t, slot.markerPath, []byte(`{"stoppedAt":"2026-12-02T00:00:00Z"}`+"\n"), 0o600)

		cmd := exec.CommandContext(ctx, assets.goCLIPath, "migrate", "--keep-stopped", "--sessions-closed")
		cmd.Dir = slot.proj
		cmd.Env = envSlice(slot.env(""))
		if err := cmd.Start(); err != nil {
			t.Fatalf("start migrate --keep-stopped: %v", err)
		}
		// Immediately send SIGKILL while startup/checks are still underway.
		if err := syscall.Kill(cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			t.Fatalf("SIGKILL migrate: %v", err)
		}
		_ = cmd.Wait()

		// Re-running migrate --keep-stopped --sessions-closed must succeed and commit cleanly.
		rerun := exec.CommandContext(ctx, assets.goCLIPath, "migrate", "--keep-stopped", "--sessions-closed")
		rerun.Dir = slot.proj
		rerun.Env = envSlice(slot.env(""))
		if out, err := rerun.CombinedOutput(); err != nil {
			t.Fatalf("recovery migrate --keep-stopped failed: %v\n%s", err, out)
		}
		if !slot.hasMarker() {
			t.Fatal("intentionally-stopped marker missing after keep-stopped recovery")
		}
		if got := slot.observeListener(ctx); got != "none" {
			t.Fatalf("unexpected listener %q after keep-stopped recovery", got)
		}

		rb := exec.CommandContext(ctx, assets.goCLIPath, "migrate", "--rollback", "--sessions-closed")
		rb.Dir = slot.proj
		rb.Env = envSlice(slot.env(""))
		if out, err := rb.CombinedOutput(); err != nil {
			t.Fatalf("rollback after keep-stopped recovery failed: %v\n%s", err, out)
		}
	})

	t.Run("kill_after_journaled_effect", func(t *testing.T) {
		slot := newRehSlot(t, ctx, assets, "kill-recovery", "start", "after-effect", "control")
		defer slot.shutdown(t, ctx)

		seedInitialSlotState(t, slot, "neither")
		slot.setOldPluginEnabled(t, false)
		slot.writeForeignSettingsEdit(t)
		rehWriteFile(t, slot.markerPath, []byte(`{"stoppedAt":"2026-12-02T00:00:00Z"}`+"\n"), 0o600)

		flagPath := filepath.Join(slot.root, "after-effect-proxy.flag")
		triggerScript := fmt.Sprintf(`#!%s
'use strict';
const fs = require('node:fs');
const http = require('node:http');
const args = process.argv.slice(2);
if (args[0] === '--version') {
  process.stdout.write('claude-code-proxy 0.2.0\n');
  process.exit(0);
}
if (args[0] === 'codex' && args[1] === 'auth' && args[2] === 'status') {
  process.stdout.write('Signed in with a ChatGPT account\n');
  process.exit(0);
}
if (args[0] === 'serve') {
  fs.writeFileSync(%q, 'started\n');
  const srv = http.createServer((_req, res) => {
    res.writeHead(503);
    res.end();
  });
  srv.listen(Number(process.env.PORT || process.env.CODEX_GATEWAY_PROXY_PORT || %d), '127.0.0.1');
  process.on('SIGTERM', () => srv.close(() => process.exit(0)));
  return;
}
process.exit(0);
`, assets.nodePath, flagPath, slot.ports[1])
		rehWriteFile(t, slot.proxyPath, []byte(triggerScript), 0o755)

		cmd := exec.CommandContext(ctx, assets.goCLIPath, "migrate", "--start", "--sessions-closed")
		cmd.Dir = slot.proj
		cmd.Env = envSlice(slot.env(""))
		if err := cmd.Start(); err != nil {
			t.Fatalf("start migrate --start: %v", err)
		}

		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(flagPath); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if _, err := os.Stat(flagPath); err != nil {
			_ = syscall.Kill(cmd.Process.Pid, syscall.SIGKILL)
			_ = cmd.Wait()
			t.Fatalf("migrate --start did not reach proxy start before timeout: %v", err)
		}

		if err := syscall.Kill(cmd.Process.Pid, syscall.SIGKILL); err != nil {
			t.Fatalf("SIGKILL migrate --start: %v", err)
		}
		waitErr := cmd.Wait()
		if waitErr == nil {
			t.Fatal("expected killed migrate --start to return non-nil error")
		}
		if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
			if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signal() != syscall.SIGKILL {
				t.Fatalf("migrate terminated with signal %v, want SIGKILL", ws.Signal())
			}
		}

		// Stop any orphaned child daemon spawned before SIGKILL without touching intentionally-stopped.json,
		// then restore the normal proxy script.
		terminateSlotDaemons(t, slot)

		slot.writeSupportExecutables(t)

		if slot.hasMarker() {
			t.Fatal("intentionally-stopped marker must remain absent before recovery rerun")
		}

		journalDir := findSingleGenerationDir(t, slot.migrationJournalDir())
		if journalDir == "" {
			t.Fatal("expected uncommitted pending generation directory after SIGKILL")
		}
		pendingGen := readPendingStartGeneration(t, filepath.Join(slot.migrationJournalDir(), journalDir, "events.jsonl"))

		// Re-run migrate --start --sessions-closed and confirm it completes and serves the resumed generation.
		rerun := exec.CommandContext(ctx, assets.goCLIPath, "migrate", "--start", "--sessions-closed")
		rerun.Dir = slot.proj
		rerun.Env = envSlice(slot.env(""))
		if out, err := rerun.CombinedOutput(); err != nil {
			t.Fatalf("recovery migrate --start failed: %v\n%s", err, out)
		}
		if got := slot.observeListener(ctx); got != "go" {
			t.Fatalf("listener after recovery = %q, want go", got)
		}
		if gotGen := slot.observeGeneration(ctx); gotGen != pendingGen {
			t.Fatalf("recovered generation = %q, want pending generation %q", gotGen, pendingGen)
		}
		if err := slot.sendUpstreamProbeRequest(ctx); err != nil {
			t.Fatalf("upstream probe after recovery failed: %v", err)
		}

		// Ensure foreign edit was preserved across recovery and rollback stops cleanly.
		userBytes, err := os.ReadFile(slot.userSettings)
		if err != nil || !strings.Contains(string(userBytes), "preserve-me") {
			t.Fatalf("foreign edit lost across kill recovery: %v", err)
		}
		rb := exec.CommandContext(ctx, assets.goCLIPath, "migrate", "--rollback", "--sessions-closed")
		rb.Dir = slot.proj
		rb.Env = envSlice(slot.env(""))
		if out, err := rb.CombinedOutput(); err != nil {
			t.Fatalf("rollback after kill recovery failed: %v\n%s", err, out)
		}
		userAfterRB, err := os.ReadFile(slot.userSettings)
		if err != nil || !strings.Contains(string(userAfterRB), "preserve-me") {
			t.Fatalf("foreign edit lost after rollback: %v", err)
		}
		if got := slot.observeListener(ctx); got != "none" {
			t.Fatalf("listener remained after rollback: %q on port %s", got, net.JoinHostPort("127.0.0.1", strconv.Itoa(int(slot.ports[0]))))
		}
	})
}

func findSingleGenerationDir(t *testing.T, journalDir string) string {
	t.Helper()
	entries, err := os.ReadDir(journalDir)
	if err != nil {
		t.Fatalf("read journal dir %s: %v", journalDir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			if _, err := os.Stat(filepath.Join(journalDir, entry.Name(), "manifest.json")); err == nil {
				return entry.Name()
			}
		}
	}
	return ""
}

func readPendingStartGeneration(t *testing.T, eventsPath string) string {
	t.Helper()
	data, err := os.ReadFile(eventsPath)
	if err != nil {
		t.Fatalf("read journal events %s: %v", eventsPath, err)
	}
	var openStart string
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var ev struct {
			Action     string  `json:"action"`
			Op         string  `json:"op"`
			Generation *string `json:"generation"`
		}
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("decode journal event %q: %v", line, err)
		}
		switch {
		case ev.Action == "intent" && ev.Op == "start" && ev.Generation != nil && *ev.Generation != "":
			openStart = *ev.Generation
		case ev.Action == "done" && ev.Op == "start":
			openStart = ""
		}
	}
	if openStart == "" {
		t.Fatalf("expected open intent/start generation in %s", eventsPath)
	}
	return openStart
}

func terminateSlotDaemons(t *testing.T, slot *rehSlot) {
	t.Helper()

	stateDir := filepath.Join(slot.home, ".claude", "model-gateway")
	names := []string{"guardian", "shim", "proxy"}
	seen := make(map[int]struct{})
	for range 2 {
		pids := make(map[int]struct{})
		for _, name := range names {
			jsonPath := filepath.Join(stateDir, name+".pid.json")
			if raw, err := os.ReadFile(jsonPath); err == nil {
				var rec struct {
					PID int `json:"pid"`
				}
				if json.Unmarshal(raw, &rec) == nil && rec.PID > 1 {
					pids[rec.PID] = struct{}{}
				}
			}
			pidPath := filepath.Join(stateDir, name+".pid")
			if raw, err := os.ReadFile(pidPath); err == nil {
				if pid, perr := strconv.Atoi(strings.TrimSpace(string(raw))); perr == nil && pid > 1 {
					pids[pid] = struct{}{}
				}
			}
		}
		for pid := range seen {
			delete(pids, pid)
		}
		if len(pids) == 0 {
			break
		}
		maps.Copy(seen, pids)
		sorted := slices.Sorted(maps.Keys(pids))
		for _, pid := range sorted {
			_ = syscall.Kill(pid, syscall.SIGTERM)
		}
		termDeadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(termDeadline) {
			alive := false
			for _, pid := range sorted {
				if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
					alive = true
					break
				}
			}
			if !alive {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		for _, pid := range sorted {
			if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		killDeadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(killDeadline) {
			alive := false
			for _, pid := range sorted {
				if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
					alive = true
					break
				}
			}
			if !alive {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		for _, pid := range sorted {
			if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
				t.Fatalf("daemon pid %d remained alive after SIGKILL", pid)
			}
		}
	}

	for _, name := range names {
		_ = os.Remove(filepath.Join(stateDir, name+".pid.json"))
		_ = os.Remove(filepath.Join(stateDir, name+".pid"))
	}
	_ = os.Remove(filepath.Join(stateDir, "gateway.sock"))
}
