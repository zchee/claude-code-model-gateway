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

package cli_test

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/shirou/gopsutil/v4/process"

	"github.com/zchee/claude-code-model-gateway/internal/cli/version"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

const configLinkMigrationBinary = "migration-gateway-fixture"

func TestConfigLinkMigrationStart(t *testing.T) {
	// The isolated runner sets the selector only in a row subprocess. Build before
	// dispatching any rows, while the venue's Go toolchain and caches are available.
	if _, selected := os.LookupEnv("MODEL_GATEWAY_TEST_ISOLATED_ROW"); !selected {
		configLinkBuildMigrationGateway(t)
	}
	tests := map[string]struct{ linked bool }{
		"success: direct configuration": {},
		"success: linked configuration": {linked: true},
	}
	gatewaytest.RunIsolatedRows(t, slices.Sorted(maps.Keys(tests)), func(t *testing.T, name string) {
		first, _, _ := strings.Cut(os.Getenv("PATH"), string(os.PathListSeparator))
		if !filepath.IsAbs(first) || filepath.Clean(first) != first {
			t.Fatalf("invalid private build directory in the isolated row's PATH: %q", first)
		}
		f := newConfigLinkHome(t, tests[name].linked)
		f.legacyInstall(t, true)
		configLinkAssertDown(t, f)
		f.source = filepath.Join(f.base, "gateway-source")
		configLinkCopyExecutable(t, filepath.Join(first, configLinkMigrationBinary), f.source)
		// Start requires an installed proxy file. Disable the proxy listener and use the
		// public health relay so the test needs only the real supervisor and worker.
		configLinkWrite(t, filepath.Join(f.gateway, "bin", "claude-code-proxy"), configLinkProxy, 0o700)
		f.env["CODEX_GATEWAY_WORKER_PORT"], f.env["CODEX_GATEWAY_PROXY_PORT"] = "0", "0"
		configLinkRunMigrationStart(t, f, tests[name].linked)
	})
}

func configLinkBuildMigrationGateway(t *testing.T) {
	t.Helper()
	goTool, err := exec.LookPath("go")
	if err != nil || !filepath.IsAbs(goTool) {
		t.Fatalf("resolve the suite's Go executable: path=%q err=%v", goTool, err)
	}
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	buildDir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(buildDir) || strings.ContainsRune(buildDir, os.PathListSeparator) {
		t.Fatalf("cannot forward private build directory through PATH: %q", buildDir)
	}
	bin := filepath.Join(buildDir, configLinkMigrationBinary)
	versionFlag := "-X github.com/zchee/claude-code-model-gateway/internal/cli/version.releaseVersion=" + version.String()
	env := append(os.Environ(), "GOENV=off", "GOTOOLCHAIN=local", "GOWORK=off", "GOFLAGS=-mod=readonly", "GOOS="+runtime.GOOS, "GOARCH="+runtime.GOARCH)
	code, out, stderr := coldInstallTRunCmd(t, t.Context(), goTool, []string{"build", "-ldflags", versionFlag, "-o", bin, "."}, repo, env, "")
	if code != 0 {
		t.Fatalf("build gateway: exit=%d stdout=%q stderr=%q", code, out, stderr)
	}
	// PATH is forwarded by the isolated runner. The row only opens this exact leaf,
	// and the product runs with its own sandboxed PATH.
	t.Setenv("PATH", buildDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func configLinkRunMigrationStart(t *testing.T, f configLinkHome, linked bool) {
	t.Helper()
	probe := procinfo.New(f.process().Lookup)
	readToken := func(ctx context.Context, pid int) (string, error) {
		if pid <= 0 || pid > math.MaxInt32 {
			return "", fmt.Errorf("invalid pid %d", pid)
		}
		token, err := probe.StartToken(ctx, pid)
		if err == nil && token == "" {
			err = fmt.Errorf("empty start token for pid %d", pid)
		}
		return string(token), err
	}
	_, err := gatewaytest.WithContainment(t.Context(), readToken, func(c *gatewaytest.Containment) error {
		var tracked []int
		records := make(map[procinfo.Record]string)
		var report gatewaytest.ContainmentReport
		snapshot := func() { configLinkSnapshotMigrationRecords(t, f, records) }
		observe := sync.OnceFunc(func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
			defer cancel()
			children, err := gatewaytest.DirectChildPIDs()
			if err != nil {
				t.Errorf("census direct children after migration: %v", err)
			}
			for _, pid := range children {
				if err := c.Track(ctx, pid); err != nil {
					t.Errorf("track direct child %d after migration: %v", pid, err)
					continue
				}
				tracked = append(tracked, pid)
			}
			snapshot()
		})

		// Install the unwind order before dispatch. A fatal assertion or a failure
		// to launch stop must not skip the owned-child reap or final observations.
		defer func() { configLinkVerifyMigrationStopped(t, f, probe, records, tracked, report) }()
		defer func() {
			var err error
			report, err = c.End()
			if err != nil || (runtime.GOOS == "linux" && !report.Proven) {
				t.Errorf("end migration containment: %+v; error: %v", report, err)
			}
			for _, pid := range tracked {
				if !slices.ContainsFunc(report.Children, func(child gatewaytest.ChildOutcome) bool {
					return child.PID == pid && child.Waited && (child.End == gatewaytest.ChildEnded || child.End == gatewaytest.ChildExited)
				}) {
					t.Errorf("direct child %d has no waited ended/exited outcome: %+v", pid, report.Children)
				}
			}
		}()
		defer snapshot() // Also collect a record published while stop was in progress.
		defer configLinkStopMigrationChild(t, f)
		defer observe()

		code, out, stderr := f.run(t.Context(), "migrate", "--start", "--sessions-closed")
		observe()
		if code != 0 {
			t.Fatalf("migrate --start: exit=%d stdout=%q stderr=%q; want exit 0", code, out, stderr)
		}
		configLinkCheckMigrationServing(t, f, linked, out, stderr)
		for rec, name := range records {
			if name == "shim" && rec.Port != 0 {
				if token, err := readToken(t.Context(), rec.PID); err == nil && token == string(rec.StartToken) {
					return nil
				}
			}
		}
		t.Error("serving gateway did not produce a verifiable worker lifetime and listener")
		return nil
	})
	if err != nil && !t.Failed() {
		t.Errorf("contain migration: %v", err)
	}
}

func configLinkCheckMigrationServing(t *testing.T, f configLinkHome, linked bool, out, stderr string) {
	t.Helper()
	const committed = "migration committed: start\n"
	if !strings.HasPrefix(out, committed) && !strings.Contains(out, "\n"+committed) {
		t.Errorf("migrate --start stdout=%q; want line %q", out, committed)
	}
	if strings.Contains(stderr, "migration failed; changes rolled back") {
		t.Errorf("migrate --start reported automatic rollback: %q", stderr)
	}

	generation := configLinkMigrationGeneration(t, f)
	guardian, err := configLinkMigrationRecord(f, "guardian")
	if err != nil || guardian.PID <= 0 || guardian.PID > math.MaxInt32 || guardian.Generation != generation {
		t.Fatalf("guardian pid=%d generation=%q err=%v; want a guardian of journal generation %q", guardian.PID, guardian.Generation, err, generation)
	}
	publicPort, err := strconv.ParseUint(f.env["CODEX_GATEWAY_PORT"], 10, 16)
	if err != nil || publicPort == 0 {
		t.Fatalf("invalid fixture public port %q: %v", f.env["CODEX_GATEWAY_PORT"], err)
	}
	health := shimstate.FetchHealth(t.Context(), uint16(publicPort))
	if health == nil || !health.OK {
		t.Fatalf("gateway on fixture public port %d is not serving /healthz: %+v", publicPort, health)
	}
	body, err := health.Document.MarshalJSON()
	if err != nil {
		t.Fatalf("encode observed health document: %v", err)
	}
	type supervisorIdentity struct {
		PID        int    `json:"supervisorPid"`
		Generation string `json:"supervisorGeneration"`
	}
	var serving supervisorIdentity
	if err := json.Unmarshal(body, &serving); err != nil {
		t.Fatalf("decode supervisor identity in /healthz: %v", err)
	}
	if diff := gocmp.Diff(supervisorIdentity{PID: guardian.PID, Generation: generation}, serving); diff != "" {
		t.Errorf("/healthz supervisor identity (-records +health):\n%s", diff)
	}

	if linked {
		// The command's injected cwd differs from the test process's cwd. Observe
		// the startup directory on the identified supervisor, not on the test process.
		project, err := filepath.EvalSymlinks(f.project)
		if err != nil {
			t.Fatal(err)
		}
		child := process.Process{Pid: int32(guardian.PID)}
		if cwd, err := child.CwdWithContext(t.Context()); err != nil || cwd != project {
			t.Errorf("serving supervisor %d cwd=%q err=%v; want physical project directory %q", guardian.PID, cwd, err, project)
		}
	}
}

func configLinkMigrationGeneration(t *testing.T, f configLinkHome) string {
	t.Helper()
	_, manifest, events := configLinkPublishedJournal(t, f)
	state, err := migrate.InspectJournal([]byte(manifest), []byte(events))
	if err != nil || state.Phase != "committed" || state.EndState != "start" || state.ProjectDir != f.project || state.Torn {
		t.Fatalf("migration journal state=%+v err=%v; want a complete start commit for %s", state, err, f.project)
	}
	for line := range strings.SplitSeq(strings.TrimSuffix(events, "\n"), "\n") {
		var event struct {
			Action     string  `json:"action"`
			Op         string  `json:"op"`
			Generation *string `json:"generation"`
		}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("decode migration event: %v", err)
		}
		if event.Action == "done" && event.Op == "start" && event.Generation != nil && *event.Generation != "" {
			return *event.Generation
		}
	}
	t.Fatal("committed journal has no completed start generation")
	return ""
}

func configLinkMigrationRecord(f configLinkHome, name string) (procinfo.Record, error) {
	var record procinfo.Record
	data, err := os.ReadFile(filepath.Join(f.gateway, name+".pid.json"))
	if err != nil {
		return record, err
	}
	err = json.Unmarshal(data, &record)
	return record, err
}

func configLinkSnapshotMigrationRecords(t *testing.T, f configLinkHome, records map[procinfo.Record]string) {
	t.Helper()
	for _, name := range []string{"guardian", "shim"} {
		rec, err := configLinkMigrationRecord(f, name)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue
		case err != nil:
			t.Errorf("read %s record during cleanup: %v", name, err)
		case rec.PID <= 0 || rec.PID > math.MaxInt32 || rec.StartToken == "":
			t.Errorf("invalid %s lifetime: pid=%d start token=%q", name, rec.PID, rec.StartToken)
		default:
			records[rec] = name
		}
	}
}

func configLinkStopMigrationChild(t *testing.T, f configLinkHome) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 15*time.Second)
	defer cancel()
	code, out, stderr := coldInstallTRunCmd(t, ctx, f.source, []string{"stop"}, f.project, f.process().Environ(), "")
	if code != 0 || ctx.Err() != nil {
		t.Errorf("stop fixture gateway: exit=%d stdout=%q stderr=%q context=%v", code, out, stderr, ctx.Err())
	}
}

func configLinkVerifyMigrationStopped(t *testing.T, f configLinkHome, probe procinfo.Probe, records map[procinfo.Record]string, tracked []int, report gatewaytest.ContainmentReport) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	defer func() {
		children, err := gatewaytest.DirectChildPIDs()
		if err != nil || len(children) != 0 {
			t.Errorf("final direct-child census: children=%v err=%v; want no direct children", children, err)
		}
	}()
	configLinkAssertPortDown(t, f, "CODEX_GATEWAY_PORT")
	configLinkSnapshotMigrationRecords(t, f, records)
	workerObserved := false
	for rec, name := range records {
		gone := configLinkWaitMigrationExit(t, ctx, probe, rec)
		if name != "shim" {
			continue
		}
		workerObserved = true
		if rec.Port == 0 {
			t.Errorf("worker %d record does not identify its listener", rec.PID)
			continue
		}
		listener, err := probe.ListenerEvidence(ctx, rec.Port)
		switch {
		case err == nil && listener.State == procinfo.ListenerAbsent:
		case err == nil && listener.State == procinfo.ListenerIdentified && gone:
			// The ephemeral port is not leased. The old lifetime is gone even if
			// a different process has acquired its port (or even reused its PID).
			t.Logf("worker %d is gone; its former port %d now has a listener with pid %d", rec.PID, rec.Port, listener.PID)
		default:
			t.Errorf("cannot confirm worker %d released listener :%d: %+v, %v", rec.PID, rec.Port, listener, err)
		}
	}
	if runtime.GOOS == "darwin" {
		forced := slices.ContainsFunc(report.Children, func(child gatewaytest.ChildOutcome) bool {
			return child.End == gatewaytest.ChildEnded
		})
		if forced || (!workerObserved && (len(tracked) != 0 || len(records) != 0)) {
			t.Error("Darwin cannot exclude an unpublished worker after supervisor cleanup")
		}
	}
}

func configLinkWaitMigrationExit(t *testing.T, ctx context.Context, probe procinfo.Probe, rec procinfo.Record) bool {
	t.Helper()
	for {
		token, tokenErr := probe.StartToken(ctx, rec.PID)
		alive, aliveErr := probe.Alive(ctx, rec.PID)
		if errors.Is(tokenErr, fs.ErrNotExist) || (tokenErr == nil && token != "" && token != rec.StartToken) || (aliveErr == nil && !alive) {
			return true
		}
		if err := coldInstallTWait(ctx, 25*time.Millisecond); err != nil {
			t.Errorf("cannot confirm %s pid %d generation %s exited: alive=%v/%v token=%v/%v wait=%v", rec.Role, rec.PID, rec.Generation, alive, aliveErr, token, tokenErr, err)
			return false
		}
	}
}
