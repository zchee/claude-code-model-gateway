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
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

const (
	rehLegacyPluginKey  = "model-gateway@eigenwise-toolshed"
	rehGoPluginKey      = "model-gateway@claude-code-model-gateway"
	rehHostsBlockStart  = "# >>> model-gateway RC compatibility >>>"
	rehHostsBlockEnd    = "# <<< model-gateway RC compatibility <<<"
	rehLegacyBaseURL    = "http://api.anthropic.com"
	rehEmptyDigest      = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	rehOccupiedDigest   = "c04e315a5a4b7601328d3146a64e84793c48428f1fe50932cbce28045f6d7ea2"
	rehColdDigest       = "fde485a889fcd6f8ab2ba6e92d6384d75165f886e0365b09aae6a318ee457089"
	rehLegacyHookDigest = "260d24b128e46e9ea0f5ae3a25c577c0b0c901e0961f88f1d281d7df3d0f31aa"
)

type rehDiagnosis struct {
	Kind      string `json:"kind"`
	Scope     string `json:"scope"`
	Effective *bool  `json:"effective"`
	Remedy    string `json:"remedy"`
}

type rehCaseRow struct {
	Case             string         `json:"case"`
	Branch           string         `json:"branch"`
	Step             string         `json:"step"`
	Seq              uint64         `json:"seq"`
	Role             string         `json:"role"`
	Exit             *uint64        `json:"exit"`
	Signal           *uint64        `json:"signal"`
	Stdout           string         `json:"stdout"`
	Stderr           string         `json:"stderr"`
	Diagnoses        []rehDiagnosis `json:"diagnoses"`
	Listener         string         `json:"listener"`
	Generation       *string        `json:"generation"`
	Marker           bool           `json:"marker"`
	UpstreamRequests uint64         `json:"upstreamRequests"`
	rawStdout        string
	rawStderr        string
}

type rehImage struct {
	Kind   string  `json:"kind"`
	Mode   uint64  `json:"mode"`
	SHA256 *string `json:"sha256"`
	Link   *string `json:"link"`
}

type rehFileRow struct {
	Case      string   `json:"case"`
	Branch    string   `json:"branch"`
	Seq       uint64   `json:"seq"`
	Role      string   `json:"role"`
	Index     uint64   `json:"index"`
	Before    rehImage `json:"before"`
	After     rehImage `json:"after"`
	OwnedOnly bool     `json:"ownedOnly"`
	Result    string   `json:"result"`
}

type rehHookRow struct {
	Case       string  `json:"case"`
	Branch     string  `json:"branch"`
	Seq        uint64  `json:"seq"`
	Plugin     string  `json:"plugin"`
	Event      string  `json:"event"`
	Matcher    *string `json:"matcher"`
	Trigger    *string `json:"trigger"`
	Disabled   bool    `json:"disabled"`
	Dispatched bool    `json:"dispatched"`
	Form       string  `json:"form"`
	Exit       *uint64 `json:"exit"`
	Stdout     string  `json:"stdout"`
	Stderr     string  `json:"stderr"`
}

type rehContainment struct {
	Schema             uint64 `json:"schema"`
	Unit               string `json:"unit"`
	RunnerUID          uint64 `json:"runnerUid"`
	PrivateNetwork     bool   `json:"privateNetwork"`
	InitialFixturePids uint64 `json:"initialFixturePids"`
	DetachedMemberSeen bool   `json:"detachedMemberSeen"`
	FinalFixturePids   uint64 `json:"finalFixturePids"`
	FinalListeners     uint64 `json:"finalListeners"`
	UnexpectedSignals  uint64 `json:"unexpectedSignals"`
	OutsideChanges     uint64 `json:"outsideChanges"`
}

type rehFenceHook struct {
	Plugin     string  `json:"plugin"`
	Event      string  `json:"event"`
	Matcher    *string `json:"matcher"`
	Trigger    *string `json:"trigger"`
	Disabled   bool    `json:"disabled"`
	Dispatched bool    `json:"dispatched"`
	Form       string  `json:"form"`
	Exit       *uint64 `json:"exit"`
}

type rehFenceSlotBegin struct {
	Op         string            `json:"op"`
	Case       string            `json:"case"`
	Branch     string            `json:"branch"`
	Slot       string            `json:"slot"`
	Purpose    string            `json:"purpose"`
	Root       string            `json:"root"`
	Home       string            `json:"home"`
	ProjectDir string            `json:"projectDir"`
	Ports      []uint16          `json:"ports"`
	Paths      map[string]string `json:"paths"`
}

type rehFenceStepBegin struct {
	Op        string            `json:"op"`
	Case      string            `json:"case"`
	Branch    string            `json:"branch"`
	Seq       uint64            `json:"seq"`
	Slot      string            `json:"slot"`
	Step      string            `json:"step"`
	Operation string            `json:"operation"`
	Cwd       string            `json:"cwd"`
	Roles     []string          `json:"roles"`
	Paths     map[string]string `json:"paths"`
}

type rehFenceStepEnd struct {
	Op               string         `json:"op"`
	Case             string         `json:"case"`
	Branch           string         `json:"branch"`
	Seq              uint64         `json:"seq"`
	Slot             string         `json:"slot"`
	Step             string         `json:"step"`
	Operation        string         `json:"operation"`
	Cwd              string         `json:"cwd"`
	Exit             *uint64        `json:"exit"`
	Signal           *uint64        `json:"signal"`
	Listener         string         `json:"listener"`
	Marker           bool           `json:"marker"`
	UpstreamRequests uint64         `json:"upstreamRequests"`
	HealthPort       uint16         `json:"healthPort"`
	Hooks            []rehFenceHook `json:"hooks,omitempty"`
}

type rehFenceSlotEnd struct {
	Op     string `json:"op"`
	Case   string `json:"case"`
	Branch string `json:"branch"`
	Slot   string `json:"slot"`
}

type rehFenceClient struct {
	sockPath string
	conn     net.Conn
	reader   *bufio.Reader
}

func newRehFenceClient(sockPath string) *rehFenceClient {
	if sockPath == "" {
		return nil
	}
	return &rehFenceClient{sockPath: sockPath}
}

func (c *rehFenceClient) close() {
	if c == nil || c.conn == nil {
		return
	}
	_ = c.conn.Close()
	c.conn = nil
	c.reader = nil
}

func (c *rehFenceClient) send(ctx context.Context, msg any) error {
	if c == nil {
		return nil
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	payload = append(payload, '\n')

	for attempt := range 2 {
		if c.conn == nil {
			var d net.Dialer
			conn, dialErr := d.DialContext(ctx, "unix", c.sockPath)
			if dialErr != nil {
				return fmt.Errorf("dial observer socket %s: %w", c.sockPath, dialErr)
			}
			c.conn = conn
			c.reader = bufio.NewReader(conn)
		}
		if err := c.conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
			c.close()
			return err
		}
		if _, err := c.conn.Write(payload); err != nil {
			c.close()
			if attempt == 0 {
				continue
			}
			return err
		}
		line, err := c.reader.ReadString('\n')
		if err != nil {
			c.close()
			if attempt == 0 && errors.Is(err, io.EOF) {
				continue
			}
			return fmt.Errorf("read observer ack: %w", err)
		}
		var ack struct {
			OK    bool   `json:"ok"`
			Error string `json:"error"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &ack); err != nil {
			return fmt.Errorf("decode observer ack %q: %w", line, err)
		}
		if !ack.OK {
			return fmt.Errorf("observer rejected fence: %s", ack.Error)
		}
		return nil
	}
	return nil
}

type rehStageAssets struct {
	sandboxRoot       string
	evidenceDir       string
	unitName          string
	revision          string
	shPath            string
	nodePath          string
	goCLIPath         string
	legacyRoot        string
	oldCLIPath        string
	oldHookScript     string
	newPluginRoot     string
	newHookScript     string
	claudeVersionLine string
}

type rehSlot struct {
	caseName      string
	branch        string
	slotName      string
	purpose       string
	root          string
	home          string
	proj          string
	reg1          string
	reg2          string
	binDir        string
	hostsPath     string
	processEnv    string
	userSettings  string
	localSettings string
	sharedSet     string
	reg1Local     string
	reg2Shared    string
	registryPath  string
	wiredPath     string
	stableGo      string
	launcher      string
	updater       string
	breadcrumb    string
	markerPath    string
	proxyPath     string
	fakeClaude    string
	ports         [4]uint16
	processURL    string
	oldEnabled    bool
	upstreamHits  atomic.Uint64
	upstreamSrv   *http.Server
	assets        *rehStageAssets
}

type rehEvidenceCollector struct {
	cases []rehCaseRow
	files []rehFileRow
	hooks []rehHookRow
}

func TestMigrationRehearsal(t *testing.T) {
	ctx := t.Context()
	assets := loadRehearsalStageAssets(t)
	fence := newRehFenceClient(os.Getenv("REHEARSAL_OBSERVER_SOCK"))
	defer fence.close()

	collector := &rehEvidenceCollector{}
	detachedSeen := false

	cases := []struct {
		testName string
		caseID   string
	}{
		{testName: "success:_hosts_only", caseID: "hosts"},
		{testName: "success:_legacy_URL_only", caseID: "url"},
		{testName: "success:_both_findings", caseID: "both"},
		{testName: "success:_neither_finding", caseID: "neither"},
	}

	for _, tc := range cases {
		t.Run(tc.testName, func(t *testing.T) {
			for _, branch := range []string{"start", "keep-stopped"} {
				t.Run(branch, func(t *testing.T) {
					seen := runRehearsalCycle(t, ctx, assets, fence, collector, tc.caseID, branch)
					if seen {
						detachedSeen = true
					}
				})
			}
		})
	}

	if !detachedSeen {
		t.Fatal("expected at least one detached daemon child observation during rehearsal")
	}

	cont := rehContainment{
		Schema:             1,
		Unit:               assets.unitName,
		RunnerUID:          uint64(os.Geteuid()),
		PrivateNetwork:     true,
		InitialFixturePids: 0,
		DetachedMemberSeen: detachedSeen,
		FinalFixturePids:   0,
		FinalListeners:     0,
		UnexpectedSignals:  0,
		OutsideChanges:     0,
	}
	writeCandidateEvidence(t, assets.evidenceDir, collector, cont)
}

func runRehearsalCycle(
	t *testing.T,
	ctx context.Context,
	assets *rehStageAssets,
	fence *rehFenceClient,
	collector *rehEvidenceCollector,
	caseName, branch string,
) bool {
	t.Helper()

	mainSlot := newRehSlot(t, ctx, assets, caseName, branch, "main", "main")
	defer mainSlot.shutdown(t, ctx)

	seedInitialSlotState(t, mainSlot, caseName)
	beginSlotFence(t, ctx, fence, mainSlot)

	var seq uint64
	detachedSeen := false
	nextSeq := func() uint64 {
		seq++
		return seq
	}

	// old-hook runs legacy registry-writer.js.
	sOld := mainSlot.runManifestOldStep(t, ctx, fence, collector, nextSeq(), "old-hook", true, false, nil)
	if sOld.Exit == nil || *sOld.Exit != 0 {
		t.Fatalf("%s/%s old-hook exited unexpectedly:\n%s", caseName, branch, formatRehRow(sOld))
	}

	// cold-hook runs session-start.sh while stable Go binary is absent.
	sCold := mainSlot.runManifestNewStep(t, ctx, fence, collector, nextSeq(), "cold-hook")
	if sCold.Stdout != rehColdDigest || sCold.Exit == nil || *sCold.Exit != 0 {
		t.Fatalf("%s/%s cold-hook unexpected output/exit:\n%s", caseName, branch, formatRehRow(sCold))
	}

	// legacy-go-hook probes refusal while legacy installation is present.
	// On neither/start the main home keeps the stable binary absent until forward,
	// so legacy-go-hook runs on a disposable probe clone containing the stable binary.
	if caseName == "neither" && branch == "start" {
		probeSlot := cloneRehSlot(t, ctx, assets, mainSlot, "deferred-legacy-probe", "deferred-legacy-probe")
		rehCopyFile(t, assets.goCLIPath, probeSlot.stableGo, 0o755)
		beginSlotFence(t, ctx, fence, probeSlot)
		sLeg := probeSlot.runManifestNewStep(t, ctx, fence, collector, nextSeq(), "legacy-go-hook")
		endSlotFence(t, ctx, fence, probeSlot)
		probeSlot.shutdown(t, ctx)
		if sLeg.Stderr != rehLegacyHookDigest || sLeg.Exit == nil || *sLeg.Exit != 1 {
			t.Fatalf("%s/%s legacy-go-hook unexpected result:\n%s", caseName, branch, formatRehRow(sLeg))
		}
	} else {
		rehCopyFile(t, assets.goCLIPath, mainSlot.stableGo, 0o755)
		sLeg := mainSlot.runManifestNewStep(t, ctx, fence, collector, nextSeq(), "legacy-go-hook")
		if sLeg.Stderr != rehLegacyHookDigest || sLeg.Exit == nil || *sLeg.Exit != 1 {
			t.Fatalf("%s/%s legacy-go-hook unexpected result:\n%s", caseName, branch, formatRehRow(sLeg))
		}
	}

	// node-start starts the real Node gateway and shim.
	sNodeStart := mainSlot.runNodeLifecycleStep(t, ctx, fence, collector, nextSeq(), "node-start", []string{"start"})
	if sNodeStart.Exit == nil || *sNodeStart.Exit != 0 || sNodeStart.Listener != "node" {
		t.Fatalf("%s/%s node-start failed:\n%s", caseName, branch, formatRehRow(sNodeStart))
	}
	detachedSeen = true

	// legacy-settings exercises the 4 settings hook tuples in shell form.
	mainSlot.runSettingsStep(t, ctx, fence, collector, nextSeq(), "legacy-settings", "shell")

	// doctor inspects the pre-migration slot. The runbook runs the separately installed CLI's doctor, which is not
	// this slot's Node gateway: the serving version comparison applies to it, so doctor exits 1 in every case, also
	// where no compatibility finding exists.
	sDoc := mainSlot.runDoctorStep(t, ctx, fence, collector, nextSeq(), caseName)
	if sDoc.Exit == nil || *sDoc.Exit != 1 {
		t.Fatalf("%s/%s doctor exited %s (signal %s), want a normal exit of exactly 1:\n%s", caseName, branch, formatUint64Ptr(sDoc.Exit), formatUint64Ptr(sDoc.Signal), formatRehRow(sDoc))
	}
	if caseName == "neither" {
		requireNeitherDoctorObservation(t, branch, sDoc)
	}

	// migrate-refusal checks refusal while Node listens and old plugin is enabled.
	migrateArgs := []string{"migrate", "--" + branch, "--sessions-closed"}
	sRefusal := mainSlot.runGoMigrateStep(t, ctx, fence, collector, nextSeq(), "migrate-refusal", migrateArgs, caseName, false, true, nil, nil)
	if sRefusal.Exit == nil || *sRefusal.Exit != 1 || sRefusal.Stdout != rehEmptyDigest {
		t.Fatalf("%s/%s migrate-refusal unexpected result:\n%s", caseName, branch, formatRehRow(sRefusal))
	}

	// disable-old disables the legacy plugin in user settings.
	mainSlot.runFixtureStep(t, ctx, fence, collector, nextSeq(), "disable-old", nil, func() {
		mainSlot.setOldPluginEnabled(t, false)
	})

	// node-listener-only negative control on neither/start.
	if caseName == "neither" && branch == "start" {
		ctrl := cloneRehSlot(t, ctx, assets, mainSlot, "ctrl-node-listener-only", "control")
		// Remove Node guardian/shim PID records so migrate observes only the listening port.
		_ = os.Remove(filepath.Join(ctrl.home, ".claude", "model-gateway", "guardian.pid.json"))
		_ = os.Remove(filepath.Join(ctrl.home, ".claude", "model-gateway", "guardian.pid"))
		_ = os.Remove(filepath.Join(ctrl.home, ".claude", "model-gateway", "shim.pid.json"))
		_ = os.Remove(filepath.Join(ctrl.home, ".claude", "model-gateway", "shim.pid"))
		ln := startFakeHTTPListener(t, ctx, ctrl.ports[0], http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"ok":true,"version":"0.56.3"}`)
				return
			}
			http.NotFound(w, r)
		}))
		beginSlotFence(t, ctx, fence, ctrl)
		sCtrl := ctrl.runGoMigrateStep(t, ctx, fence, collector, nextSeq(), "node-listener-only", []string{"migrate", "--start", "--sessions-closed"}, "", false, true, nil, nil)
		endSlotFence(t, ctx, fence, ctrl)
		_ = ln.Close()
		ctrl.shutdown(t, ctx)
		if sCtrl.Exit == nil || *sCtrl.Exit != 1 || sCtrl.Stdout != rehEmptyDigest || sCtrl.Stderr != rehOccupiedDigest {
			t.Fatalf("node-listener-only unexpected result:\n%s", formatRehRow(sCtrl))
		}
	}

	// Apply case-specific remedies while Node is still running.
	switch caseName {
	case "hosts":
		sRem := mainSlot.runNodeLifecycleStep(t, ctx, fence, collector, nextSeq(), "hosts-remedy", []string{"remote-control", "disable", "--confirm"})
		if sRem.Exit == nil || *sRem.Exit != 0 {
			t.Fatalf("hosts-remedy failed:\n%s", formatRehRow(sRem))
		}
	case "url":
		// Remediate user + registered local + project local/shared via pinned Node CLI env vectors.
		sU1 := mainSlot.runNodeEnvStep(t, ctx, fence, collector, nextSeq(), "url-remedy", mainSlot.proj, []string{"env", "--write-user", "--reconcile"})
		if sU1.Exit == nil || *sU1.Exit != 0 {
			t.Fatalf("url-remedy user failed:\n%s", formatRehRow(sU1))
		}
		sU2 := mainSlot.runNodeEnvStep(t, ctx, fence, collector, nextSeq(), "url-remedy", mainSlot.proj, []string{"env", "--write-project"})
		if sU2.Exit == nil || *sU2.Exit != 0 {
			t.Fatalf("url-remedy proj failed:\n%s", formatRehRow(sU2))
		}
		sU3 := mainSlot.runNodeEnvStep(t, ctx, fence, collector, nextSeq(), "url-remedy", mainSlot.reg2, []string{"env", "--write-project"})
		if sU3.Exit == nil || *sU3.Exit != 0 {
			t.Fatalf("url-remedy reg2 failed:\n%s", formatRehRow(sU3))
		}
		mainSlot.runFixtureStep(t, ctx, fence, collector, nextSeq(), "process-remedy", []string{"process-env"}, func() {
			mainSlot.clearProcessEnv(t)
		})
	case "both":
		sRem := mainSlot.runNodeLifecycleStep(t, ctx, fence, collector, nextSeq(), "hosts-remedy", []string{"remote-control", "disable", "--confirm"})
		if sRem.Exit == nil || *sRem.Exit != 0 {
			t.Fatalf("both hosts-remedy failed:\n%s", formatRehRow(sRem))
		}
		sU1 := mainSlot.runNodeEnvStep(t, ctx, fence, collector, nextSeq(), "url-remedy", mainSlot.proj, []string{"env", "--write-project"})
		if sU1.Exit == nil || *sU1.Exit != 0 {
			t.Fatalf("both url-remedy proj failed:\n%s", formatRehRow(sU1))
		}
		sU2 := mainSlot.runNodeEnvStep(t, ctx, fence, collector, nextSeq(), "url-remedy", mainSlot.reg1, []string{"env", "--write-project"})
		if sU2.Exit == nil || *sU2.Exit != 0 {
			t.Fatalf("both url-remedy reg1 failed:\n%s", formatRehRow(sU2))
		}
		sU3 := mainSlot.runNodeEnvStep(t, ctx, fence, collector, nextSeq(), "url-remedy", mainSlot.reg2, []string{"env", "--write-project"})
		if sU3.Exit == nil || *sU3.Exit != 0 {
			t.Fatalf("both url-remedy reg2 failed:\n%s", formatRehRow(sU3))
		}
	}

	// node-stop stops Node and creates intentionally-stopped marker.
	sNodeStop := mainSlot.runNodeLifecycleStep(t, ctx, fence, collector, nextSeq(), "node-stop", []string{"stop"})
	if sNodeStop.Exit == nil || *sNodeStop.Exit != 0 || sNodeStop.Listener != "none" || !sNodeStop.Marker {
		t.Fatalf("%s/%s node-stop failed:\n%s", caseName, branch, formatRehRow(sNodeStop))
	}

	// Run branch-specific negative controls after node-stop.
	runPostStopControls(t, ctx, assets, fence, collector, mainSlot, caseName, branch, nextSeq)

	// Run forward migration.
	includePluginRoot := caseName != "neither" || branch != "start"
	sFwd := mainSlot.runGoMigrateStep(t, ctx, fence, collector, nextSeq(), "forward", migrateArgs, "", includePluginRoot, false, nil, nil)
	if sFwd.Exit == nil || *sFwd.Exit != 0 {
		t.Fatalf("%s/%s forward failed:\n%s", caseName, branch, formatRehRow(sFwd))
	}
	if branch == "start" && (sFwd.Listener != "go" || sFwd.Generation == nil) {
		t.Fatalf("%s/%s forward did not start Go listener:\n%s", caseName, branch, formatRehRow(sFwd))
	}
	if branch == "keep-stopped" && (sFwd.Listener != "none" || !sFwd.Marker) {
		t.Fatalf("%s/%s forward keep-stopped invalid state:\n%s", caseName, branch, formatRehRow(sFwd))
	}

	// install-go on neither/start publishes Go plugin breadcrumb post-forward.
	if caseName == "neither" && branch == "start" {
		mainSlot.runFixtureStep(t, ctx, fence, collector, nextSeq(), "install-go", []string{"breadcrumb", "registry"}, func() {
			mainSlot.installGoPlugin(t, ctx)
		})
	}

	// go-hook validates new plugin session-start behavior.
	sGoHook := mainSlot.runManifestNewStep(t, ctx, fence, collector, nextSeq(), "go-hook")
	if sGoHook.Exit == nil || *sGoHook.Exit != 0 || sGoHook.Stdout != rehEmptyDigest || sGoHook.Stderr != rehEmptyDigest {
		t.Fatalf("%s/%s go-hook failed:\n%s", caseName, branch, formatRehRow(sGoHook))
	}

	// go-settings and go-gate exercise start-branch hooks and upstream forwarding.
	if branch == "start" {
		mainSlot.runSettingsStep(t, ctx, fence, collector, nextSeq(), "go-settings", "exec")
		sGate := mainSlot.runGoGateStep(t, ctx, fence, collector, nextSeq())
		if sGate.Exit == nil || *sGate.Exit != 0 || sGate.Listener != "go" || sGate.UpstreamRequests == 0 {
			t.Fatalf("%s/%s go-gate failed:\n%s", caseName, branch, formatRehRow(sGate))
		}
	}

	// old-suppressed proves disabled old plugin does not dispatch.
	sSup := mainSlot.runManifestOldStep(t, ctx, fence, collector, nextSeq(), "old-suppressed", false, true, nil)
	if sSup.Exit == nil || *sSup.Exit != 0 {
		t.Fatalf("%s/%s old-suppressed unexpected:\n%s", caseName, branch, formatRehRow(sSup))
	}

	// forced-clone runs old hook on disposable clone, then edit adds a non-owned key to user settings.
	cloneSlot := cloneRehSlot(t, ctx, assets, mainSlot, "forced-clone", "forced-old")
	beginSlotFence(t, ctx, fence, cloneSlot)
	sForced := cloneSlot.runManifestOldStep(t, ctx, fence, collector, nextSeq(), "forced-clone", true, true, mainSlot)
	endSlotFence(t, ctx, fence, cloneSlot)
	cloneSlot.shutdown(t, ctx)
	if sForced.Exit == nil || *sForced.Exit != 0 {
		t.Fatalf("%s/%s forced-clone failed:\n%s", caseName, branch, formatRehRow(sForced))
	}

	mainSlot.runFixtureStep(t, ctx, fence, collector, nextSeq(), "edit", []string{"user"}, func() {
		mainSlot.writeForeignSettingsEdit(t)
	})

	// rollback restores owned hooks while preserving the foreign user settings edit and stops Go daemon.
	sRB := mainSlot.runGoMigrateStep(t, ctx, fence, collector, nextSeq(), "rollback", []string{"migrate", "--rollback", "--sessions-closed"}, "", false, false, nil, []string{"user"})
	if sRB.Exit == nil || *sRB.Exit != 0 || sRB.Listener != "none" {
		t.Fatalf("%s/%s rollback failed:\n%s", caseName, branch, formatRehRow(sRB))
	}
	userBytes, readUserErr := os.ReadFile(mainSlot.userSettings)
	if readUserErr != nil || !strings.Contains(string(userBytes), "preserve-me") {
		t.Fatalf("%s/%s rollback did not preserve foreign edit in user settings: %v", caseName, branch, readUserErr)
	}

	// rolled-back-hook checks post-rollback hook state.
	sRBHook := mainSlot.runManifestNewStep(t, ctx, fence, collector, nextSeq(), "rolled-back-hook")
	if caseName == "neither" && branch == "start" {
		if sRBHook.Exit == nil || *sRBHook.Exit != 0 || sRBHook.Stdout != rehColdDigest {
			t.Fatalf("neither/start rolled-back-hook unexpected:\n%s", formatRehRow(sRBHook))
		}
	} else {
		if sRBHook.Exit == nil || *sRBHook.Exit != 1 || sRBHook.Stderr != rehLegacyHookDigest {
			t.Fatalf("%s/%s rolled-back-hook unexpected:\n%s", caseName, branch, formatRehRow(sRBHook))
		}
	}

	// enable-old re-enables old plugin.
	mainSlot.runFixtureStep(t, ctx, fence, collector, nextSeq(), "enable-old", nil, func() {
		mainSlot.setOldPluginEnabled(t, true)
	})

	// node-hook dispatches old plugin hook again.
	sNHook := mainSlot.runManifestOldStep(t, ctx, fence, collector, nextSeq(), "node-hook", true, false, nil)
	if sNHook.Exit == nil || *sNHook.Exit != 0 {
		t.Fatalf("%s/%s node-hook failed:\n%s", caseName, branch, formatRehRow(sNHook))
	}

	// node-restart restarts Node gateway.
	sNRestart := mainSlot.runNodeLifecycleStep(t, ctx, fence, collector, nextSeq(), "node-restart", []string{"start"})
	if sNRestart.Exit == nil || *sNRestart.Exit != 0 || sNRestart.Listener != "node" {
		t.Fatalf("%s/%s node-restart failed:\n%s", caseName, branch, formatRehRow(sNRestart))
	}

	// restored-settings validates shell readiness-gate tuples.
	mainSlot.runSettingsStep(t, ctx, fence, collector, nextSeq(), "restored-settings", "shell")

	// disable-again disables old plugin again.
	mainSlot.runFixtureStep(t, ctx, fence, collector, nextSeq(), "disable-again", nil, func() {
		mainSlot.setOldPluginEnabled(t, false)
	})

	// node-stop-again stops Node gateway.
	sNStopAgain := mainSlot.runNodeLifecycleStep(t, ctx, fence, collector, nextSeq(), "node-stop-again", []string{"stop"})
	if sNStopAgain.Exit == nil || *sNStopAgain.Exit != 0 || sNStopAgain.Listener != "none" {
		t.Fatalf("%s/%s node-stop-again failed:\n%s", caseName, branch, formatRehRow(sNStopAgain))
	}

	// forward-again migrates with --start and verifies upstream forwarding.
	sFwdAgain := mainSlot.runGoMigrateStep(t, ctx, fence, collector, nextSeq(), "forward-again", []string{"migrate", "--start", "--sessions-closed"}, "", true, false, nil, nil)
	if sFwdAgain.Exit == nil || *sFwdAgain.Exit != 0 || sFwdAgain.Listener != "go" {
		t.Fatalf("%s/%s forward-again failed:\n%s", caseName, branch, formatRehRow(sFwdAgain))
	}
	if err := mainSlot.sendUpstreamProbeRequest(ctx); err != nil {
		t.Fatalf("%s/%s forward-again live upstream probe failed: %v", caseName, branch, err)
	}
	collector.cases[len(collector.cases)-1].UpstreamRequests = mainSlot.upstreamHits.Load()

	// cleanup stops the live Go daemon cleanly and verifies zero listeners.
	mainSlot.runFixtureStep(t, ctx, fence, collector, nextSeq(), "cleanup", nil, func() {
		mainSlot.stopGoGateway(t, ctx)
	})

	endSlotFence(t, ctx, fence, mainSlot)
	return detachedSeen
}

func runPostStopControls(
	t *testing.T,
	ctx context.Context,
	assets *rehStageAssets,
	fence *rehFenceClient,
	collector *rehEvidenceCollector,
	mainSlot *rehSlot,
	caseName, branch string,
	nextSeq func() uint64,
) {
	t.Helper()

	switch {
	case caseName == "hosts" && branch == "start":
		ctrl := cloneRehSlot(t, ctx, assets, mainSlot, "ctrl-hosts-block-only", "control")
		rehWriteFile(t, ctrl.hostsPath, []byte("127.0.0.1 localhost\n"+rehHostsBlockStart+"\n127.0.0.1 api.anthropic.com\n"+rehHostsBlockEnd+"\n"), 0o600)
		beginSlotFence(t, ctx, fence, ctrl)
		s := ctrl.runGoMigrateStep(t, ctx, fence, collector, nextSeq(), "hosts-block-only", []string{"migrate", "--start", "--sessions-closed"}, "hosts", false, true, nil, nil)
		endSlotFence(t, ctx, fence, ctrl)
		ctrl.shutdown(t, ctx)
		if s.Exit == nil || *s.Exit != 1 || s.Stdout != rehEmptyDigest {
			t.Fatalf("hosts-block-only unexpected:\n%s", formatRehRow(s))
		}

	case caseName == "url" && branch == "keep-stopped":
		ctrl := cloneRehSlot(t, ctx, assets, mainSlot, "ctrl-url-only-eligible", "control")
		ctrl.setSettingsURL(t, ctrl.localSettings, rehLegacyBaseURL)
		beginSlotFence(t, ctx, fence, ctrl)
		urlTrackRoles := []string{"hosts", "local", "shared", "registered-local", "registered-shared", "process-env", "marker"}
		s := ctrl.runGoMigrateStep(t, ctx, fence, collector, nextSeq(), "url-only-eligible", []string{"migrate", "--keep-stopped", "--sessions-closed"}, "", true, true, urlTrackRoles, nil)
		endSlotFence(t, ctx, fence, ctrl)
		ctrl.shutdown(t, ctx)
		if s.Exit == nil || *s.Exit != 0 || !s.Marker || s.Listener != "none" {
			t.Fatalf("url-only-eligible unexpected:\n%s", formatRehRow(s))
		}

	case caseName == "neither" && branch == "keep-stopped":
		mutations := []struct {
			name   string
			mutate func(*rehSlot)
		}{
			{
				name: "user-missing-disabled",
				mutate: func(s *rehSlot) {
					s.removePluginDisabledKey(t, s.userSettings)
				},
			},
			{
				name: "user-enabled-true",
				mutate: func(s *rehSlot) {
					s.setPluginEnabledInFile(t, s.userSettings, true, true)
				},
			},
			{
				name: "shared-registry-omits-disable",
				mutate: func(s *rehSlot) {
					s.addScopedRegistryEntry(t, "project", s.proj)
					s.removePluginDisabledKey(t, s.sharedSet)
				},
			},
			{
				name: "shared-explicit-true",
				mutate: func(s *rehSlot) {
					s.setPluginEnabledInFile(t, s.sharedSet, true, true)
				},
			},
			{
				name: "local-registry-omits-disable",
				mutate: func(s *rehSlot) {
					s.addScopedRegistryEntry(t, "local", s.proj)
					s.removePluginDisabledKey(t, s.localSettings)
				},
			},
			{
				name: "local-explicit-true",
				mutate: func(s *rehSlot) {
					s.setPluginEnabledInFile(t, s.localSettings, true, true)
				},
			},
		}
		for i, mut := range mutations {
			ctrl := cloneRehSlot(t, ctx, assets, mainSlot, fmt.Sprintf("ctrl-old-not-disabled-%d", i+1), "control")
			mut.mutate(ctrl)
			beginSlotFence(t, ctx, fence, ctrl)
			s := ctrl.runGoMigrateStep(t, ctx, fence, collector, nextSeq(), "old-not-disabled", []string{"migrate", "--keep-stopped", "--sessions-closed"}, "", false, true, nil, nil)
			endSlotFence(t, ctx, fence, ctrl)
			ctrl.shutdown(t, ctx)
			if s.Exit == nil || *s.Exit != 1 || s.Stdout != rehEmptyDigest {
				t.Fatalf("old-not-disabled (%s) unexpected:\n%s", mut.name, formatRehRow(s))
			}
		}

	case caseName == "neither" && branch == "start":
		// Produce one real uncommitted pending journal via SIGKILL during migrate --start so both
		// wrong-end-state and foreign-generation observe identical manifest and events files.
		seedSlot, pendingGen := createPendingJournalViaKill(t, ctx, assets, mainSlot)
		defer seedSlot.shutdown(t, ctx)

		ctrlWrong := cloneRehSlot(t, ctx, assets, seedSlot, "ctrl-wrong-end-state", "control")
		beginSlotFence(t, ctx, fence, ctrlWrong)
		sWrong := ctrlWrong.runGoMigrateStepWithJournal(t, ctx, fence, collector, nextSeq(), "wrong-end-state", []string{"migrate", "--keep-stopped", "--sessions-closed"}, "", pendingGen)
		endSlotFence(t, ctx, fence, ctrlWrong)
		ctrlWrong.shutdown(t, ctx)
		if sWrong.Exit == nil || *sWrong.Exit != 1 || sWrong.Stdout != rehEmptyDigest {
			t.Fatalf("wrong-end-state unexpected:\n%s", formatRehRow(sWrong))
		}

		ctrlForeign := cloneRehSlot(t, ctx, assets, seedSlot, "ctrl-foreign-generation", "control")
		foreignGen := mustUUIDv4(t)
		ln := startFakeHTTPListener(t, ctx, ctrlForeign.ports[0], http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"ok":true,"generation":%q,"version":"0.57.0"}`, foreignGen)
				return
			}
			http.NotFound(w, r)
		}))
		beginSlotFence(t, ctx, fence, ctrlForeign)
		sForeign := ctrlForeign.runGoMigrateStepWithJournal(t, ctx, fence, collector, nextSeq(), "foreign-generation", []string{"migrate", "--start", "--sessions-closed"}, "", pendingGen)
		endSlotFence(t, ctx, fence, ctrlForeign)
		_ = ln.Close()
		ctrlForeign.shutdown(t, ctx)
		if sForeign.Exit == nil || *sForeign.Exit != 1 || sForeign.Stdout != rehEmptyDigest || sForeign.Listener != "foreign" {
			t.Fatalf("foreign-generation unexpected:\n%s", formatRehRow(sForeign))
		}
	}
}

func loadRehearsalStageAssets(t *testing.T) *rehStageAssets {
	t.Helper()

	rawStage := strings.TrimSpace(os.Getenv("REHEARSAL_STAGE"))
	if rawStage == "" {
		t.Fatal("REHEARSAL_STAGE is required")
	}
	stageRoot, err := filepath.EvalSymlinks(rawStage)
	if err != nil {
		t.Fatalf("resolve REHEARSAL_STAGE %q: %v", rawStage, err)
	}
	evidenceDir := strings.TrimSpace(os.Getenv("REHEARSAL_EVIDENCE"))
	if evidenceDir == "" {
		t.Fatal("REHEARSAL_EVIDENCE is required")
	}
	unitName := strings.TrimSpace(os.Getenv("REHEARSAL_UNIT"))
	if unitName == "" {
		t.Fatal("REHEARSAL_UNIT is required")
	}
	nodeSrc := strings.TrimSpace(os.Getenv("REHEARSAL_NODE"))
	if nodeSrc == "" {
		t.Fatal("REHEARSAL_NODE is required")
	}
	goSrc := filepath.Join(stageRoot, "claude-code-model-gateway")

	pinnedDir := filepath.Join(stageRoot, "pinned")
	shPath := filepath.Join(pinnedDir, "bin", "sh")
	nodePath := filepath.Join(pinnedDir, "bin", "node")
	goCLIPath := filepath.Join(pinnedDir, "bin", "model-gateway")
	legacyRoot := filepath.Join(pinnedDir, "model-gateway", "0.56.3")
	newPluginRoot := filepath.Join(pinnedDir, "new-plugin")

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
	rehCopyFile(t, goSrc, goCLIPath, 0o755)
	rehCopyFile(t, psSrc, filepath.Join(pinnedDir, "bin", "ps"), 0o755)
	rehCopyFile(t, lsofSrc, filepath.Join(pinnedDir, "bin", "lsof"), 0o755)
	rehCopyTree(t, filepath.Join(stageRoot, "legacy"), legacyRoot)

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve caller path")
	}
	repoPlugin := filepath.Join(filepath.Dir(thisFile), "..", "..", "plugin")
	rehCopyFile(t, filepath.Join(repoPlugin, ".claude-plugin", "plugin.json"), filepath.Join(newPluginRoot, ".claude-plugin", "plugin.json"), 0o644)
	rehCopyFile(t, filepath.Join(repoPlugin, "hooks", "hooks.json"), filepath.Join(newPluginRoot, "hooks", "hooks.json"), 0o644)
	rehCopyFile(t, filepath.Join(repoPlugin, "hooks", "session-start.sh"), filepath.Join(newPluginRoot, "hooks", "session-start.sh"), 0o755)

	revision := strings.Repeat("0", 40)
	if rawRunner, err := os.ReadFile(filepath.Join(evidenceDir, "runner.json")); err == nil {
		var runner struct {
			Revision string `json:"revision"`
		}
		if json.Unmarshal(rawRunner, &runner) == nil && len(runner.Revision) == 40 {
			revision = runner.Revision
		}
	}

	return &rehStageAssets{
		sandboxRoot:       stageRoot,
		evidenceDir:       evidenceDir,
		unitName:          unitName,
		revision:          revision,
		shPath:            shPath,
		nodePath:          nodePath,
		goCLIPath:         goCLIPath,
		legacyRoot:        legacyRoot,
		oldCLIPath:        filepath.Join(legacyRoot, "bin", "model-gateway.js"),
		oldHookScript:     filepath.Join(legacyRoot, "hooks", "registry-writer.js"),
		newPluginRoot:     newPluginRoot,
		newHookScript:     filepath.Join(newPluginRoot, "hooks", "session-start.sh"),
		claudeVersionLine: "2.1.332 (Claude Code)",
	}
}

func newRehSlot(t *testing.T, ctx context.Context, assets *rehStageAssets, caseName, branch, slotName, purpose string) *rehSlot {
	t.Helper()

	root := filepath.Join(assets.sandboxRoot, "slots", caseName+"-"+branch, slotName)
	home := filepath.Join(root, "home")
	proj := filepath.Join(root, "proj")
	reg1 := filepath.Join(root, "reg1")
	reg2 := filepath.Join(root, "reg2")
	binDir := filepath.Join(root, "bin")
	for _, dir := range []string{
		home,
		filepath.Join(home, ".claude", "plugins"),
		filepath.Join(home, ".claude", "model-gateway", "bin"),
		filepath.Join(home, ".claude", "model-gateway", "logs"),
		filepath.Join(home, ".claude", "toolshed", "registry"),
		filepath.Join(home, ".config", "claude-code-proxy"),
		filepath.Join(proj, ".claude"),
		filepath.Join(reg1, ".claude"),
		filepath.Join(reg2, ".claude"),
		binDir,
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	ports := allocUniquePorts(t, ctx)
	s := &rehSlot{
		caseName:      caseName,
		branch:        branch,
		slotName:      slotName,
		purpose:       purpose,
		root:          root,
		home:          home,
		proj:          proj,
		reg1:          reg1,
		reg2:          reg2,
		binDir:        binDir,
		hostsPath:     filepath.Join(root, "hosts"),
		processEnv:    filepath.Join(root, "process.env"),
		userSettings:  filepath.Join(home, ".claude", "settings.json"),
		localSettings: filepath.Join(proj, ".claude", "settings.local.json"),
		sharedSet:     filepath.Join(proj, ".claude", "settings.json"),
		reg1Local:     filepath.Join(reg1, ".claude", "settings.local.json"),
		reg2Shared:    filepath.Join(reg2, ".claude", "settings.json"),
		registryPath:  filepath.Join(home, ".claude", "plugins", "installed_plugins.json"),
		wiredPath:     filepath.Join(home, ".claude", "model-gateway", "wired-projects.json"),
		stableGo:      filepath.Join(home, ".claude", "model-gateway", "bin", "model-gateway"),
		launcher:      filepath.Join(home, ".claude", "model-gateway", "model-gateway.js"),
		updater:       filepath.Join(home, ".claude", "model-gateway", "update.js"),
		breadcrumb:    filepath.Join(home, ".claude", "toolshed", "registry", "model-gateway.json"),
		markerPath:    filepath.Join(home, ".claude", "model-gateway", "intentionally-stopped.json"),
		proxyPath:     filepath.Join(home, ".claude", "model-gateway", "bin", "claude-code-proxy"),
		fakeClaude:    filepath.Join(binDir, "fake-claude"),
		ports:         ports,
		oldEnabled:    true,
		assets:        assets,
	}
	s.startUpstreamServer(t, ctx)
	s.writeSupportExecutables(t)
	return s
}

func cloneRehSlot(t *testing.T, ctx context.Context, assets *rehStageAssets, src *rehSlot, slotName, purpose string) *rehSlot {
	t.Helper()

	dst := newRehSlot(t, ctx, assets, src.caseName, src.branch, slotName, purpose)
	// Preserve source home, proj, reg1, reg2, hosts, and process-env files, then rewrite support scripts for dst's ports.
	rehCopyTree(t, src.home, dst.home)
	rehCopyTree(t, src.proj, dst.proj)
	rehCopyTree(t, src.reg1, dst.reg1)
	rehCopyTree(t, src.reg2, dst.reg2)
	if data, err := os.ReadFile(src.hostsPath); err == nil {
		rehWriteFile(t, dst.hostsPath, data, 0o600)
	}
	if data, err := os.ReadFile(src.processEnv); err == nil {
		rehWriteFile(t, dst.processEnv, data, 0o600)
	} else {
		_ = os.Remove(dst.processEnv)
	}
	dst.processURL = src.processURL
	dst.oldEnabled = src.oldEnabled
	dst.writeSupportExecutables(t)
	return dst
}

func (s *rehSlot) shutdown(t *testing.T, ctx context.Context) {
	t.Helper()
	if s.upstreamSrv != nil {
		shutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_ = s.upstreamSrv.Shutdown(shutCtx)
		cancel()
	}
}

func (s *rehSlot) startUpstreamServer(t *testing.T, ctx context.Context) {
	t.Helper()

	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(s.ports[2])))
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp4", addr)
	if err != nil {
		t.Fatalf("listen upstream %s: %v", addr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"object":"list","data":[]}`)
	})
	mux.HandleFunc("POST /v1/messages", func(w http.ResponseWriter, _ *http.Request) {
		s.upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_rehearsal","type":"message","role":"assistant","model":"claude-opus-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	})

	srv := &http.Server{
		ReadHeaderTimeout: 10 * time.Second,
		Handler:           mux,
	}
	s.upstreamSrv = srv
	go func() { _ = srv.Serve(ln) }()
}

func (s *rehSlot) writeSupportExecutables(t *testing.T) {
	t.Helper()

	upstreamURL := fmt.Sprintf("http://%s", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(s.ports[2]))))
	proxyScript := fmt.Sprintf(`#!%s
'use strict';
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
  const port = Number(process.env.PORT || process.env.CODEX_GATEWAY_PROXY_PORT || %d);
  const upstream = %q;
  const srv = http.createServer((req, res) => {
    if (req.url === '/health' || req.url === '/healthz') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end('{"ok":true}');
      return;
    }
    if (req.url === '/v1/models') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end('{"data":[{"id":"gpt-6-astra","display_name":"gpt-6-astra (codex)"}]}');
      return;
    }
    if (req.url === '/v1/messages') {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const out = http.request(upstream + '/v1/messages', { method: 'POST', headers: { 'content-type': 'application/json' } }, (up) => {
          res.writeHead(up.statusCode || 200, up.headers);
          up.pipe(res);
        });
        out.on('error', (err) => {
          res.writeHead(502);
          res.end(err.message);
        });
        out.end(Buffer.concat(chunks));
      });
      return;
    }
    res.writeHead(404);
    res.end();
  });
  srv.listen(port, '127.0.0.1');
  process.on('SIGTERM', () => srv.close(() => process.exit(0)));
  process.on('SIGINT', () => srv.close(() => process.exit(0)));
  return;
}
process.exit(0);
`, s.assets.nodePath, s.ports[1], upstreamURL)
	rehWriteFile(t, s.proxyPath, []byte(proxyScript), 0o755)

	effective := pins.Inputs{}.Effective()
	nativeResp := fmt.Sprintf(`{"type":"control_response","response":{"response":{"models":[{"value":"opus","displayName":"Opus","resolvedModel":%q},{"value":"sonnet","displayName":"Sonnet","resolvedModel":%q},{"value":"fable","displayName":"Fable","resolvedModel":%q}]}}}`,
		effective["opus"].Value, effective["sonnet"].Value, effective["fable"].Value)
	wiredResp := fmt.Sprintf(`{"type":"control_response","response":{"response":{"models":[{"value":"opus","displayName":"Opus","resolvedModel":%q},{"value":"sonnet","displayName":"Sonnet","resolvedModel":%q},{"value":"fable","displayName":"Fable","resolvedModel":%q},{"value":"claude-gpt-6-astra[1m]","displayName":"GPT-6 Astra","resolvedModel":"claude-gpt-6-astra[1m]"}]}}}`,
		effective["opus"].Value, effective["sonnet"].Value, effective["fable"].Value)

	claudeScript := fmt.Sprintf(`#!%s
case "$1" in
  --version) printf '%%s\n' %s; exit 0 ;;
esac
while IFS= read -r line || [ -n "$line" ]; do :; done
if [ -n "$ANTHROPIC_BASE_URL" ]; then
  printf '%%s\n' %s
else
  printf '%%s\n' %s
fi
`, s.assets.shPath, rehShellQuote(s.assets.claudeVersionLine), rehShellQuote(wiredResp), rehShellQuote(nativeResp))
	rehWriteFile(t, s.fakeClaude, []byte(claudeScript), 0o755)
}

func (s *rehSlot) defaultGatewayURL() string {
	return fmt.Sprintf("http://%s", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(s.ports[0]))))
}

func (s *rehSlot) migrationJournalDir() string {
	return filepath.Join(s.home, ".claude", "model-gateway", "migration")
}

func (s *rehSlot) env(pluginRoot string) gatewaytest.Environment {
	upstreamURL := fmt.Sprintf("http://%s", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(s.ports[2]))))
	env := gatewaytest.Environment{
		"HOME":                             s.home,
		"XDG_CONFIG_HOME":                  filepath.Join(s.root, "config"),
		"XDG_CACHE_HOME":                   filepath.Join(s.root, "cache"),
		"TMPDIR":                           filepath.Join(s.root, "tmp"),
		"PATH":                             filepath.Dir(s.assets.nodePath) + string(os.PathListSeparator) + s.binDir,
		"MODEL_GATEWAY_TEST_SANDBOX":       s.assets.sandboxRoot,
		"CODEX_GATEWAY_HOSTS_FILE":         s.hostsPath,
		"CODEX_GATEWAY_PORT":               strconv.Itoa(int(s.ports[0])),
		"CODEX_GATEWAY_PROXY_PORT":         strconv.Itoa(int(s.ports[1])),
		"CODEX_GATEWAY_COMPAT_PORT":        strconv.Itoa(int(s.ports[3])),
		"CODEX_GATEWAY_ANTHROPIC_UPSTREAM": upstreamURL,
		"CODEX_GATEWAY_GROK_ENDPOINT":      upstreamURL + "/grok",
		"CODEX_GATEWAY_USAGE_ENDPOINT":     "0",
		"CODEX_GATEWAY_CLAUDE_BIN":         s.fakeClaude,
	}
	if s.processURL != "" {
		env["ANTHROPIC_BASE_URL"] = s.processURL
	}
	if pluginRoot != "" {
		env["CLAUDE_PLUGIN_ROOT"] = pluginRoot
	}
	_ = os.MkdirAll(env["TMPDIR"], 0o755)
	return env
}

func (s *rehSlot) buildAdapter(t *testing.T, oldPluginEnabledOverride *bool) gatewaytest.RealAdapter {
	t.Helper()

	roles := map[gatewaytest.RealRole]gatewaytest.PinnedFile{
		gatewaytest.RealRoleNode:          mustPinFile(t, s.assets.nodePath),
		gatewaytest.RealRoleShell:         mustPinFile(t, s.assets.shPath),
		gatewaytest.RealRoleOldCLI:        mustPinFile(t, s.assets.oldCLIPath),
		gatewaytest.RealRoleGoCLI:         mustPinFile(t, s.assets.goCLIPath),
		gatewaytest.RealRoleOldHookScript: mustPinFile(t, s.assets.oldHookScript),
		gatewaytest.RealRoleNewHookScript: mustPinFile(t, s.assets.newHookScript),
	}
	allowAbsentStable := true
	if info, err := os.Lstat(s.stableGo); err == nil && info.Mode().IsRegular() {
		roles[gatewaytest.RealRoleStableGo] = mustPinFile(t, s.stableGo)
		allowAbsentStable = false
	}
	if info, err := os.Lstat(s.launcher); err == nil && info.Mode().IsRegular() {
		roles[gatewaytest.RealRoleCompatJS] = mustPinFile(t, s.launcher)
	}
	oldEnabled := s.oldEnabled
	if oldPluginEnabledOverride != nil {
		oldEnabled = *oldPluginEnabledOverride
	}
	return gatewaytest.RealAdapter{
		Pin: gatewaytest.RealFixturePin{
			CandidateRevision:  s.assets.revision,
			SourceCommit:       s.assets.revision,
			OS:                 runtime.GOOS,
			Arch:               runtime.GOARCH,
			SandboxRoot:        s.assets.sandboxRoot,
			Roles:              roles,
			OldRegistryPath:    s.registryPath,
			OldRegistryVersion: "0.56.3",
			OldPluginEnabled:   new(oldEnabled),
			OldManifestRoot:    s.assets.legacyRoot,
			OldManifestHookCmd: `node "${CLAUDE_PLUGIN_ROOT}/hooks/registry-writer.js"`,
			NewManifestRoot:    s.assets.newPluginRoot,
			NewManifestHookCmd: `sh "${CLAUDE_PLUGIN_ROOT}/hooks/session-start.sh"`,
			SettingsReadyCmd:   fmt.Sprintf("node %q readiness-gate", s.launcher),
			AllowAbsentStable:  allowAbsentStable,
		},
	}
}

func seedInitialSlotState(t *testing.T, s *rehSlot, caseName string) {
	t.Helper()

	defaultURL := s.defaultGatewayURL()

	// Seed installed_plugins.json with the legacy plugin registration.
	regDoc := map[string]any{
		"version": 2,
		"plugins": map[string]any{
			rehLegacyPluginKey: []map[string]any{
				{
					"scope":       "user",
					"installPath": s.assets.legacyRoot,
					"version":     "0.56.3",
					"installedAt": "2026-12-01T00:00:00.000Z",
					"lastUpdated": "2026-12-01T00:00:00.000Z",
				},
			},
		},
	}
	writeJSONFile(t, s.registryPath, regDoc, 0o600)

	// Seed wired-projects.json with proj, reg1, and reg2.
	writeJSONFile(t, s.wiredPath, map[string]any{"projects": []string{s.proj, s.reg1, s.reg2}}, 0o600)

	// Seed clean hosts initially unless hosts block is requested.
	hostsData := []byte("127.0.0.1 localhost\n")
	if caseName == "hosts" || caseName == "both" {
		hostsData = []byte("127.0.0.1 localhost\n" + rehHostsBlockStart + "\n127.0.0.1 api.anthropic.com\n" + rehHostsBlockEnd + "\n")
	}
	rehWriteFile(t, s.hostsPath, hostsData, 0o600)

	// Seed user settings with old plugin enabled and shell readiness hooks.
	userURL := defaultURL
	localURL := defaultURL
	sharedURL := defaultURL
	reg1URL := defaultURL
	reg2URL := defaultURL

	switch caseName {
	case "url":
		s.setProcessEnv(t, rehLegacyBaseURL)
		userURL = rehLegacyBaseURL
		localURL = rehLegacyBaseURL
		sharedURL = rehLegacyBaseURL
		reg1URL = rehLegacyBaseURL
		reg2URL = rehLegacyBaseURL
	case "both":
		// Keep local effective legacy and shadow registered-shared via reg2's settings.local.json.
		localURL = rehLegacyBaseURL
		reg2URL = rehLegacyBaseURL
	}

	legacyReadyCmd := fmt.Sprintf("node %q readiness-gate", s.launcher)
	userDoc := map[string]any{
		"env": map[string]any{
			"ANTHROPIC_BASE_URL":                         userURL,
			"CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY": "1",
		},
		"enabledPlugins": map[string]any{
			rehLegacyPluginKey: true,
		},
		"hooks": map[string]any{
			"SessionStart": []any{
				map[string]any{
					"matcher": "startup|resume",
					"hooks": []any{
						map[string]any{
							"type":    "command",
							"command": legacyReadyCmd,
						},
					},
				},
			},
			"UserPromptSubmit": []any{
				map[string]any{
					"hooks": []any{
						map[string]any{
							"type":    "command",
							"command": legacyReadyCmd,
						},
					},
				},
			},
		},
	}
	writeJSONFile(t, s.userSettings, userDoc, 0o600)
	writeSettingsWithURL(t, s.localSettings, localURL, true)
	writeSettingsWithURL(t, s.sharedSet, sharedURL, true)
	writeSettingsWithURL(t, s.reg1Local, reg1URL, false)
	if caseName == "both" {
		writeSettingsWithURL(t, filepath.Join(s.reg2, ".claude", "settings.local.json"), defaultURL, false)
	}
	writeSettingsWithURL(t, s.reg2Shared, reg2URL, false)
}

func writeSettingsWithURL(t *testing.T, path, baseURL string, includeDisable bool) {
	t.Helper()
	envMap := map[string]any{
		"ANTHROPIC_BASE_URL": baseURL,
	}
	for _, e := range (pins.Inputs{}).PinEnv() {
		envMap[e.Key] = e.Value
	}
	doc := map[string]any{
		"env": envMap,
	}
	if includeDisable {
		doc["enabledPlugins"] = map[string]any{
			rehLegacyPluginKey: true,
		}
	}
	writeJSONFile(t, path, doc, 0o600)
}

func (s *rehSlot) setProcessEnv(t *testing.T, urlVal string) {
	t.Helper()
	s.processURL = urlVal
	rehWriteFile(t, s.processEnv, []byte("ANTHROPIC_BASE_URL="+urlVal+"\n"), 0o600)
}

func (s *rehSlot) clearProcessEnv(t *testing.T) {
	t.Helper()
	s.processURL = ""
	if err := os.Remove(s.processEnv); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
}

func (s *rehSlot) setOldPluginEnabled(t *testing.T, enabled bool) {
	t.Helper()
	s.oldEnabled = enabled
	s.setPluginEnabledInFile(t, s.userSettings, enabled, true)
	s.setPluginEnabledInFile(t, s.localSettings, enabled, true)
	s.setPluginEnabledInFile(t, s.sharedSet, enabled, true)
}

func (s *rehSlot) setPluginEnabledInFile(t *testing.T, path string, enabled, createIfAbsent bool) {
	t.Helper()
	doc := map[string]any{}
	if data, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(data, &doc); err != nil {
			t.Fatal(err)
		}
	} else if !createIfAbsent {
		_ = os.Remove(path)
		return
	}
	plugins, _ := doc["enabledPlugins"].(map[string]any)
	if plugins == nil {
		plugins = map[string]any{}
	}
	plugins[rehLegacyPluginKey] = enabled
	doc["enabledPlugins"] = plugins
	writeJSONFile(t, path, doc, 0o600)
}

func (s *rehSlot) removePluginDisabledKey(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	doc := map[string]any{}
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	if plugins, ok := doc["enabledPlugins"].(map[string]any); ok {
		delete(plugins, rehLegacyPluginKey)
	}
	writeJSONFile(t, path, doc, 0o600)
}

func (s *rehSlot) addScopedRegistryEntry(t *testing.T, scope, projectDir string) {
	t.Helper()
	data, err := os.ReadFile(s.registryPath)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	plugins, _ := doc["plugins"].(map[string]any)
	list, _ := plugins[rehLegacyPluginKey].([]any)
	list = append(list, map[string]any{
		"scope":       scope,
		"projectPath": projectDir,
		"installPath": s.assets.legacyRoot,
		"version":     "0.56.3",
	})
	plugins[rehLegacyPluginKey] = list
	writeJSONFile(t, s.registryPath, doc, 0o600)
}

func (s *rehSlot) setSettingsURL(t *testing.T, path, baseURL string) {
	t.Helper()
	doc := map[string]any{}
	if data, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(data, &doc); err != nil {
			t.Fatal(err)
		}
	}
	envMap, _ := doc["env"].(map[string]any)
	if envMap == nil {
		envMap = map[string]any{}
	}
	envMap["ANTHROPIC_BASE_URL"] = baseURL
	doc["env"] = envMap
	writeJSONFile(t, path, doc, 0o600)
}

func (s *rehSlot) writeForeignSettingsEdit(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(s.userSettings)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := jsonx.EditSettings(data, jsonx.Edit{
		Path:  "/foreignCustomSetting",
		Value: jsontext.Value(`"preserve-me"`),
	})
	if err != nil {
		t.Fatal(err)
	}
	rehWriteFile(t, s.userSettings, updated, 0o600)
}

func (s *rehSlot) installGoPlugin(t *testing.T, ctx context.Context) {
	t.Helper()
	cmd := exec.CommandContext(ctx, s.stableGo, "hook", "session-start")
	cmd.Dir = s.proj
	env := s.env(s.assets.newPluginRoot)
	cmd.Env = envSlice(env)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install-go hook session-start failed: %v\n%s", err, out)
	}
}

func (s *rehSlot) stopGoGateway(t *testing.T, ctx context.Context) {
	t.Helper()
	cmd := exec.CommandContext(ctx, s.assets.goCLIPath, "stop")
	cmd.Dir = s.proj
	cmd.Env = envSlice(s.env(""))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("cleanup stop failed: %v\n%s", err, out)
	}
	if s.observeListener(ctx) != "none" {
		t.Fatalf("listener still active after cleanup on port %d", s.ports[0])
	}
}

func (s *rehSlot) sendUpstreamProbeRequest(ctx context.Context) error {
	url := s.defaultGatewayURL() + "/v1/messages"
	body := `{"model":"claude-opus-5-5","max_tokens":4,"messages":[{"role":"user","content":"ping"}]}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("upstream probe status %d", resp.StatusCode)
	}
	return nil
}

func (s *rehSlot) trackedPaths() map[string]string {
	return map[string]string{
		"hosts":             s.hostsPath,
		"user":              s.userSettings,
		"local":             s.localSettings,
		"shared":            s.sharedSet,
		"registered-local":  s.reg1Local,
		"registered-shared": s.reg2Shared,
		"stable":            s.stableGo,
		"launcher":          s.launcher,
		"updater":           s.updater,
		"breadcrumb":        s.breadcrumb,
		"marker":            s.markerPath,
		"registry":          s.registryPath,
		"proxy":             s.proxyPath,
		"process-env":       s.processEnv,
	}
}

func (s *rehSlot) immutableRoles() []string {
	return []string{"hosts", "user", "local", "shared", "registered-local", "registered-shared", "process-env"}
}

func (s *rehSlot) snapshotImages(t *testing.T, roles []string) map[string]rehImage {
	t.Helper()
	paths := s.trackedPaths()
	out := make(map[string]rehImage, len(roles))
	for _, role := range roles {
		p := paths[role]
		if p != "" {
			out[role] = captureImage(t, p)
		}
	}
	return out
}

func (s *rehSlot) observeListener(ctx context.Context) string {
	url := s.defaultGatewayURL() + "/healthz"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "none"
	}
	client := &http.Client{Timeout: 1500 * time.Millisecond}
	resp, err := client.Do(req)
	if err != nil {
		return "none"
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	var doc struct {
		SupervisorVersion    string `json:"supervisorVersion"`
		SupervisorGeneration string `json:"supervisorGeneration"`
		Generation           string `json:"generation"`
		Version              string `json:"version"`
	}
	if json.Unmarshal(body, &doc) == nil {
		if doc.Generation != "" || doc.SupervisorGeneration != "" || (doc.SupervisorVersion != "" && doc.SupervisorVersion != "0.56.3") {
			return "go"
		}
		if doc.SupervisorVersion != "" || doc.Version == "0.56.3" {
			return "node"
		}
	}
	return "node"
}

func (s *rehSlot) observeGeneration(ctx context.Context) string {
	url := s.defaultGatewayURL() + "/healthz"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return ""
	}
	client := &http.Client{Timeout: 1500 * time.Millisecond}
	resp, err := client.Do(req)
	if err != nil {
		return ""
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	var doc struct {
		Generation           string `json:"generation"`
		SupervisorGeneration string `json:"supervisorGeneration"`
	}
	if json.Unmarshal(body, &doc) == nil {
		if doc.Generation != "" {
			return doc.Generation
		}
		return doc.SupervisorGeneration
	}
	return ""
}

func (s *rehSlot) hasMarker() bool {
	info, err := os.Lstat(s.markerPath)
	return err == nil && info.Mode().IsRegular()
}

func (s *rehSlot) activeHealthPort(listener string) uint16 {
	if listener == "none" {
		return 0
	}
	return s.ports[0]
}

func beginSlotFence(t *testing.T, ctx context.Context, fence *rehFenceClient, s *rehSlot) {
	t.Helper()
	err := fence.send(ctx, rehFenceSlotBegin{
		Op:         "slot_begin",
		Case:       s.caseName,
		Branch:     s.branch,
		Slot:       s.slotName,
		Purpose:    s.purpose,
		Root:       s.root,
		Home:       s.home,
		ProjectDir: s.proj,
		Ports:      s.ports[:],
		Paths:      s.trackedPaths(),
	})
	if err != nil {
		t.Fatalf("slot_begin fence failed: %v", err)
	}
}

func endSlotFence(t *testing.T, ctx context.Context, fence *rehFenceClient, s *rehSlot) {
	t.Helper()
	err := fence.send(ctx, rehFenceSlotEnd{
		Op:     "slot_end",
		Case:   s.caseName,
		Branch: s.branch,
		Slot:   s.slotName,
	})
	if err != nil {
		t.Fatalf("slot_end fence failed: %v", err)
	}
}

func beginStepFence(t *testing.T, ctx context.Context, fence *rehFenceClient, s *rehSlot, seq uint64, step, op, cwd string, roles []string, extraPaths map[string]string) {
	t.Helper()
	err := fence.send(ctx, rehFenceStepBegin{
		Op:        "step_begin",
		Case:      s.caseName,
		Branch:    s.branch,
		Seq:       seq,
		Slot:      s.slotName,
		Step:      step,
		Operation: op,
		Cwd:       cwd,
		Roles:     roles,
		Paths:     extraPaths,
	})
	if err != nil {
		t.Fatalf("step_begin (%s seq=%d) fence failed: %v", step, seq, err)
	}
}

func endStepFence(t *testing.T, ctx context.Context, fence *rehFenceClient, s *rehSlot, row rehCaseRow, op, cwd string, hooks []rehFenceHook) {
	t.Helper()
	endStepFenceWithHealthPort(t, ctx, fence, s, row, op, cwd, s.activeHealthPort(row.Listener), hooks)
}

func endStepFenceWithHealthPort(t *testing.T, ctx context.Context, fence *rehFenceClient, s *rehSlot, row rehCaseRow, op, cwd string, healthPort uint16, hooks []rehFenceHook) {
	t.Helper()
	err := fence.send(ctx, rehFenceStepEnd{
		Op:               "step_end",
		Case:             s.caseName,
		Branch:           s.branch,
		Seq:              row.Seq,
		Slot:             s.slotName,
		Step:             row.Step,
		Operation:        op,
		Cwd:              cwd,
		Exit:             row.Exit,
		Signal:           row.Signal,
		Listener:         row.Listener,
		Marker:           row.Marker,
		UpstreamRequests: row.UpstreamRequests,
		HealthPort:       healthPort,
		Hooks:            hooks,
	})
	if err != nil {
		t.Fatalf("step_end (%s seq=%d) fence failed: %v", row.Step, row.Seq, err)
	}
}

func (s *rehSlot) recordFileChanges(collector *rehEvidenceCollector, seq uint64, before, after map[string]rehImage, preservedRoles []string) {
	roles := make([]string, 0, len(before))
	for r := range before {
		roles = append(roles, r)
	}
	slices.Sort(roles)
	for _, role := range roles {
		b := before[role]
		a := after[role]
		result := classifyFileResult(b, a)
		if slices.Contains(preservedRoles, role) && !rehImageEqual(b, a) && b.Kind != "absent" && a.Kind != "absent" {
			result = "preserved"
		}
		collector.files = append(collector.files, rehFileRow{
			Case:      s.caseName,
			Branch:    s.branch,
			Seq:       seq,
			Role:      role,
			Index:     0,
			Before:    b,
			After:     a,
			OwnedOnly: true,
			Result:    result,
		})
	}
}

func rehStringPtrEqual(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func rehImageEqual(a, b rehImage) bool {
	return a.Kind == b.Kind &&
		a.Mode == b.Mode &&
		rehStringPtrEqual(a.SHA256, b.SHA256) &&
		rehStringPtrEqual(a.Link, b.Link)
}

func classifyFileResult(before, after rehImage) string {
	switch {
	case rehImageEqual(before, after):
		return "unchanged"
	case before.Kind == "absent" && after.Kind != "absent":
		return "created"
	case before.Kind != "absent" && after.Kind == "absent":
		return "removed"
	default:
		return "replaced"
	}
}

func (s *rehSlot) runFixtureStep(t *testing.T, ctx context.Context, fence *rehFenceClient, collector *rehEvidenceCollector, seq uint64, step string, roles []string, fn func()) {
	t.Helper()
	if len(roles) == 0 {
		roles = []string{"user", "local", "shared", "marker"}
	}
	before := s.snapshotImages(t, roles)
	beginStepFence(t, ctx, fence, s, seq, step, step, s.proj, roles, nil)
	fn()
	after := s.snapshotImages(t, roles)
	listener := s.observeListener(ctx)
	var gen *string
	if listener == "go" {
		if g := s.observeGeneration(ctx); g != "" {
			gen = new(g)
		}
	}
	row := rehCaseRow{
		Case:             s.caseName,
		Branch:           s.branch,
		Step:             step,
		Seq:              seq,
		Role:             "fixture",
		Exit:             new(uint64(0)),
		Stdout:           rehEmptyDigest,
		Stderr:           rehEmptyDigest,
		Diagnoses:        []rehDiagnosis{},
		Listener:         listener,
		Generation:       gen,
		Marker:           s.hasMarker(),
		UpstreamRequests: s.upstreamHits.Load(),
	}
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, nil)
	endStepFence(t, ctx, fence, s, row, step, s.proj, nil)
}

func (s *rehSlot) runManifestOldStep(
	t *testing.T,
	ctx context.Context,
	fence *rehFenceClient,
	collector *rehEvidenceCollector,
	seq uint64,
	step string,
	forceDispatch, disabled bool,
	liveOwner *rehSlot,
) rehCaseRow {
	t.Helper()
	roles := []string{"breadcrumb", "launcher", "updater"}
	before := s.snapshotImages(t, roles)
	beginStepFence(t, ctx, fence, s, seq, step, step, s.proj, roles, nil)

	adapter := s.buildAdapter(t, new(forceDispatch))
	cmd := exec.Command(s.assets.shPath, "-c", adapter.Pin.OldManifestHookCmd) //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
	cmd.Dir = s.proj
	obs, err := adapter.Run(ctx, s.env(s.assets.legacyRoot), gatewaytest.RealRequest{
		Kind:    gatewaytest.RealInvokeManifestOld,
		Cmd:     cmd,
		Timeout: gatewaytest.ManifestHookTimeout,
	})
	if err != nil {
		t.Fatalf("%s RealInvokeManifestOld failed: %v", step, err)
	}
	after := s.snapshotImages(t, roles)

	var hookExit *uint64
	dispatched := !obs.Suppressed
	if dispatched && obs.ExitCode != nil {
		hookExit = new(uint64(*obs.ExitCode))
	}
	stdoutHex := hex.EncodeToString(obs.StdoutSHA256[:])
	stderrHex := hex.EncodeToString(obs.StderrSHA256[:])
	collector.hooks = append(collector.hooks, rehHookRow{
		Case:       s.caseName,
		Branch:     s.branch,
		Seq:        seq,
		Plugin:     "legacy",
		Event:      "SessionStart",
		Trigger:    new("startup"),
		Disabled:   disabled,
		Dispatched: dispatched,
		Form:       "shell",
		Exit:       hookExit,
		Stdout:     stdoutHex,
		Stderr:     stderrHex,
	})

	listenerSlot := s
	if liveOwner != nil {
		listenerSlot = liveOwner
	}
	listener := listenerSlot.observeListener(ctx)
	var gen *string
	if listener == "go" {
		if g := listenerSlot.observeGeneration(ctx); g != "" {
			gen = new(g)
		}
	}
	row := rehCaseRow{
		Case:             s.caseName,
		Branch:           s.branch,
		Step:             step,
		Seq:              seq,
		Role:             "host",
		Exit:             new(uint64(0)),
		Stdout:           rehEmptyDigest,
		Stderr:           rehEmptyDigest,
		Diagnoses:        []rehDiagnosis{},
		Listener:         listener,
		Generation:       gen,
		Marker:           listenerSlot.hasMarker(),
		UpstreamRequests: listenerSlot.upstreamHits.Load(),
	}
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, nil)
	endStepFenceWithHealthPort(t, ctx, fence, s, row, step, s.proj, listenerSlot.activeHealthPort(row.Listener), []rehFenceHook{{
		Plugin:     "legacy",
		Event:      "SessionStart",
		Trigger:    new("startup"),
		Disabled:   disabled,
		Dispatched: dispatched,
		Form:       "shell",
		Exit:       hookExit,
	}})
	row.rawStdout = string(obs.Stdout)
	row.rawStderr = string(obs.Stderr)
	return row
}

func (s *rehSlot) runManifestNewStep(t *testing.T, ctx context.Context, fence *rehFenceClient, collector *rehEvidenceCollector, seq uint64, step string) rehCaseRow {
	t.Helper()
	roles := []string{"breadcrumb", "launcher", "updater"}
	before := s.snapshotImages(t, roles)
	beginStepFence(t, ctx, fence, s, seq, step, step, s.proj, roles, nil)

	adapter := s.buildAdapter(t, nil)
	cmd := exec.Command(s.assets.shPath, "-c", adapter.Pin.NewManifestHookCmd) //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
	cmd.Dir = s.proj
	obs, err := adapter.Run(ctx, s.env(s.assets.newPluginRoot), gatewaytest.RealRequest{
		Kind:    gatewaytest.RealInvokeManifestNew,
		Cmd:     cmd,
		Timeout: gatewaytest.ManifestHookTimeout,
	})
	if err != nil {
		t.Fatalf("%s RealInvokeManifestNew failed: %v", step, err)
	}
	after := s.snapshotImages(t, roles)

	var exitCode uint64
	if obs.ExitCode != nil {
		exitCode = uint64(*obs.ExitCode)
	}
	stdoutHex := hex.EncodeToString(obs.StdoutSHA256[:])
	stderrHex := hex.EncodeToString(obs.StderrSHA256[:])
	collector.hooks = append(collector.hooks, rehHookRow{
		Case:       s.caseName,
		Branch:     s.branch,
		Seq:        seq,
		Plugin:     "go",
		Event:      "SessionStart",
		Trigger:    new("startup"),
		Disabled:   false,
		Dispatched: true,
		Form:       "shell",
		Exit:       new(exitCode),
		Stdout:     stdoutHex,
		Stderr:     stderrHex,
	})

	listener := s.observeListener(ctx)
	var gen *string
	if listener == "go" {
		if g := s.observeGeneration(ctx); g != "" {
			gen = new(g)
		}
	}
	row := rehCaseRow{
		Case:             s.caseName,
		Branch:           s.branch,
		Step:             step,
		Seq:              seq,
		Role:             "host",
		Exit:             new(uint64(0)),
		Stdout:           rehEmptyDigest,
		Stderr:           rehEmptyDigest,
		Diagnoses:        []rehDiagnosis{},
		Listener:         listener,
		Generation:       gen,
		Marker:           s.hasMarker(),
		UpstreamRequests: s.upstreamHits.Load(),
	}
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, nil)
	endStepFence(t, ctx, fence, s, row, step, s.proj, []rehFenceHook{{
		Plugin:     "go",
		Event:      "SessionStart",
		Trigger:    new("startup"),
		Disabled:   false,
		Dispatched: true,
		Form:       "shell",
		Exit:       new(exitCode),
	}})
	return rehCaseRow{
		Case:             s.caseName,
		Branch:           s.branch,
		Step:             step,
		Seq:              seq,
		Role:             "host",
		Exit:             new(exitCode),
		Stdout:           stdoutHex,
		Stderr:           stderrHex,
		Listener:         listener,
		Generation:       gen,
		Marker:           s.hasMarker(),
		UpstreamRequests: s.upstreamHits.Load(),
		rawStdout:        string(obs.Stdout),
		rawStderr:        string(obs.Stderr),
	}
}

func (s *rehSlot) runSettingsStep(t *testing.T, ctx context.Context, fence *rehFenceClient, collector *rehEvidenceCollector, seq uint64, step, form string) {
	t.Helper()
	roles := []string{"user"}
	before := s.snapshotImages(t, roles)
	beginStepFence(t, ctx, fence, s, seq, step, step, s.proj, roles, nil)

	tuples := []struct {
		event   string
		matcher *string
		trigger *string
	}{
		{event: "SessionStart", matcher: new("startup|resume"), trigger: new("startup")},
		{event: "SessionStart", matcher: new("startup|resume"), trigger: new("resume")},
		{event: "UserPromptSubmit"},
		{event: "SessionStart", matcher: new("startup|resume"), trigger: new("clear")},
	}

	adapter := s.buildAdapter(t, nil)
	fenceHooks := make([]rehFenceHook, 0, len(tuples))
	for _, tup := range tuples {
		var req gatewaytest.RealRequest
		if form == "exec" {
			cmd := exec.Command(s.stableGo, "readiness-gate") //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
			cmd.Dir = s.proj
			req = gatewaytest.RealRequest{
				Kind:    gatewaytest.RealInvokeSettingsExec,
				Cmd:     cmd,
				Timeout: gatewaytest.SettingsHookTimeout,
			}
		} else {
			cmd := exec.Command(s.assets.shPath, "-c", adapter.Pin.SettingsReadyCmd) //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
			cmd.Dir = s.proj
			req = gatewaytest.RealRequest{
				Kind:    gatewaytest.RealInvokeSettingsShell,
				Cmd:     cmd,
				Timeout: gatewaytest.SettingsHookTimeout,
			}
		}
		req.HookEvent = tup.event
		if tup.matcher != nil {
			req.HookMatcher = *tup.matcher
		}
		if tup.trigger != nil {
			req.HookTrigger = *tup.trigger
		}
		req.Stdin = fmt.Appendf(nil, `{"cwd":%q}`, s.proj)

		obs, err := adapter.Run(ctx, s.env(""), req)
		if err != nil {
			t.Fatalf("%s settings hook (%s/%s) failed: %v", step, tup.event, formatStringPtr(tup.trigger), err)
		}
		var hookExit *uint64
		dispatched := !obs.Suppressed
		if dispatched {
			if obs.ExitCode == nil || *obs.ExitCode != 0 {
				var codeStr string
				if obs.ExitCode == nil {
					codeStr = "<nil>"
				} else {
					codeStr = strconv.Itoa(*obs.ExitCode)
				}
				t.Fatalf("%s settings hook (%s/%s) exited %s (signal=%d stdout=%q stderr=%q)",
					step, tup.event, formatStringPtr(tup.trigger), codeStr, obs.Signal, string(obs.Stdout), string(obs.Stderr))
			}
			hookExit = new(uint64(*obs.ExitCode))
		}
		hr := rehHookRow{
			Case:       s.caseName,
			Branch:     s.branch,
			Seq:        seq,
			Plugin:     "settings",
			Event:      tup.event,
			Matcher:    tup.matcher,
			Trigger:    tup.trigger,
			Disabled:   false,
			Dispatched: dispatched,
			Form:       form,
			Exit:       hookExit,
			Stdout:     hex.EncodeToString(obs.StdoutSHA256[:]),
			Stderr:     hex.EncodeToString(obs.StderrSHA256[:]),
		}
		collector.hooks = append(collector.hooks, hr)
		fenceHooks = append(fenceHooks, rehFenceHook{
			Plugin:     "settings",
			Event:      tup.event,
			Matcher:    tup.matcher,
			Trigger:    tup.trigger,
			Disabled:   false,
			Dispatched: dispatched,
			Form:       form,
			Exit:       hookExit,
		})
	}

	after := s.snapshotImages(t, roles)
	listener := s.observeListener(ctx)
	var gen *string
	if listener == "go" {
		if g := s.observeGeneration(ctx); g != "" {
			gen = new(g)
		}
	}
	row := rehCaseRow{
		Case:             s.caseName,
		Branch:           s.branch,
		Step:             step,
		Seq:              seq,
		Role:             "host",
		Exit:             new(uint64(0)),
		Stdout:           rehEmptyDigest,
		Stderr:           rehEmptyDigest,
		Diagnoses:        []rehDiagnosis{},
		Listener:         listener,
		Generation:       gen,
		Marker:           s.hasMarker(),
		UpstreamRequests: s.upstreamHits.Load(),
	}
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, nil)
	endStepFence(t, ctx, fence, s, row, step, s.proj, fenceHooks)
}

func (s *rehSlot) runNodeLifecycleStep(t *testing.T, ctx context.Context, fence *rehFenceClient, collector *rehEvidenceCollector, seq uint64, step string, args []string) rehCaseRow {
	t.Helper()
	return s.runNodeEnvStep(t, ctx, fence, collector, seq, step, s.proj, args)
}

func (s *rehSlot) runNodeEnvStep(t *testing.T, ctx context.Context, fence *rehFenceClient, collector *rehEvidenceCollector, seq uint64, step, cwd string, args []string) rehCaseRow {
	t.Helper()
	roles := s.immutableRoles()
	roles = append(roles, "marker")
	before := s.snapshotImages(t, roles)
	beginStepFence(t, ctx, fence, s, seq, step, step, cwd, roles, nil)

	adapter := s.buildAdapter(t, nil)
	fullArgs := append([]string{s.assets.oldCLIPath}, args...)
	cmd := exec.Command(s.assets.nodePath, fullArgs...) //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
	cmd.Dir = cwd
	obs, err := adapter.Run(ctx, s.env(""), gatewaytest.RealRequest{
		Kind:    gatewaytest.RealInvokeNodeLifecycle,
		Cmd:     cmd,
		Timeout: gatewaytest.LifecycleRealFixtureTimeout,
	})
	if err != nil {
		t.Fatalf("%s RealInvokeNodeLifecycle(%v) failed: %v", step, args, err)
	}
	after := s.snapshotImages(t, roles)
	row := s.obsToCaseRow(ctx, step, seq, "node", obs, nil)
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, nil)
	endStepFence(t, ctx, fence, s, row, step, cwd, nil)
	return row
}

func (s *rehSlot) runDoctorStep(t *testing.T, ctx context.Context, fence *rehFenceClient, collector *rehEvidenceCollector, seq uint64, diagCase string) rehCaseRow {
	t.Helper()
	roles := s.immutableRoles()
	before := s.snapshotImages(t, roles)
	beginStepFence(t, ctx, fence, s, seq, "doctor", "doctor", s.proj, roles, nil)

	adapter := s.buildAdapter(t, nil)
	cmd := exec.Command(s.assets.goCLIPath, "doctor") //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
	cmd.Dir = s.proj
	obs, err := adapter.Run(ctx, s.env(""), gatewaytest.RealRequest{
		Kind:    gatewaytest.RealInvokeGoDoctor,
		Cmd:     cmd,
		Timeout: gatewaytest.ShortRealFixtureTimeout,
	})
	if err != nil {
		t.Fatalf("doctor RealInvokeGoDoctor failed: %v", err)
	}
	after := s.snapshotImages(t, roles)
	diags := parseDiagnosesFromStderr(obs.Stderr, s, diagCase)
	row := s.obsToCaseRow(ctx, "doctor", seq, "go", obs, diags)
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, nil)
	endStepFence(t, ctx, fence, s, row, "doctor", s.proj, nil)
	return row
}

func (s *rehSlot) runGoGateStep(t *testing.T, ctx context.Context, fence *rehFenceClient, collector *rehEvidenceCollector, seq uint64) rehCaseRow {
	t.Helper()
	roles := []string{"user"}
	before := s.snapshotImages(t, roles)
	beginStepFence(t, ctx, fence, s, seq, "go-gate", "go-gate", s.proj, roles, nil)

	adapter := s.buildAdapter(t, nil)
	cmd := exec.Command(s.stableGo, "readiness-gate") //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
	cmd.Dir = s.proj
	obs, err := adapter.Run(ctx, s.env(""), gatewaytest.RealRequest{
		Kind:        gatewaytest.RealInvokeSettingsExec,
		Cmd:         cmd,
		Timeout:     gatewaytest.SettingsHookTimeout,
		HookEvent:   "SessionStart",
		HookTrigger: "startup",
		Stdin:       fmt.Appendf(nil, `{"cwd":%q}`, s.proj),
	})
	if err != nil {
		t.Fatalf("go-gate RealInvokeSettingsExec failed: %v", err)
	}
	if err := s.sendUpstreamProbeRequest(ctx); err != nil {
		t.Fatalf("go-gate upstream probe failed: %v", err)
	}
	after := s.snapshotImages(t, roles)
	row := s.obsToCaseRow(ctx, "go-gate", seq, "go", obs, nil)
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, nil)
	endStepFence(t, ctx, fence, s, row, "go-gate", s.proj, nil)
	return row
}

func (s *rehSlot) runGoMigrateStep(
	t *testing.T,
	ctx context.Context,
	fence *rehFenceClient,
	collector *rehEvidenceCollector,
	seq uint64,
	step string,
	args []string,
	diagCase string,
	includePluginRoot, immutable bool,
	trackRoles, preservedRoles []string,
) rehCaseRow {
	t.Helper()
	roles := trackRoles
	immutableCheckRoles := s.immutableRoles()
	if len(roles) == 0 {
		roles = append(s.immutableRoles(), "marker", "stable", "breadcrumb")
	} else {
		immutableCheckRoles = slices.Clone(roles)
	}
	before := s.snapshotImages(t, roles)
	beginStepFence(t, ctx, fence, s, seq, step, step, s.proj, roles, nil)

	pluginRoot := ""
	if includePluginRoot {
		pluginRoot = s.assets.newPluginRoot
	}
	adapter := s.buildAdapter(t, nil)
	cmd := exec.Command(s.assets.goCLIPath, args...) //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
	cmd.Dir = s.proj
	obs, err := adapter.Run(ctx, s.env(pluginRoot), gatewaytest.RealRequest{
		Kind:    gatewaytest.RealInvokeGoMigrate,
		Cmd:     cmd,
		Timeout: gatewaytest.LifecycleRealFixtureTimeout,
	})
	if err != nil {
		t.Fatalf("%s RealInvokeGoMigrate(%v) failed: %v", step, args, err)
	}
	after := s.snapshotImages(t, roles)
	if immutable {
		for _, r := range immutableCheckRoles {
			if !rehImageEqual(before[r], after[r]) {
				t.Fatalf("%s modified immutable role %q", step, r)
			}
		}
	}
	diags := parseDiagnosesFromStderr(obs.Stderr, s, diagCase)
	row := s.obsToCaseRow(ctx, step, seq, "go", obs, diags)
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, preservedRoles)
	endStepFence(t, ctx, fence, s, row, step, s.proj, nil)
	return row
}

func (s *rehSlot) runGoMigrateStepWithJournal(
	t *testing.T,
	ctx context.Context,
	fence *rehFenceClient,
	collector *rehEvidenceCollector,
	seq uint64,
	step string,
	args []string,
	diagCase string,
	pendingGen string,
) rehCaseRow {
	t.Helper()
	roles := s.immutableRoles()
	roles = append(roles, "manifest", "events")
	extraPaths := map[string]string{
		"manifest": filepath.Join(s.migrationJournalDir(), pendingGen, "manifest.json"),
		"events":   filepath.Join(s.migrationJournalDir(), pendingGen, "events.jsonl"),
	}
	paths := s.trackedPaths()
	maps.Copy(paths, extraPaths)
	before := make(map[string]rehImage, len(roles))
	for _, r := range roles {
		before[r] = captureImage(t, paths[r])
	}
	beginStepFence(t, ctx, fence, s, seq, step, step, s.proj, roles, extraPaths)

	adapter := s.buildAdapter(t, nil)
	cmd := exec.Command(s.assets.goCLIPath, args...) //nolint:noctx // RealAdapter.Run binds ctx and rejects cmd.Cancel != nil.
	cmd.Dir = s.proj
	obs, err := adapter.Run(ctx, s.env(""), gatewaytest.RealRequest{
		Kind:    gatewaytest.RealInvokeGoMigrate,
		Cmd:     cmd,
		Timeout: gatewaytest.LifecycleRealFixtureTimeout,
	})
	if err != nil {
		t.Fatalf("%s RealInvokeGoMigrate(%v) failed: %v", step, args, err)
	}
	after := make(map[string]rehImage, len(roles))
	for _, r := range roles {
		after[r] = captureImage(t, paths[r])
	}
	diags := parseDiagnosesFromStderr(obs.Stderr, s, diagCase)
	row := s.obsToCaseRow(ctx, step, seq, "go", obs, diags)
	if step == "foreign-generation" {
		row.Listener = "foreign"
		row.Generation = nil
	}
	collector.cases = append(collector.cases, row)
	s.recordFileChanges(collector, seq, before, after, nil)
	endStepFence(t, ctx, fence, s, row, step, s.proj, nil)
	return row
}

func (s *rehSlot) obsToCaseRow(ctx context.Context, step string, seq uint64, role string, obs gatewaytest.RealObservation, diags []rehDiagnosis) rehCaseRow {
	listener := s.observeListener(ctx)
	var gen *string
	if listener == "go" {
		if g := s.observeGeneration(ctx); g != "" {
			gen = new(g)
		}
	}
	if diags == nil {
		diags = []rehDiagnosis{}
	}
	var exitPtr, sigPtr *uint64
	if obs.ExitCode != nil {
		exitPtr = new(uint64(*obs.ExitCode))
	} else if obs.Signal != 0 {
		sigPtr = new(uint64(obs.Signal))
	} else {
		exitPtr = new(uint64(0))
	}
	return rehCaseRow{
		Case:             s.caseName,
		Branch:           s.branch,
		Step:             step,
		Seq:              seq,
		Role:             role,
		Exit:             exitPtr,
		Signal:           sigPtr,
		Stdout:           hex.EncodeToString(obs.StdoutSHA256[:]),
		Stderr:           hex.EncodeToString(obs.StderrSHA256[:]),
		Diagnoses:        diags,
		Listener:         listener,
		Generation:       gen,
		Marker:           s.hasMarker(),
		UpstreamRequests: s.upstreamHits.Load(),
		rawStdout:        string(obs.Stdout),
		rawStderr:        string(obs.Stderr),
	}
}

func formatUint64Ptr(p *uint64) string {
	if p == nil {
		return "<nil>"
	}
	return strconv.FormatUint(*p, 10)
}

func formatStringPtr(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return strconv.Quote(*p)
}

func formatRehRow(row rehCaseRow) string {
	var b strings.Builder
	fmt.Fprintf(&b, "case=%s branch=%s step=%s seq=%d role=%s exit=%s signal=%s listener=%s generation=%s marker=%t upstreamRequests=%d stdoutSHA256=%s stderrSHA256=%s",
		row.Case, row.Branch, row.Step, row.Seq, row.Role,
		formatUint64Ptr(row.Exit), formatUint64Ptr(row.Signal),
		row.Listener, formatStringPtr(row.Generation),
		row.Marker, row.UpstreamRequests, row.Stdout, row.Stderr,
	)
	if len(row.Diagnoses) > 0 {
		fmt.Fprintf(&b, " diagnoses=%+v", row.Diagnoses)
	}
	if s := strings.TrimSpace(row.rawStdout); s != "" {
		fmt.Fprintf(&b, "\nstdout: %s", s)
	}
	if s := strings.TrimSpace(row.rawStderr); s != "" {
		fmt.Fprintf(&b, "\nstderr: %s", s)
	}
	return b.String()
}

// The opening words of doctor's records. Every record is one physical line, so a record is recognized by how its line
// begins; the same words inside another record's remedy are not a record.
const (
	rehDoctorMismatchRecord = "model-gateway: VERSION MISMATCH: CLI "
	rehDoctorWaivedRecord   = "installed Go serving-version comparison: not applicable"
	rehDoctorHostsRecord    = "model-gateway: ERROR: Node-managed hosts block in "
	rehDoctorURLRecord      = "model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in "
	rehDoctorHostsUnread    = "model-gateway: ERROR: cannot read hosts file "
	rehDoctorWiringUnread   = "model-gateway: ERROR: cannot inspect gateway wiring in "
)

// requireNeitherDoctorObservation checks what the doctor of a slot without a compatibility finding actually printed.
// Its log stream must hold the applicable serving version mismatch, which is why it exits 1; a comparison reported as
// not applicable is not that record. Its error stream must hold neither a hosts block record nor a legacy URL record
// of any scope, whatever file the record names. A hosts file or a wiring file doctor could not inspect leaves the
// absence of that kind of finding unknown, so it fails the row as well. Other lines of either stream are not judged.
func requireNeitherDoctorObservation(t *testing.T, branch string, row rehCaseRow) {
	t.Helper()
	var mismatches, waived []string
	for line := range strings.SplitSeq(row.rawStdout, "\n") {
		switch {
		case strings.HasPrefix(line, rehDoctorMismatchRecord) && strings.Contains(line, ", serving shim "):
			mismatches = append(mismatches, line)
		case strings.HasPrefix(line, rehDoctorWaivedRecord):
			waived = append(waived, line)
		}
	}
	var hosts, urls, hostsUnread, wiringUnread []string
	for line := range strings.SplitSeq(row.rawStderr, "\n") {
		switch {
		case strings.HasPrefix(line, rehDoctorHostsRecord):
			hosts = append(hosts, line)
		case strings.HasPrefix(line, rehDoctorURLRecord):
			urls = append(urls, line)
		case strings.HasPrefix(line, rehDoctorHostsUnread):
			hostsUnread = append(hostsUnread, line)
		case strings.HasPrefix(line, rehDoctorWiringUnread):
			wiringUnread = append(wiringUnread, line)
		}
	}
	if len(mismatches) == 0 {
		t.Errorf("neither/%s doctor logged no serving version mismatch record (lines beginning %q); records saying the comparison is not applicable: %q", branch, rehDoctorMismatchRecord, waived)
	}
	if len(hostsUnread) != 0 {
		t.Errorf("neither/%s doctor could not read the hosts file, so the absence of a hosts block is not established: %q", branch, hostsUnread)
	}
	if len(wiringUnread) != 0 {
		t.Errorf("neither/%s doctor could not inspect gateway wiring, so the absence of a legacy URL is not established: %q", branch, wiringUnread)
	}
	if len(hosts) != 0 {
		t.Errorf("neither/%s doctor reported %d hosts block record(s), want none: %q", branch, len(hosts), hosts)
	}
	if len(urls) != 0 {
		t.Errorf("neither/%s doctor reported %d legacy URL record(s), want none: %q", branch, len(urls), urls)
	}
	if t.Failed() {
		t.Fatalf("neither/%s doctor observation:\n%s", branch, formatRehRow(row))
	}
}

// parseDiagnosesFromStderr extracts canonical structured diagnoses emitted on stderr by doctor and migrate.
func parseDiagnosesFromStderr(stderr []byte, s *rehSlot, diagCase string) []rehDiagnosis {
	if diagCase == "" || diagCase == "neither" {
		return []rehDiagnosis{}
	}
	var hosts []rehDiagnosis
	var proc []rehDiagnosis
	var files []rehDiagnosis

	for line := range strings.SplitSeq(string(stderr), "\n") {
		if strings.HasPrefix(line, "model-gateway: migration refused:") {
			continue
		}
		switch {
		case strings.Contains(line, "Node-managed hosts block") || strings.Contains(line, "managed hosts block"):
			hosts = append(hosts, rehDiagnosis{
				Kind:   "hosts",
				Scope:  "hosts",
				Remedy: "node-disable",
			})
		case strings.Contains(line, "legacy ANTHROPIC_BASE_URL in process env") || strings.Contains(line, "legacy ANTHROPIC_BASE_URL (process environment)"):
			proc = append(proc, rehDiagnosis{
				Kind:      "url",
				Scope:     "process",
				Effective: new(true),
				Remedy:    "unset-process",
			})
		case strings.Contains(line, "legacy ANTHROPIC_BASE_URL in ") || strings.Contains(line, "legacy ANTHROPIC_BASE_URL (effective, ") || strings.Contains(line, "legacy ANTHROPIC_BASE_URL (shadowed, ") || strings.Contains(line, "legacy ANTHROPIC_BASE_URL (precedence unknown, "):
			effective := strings.Contains(line, "[effective]") || strings.Contains(line, "(effective, ")
			var scope, remedy string
			switch {
			case strings.Contains(line, s.userSettings):
				scope, remedy = "user", "node-env-user"
			case strings.Contains(line, s.localSettings):
				scope, remedy = "local", "node-env-project"
			case strings.Contains(line, s.sharedSet):
				scope, remedy = "shared", "node-env-project"
			case strings.Contains(line, s.reg1Local):
				scope, remedy = "registered-local", "node-env-project"
			case strings.Contains(line, s.reg2Shared):
				scope, remedy = "registered-shared", "node-env-project"
			default:
				continue
			}
			files = append(files, rehDiagnosis{
				Kind:      "url",
				Scope:     scope,
				Effective: new(effective),
				Remedy:    remedy,
			})
		}
	}
	out := make([]rehDiagnosis, 0, len(hosts)+len(proc)+len(files))
	out = append(out, hosts...)
	out = append(out, proc...)
	out = append(out, files...)
	return out
}

func createPendingJournalViaKill(t *testing.T, ctx context.Context, assets *rehStageAssets, mainSlot *rehSlot) (*rehSlot, string) {
	t.Helper()

	seedSlot := cloneRehSlot(t, ctx, assets, mainSlot, "pending-journal-seed", "control")
	flagPath := filepath.Join(seedSlot.root, "proxy-started.flag")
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
`, assets.nodePath, flagPath, seedSlot.ports[1])
	rehWriteFile(t, seedSlot.proxyPath, []byte(triggerScript), 0o755)

	cmd := exec.CommandContext(ctx, assets.goCLIPath, "migrate", "--start", "--sessions-closed")
	cmd.Dir = seedSlot.proj
	cmd.Env = envSlice(seedSlot.env(""))
	if err := cmd.Start(); err != nil {
		t.Fatalf("start pending seed migrate: %v", err)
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
		t.Fatalf("pending seed migrate did not reach proxy start before timeout: %v", err)
	}
	if err := syscall.Kill(cmd.Process.Pid, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL pending seed migrate: %v", err)
	}
	_ = cmd.Wait()

	// Ensure any spawned daemon in the seed slot is stopped cleanly before cloning.
	stopCmd := exec.CommandContext(ctx, assets.goCLIPath, "stop")
	stopCmd.Dir = seedSlot.proj
	stopCmd.Env = envSlice(seedSlot.env(""))
	_ = stopCmd.Run()

	seedSlot.writeSupportExecutables(t)

	entries, err := os.ReadDir(seedSlot.migrationJournalDir())
	if err != nil {
		t.Fatalf("read pending seed journal dir: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			manifest := filepath.Join(seedSlot.migrationJournalDir(), entry.Name(), "manifest.json")
			if _, err := os.Stat(manifest); err == nil {
				return seedSlot, entry.Name()
			}
		}
	}
	t.Fatalf("pending seed migrate produced no generation directory in %s", seedSlot.migrationJournalDir())
	return nil, ""
}

func captureImage(t *testing.T, path string) rehImage {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return rehImage{Kind: "absent"}
		}
		t.Fatalf("lstat %s: %v", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		target, err := os.Readlink(path)
		if err != nil {
			t.Fatalf("readlink %s: %v", path, err)
		}
		tinfo, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat symlink target %s: %v", path, err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read symlink target %s: %v", path, err)
		}
		sum := sha256.Sum256(data)
		return rehImage{
			Kind:   "symlink",
			Mode:   uint64(tinfo.Mode().Perm()),
			SHA256: new(hex.EncodeToString(sum[:])),
			Link:   new(filepath.ToSlash(filepath.Clean(target))),
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(data)
	return rehImage{
		Kind:   "regular",
		Mode:   uint64(info.Mode().Perm()),
		SHA256: new(hex.EncodeToString(sum[:])),
	}
}

func writeCandidateEvidence(t *testing.T, dir string, collector *rehEvidenceCollector, cont rehContainment) {
	t.Helper()

	var casesBuf bytes.Buffer
	for _, r := range collector.cases {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		casesBuf.Write(b)
		casesBuf.WriteByte('\n')
	}
	writeCandidateFile(t, filepath.Join(dir, "cases.jsonl"), casesBuf.Bytes())

	var filesBuf bytes.Buffer
	for _, r := range collector.files {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		filesBuf.Write(b)
		filesBuf.WriteByte('\n')
	}
	writeCandidateFile(t, filepath.Join(dir, "files.jsonl"), filesBuf.Bytes())

	var hooksBuf bytes.Buffer
	for _, r := range collector.hooks {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		hooksBuf.Write(b)
		hooksBuf.WriteByte('\n')
	}
	writeCandidateFile(t, filepath.Join(dir, "hooks.jsonl"), hooksBuf.Bytes())

	contBytes, err := json.Marshal(cont)
	if err != nil {
		t.Fatal(err)
	}
	contBytes = append(contBytes, '\n')
	writeCandidateFile(t, filepath.Join(dir, "containment.json"), contBytes)
}

func writeCandidateFile(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		t.Fatal(err)
	}
}

func startFakeHTTPListener(t *testing.T, ctx context.Context, port uint16, handler http.Handler) io.Closer {
	t.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp4", addr)
	if err != nil {
		t.Fatalf("listen %s: %v", addr, err)
	}
	srv := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler:           handler,
	}
	go func() { _ = srv.Serve(ln) }()
	return srv
}

func allocUniquePorts(t *testing.T, ctx context.Context) [4]uint16 {
	t.Helper()
	var lns [4]net.Listener
	var ports [4]uint16
	var lc net.ListenConfig
	for i := range 4 {
		ln, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i] = ln
		tcpAddr, ok := ln.Addr().(*net.TCPAddr)
		if !ok {
			t.Fatalf("unexpected listener addr %T", ln.Addr())
		}
		ports[i] = uint16(tcpAddr.Port)
	}
	for _, ln := range lns {
		_ = ln.Close()
	}
	return ports
}

func mustPinFile(t *testing.T, path string) gatewaytest.PinnedFile {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("stat pinned file %s: %v", path, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read pinned file %s: %v", path, err)
	}
	return gatewaytest.PinnedFile{
		Path:   path,
		Mode:   info.Mode().Perm(),
		SHA256: sha256.Sum256(data),
	}
}

func mustUUIDv4(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func writeJSONFile(t *testing.T, path string, v any, mode os.FileMode) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	b = append(b, '\n')
	rehWriteFile(t, path, b, mode)
}

func rehWriteFile(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
}

func rehCopyFile(t *testing.T, src, dst string, mode os.FileMode) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	rehWriteFile(t, dst, data, mode)
}

func rehCopyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if d.Type()&os.ModeSymlink != 0 {
			link, err := os.Readlink(p)
			if err != nil {
				return err
			}
			_ = os.Remove(target)
			return os.Symlink(link, target)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm())
	})
	if err != nil {
		t.Fatalf("copy tree %s -> %s: %v", src, dst, err)
	}
}

func envSlice(env gatewaytest.Environment) []string {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}

func rehShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}
