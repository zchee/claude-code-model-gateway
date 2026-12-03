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

//go:build linux && !android

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

func TestParseObserveConfig(t *testing.T) {
	root := rehEvTRoot(t)
	validArgs := []string{
		"--obs", filepath.Join(root, "obs"),
		"--evidence", filepath.Join(root, "ev"),
		"--revision", rehEvTRevision,
		"--stage", filepath.Join(root, "stage"),
		"--upload", filepath.Join(root, "upload"),
		"--unit", "mg-rehearsal-1-1.service",
		"--service-uid", "1001",
		"--service-gid", "1001",
		"--service-user", "runner",
		"--go-bin", "/usr/bin/go",
		"--node-bin", "/usr/bin/node",
	}
	cfg, err := parseObserveConfig(validArgs)
	if err != nil {
		t.Fatalf("parseObserveConfig valid failed: %v", err)
	}
	if cfg.unit != "mg-rehearsal-1-1" {
		t.Fatalf("unit = %q, want mg-rehearsal-1-1", cfg.unit)
	}

	bad := append([]string(nil), validArgs...)
	bad[1] = "relative/obs"
	if _, err := parseObserveConfig(bad); err == nil {
		t.Fatal("expected error for relative obs path")
	}

	badRev := append([]string(nil), validArgs...)
	badRev[5] = "deadbeef"
	if _, err := parseObserveConfig(badRev); err == nil {
		t.Fatal("expected error for short revision")
	}

	badUID := append([]string(nil), validArgs...)
	badUID[13] = "0"
	if _, err := parseObserveConfig(badUID); err == nil {
		t.Fatal("expected error for uid 0")
	}
}

func TestProcessTest2JSONLine(t *testing.T) {
	lines := []string{
		`{"Action":"run","Package":"example/pkg","Test":"TestMigrationRehearsal"}` + "\n",
		`{"Action":"output","Package":"example/pkg","Test":"TestMigrationRehearsal","Output":"=== RUN   TestMigrationRehearsal\n"}` + "\n",
		`{"Action":"pass","Package":"example/pkg","Test":"TestMigrationRehearsal"}` + "\n",
		`{"Action":"pass","Package":"example/pkg"}` + "\n",
	}
	var out bytes.Buffer
	h := sha256.New()
	var rows uint64
	for _, line := range lines {
		if err := processTest2JSONLine([]byte(line), &out, h, &rows); err != nil {
			t.Fatalf("processTest2JSONLine(%q): %v", line, err)
		}
	}
	if rows != 3 {
		t.Fatalf("rows = %d, want 3", rows)
	}
	gotLines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(gotLines) != 3 {
		t.Fatalf("got %d lines, want 3: %q", len(gotLines), out.String())
	}
	if !strings.Contains(gotLines[2], `"test":null`) {
		t.Fatalf("package pass row missing null test: %q", gotLines[2])
	}
}

func TestObserverStepFenceAndPeerCredCustody(t *testing.T) {
	root := rehEvTRoot(t)
	obsDir := filepath.Join(root, "obs")
	objDir := filepath.Join(obsDir, "objects")
	stageDir := filepath.Join(root, "stage")
	evidenceDir := filepath.Join(root, "evidence")
	slotRoot := filepath.Join(stageDir, "slots", "hosts-start", "main")
	slotHome := filepath.Join(slotRoot, "home")
	projDir := filepath.Join(slotRoot, "proj")
	jDir := filepath.Join(slotHome, ".claude", "model-gateway", "migration", "20261202T120000.000000000Z")
	for _, d := range []string{
		obsDir,
		objDir,
		stageDir,
		evidenceDir,
		filepath.Join(stageDir, "slots"),
		filepath.Join(stageDir, "slots", "hosts-start"),
		slotRoot,
		slotHome,
		projDir,
		filepath.Join(slotHome, ".claude"),
		filepath.Join(slotHome, ".claude", "model-gateway"),
		filepath.Join(slotHome, ".claude", "model-gateway", "migration"),
		jDir,
	} {
		rehEvTMkdir(t, d, 0o700)
	}

	hostsPath := filepath.Join(slotRoot, "hosts")
	rehEvTCreate(t, slotRoot, "hosts", []byte("127.0.0.1 localhost\n"), 0o600)
	manifestBytes := []byte(`{"schema":1,"endState":"keep-stopped","oldCLI":"/old","projectDir":"/proj","items":[]}` + "\n")
	eventsBytes := []byte(`{"seq":1,"action":"done","op":"commit","item":0,"pre":null,"post":null,"generation":null}` + "\n")
	rehEvTCreate(t, jDir, "manifest.json", manifestBytes, 0o600)
	rehEvTCreate(t, jDir, "events.jsonl", eventsBytes, 0o600)

	selfExe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	selfBytes, err := os.ReadFile(selfExe)
	if err != nil {
		t.Fatalf("read executable: %v", err)
	}
	selfSum := sha256.Sum256(selfBytes)
	testDigest := hex.EncodeToString(selfSum[:])

	obsFD, err := openDirectory(obsDir)
	if err != nil {
		t.Fatalf("open obsDir: %v", err)
	}
	defer func() { _ = unix.Close(obsFD) }()
	objectsFD, err := openDirectory(objDir)
	if err != nil {
		t.Fatalf("open objDir: %v", err)
	}
	defer func() { _ = unix.Close(objectsFD) }()
	stageFD, err := openDirectory(stageDir)
	if err != nil {
		t.Fatalf("open stageDir: %v", err)
	}
	defer func() { _ = unix.Close(stageFD) }()
	evidenceFD, err := openDirectory(evidenceDir)
	if err != nil {
		t.Fatalf("open evidenceDir: %v", err)
	}
	defer func() { _ = unix.Close(evidenceFD) }()

	cgPath, err := readProcCgroup(os.Getpid())
	if err != nil {
		t.Fatalf("readProcCgroup: %v", err)
	}
	// The peer is this test process, so the observer must expect the unit the
	// process actually runs in: a transient .scope, a .service or the root
	// cgroup, depending on how the venue launched the test.
	unit := rehEvTCgroupUnit(t, cgPath)

	obs := &hostObserver{
		cfg: observeConfig{
			obsDir:      obsDir,
			evidenceDir: evidenceDir,
			revision:    rehEvTRevision,
			stageDir:    stageDir,
			unit:        strings.TrimSuffix(unit, ".service"),
			serviceUID:  uint32(os.Geteuid()),
			serviceGID:  uint32(os.Getegid()),
		},
		orig: privateOriginal{
			Test:   testDigest,
			Recipe: rehEvPrivTRecipe,
			Filter: rehEvPrivTFilter,
		},
		unitService:  unit,
		obsFD:        obsFD,
		objectsFD:    objectsFD,
		stageFD:      stageFD,
		evidenceFD:   evidenceFD,
		slotEpochs:   make(map[slotMapKey]uint64),
		activeSlots:  make(map[slotMapKey]*activeSlotState),
		lastMainSlot: make(map[cycleKey]*activeSlotState),
		activeSteps:  make(map[slotMapKey]*activeStepState),
		objects:      make(map[string]objectMeta),
		interfaces:   []string{"lo"},
	}
	if err := obs.openStreams(); err != nil {
		t.Fatalf("openStreams: %v", err)
	}
	defer obs.closeStreams()

	obs.unitCaptured = true
	obs.cgroupRel = cgPath
	obs.cgroupID = privateNodeID{Dev: 1, Ino: 101}
	obs.netnsID = privateNodeID{Dev: 1, Ino: 102}
	obs.initialTick = obs.nextTick()

	sockPath := filepath.Join(stageDir, "observer.sock")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", sockPath)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	// fenceSocketBudget bounds each socket exchange of this fixture: the dial
	// and every read and write on the connection it opens. When it runs out,
	// the pending call returns an error, the row fails, and the client is
	// closed before the accept loop and its handlers are joined. It bounds
	// socket I/O only: a product handler that is stuck inside the observer
	// still holds the join, and only the test binary's -timeout ends that.
	const fenceSocketBudget = 30 * time.Second

	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		obs.serveSocket(ctx, ln, &wg)
	}()
	// The accept loop calls wg.Go for every connection it accepts, so it must
	// have returned before wg.Wait can count every handler, as executeObserve
	// orders it.
	joinServe := func() {
		_ = ln.Close()
		<-acceptDone
		wg.Wait()
	}
	defer joinServe()

	sendFence := func(t *testing.T, conn net.Conn, reader *bufio.Reader, payload any) {
		t.Helper()
		b, merr := json.Marshal(payload)
		if merr != nil {
			t.Fatalf("marshal fence: %v", merr)
		}
		if _, werr := conn.Write(append(b, '\n')); werr != nil {
			t.Fatalf("write fence: %v", werr)
		}
		reply, rerr := reader.ReadBytes('\n')
		if rerr != nil {
			t.Fatalf("read reply: %v", rerr)
		}
		var resp fenceResponse
		if uerr := json.Unmarshal(bytes.TrimSuffix(reply, []byte{'\n'}), &resp); uerr != nil || !resp.OK {
			t.Fatalf("fence failed: reply=%q err=%v", string(reply), uerr)
		}
	}

	t.Run("success: valid peer credentials and step-fence sequence", func(t *testing.T) {
		dialCtx, cancelDial := context.WithTimeout(t.Context(), fenceSocketBudget)
		defer cancelDial()
		conn, derr := (&net.Dialer{}).DialContext(dialCtx, "unix", sockPath)
		if derr != nil {
			t.Fatalf("dial: %v", derr)
		}
		defer func() { _ = conn.Close() }()
		deadline, _ := dialCtx.Deadline()
		if serr := conn.SetDeadline(deadline); serr != nil {
			t.Fatalf("set connection deadline: %v", serr)
		}
		reader := bufio.NewReader(conn)

		sendFence(t, conn, reader, fenceRequest{
			Op:         "slot_begin",
			Case:       "hosts",
			Branch:     "start",
			Slot:       "main",
			Purpose:    "main",
			Root:       slotRoot,
			Home:       slotHome,
			ProjectDir: projDir,
			Ports:      []uint16{41001, 41002, 41003, 41004},
			Paths: map[string]string{
				"hosts":    hostsPath,
				"manifest": filepath.Join(jDir, "manifest.json"),
			},
		})
		sendFence(t, conn, reader, fenceRequest{
			Op:     "step_begin",
			Case:   "hosts",
			Branch: "start",
			Seq:    1,
			Slot:   "main",
			Step:   "old-hook",
			Role:   "host",
			Cwd:    projDir,
		})
		sendFence(t, conn, reader, fenceRequest{
			Op:        "step_end",
			Case:      "hosts",
			Branch:    "start",
			Seq:       1,
			Slot:      "main",
			Step:      "old-hook",
			Operation: "old-hook",
			Cwd:       projDir,
			Exit:      new(uint64(0)),
			Listener:  "none",
			Hooks: []fenceHookMeta{{
				Plugin:     "legacy",
				Event:      "SessionStart",
				Trigger:    new("startup"),
				Dispatched: true,
				Form:       "shell",
				Exit:       new(uint64(0)),
			}},
		})
		sendFence(t, conn, reader, fenceRequest{
			Op:     "slot_end",
			Case:   "hosts",
			Branch: "start",
			Slot:   "main",
		})
	})

	joinServe()
	if err := obs.syncAndCloseStreams(); err != nil {
		t.Fatalf("syncAndCloseStreams: %v", err)
	}

	if obs.observerErr != nil {
		t.Fatalf("unexpected observerErr: %v", obs.observerErr)
	}

	for _, name := range []string{privateSlotsName, privateOperationsName, privateImagesName, privateHooksName, privateEffectsName, privateStatesName} {
		data, rerr := os.ReadFile(filepath.Join(obsDir, name))
		if rerr != nil || len(data) == 0 {
			t.Fatalf("expected non-empty %s (err=%v len=%d)", name, rerr, len(data))
		}
	}

	manSum := sha256.Sum256(manifestBytes)
	manDigest := hex.EncodeToString(manSum[:])
	if meta, ok := obs.objects[manDigest]; !ok || meta.kind != "manifest" {
		t.Fatalf("expected manifest object kind without fixture-file collision, got %+v (ok=%v)", meta, ok)
	}

	t.Run("error: mismatched SO_PEERCRED UID is rejected", func(t *testing.T) {
		obs2 := &hostObserver{
			cfg: observeConfig{
				serviceUID: uint32(os.Geteuid()) + 1,
			},
		}
		sock2 := filepath.Join(stageDir, "reject.sock")
		ln2, lerr := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock2)
		if lerr != nil {
			t.Fatalf("listen2: %v", lerr)
		}
		defer func() { _ = ln2.Close() }()
		var wg2 sync.WaitGroup
		accept2Done := make(chan struct{})
		go func() {
			defer close(accept2Done)
			obs2.serveSocket(t.Context(), ln2, &wg2)
		}()
		joinServe2 := func() {
			_ = ln2.Close()
			<-accept2Done
			wg2.Wait()
		}
		defer joinServe2()
		dialCtx, cancelDial := context.WithTimeout(t.Context(), fenceSocketBudget)
		defer cancelDial()
		conn, derr := (&net.Dialer{}).DialContext(dialCtx, "unix", sock2)
		if derr != nil {
			t.Fatalf("dial: %v", derr)
		}
		defer func() { _ = conn.Close() }()
		deadline, _ := dialCtx.Deadline()
		if serr := conn.SetDeadline(deadline); serr != nil {
			t.Fatalf("set connection deadline: %v", serr)
		}
		// The observer refuses the peer before reading anything and closes the
		// connection, so the client sees end of stream; a timeout or any byte
		// is a failure.
		if n, rerr := conn.Read(make([]byte, 1)); n != 0 || !errors.Is(rerr, io.EOF) {
			t.Fatalf("read after uid refusal = (%d, %v), want (0, EOF)", n, rerr)
		}
		_ = conn.Close()
		joinServe2()
		if obs2.observerErr == nil {
			t.Fatal("expected SO_PEERCRED uid mismatch error")
		}
	})

	t.Run("error: peer in a sibling cgroup of the same slice is refused", func(t *testing.T) {
		// The observer expects a unit beside the one this process runs in, as if
		// it had launched that unit in the same slice. The peer is this process
		// with the right uid and executable, so only the cgroup check can refuse
		// it, and the refusal must leave the fence without effect.
		// The sibling must not be the unit this process runs in, so a collision
		// with the first name picks the second one.
		sibling := "rehev-sibling.service"
		if unit == sibling {
			sibling = "rehev-sibling-other.service"
		}
		parent, _, _ := strings.CutLast(cgPath, "/")
		obs3 := &hostObserver{
			cfg: observeConfig{
				stageDir:   stageDir,
				serviceUID: uint32(os.Geteuid()),
				serviceGID: uint32(os.Getegid()),
			},
			orig:         privateOriginal{Test: testDigest},
			unitService:  sibling,
			stageFD:      stageFD,
			slotEpochs:   make(map[slotMapKey]uint64),
			activeSlots:  make(map[slotMapKey]*activeSlotState),
			lastMainSlot: make(map[cycleKey]*activeSlotState),
			unitCaptured: true,
			cgroupRel:    parent + "/" + sibling,
		}
		sock3 := filepath.Join(stageDir, "sibling.sock")
		ln3, lerr := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock3)
		if lerr != nil {
			t.Fatalf("listen3: %v", lerr)
		}
		defer func() { _ = ln3.Close() }()
		var wg3 sync.WaitGroup
		accept3Done := make(chan struct{})
		go func() {
			defer close(accept3Done)
			obs3.serveSocket(t.Context(), ln3, &wg3)
		}()
		joinServe3 := func() {
			_ = ln3.Close()
			<-accept3Done
			wg3.Wait()
		}
		defer joinServe3()

		dialCtx, cancelDial := context.WithTimeout(t.Context(), fenceSocketBudget)
		defer cancelDial()
		conn, derr := (&net.Dialer{}).DialContext(dialCtx, "unix", sock3)
		if derr != nil {
			t.Fatalf("dial: %v", derr)
		}
		defer func() { _ = conn.Close() }()
		deadline, _ := dialCtx.Deadline()
		if serr := conn.SetDeadline(deadline); serr != nil {
			t.Fatalf("set connection deadline: %v", serr)
		}
		b, merr := json.Marshal(fenceRequest{
			Op:         "slot_begin",
			Case:       "hosts",
			Branch:     "start",
			Slot:       "main",
			Purpose:    "main",
			Root:       slotRoot,
			Home:       slotHome,
			ProjectDir: projDir,
			Ports:      []uint16{41001, 41002, 41003, 41004},
		})
		if merr != nil {
			t.Fatalf("marshal fence: %v", merr)
		}
		if _, werr := conn.Write(append(b, '\n')); werr != nil {
			t.Fatalf("write fence: %v", werr)
		}
		reply, rerr := bufio.NewReader(conn).ReadBytes('\n')
		if rerr != nil {
			t.Fatalf("read reply: %v", rerr)
		}
		var resp fenceResponse
		if uerr := json.Unmarshal(bytes.TrimSuffix(reply, []byte{'\n'}), &resp); uerr != nil {
			t.Fatalf("decode reply %q: %v", string(reply), uerr)
		}
		_ = conn.Close()
		joinServe3()

		type outcome struct {
			Reply       fenceResponse
			ObserverErr string
			OpenSlots   int
			SlotEpochs  int
			MainSlots   int
		}
		got := outcome{Reply: resp, OpenSlots: len(obs3.activeSlots), SlotEpochs: len(obs3.slotEpochs), MainSlots: len(obs3.lastMainSlot)}
		if obs3.observerErr != nil {
			got.ObserverErr = obs3.observerErr.Error()
		}
		wantErr := fmt.Sprintf("peer pid %d cgroup %q outside unit %s", os.Getpid(), cgPath, sibling)
		want := outcome{Reply: fenceResponse{OK: false, Error: wantErr}, ObserverErr: wantErr}
		if diff := gocmp.Diff(want, got); diff != "" {
			t.Fatalf("sibling-cgroup peer outcome mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("error: oversized fence line is rejected by readBoundedFenceLine", func(t *testing.T) {
		oversized := bytes.Repeat([]byte("a"), 1024)
		oversized = append(oversized, '\n')
		if _, err := readBoundedFenceLine(bufio.NewReader(bytes.NewReader(oversized)), 512); err == nil {
			t.Fatal("expected error for oversized fence line")
		}
	})
}

// rehEvTCgroupUnit returns the unit name the observer's peer check must expect
// for a process whose unified cgroup path, as readProcCgroup reports it, is
// cgPath: the last path element with whatever systemd suffix it carries. The
// root cgroup "/" has the empty last element.
func rehEvTCgroupUnit(t *testing.T, cgPath string) string {
	t.Helper()
	if !strings.HasPrefix(cgPath, "/") {
		t.Fatalf("cgroup path %q is not absolute", cgPath)
	}
	_, leaf, _ := strings.CutLast(cgPath, "/")
	return leaf
}

func TestObserverFixtureCgroupUnit(t *testing.T) {
	// Each cgroup is the unified ("0::") entry of /proc/self/cgroup for one way
	// a venue launches the test, the value readProcCgroup returns for it.
	tests := map[string]struct {
		cgroup string
		want   string
	}{
		"success: transient scope of a user manager names the scope": {
			cgroup: "/user.slice/user-1000.slice/user@1000.service/app.slice/mgw-run-8944-1796305576.scope",
			want:   "mgw-run-8944-1796305576.scope",
		},
		"success: service of the system manager names the service": {
			cgroup: "/system.slice/mg-rehearsal-1-1.service",
			want:   "mg-rehearsal-1-1.service",
		},
		"success: root cgroup names the empty element": {
			cgroup: "/",
			want:   "",
		},
		"success: leaf without a systemd suffix is kept whole": {
			cgroup: "/docker/4f1c2d3e5a6b",
			want:   "4f1c2d3e5a6b",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := rehEvTCgroupUnit(t, tt.cgroup)
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("rehEvTCgroupUnit(%q) mismatch (-want +got):\n%s", tt.cgroup, diff)
			}
		})
	}
}

func TestObserverStreamsLoadableByPrivateVerifier(t *testing.T) {
	root := rehEvTRoot(t)
	obsDir := filepath.Join(root, "obs")
	objDir := filepath.Join(obsDir, "objects")
	stageDir := filepath.Join(root, "stage")
	evidenceDir := filepath.Join(root, "evidence")
	slotRoot := filepath.Join(stageDir, "slots", "hosts-start", "main")
	slotHome := filepath.Join(slotRoot, "home")
	projDir := filepath.Join(slotRoot, "proj")
	jDir := filepath.Join(slotHome, ".claude", "model-gateway", "migration", "20261202T120000.000000000Z")
	for _, d := range []string{
		obsDir,
		objDir,
		stageDir,
		evidenceDir,
		filepath.Join(stageDir, "slots"),
		filepath.Join(stageDir, "slots", "hosts-start"),
		slotRoot,
		slotHome,
		projDir,
		filepath.Join(slotHome, ".claude"),
		filepath.Join(slotHome, ".claude", "model-gateway"),
		filepath.Join(slotHome, ".claude", "model-gateway", "migration"),
		jDir,
	} {
		rehEvTMkdir(t, d, 0o700)
	}

	hostsPath := filepath.Join(slotRoot, "hosts")
	rehEvTCreate(t, slotRoot, "hosts", []byte("127.0.0.1 localhost\n"), 0o600)
	manifestBytes := []byte(`{"schema":1,"endState":"keep-stopped","oldCLI":"/old","projectDir":"/proj","items":[]}` + "\n")
	eventsBytes := []byte(`{"seq":1,"action":"done","op":"commit","item":0,"pre":null,"post":null,"generation":null}` + "\n")
	rehEvTCreate(t, jDir, "manifest.json", manifestBytes, 0o600)
	rehEvTCreate(t, jDir, "events.jsonl", eventsBytes, 0o600)

	selfExe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	selfBytes, err := os.ReadFile(selfExe)
	if err != nil {
		t.Fatalf("read executable: %v", err)
	}
	selfSum := sha256.Sum256(selfBytes)
	testDigest := hex.EncodeToString(selfSum[:])

	obsFD, err := openDirectory(obsDir)
	if err != nil {
		t.Fatalf("open obsDir: %v", err)
	}
	defer func() { _ = unix.Close(obsFD) }()
	if err := ensureOwnedDirMode(obsFD, 0o700); err != nil {
		t.Fatalf("chmod obsDir: %v", err)
	}
	objectsFD, err := openDirectory(objDir)
	if err != nil {
		t.Fatalf("open objDir: %v", err)
	}
	defer func() { _ = unix.Close(objectsFD) }()
	if err := ensureOwnedDirMode(objectsFD, 0o700); err != nil {
		t.Fatalf("chmod objDir: %v", err)
	}
	stageFD, err := openDirectory(stageDir)
	if err != nil {
		t.Fatalf("open stageDir: %v", err)
	}
	defer func() { _ = unix.Close(stageFD) }()
	var stageSt unix.Stat_t
	if err := unix.Fstat(stageFD, &stageSt); err != nil {
		t.Fatalf("fstat stageDir: %v", err)
	}
	evidenceFD, err := openDirectory(evidenceDir)
	if err != nil {
		t.Fatalf("open evidenceDir: %v", err)
	}
	defer func() { _ = unix.Close(evidenceFD) }()

	cgPath, err := readProcCgroup(os.Getpid())
	if err != nil {
		t.Fatalf("readProcCgroup: %v", err)
	}
	birth, err := readProcBirthTicks(os.Getpid())
	if err != nil {
		t.Fatalf("readProcBirthTicks: %v", err)
	}
	uid := uint32(os.Geteuid())
	gid := uint32(os.Getegid())
	orig := rehEvPrivTSourcedOriginal(uint64(stageSt.Dev), stageSt.Ino)
	orig.Test = testDigest
	orig.UID = uid
	selfProc := privateProc{PID: uint64(os.Getpid()), Birth: birth, Exec: testDigest}

	obs := &hostObserver{
		cfg: observeConfig{
			obsDir:      obsDir,
			evidenceDir: evidenceDir,
			revision:    rehEvTRevision,
			stageDir:    stageDir,
			unit:        strings.TrimSuffix(filepath.Base(cgPath), ".service"),
			serviceUID:  uid,
			serviceGID:  gid,
		},
		orig:         orig,
		unitService:  filepath.Base(cgPath),
		obsFD:        obsFD,
		objectsFD:    objectsFD,
		stageFD:      stageFD,
		evidenceFD:   evidenceFD,
		slotEpochs:   make(map[slotMapKey]uint64),
		activeSlots:  make(map[slotMapKey]*activeSlotState),
		lastMainSlot: make(map[cycleKey]*activeSlotState),
		activeSteps:  make(map[slotMapKey]*activeStepState),
		objects:      make(map[string]objectMeta),
		interfaces:   []string{"lo"},
		unitCaptured: true,
		cgroupRel:    cgPath,
		cgroupID:     privateNodeID{Dev: 1, Ino: 101},
		netnsID:      privateNodeID{Dev: 1, Ino: 102},
		testProc:     selfProc,
		detachedProc: selfProc,
	}
	if err := obs.openStreams(); err != nil {
		t.Fatalf("openStreams: %v", err)
	}
	defer obs.closeStreams()
	obs.initialTick = obs.nextTick()
	obs.detachedTick = obs.nextTick()
	projBegin := obs.nextTick()

	if err := obs.handleSlotBeginLocked(fenceRequest{
		Op:         "slot_begin",
		Case:       "hosts",
		Branch:     "start",
		Slot:       "main",
		Purpose:    "main",
		Root:       slotRoot,
		Home:       slotHome,
		ProjectDir: projDir,
		Ports:      []uint16{41001, 41002, 41003, 41004},
		Paths: map[string]string{
			"hosts":    hostsPath,
			"manifest": filepath.Join(jDir, "manifest.json"),
		},
	}); err != nil {
		t.Fatalf("handleSlotBeginLocked: %v", err)
	}
	if err := obs.handleStepBeginLocked(fenceRequest{
		Op:     "step_begin",
		Case:   "hosts",
		Branch: "start",
		Seq:    1,
		Slot:   "main",
		Step:   "old-hook",
		Role:   "host",
		Cwd:    projDir,
	}); err != nil {
		t.Fatalf("handleStepBeginLocked: %v", err)
	}
	if err := obs.handleStepEndLocked(t.Context(), fenceRequest{
		Op:        "step_end",
		Case:      "hosts",
		Branch:    "start",
		Seq:       1,
		Slot:      "main",
		Step:      "old-hook",
		Operation: "old-hook",
		Cwd:       projDir,
		Exit:      new(uint64(0)),
		Listener:  "none",
		Hooks: []fenceHookMeta{{
			Plugin:     "legacy",
			Event:      "SessionStart",
			Trigger:    new("startup"),
			Dispatched: true,
			Form:       "shell",
			Exit:       new(uint64(0)),
		}},
	}); err != nil {
		t.Fatalf("handleStepEndLocked: %v", err)
	}
	if err := obs.handleSlotEndLocked(fenceRequest{
		Op:     "slot_end",
		Case:   "hosts",
		Branch: "start",
		Slot:   "main",
	}); err != nil {
		t.Fatalf("handleSlotEndLocked: %v", err)
	}

	projEnd := obs.nextTick()
	preReturn := obs.nextTick()
	if err := obs.writeOriginalFile(); err != nil {
		t.Fatalf("writeOriginalFile: %v", err)
	}
	if err := obs.writeProjectionFile(projBegin, projEnd, rehEvPrivTTransport, rehEvPrivTFilter, uint64(goTestRows)); err != nil {
		t.Fatalf("writeProjectionFile: %v", err)
	}
	if err := obs.writeContainmentFile(preReturn); err != nil {
		t.Fatalf("writeContainmentFile: %v", err)
	}
	if err := obs.syncAndCloseStreams(); err != nil {
		t.Fatalf("syncAndCloseStreams: %v", err)
	}

	obsRoot := rehEvPrivTOpenDir(t, obsDir)
	source := observationSource{
		root:         obsRoot,
		revision:     rehEvTRevision,
		runID:        orig.RunID,
		attempt:      orig.Attempt,
		stageDev:     orig.StageDev,
		stageIno:     orig.StageIno,
		recipeDigest: orig.Recipe,
		observerUID:  uid,
	}
	loaded, err := loadPrivateObservation(source, rehEvTRevision)
	if err != nil {
		t.Fatalf("loadPrivateObservation failed: %v", err)
	}
	slotIndex, err := indexPrivateSlots(loaded.slots)
	if err != nil {
		t.Fatalf("indexPrivateSlots failed: %v", err)
	}
	if len(slotIndex) != 1 {
		t.Fatalf("slotIndex len = %d, want 1", len(slotIndex))
	}

	t.Run("success: parseHealthBodyAndGeneration prefers non-empty generation or supervisorGeneration", func(t *testing.T) {
		body, gen, err := parseHealthBodyAndGeneration([]byte(`{"ok":true,"generation":"","supervisorGeneration":"` + rehEvTGenHostsStart + `"}`))
		if err != nil {
			t.Fatalf("parseHealthBodyAndGeneration: %v", err)
		}
		if gen != rehEvTGenHostsStart {
			t.Fatalf("gen = %q, want %q", gen, rehEvTGenHostsStart)
		}
		if len(body) == 0 || body[len(body)-1] != '\n' {
			t.Fatalf("expected compacted health body ending in newline, got %q", string(body))
		}
	})
}

func TestReadCandidatesForObserver(t *testing.T) {
	fx := rehEvTNewFixture(t, rehEvTSpecimen(t))
	uid := uint32(os.Geteuid())

	t.Run("success: reads valid synthetic candidate set", func(t *testing.T) {
		ev, digest, err := readCandidatesForObserver(fx.evidence, rehEvTRevision, uid)
		if err != nil {
			t.Fatalf("readCandidatesForObserver failed: %v", err)
		}
		if len(ev.runner) != 1 || len(ev.cases) == 0 || !isDigest(digest) {
			t.Fatalf("unexpected parsed candidate set: runner=%d cases=%d digest=%q", len(ev.runner), len(ev.cases), digest)
		}
	})

	t.Run("error: reports UID mismatch on candidate directory", func(t *testing.T) {
		if _, _, err := readCandidatesForObserver(fx.evidence, rehEvTRevision, uid+1); err == nil {
			t.Fatal("expected custody mismatch error for mismatched UID")
		}
	})
}
