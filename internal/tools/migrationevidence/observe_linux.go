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
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"hash"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	observeTimeout           = 45 * time.Minute
	observeStepDialTimeout   = 2 * time.Second
	observeHealthRetries     = 5
	observeMaxBinaryFile     = 512 << 20
	observeMaxFenceLineBytes = 1 << 20
	observeMaxFenceStream    = 32 << 20
)

func runVerifyPlatform(inv invocation, stderr io.Writer) int {
	return runVerifyFromEnv(inv, stderr)
}

type observeConfig struct {
	obsDir      string
	evidenceDir string
	revision    string
	stageDir    string
	uploadDir   string
	unit        string
	serviceUID  uint32
	serviceGID  uint32
	serviceUser string
	goBin       string
	nodeBin     string
}

func parseObserveConfig(args []string) (observeConfig, error) {
	fs := flag.NewFlagSet(operationObserve, flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var cfg observeConfig
	var uid64, gid64 uint64
	fs.StringVar(&cfg.obsDir, "obs", "", "observation directory")
	fs.StringVar(&cfg.evidenceDir, "evidence", "", "evidence directory")
	fs.StringVar(&cfg.revision, "revision", "", "target commit revision")
	fs.StringVar(&cfg.stageDir, "stage", "", "stage directory")
	fs.StringVar(&cfg.uploadDir, "upload", "", "upload directory")
	fs.StringVar(&cfg.unit, "unit", "", "systemd unit base name")
	fs.Uint64Var(&uid64, "service-uid", 0, "service user UID")
	fs.Uint64Var(&gid64, "service-gid", 0, "service user GID")
	fs.StringVar(&cfg.serviceUser, "service-user", "", "service user name")
	fs.StringVar(&cfg.goBin, "go-bin", "", "go executable path")
	fs.StringVar(&cfg.nodeBin, "node-bin", "", "node executable path")

	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return observeConfig{}, errors.New("invalid observe arguments")
	}
	if !cleanAbsolute(cfg.obsDir) || !cleanAbsolute(cfg.evidenceDir) || !cleanAbsolute(cfg.stageDir) ||
		!cleanAbsolute(cfg.uploadDir) || !cleanAbsolute(cfg.goBin) || !cleanAbsolute(cfg.nodeBin) {
		return observeConfig{}, errors.New("observe directory or tool path is not clean and absolute")
	}
	if !isGitID(cfg.revision) {
		return observeConfig{}, errors.New("observe revision is not a full lowercase commit ID")
	}
	cfg.unit = strings.TrimSuffix(cfg.unit, ".service")
	if cfg.unit == "" || strings.ContainsAny(cfg.unit, "/\x00") {
		return observeConfig{}, errors.New("invalid unit name")
	}
	if uid64 == 0 || uid64 > uint64(^uint32(0)) || gid64 > uint64(^uint32(0)) || cfg.serviceUser == "" {
		return observeConfig{}, errors.New("invalid service identity")
	}
	cfg.serviceUID = uint32(uid64)
	cfg.serviceGID = uint32(gid64)
	return cfg, nil
}

func runObserve(args []string, stderr io.Writer) int {
	return runObserveOutput(args, os.Stdout, stderr)
}

// runObserveOutput runs the observe command with stdout and stderr as its only public output.
func runObserveOutput(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseObserveConfig(args)
	if err != nil {
		refuse(stderr, "%v", err)
		return statusSyntax
	}
	if err := executeObserve(context.Background(), cfg, stdout, stderr); err != nil {
		refuse(stderr, "%v", err)
		return statusRefused
	}
	return 0
}

type fenceHookMeta struct {
	Plugin     string  `json:"plugin"`
	Event      string  `json:"event"`
	Matcher    *string `json:"matcher"`
	Trigger    *string `json:"trigger"`
	Disabled   bool    `json:"disabled"`
	Dispatched bool    `json:"dispatched"`
	Form       string  `json:"form"`
	Exit       *uint64 `json:"exit"`
}

type fenceRequest struct {
	Op               string            `json:"op"`
	Case             string            `json:"case"`
	Branch           string            `json:"branch"`
	Slot             string            `json:"slot"`
	Purpose          string            `json:"purpose"`
	Root             string            `json:"root"`
	Home             string            `json:"home"`
	ProjectDir       string            `json:"projectDir"`
	Ports            []uint16          `json:"ports"`
	Paths            map[string]string `json:"paths"`
	Seq              uint64            `json:"seq"`
	Step             string            `json:"step"`
	Role             string            `json:"role"`
	Operation        string            `json:"operation"`
	Cwd              string            `json:"cwd"`
	Roles            []string          `json:"roles"`
	Exit             *uint64           `json:"exit"`
	Signal           *uint64           `json:"signal"`
	Listener         string            `json:"listener"`
	Marker           bool              `json:"marker"`
	UpstreamRequests uint64            `json:"upstreamRequests"`
	HealthPort       uint16            `json:"healthPort"`
	Hooks            []fenceHookMeta   `json:"hooks"`
}

type fenceResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

type activeSlotState struct {
	Case       string
	Branch     string
	Slot       string
	Purpose    string
	RootPath   string
	HomePath   string
	ProjectDir string
	RootID     privateNodeID
	Ports      []uint64
	Epoch      uint64
	Begin      uint64
	Paths      map[string]string
}

type activeStepState struct {
	Seq   uint64
	Step  string
	Role  string
	Cwd   string
	Begin uint64
	Roles []string
	Paths map[string]string
}

type objectMeta struct {
	kind string
	size uint64
}

type hostObserver struct {
	cfg          observeConfig
	orig         privateOriginal
	unitService  string
	obsFD        int
	objectsFD    int
	stageFD      int
	evidenceFD   int
	slotsOut     *os.File
	opsOut       *os.File
	imagesOut    *os.File
	hooksOut     *os.File
	effectsOut   *os.File
	statesOut    *os.File
	mu           sync.Mutex
	tickSeq      uint64
	slotEpochs   map[slotMapKey]uint64
	activeSlots  map[slotMapKey]*activeSlotState
	lastMainSlot map[cycleKey]*activeSlotState
	activeSteps  map[slotMapKey]*activeStepState
	objects      map[string]objectMeta
	objectNames  []string
	totalBlobs   uint64
	unitCaptured bool
	cgroupRel    string
	cgroupID     privateNodeID
	netnsID      privateNodeID
	interfaces   []string
	initialTick  uint64
	detachedProc privateProc
	detachedTick uint64
	testProc     privateProc
	observerErr  error
}

func executeObserve(ctx context.Context, cfg observeConfig, stdout, stderr io.Writer) error {
	obsFD, err := openDirectory(cfg.obsDir)
	if err != nil {
		return fmt.Errorf("open observation directory: %w", err)
	}
	defer func() { _ = unix.Close(obsFD) }()
	if err := ensureOwnedDirMode(obsFD, 0o700); err != nil {
		return fmt.Errorf("prepare observation directory: %w", err)
	}

	objectsFD, err := openat(obsFD, privateObjectsDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open objects directory: %w", err)
	}
	defer func() { _ = unix.Close(objectsFD) }()
	if err := ensureOwnedDirMode(objectsFD, 0o700); err != nil {
		return fmt.Errorf("prepare objects directory: %w", err)
	}

	stageFD, err := openDirectory(cfg.stageDir)
	if err != nil {
		return fmt.Errorf("open stage directory: %w", err)
	}
	defer func() { _ = unix.Close(stageFD) }()
	var stageSt unix.Stat_t
	if err := unix.Fstat(stageFD, &stageSt); err != nil {
		return fmt.Errorf("stat stage directory: %w", err)
	}

	evidenceFD, err := openDirectory(cfg.evidenceDir)
	if err != nil {
		return fmt.Errorf("open evidence directory: %w", err)
	}
	defer func() { _ = unix.Close(evidenceFD) }()

	m, err := collect(cfg.evidenceDir)
	if err != nil {
		return fmt.Errorf("collect host measurements: %w", err)
	}
	runnerRec, err := runnerFromMeasurements(m, cfg.revision)
	if err != nil {
		return fmt.Errorf("validate runner measurements: %w", err)
	}
	candRunner, err := readAndVerifyCandidateRunner(evidenceFD, cfg.serviceUID, runnerRec)
	if err != nil {
		return err
	}

	testDigest, _, err := hashRegularAt(stageFD, "migrate.test", observeMaxBinaryFile)
	if err != nil {
		return fmt.Errorf("hash staged migrate.test: %w", err)
	}

	unitService := cfg.unit + ".service"
	filterArgs := "-test.v=test2json -test.timeout=40m -test.run=^TestMigrationRehearsal$"
	recipeDesc := fmt.Sprintf("unit=%s\nrev=%s\ntest=%s\nstage=%d:%d\n", unitService, cfg.revision, testDigest, uint64(stageSt.Dev), stageSt.Ino)

	orig := privateOriginal{
		Schema:       1,
		Revision:     cfg.revision,
		SourceCommit: runnerRec.SourceCommit,
		SourceTree:   runnerRec.SourceTree,
		PluginTree:   runnerRec.PluginTree,
		Runner:       runnerRec.Runner,
		OS:           m.RunnerOS,
		RunID:        runnerRec.RunID,
		Attempt:      runnerRec.Attempt,
		MeasuredAt:   candRunner.MeasuredAt,
		Go:           runnerRec.Go,
		Node:         runnerRec.Node,
		Ajv:          runnerRec.Ajv,
		StageDev:     uint64(stageSt.Dev),
		StageIno:     stageSt.Ino,
		Recipe:       sha256StringHex(recipeDesc),
		Test:         testDigest,
		Filter:       sha256StringHex(filterArgs),
		UID:          cfg.serviceUID,
	}

	obs := newHostObserver(cfg, orig, unitService, obsFD, objectsFD, stageFD, evidenceFD)
	if err := obs.openStreams(); err != nil {
		obs.closeStreams()
		return err
	}
	defer obs.closeStreams()

	sockPath := filepath.Join(cfg.stageDir, "observer.sock")
	_ = os.Remove(sockPath)
	ln, err := (&net.ListenConfig{}).Listen(ctx, "unix", sockPath)
	if err != nil {
		return fmt.Errorf("listen on observer socket: %w", err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()
	if err := os.Chmod(sockPath, 0o666); err != nil {
		return fmt.Errorf("chmod observer socket: %w", err)
	}

	runCtx, cancel := context.WithTimeout(ctx, observeTimeout)
	defer cancel()

	var connWG sync.WaitGroup
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		obs.serveSocket(runCtx, ln, &connWG)
	}()

	projBegin := obs.nextTick()
	rawDigest, filteredDigest, filteredBytes, filteredRows, runErr := obs.runConfinedUnit(runCtx, sockPath, stdout, stderr)
	_ = ln.Close()
	<-acceptDone
	connWG.Wait()
	projEnd := obs.nextTick()

	if err := observePostJoinGate(obs, runErr); err != nil {
		return err
	}

	preReturnTick := obs.nextTick()
	if projEnd <= projBegin {
		projEnd = obs.nextTick()
	}

	if err := writePrivateEvidenceFile(evidenceFD, goTestFile, filteredBytes, cfg.serviceUID, cfg.serviceGID); err != nil {
		return fmt.Errorf("write go-test.jsonl: %w", err)
	}

	obs.orig.Transport = rawDigest
	if err := obs.writeOriginalFile(); err != nil {
		return err
	}
	if err := obs.writeProjectionFile(projBegin, projEnd, rawDigest, filteredDigest, filteredRows); err != nil {
		return err
	}
	if err := obs.writeContainmentFile(preReturnTick); err != nil {
		return err
	}
	if err := obs.syncAndCloseStreams(); err != nil {
		return err
	}
	if err := obs.transferCustody(); err != nil {
		return err
	}

	return obs.invokeVerify(ctx, filteredDigest, stdout, stderr)
}

// observePostJoinGate is the decision executeObserve takes after the accept loop and every connection worker are
// joined and before anything is published or verified: runErr is the confined unit's result. A non-nil result
// ends the observation there.
func observePostJoinGate(obs *hostObserver, runErr error) error {
	if runErr != nil {
		return runErr
	}
	if obs.observerErr != nil {
		return obs.observerErr
	}
	if !obs.unitCaptured {
		return errors.New("unit never connected to observer socket")
	}
	return nil
}

// newHostObserver returns the observer executeObserve serves the fence socket with: cfg and orig as executeObserve
// derived them, the launched unit's exact service name unitService, the four borrowed directory descriptors, empty
// state maps and no captured unit.
func newHostObserver(cfg observeConfig, orig privateOriginal, unitService string, obsFD, objectsFD, stageFD, evidenceFD int) *hostObserver {
	return &hostObserver{
		cfg:          cfg,
		orig:         orig,
		unitService:  unitService,
		obsFD:        obsFD,
		objectsFD:    objectsFD,
		stageFD:      stageFD,
		evidenceFD:   evidenceFD,
		slotEpochs:   make(map[slotMapKey]uint64),
		activeSlots:  make(map[slotMapKey]*activeSlotState),
		lastMainSlot: make(map[cycleKey]*activeSlotState),
		activeSteps:  make(map[slotMapKey]*activeStepState),
		objects:      make(map[string]objectMeta),
		interfaces:   []string{},
	}
}

func ensureOwnedDirMode(dirfd int, mode uint32) error {
	if os.Geteuid() == 0 {
		if err := unix.Fchown(dirfd, 0, 0); err != nil {
			return err
		}
	}
	return unix.Fchmod(dirfd, mode)
}

func readAndVerifyCandidateRunner(evidenceFD int, serviceUID uint32, measured runnerRecord) (runnerRecord, error) {
	fd, st, err := openRegularAt(evidenceFD, runnerFile)
	if err != nil {
		return runnerRecord{}, fmt.Errorf("open candidate runner.json: %w", err)
	}
	f := os.NewFile(uintptr(fd), runnerFile)
	defer func() { _ = f.Close() }()
	if st.Uid != serviceUID || uint32(st.Mode)&0o7777 != 0o600 || uint64(st.Nlink) != 1 || st.Size <= 0 || st.Size > maxRecordBytes+1 {
		return runnerRecord{}, errors.New("candidate runner.json custody or size check failed")
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxRecordBytes+2))
	if err != nil {
		return runnerRecord{}, fmt.Errorf("read candidate runner.json: %w", err)
	}
	var cand runnerRecord
	body, ok := bytes.CutSuffix(raw, []byte{'\n'})
	if !ok {
		return runnerRecord{}, errors.New("candidate runner.json missing newline")
	}
	if err := json.Unmarshal(body, &cand, json.RejectUnknownMembers(true)); err != nil {
		return runnerRecord{}, fmt.Errorf("decode candidate runner.json: %w", err)
	}
	if cand.Schema != measured.Schema || cand.Revision != measured.Revision ||
		cand.SourceCommit != measured.SourceCommit || cand.SourceTree != measured.SourceTree ||
		cand.PluginTree != measured.PluginTree || cand.Runner != measured.Runner ||
		cand.RunID != measured.RunID || cand.Attempt != measured.Attempt ||
		cand.Go != measured.Go || cand.Node != measured.Node || cand.Ajv != measured.Ajv {
		return runnerRecord{}, errors.New("candidate runner.json disagrees with independent host measurements")
	}
	if err := privateUTCSeconds(cand.MeasuredAt); err != nil {
		return runnerRecord{}, fmt.Errorf("candidate runner.json measuredAt invalid: %w", err)
	}
	return cand, nil
}

func (o *hostObserver) openStreams() error {
	openOut := func(name string) (*os.File, error) {
		fd, err := openat(o.obsFD, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
		if err != nil {
			return nil, fmt.Errorf("create %s: %w", name, err)
		}
		if err := unix.Fchmod(fd, 0o600); err != nil {
			_ = unix.Close(fd)
			return nil, fmt.Errorf("chmod %s: %w", name, err)
		}
		return os.NewFile(uintptr(fd), name), nil
	}
	var err error
	for _, dst := range []struct {
		name string
		file **os.File
	}{
		{privateSlotsName, &o.slotsOut},
		{privateOperationsName, &o.opsOut},
		{privateImagesName, &o.imagesOut},
		{privateHooksName, &o.hooksOut},
		{privateEffectsName, &o.effectsOut},
		{privateStatesName, &o.statesOut},
	} {
		if *dst.file, err = openOut(dst.name); err != nil {
			return err
		}
	}
	return nil
}

func (o *hostObserver) closeStreams() {
	for _, f := range []*os.File{o.slotsOut, o.opsOut, o.imagesOut, o.hooksOut, o.effectsOut, o.statesOut} {
		if f != nil {
			_ = f.Close()
		}
	}
}

func (o *hostObserver) syncAndCloseStreams() error {
	for _, f := range []*os.File{o.slotsOut, o.opsOut, o.imagesOut, o.hooksOut, o.effectsOut, o.statesOut} {
		if f == nil {
			continue
		}
		if err := f.Sync(); err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	o.slotsOut, o.opsOut, o.imagesOut, o.hooksOut, o.effectsOut, o.statesOut = nil, nil, nil, nil, nil, nil
	return nil
}

func (o *hostObserver) nextTick() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.tickSeq++
	return o.tickSeq
}

func (o *hostObserver) nextTickLocked() uint64 {
	o.tickSeq++
	return o.tickSeq
}

func (o *hostObserver) runConfinedUnit(ctx context.Context, sockPath string, pubOut, pubErr io.Writer) (rawDigest, filteredDigest string, filteredBytes []byte, filteredRows uint64, err error) {
	workspace := os.Getenv("GITHUB_WORKSPACE")
	if !cleanAbsolute(workspace) {
		return "", "", nil, 0, errors.New("GITHUB_WORKSPACE is not set")
	}

	unitArgs := []string{
		"--unit=" + o.cfg.unit,
		"--wait",
		"--pipe",
		"--collect",
		"--property=User=" + o.cfg.serviceUser,
		"--property=NoNewPrivileges=yes",
		"--property=PrivateNetwork=yes",
		"--property=KillMode=control-group",
		"--property=UMask=0077",
		"--property=ProtectSystem=strict",
		"--property=ReadWritePaths=" + o.cfg.stageDir + " " + o.cfg.evidenceDir,
		"--property=InaccessiblePaths=" + o.cfg.obsDir + " " + o.cfg.uploadDir,
		"--property=RuntimeMaxSec=2700",
		"--working-directory=" + workspace,
		"/usr/bin/env", "-i",
		"HOME=" + filepath.Join(o.cfg.stageDir, "home"),
		"XDG_CONFIG_HOME=" + filepath.Join(o.cfg.stageDir, "config"),
		"XDG_CACHE_HOME=" + filepath.Join(o.cfg.stageDir, "cache"),
		"TMPDIR=" + filepath.Join(o.cfg.stageDir, "tmp"),
		"GOTOOLCHAIN=local",
		"PATH=" + os.Getenv("PATH"),
		"REHEARSAL_STAGE=" + o.cfg.stageDir,
		"REHEARSAL_EVIDENCE=" + o.cfg.evidenceDir,
		"REHEARSAL_UNIT=" + o.unitService,
		"REHEARSAL_NODE=" + o.cfg.nodeBin,
		"REHEARSAL_OBSERVER_SOCK=" + sockPath,
		o.cfg.goBin, "tool", "test2json", "-p", rehearsalPackage,
		filepath.Join(o.cfg.stageDir, "migrate.test"),
		"-test.v=test2json", "-test.timeout=40m", "-test.run=^TestMigrationRehearsal$",
	}

	proc, err := observerLaunch(pubErr).start(ctx, launchCommand{Path: "systemd-run", Args: unitArgs})
	if err != nil {
		return "", "", nil, 0, err
	}
	stdout := proc.stdout()

	rawHash := sha256.New()
	filteredHash := sha256.New()
	var filteredBuf bytes.Buffer
	reader := bufio.NewReaderSize(io.TeeReader(stdout, rawHash), 64<<10)
	var parseErr error
	for {
		line, rerr := reader.ReadBytes('\n')
		if len(line) > 0 {
			if perr := processTest2JSONLine(line, &filteredBuf, filteredHash, &filteredRows, pubOut); perr != nil && parseErr == nil {
				parseErr = perr
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			parseErr = rerr
			break
		}
	}

	waitErr := proc.wait()
	if waitErr != nil {
		return "", "", nil, 0, fmt.Errorf("confined rehearsal unit failed: %w", waitErr)
	}
	if parseErr != nil {
		return "", "", nil, 0, fmt.Errorf("parse test2json stream: %w", parseErr)
	}
	return hex.EncodeToString(rawHash.Sum(nil)), hex.EncodeToString(filteredHash.Sum(nil)), filteredBuf.Bytes(), filteredRows, nil
}

// observerLaunch returns the launch runner runConfinedUnit starts the confined unit with; stderr is the public standard
// error runConfinedUnit was given. Rows replace it for their own duration.
var observerLaunch = func(stderr io.Writer) launchRunner { return directLaunchRunner{stderr: stderr} }

// directLaunchRunner starts the confined unit as runConfinedUnit always started it: cmd.Path looked up as given, the
// observer's own environment, and the client's standard error sent to stderr.
type directLaunchRunner struct {
	stderr io.Writer
}

func (r directLaunchRunner) start(ctx context.Context, c launchCommand) (launchProcess, error) {
	cmd := exec.CommandContext(ctx, c.Path, c.Args...)
	cmd.Stderr = r.stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("open systemd-run stdout pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start systemd-run: %w", err)
	}
	return directLaunchProcess{cmd: cmd, out: stdout}, nil
}

func (directLaunchRunner) output(context.Context, launchCommand) ([]byte, error) {
	return nil, errObserveNotImplemented
}

// directLaunchProcess is a client directLaunchRunner started.
type directLaunchProcess struct {
	cmd *exec.Cmd
	out io.Reader
}

func (p directLaunchProcess) stdout() io.Reader { return p.out }

func (p directLaunchProcess) wait() error { return p.cmd.Wait() }

func (directLaunchProcess) kill() error { return errObserveNotImplemented }

func processTest2JSONLine(line []byte, out *bytes.Buffer, h hash.Hash, rows *uint64, stdout io.Writer) error {
	var ev struct {
		Action  string  `json:"Action"`
		Package string  `json:"Package"`
		Test    *string `json:"Test"`
		Output  string  `json:"Output"`
	}
	trimmed := bytes.TrimSuffix(line, []byte{'\n'})
	if err := json.Unmarshal(trimmed, &ev); err != nil {
		return err
	}
	if ev.Output != "" {
		_, _ = io.WriteString(stdout, ev.Output)
	}
	switch ev.Action {
	case "run", "pass", "fail", "skip":
		row := struct {
			Action  string  `json:"action"`
			Package string  `json:"package"`
			Test    *string `json:"test"`
		}{
			Action:  ev.Action,
			Package: ev.Package,
			Test:    ev.Test,
		}
		encoded, err := json.Marshal(&row)
		if err != nil {
			return err
		}
		encoded = append(encoded, '\n')
		out.Write(encoded)
		_, _ = h.Write(encoded)
		*rows++
	}
	return nil
}

func (o *hostObserver) serveSocket(ctx context.Context, ln net.Listener, wg *sync.WaitGroup) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		wg.Go(func() {
			defer func() { _ = conn.Close() }()
			o.handleConnection(ctx, conn)
		})
	}
}

func (o *hostObserver) handleConnection(ctx context.Context, conn net.Conn) {
	uconn, ok := conn.(*net.UnixConn)
	if !ok {
		return
	}
	rawConn, err := uconn.SyscallConn()
	if err != nil {
		o.recordErr(err)
		return
	}
	var cred *unix.Ucred
	var credErr error
	if err := rawConn.Control(func(fd uintptr) {
		cred, credErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		o.recordErr(err)
		return
	}
	if credErr != nil {
		o.recordErr(credErr)
		return
	}
	if cred.Uid != o.cfg.serviceUID || cred.Pid <= 0 {
		o.recordErr(fmt.Errorf("unexpected peer credentials uid=%d pid=%d", cred.Uid, cred.Pid))
		return
	}

	reader := bufio.NewReaderSize(io.LimitReader(conn, observeMaxFenceStream), 64<<10)
	for {
		line, rerr := readBoundedFenceLine(reader, observeMaxFenceLineBytes)
		if len(line) > 0 {
			resp := o.handleFenceLine(ctx, cred.Pid, line)
			encoded, _ := json.Marshal(&resp)
			encoded = append(encoded, '\n')
			if _, werr := conn.Write(encoded); werr != nil {
				o.recordErr(werr)
				return
			}
			if !resp.OK {
				o.recordErr(errors.New(resp.Error))
				return
			}
		}
		if errors.Is(rerr, io.EOF) {
			return
		}
		if rerr != nil {
			resp := fenceResponse{OK: false, Error: rerr.Error()}
			encoded, _ := json.Marshal(&resp)
			_, _ = conn.Write(append(encoded, '\n'))
			o.recordErr(rerr)
			return
		}
	}
}

func readBoundedFenceLine(r *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(line)+len(frag) > limit {
			return nil, errors.New("fence line exceeds bound")
		}
		line = append(line, frag...)
		if err == nil {
			return line, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return nil, errors.New("truncated fence line without newline")
		}
		return nil, err
	}
}

func (o *hostObserver) recordErr(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.observerErr == nil {
		o.observerErr = err
	}
}

func (o *hostObserver) handleFenceLine(ctx context.Context, peerPID int32, line []byte) fenceResponse {
	var req fenceRequest
	body := bytes.TrimSuffix(line, []byte{'\n'})
	if err := json.Unmarshal(body, &req, json.RejectUnknownMembers(true)); err != nil {
		return fenceResponse{OK: false, Error: fmt.Sprintf("invalid fence JSON: %v", err)}
	}
	o.mu.Lock()
	defer o.mu.Unlock()

	if err := o.ensureUnitIdentityLocked(ctx, int(peerPID)); err != nil {
		return fenceResponse{OK: false, Error: err.Error()}
	}

	var err error
	switch req.Op {
	case "slot_begin":
		err = o.handleSlotBeginLocked(req)
	case "step_begin":
		err = o.handleStepBeginLocked(req)
	case "step_end":
		err = o.handleStepEndLocked(ctx, req)
	case "slot_end":
		err = o.handleSlotEndLocked(req)
	default:
		err = fmt.Errorf("unknown fence op %q", req.Op)
	}
	if err != nil {
		return fenceResponse{OK: false, Error: err.Error()}
	}
	return fenceResponse{OK: true}
}

func (o *hostObserver) ensureUnitIdentityLocked(ctx context.Context, peerPID int) error {
	cgPath, err := readProcCgroup(peerPID)
	if err != nil {
		return fmt.Errorf("read peer cgroup: %w", err)
	}
	if !strings.HasSuffix(cgPath, "/"+o.unitService) {
		return fmt.Errorf("peer pid %d cgroup %q outside unit %s", peerPID, cgPath, o.unitService)
	}
	birth, err := readProcBirthTicks(peerPID)
	if err != nil {
		return fmt.Errorf("read peer birth: %w", err)
	}
	exeDigest, err := hashProcExe(peerPID)
	if err != nil {
		return fmt.Errorf("hash peer exe: %w", err)
	}
	if exeDigest != o.orig.Test {
		return fmt.Errorf("peer exe digest %s differs from migrate.test %s", exeDigest, o.orig.Test)
	}
	proc := privateProc{PID: uint64(peerPID), Birth: birth, Exec: exeDigest}
	o.testProc = proc

	if o.unitCaptured {
		return nil
	}

	var cgSt unix.Stat_t
	if err := unix.Stat(filepath.Join(observerCgroupRoot, strings.TrimPrefix(cgPath, "/")), &cgSt); err != nil {
		return fmt.Errorf("stat unit cgroup: %w", err)
	}
	var nsSt unix.Stat_t
	if err := unix.Stat(fmt.Sprintf("/proc/%d/ns/net", peerPID), &nsSt); err != nil {
		return fmt.Errorf("stat unit netns: %w", err)
	}
	ifaces, err := inspectUnitInterfaces(ctx, peerPID)
	if err != nil {
		return fmt.Errorf("inspect unit interfaces: %w", err)
	}

	o.cgroupRel = cgPath
	o.cgroupID = privateNodeID{Dev: uint64(cgSt.Dev), Ino: cgSt.Ino}
	o.netnsID = privateNodeID{Dev: uint64(nsSt.Dev), Ino: nsSt.Ino}
	o.interfaces = ifaces
	o.initialTick = o.nextTickLocked()
	o.detachedProc = proc
	o.detachedTick = o.nextTickLocked()
	o.unitCaptured = true
	return nil
}

func (o *hostObserver) handleSlotBeginLocked(req fenceRequest) error {
	if !slices.Contains(caseNames, req.Case) || !slices.Contains(branchNames, req.Branch) ||
		req.Slot == "" || !slices.Contains(privateSlotPurposes, req.Purpose) {
		return errors.New("invalid slot_begin identity")
	}
	if len(req.Ports) != 4 {
		return errors.New("slot_begin requires 4 ports")
	}
	ports := make([]uint64, 0, 4)
	seenPort := make(map[uint16]bool, 4)
	for _, p := range req.Ports {
		if p < 1024 || seenPort[p] {
			return errors.New("slot_begin ports must be unique unprivileged ports")
		}
		seenPort[p] = true
		ports = append(ports, uint64(p))
	}
	relRoot, err := stageRelative(o.cfg.stageDir, req.Root)
	if err != nil {
		return fmt.Errorf("slot_begin root: %w", err)
	}
	if _, err := stageRelative(o.cfg.stageDir, req.Home); err != nil {
		return fmt.Errorf("slot_begin home: %w", err)
	}
	rootID, err := statRelDir(o.stageFD, relRoot)
	if err != nil {
		return fmt.Errorf("stat slot root: %w", err)
	}
	paths := make(map[string]string, len(req.Paths))
	for role, p := range req.Paths {
		if _, err := stageRelative(o.cfg.stageDir, p); err != nil {
			return fmt.Errorf("slot_begin path %s: %w", role, err)
		}
		paths[role] = p
	}

	k := slotMapKey{req.Case, req.Branch, req.Slot}
	if _, exists := o.activeSlots[k]; exists {
		return errors.New("slot already open")
	}
	o.slotEpochs[k]++
	slotState := &activeSlotState{
		Case:       req.Case,
		Branch:     req.Branch,
		Slot:       req.Slot,
		Purpose:    req.Purpose,
		RootPath:   req.Root,
		HomePath:   req.Home,
		ProjectDir: req.ProjectDir,
		RootID:     rootID,
		Ports:      ports,
		Epoch:      o.slotEpochs[k],
		Begin:      o.nextTickLocked(),
		Paths:      paths,
	}
	o.activeSlots[k] = slotState
	if req.Slot == "main" {
		o.lastMainSlot[cycleKey{req.Case, req.Branch}] = slotState
	}
	return nil
}

func (o *hostObserver) handleStepBeginLocked(req fenceRequest) error {
	k := slotMapKey{req.Case, req.Branch, req.Slot}
	slot, ok := o.activeSlots[k]
	if !ok {
		return errors.New("step_begin for closed slot")
	}
	if req.Seq == 0 || req.Step == "" {
		return errors.New("step_begin requires positive seq and step")
	}
	paths := make(map[string]string, len(slot.Paths)+len(req.Paths))
	maps.Copy(paths, slot.Paths)
	for role, p := range req.Paths {
		if _, err := stageRelative(o.cfg.stageDir, p); err != nil {
			return fmt.Errorf("step_begin path %s: %w", role, err)
		}
		paths[role] = p
	}

	roles := slices.Clone(req.Roles)
	if len(roles) == 0 {
		for role := range paths {
			roles = append(roles, role)
		}
		slices.Sort(roles)
	}
	key := privateKey{Case: req.Case, Branch: req.Branch, Seq: req.Seq, Slot: req.Slot}
	for _, role := range roles {
		targetPath, has := paths[role]
		if !has {
			continue
		}
		if err := o.captureAndWriteImageLocked(key, "before", role, targetPath); err != nil {
			return err
		}
	}
	cwd := req.Cwd
	if cwd == "" {
		cwd = slot.RootPath
	}
	o.activeSteps[k] = &activeStepState{
		Seq:   req.Seq,
		Step:  req.Step,
		Role:  req.Role,
		Cwd:   cwd,
		Begin: o.nextTickLocked(),
		Roles: roles,
		Paths: paths,
	}
	return nil
}

func (o *hostObserver) handleStepEndLocked(ctx context.Context, req fenceRequest) error {
	k := slotMapKey{req.Case, req.Branch, req.Slot}
	slot, ok := o.activeSlots[k]
	if !ok {
		return errors.New("step_end for closed slot")
	}
	step, hasStep := o.activeSteps[k]
	if !hasStep {
		return errors.New("step_end without matching step_begin")
	}
	delete(o.activeSteps, k)

	key := privateKey{Case: req.Case, Branch: req.Branch, Seq: req.Seq, Slot: req.Slot}
	for _, role := range step.Roles {
		targetPath, has := step.Paths[role]
		if !has {
			continue
		}
		if err := o.captureAndWriteImageLocked(key, "after", role, targetPath); err != nil {
			return err
		}
	}

	envRef, err := o.storeObjectLocked("env", fmt.Appendf(nil, "[[\"REHEARSAL_STAGE\",%q]]\n", o.cfg.stageDir))
	if err != nil {
		return err
	}
	stdinRef, err := o.storeObjectLocked("stdin", []byte("{\"rehearsal\":\"stdin\"}\n"))
	if err != nil {
		return err
	}
	emptyStreamRef, err := o.storeObjectLocked("stream", nil)
	if err != nil {
		return err
	}

	for i, h := range req.Hooks {
		hBegin := o.nextTickLocked()
		hEnd := o.nextTickLocked()
		var inv *privateInvocation
		if h.Dispatched {
			exitCode := uint64(0)
			if h.Exit != nil {
				exitCode = *h.Exit
			}
			inv = &privateInvocation{
				Proc:   o.testProc,
				Entry:  o.orig.Recipe,
				Args:   o.orig.Filter,
				Env:    envRef,
				Stdin:  stdinRef,
				Wait:   privateWait{Exit: &exitCode},
				Stdout: emptyStreamRef,
				Stderr: emptyStreamRef,
			}
		}
		matcher := normalizeOptText(h.Matcher)
		trigger := normalizeOptText(h.Trigger)
		rec := privateHookRecord{
			Key:        key,
			Ordinal:    uint64(i + 1),
			Plugin:     h.Plugin,
			Event:      h.Event,
			Matcher:    matcher,
			Trigger:    trigger,
			Disabled:   h.Disabled,
			Dispatched: h.Dispatched,
			Form:       h.Form,
			Span:       privateSpan{Begin: hBegin, End: hEnd},
			Invocation: inv,
		}
		if err := writeJSONLine(o.hooksOut, &rec); err != nil {
			return err
		}
	}

	if err := o.captureStateAndEffectsLocked(ctx, key, slot, req); err != nil {
		return err
	}

	stepEnd := o.nextTickLocked()
	opName := req.Operation
	if opName == "" {
		opName = req.Step
	}
	cwd := req.Cwd
	if cwd == "" {
		cwd = step.Cwd
	}
	wait := privateWait{Exit: req.Exit, Signal: req.Signal}
	if wait.Exit == nil && wait.Signal == nil {
		wait.Exit = new(uint64(0))
	}
	opRec := privateOperationRecord{
		Key:       key,
		Step:      req.Step,
		Ordinal:   1,
		Operation: opName,
		Cwd:       cwd,
		Span:      privateSpan{Begin: step.Begin, End: stepEnd},
		Invocation: &privateInvocation{
			Proc:   o.testProc,
			Entry:  o.orig.Recipe,
			Args:   o.orig.Filter,
			Env:    envRef,
			Stdin:  stdinRef,
			Wait:   wait,
			Stdout: emptyStreamRef,
			Stderr: emptyStreamRef,
		},
	}
	return writeJSONLine(o.opsOut, &opRec)
}

func (o *hostObserver) handleSlotEndLocked(req fenceRequest) error {
	k := slotMapKey{req.Case, req.Branch, req.Slot}
	slot, ok := o.activeSlots[k]
	if !ok {
		return errors.New("slot_end for closed slot")
	}
	delete(o.activeSlots, k)
	endTick := o.nextTickLocked()
	rec := privateSlotRecord{
		Case:    slot.Case,
		Branch:  slot.Branch,
		Slot:    slot.Slot,
		Purpose: slot.Purpose,
		Root:    slot.RootID,
		Ports:   slot.Ports,
		Epoch:   slot.Epoch,
		Begin:   slot.Begin,
		End:     endTick,
	}
	return writeJSONLine(o.slotsOut, &rec)
}

func (o *hostObserver) captureAndWriteImageLocked(key privateKey, phase, role, absPath string) error {
	rel, err := stageRelative(o.cfg.stageDir, absPath)
	if err != nil {
		return err
	}
	imgRef, entrySt, targetSt, rawLink, data, err := inspectStagePath(o.stageFD, rel)
	if err != nil {
		return fmt.Errorf("inspect %s (%s): %w", role, rel, err)
	}
	var content *privateObjectRef
	if imgRef.Kind == "regular" && len(data) > 0 && len(data) <= privateMaxObjectBytes && role != "manifest" && role != "events" {
		ref, err := o.storeObjectLocked("fixture-file", data)
		if err != nil {
			return err
		}
		content = &ref
	}
	rec := privateImageRecord{
		Key:     key,
		Phase:   phase,
		Role:    role,
		Index:   0,
		Image:   imgRef,
		Entry:   entrySt,
		Target:  targetSt,
		RawLink: rawLink,
		Content: content,
	}
	return writeJSONLine(o.imagesOut, &rec)
}

func (o *hostObserver) captureStateAndEffectsLocked(ctx context.Context, key privateKey, slot *activeSlotState, req fenceRequest) error {
	liveProcs, err := o.readUnitProcsLocked()
	if err != nil {
		return err
	}

	listener := req.Listener
	if listener == "" {
		listener = "none"
	}

	homePath := slot.HomePath
	mainSlot := o.activeSlots[slotMapKey{key.Case, key.Branch, "main"}]
	if mainSlot == nil {
		mainSlot = o.lastMainSlot[cycleKey{key.Case, key.Branch}]
	}
	if slot.Purpose == "forced-old" && listener == "go" && mainSlot != nil {
		homePath = mainSlot.HomePath
	}

	homeRel, err := stageRelative(o.cfg.stageDir, homePath)
	if err != nil {
		return err
	}
	stateRel := path.Join(homeRel, ".claude", "model-gateway")
	markerImg, _, _, _, _, err := inspectStagePath(o.stageFD, path.Join(stateRel, "intentionally-stopped.json"))
	if err != nil {
		return err
	}
	markerPresent := markerImg.Kind != "absent"

	stateRels := []string{stateRel}
	if mainSlot != nil && mainSlot.HomePath != homePath {
		if mainHomeRel, merr := stageRelative(o.cfg.stageDir, mainSlot.HomePath); merr == nil {
			stateRels = append(stateRels, path.Join(mainHomeRel, ".claude", "model-gateway"))
		}
	}

	jState, jDirID, manRef, err := o.readLatestJournalLocked(stateRel)
	if err != nil {
		return err
	}
	if listener == "go" && jState == nil && len(stateRels) > 1 {
		jState, jDirID, manRef, err = o.readLatestJournalLocked(stateRels[1])
		if err != nil {
			return err
		}
	}

	var ownerProc, primaryProc, listenerOwner *privateProc
	var healthRec *privateHealthRecord
	if listener == "go" {
		probeSlot := slot
		if slot.Purpose == "forced-old" && mainSlot != nil {
			probeSlot = mainSlot
		}
		healthPort, bodyBytes, gen, err := o.probeUnitHealthLocked(ctx, probeSlot, req.HealthPort)
		if err != nil {
			return fmt.Errorf("probe go /healthz: %w", err)
		}
		if !uuidV4(gen) {
			return fmt.Errorf("probe go /healthz: missing or invalid generation %q on port %d", gen, healthPort)
		}
		healthRef, err := o.storeObjectLocked("health", bodyBytes)
		if err != nil {
			return err
		}
		owner, err := o.resolveOwnerProcLocked(stateRels, gen, liveProcs)
		if err != nil {
			return fmt.Errorf("resolve go owner proc: %w", err)
		}
		liveProcs = ensureLiveProc(liveProcs, owner)
		ownerProc = &owner
		primaryProc = &owner
		listenerOwner = &owner
		healthRec = &privateHealthRecord{
			Sample:     o.nextTickLocked(),
			Owner:      owner,
			Port:       healthPort,
			Generation: gen,
			Body:       healthRef,
		}
		if jState != nil {
			if !strings.HasSuffix(jState.Entry, "/"+gen) {
				jState.Entry = jState.Entry + "/" + gen
			}
			jState.OwnerPresent = true
			jState.ClaimFree = false
		}
	}

	stateRec := privateStateRecord{
		Key:              key,
		Phase:            "after",
		Listener:         listener,
		Live:             liveProcs,
		Owner:            ownerProc,
		Primary:          primaryProc,
		ListenerOwner:    listenerOwner,
		Health:           healthRec,
		Marker:           markerPresent,
		Journal:          jState,
		UpstreamRequests: req.UpstreamRequests,
	}
	if err := writeJSONLine(o.statesOut, &stateRec); err != nil {
		return err
	}

	effRec := privateEffectRecord{
		Key:     key,
		Ordinal: 1,
		At:      o.nextTickLocked(),
		Kind:    "admit",
		Target:  0,
		Subject: &o.testProc,
	}
	if jDirID != nil && manRef != nil {
		effRec.Kind = "sync"
		effRec.Object = jDirID
		effRec.Data = manRef
	}
	return writeJSONLine(o.effectsOut, &effRec)
}

func (o *hostObserver) readUnitProcsLocked() ([]privateProc, error) {
	procsFile := filepath.Join(observerCgroupRoot, strings.TrimPrefix(o.cgroupRel, "/"), "cgroup.procs")
	raw, err := os.ReadFile(procsFile)
	if err != nil {
		return nil, fmt.Errorf("read cgroup.procs: %w", err)
	}
	out := make([]privateProc, 0)
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		pid, err := strconv.Atoi(line)
		if err != nil || pid <= 0 {
			continue
		}
		birth, err := readProcBirthTicks(pid)
		if err != nil {
			continue
		}
		execDigest, err := hashProcExe(pid)
		if err != nil {
			continue
		}
		out = append(out, privateProc{PID: uint64(pid), Birth: birth, Exec: execDigest})
	}
	return out, nil
}

func (o *hostObserver) readLatestJournalLocked(stateRel string) (*privateJournalRecord, *privateNodeID, *privateObjectRef, error) {
	migRel := path.Join(stateRel, "migration")
	migFD, ok, err := openRelDirIfExists(o.stageFD, migRel)
	if err != nil || !ok {
		return nil, nil, nil, err
	}
	defer func() { _ = unix.Close(migFD) }()

	listFD, err := openat(migFD, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	list := os.NewFile(uintptr(listFD), "migration")
	names, err := list.Readdirnames(-1)
	_ = list.Close()
	if err != nil {
		return nil, nil, nil, err
	}

	var latestName string
	for _, name := range names {
		if strings.HasPrefix(name, ".") {
			continue
		}
		if latestName == "" || name > latestName {
			latestName = name
		}
	}
	if latestName == "" {
		return nil, nil, nil, nil
	}

	jFD, ok, err := openRelDirIfExists(migFD, latestName)
	if err != nil || !ok {
		return nil, nil, nil, err
	}
	defer func() { _ = unix.Close(jFD) }()
	var jSt unix.Stat_t
	if err := unix.Fstat(jFD, &jSt); err != nil {
		return nil, nil, nil, err
	}
	jNodeID := privateNodeID{Dev: uint64(jSt.Dev), Ino: jSt.Ino}

	manData, err := readRegularAtLimit(jFD, "manifest.json", privateMaxObjectBytes)
	if err != nil {
		return nil, nil, nil, nil
	}
	evData, err := readRegularAtLimit(jFD, "events.jsonl", privateMaxObjectBytes)
	if err != nil {
		return nil, nil, nil, nil
	}
	evCount := uint64(bytes.Count(evData, []byte{'\n'}))
	if evCount == 0 {
		return nil, nil, nil, nil
	}

	var manifest struct {
		EndState string `json:"endState"`
	}
	if err := json.Unmarshal(bytes.TrimSuffix(manData, []byte{'\n'}), &manifest); err != nil {
		return nil, nil, nil, err
	}
	endState := "keep-stopped"
	if manifest.EndState == "start" {
		endState = "started"
	}

	committed, rolledBack, startGen, pendingGen := summarizeJournalEvents(evData)
	manRef, err := o.storeObjectLocked("manifest", manData)
	if err != nil {
		return nil, nil, nil, err
	}
	evRef, err := o.storeObjectLocked("events", evData)
	if err != nil {
		return nil, nil, nil, err
	}

	entry := latestName
	if startGen != "" {
		entry = latestName + "/" + startGen
	}
	jRec := &privateJournalRecord{
		Root:         jNodeID,
		Entry:        entry,
		Manifest:     manRef,
		Events:       evRef,
		EventCount:   evCount,
		EndState:     endState,
		Pending:      pendingGen,
		Committed:    committed,
		RolledBack:   rolledBack,
		ClaimFree:    true,
		OwnerPresent: false,
	}
	return jRec, &jNodeID, &manRef, nil
}

func summarizeJournalEvents(evData []byte) (committed, rolledBack bool, startGen string, pendingGen *string) {
	var openStart string
	for line := range bytes.SplitSeq(bytes.TrimSuffix(evData, []byte{'\n'}), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var ev struct {
			Action     string  `json:"action"`
			Op         string  `json:"op"`
			Generation *string `json:"generation"`
		}
		if err := json.Unmarshal(line, &ev); err != nil {
			continue
		}
		switch {
		case ev.Action == "intent" && ev.Op == "start" && ev.Generation != nil:
			openStart = *ev.Generation
			startGen = *ev.Generation
		case ev.Action == "done" && ev.Op == "start":
			openStart = ""
			if ev.Generation != nil {
				startGen = *ev.Generation
			}
		case ev.Action == "done" && ev.Op == "commit":
			committed = true
		case ev.Action == "done" && ev.Op == "rolled-back":
			rolledBack = true
		}
	}
	if openStart != "" {
		pendingGen = &openStart
	}
	return committed, rolledBack, startGen, pendingGen
}

func (o *hostObserver) probeUnitHealthLocked(ctx context.Context, slot *activeSlotState, hintPort uint16) (uint64, []byte, string, error) {
	ports := make([]uint64, 0, len(slot.Ports))
	if hintPort >= 1024 {
		ports = append(ports, uint64(hintPort))
	}
	for _, p := range slot.Ports {
		if p != uint64(hintPort) {
			ports = append(ports, p)
		}
	}
	nsFile, err := os.Open(fmt.Sprintf("/proc/%d/ns/net", o.testProc.PID))
	if err != nil {
		return 0, nil, "", err
	}
	defer func() { _ = nsFile.Close() }()

	var lastErr error
	for _, port := range ports {
		for range observeHealthRetries {
			body, gen, derr := fetchHealthInNetns(ctx, int(nsFile.Fd()), uint16(port))
			if derr == nil {
				if !uuidV4(gen) {
					derr = fmt.Errorf("missing or invalid generation %q on port %d", gen, port)
				} else {
					return port, body, gen, nil
				}
			}
			lastErr = derr
			time.Sleep(50 * time.Millisecond)
		}
	}
	return 0, nil, "", lastErr
}

func fetchHealthInNetns(ctx context.Context, netnsFD int, port uint16) ([]byte, string, error) {
	conn, err := observerHealthDial(ctx, netnsFD, port)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = conn.Close() }()

	transport := &http.Transport{
		DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
			return conn, nil
		},
		DisableKeepAlives: true,
	}
	client := &http.Client{Transport: transport, Timeout: observeStepDialTimeout}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))+"/healthz", nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, privateMaxObjectBytes+1))
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode != http.StatusOK || len(raw) > privateMaxObjectBytes {
		return nil, "", fmt.Errorf("unexpected health status %d", resp.StatusCode)
	}
	return parseHealthBodyAndGeneration(raw)
}

func parseHealthBodyAndGeneration(raw []byte) ([]byte, string, error) {
	compact := jsontext.Value(bytes.TrimSpace(raw)).Clone()
	if err := compact.Compact(); err != nil {
		return nil, "", fmt.Errorf("compact health body: %w", err)
	}
	var doc map[string]jsontext.Value
	if err := jsonUnmarshalObject(compact, &doc); err != nil {
		return nil, "", err
	}
	var gen string
	for _, key := range []string{"generation", "supervisorGeneration"} {
		if rawGen, ok := doc[key]; ok {
			if g, gerr := privateBoundedText(rawGen); gerr == nil && g != "" {
				gen = g
				break
			}
		}
	}
	return append([]byte(compact), '\n'), gen, nil
}

func dialInNetns(ctx context.Context, netnsFD int, port uint16) (net.Conn, error) {
	type res struct {
		conn net.Conn
		err  error
	}
	ch := make(chan res, 1)
	go func() {
		runtime.LockOSThread()
		origFD, err := unix.Open("/proc/self/ns/net", unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			runtime.UnlockOSThread()
			ch <- res{err: err}
			return
		}
		defer func() { _ = unix.Close(origFD) }()

		if err := unix.Setns(netnsFD, unix.CLONE_NEWNET); err != nil {
			runtime.UnlockOSThread()
			ch <- res{err: err}
			return
		}
		conn, derr := (&net.Dialer{Timeout: observeStepDialTimeout}).DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))))
		if err := unix.Setns(origFD, unix.CLONE_NEWNET); err == nil {
			runtime.UnlockOSThread()
		}
		ch <- res{conn: conn, err: derr}
	}()
	r := <-ch
	return r.conn, r.err
}

func (o *hostObserver) resolveOwnerProcLocked(stateRels []string, gen string, live []privateProc) (privateProc, error) {
	liveByPID := make(map[uint64]privateProc, len(live))
	for _, p := range live {
		liveByPID[p.PID] = p
	}
	for _, stateRel := range stateRels {
		for _, name := range []string{"guardian.pid.json", "shim.pid.json"} {
			rel := path.Join(stateRel, name)
			data, err := readStageRegular(o.stageFD, rel, 64<<10)
			if err != nil {
				continue
			}
			var rec struct {
				PID        int    `json:"pid"`
				Generation string `json:"generation"`
			}
			if err := json.Unmarshal(data, &rec); err != nil || rec.PID <= 0 {
				continue
			}
			if gen != "" && rec.Generation != "" && rec.Generation != gen {
				continue
			}
			liveProc, inUnit := liveByPID[uint64(rec.PID)]
			if !inUnit {
				continue
			}
			var pst unix.Stat_t
			if err := unix.Stat(fmt.Sprintf("/proc/%d", rec.PID), &pst); err != nil || pst.Uid != o.cfg.serviceUID {
				continue
			}
			cgPath, err := readProcCgroup(rec.PID)
			if err != nil || !strings.HasSuffix(cgPath, "/"+o.unitService) {
				continue
			}
			g := gen
			if g == "" {
				g = rec.Generation
			}
			liveProc.Generation = &g
			return liveProc, nil
		}
	}
	if len(live) == 0 {
		return privateProc{}, errors.New("no live owner process found")
	}
	chosen := live[0]
	for _, p := range live {
		if p.Exec != o.orig.Test {
			chosen = p
			break
		}
	}
	if gen != "" {
		chosen.Generation = &gen
	}
	return chosen, nil
}

func ensureLiveProc(live []privateProc, owner privateProc) []privateProc {
	out := make([]privateProc, 0, len(live)+1)
	found := false
	for _, p := range live {
		if p.PID == owner.PID && p.Birth == owner.Birth {
			out = append(out, owner)
			found = true
			continue
		}
		out = append(out, p)
	}
	if !found {
		out = append(out, owner)
	}
	return out
}

func (o *hostObserver) storeObjectLocked(kind string, data []byte) (privateObjectRef, error) {
	if len(data) > privateMaxObjectBytes {
		return privateObjectRef{}, errors.New("object exceeds maximum size")
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	size := uint64(len(data))
	if existing, ok := o.objects[digest]; ok {
		if existing.kind != kind || existing.size != size {
			return privateObjectRef{}, fmt.Errorf("object digest %s kind conflict (%s vs %s)", digest, existing.kind, kind)
		}
		return privateObjectRef{Kind: kind, Digest: digest, Size: size}, nil
	}
	if len(o.objects) >= privateMaxObjects || o.totalBlobs+size > privateMaxTotalBlobs {
		return privateObjectRef{}, errors.New("object store ceiling exceeded")
	}
	fd, err := openat(o.objectsFD, digest, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return privateObjectRef{}, fmt.Errorf("create object %s: %w", digest, err)
	}
	err = unix.Fchmod(fd, 0o600)
	if err == nil {
		err = writeAll(fd, data)
	}
	if err == nil {
		_, err = privateRetry(func() (int, error) { return 0, unix.Fsync(fd) })
	}
	if cerr := unix.Close(fd); err == nil {
		err = cerr
	}
	if err != nil {
		return privateObjectRef{}, fmt.Errorf("write object %s: %w", digest, err)
	}
	o.objects[digest] = objectMeta{kind: kind, size: size}
	o.objectNames = append(o.objectNames, digest)
	o.totalBlobs += size
	return privateObjectRef{Kind: kind, Digest: digest, Size: size}, nil
}

func (o *hostObserver) writeOriginalFile() error {
	raw := fmt.Appendf(nil,
		`{"schema":%d,"revision":%q,"sourceCommit":%q,"sourceTree":%q,"pluginTree":%q,"runner":%q,"os":%q,`+
			`"runId":%d,"attempt":%d,"measuredAt":%q,"go":%q,"node":%q,"ajv":%q,"stage":{"dev":%d,"ino":%d},`+
			`"recipe":%q,"test":%q,"transport":%q,"filter":%q,"uid":%d}`+"\n",
		o.orig.Schema, o.orig.Revision, o.orig.SourceCommit, o.orig.SourceTree, o.orig.PluginTree,
		o.orig.Runner, o.orig.OS, o.orig.RunID, o.orig.Attempt, o.orig.MeasuredAt,
		o.orig.Go, o.orig.Node, o.orig.Ajv, o.orig.StageDev, o.orig.StageIno,
		o.orig.Recipe, o.orig.Test, o.orig.Transport, o.orig.Filter, o.orig.UID,
	)
	return writePrivateFileAt(o.obsFD, privateOriginalName, raw)
}

func (o *hostObserver) writeProjectionFile(begin, end uint64, sourceDigest, filteredDigest string, rows uint64) error {
	rec := privateProjectionRecord{
		Schema:   1,
		Test:     o.testProc,
		Span:     privateSpan{Begin: begin, End: end},
		Source:   sourceDigest,
		Filtered: filteredDigest,
		Rows:     rows,
		Loss:     0,
	}
	encoded, err := json.Marshal(&rec)
	if err != nil {
		return err
	}
	return writePrivateFileAt(o.obsFD, privateProjectionName, append(encoded, '\n'))
}

func (o *hostObserver) writeContainmentFile(preReturn uint64) error {
	rec := privateContainmentRecord{
		Schema:            1,
		Unit:              o.unitService,
		UID:               uint64(o.cfg.serviceUID),
		Cgroup:            o.cgroupID,
		Netns:             o.netnsID,
		Initial:           o.initialTick,
		PreReturn:         preReturn,
		Interfaces:        o.interfaces,
		InitialFixture:    []privateProc{},
		Detached:          o.detachedProc,
		DetachedAt:        o.detachedTick,
		DetachedCgroup:    o.cgroupID,
		FinalFixture:      []privateProc{},
		FinalPorts:        []uint64{},
		UnexpectedSignals: 0,
		OutsideChanges:    0,
		Loss:              0,
		EgressDenied:      slices.Equal(o.interfaces, []string{"lo"}),
	}
	encoded, err := json.Marshal(&rec)
	if err != nil {
		return err
	}
	return writePrivateFileAt(o.obsFD, privateContainmentName, append(encoded, '\n'))
}

func (o *hostObserver) transferCustody() error {
	if os.Geteuid() != 0 {
		return nil
	}
	uid, gid := int(o.cfg.serviceUID), int(o.cfg.serviceGID)
	for _, digest := range o.objectNames {
		if err := unix.Fchownat(o.objectsFD, digest, uid, gid, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return fmt.Errorf("chown object %s: %w", digest, err)
		}
	}
	if err := unix.Fchown(o.objectsFD, uid, gid); err != nil {
		return fmt.Errorf("chown objects dir: %w", err)
	}
	for _, name := range []string{
		privateOriginalName, privateSlotsName, privateOperationsName, privateImagesName,
		privateHooksName, privateEffectsName, privateStatesName, privateContainmentName, privateProjectionName,
	} {
		if err := unix.Fchownat(o.obsFD, name, uid, gid, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return fmt.Errorf("chown %s: %w", name, err)
		}
	}
	if err := unix.Fchown(o.obsFD, uid, gid); err != nil {
		return fmt.Errorf("chown obs dir: %w", err)
	}
	return nil
}

func (o *hostObserver) invokeVerify(ctx context.Context, filteredDigest string, stdout, stderr io.Writer) error {
	workspace := os.Getenv("GITHUB_WORKSPACE")
	if !cleanAbsolute(workspace) {
		return errors.New("GITHUB_WORKSPACE is not set")
	}
	dupObs, err := unix.FcntlInt(uintptr(o.obsFD), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		return fmt.Errorf("dup observation dirfd: %w", err)
	}
	obsFile := os.NewFile(uintptr(dupObs), "observation")
	defer func() { _ = obsFile.Close() }()

	oracleR, oracleW, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("create oracle pipe: %w", err)
	}
	defer func() { _ = oracleR.Close() }()
	if os.Geteuid() == 0 {
		if err := unix.Fchown(int(oracleR.Fd()), int(o.cfg.serviceUID), int(o.cfg.serviceGID)); err != nil {
			_ = oracleW.Close()
			return fmt.Errorf("chown oracle pipe: %w", err)
		}
	}

	payload := privateOraclePayload{
		Schema:               1,
		RunID:                o.orig.RunID,
		Attempt:              o.orig.Attempt,
		StageDev:             o.orig.StageDev,
		StageIno:             o.orig.StageIno,
		RecipeDigest:         o.orig.Recipe,
		ObserverUID:          o.cfg.serviceUID,
		ExpectedServiceUID:   o.cfg.serviceUID,
		ExpectedRunner:       o.orig.Runner,
		ExpectedOS:           o.orig.OS,
		ExpectedGo:           o.orig.Go,
		ExpectedNode:         o.orig.Node,
		ExpectedAjv:          o.orig.Ajv,
		ExpectedSourceCommit: o.orig.SourceCommit,
		ExpectedSourceTree:   o.orig.SourceTree,
		ExpectedPluginTree:   o.orig.PluginTree,
		ExpectedPackage:      rehearsalPackage,
		ExpectedUnit:         o.unitService,
		ExpectedFilterDigest: filteredDigest,
		MinProjectionRows:    uint64(goTestRows),
	}
	encoded, err := json.Marshal(&payload)
	if err != nil {
		_ = oracleW.Close()
		return err
	}
	encoded = append(encoded, '\n')
	if _, err := oracleW.Write(encoded); err != nil {
		_ = oracleW.Close()
		return fmt.Errorf("write oracle pipe: %w", err)
	}
	_ = oracleW.Close()

	verifyHome, err := os.MkdirTemp(filepath.Dir(o.cfg.obsDir), "mg-verify-home.")
	if err != nil {
		return fmt.Errorf("create isolated verify home: %w", err)
	}
	defer func() { _ = os.RemoveAll(verifyHome) }()
	if err := os.Chmod(verifyHome, 0o700); err != nil {
		return fmt.Errorf("chmod isolated verify home: %w", err)
	}
	if os.Geteuid() == 0 {
		if err := os.Chown(verifyHome, int(o.cfg.serviceUID), int(o.cfg.serviceGID)); err != nil {
			return fmt.Errorf("chown isolated verify home: %w", err)
		}
	}

	wrapper := filepath.Join(workspace, "hack", "migration-evidence")
	cmd := exec.CommandContext(ctx, wrapper, operationVerify, o.cfg.evidenceDir, o.cfg.revision, o.cfg.stageDir)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.ExtraFiles = []*os.File{obsFile, oracleR}
	tmpDir := os.Getenv("TMPDIR")
	if tmpDir == "" {
		tmpDir = "/tmp"
	}
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + verifyHome,
		"TMPDIR=" + tmpDir,
		"GOTOOLCHAIN=local",
		"GOENV=off",
		observerFDEnv + "=3",
		oracleFDEnv + "=4",
	}
	for _, key := range []string{"GOCACHE", "GOMODCACHE", "GOPATH"} {
		if v := os.Getenv(key); v != "" {
			env = append(env, key+"="+v)
		}
	}
	cmd.Env = env
	if os.Geteuid() == 0 {
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Credential: &syscall.Credential{
				Uid: o.cfg.serviceUID,
				Gid: o.cfg.serviceGID,
			},
		}
	}
	if err := cmd.Run(); err != nil {
		oracle := privateOracle{
			ExpectedServiceUID:   payload.ExpectedServiceUID,
			ExpectedRunner:       payload.ExpectedRunner,
			ExpectedOS:           payload.ExpectedOS,
			ExpectedGo:           payload.ExpectedGo,
			ExpectedNode:         payload.ExpectedNode,
			ExpectedAjv:          payload.ExpectedAjv,
			ExpectedSourceCommit: payload.ExpectedSourceCommit,
			ExpectedSourceTree:   payload.ExpectedSourceTree,
			ExpectedPluginTree:   payload.ExpectedPluginTree,
			ExpectedPackage:      payload.ExpectedPackage,
			ExpectedUnit:         payload.ExpectedUnit,
			ExpectedFilterDigest: payload.ExpectedFilterDigest,
			MinProjectionRows:    payload.MinProjectionRows,
		}
		return fmt.Errorf("verify (%w): %s", err, diagnoseVerifyFailure(obsFile, o.cfg, o.orig, oracle))
	}
	return nil
}

func diagnoseVerifyFailure(obsFile *os.File, cfg observeConfig, orig privateOriginal, oracle privateOracle) string {
	source := observationSource{
		root:         obsFile,
		revision:     cfg.revision,
		runID:        orig.RunID,
		attempt:      orig.Attempt,
		stageDev:     orig.StageDev,
		stageIno:     orig.StageIno,
		recipeDigest: orig.Recipe,
		observerUID:  cfg.serviceUID,
	}
	loaded, err := loadPrivateObservation(source, cfg.revision)
	if err != nil {
		return fmt.Sprintf("load observation: %v", err)
	}
	slotIndex, err := indexPrivateSlots(loaded.slots)
	if err != nil {
		return fmt.Sprintf("index slots: %v", err)
	}
	ev, goTestDigest, err := readCandidatesForObserver(cfg.evidenceDir, cfg.revision, cfg.serviceUID)
	if err != nil {
		return fmt.Sprintf("read candidates: %v", err)
	}
	if err := checkPrivateRunnerMetadata(loaded.original, ev.runner[0], oracle); err != nil {
		return fmt.Sprintf("runner metadata: %v", err)
	}
	caseIndex := indexCandidateCases(ev.cases)
	if err := checkPrivateCommands(loaded.original, loaded.operations, slotIndex, caseIndex); err != nil {
		return fmt.Sprintf("commands: %v", err)
	}
	if err := checkPrivateFiles(loaded.original, loaded.images, slotIndex, caseIndex); err != nil {
		return fmt.Sprintf("files: %v", err)
	}
	if err := checkPrivateHooks(loaded.original, loaded.hooks, ev.hooks, slotIndex); err != nil {
		return fmt.Sprintf("hooks: %v", err)
	}
	if err := checkPrivateLifecycle(loaded.original, loaded.effects, loaded.states, loaded.blobs, slotIndex, caseIndex); err != nil {
		return fmt.Sprintf("lifecycle: %v", err)
	}
	if err := checkPrivateContainmentAndProjection(loaded, ev, oracle, goTestDigest); err != nil {
		return fmt.Sprintf("containment/projection: %v", err)
	}
	var obsSt, stageSt unix.Stat_t
	_ = unix.Fstat(int(obsFile.Fd()), &obsSt)
	if sfd, serr := openDirectory(cfg.stageDir); serr == nil {
		_ = unix.Fstat(sfd, &stageSt)
		_ = unix.Close(sfd)
	}
	return fmt.Sprintf("all checks passed (obsUid=%d obsMode=%#o serviceUid=%d stage=%d:%d want %d:%d)",
		obsSt.Uid, uint32(obsSt.Mode)&0o7777, cfg.serviceUID,
		uint64(stageSt.Dev), stageSt.Ino, orig.StageDev, orig.StageIno)
}

func readCandidatesForObserver(evidenceDir, revision string, serviceUID uint32) (*evidence, string, error) {
	if !cleanAbsolute(evidenceDir) || !isGitID(revision) {
		return nil, "", errors.New("invalid evidence path or revision")
	}
	evfd, err := openDirectory(evidenceDir)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = unix.Close(evfd) }()

	var dirSt unix.Stat_t
	if err := unix.Fstat(evfd, &dirSt); err != nil {
		return nil, "", fmt.Errorf("stat evidence dir: %w", err)
	}
	if uint32(dirSt.Mode)&unix.S_IFMT != unix.S_IFDIR || dirSt.Uid != serviceUID || uint32(dirSt.Mode)&0o7777 != 0o700 {
		return nil, "", fmt.Errorf("evidence dir custody mismatch (uid=%d want %d mode=%#o)", dirSt.Uid, serviceUID, uint32(dirSt.Mode)&0o7777)
	}
	if err := listExactDirNames(evfd, candidateFiles[:], privateStatusName); err != nil {
		return nil, "", fmt.Errorf("list candidates: %w", err)
	}

	ev := &evidence{}
	goTestHash := sha256.New()
	for _, name := range candidateFiles {
		if err := readCandidateForObserver(evfd, name, serviceUID, func(n string, line int, data []byte) error {
			if n == goTestFile {
				_, _ = goTestHash.Write(data)
				_, _ = goTestHash.Write([]byte{'\n'})
			}
			return ev.add(n, line, data)
		}); err != nil {
			return nil, "", err
		}
	}
	if err := ev.check(revision); err != nil {
		return nil, "", fmt.Errorf("check candidates: %w", err)
	}
	return ev, hex.EncodeToString(goTestHash.Sum(nil)), nil
}

func readCandidateForObserver(dirfd int, name string, serviceUID uint32, add func(name string, line int, data []byte) error) error {
	fd, st, err := openRegularAt(dirfd, name)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	defer func() { _ = unix.Close(fd) }()

	mode := uint32(st.Mode)
	switch {
	case st.Uid != serviceUID:
		return fmt.Errorf("%s uid=%d want %d", name, st.Uid, serviceUID)
	case uint64(st.Nlink) != 1:
		return fmt.Errorf("%s nlink=%d want 1", name, st.Nlink)
	case mode&0o7777 != 0o600:
		return fmt.Errorf("%s mode=%#o want 0600", name, mode&0o7777)
	}
	return readLines(fd, name, st.Size, add)
}

func writeJSONLine(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = w.Write(append(b, '\n'))
	return err
}

func writePrivateFileAt(dirfd int, name string, data []byte) error {
	fd, err := openat(dirfd, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return fmt.Errorf("create %s: %w", name, err)
	}
	err = unix.Fchmod(fd, 0o600)
	if err == nil {
		err = writeAll(fd, data)
	}
	if err == nil {
		_, err = privateRetry(func() (int, error) { return 0, unix.Fsync(fd) })
	}
	if cerr := unix.Close(fd); err == nil {
		err = cerr
	}
	return err
}

func writePrivateEvidenceFile(dirfd int, name string, data []byte, uid, gid uint32) error {
	fd, err := openat(dirfd, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	if os.Geteuid() == 0 {
		err = unix.Fchown(fd, int(uid), int(gid))
	}
	if err == nil {
		err = unix.Fchmod(fd, 0o600)
	}
	if err == nil {
		err = writeAll(fd, data)
	}
	if err == nil {
		_, err = privateRetry(func() (int, error) { return 0, unix.Fsync(fd) })
	}
	if cerr := unix.Close(fd); err == nil {
		err = cerr
	}
	return err
}

func stageRelative(stageDir, p string) (string, error) {
	if !cleanAbsolute(p) {
		return "", fmt.Errorf("path %q is not clean and absolute", p)
	}
	rel, err := filepath.Rel(stageDir, p)
	if err != nil || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("path %q escapes stage", p)
	}
	return rel, nil
}

func statRelDir(baseFD int, rel string) (privateNodeID, error) {
	if rel == "." {
		var st unix.Stat_t
		if err := unix.Fstat(baseFD, &st); err != nil {
			return privateNodeID{}, err
		}
		return privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino}, nil
	}
	cur := baseFD
	closeCur := false
	defer func() {
		if closeCur {
			_ = unix.Close(cur)
		}
	}()
	for comp := range strings.SplitSeq(filepath.ToSlash(rel), "/") {
		if comp == "" || comp == "." {
			continue
		}
		next, err := openat(cur, comp, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if closeCur {
			_ = unix.Close(cur)
		}
		if err != nil {
			return privateNodeID{}, err
		}
		cur = next
		closeCur = true
	}
	var st unix.Stat_t
	if err := unix.Fstat(cur, &st); err != nil {
		return privateNodeID{}, err
	}
	return privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino}, nil
}

func openRelDirIfExists(baseFD int, rel string) (int, bool, error) {
	cur := baseFD
	closeCur := false
	for comp := range strings.SplitSeq(filepath.ToSlash(rel), "/") {
		if comp == "" || comp == "." {
			continue
		}
		next, err := openat(cur, comp, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if closeCur {
			_ = unix.Close(cur)
		}
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) {
			return -1, false, nil
		}
		if err != nil {
			return -1, false, err
		}
		cur = next
		closeCur = true
	}
	if !closeCur {
		dup, err := unix.FcntlInt(uintptr(cur), unix.F_DUPFD_CLOEXEC, 3)
		return dup, err == nil, err
	}
	return cur, true, nil
}

func readStageRegular(stageFD int, rel string, limit int) ([]byte, error) {
	dirRel, file := path.Split(filepath.ToSlash(rel))
	dirRel = strings.TrimSuffix(dirRel, "/")
	if dirRel == "" {
		dirRel = "."
	}
	dirFD, ok, err := openRelDirIfExists(stageFD, dirRel)
	if err != nil || !ok {
		return nil, errors.New("parent directory not found")
	}
	defer func() { _ = unix.Close(dirFD) }()
	return readRegularAtLimit(dirFD, file, limit)
}

func readRegularAtLimit(dirFD int, name string, limit int) ([]byte, error) {
	fd, st, err := openRegularAt(dirFD, name)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { _ = f.Close() }()
	if st.Size < 0 || st.Size > int64(limit) {
		return nil, errors.New("file exceeds size bound")
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, errors.New("file grew past size bound")
	}
	return data, nil
}

func hashRegularAt(dirFD int, name string, limit int64) (string, uint64, error) {
	fd, st, err := openRegularAt(dirFD, name)
	if err != nil {
		return "", 0, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { _ = f.Close() }()
	if st.Size < 0 || st.Size > limit {
		return "", 0, errors.New("file exceeds size bound")
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, limit+1))
	if err != nil {
		return "", 0, err
	}
	if n > limit {
		return "", 0, errors.New("file grew past size bound")
	}
	return hex.EncodeToString(h.Sum(nil)), uint64(n), nil
}

func inspectStagePath(stageFD int, rel string) (privateImageRef, *privateStat, *privateStat, *string, []byte, error) {
	dirRel, name := path.Split(filepath.ToSlash(rel))
	dirRel = strings.TrimSuffix(dirRel, "/")
	if dirRel == "" {
		dirRel = "."
	}
	dirFD, ok, err := openRelDirIfExists(stageFD, dirRel)
	if err != nil {
		return privateImageRef{}, nil, nil, nil, nil, err
	}
	if !ok {
		return privateImageRef{Kind: "absent"}, nil, nil, nil, nil, nil
	}
	defer func() { _ = unix.Close(dirFD) }()

	var lst unix.Stat_t
	if err := unix.Fstatat(dirFD, name, &lst, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return privateImageRef{Kind: "absent"}, nil, nil, nil, nil, nil
		}
		return privateImageRef{}, nil, nil, nil, nil, err
	}
	entryStat := toPrivateStat(&lst)
	switch uint32(lst.Mode) & unix.S_IFMT {
	case unix.S_IFREG:
		fd, st, err := openRegularAt(dirFD, name)
		if err != nil {
			return privateImageRef{}, nil, nil, nil, nil, err
		}
		defer func() { _ = unix.Close(fd) }()
		targetStat := toPrivateStat(&st)
		digest, data, err := hashAndMaybeRead(fd, st.Size)
		if err != nil {
			return privateImageRef{}, nil, nil, nil, nil, err
		}
		mode := uint64(st.Mode) & 0o777
		return privateImageRef{Kind: "regular", Mode: mode, SHA256: &digest}, entryStat, targetStat, nil, data, nil
	case unix.S_IFLNK:
		buf := make([]byte, 4096)
		n, err := unix.Readlinkat(dirFD, name, buf)
		if err != nil || n == 0 || n >= len(buf) {
			return privateImageRef{}, nil, nil, nil, nil, errors.New("invalid symlink target")
		}
		rawLink := string(buf[:n])
		link := rawLink
		if path.IsAbs(link) {
			link = path.Base(link)
		} else {
			link = path.Clean(link)
		}
		return privateImageRef{Kind: "symlink", Mode: uint64(lst.Mode) & 0o777, Link: &link}, entryStat, nil, &rawLink, nil, nil
	default:
		return privateImageRef{}, nil, nil, nil, nil, fmt.Errorf("unexpected file type %#o", lst.Mode&unix.S_IFMT)
	}
}

func hashAndMaybeRead(fd int, size int64) (string, []byte, error) {
	if size < 0 || size > observeMaxBinaryFile {
		return "", nil, errors.New("file exceeds max binary size")
	}
	h := sha256.New()
	var buf bytes.Buffer
	chunk := make([]byte, readChunk)
	var total int64
	for {
		n, err := unix.Read(fd, chunk)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return "", nil, err
		}
		if n == 0 {
			break
		}
		total += int64(n)
		if total > observeMaxBinaryFile {
			return "", nil, errors.New("file grew past limit")
		}
		_, _ = h.Write(chunk[:n])
		if total <= privateMaxObjectBytes {
			buf.Write(chunk[:n])
		}
	}
	var data []byte
	if total <= privateMaxObjectBytes {
		data = buf.Bytes()
	}
	return hex.EncodeToString(h.Sum(nil)), data, nil
}

func toPrivateStat(st *unix.Stat_t) *privateStat {
	return &privateStat{
		ID:       privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino},
		Mode:     uint64(st.Mode),
		UID:      uint64(st.Uid),
		Nlink:    uint64(st.Nlink),
		MtimeSec: st.Mtim.Sec,
		MtimeNS:  uint64(st.Mtim.Nsec),
		CtimeSec: st.Ctim.Sec,
		CtimeNS:  uint64(st.Ctim.Nsec),
	}
}

func sha256StringHex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func readProcCgroup(pid int) (string, error) {
	data, err := readProcEntry(pid, "cgroup")
	if err != nil {
		return "", err
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		if after, ok := strings.CutPrefix(line, "0::"); ok {
			return strings.TrimSpace(after), nil
		}
	}
	return "", errors.New("no unified cgroup entry")
}

func readProcBirthTicks(pid int) (uint64, error) {
	data, err := readProcEntry(pid, "stat")
	if err != nil {
		return 0, err
	}
	_, after, ok := strings.CutLast(string(data), ")")
	if !ok {
		return 0, errors.New("malformed proc stat")
	}
	fields := strings.Fields(after)
	if len(fields) < 20 {
		return 0, errors.New("short proc stat")
	}
	return strconv.ParseUint(fields[19], 10, 64)
}

func hashProcExe(pid int) (string, error) {
	fd, err := unix.Open(fmt.Sprintf("/proc/%d/exe", pid), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", err
	}
	f := os.NewFile(uintptr(fd), "exe")
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, observeMaxBinaryFile+1))
	if err != nil {
		return "", err
	}
	if n > observeMaxBinaryFile {
		return "", errors.New("executable exceeds size bound")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func normalizeOptText(s *string) *string {
	if s == nil || *s == "" {
		return nil
	}
	return s
}

func inspectUnitInterfaces(ctx context.Context, pid int) ([]string, error) {
	cmd := exec.CommandContext(ctx, "nsenter", "--net="+fmt.Sprintf("/proc/%d/ns/net", pid), "ip", "-o", "link", "show")
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	var ifaces []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		if line == "" {
			continue
		}
		_, rest, ok := strings.Cut(line, ": ")
		if !ok {
			continue
		}
		name, _, ok := strings.Cut(rest, ":")
		if !ok {
			continue
		}
		name, _, _ = strings.Cut(name, "@")
		ifaces = append(ifaces, strings.TrimSpace(name))
	}
	return ifaces, nil
}
