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
	"os/user"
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
	// One path policy, launchPath, for every explicit path, applied before any filesystem work or collection.
	for _, p := range []string{cfg.obsDir, cfg.evidenceDir, cfg.stageDir, cfg.uploadDir, cfg.goBin, cfg.nodeBin} {
		if !launchPath(p) {
			return observeConfig{}, newObserveRefusal("launch", errors.New("observe directory or tool path is not clean and absolute, or holds a space or control byte"))
		}
	}
	if !isGitID(cfg.revision) {
		return observeConfig{}, errors.New("observe revision is not a full lowercase commit ID")
	}
	if uid64 > uint64(^uint32(0)) || gid64 > uint64(^uint32(0)) {
		return observeConfig{}, newObserveRefusal("launch", errors.New("service uid or gid out of range"))
	}
	id, err := launchSyntax(cfg.unit, cfg.serviceUser, uint32(uid64), uint32(gid64))
	if err != nil {
		return observeConfig{}, err
	}
	cfg.unit = strings.TrimSuffix(id.Unit, ".service")
	cfg.serviceUID = id.UID
	cfg.serviceGID = id.GID
	return cfg, nil
}

func runObserve(args []string, stderr io.Writer) int {
	return runObserveOutput(args, os.Stdout, stderr)
}

// runObserveOutput runs the observe command with stdout and stderr as its only public output. A refusal writes
// exactly its fixed class line to stderr and nothing else: an invalid request is a launch refusal with the syntax
// status, and every later refusal has the refused status.
func runObserveOutput(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseObserveConfig(args)
	if err != nil {
		_, _ = io.WriteString(stderr, observeRefusalLine("launch"))
		return statusSyntax
	}
	if err := executeObserve(context.Background(), cfg, stdout, stderr); err != nil {
		// Every refusal executeObserve returns carries its class; an unclassified failure there is host file work.
		class, ok := observeRefusalOf(err)
		if !ok {
			class = "path"
		}
		_, _ = io.WriteString(stderr, observeRefusalLine(class))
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
	// Epoch is the raw epoch member: present (null included) or absent. A slot frame must carry a number; a step frame
	// must not carry the member at all.
	Epoch jsontext.Value `json:"epoch,omitzero"`
}

type fenceResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitzero"`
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
	// errMu guards observerErr, the first refusal. It is a lock of its own, never held across other work, so a
	// refusal is recorded at once even while a frame holds mu.
	errMu       sync.Mutex
	observerErr error
	// ledger is the strict fence state machine every admitted frame passes before it changes anything.
	ledger *fenceLedger
	// bindMu guards the binding: cgroupRel is written under it once, before bound is closed, and read by peers only
	// after their wait on it. bound is closed once the unit's cgroup is published or the binding is fenced; bindFailed
	// is the fence: once set, no cgroup is published, while one published before it is kept. A peer waits for the
	// binding before its admission. bindMu is never held across other work, so the socket's seal fences the binding at
	// once even while a frame holds mu.
	bindMu     sync.Mutex
	bound      chan struct{}
	bindFailed bool
	// staged holds the private stream lines of the frame being applied; they are written only once the whole frame was
	// admitted, and dropped when it is refused.
	staged []stagedLine
	// streamFault is set when writing a frame's lines failed: the whole observation is refused from then on, and no
	// later frame is applied.
	streamFault error
	// commitLive, set under mu before the socket serves, is the socket server's final commit decision for a frame,
	// serialized with its stop; without a served socket the frame's context alone decides.
	commitLive func(context.Context) bool
}

// stagedLine is one private stream line waiting for its frame's admission.
type stagedLine struct {
	w    io.Writer
	line []byte
}

// emitLocked stages v as one line of the private stream w.
func (o *hostObserver) emitLocked(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	o.staged = append(o.staged, stagedLine{w: w, line: append(b, '\n')})
	return nil
}

// flushStagedLocked writes the staged lines in order, each in full, and returns cutBack, which cuts every stream it
// wrote to back to its length before the frame; the caller keeps it until its commit decision and calls it when the
// frame does not commit. When a write fails or is short, the streams are cut back at once and the whole observation is
// refused from then on (streamFault): no later frame is applied, and the gate refuses the observation even when the cut
// back failed too. A cut back that fails, or a written stream that cannot be cut back, also refuses the whole
// observation.
func (o *hostObserver) flushStagedLocked() (cutBack func() error, err error) {
	staged := o.staged
	o.staged = nil
	type mark struct {
		f   *os.File
		off int64
	}
	var marks []mark
	// uncut is set once a line went to a stream that is not a file, which cannot be cut back.
	uncut := false
	cut := func() error {
		var err error
		if uncut {
			err = errors.New("a private stream that is not a file cannot be cut back")
		}
		for _, m := range slices.Backward(marks) {
			if terr := m.f.Truncate(m.off); terr != nil {
				err = errors.Join(err, fmt.Errorf("cut a private stream back: %w", terr))
			} else if _, serr := m.f.Seek(m.off, io.SeekStart); serr != nil {
				err = errors.Join(err, fmt.Errorf("cut a private stream back: %w", serr))
			}
		}
		return err
	}
	fail := func(err error) (func() error, error) {
		if cerr := cut(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		o.streamFault = newObserveRefusal("path", fmt.Errorf("write a private stream: %w", err))
		return nil, o.streamFault
	}
	for _, s := range staged {
		f, ok := s.w.(*os.File)
		if ok && !slices.ContainsFunc(marks, func(m mark) bool { return m.f == f }) {
			off, err := f.Seek(0, io.SeekCurrent)
			if err != nil {
				return fail(err)
			}
			marks = append(marks, mark{f: f, off: off})
		}
		uncut = uncut || !ok
		n, err := s.w.Write(s.line)
		if err == nil && n != len(s.line) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return fail(err)
		}
	}
	return func() error {
		if err := cut(); err != nil {
			o.streamFault = newObserveRefusal("path", fmt.Errorf("cut back the private streams of a frame that did not commit: %w", err))
			return o.streamFault
		}
		return nil
	}, nil
}

func executeObserve(ctx context.Context, cfg observeConfig, stdout, stderr io.Writer) error {
	obsFD, err := openDirectory(cfg.obsDir)
	if err != nil {
		return newObserveRefusal("path", fmt.Errorf("open observation directory: %w", err))
	}
	defer func() { _ = unix.Close(obsFD) }()
	if err := ensureOwnedDirMode(obsFD, 0o700); err != nil {
		return newObserveRefusal("path", fmt.Errorf("prepare observation directory: %w", err))
	}

	objectsFD, err := openat(obsFD, privateObjectsDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return newObserveRefusal("path", fmt.Errorf("open objects directory: %w", err))
	}
	defer func() { _ = unix.Close(objectsFD) }()
	if err := ensureOwnedDirMode(objectsFD, 0o700); err != nil {
		return newObserveRefusal("path", fmt.Errorf("prepare objects directory: %w", err))
	}

	stageFD, err := openDirectory(cfg.stageDir)
	if err != nil {
		return newObserveRefusal("path", fmt.Errorf("open stage directory: %w", err))
	}
	defer func() { _ = unix.Close(stageFD) }()
	var stageSt unix.Stat_t
	if err := unix.Fstat(stageFD, &stageSt); err != nil {
		return newObserveRefusal("path", fmt.Errorf("stat stage directory: %w", err))
	}

	evidenceFD, err := openDirectory(cfg.evidenceDir)
	if err != nil {
		return newObserveRefusal("path", fmt.Errorf("open evidence directory: %w", err))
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

	// The account is resolved before anything is launched: its UID and primary GID must be the given ones.
	if _, err := validateLaunchIdentity(lookupServiceAccount, cfg.unit, cfg.serviceUser, cfg.serviceUID, cfg.serviceGID); err != nil {
		return err
	}

	obs := newHostObserver(cfg, orig, unitService, obsFD, objectsFD, stageFD, evidenceFD)
	if err := obs.openStreams(); err != nil {
		obs.closeStreams()
		return err
	}
	defer obs.closeStreams()

	sockPath := filepath.Join(cfg.stageDir, "observer.sock")
	_ = os.Remove(sockPath)
	ul, err := listenObserverSocket(ctx, sockPath, cfg.serviceUID, cfg.serviceGID)
	if err != nil {
		return err
	}
	// The listener has one closer: the deliberate close after the run, the server's stop and this cleanup share it.
	ln := newOnceCloseListener(ul)
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()

	runCtx, cancel := context.WithTimeout(ctx, observeTimeout)
	defer cancel()

	// serveCtx is the socket's own context: once the confined unit has ended, the endpoints still open are closed as a
	// deliberate stop, not a refusal, instead of waiting for their peers or the run's deadline.
	serveCtx, stopServing := context.WithCancel(runCtx)
	defer stopServing()
	var connWG sync.WaitGroup
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		obs.serveSocket(serveCtx, ln, &connWG)
	}()

	projBegin := obs.nextTick()
	rawDigest, filteredDigest, filteredBytes, filteredRows, runErr := obs.runConfinedUnit(runCtx, sockPath, stdout, stderr)
	_ = ln.Close()
	<-acceptDone
	stopServing()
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

// lookupServiceAccount resolves name through the system account database to its UID and primary GID.
func lookupServiceAccount(name string) (uid, gid uint32, err error) {
	u, err := user.Lookup(name)
	if err != nil {
		return 0, 0, err
	}
	uid64, err := strconv.ParseUint(u.Uid, 10, 32)
	if err != nil {
		return 0, 0, err
	}
	gid64, err := strconv.ParseUint(u.Gid, 10, 32)
	if err != nil {
		return 0, 0, err
	}
	return uint32(uid64), uint32(gid64), nil
}

// observePostJoinGate is the decision executeObserve takes after the accept loop and every connection worker are
// joined and before anything is published or verified: runErr is the confined unit's result. A non-nil result
// ends the observation there. The run's result comes first, then the observer's first refusal, then a unit that never
// sent a frame and a fence ledger left open.
func observePostJoinGate(obs *hostObserver, runErr error) error {
	if runErr != nil {
		return runErr
	}
	if obs.observerErr != nil {
		return obs.observerErr
	}
	if !obs.unitCaptured {
		return newObserveRefusal("fence", errors.New("unit never connected to observer socket"))
	}
	if obs.ledger != nil {
		if _, err := obs.ledger.finish(); err != nil {
			return err
		}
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
		ledger:       newFenceLedger(),
		bound:        make(chan struct{}),
	}
}

// publishCgroup binds the unit to the cgroup path systemd reported for it and lets the waiting peers be admitted
// against it, unless ctx ended (the startup deadline, the run's cancellation, or the abandoned drain) or the binding
// was already fenced. The socket's seal fences the binding under the same lock, before the seal releases any waiting
// peer, so a cgroup is never published after the socket sealed or stopped.
func (o *hostObserver) publishCgroup(ctx context.Context, cgroup string) error {
	o.bindMu.Lock()
	defer o.bindMu.Unlock()
	if err := ctx.Err(); err != nil {
		return newObserveRefusal("unit", fmt.Errorf("the startup ended before the binding: %w", err))
	}
	if o.bindFailed {
		return newObserveRefusal("unit", errors.New("the socket stopped admitting before the binding"))
	}
	o.cgroupRel = cgroup
	o.closeBoundLocked()
	return nil
}

// failBinding fences the binding: every later publication fails, whether or not a cgroup was published before, and
// the peers waiting for a binding that will not come are released; a published binding is kept. It takes only bindMu,
// so it never waits for a frame.
func (o *hostObserver) failBinding() {
	o.bindMu.Lock()
	defer o.bindMu.Unlock()
	o.bindFailed = true
	o.closeBoundLocked()
}

func (o *hostObserver) closeBoundLocked() {
	if o.bound == nil {
		o.bound = make(chan struct{})
	}
	select {
	case <-o.bound:
	default:
		close(o.bound)
	}
}

// waitBinding returns the unit's published cgroup path, waiting for it until the binding fails, ctx is canceled or
// released is closed; it then reports false.
func (o *hostObserver) waitBinding(ctx context.Context, released <-chan struct{}) (string, bool) {
	for {
		// A release or a cancellation wins over a binding that is already there.
		select {
		case <-released:
			return "", false
		case <-ctx.Done():
			return "", false
		default:
		}
		o.bindMu.Lock()
		cgroup, failed := o.cgroupRel, o.bindFailed
		if o.bound == nil {
			o.bound = make(chan struct{})
		}
		bound := o.bound
		o.bindMu.Unlock()
		switch {
		case cgroup != "":
			return cgroup, true
		case failed:
			return "", false
		}
		select {
		case <-bound:
		case <-ctx.Done():
			return "", false
		case <-released:
			return "", false
		}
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
	// The test output and the client's standard error never reach the public writers.
	_, _ = pubOut, pubErr
	// Whatever ends the run, a peer still waiting for the unit's binding is released unread.
	defer o.failBinding()
	id, err := launchSyntax(o.cfg.unit, o.cfg.serviceUser, o.cfg.serviceUID, o.cfg.serviceGID)
	if err != nil {
		return "", "", nil, 0, err
	}
	// Explicit, commented exception: the workspace and the unit's PATH have no explicit launch input yet (another unit
	// defines them), so these two, and only these two, are read from the environment the observer was started with.
	// Every other input of the launch is explicit.
	launch, err := buildLaunch(launchSpec{
		Identity:    id,
		StageDir:    o.cfg.stageDir,
		EvidenceDir: o.cfg.evidenceDir,
		ObsDir:      o.cfg.obsDir,
		UploadDir:   o.cfg.uploadDir,
		Workspace:   os.Getenv("GITHUB_WORKSPACE"),
		GoBin:       o.cfg.goBin,
		NodeBin:     o.cfg.nodeBin,
		ServicePath: os.Getenv("PATH"),
		Socket:      sockPath,
	})
	if err != nil {
		return "", "", nil, 0, err
	}
	run := observerLaunch(io.Discard)
	var proj test2jsonProjection
	var started, owned bool
	// The drain binds the unit's cgroup before its first read and keeps no goroutine of its own; its results are read
	// only after the supervisor returned, which joins it on every path. Its binding query runs under the drain's own
	// context, which the supervisor ends as soon as a failure starts the teardown, so a query still in flight then
	// cannot publish; its reads end when the supervisor closes the client's stdout or the client ends.
	drain := func(dctx context.Context, r io.Reader) error {
		started = true
		if err := o.bindUnitCgroup(dctx, run, id); err != nil {
			return err
		}
		owned = true
		p, err := projectTest2JSON(r, observeStreamLimits)
		if err != nil {
			return err
		}
		proj = p
		return nil
	}
	if err := superviseDrain(ctx, run, id, launch, observeCleanupTimeout, drain); err != nil {
		// A started client whose unit was never bound to its reported cgroup is not shown to be this run's own: the
		// manager may have refused to create it. Its cleanup is unconfirmed, whatever the stop and queries answered.
		if started && !owned {
			err = newObserveRefusal("unit", errors.Join(err, teardownUnconfirmedError{}))
		}
		return "", "", nil, 0, err
	}
	return proj.Raw, proj.Filtered, proj.Bytes, proj.Rows, nil
}

// observeStreamLimits bound the confined unit's test2json stream: a record of at most 1 MiB, 256 MiB in all and at
// most 1048576 projected rows.
var observeStreamLimits = streamLimits{MaxRecord: 1 << 20, MaxTotal: 256 << 20, MaxRows: 1 << 20}

// observeCleanupTimeout bounds the stop and the queries of one confined unit teardown.
const observeCleanupTimeout = 2 * time.Minute

// observeCgroupStartup bounds the one ControlGroup query that binds a started unit.
const observeCgroupStartup = 10 * time.Second

// bindUnitCgroup asks systemd once, within the startup bound, for the started unit's cgroup and publishes it. An
// empty answer is not told apart from a unit that is not running, so it is refused like a failed query or a malformed
// answer, as a unit refusal: the binding fails at once, which releases the peers waiting for it, and nothing is
// published. The startup deadline, the run's cancellation and the socket's shutdown are rechecked before publication.
func (o *hostObserver) bindUnitCgroup(ctx context.Context, run launchRunner, id launchIdentity) error {
	sctx, cancel := context.WithTimeout(ctx, observeCgroupStartup)
	defer cancel()
	cgroup, err := unitControlGroup(sctx, run, id)
	if err == nil {
		err = o.publishCgroup(sctx, cgroup)
	}
	if err != nil {
		o.failBinding()
		return err
	}
	return nil
}

// observerLaunch returns the launch runner runConfinedUnit starts the confined unit with; stderr is the private sink
// runConfinedUnit hands for the client's standard error. Rows replace it for their own duration.
var observerLaunch = func(stderr io.Writer) launchRunner { return directLaunchRunner{stderr: stderr} }

// directLaunchRunner runs a launchCommand with os/exec: its absolute program, never looked up, exactly its
// environment, and its credential when it sets one. A child's standard error goes to stderr, or to the null device
// when stderr is nil or io.Discard.
type directLaunchRunner struct {
	stderr io.Writer
}

// command is the os/exec command of c under ctx.
func (r directLaunchRunner) command(ctx context.Context, c launchCommand) (*exec.Cmd, error) {
	if !cleanAbsolute(c.Path) {
		return nil, errors.New("the program is not clean and absolute")
	}
	cmd := exec.CommandContext(ctx, c.Path, c.Args...)
	// A nil environment would inherit the observer's own.
	cmd.Env = c.Env
	if cmd.Env == nil {
		cmd.Env = []string{}
	}
	if r.stderr != nil && r.stderr != io.Discard {
		cmd.Stderr = r.stderr
	}
	if c.SetCredential {
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: launchCredential(c.UID, c.GID)}
	}
	return cmd, nil
}

// launchCredential is the credential uid and gid with no supplementary group; a process without the privilege to
// set groups keeps its own, and can only run as itself.
func launchCredential(uid, gid uint32) *syscall.Credential {
	return &syscall.Credential{Uid: uid, Gid: gid, Groups: []uint32{}, NoSetGroups: os.Geteuid() != 0}
}

// start starts c. Its stdout is an os pipe of its own, so the client's wait never closes it under a drain that is still
// reading; the supervisor is its one closer. The run's cancellation does not signal the client: only the supervisor's
// teardown does.
func (r directLaunchRunner) start(ctx context.Context, c launchCommand) (launchProcess, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cmd, err := r.command(context.WithoutCancel(ctx), c)
	if err != nil {
		return nil, err
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("open the client's stdout pipe: %w", err)
	}
	cmd.Stdout = pw
	err = cmd.Start()
	_ = pw.Close()
	if err != nil {
		_ = pr.Close()
		return nil, fmt.Errorf("start the client: %w", err)
	}
	return directLaunchProcess{cmd: cmd, out: pr}, nil
}

// output runs c to completion under ctx and returns at most 64 KiB of its standard output.
func (r directLaunchRunner) output(ctx context.Context, c launchCommand) ([]byte, error) {
	cmd, err := r.command(ctx, c)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	cmd.Stdout = &limitedWriter{w: &out, n: observeMaxToolOutput}
	cmd.WaitDelay = time.Second
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// managerAttributed reports false: nothing this runner gets from systemd-run or systemctl shows that the manager
// created the unit for this invocation. systemd-run's client may have been refused a unit that already exists, and a
// unit of that name, its control group included, may then be another invocation's. So the observer never stops or
// confirms a unit through this runner; on a failure it cleans up only its own client, and the unit runs until it ends
// on its own (its runtime limit). Closing that gap needs an acknowledgment from the manager tied to this invocation's
// creation of the unit, which this launch interface does not have.
func (directLaunchRunner) managerAttributed(launchProcess, launchIdentity) bool { return false }

// observeMaxToolOutput bounds the standard output of a systemctl query.
const observeMaxToolOutput = 64 << 10

// limitedWriter writes at most n bytes to w and fails once more is offered.
type limitedWriter struct {
	w io.Writer
	n int
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if len(p) > l.n {
		return 0, errors.New("tool output over its limit")
	}
	l.n -= len(p)
	return l.w.Write(p)
}

// directLaunchProcess is a client directLaunchRunner started.
type directLaunchProcess struct {
	cmd *exec.Cmd
	out *os.File
}

func (p directLaunchProcess) stdout() io.Reader { return p.out }

func (p directLaunchProcess) wait() error { return p.cmd.Wait() }

// kill signals the client's own process, and nothing else; its stdout is the supervisor's to close. A client whose
// wait already returned is not signaled.
func (p directLaunchProcess) kill() error {
	err := p.cmd.Process.Kill()
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

// processTest2JSONLine projects one LF-terminated test2json record as projectTest2JSON does. Its Output is never
// written anywhere, stdout included.
func processTest2JSONLine(line []byte, out *bytes.Buffer, h hash.Hash, rows *uint64, stdout io.Writer) error {
	_ = stdout
	body, ok := bytes.CutSuffix(line, []byte{'\n'})
	if !ok {
		return errors.New("a test2json record without its LF")
	}
	return projectTest2JSONRecord(body, out, h, rows)
}

// serveSocket is the observer's own accept loop on ln: every connection is admitted against the service UID, the
// unit's bound cgroup and the admitted test image before it is read, and served by one worker of wg; the server's
// cancellation owner is in wg too. It returns when ln fails or is closed, or ctx is canceled, and it starts no worker
// after it returned. The server's seal, which comes before it returns, before any waiting peer is released and before
// anything is closed, fences the binding, so no cgroup is published after it; an accept fault is recorded before that
// seal. Every independent refusal is recorded as the observer's sticky error before its connection is closed; a close
// by the server's own stop is not a refusal.
func (o *hostObserver) serveSocket(ctx context.Context, ln net.Listener, wg *sync.WaitGroup) {
	s := newObserverPeerServer(observerSocketLimits{
		MaxPeers:    observeMaxHostPeers,
		MaxLine:     observeMaxFenceLineBytes,
		MaxStream:   observeMaxFenceStream,
		IOTimeout:   observeFenceIOTimeout,
		IdleTimeout: defaultObserverIdleTimeout,
	}, o.cfg.serviceUID, o.orig.Test, o.waitBinding, o.handleFenceLine, o.recordErr, o.failBinding)
	o.mu.Lock()
	o.commitLive = s.commitLive
	o.mu.Unlock()
	s.acceptLoop(ctx, ln, wg)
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

// recordErr keeps err as the observer's sticky refusal unless one is already kept. It takes only errMu, so a refusal
// is recorded at once, also while a frame of another peer holds mu.
func (o *hostObserver) recordErr(err error) {
	o.errMu.Lock()
	defer o.errMu.Unlock()
	if o.observerErr == nil {
		o.observerErr = err
	}
}

// handleFenceLine admits one frame of the admitted peer, whose identity at admission was pinned, and answers it. A
// refusal is recorded as the observer's sticky error before its reply is returned. A frame whose context ended before
// its commit decision (the server's stop, a refused stream's prefix bound or the frame's own interval) committed
// nothing and is not recorded here; so does a frame whose context-taking producer work reported itself interrupted by
// that end (errInterruptedByContext). Any other producer error is independent and recorded, even when the frame's
// context ended later. The server decides, and writes no reply for such a frame: a stop or a prefix bound is no new
// refusal, and an expired frame interval is a transport refusal it records itself.
func (o *hostObserver) handleFenceLine(ctx context.Context, peer observerPeer, pinned procIdentity, line []byte) fenceResponse {
	err := o.applyFenceLine(ctx, peer, pinned, line)
	if errors.Is(err, errFrameCanceled) {
		return fenceReply(newObserveRefusal("transport", err))
	}
	if err != nil {
		err = asObserveRefusal("fence", err)
		o.recordErr(err)
	}
	return fenceReply(err)
}

// errFrameCanceled is a frame whose context ended before it committed.
var errFrameCanceled = errors.New("the frame's context ended before it committed")

// errInterruptedByContext marks a failure of context-taking producer work that the end of its context caused, as the
// work itself determined at the point of failure: the work was cut short, and its error is not an independent outcome.
var errInterruptedByContext = errors.New("interrupted by the end of its context")

// fenceProducerState is the part of the observer a frame's producer work changes: the tick counter, the frame's peer
// and the slot and step maps.
type fenceProducerState struct {
	tickSeq      uint64
	testProc     privateProc
	slotEpochs   map[slotMapKey]uint64
	activeSlots  map[slotMapKey]*activeSlotState
	lastMainSlot map[cycleKey]*activeSlotState
	activeSteps  map[slotMapKey]*activeStepState
}

// producerStateLocked returns a copy of the producer state; the maps are copied, their values are never changed in
// place.
func (o *hostObserver) producerStateLocked() fenceProducerState {
	return fenceProducerState{
		tickSeq:      o.tickSeq,
		testProc:     o.testProc,
		slotEpochs:   maps.Clone(o.slotEpochs),
		activeSlots:  maps.Clone(o.activeSlots),
		lastMainSlot: maps.Clone(o.lastMainSlot),
		activeSteps:  maps.Clone(o.activeSteps),
	}
}

// restoreProducerStateLocked puts back a state producerStateLocked returned.
func (o *hostObserver) restoreProducerStateLocked(s fenceProducerState) {
	o.tickSeq, o.testProc = s.tickSeq, s.testProc
	o.slotEpochs, o.activeSlots, o.lastMainSlot, o.activeSteps = s.slotEpochs, s.activeSlots, s.lastMainSlot, s.activeSteps
}

// applyFenceLine decodes line strictly and, once it holds mu and only while the frame is live (commitLiveLocked),
// checks the frame against the
// fence ledger and its members against the producer's rules before it collects anything; then it rechecks the peer
// against its pinned identity and runs the frame's producer work. That work runs on the observer's state under mu,
// which nothing reads while it runs, and the state is put back as it was before the frame unless the frame commits.
// The commit decision is made after the frame's private stream lines were all written, under the socket server's
// registry lock (commitLiveLocked), the lock of its stop and of the frame interval's end: the frame commits only when
// all of it succeeded, the server has not stopped and ctx is still live then, and only then are the first-frame capture
// and the ledger's transition installed, once. When the stop or the end of ctx won, the lines just written are cut back
// and the producer state is put back. A refused or canceled frame consumes no tick, epoch or sequence, closes no window and
// leaves no line in a private stream. Content-addressed objects a refused frame stored stay in the object directory,
// unreferenced, and count against its cap; the refusal is sticky, so the observation is never published. A failed
// stream write, or a cut back that failed, refuses the whole observation (flushStagedLocked). A frame that won the
// decision stays committed: if its interval then runs out before the handler returned, it gets no reply and the
// server records a transport refusal, so that observation is refused, without a second rollback.
func (o *hostObserver) applyFenceLine(ctx context.Context, peer observerPeer, pinned procIdentity, line []byte) error {
	req, frame, err := decodeFenceFrame(line)
	if err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	// The dispatch is rechecked once the lock is held, with the same live predicate as the commit decision: a frame
	// whose context ended, or whose server stopped, while it waited does no producer work, even before the stop's
	// cancellation reaches ctx.
	if !o.commitLiveLocked(ctx) {
		return errFrameCanceled
	}
	if o.streamFault != nil {
		return o.streamFault
	}
	if o.ledger == nil {
		o.ledger = newFenceLedger()
	}
	if err := o.ledger.validate(frame); err != nil {
		return err
	}
	if err := o.validateFenceRequestLocked(req); err != nil {
		return err
	}

	before := o.producerStateLocked()
	committed := false
	o.staged = nil
	defer func() {
		o.staged = nil
		if !committed {
			o.restoreProducerStateLocked(before)
		}
	}()
	capture, err := o.recheckPeerLocked(ctx, peer, pinned)
	if err != nil {
		return err
	}
	o.testProc = privateProc{PID: uint64(peer.PID), Birth: peer.Birth, Exec: peer.Image}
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
		err = fenceRefusal("an unknown fence operation")
	}
	if err != nil {
		return err
	}
	at := o.nextTickLocked()
	// A frame canceled during its work writes nothing.
	if ctx.Err() != nil {
		return errFrameCanceled
	}
	cutBack, err := o.flushStagedLocked()
	if err != nil {
		return err
	}
	// The commit decision, serialized with the socket's stop and the frame interval's end: a frame that lost it takes
	// its lines back. No lock of the server is held across the writes or the cut back.
	if !o.commitLiveLocked(ctx) {
		if err := cutBack(); err != nil {
			return err
		}
		return errFrameCanceled
	}
	committed = true
	if capture != nil {
		capture(o)
	}
	if _, err := o.ledger.apply(frame, at); err != nil {
		// The frame was validated under the same lock, so this does not happen; if it did, its lines are already
		// written, and the whole observation is refused.
		o.streamFault = asObserveRefusal("fence", err)
		return o.streamFault
	}
	return nil
}

// commitLiveLocked is the final commit decision for a frame whose context is ctx.
func (o *hostObserver) commitLiveLocked(ctx context.Context) bool {
	if o.commitLive != nil {
		return o.commitLive(ctx)
	}
	return ctx.Err() == nil
}

// validateFenceRequestLocked checks the members of a frame the ledger admitted against the producer's own rules and
// open slots and steps, before anything is collected: nothing here reads the file system, a process or the network.
func (o *hostObserver) validateFenceRequestLocked(req fenceRequest) error {
	k := slotMapKey{req.Case, req.Branch, req.Slot}
	switch req.Op {
	case "slot_begin":
		if _, _, _, err := o.slotBeginInput(req); err != nil {
			return err
		}
		if _, exists := o.activeSlots[k]; exists {
			return errors.New("slot already open")
		}
	case "step_begin":
		slot, ok := o.activeSlots[k]
		if !ok {
			return errors.New("step_begin for closed slot")
		}
		if req.Seq == 0 || req.Step == "" {
			return errors.New("step_begin requires positive seq and step")
		}
		if _, err := o.stepPaths(slot, req); err != nil {
			return err
		}
	case "step_end":
		if _, ok := o.activeSlots[k]; !ok {
			return errors.New("step_end for closed slot")
		}
		if _, ok := o.activeSteps[k]; !ok {
			return errors.New("step_end without matching step_begin")
		}
	case "slot_end":
		if _, ok := o.activeSlots[k]; !ok {
			return errors.New("slot_end for closed slot")
		}
	default:
		return fenceRefusal("an unknown fence operation")
	}
	return nil
}

// decodeFenceFrame decodes one LF-terminated frame: one JSON object of the agreed members only, each at most once. A
// slot frame must carry its explicit epoch and a step frame must carry none; nothing missing is inferred.
func decodeFenceFrame(line []byte) (fenceRequest, fenceFrame, error) {
	body, ok := bytes.CutSuffix(line, []byte{'\n'})
	if !ok || bytes.IndexByte(body, '\n') >= 0 {
		return fenceRequest{}, fenceFrame{}, fenceRefusal("a frame is not one LF-terminated line")
	}
	var req fenceRequest
	if err := json.Unmarshal(body, &req, json.RejectUnknownMembers(true)); err != nil {
		return fenceRequest{}, fenceFrame{}, newObserveRefusal("fence", fmt.Errorf("decode a fence frame: %w", err))
	}
	frame := fenceFrame{
		Op: req.Op, Case: req.Case, Branch: req.Branch, Slot: req.Slot, Seq: req.Seq,
		Step: req.Step, Operation: req.Operation, Cwd: req.Cwd, Exit: req.Exit, Signal: req.Signal,
	}
	switch req.Op {
	case "slot_begin", "slot_end":
		if req.Epoch.Kind() != '0' || json.Unmarshal(req.Epoch, &frame.Epoch) != nil {
			return fenceRequest{}, fenceFrame{}, fenceRefusal("a slot frame without a numeric epoch")
		}
	default:
		if len(req.Epoch) != 0 {
			return fenceRequest{}, fenceFrame{}, fenceRefusal("a step frame that carries an epoch member")
		}
	}
	for _, h := range req.Hooks {
		frame.Hooks = append(frame.Hooks, reportedClaim(h.Dispatched, h.Exit, nil))
	}
	return req, frame, nil
}

// recheckPeerLocked rechecks the admitted peer against the identity pinned at its admission and, on the first frame
// of the run, samples the unit's cgroup and interfaces. The capture is returned as a commit the caller installs once
// the frame committed; the two ticks it takes are part of the producer state the caller puts back on a refusal. The
// interface capture is the inherited producer path: it runs the namespace tools found through PATH and buffers their
// whole output; it is not bounded or strict here.
func (o *hostObserver) recheckPeerLocked(ctx context.Context, peer observerPeer, pinned procIdentity) (func(*hostObserver), error) {
	now, err := sampleProcIdentity(observerProcOps, int(peer.PID))
	if err != nil {
		return nil, err
	}
	if err := checkPinnedIdentity(pinned, now); err != nil {
		return nil, err
	}
	if o.unitCaptured {
		return nil, nil
	}
	var cgSt unix.Stat_t
	if err := unix.Stat(filepath.Join(observerCgroupRoot, strings.TrimPrefix(o.cgroupRel, "/")), &cgSt); err != nil {
		return nil, newObserveRefusal("identity", fmt.Errorf("stat unit cgroup: %w", err))
	}
	ifaces, err := inspectUnitInterfaces(ctx, int(peer.PID))
	if err != nil {
		if errors.Is(err, errInterruptedByContext) {
			return nil, errFrameCanceled
		}
		return nil, newObserveRefusal("identity", fmt.Errorf("inspect unit interfaces: %w", err))
	}
	proc := privateProc{PID: uint64(peer.PID), Birth: peer.Birth, Exec: peer.Image}
	// The capture's ticks are taken now, before the frame's own, as the capture precedes the frame.
	initial := o.nextTickLocked()
	detached := o.nextTickLocked()
	return func(o *hostObserver) {
		o.cgroupID = privateNodeID{Dev: uint64(cgSt.Dev), Ino: cgSt.Ino}
		o.netnsID = pinned.Netns
		o.interfaces = ifaces
		o.initialTick = initial
		o.detachedProc = proc
		o.detachedTick = detached
		o.unitCaptured = true
	}, nil
}

// slotBeginInput checks the members of a slot_begin without collecting anything and returns its ports, its root
// relative to the stage and its paths.
func (o *hostObserver) slotBeginInput(req fenceRequest) (ports []uint64, relRoot string, paths map[string]string, err error) {
	if !slices.Contains(caseNames, req.Case) || !slices.Contains(branchNames, req.Branch) ||
		req.Slot == "" || !slices.Contains(privateSlotPurposes, req.Purpose) {
		return nil, "", nil, errors.New("invalid slot_begin identity")
	}
	if len(req.Ports) != 4 {
		return nil, "", nil, errors.New("slot_begin requires 4 ports")
	}
	ports = make([]uint64, 0, 4)
	seenPort := make(map[uint16]bool, 4)
	for _, p := range req.Ports {
		if p < 1024 || seenPort[p] {
			return nil, "", nil, errors.New("slot_begin ports must be unique unprivileged ports")
		}
		seenPort[p] = true
		ports = append(ports, uint64(p))
	}
	relRoot, err = stageRelative(o.cfg.stageDir, req.Root)
	if err != nil {
		return nil, "", nil, fmt.Errorf("slot_begin root: %w", err)
	}
	if _, err := stageRelative(o.cfg.stageDir, req.Home); err != nil {
		return nil, "", nil, fmt.Errorf("slot_begin home: %w", err)
	}
	paths = make(map[string]string, len(req.Paths))
	for role, p := range req.Paths {
		if _, err := stageRelative(o.cfg.stageDir, p); err != nil {
			return nil, "", nil, fmt.Errorf("slot_begin path %s: %w", role, err)
		}
		paths[role] = p
	}
	return ports, relRoot, paths, nil
}

// stepPaths checks the paths of a step_begin without collecting anything and returns them over the slot's own.
func (o *hostObserver) stepPaths(slot *activeSlotState, req fenceRequest) (map[string]string, error) {
	paths := make(map[string]string, len(slot.Paths)+len(req.Paths))
	maps.Copy(paths, slot.Paths)
	for role, p := range req.Paths {
		if _, err := stageRelative(o.cfg.stageDir, p); err != nil {
			return nil, fmt.Errorf("step_begin path %s: %w", role, err)
		}
		paths[role] = p
	}
	return paths, nil
}

func (o *hostObserver) handleSlotBeginLocked(req fenceRequest) error {
	ports, relRoot, paths, err := o.slotBeginInput(req)
	if err != nil {
		return err
	}
	rootID, err := statRelDir(o.stageFD, relRoot)
	if err != nil {
		return fmt.Errorf("stat slot root: %w", err)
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
	paths, err := o.stepPaths(slot, req)
	if err != nil {
		return err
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
		if err := o.emitLocked(o.hooksOut, &rec); err != nil {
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
	if err := o.emitLocked(o.opsOut, &opRec); err != nil {
		return err
	}
	delete(o.activeSteps, k)
	return nil
}

func (o *hostObserver) handleSlotEndLocked(req fenceRequest) error {
	k := slotMapKey{req.Case, req.Branch, req.Slot}
	slot, ok := o.activeSlots[k]
	if !ok {
		return errors.New("slot_end for closed slot")
	}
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
	if err := o.emitLocked(o.slotsOut, &rec); err != nil {
		return err
	}
	delete(o.activeSlots, k)
	return nil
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
	return o.emitLocked(o.imagesOut, &rec)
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
			if errors.Is(err, errInterruptedByContext) {
				return errFrameCanceled
			}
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
	if err := o.emitLocked(o.statesOut, &stateRec); err != nil {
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
	return o.emitLocked(o.effectsOut, &effRec)
}

// Inherited producer path, unchanged in this unit and not replaced by the strict helpers: it reads the real
// cgroup.procs whole and skips members it cannot sample. It is not bounded or strict here, and nothing is claimed for
// it.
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

// Inherited producer path, unchanged in this unit and not replaced by the strict helpers: it lists the migration root
// without a cap and maps a failed journal file read to an absent journal. It is not bounded or strict here, and nothing
// is claimed for it.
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

// Inherited producer path, not replaced by the strict helpers: it tries every slot port with retries and sleeps without
// watching ctx. It is not bounded or strict here, and nothing is claimed for it. Its ports, retries and sleeps are
// unchanged; only its cancellation boundary is: no attempt is started once ctx ended, and the probe then returns the
// last attempt's independent error if there is one, and otherwise errInterruptedByContext. An attempt's failure is
// labelled errInterruptedByContext only when it matches ctx's error or cause; any other failure stays independent, also
// when ctx ends after it.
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
	lastInterrupted := false
	for _, port := range ports {
		for range observeHealthRetries {
			if ctx.Err() != nil {
				if lastErr != nil && !lastInterrupted {
					return 0, nil, "", lastErr
				}
				return 0, nil, "", fmt.Errorf("%w: no health attempt after the end of its context: %w", errInterruptedByContext, context.Cause(ctx))
			}
			body, gen, derr := fetchHealthInNetns(ctx, int(nsFile.Fd()), uint16(port))
			if derr == nil {
				if !uuidV4(gen) {
					derr = fmt.Errorf("missing or invalid generation %q on port %d", gen, port)
				} else {
					return port, body, gen, nil
				}
			}
			cerr := ctx.Err()
			lastErr, lastInterrupted = derr, cerr != nil && (errors.Is(derr, cerr) || errors.Is(derr, context.Cause(ctx)))
			time.Sleep(50 * time.Millisecond)
		}
	}
	if lastInterrupted {
		return 0, nil, "", fmt.Errorf("%w: %w", errInterruptedByContext, lastErr)
	}
	return 0, nil, "", lastErr
}

// Inherited producer path, unchanged in this unit and not replaced by the strict helpers: it reads the health answer
// through net/http with only the client timeout. It is not bounded or strict here, and nothing is claimed for it.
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

// parseHealthBodyAndGeneration returns the compacted health body with its LF and the supervisorGeneration
// parseHealthGeneration reads from it; a worker's generation is never read in its place.
func parseHealthBodyAndGeneration(raw []byte) ([]byte, string, error) {
	gen, err := parseHealthGeneration(raw)
	if err != nil {
		return nil, "", err
	}
	compact := jsontext.Value(bytes.TrimSpace(raw)).Clone()
	if err := compact.Compact(); err != nil {
		return nil, "", newObserveRefusal("health", fmt.Errorf("compact health body: %w", err))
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

// Inherited producer path, unchanged in this unit and not replaced by the strict helpers: it falls back to another live
// process when no PID record matches. It is not bounded or strict here, and nothing is claimed for it.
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

// invokeVerify runs the verifier: the observer's own prebuilt executable in verify mode, as the validated service
// identity, with the observation directory and the oracle pipe as its descriptors 3 and 4 and an environment that names
// only those two. Every descriptor it opens is closed on every return.
func (o *hostObserver) invokeVerify(ctx context.Context, filteredDigest string, stdout, stderr io.Writer) error {
	id, err := launchSyntax(o.cfg.unit, o.cfg.serviceUser, o.cfg.serviceUID, o.cfg.serviceGID)
	if err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return newObserveRefusal("launch", fmt.Errorf("locate the observer's own executable: %w", err))
	}
	verify, err := verifyCommand(self, id, []string{operationVerify, o.cfg.evidenceDir, o.cfg.revision, o.cfg.stageDir})
	if err != nil {
		return err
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

	// The verifier's own output stays private: its standard output and error go to the null device, and the command
	// prints only the outer refusal line.
	_, _ = stdout, stderr
	cmd := exec.CommandContext(ctx, verify.Path, verify.Args...)
	cmd.ExtraFiles = []*os.File{obsFile, oracleR}
	cmd.Env = verify.Env
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: launchCredential(verify.UID, verify.GID)}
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
		return newObserveRefusal("unit", fmt.Errorf("verify (%w): %s", err, diagnoseVerifyFailure(obsFile, o.cfg, o.orig, oracle)))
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

// Inherited producer path, not replaced by the strict helpers: it runs nsenter and ip found through PATH and buffers
// their whole output. It is not bounded or strict here, and nothing is claimed for it. The one change here only labels
// its end as errInterruptedByContext in two cases: a failure that matches ctx's own error or cause, and a command that
// ended by SIGKILL after the command's own cancel hook recorded that it sent SIGKILL to this command. A lookup or
// setup failure, a command that exited on its own and any other signal keep their error. One ambiguity remains: an
// outside SIGKILL that reached the command at the same time as the hook's is taken for the hook's.
func inspectUnitInterfaces(ctx context.Context, pid int) ([]string, error) {
	cmd := exec.CommandContext(ctx, "nsenter", "--net="+fmt.Sprintf("/proc/%d/ns/net", pid), "ip", "-o", "link", "show")
	// The cancel hook is the default one, a SIGKILL of this command, and records that the signal was sent. Output
	// returns only after the hook's goroutine finished, but the record is still read through its own lock.
	var killMu sync.Mutex
	killSent := false
	cmd.Cancel = func() error {
		err := cmd.Process.Signal(syscall.SIGKILL)
		if err == nil {
			killMu.Lock()
			killSent = true
			killMu.Unlock()
		}
		return err
	}
	out, err := cmd.Output()
	if err != nil {
		if cerr := ctx.Err(); cerr != nil && (errors.Is(err, cerr) || errors.Is(err, context.Cause(ctx))) {
			return nil, fmt.Errorf("%w: %w", errInterruptedByContext, err)
		}
		killMu.Lock()
		sent := killSent
		killMu.Unlock()
		var exitErr *exec.ExitError
		if sent && errors.As(err, &exitErr) {
			if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
				return nil, fmt.Errorf("%w: %w", errInterruptedByContext, err)
			}
		}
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
