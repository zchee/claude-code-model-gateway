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

package launch_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

const (
	startRecTSweepHelper      = "startrec-sweep-worker"
	startRecTSweepWaitMode    = "wait-sigterm"
	startRecTSweepIgnoreMode  = "ignore-sigterm"
	startRecTSweepChildBudget = 20 * time.Second

	startRecTSweepWorkerPID = 1920000002
	startRecTSweepParentPID = 1920000001
	startRecTSweepSupPID    = 1920000003
)

func startRecTRunSweepWorker(t testing.TB, args []string) {
	if len(args) != 1 {
		t.Fatalf("sweep worker helper requires mode argument, got %q", args)
	}
	stdinDone := make(chan struct{})
	go func() {
		defer close(stdinDone)
		var buf [1]byte
		_, _ = os.Stdin.Read(buf[:])
	}()
	switch args[0] {
	case startRecTSweepWaitMode:
		ctx, stop := signal.NotifyContext(t.Context(), syscall.SIGTERM)
		defer stop()
		_, _ = fmt.Fprintf(os.Stdout, "pid:%d\nready\n", os.Getpid())
		select {
		case <-ctx.Done():
		case <-stdinDone:
		}
	case startRecTSweepIgnoreMode:
		sigCh := make(chan os.Signal, 4)
		signal.Notify(sigCh, syscall.SIGTERM)
		defer signal.Stop(sigCh)
		_, _ = fmt.Fprintf(os.Stdout, "pid:%d\nready\n", os.Getpid())
		for {
			select {
			case <-sigCh:
				_, _ = fmt.Fprintln(os.Stdout, "sigterm-ignored")
			case <-stdinDone:
				return
			case <-t.Context().Done():
				return
			}
		}
	default:
		t.Fatalf("unknown sweep worker mode %q", args[0])
	}
}

type startRecTSweepChild struct {
	pid     int
	sigSeen chan struct{}
	done    chan struct{}
	stopIn  *os.File
	err     error
}

func startRecTLaunchSweepWorker(t *testing.T, mode string) *startRecTSweepChild {
	t.Helper()
	home := t.TempDir()
	env := gatewaytest.NewEnv(home, nil, nil, nil)
	cmd, err := env.HelperCommand(t, startRecTSweepHelper, mode)
	if err != nil {
		t.Fatal(err)
	}
	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		_ = inR.Close()
		_ = inW.Close()
		t.Fatal(err)
	}
	cmd.Stdin = inR
	cmd.Stdout = pw
	cmd.Stderr = pw

	c := &startRecTSweepChild{
		sigSeen: make(chan struct{}),
		done:    make(chan struct{}),
		stopIn:  inW,
	}
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		c.err = env.RunFixtureWithin(cmd, startRecTSweepChildBudget)
		_ = pw.Close()
		_ = inR.Close()
	}()

	readyCh := make(chan struct{})
	pidCh := make(chan int, 1)
	var sigOnce sync.Once
	var readyOnce sync.Once
	go func() {
		defer close(c.done)
		scanner := bufio.NewScanner(pr)
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case strings.HasPrefix(line, "pid:"):
				if pid, convErr := strconv.Atoi(strings.TrimPrefix(line, "pid:")); convErr == nil {
					select {
					case pidCh <- pid:
					default:
					}
				}
			case line == "ready":
				readyOnce.Do(func() { close(readyCh) })
			case line == "sigterm-ignored":
				sigOnce.Do(func() { close(c.sigSeen) })
			}
		}
		_ = pr.Close()
		<-runDone
	}()
	t.Cleanup(func() {
		_ = inW.Close()
		<-c.done
	})
	select {
	case <-readyCh:
		select {
		case c.pid = <-pidCh:
		default:
			t.Fatalf("sweep worker ready without reporting pid")
		}
	case <-c.done:
		t.Fatalf("sweep worker exited before ready: %v", c.err)
	case <-time.After(startRecTSweepChildBudget):
		t.Fatalf("sweep worker timed out waiting for ready")
	}
	return c
}

type startRecTSweepHandleSpy struct {
	openCount   atomic.Int32
	closedCount atomic.Int32
	termCount   atomic.Int32
	failOpen    error
	failTerm    error
	useReal     bool
	onTerminate func()
}

type startRecTWrappedHandle struct {
	spy  *startRecTSweepHandleSpy
	real *ownership.Handle
}

func (h *startRecTWrappedHandle) Terminate() error {
	h.spy.termCount.Add(1)
	if h.spy.onTerminate != nil {
		h.spy.onTerminate()
	}
	if h.spy.failTerm != nil {
		return h.spy.failTerm
	}
	if h.real != nil {
		return h.real.Terminate()
	}
	return nil
}

func (h *startRecTWrappedHandle) Close() error {
	h.spy.closedCount.Add(1)
	if h.real != nil {
		return h.real.Close()
	}
	return nil
}

func (s *startRecTSweepHandleSpy) open(pid int) (launch.OrphanHandle, error) {
	s.openCount.Add(1)
	if s.failOpen != nil {
		return nil, s.failOpen
	}
	var realHandle *ownership.Handle
	if s.useReal {
		h, err := ownership.OpenHandle(pid)
		if err != nil {
			return nil, err
		}
		realHandle = h
	}
	return &startRecTWrappedHandle{spy: s, real: realHandle}, nil
}

type startRecTSweepProcs struct {
	mu           sync.Mutex
	tableCalls   atomic.Int32
	idCalls      map[int]int
	tableErr     error
	table        map[int]procinfo.Identity
	identities   map[int]procinfo.Identity
	idErrs       map[int]error
	onIdentity   func(pid, nth int, procs *startRecTSweepProcs)
	realFallback procinfo.Probe
}

func startRecTNewSweepProcs() *startRecTSweepProcs {
	return &startRecTSweepProcs{
		idCalls:    map[int]int{},
		table:      map[int]procinfo.Identity{},
		identities: map[int]procinfo.Identity{},
		idErrs:     map[int]error{},
	}
}

func (p *startRecTSweepProcs) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	p.mu.Lock()
	p.idCalls[pid]++
	nth := p.idCalls[pid]
	hook := p.onIdentity
	p.mu.Unlock()
	if hook != nil {
		hook(pid, nth, p)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err, ok := p.idErrs[pid]; ok {
		return procinfo.Identity{}, err
	}
	if id, ok := p.identities[pid]; ok {
		cp := id
		cp.Argv = slices.Clone(id.Argv)
		return cp, nil
	}
	return procinfo.Identity{}, os.ErrNotExist
}

func (p *startRecTSweepProcs) Table(ctx context.Context) (map[int]procinfo.Identity, error) {
	p.tableCalls.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tableErr != nil {
		return nil, p.tableErr
	}
	out := make(map[int]procinfo.Identity, len(p.table))
	for k, v := range p.table {
		cp := v
		cp.Argv = slices.Clone(v.Argv)
		out[k] = cp
	}
	return out, nil
}

func (p *startRecTSweepProcs) Alive(ctx context.Context, pid int) (bool, error) {
	return p.realFallback.Alive(ctx, pid)
}

func (p *startRecTSweepProcs) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	return p.realFallback.ListenerEvidence(ctx, port)
}

func (p *startRecTSweepProcs) callsFor(pid int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.idCalls[pid]
}

type startRecTSweepFixture struct {
	state      string
	version    string
	execs      []string
	supervisor ownership.Owner
	birth      workerproc.Birth
	procs      *startRecTSweepProcs
	spy        *startRecTSweepHandleSpy
}

func startRecTBaseSweepFixture(t *testing.T, state string, workerPID int, workerToken procinfo.StartToken, workerBirthTime time.Time) *startRecTSweepFixture {
	t.Helper()
	supBirth := time.Date(2026, time.November, 30, 8, 0, 0, 0, time.UTC)
	supRec := procinfo.Record{
		PID:        startRecTSweepSupPID,
		StartedAt:  procinfo.LegacyStart(supBirth),
		Command:    startRecTExe + " serve-shim",
		Port:       18764,
		StateRoot:  state,
		Role:       "supervisor",
		Version:    "1.0.0",
		Generation: "sup-gen",
		StartToken: startRecTTokenA,
		Image:      startRecTImage,
	}
	supID := procinfo.Identity{
		PID:        supRec.PID,
		ParentPID:  1,
		Argv:       []string{startRecTExe, "serve-shim"},
		Birth:      supBirth,
		StartToken: supRec.StartToken,
		Image:      procinfo.ImageEvidence{DirectFromExecutable: true, Device: startRecTImage.Device, Inode: startRecTImage.Inode},
	}
	workerID := procinfo.Identity{
		PID:        workerPID,
		ParentPID:  1,
		Argv:       []string{startRecTExe, "serve-worker"},
		Birth:      workerBirthTime,
		StartToken: workerToken,
		Image:      procinfo.ImageEvidence{DirectFromExecutable: true, Device: startRecTImage.Device, Inode: startRecTImage.Inode},
	}
	rootID := procinfo.Identity{PID: 1, ParentPID: 0, Argv: []string{"/sbin/init"}, Birth: supBirth, StartToken: "boot:1:1"}

	b := workerproc.Birth{
		SchemaVersion: 1,
		PID:           workerPID,
		Argv:          []string{startRecTExe, "serve-worker"},
		StartedAt:     procinfo.LegacyStart(workerBirthTime),
		StartToken:    workerToken,
		StateRoot:     state,
		Generation:    "old-worker-gen",
		Version:       "0.9.0",
		Image:         startRecTImage,
		Parent: workerproc.BirthParent{
			PID:        startRecTSweepParentPID,
			Argv:       []string{startRecTExe, "serve-shim"},
			StartedAt:  procinfo.LegacyStart(supBirth.Add(-time.Hour)),
			StartToken: startRecTTokenB,
		},
	}

	procs := startRecTNewSweepProcs()
	procs.table = map[int]procinfo.Identity{
		1:          rootID,
		supRec.PID: supID,
		workerPID:  workerID,
	}
	procs.identities = map[int]procinfo.Identity{
		supRec.PID: supID,
		workerPID:  workerID,
	}
	// Dead recorded parent is absent by default (os.ErrNotExist).

	return &startRecTSweepFixture{
		state:      state,
		version:    "1.0.0",
		execs:      []string{startRecTExe},
		supervisor: ownership.Owner{Class: ownership.Ours, PID: supRec.PID, Record: supRec},
		birth:      b,
		procs:      procs,
		spy:        &startRecTSweepHandleSpy{},
	}
}

func (f *startRecTSweepFixture) writeBirth(t *testing.T) {
	t.Helper()
	pub, err := (workerproc.Births{Root: f.state}).Record(t.Context(), f.birth)
	if err != nil || !pub {
		t.Fatalf("Births.Record: pub=%v err=%v", pub, err)
	}
}

func (f *startRecTSweepFixture) birthPath() string {
	sum := sha256.Sum256([]byte(f.birth.StartToken))
	name := strconv.Itoa(f.birth.PID) + "-" + hex.EncodeToString(sum[:]) + ".json"
	return filepath.Join(f.state, "worker-births", name)
}

func (f *startRecTSweepFixture) sweep(t *testing.T) ([]int, bool) {
	t.Helper()
	var got []int
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		got = launch.OrphanSweeper{
			StateDir:    f.state,
			Version:     f.version,
			Executables: f.execs,
			Processes:   f.procs,
			OpenHandle:  f.spy.open,
		}.Sweep(t.Context(), f.supervisor)
	}()
	if panicked != nil {
		t.Errorf("OrphanSweeper.Sweep panicked: %v", panicked)
		return nil, false
	}
	return got, true
}

func TestKeepRunningReapsOrphans(t *testing.T) {
	t.Run("Effects", func(t *testing.T) {
		tests := map[string]struct {
			run func(t *testing.T)
		}{
			"success: real orphaned older-version worker is signalled once and retired after exit": {
				run: func(t *testing.T) {
					state, err := filepath.EvalSymlinks(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					child := startRecTLaunchSweepWorker(t, startRecTSweepWaitMode)
					realID, err := procinfo.New(nil).Identity(t.Context(), child.pid)
					if err != nil {
						t.Fatalf("real child Identity(%d): %v", child.pid, err)
					}
					f := startRecTBaseSweepFixture(t, state, child.pid, realID.StartToken, realID.Birth)
					f.spy.useReal = true
					f.writeBirth(t)
					// Deterministically synchronize After sample with real process exit & wait completion.
					f.procs.onIdentity = func(pid, nth int, procs *startRecTSweepProcs) {
						if pid == child.pid && nth == 3 {
							<-child.done
							procs.mu.Lock()
							delete(procs.identities, child.pid)
							procs.mu.Unlock()
						}
					}

					got, ok := f.sweep(t)
					if !ok {
						return
					}
					if diff := gocmp.Diff([]int{child.pid}, got); diff != "" {
						t.Errorf("Sweep PIDs mismatch (-want +got):\n%s", diff)
					}
					if f.spy.openCount.Load() != 1 || f.spy.termCount.Load() != 1 || f.spy.closedCount.Load() != 1 {
						t.Errorf("handle counts mismatch: open=%d term=%d close=%d", f.spy.openCount.Load(), f.spy.termCount.Load(), f.spy.closedCount.Load())
					}
					if _, statErr := os.Stat(f.birthPath()); !os.IsNotExist(statErr) {
						t.Errorf("retired birth file still exists: err=%v", statErr)
					}
				},
			},
			"success: worker surviving SIGTERM keeps birth record for next pass and reports pid": {
				run: func(t *testing.T) {
					state, err := filepath.EvalSymlinks(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					child := startRecTLaunchSweepWorker(t, startRecTSweepIgnoreMode)
					realID, err := procinfo.New(nil).Identity(t.Context(), child.pid)
					if err != nil {
						t.Fatalf("real child Identity(%d): %v", child.pid, err)
					}
					f := startRecTBaseSweepFixture(t, state, child.pid, realID.StartToken, realID.Birth)
					f.spy.useReal = true
					f.writeBirth(t)
					f.procs.onIdentity = func(pid, nth int, procs *startRecTSweepProcs) {
						if pid == child.pid && nth == 3 {
							select {
							case <-child.sigSeen:
							case <-time.After(startRecTSweepChildBudget):
								t.Errorf("timed out waiting for stubborn worker to witness SIGTERM")
							}
						}
					}

					got, ok := f.sweep(t)
					if !ok {
						return
					}
					if diff := gocmp.Diff([]int{child.pid}, got); diff != "" {
						t.Errorf("Sweep PIDs mismatch (-want +got):\n%s", diff)
					}
					if f.spy.openCount.Load() != 1 || f.spy.termCount.Load() != 1 || f.spy.closedCount.Load() != 1 {
						t.Errorf("handle counts mismatch: open=%d term=%d close=%d", f.spy.openCount.Load(), f.spy.termCount.Load(), f.spy.closedCount.Load())
					}
					if _, statErr := os.Stat(f.birthPath()); statErr != nil {
						t.Errorf("surviving worker birth record removed unexpectedly: %v", statErr)
					}
				},
			},
			"success: already gone worker birth retires without opening handle or sampling parent": {
				run: func(t *testing.T) {
					state, err := filepath.EvalSymlinks(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, time.Date(2026, time.November, 30, 8, 30, 0, 0, time.UTC))
					f.writeBirth(t)
					delete(f.procs.identities, startRecTSweepWorkerPID)

					got, ok := f.sweep(t)
					if !ok {
						return
					}
					if len(got) != 0 {
						t.Errorf("expected empty PIDs for OrphanRetire, got %v", got)
					}
					if f.spy.openCount.Load() != 0 || f.spy.termCount.Load() != 0 {
						t.Errorf("OrphanRetire opened handle (%d) or signalled (%d)", f.spy.openCount.Load(), f.spy.termCount.Load())
					}
					if f.procs.callsFor(startRecTSweepParentPID) != 0 {
						t.Errorf("OrphanRetire unexpectedly sampled parent %d times", f.procs.callsFor(startRecTSweepParentPID))
					}
					if _, statErr := os.Stat(f.birthPath()); !os.IsNotExist(statErr) {
						t.Errorf("gone worker birth record not retired: %v", statErr)
					}
				},
			},
			"error: busy births lock skips signal takes no After sample and reports no pid": {
				run: func(t *testing.T) {
					state, err := filepath.EvalSymlinks(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, time.Date(2026, time.November, 30, 8, 30, 0, 0, time.UTC))
					f.writeBirth(t)

					lockPath := filepath.Join(state, "worker-births", "births.lock")
					lockFD := -1
					var lockOnce sync.Once
					defer func() {
						if lockFD >= 0 {
							_ = unix.Flock(lockFD, unix.LOCK_UN)
							_ = unix.Close(lockFD)
						}
					}()
					f.procs.onIdentity = func(pid, nth int, _ *startRecTSweepProcs) {
						if pid != startRecTSweepWorkerPID || nth != 2 {
							return
						}
						lockOnce.Do(func() {
							fd, openErr := unix.Open(lockPath, unix.O_RDWR|unix.O_CLOEXEC, 0)
							if openErr != nil {
								t.Errorf("open %s: %v", lockPath, openErr)
								return
							}
							if flockErr := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); flockErr != nil {
								_ = unix.Close(fd)
								t.Errorf("flock %s: %v", lockPath, flockErr)
								return
							}
							lockFD = fd
						})
					}

					got, ok := f.sweep(t)
					if !ok {
						return
					}
					if lockFD < 0 {
						t.Fatalf("busy births lock hook did not acquire %s", lockPath)
					}
					if len(got) != 0 {
						t.Errorf("busy lock returned PIDs %v, want empty", got)
					}
					if f.spy.openCount.Load() != 1 || f.spy.closedCount.Load() != 1 || f.spy.termCount.Load() != 0 {
						t.Errorf("busy lock handle counts mismatch: open=%d close=%d term=%d", f.spy.openCount.Load(), f.spy.closedCount.Load(), f.spy.termCount.Load())
					}
					if calls := f.procs.callsFor(startRecTSweepWorkerPID); calls != 2 {
						t.Errorf("worker sample count = %d (want 2: initial + recheck; no After)", calls)
					}
					if _, statErr := os.Stat(f.birthPath()); statErr != nil {
						t.Errorf("busy lock dropped birth record: %v", statErr)
					}
				},
			},
			"error: failed send takes After sample reports no pid and keeps live birth or retires dead": {
				run: func(t *testing.T) {
					for _, dieOnSend := range []bool{false, true} {
						state, err := filepath.EvalSymlinks(t.TempDir())
						if err != nil {
							t.Fatal(err)
						}
						f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, time.Date(2026, time.November, 30, 8, 30, 0, 0, time.UTC))
						f.writeBirth(t)
						f.spy.failTerm = errors.New("planted terminate error")
						if dieOnSend {
							f.spy.onTerminate = func() {
								f.procs.mu.Lock()
								delete(f.procs.identities, startRecTSweepWorkerPID)
								f.procs.mu.Unlock()
							}
						}
						got, ok := f.sweep(t)
						if !ok {
							return
						}
						if len(got) != 0 {
							t.Errorf("die=%t: failed send reported PIDs %v, want empty", dieOnSend, got)
						}
						if f.spy.termCount.Load() != 1 || f.spy.closedCount.Load() != 1 {
							t.Errorf("die=%t: term=%d close=%d", dieOnSend, f.spy.termCount.Load(), f.spy.closedCount.Load())
						}
						if calls := f.procs.callsFor(startRecTSweepWorkerPID); calls != 3 {
							t.Errorf("die=%t: worker sample count = %d, want 3 (worker+recheck+After)", dieOnSend, calls)
						}
						_, statErr := os.Stat(f.birthPath())
						if dieOnSend && !os.IsNotExist(statErr) {
							t.Errorf("die=true: birth should be retired after After sample proved exit, statErr=%v", statErr)
						}
						if !dieOnSend && statErr != nil {
							t.Errorf("die=false: birth should stay when After still shows live worker, statErr=%v", statErr)
						}
					}
				},
			},
			"error: failed OpenHandle skips recheck sample and keeps birth": {
				run: func(t *testing.T) {
					state, err := filepath.EvalSymlinks(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, time.Date(2026, time.November, 30, 8, 30, 0, 0, time.UTC))
					f.writeBirth(t)
					f.spy.failOpen = errors.New("planted OpenHandle error")

					got, ok := f.sweep(t)
					if !ok {
						return
					}
					if len(got) != 0 || f.spy.openCount.Load() != 1 || f.spy.termCount.Load() != 0 {
						t.Errorf("got=%v open=%d term=%d", got, f.spy.openCount.Load(), f.spy.termCount.Load())
					}
					if calls := f.procs.callsFor(startRecTSweepWorkerPID); calls != 1 {
						t.Errorf("failed OpenHandle still took Recheck sample: calls=%d, want 1", calls)
					}
				},
			},
			"error: non-regular entry in worker-births is neither followed nor removed": {
				run: func(t *testing.T) {
					state, err := filepath.EvalSymlinks(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, time.Date(2026, time.November, 30, 8, 30, 0, 0, time.UTC))
					birthsDir := filepath.Join(state, "worker-births")
					if err := os.MkdirAll(birthsDir, 0o700); err != nil {
						t.Fatal(err)
					}
					outside := filepath.Join(t.TempDir(), "real.json")
					raw, err := json.Marshal(f.birth)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(outside, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					linkPath := filepath.Join(birthsDir, filepath.Base(f.birthPath()))
					if err := os.Symlink(outside, linkPath); err != nil {
						t.Fatal(err)
					}
					got, ok := f.sweep(t)
					if !ok {
						return
					}
					if len(got) != 0 || f.spy.openCount.Load() != 0 {
						t.Errorf("symlink birth triggered handle=%d pids=%v", f.spy.openCount.Load(), got)
					}
					if _, statErr := os.Lstat(linkPath); statErr != nil {
						t.Errorf("symlink modified/removed: %v", statErr)
					}
					if _, statErr := os.Stat(outside); statErr != nil {
						t.Errorf("symlink target modified/removed: %v", statErr)
					}
				},
			},
			"success: KeepRunning invokes Sweep once under lifecycle lock": {
				run: func(t *testing.T) {
					w := startRecTNewWorld(t, true)
					rec := w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, w.version, true)
					f := startRecTBaseSweepFixture(t, w.state, startRecTSweepWorkerPID, startRecTTokenC, time.Date(2026, time.November, 30, 8, 30, 0, 0, time.UTC))
					f.supervisor = ownership.Owner{Class: ownership.Ours, PID: rec.PID, Record: rec}
					supID := f.procs.table[startRecTSweepSupPID]
					supID.PID = rec.PID
					supID.Argv = strings.Fields(rec.Command)
					supID.Birth = startRecTBirth
					supID.StartToken = rec.StartToken
					f.procs.table[rec.PID] = supID
					f.procs.identities[rec.PID] = supID
					f.writeBirth(t)

					var lockHeldInSweep bool
					var swept []int
					w.sweepFunc = func(ctx context.Context, owner ownership.Owner) {
						// Attempting a non-joined fresh Lock on the same state root must contend (Wait until ctx ends).
						probeLock := lifecycle.Lock{StateDir: w.state, PID: os.Getpid(), Host: "other-host"}
						probeCtx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
						defer cancel()
						err := probeLock.With(probeCtx, func(context.Context) error { return nil })
						lockHeldInSweep = errors.Is(err, context.DeadlineExceeded)
						swept = launch.OrphanSweeper{
							StateDir:    w.state,
							Version:     w.version,
							Executables: []string{startRecTExe},
							Processes:   f.procs,
							OpenHandle:  f.spy.open,
						}.Sweep(ctx, owner)
					}
					out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
					if !ok {
						return
					}
					if err != nil {
						t.Fatalf("Start() err = %v", err)
					}
					if diff := gocmp.Diff(launch.Outcome{OK: true}, out); diff != "" {
						t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
					}
					if !lockHeldInSweep {
						t.Errorf("lifecycle lock was NOT held while KeepRunning ran Sweep")
					}
					if f.procs.tableCalls.Load() != 1 {
						t.Errorf("Sweep took %d Table snapshots, want 1", f.procs.tableCalls.Load())
					}
					if diff := gocmp.Diff([]int{startRecTSweepWorkerPID}, swept); diff != "" {
						t.Errorf("swept PIDs mismatch (-want +got):\n%s", diff)
					}
				},
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				tt.run(t)
			})
		}
	})

	t.Run("RejectionMatrix", func(t *testing.T) {
		workerBirth := time.Date(2026, time.November, 30, 8, 30, 0, 0, time.UTC)
		tests := map[string]struct {
			setup      func(t *testing.T, f *startRecTSweepFixture) (rawFile string)
			wantGone   bool
			wantRetain bool
		}{
			"error: PID reused with another command": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					id := f.procs.identities[startRecTSweepWorkerPID]
					id.Argv = []string{"/usr/bin/other-daemon"}
					f.procs.identities[startRecTSweepWorkerPID] = id
					return ""
				},
				wantRetain: true,
			},
			"error: changed installed version": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.version = "0.8.0"
					return ""
				},
				wantRetain: true,
			},
			"error: current worker under protected supervisor": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.birth.Version = f.version
					row := f.procs.table[startRecTSweepWorkerPID]
					row.ParentPID = startRecTSweepSupPID
					f.procs.table[startRecTSweepWorkerPID] = row
					id := f.procs.identities[startRecTSweepWorkerPID]
					id.ParentPID = startRecTSweepSupPID
					f.procs.identities[startRecTSweepWorkerPID] = id
					return ""
				},
				wantRetain: true,
			},
			"error: cyclic ancestry": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.table[8001] = procinfo.Identity{PID: 8001, ParentPID: startRecTSweepWorkerPID}
					row := f.procs.table[startRecTSweepWorkerPID]
					row.ParentPID = 8001
					f.procs.table[startRecTSweepWorkerPID] = row
					id := f.procs.identities[startRecTSweepWorkerPID]
					id.ParentPID = 8001
					f.procs.identities[startRecTSweepWorkerPID] = id
					return ""
				},
				wantRetain: true,
			},
			"error: failed process snapshot": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.tableErr = errors.New("snapshot failed")
					return ""
				},
				wantRetain: true,
			},
			"error: foreign install": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.birth.Image.Path = "/srv/other/model-gateway"
					f.birth.Argv = []string{"/srv/other/model-gateway", "serve-worker"}
					return ""
				},
				wantRetain: true,
			},
			"error: invalid JSON": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					name := filepath.Base(f.birthPath())
					path := filepath.Join(f.state, "worker-births", name)
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, []byte("{bad-json"), 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: invalid PID": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.PID = math.MaxInt32 + 1
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "invalid-pid.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: invalid installed version": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.version = "not-a-semver"
					return ""
				},
				wantRetain: true,
			},
			"error: missing candidate ancestry": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					delete(f.procs.table, startRecTSweepWorkerPID)
					return ""
				},
				wantRetain: true,
			},
			"error: missing install manifest": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.execs = nil
					return ""
				},
				wantRetain: true,
			},
			"error: missing install root": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.writeBirth(t)
					path := f.birthPath()
					f.state = ""
					return path
				},
			},
			"error: missing parent identity": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.idErrs[startRecTSweepParentPID] = fmt.Errorf("%w: missing parent", procinfo.ErrUnknown)
					return ""
				},
				wantRetain: true,
			},
			"error: missing protected supervisor": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					delete(f.procs.table, startRecTSweepSupPID)
					return ""
				},
				wantRetain: true,
			},
			"error: missing root ancestry": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					delete(f.procs.table, 1)
					return ""
				},
				wantRetain: true,
			},
			"error: missing start identity": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.StartToken = ""
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "no-token.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: missing version": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.Version = ""
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "no-ver.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: newer worker version": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.birth.Version = "2.0.0"
					return ""
				},
				wantRetain: true,
			},
			"error: no record": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					return filepath.Join(f.state, "worker-births", "absent.json")
				},
				wantGone: true,
			},
			"error: non-numeric PID": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					path := filepath.Join(f.state, "worker-births", "abc-000.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, []byte(`{"pid":"abc"}`), 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: not a worker command": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.Argv = []string{startRecTExe, "serve-shim"}
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "not-worker.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: renamed record file": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					raw, err := json.Marshal(f.birth)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "999-wrongname.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: same version": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.birth.Version = f.version
					return ""
				},
				wantRetain: true,
			},
			"error: still-live birth parent": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.identities[startRecTSweepParentPID] = procinfo.Identity{
						PID:        startRecTSweepParentPID,
						ParentPID:  1,
						Argv:       []string{startRecTExe, "serve-shim"},
						Birth:      time.Date(2026, time.November, 30, 7, 0, 0, 0, time.UTC),
						StartToken: f.birth.Parent.StartToken,
					}
					return ""
				},
				wantRetain: true,
			},
			"error: throwing identity probe": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.idErrs[startRecTSweepWorkerPID] = errors.New("identity probe failed")
					return ""
				},
				wantRetain: true,
			},
			"error: throwing process snapshot": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.tableErr = errors.New("table threw")
					return ""
				},
				wantRetain: true,
			},
			"error: unknown parent inspection": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.idErrs[startRecTSweepParentPID] = procinfo.ErrUnknown
					return ""
				},
				wantRetain: true,
			},
			"error: unknown parent value": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.Parent.StartToken = ""
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "bad-parent.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: unknown protected supervisor": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.idErrs[startRecTSweepSupPID] = procinfo.ErrUnknown
					return ""
				},
				wantRetain: true,
			},
			"error: unknown supervisor start": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					supID := f.procs.identities[startRecTSweepSupPID]
					supID.StartToken = ""
					f.procs.identities[startRecTSweepSupPID] = supID
					return ""
				},
				wantRetain: true,
			},
			"error: unknown worker inspection": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.idErrs[startRecTSweepWorkerPID] = procinfo.ErrUnknown
					return ""
				},
				wantRetain: true,
			},
			"error: unparseable recorded version": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.Version = "dev-snapshot"
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "bad-ver.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: unreadable current version": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.version = "1000000000.0.0"
					return ""
				},
				wantRetain: true,
			},
			"error: unreadable live parent start": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					f.procs.identities[startRecTSweepParentPID] = procinfo.Identity{
						PID:       startRecTSweepParentPID,
						ParentPID: 1,
						Argv:      []string{startRecTExe, "serve-shim"},
						Birth:     time.Date(2026, time.November, 30, 7, 0, 0, 0, time.UTC),
					}
					return ""
				},
				wantRetain: true,
			},
			"error: unrecognized worker command": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					id := f.procs.identities[startRecTSweepWorkerPID]
					id.Argv = []string{startRecTExe, "other-command"}
					f.procs.identities[startRecTSweepWorkerPID] = id
					return ""
				},
				wantRetain: true,
			},
			"error: unrecorded parent start": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.Parent.StartedAt = ""
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "empty-parent-start.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: unsupported birth schema": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.SchemaVersion = 2
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "schema-v2.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
			"error: wrong recorded install root": {
				setup: func(t *testing.T, f *startRecTSweepFixture) string {
					b := f.birth
					b.StateRoot = "/other/state/root"
					raw, err := json.Marshal(b)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(f.state, "worker-births", "wrong-root.json")
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					return path
				},
			},
		}

		if len(tests) != 38 {
			t.Fatalf("expected 38 rejection fixtures, got %d", len(tests))
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				state, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, workerBirth)
				checkPath := tt.setup(t, f)
				if checkPath == "" {
					f.writeBirth(t)
					checkPath = f.birthPath()
				}
				got, ok := f.sweep(t)
				if !ok {
					return
				}
				if len(got) != 0 {
					t.Errorf("rejection returned swept PIDs %v, want empty", got)
				}
				if f.spy.openCount.Load() != 0 || f.spy.termCount.Load() != 0 {
					t.Errorf("rejection opened handle (%d) or signalled (%d)", f.spy.openCount.Load(), f.spy.termCount.Load())
				}
				_, statErr := os.Stat(checkPath)
				if tt.wantGone {
					if !os.IsNotExist(statErr) {
						t.Errorf("expected absent record %s, statErr=%v", checkPath, statErr)
					}
				} else if statErr != nil && (tt.wantRetain || checkPath != "") {
					t.Errorf("expected rejected record retained at %s, statErr=%v", checkPath, statErr)
				}
			})
		}
	})
}
