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
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

type privateFrameFixture struct {
	obs    *hostObserver
	pinned procIdentity
	peer   observerPeer
	slot   fenceRequest
	begin  fenceRequest
	end    fenceRequest
	close  fenceRequest
}

func newPrivateFrameFixture(t *testing.T, sealable ...string) privateFrameFixture {
	t.Helper()
	root := rehEvTRoot(t)
	stage := filepath.Join(root, "stage")
	obsDir := filepath.Join(root, "obs")
	objects := filepath.Join(obsDir, "objects")
	evidence := filepath.Join(root, "evidence")
	cgRoot := filepath.Join(root, "cg")
	const unit = "observer-fixture.service"
	cg := filepath.Join(cgRoot, unit)
	slot := filepath.Join(stage, "slot")
	home := filepath.Join(slot, "home")
	for _, dir := range []string{stage, obsDir, objects, evidence, cgRoot, cg, slot, home} {
		rehEvTMkdir(t, dir, 0o700)
	}
	rehEvTCreate(t, cg, "cgroup.procs", nil, 0o600)
	rehObsTSetRoot(t, cgRoot)
	rehEvTCreate(t, slot, "hosts", []byte("127.0.0.1 localhost\n"), 0o600)
	rehEvTCreate(t, slot, "project.conf", []byte("setting = true\n"), 0o600)
	fds := make([]int, 0, 4)
	for _, dir := range []string{obsDir, objects, stage, evidence} {
		fd, err := openDirectory(dir)
		if err != nil {
			t.Fatalf("open fixture directory %q: %v", dir, err)
		}
		t.Cleanup(func() { _ = unix.Close(fd) })
		fds = append(fds, fd)
	}
	obs := newHostObserver(observeConfig{obsDir: obsDir, stageDir: stage, evidenceDir: evidence},
		privateOriginal{Test: rehEvPrivTRecipe, Recipe: rehEvPrivTRecipe, Filter: rehEvPrivTFilter}, unit, fds[0], fds[1], fds[2], fds[3])
	obs.unitCaptured = true
	obs.cgroupRel = "/" + unit
	openPrivateFrameStreams(t, obs, obsDir, sealable)
	pinned, err := sampleProcIdentity(observerProcOps, os.Getpid())
	if err != nil {
		t.Fatalf("sample fixture peer identity: %v", err)
	}
	return privateFrameFixture{
		obs: obs, pinned: pinned,
		peer: observerPeer{UID: pinned.UID, PID: pinned.PID, Birth: pinned.Birth, Cgroup: pinned.Cgroup, Image: obs.orig.Test},
		slot: fenceRequest{
			Op: "slot_begin", Case: "hosts", Branch: "start", Slot: "main", Purpose: "main", Root: slot,
			Home: home, ProjectDir: slot, Ports: []uint16{41001, 41002, 41003, 41004},
			Paths: map[string]string{"hosts": filepath.Join(slot, "hosts"), "project": filepath.Join(slot, "project.conf")},
		},
		begin: fenceRequest{Op: "step_begin", Case: "hosts", Branch: "start", Slot: "main", Seq: 1, Step: "old-hook", Operation: "old-hook", Cwd: slot},
		end: fenceRequest{
			Op: "step_end", Case: "hosts", Branch: "start", Slot: "main", Seq: 1, Step: "old-hook", Operation: "old-hook", Cwd: slot,
			Exit: new(uint64(0)), Listener: "none", Hooks: []fenceHookMeta{{Plugin: "legacy", Event: "Stop", Form: "shell"}},
		},
		close: fenceRequest{Op: "slot_end", Case: "hosts", Branch: "start", Slot: "main"},
	}
}

func openPrivateFrameStreams(t *testing.T, obs *hostObserver, dir string, sealable []string) {
	t.Helper()
	for name, dst := range map[string]**os.File{
		privateSlotsName: &obs.slotsOut, privateOperationsName: &obs.opsOut,
		privateImagesName: &obs.imagesOut, privateHooksName: &obs.hooksOut,
		privateEffectsName: &obs.effectsOut, privateStatesName: &obs.statesOut,
	} {
		if slices.Contains(sealable, name) {
			fd, err := unix.MemfdCreate(name, unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
			if err != nil {
				t.Fatalf("create sealable stream %q: %v", name, err)
			}
			*dst = os.NewFile(uintptr(fd), name)
		} else {
			f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
			if err != nil {
				t.Fatalf("open private stream %q: %v", name, err)
			}
			*dst = f
		}
		f := *dst
		t.Cleanup(func() { _ = f.Close() })
	}
}

// liveControl replays the same inputs and owns separate streams and object storage.
func (f privateFrameFixture) liveControl(t *testing.T) privateFrameFixture {
	t.Helper()
	o := f.obs
	dir := t.TempDir()
	fd, err := openDirectory(dir)
	if err != nil {
		t.Fatalf("open live control directory: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	f.obs = newHostObserver(o.cfg, o.orig, o.unitService, fd, fd, o.stageFD, o.evidenceFD)
	f.obs.unitCaptured, f.obs.cgroupRel = o.unitCaptured, o.cgroupRel
	openPrivateFrameStreams(t, f.obs, dir, nil)
	f.begin.Seq, f.end.Seq = 1, 1
	f.closedPrefix(t)
	f.begin.Seq, f.end.Seq = 2, 2
	ok := fenceResponse{OK: true}
	f.handle(t, t.Context(), f.slot, 2, ok)
	f.handle(t, t.Context(), f.begin, 0, ok)
	return f
}

func (f privateFrameFixture) handle(t *testing.T, ctx context.Context, req fenceRequest, epoch uint64, want fenceResponse) {
	t.Helper()
	line := append(rehObsTWithEpoch(t, req, epoch), '\n')
	got := f.obs.handleFenceLine(ctx, f.peer, f.pinned, line)
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Fatalf("frame %s epoch %d seq %d reply (-want +got):\n%s; first refusal: %v", req.Op, epoch, req.Seq, diff, f.obs.observerErr)
	}
}

// closedPrefix gives every private stream a prior committed record and closes the ledger's only slot.
func (f privateFrameFixture) closedPrefix(t *testing.T) {
	t.Helper()
	ok := fenceResponse{OK: true}
	f.handle(t, t.Context(), f.slot, 1, ok)
	f.handle(t, t.Context(), f.begin, 0, ok)
	f.handle(t, t.Context(), f.end, 0, ok)
	f.handle(t, t.Context(), f.close, 1, ok)
}

type privateStreamSnapshot struct {
	Bytes  string
	Size   int64
	Offset int64
}

func privateStreamState(t *testing.T, f *os.File) privateStreamSnapshot {
	t.Helper()
	st, err := f.Stat()
	if err != nil {
		t.Fatalf("stat %q: %v", f.Name(), err)
	}
	pos, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		t.Fatalf("get %q stream position: %v", f.Name(), err)
	}
	data := make([]byte, st.Size())
	if _, err := f.ReadAt(data, 0); err != nil {
		t.Fatalf("read %q at zero without changing position: %v", f.Name(), err)
	}
	return privateStreamSnapshot{Bytes: string(data), Size: st.Size(), Offset: pos}
}

func privateTestStreams(o *hostObserver) []*os.File {
	return []*os.File{o.imagesOut, o.hooksOut, o.statesOut, o.effectsOut, o.opsOut, o.slotsOut}
}

func privateStreamStates(t *testing.T, files []*os.File) []privateStreamSnapshot {
	t.Helper()
	states := make([]privateStreamSnapshot, len(files))
	for i, file := range files {
		states[i] = privateStreamState(t, file)
	}
	return states
}

// privateWritesVisible witnesses the required appends, independent of subsequent or unrelated work.
func privateWritesVisible(t *testing.T, files []*os.File, before []privateStreamSnapshot) bool {
	t.Helper()
	for i, file := range files {
		st, err := file.Stat()
		if err != nil {
			t.Fatalf("stat %q while waiting for an append: %v", file.Name(), err)
		}
		if st.Size() <= before[i].Size {
			return false
		}
	}
	return true
}

type privateLedgerSlotSnapshot struct {
	Epoch uint64
	Step  *privateLedgerStepSnapshot
}

type privateLedgerStepSnapshot struct {
	Sequence, Begin      uint64
	Step, Operation, Cwd string
}

type privateFrameSnapshot struct {
	Tick        uint64
	Peer        privateProc
	SlotEpochs  map[slotMapKey]uint64
	ActiveSlots map[slotMapKey]activeSlotState
	MainSlots   map[cycleKey]activeSlotState
	ActiveSteps map[slotMapKey]activeStepState
	Openings    uint64
	Epochs      map[fenceSlotKey]uint64
	Open        map[fenceSlotKey]privateLedgerSlotSnapshot
	Sequences   map[fenceSeqKey]struct{}
	Windows     []privateWindowRecord
	Finished    bool
}

func copyPrivateSlot(s *activeSlotState) activeSlotState {
	copy := *s
	copy.Paths, copy.Ports = maps.Clone(s.Paths), slices.Clone(s.Ports)
	return copy
}

func copyPrivateClaim(c privateClaim) privateClaim {
	if c.Exit != nil {
		c.Exit = new(*c.Exit)
	}
	if c.Signal != nil {
		c.Signal = new(*c.Signal)
	}
	return c
}

// privateFrameState copies logical state independently so in-place changes cannot alter the expected values.
func privateFrameState(o *hostObserver) privateFrameSnapshot {
	l := o.ledger
	state := privateFrameSnapshot{
		Tick: o.tickSeq, Peer: o.testProc, SlotEpochs: maps.Clone(o.slotEpochs),
		ActiveSlots: make(map[slotMapKey]activeSlotState, len(o.activeSlots)),
		MainSlots:   make(map[cycleKey]activeSlotState, len(o.lastMainSlot)),
		ActiveSteps: make(map[slotMapKey]activeStepState, len(o.activeSteps)),
		Openings:    l.openings, Epochs: maps.Clone(l.epochs), Sequences: maps.Clone(l.seqs),
		Open: make(map[fenceSlotKey]privateLedgerSlotSnapshot, len(l.open)), Windows: slices.Clone(l.windows), Finished: l.finished,
	}
	if state.Peer.Generation != nil {
		state.Peer.Generation = new(*state.Peer.Generation)
	}
	for k, slot := range o.activeSlots {
		state.ActiveSlots[k] = copyPrivateSlot(slot)
	}
	for k, slot := range o.lastMainSlot {
		state.MainSlots[k] = copyPrivateSlot(slot)
	}
	for k, step := range o.activeSteps {
		copy := *step
		copy.Roles, copy.Paths = slices.Clone(step.Roles), maps.Clone(step.Paths)
		state.ActiveSteps[k] = copy
	}
	for k, slot := range l.open {
		copy := privateLedgerSlotSnapshot{Epoch: slot.epoch}
		if step := slot.step; step != nil {
			copy.Step = &privateLedgerStepSnapshot{Sequence: step.seq, Begin: step.begin, Step: step.step, Operation: step.operation, Cwd: step.cwd}
		}
		state.Open[k] = copy
	}
	for i := range state.Windows {
		w := &state.Windows[i]
		w.Claim = copyPrivateClaim(w.Claim)
		w.Hooks = slices.Clone(w.Hooks)
		for j, h := range w.Hooks {
			w.Hooks[j] = copyPrivateClaim(h)
		}
	}
	return state
}

func sealPrivateTestStream(t *testing.T, f *os.File, flags int) {
	t.Helper()
	if _, err := unix.FcntlInt(f.Fd(), unix.F_ADD_SEALS, flags); err != nil {
		t.Fatalf("seal stream %q with flags %#x: %v", f.Name(), flags, err)
	}
}

func TestObserverPrivateCommit(t *testing.T) {
	tests := map[string]struct {
		request string
		check   string
	}{
		"success: canceling a frame after its appends restores prior bytes":         {request: "end", check: "bytes"},
		"success: canceling a frame after its appends restores prior lengths":       {request: "end", check: "lengths"},
		"success: canceling a frame after its appends restores prior positions":     {request: "end", check: "positions"},
		"success: expiring a frame after its appends restores every touched stream": {request: "end", check: "expiry"},
		"success: a canceled end preserves the prior producer":                      {request: "end", check: "producer"},
		"success: a canceled end consumes no tick":                                  {request: "end", check: "tick"},
		"success: a canceled reopening consumes no epoch":                           {request: "slot", check: "epoch"},
		"success: a canceled begin consumes no sequence":                            {request: "begin", check: "sequence"},
		"success: a canceled end closes no additional window":                       {request: "end", check: "window"},
		"success: a canceled slot close leaves the ledger open":                     {request: "close", check: "ledger"},
		"success: unreferenced objects do not block retry":                          {request: "begin", check: "objects"},
		"success: cancellation leaves a committed end intact":                       {request: "end", check: "committed"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			run := func(t *testing.T) {
				f := newPrivateFrameFixture(t)
				o := f.obs
				f.closedPrefix(t)
				ok := fenceResponse{OK: true}
				f.begin.Seq, f.end.Seq = 2, 2
				if tt.request != "slot" {
					f.handle(t, t.Context(), f.slot, 2, ok)
				}
				if tt.request == "end" {
					f.handle(t, t.Context(), f.begin, 0, ok)
				}
				key := slotMapKey{f.slot.Case, f.slot.Branch, f.slot.Slot}
				seqKey := fenceSeqKey{f.begin.Case, f.begin.Branch, f.begin.Seq}
				// A later peer may replace the recorded producer; the old birth makes that change observable.
				o.testProc.Birth++
				wantState := privateFrameState(o)
				streams := privateTestStreams(o)
				before := privateStreamStates(t, streams)
				req, epoch := f.end, uint64(0)
				witnessFiles, witnessBefore := streams[:5], before[:5]
				switch tt.request {
				case "slot":
					req, epoch = f.slot, 2
				case "begin":
					req = f.begin
					witnessFiles, witnessBefore = streams[:1], before[:1]
				case "close":
					req, epoch = f.close, 2
					witnessFiles, witnessBefore = streams[5:], before[5:]
				}
				if tt.check == "objects" {
					rehEvTCreate(t, f.slot.Root, "new.conf", []byte("new object for a refused frame\n"), 0o600)
					req.Paths = map[string]string{"new": filepath.Join(f.slot.Root, "new.conf")}
				}
				var ctx context.Context
				var cancel context.CancelFunc
				if tt.check == "expiry" {
					ctx, cancel = context.WithTimeout(t.Context(), rehObsTBound)
				} else {
					ctx, cancel = context.WithCancel(t.Context())
				}
				defer cancel()
				fired := false
				o.commitLive = func(ctx context.Context) bool {
					if fired || ctx.Err() != nil {
						return ctx.Err() == nil
					}
					if tt.request == "slot" {
						if slot := o.activeSlots[key]; slot == nil || slot.Epoch != epoch {
							return true
						}
					} else if !privateWritesVisible(t, witnessFiles, witnessBefore) {
						return true
					}
					fired = true
					if tt.check == "expiry" {
						<-ctx.Done()
						if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
							t.Fatalf("frame context ended as %v, want deadline exceeded", ctx.Err())
						}
					} else {
						cancel()
					}
					// For the committed control, the already-live decision wins over cancellation.
					return tt.check == "committed"
				}
				if tt.check == "committed" {
					control := f.liveControl(t)
					control.handle(t, t.Context(), req, epoch, ok)
					f.handle(t, ctx, req, epoch, ok)
					if !fired || !errors.Is(ctx.Err(), context.Canceled) {
						t.Fatalf("commit witness fired=%v, context error=%v; want a live decision followed by cancellation before return", fired, ctx.Err())
					}
					for i, want := range privateStreamStates(t, privateTestStreams(control.obs)) {
						if diff := gocmp.Diff(want, privateStreamState(t, streams[i])); diff != "" {
							t.Errorf("committed %q differs from live control (-want +got):\n%s", streams[i].Name(), diff)
						}
					}
					if diff := gocmp.Diff(privateFrameState(control.obs), privateFrameState(o)); diff != "" {
						t.Errorf("committed state differs from live control (-want +got):\n%s", diff)
					}
					return
				}
				f.handle(t, ctx, req, epoch, fenceResponse{Error: "transport"})
				if !fired || ctx.Err() == nil {
					t.Fatalf("precommit witness fired=%v, context error=%v; want witnessed progress before interruption", fired, ctx.Err())
				}
				o.commitLive = nil
				switch tt.check {
				case "bytes", "lengths", "positions", "expiry":
					for i, stream := range streams {
						got := privateStreamState(t, stream)
						var beforeValue, afterValue any
						switch tt.check {
						case "bytes":
							beforeValue, afterValue = before[i].Bytes, got.Bytes
						case "lengths":
							beforeValue, afterValue = before[i].Size, got.Size
						case "positions":
							beforeValue, afterValue = before[i].Offset, got.Offset
						case "expiry":
							beforeValue, afterValue = before[i], got
						}
						if diff := gocmp.Diff(beforeValue, afterValue); diff != "" {
							t.Errorf("%q prior %s not restored (-want +got):\n%s", stream.Name(), tt.check, diff)
						}
					}
				case "tick":
					if o.tickSeq != wantState.Tick {
						t.Errorf("tick after canceled end = %d, want %d", o.tickSeq, wantState.Tick)
					}
				case "sequence":
					if _, used := o.ledger.seqs[seqKey]; used {
						t.Errorf("sequence %d consumed by canceled begin, want it unused", seqKey.Seq)
					}
				case "objects":
					got := privateStreamState(t, o.imagesOut)
					if diff := gocmp.Diff(before[0].Bytes, got.Bytes); diff != "" {
						t.Errorf("canceled begin changed image references (-want +got):\n%s", diff)
					}
					if got.Offset != before[0].Offset {
						t.Errorf("image stream position after canceled begin = %d, want %d", got.Offset, before[0].Offset)
					}
				}
				switch tt.check {
				case "expiry", "producer", "epoch", "sequence", "window", "ledger":
					if diff := gocmp.Diff(wantState, privateFrameState(o)); diff != "" {
						t.Errorf("prior frame state changed (-want +got):\n%s", diff)
					}
				}
				if tt.check == "ledger" {
					if diff := gocmp.Diff(before[5], privateStreamState(t, o.slotsOut)); diff != "" {
						t.Errorf("canceled slot close did not restore its stream (-want +got):\n%s", diff)
					}
				}
				// Retry the identical live frame, whether or not the failed attempt left an unreferenced object on disk.
				f.handle(t, t.Context(), req, epoch, ok)
			}
			if tt.check == "expiry" {
				synctest.Test(t, run)
			} else {
				run(t)
			}
		})
	}
}

// privateSealedFileError finds the typed kernel failure even when it follows another cause in a joined error.
func privateSealedFileError(err error, op string, file *os.File) bool {
	if e, ok := errors.AsType[*os.PathError](err); ok && e.Op == op && e.Path == file.Name() && errors.Is(e, unix.EPERM) {
		return true
	}
	if joined, ok := errors.AsType[interface {
		error
		Unwrap() []error
	}](err); ok {
		return slices.ContainsFunc(joined.Unwrap(), func(child error) bool {
			return privateSealedFileError(child, op, file)
		})
	}
	return false
}

func requirePrivateRefusalCause(t *testing.T, err, cause error) {
	t.Helper()
	rehObsTRefused(t, err, "path")
	if !errors.Is(err, cause) {
		t.Errorf("path refusal lost the fixture cause: got %v, want a cause matching %v", err, cause)
	}
}

func TestObserverPrivateRefusal(t *testing.T) {
	tests := map[string]struct {
		cutFault, expiry bool
		check            string
	}{
		"error: a failed write restores the prior private streams":       {check: "restore"},
		"error: a failed write permanently refuses a later valid frame":  {check: "later"},
		"error: a failed write refuses the gate after restoration":       {check: "gate"},
		"error: failed restoration after a write fault refuses the gate": {cutFault: true, check: "gate"},
		"error: failed restoration after expiry refuses the gate":        {expiry: true, cutFault: true, check: "gate"},
		"error: the refused gate leaves a seeded projection unchanged":   {check: "seeded"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newPrivateFrameFixture(t, privateStatesName, privateOperationsName)
				o := f.obs
				f.closedPrefix(t)
				const previous = "previously published projection\n"
				if tt.check == "seeded" {
					rehEvTCreate(t, o.cfg.evidenceDir, goTestFile, []byte(previous), 0o600)
				}
				ok := fenceResponse{OK: true}
				f.begin.Seq, f.end.Seq = 2, 2
				f.handle(t, t.Context(), f.slot, 2, ok)
				f.handle(t, t.Context(), f.begin, 0, ok)
				streams := privateTestStreams(o)
				before := privateStreamStates(t, streams)
				ctx, cancel := context.WithTimeout(t.Context(), rehObsTBound)
				defer cancel()
				if tt.cutFault {
					// States can grow normally; shrinking them back after the append must fail.
					sealPrivateTestStream(t, o.statesOut, unix.F_SEAL_SHRINK)
				}
				if !tt.expiry {
					// Operations are written last. This seal does not forbid truncation to the original size.
					sealPrivateTestStream(t, o.opsOut, unix.F_SEAL_WRITE)
				}
				fired := false
				if tt.expiry {
					o.commitLive = func(ctx context.Context) bool {
						if !fired && ctx.Err() == nil && privateWritesVisible(t, streams[:5], before[:5]) {
							fired = true
							<-ctx.Done()
							if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
								t.Fatalf("frame context ended as %v, want deadline exceeded", ctx.Err())
							}
						}
						return ctx.Err() == nil
					}
				}
				refused := fenceResponse{Error: "path"}
				f.handle(t, ctx, f.end, 0, refused)
				if tt.expiry && !fired {
					t.Fatal("expiry did not follow the witnessed private appends")
				}
				first := o.observerErr
				requirePrivateRefusalCause(t, first, unix.EPERM)
				if !tt.expiry && !privateSealedFileError(first, "write", o.opsOut) {
					t.Errorf("no operations write failure in %v; want EPERM on the write-sealed file", first)
				}
				if tt.cutFault && !privateSealedFileError(first, "truncate", o.statesOut) {
					t.Errorf("no states truncate failure in %v; want EPERM on the shrink-sealed file", first)
				}
				if tt.check == "restore" || (!tt.cutFault && tt.check == "gate") {
					for i, stream := range streams {
						if diff := gocmp.Diff(before[i], privateStreamState(t, stream)); diff != "" {
							t.Errorf("write fault did not restore %q (-want +got):\n%s", stream.Name(), diff)
						}
					}
				}
				if tt.check == "gate" || tt.check == "seeded" {
					// An unfinished fence would also reject; require the independent fixture cause.
					requirePrivateRefusalCause(t, observePostJoinGate(o, nil), unix.EPERM)
				}
				if tt.check == "later" {
					// The later frame is valid and would never touch a sealed stream.
					later := f.slot
					later.Slot = "secondary"
					f.handle(t, t.Context(), later, 1, refused)
					requirePrivateRefusalCause(t, o.observerErr, unix.EPERM)
				}
				if tt.check == "seeded" {
					data, err := os.ReadFile(filepath.Join(o.cfg.evidenceDir, goTestFile))
					if err != nil || string(data) != previous {
						t.Errorf("prior projection: bytes=%q err=%v, want %q and no error", data, err, previous)
					}
				}
			})
		})
	}
}

type privateShortTestWriter struct{}

func (privateShortTestWriter) Write(p []byte) (int, error) { return max(0, len(p)-1), nil }

func TestObserverPrivateShortWrite(t *testing.T) {
	tests := map[string]struct{ writer io.Writer }{
		"error: a short count from a nonfile writer refuses later frames and the gate": {writer: privateShortTestWriter{}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newPrivateFrameFixture(t)
			f.closedPrefix(t)
			o := f.obs
			before := privateStreamState(t, o.opsOut)
			o.staged = []stagedLine{{w: o.opsOut, line: []byte("{}\n")}, {w: tt.writer, line: []byte("{}\n")}}
			_, err := o.flushStagedLocked()
			if !errors.Is(err, io.ErrShortWrite) {
				t.Fatalf("short write returned %v, want %v", err, io.ErrShortWrite)
			}
			rehObsTRefused(t, err, "path")
			if diff := gocmp.Diff(before, privateStreamState(t, o.opsOut)); diff != "" {
				t.Errorf("short write did not restore the earlier file (-want +got):\n%s", diff)
			}
			f.handle(t, t.Context(), f.slot, 2, fenceResponse{Error: "path"})
			requirePrivateRefusalCause(t, observePostJoinGate(o, nil), io.ErrShortWrite)
		})
	}
}
