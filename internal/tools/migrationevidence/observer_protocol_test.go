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

package main

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// Generations of the rows: lowercase version-4 UUIDs.
const (
	rehObsTGen      = "ad2a0d4d-e6cb-4e3e-8595-e4f7268c6859"
	rehObsTGenOther = "0b5c6f1e-9a7d-4c21-b3e4-5f6a7b8c9d0e"
)

// rehObsTRefused fails t unless err is a refusal of the literal class want, also when it is wrapped.
func rehObsTRefused(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got no error, want a %q refusal", want)
	}
	got, ok := observeRefusalOf(err)
	if !ok || string(got) != want {
		t.Fatalf("refusal class = %q (carried %v), want %q", got, ok, want)
	}
	if got, ok := observeRefusalOf(fmt.Errorf("context: %w", err)); !ok || string(got) != want {
		t.Fatalf("wrapped refusal class = %q (carried %v), want %q", got, ok, want)
	}
}

func TestObserveRefusalLine(t *testing.T) {
	tests := map[string]struct {
		class observeRefusal
		want  string
	}{
		"success: the admission line": {class: "admission", want: "migration-evidence: observe refused: admission\n"},
		"success: the transport line": {class: "transport", want: "migration-evidence: observe refused: transport\n"},
		"success: the stream line":    {class: "stream", want: "migration-evidence: observe refused: stream\n"},
		"success: the fence line":     {class: "fence", want: "migration-evidence: observe refused: fence\n"},
		"success: the identity line":  {class: "identity", want: "migration-evidence: observe refused: identity\n"},
		"success: the health line":    {class: "health", want: "migration-evidence: observe refused: health\n"},
		"success: the journal line":   {class: "journal", want: "migration-evidence: observe refused: journal\n"},
		"success: the path line":      {class: "path", want: "migration-evidence: observe refused: path\n"},
		"success: the launch line":    {class: "launch", want: "migration-evidence: observe refused: launch\n"},
		"success: the unit line":      {class: "unit", want: "migration-evidence: observe refused: unit\n"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := observeRefusalLine(tt.class); got != tt.want {
				t.Fatalf("observeRefusalLine(%q) = %q, want %q", tt.class, got, tt.want)
			}
		})
	}
}

func TestObserveRefusalOf(t *testing.T) {
	cause := errors.New("open /stage/slots/hosts-start/main/home: permission denied")
	tests := map[string]struct {
		err        error
		wantClass  string
		wantOK     bool
		wantCaused bool
	}{
		"success: a refusal carries its class and keeps its cause": {err: newObserveRefusal("journal", cause), wantClass: "journal", wantOK: true, wantCaused: true},
		"success: a wrapped refusal carries its class":             {err: fmt.Errorf("step_end: %w", newObserveRefusal("health", cause)), wantClass: "health", wantOK: true, wantCaused: true},
		"success: no error carries no class":                       {err: nil},
		"success: a plain error carries no class":                  {err: errors.New("plain")},
		"success: a wrapped plain error carries no class":          {err: fmt.Errorf("wrapped: %w", errors.New("plain"))},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, ok := observeRefusalOf(tt.err)
			if string(got) != tt.wantClass || ok != tt.wantOK {
				t.Fatalf("observeRefusalOf = %q, %v; want %q, %v", got, ok, tt.wantClass, tt.wantOK)
			}
			if tt.wantCaused && !errors.Is(tt.err, cause) {
				t.Fatalf("the refusal lost its private cause: %v", tt.err)
			}
		})
	}
}

func TestAdmitObserverPeer(t *testing.T) {
	const (
		scope   = "/user.slice/user-1001.slice/session-2.scope"
		service = "/system.slice/mg-rehearsal-1-1.service"
	)
	imageA, imageB := strings.Repeat("a", 64), strings.Repeat("b", 64)
	admit := observerAdmission{UID: 1001, Cgroup: scope, Image: imageA}
	peer := observerPeer{UID: 1001, PID: 4242, Birth: 77, Cgroup: scope, Image: imageA}
	tests := map[string]struct {
		edit   func(*observerAdmission, *observerPeer)
		refuse bool
	}{
		"success: exact uid, scope cgroup and image admit the peer":        {edit: func(*observerAdmission, *observerPeer) {}},
		"success: the root cgroup admits a peer in the root cgroup":        {edit: func(a *observerAdmission, p *observerPeer) { a.Cgroup, p.Cgroup = "/", "/" }},
		"success: a service cgroup is admitted by its exact path":          {edit: func(a *observerAdmission, p *observerPeer) { a.Cgroup, p.Cgroup = service, service }},
		"success: any pid and birth of the admitted uid, cgroup and image": {edit: func(_ *observerAdmission, p *observerPeer) { p.PID, p.Birth = 4243, 78 }},
		"error: the same uid with another image is refused":                {edit: func(_ *observerAdmission, p *observerPeer) { p.Image = imageB }, refuse: true},
		"error: the same uid in another cgroup is refused": {
			edit: func(_ *observerAdmission, p *observerPeer) { p.Cgroup = "/user.slice/user-1001.slice/session-3.scope" }, refuse: true,
		},
		"error: another uid with the admitted cgroup and image is refused":         {edit: func(_ *observerAdmission, p *observerPeer) { p.UID = 1002 }, refuse: true},
		"error: a service suffix appended to the admitted scope is another cgroup": {edit: func(_ *observerAdmission, p *observerPeer) { p.Cgroup = scope + ".service" }, refuse: true},
		"error: the same final component under another parent is refused": {
			edit: func(a *observerAdmission, p *observerPeer) {
				a.Cgroup, p.Cgroup = service, "/user.slice/mg-rehearsal-1-1.service"
			}, refuse: true,
		},
		"error: a child cgroup of the admitted path is refused": {
			edit: func(a *observerAdmission, p *observerPeer) { a.Cgroup, p.Cgroup = service, service+"/payload" }, refuse: true,
		},
		"error: an empty admission cgroup admits no peer": {edit: func(a *observerAdmission, p *observerPeer) { a.Cgroup, p.Cgroup = "", "" }, refuse: true},
		"error: an empty admission image admits no peer":  {edit: func(a *observerAdmission, p *observerPeer) { a.Image, p.Image = "", "" }, refuse: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			a, p := admit, peer
			tt.edit(&a, &p)
			err := admitObserverPeer(a, p)
			if !tt.refuse {
				if err != nil {
					t.Fatalf("admitObserverPeer(%+v, %+v) = %v, want admitted", a, p, err)
				}
				return
			}
			rehObsTRefused(t, err, "admission")
		})
	}
}

// rehObsTCwd is the cwd every step frame of the ledger rows carries.
func rehObsTCwd(c, b, s string) string { return "/stage/slots/" + c + "-" + b + "/" + s + "/proj" }

func rehObsTSlotFrame(op, c, b, s string, epoch uint64) fenceFrame {
	return fenceFrame{Op: op, Case: c, Branch: b, Slot: s, Epoch: epoch}
}

func rehObsTStepFrame(op, c, b, s string, seq uint64, step string) fenceFrame {
	return fenceFrame{Op: op, Case: c, Branch: b, Slot: s, Seq: seq, Step: step, Operation: step, Cwd: rehObsTCwd(c, b, s)}
}

func rehObsTEndFrame(c, b, s string, seq uint64, step string, exit, signal *uint64) fenceFrame {
	f := rehObsTStepFrame("step_end", c, b, s, seq, step)
	f.Exit, f.Signal = exit, signal
	return f
}

func rehObsTWindow(c, b, s string, epoch, seq uint64, step string, begin, end uint64, claim privateClaim) privateWindowRecord {
	return privateWindowRecord{
		Case: c, Branch: b, Slot: s, Epoch: epoch, Seq: seq, Step: step, Operation: step, Cwd: rehObsTCwd(c, b, s),
		Span: privateSpan{Begin: begin, End: end}, Claim: claim, Hooks: []privateClaim{},
	}
}

func rehObsTExit(code uint64) privateClaim { return privateClaim{Kind: "reported", Exit: new(code)} }

// rehObsTApply applies frames at ticks 1, 2, ... and returns the epochs of the admitted frames, the index of the first
// refused frame (-1 when every frame was admitted) and its refusal.
func rehObsTApply(l *fenceLedger, frames []fenceFrame) (epochs []uint64, refusedAt int, err error) {
	for i, f := range frames {
		edge, err := l.apply(f, uint64(i+1))
		if err != nil {
			return epochs, i, err
		}
		epochs = append(epochs, edge.Epoch)
	}
	return epochs, -1, nil
}

func TestFenceLedgerClosedWindows(t *testing.T) {
	const h, u, st, ks = "hosts", "urls", "start", "keep-stopped"
	slot := func(c, b, s string, e uint64) []fenceFrame {
		return []fenceFrame{rehObsTSlotFrame("slot_begin", c, b, s, e)}
	}
	tests := map[string]struct {
		frames  []fenceFrame
		epochs  []uint64
		windows []privateWindowRecord
	}{
		"success: one step closes one window with its begin and end ticks": {
			frames: slices.Concat(slot(h, st, "main", 1), []fenceFrame{
				rehObsTStepFrame("step_begin", h, st, "main", 1, "old-hook"),
				rehObsTEndFrame(h, st, "main", 1, "old-hook", new(uint64(0)), nil),
				rehObsTSlotFrame("slot_end", h, st, "main", 1),
			}),
			epochs:  []uint64{1, 1, 1, 1},
			windows: []privateWindowRecord{rehObsTWindow(h, st, "main", 1, 1, "old-hook", 2, 3, rehObsTExit(0))},
		},
		"success: a reopened slot gives its windows epoch two": {
			frames: slices.Concat(slot(h, st, "control", 1), []fenceFrame{
				rehObsTStepFrame("step_begin", h, st, "control", 1, "node-listener-only"),
				rehObsTEndFrame(h, st, "control", 1, "node-listener-only", new(uint64(1)), nil),
				rehObsTSlotFrame("slot_end", h, st, "control", 1),
			}, slot(h, st, "control", 2), []fenceFrame{
				rehObsTStepFrame("step_begin", h, st, "control", 2, "node-listener-only"),
				rehObsTEndFrame(h, st, "control", 2, "node-listener-only", new(uint64(0)), nil),
				rehObsTSlotFrame("slot_end", h, st, "control", 2),
			}),
			epochs: []uint64{1, 1, 1, 1, 2, 2, 2, 2},
			windows: []privateWindowRecord{
				rehObsTWindow(h, st, "control", 1, 1, "node-listener-only", 2, 3, rehObsTExit(1)),
				rehObsTWindow(h, st, "control", 2, 2, "node-listener-only", 6, 7, rehObsTExit(0)),
			},
		},
		"success: one slot name in two cases interleaves without collision": {
			frames: slices.Concat(slot(h, st, "main", 1), slot(u, st, "main", 1), []fenceFrame{
				rehObsTStepFrame("step_begin", h, st, "main", 1, "old-hook"),
				rehObsTStepFrame("step_begin", u, st, "main", 1, "old-hook"),
				rehObsTEndFrame(u, st, "main", 1, "old-hook", new(uint64(0)), nil),
				rehObsTEndFrame(h, st, "main", 1, "old-hook", new(uint64(1)), nil),
				rehObsTSlotFrame("slot_end", u, st, "main", 1),
				rehObsTSlotFrame("slot_end", h, st, "main", 1),
			}),
			epochs: []uint64{1, 1, 1, 1, 1, 1, 1, 1},
			windows: []privateWindowRecord{
				rehObsTWindow(u, st, "main", 1, 1, "old-hook", 4, 5, rehObsTExit(0)),
				rehObsTWindow(h, st, "main", 1, 1, "old-hook", 3, 6, rehObsTExit(1)),
			},
		},
		"success: one slot name in two branches of a case interleaves without collision": {
			frames: slices.Concat(slot(h, st, "main", 1), slot(h, ks, "main", 1), []fenceFrame{
				rehObsTStepFrame("step_begin", h, st, "main", 1, "forward"),
				rehObsTStepFrame("step_begin", h, ks, "main", 1, "forward"),
				rehObsTEndFrame(h, ks, "main", 1, "forward", new(uint64(0)), nil),
				rehObsTEndFrame(h, st, "main", 1, "forward", new(uint64(0)), nil),
				rehObsTSlotFrame("slot_end", h, ks, "main", 1),
				rehObsTSlotFrame("slot_end", h, st, "main", 1),
			}),
			epochs: []uint64{1, 1, 1, 1, 1, 1, 1, 1},
			windows: []privateWindowRecord{
				rehObsTWindow(h, ks, "main", 1, 1, "forward", 4, 5, rehObsTExit(0)),
				rehObsTWindow(h, st, "main", 1, 1, "forward", 3, 6, rehObsTExit(0)),
			},
		},
		"success: an end frame without an exit or a signal is an unknown claim": {
			frames: slices.Concat(slot(h, st, "main", 1), []fenceFrame{
				rehObsTStepFrame("step_begin", h, st, "main", 1, "disable-old"),
				rehObsTEndFrame(h, st, "main", 1, "disable-old", nil, nil),
				rehObsTSlotFrame("slot_end", h, st, "main", 1),
			}),
			epochs:  []uint64{1, 1, 1, 1},
			windows: []privateWindowRecord{rehObsTWindow(h, st, "main", 1, 1, "disable-old", 2, 3, privateClaim{Kind: "unknown"})},
		},
		"success: a reported signal is kept as the claim": {
			frames: slices.Concat(slot(h, st, "main", 1), []fenceFrame{
				rehObsTStepFrame("step_begin", h, st, "main", 1, "node-stop"),
				rehObsTEndFrame(h, st, "main", 1, "node-stop", nil, new(uint64(9))),
				rehObsTSlotFrame("slot_end", h, st, "main", 1),
			}),
			epochs:  []uint64{1, 1, 1, 1},
			windows: []privateWindowRecord{rehObsTWindow(h, st, "main", 1, 1, "node-stop", 2, 3, privateClaim{Kind: "reported", Signal: new(uint64(9))})},
		},
		"success: the end frame's hook claims are kept in frame order and never filled in": {
			frames: slices.Concat(slot(h, st, "main", 1), []fenceFrame{
				rehObsTStepFrame("step_begin", h, st, "main", 1, "old-hook"),
				func() fenceFrame {
					f := rehObsTEndFrame(h, st, "main", 1, "old-hook", new(uint64(0)), nil)
					f.Hooks = []privateClaim{{Kind: "reported", Exit: new(uint64(2))}, {Kind: "logical"}, {Kind: "unknown"}}
					return f
				}(),
				rehObsTSlotFrame("slot_end", h, st, "main", 1),
			}),
			epochs: []uint64{1, 1, 1, 1},
			windows: []privateWindowRecord{func() privateWindowRecord {
				w := rehObsTWindow(h, st, "main", 1, 1, "old-hook", 2, 3, rehObsTExit(0))
				w.Hooks = []privateClaim{{Kind: "reported", Exit: new(uint64(2))}, {Kind: "logical"}, {Kind: "unknown"}}
				return w
			}()},
		},
		"success: a slot opened and closed without a step closes no window": {
			frames: slices.Concat(slot(h, st, "probe", 1), []fenceFrame{rehObsTSlotFrame("slot_end", h, st, "probe", 1)}),
			epochs: []uint64{1, 1},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			l := newFenceLedger()
			epochs, refusedAt, err := rehObsTApply(l, tt.frames)
			if refusedAt != -1 {
				t.Fatalf("frame %d (%+v) refused: %v", refusedAt, tt.frames[refusedAt], err)
			}
			if diff := gocmp.Diff(tt.epochs, epochs); diff != "" {
				t.Errorf("edge epochs mismatch (-want +got):\n%s", diff)
			}
			windows, err := l.finish()
			if err != nil {
				t.Fatalf("finish: %v", err)
			}
			if diff := gocmp.Diff(tt.windows, windows); diff != "" {
				t.Fatalf("closed windows mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestFenceLedgerClosedWindowEdge(t *testing.T) {
	tests := map[string]struct {
		before  []fenceFrame
		end     fenceFrame
		at      uint64
		want    privateWindowRecord
		members map[string]any
	}{
		"success: a step_end returns its closed window with every member of the private window line": {
			before: []fenceFrame{
				rehObsTSlotFrame("slot_begin", "hosts", "start", "main", 1),
				rehObsTStepFrame("step_begin", "hosts", "start", "main", 1, "old-hook"),
			},
			end:  rehObsTEndFrame("hosts", "start", "main", 1, "old-hook", new(uint64(0)), nil),
			at:   7,
			want: rehObsTWindow("hosts", "start", "main", 1, 1, "old-hook", 2, 7, rehObsTExit(0)),
			members: map[string]any{
				"case": "hosts", "branch": "start", "slot": "main", "epoch": float64(1), "seq": float64(1),
				"step": "old-hook", "operation": "old-hook", "cwd": "/stage/slots/hosts-start/main/proj",
				"span":  map[string]any{"begin": float64(2), "end": float64(7)},
				"claim": map[string]any{"kind": "reported", "exit": float64(0), "signal": nil},
				"hooks": []any{},
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			l := newFenceLedger()
			if _, refusedAt, err := rehObsTApply(l, tt.before); refusedAt != -1 {
				t.Fatalf("frame %d refused: %v", refusedAt, err)
			}
			edge, err := l.apply(tt.end, tt.at)
			if err != nil {
				t.Fatalf("step_end refused: %v", err)
			}
			if diff := gocmp.Diff(fenceEdge{Epoch: tt.want.Epoch, Closed: &tt.want}, edge); diff != "" {
				t.Fatalf("step_end edge mismatch (-want +got):\n%s", diff)
			}
			line, err := json.Marshal(edge.Closed)
			if err != nil {
				t.Fatal(err)
			}
			var got map[string]any
			if err := json.Unmarshal(line, &got); err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(tt.members, got); diff != "" {
				t.Fatalf("window line members mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestFenceLedgerRefusals(t *testing.T) {
	const h, u, st, ks = "hosts", "urls", "start", "keep-stopped"
	open := rehObsTSlotFrame("slot_begin", h, st, "main", 1)
	reopen := rehObsTSlotFrame("slot_begin", h, st, "main", 2)
	closeSlot := rehObsTSlotFrame("slot_end", h, st, "main", 1)
	begin1 := rehObsTStepFrame("step_begin", h, st, "main", 1, "old-hook")
	end1 := rehObsTEndFrame(h, st, "main", 1, "old-hook", new(uint64(0)), nil)
	edited := func(f fenceFrame, edit func(*fenceFrame)) fenceFrame {
		edit(&f)
		return f
	}
	cloneOpen := rehObsTSlotFrame("slot_begin", h, st, "clone", 1)
	tests := map[string]struct {
		frames []fenceFrame
		// refuseAt is the index of the first refused frame; len(frames) means finish refuses and len(frames)+1 means
		// afterFinish, applied after a successful finish, is refused.
		refuseAt    int
		afterFinish *fenceFrame
	}{
		"error: a frame after finish is refused":                                {frames: []fenceFrame{open, closeSlot}, refuseAt: 3, afterFinish: &reopen},
		"error: a step_begin without an open slot is refused":                   {frames: []fenceFrame{begin1}, refuseAt: 0},
		"error: a step_end without a step_begin is refused":                     {frames: []fenceFrame{open, end1}, refuseAt: 1},
		"error: a step_begin while another step is open in the slot is refused": {frames: []fenceFrame{open, begin1, rehObsTStepFrame("step_begin", h, st, "main", 2, "cold-hook")}, refuseAt: 2},
		"error: a slot_begin of an open slot is refused":                        {frames: []fenceFrame{open, reopen}, refuseAt: 1},
		"error: a step_end with another seq is refused":                         {frames: []fenceFrame{open, begin1, edited(end1, func(f *fenceFrame) { f.Seq = 2 })}, refuseAt: 2},
		"error: a step_end with another step name is refused":                   {frames: []fenceFrame{open, begin1, edited(end1, func(f *fenceFrame) { f.Step = "cold-hook" })}, refuseAt: 2},
		"error: a step_end with another operation is refused":                   {frames: []fenceFrame{open, begin1, edited(end1, func(f *fenceFrame) { f.Operation = "migrate" })}, refuseAt: 2},
		"error: a step_end with another cwd is refused":                         {frames: []fenceFrame{open, begin1, edited(end1, func(f *fenceFrame) { f.Cwd = "/stage/elsewhere" })}, refuseAt: 2},
		"error: a step_end of a case with no open slot is refused":              {frames: []fenceFrame{open, begin1, edited(end1, func(f *fenceFrame) { f.Case = u })}, refuseAt: 2},
		"error: a step_end naming the open step of another slot by its seq is refused": {
			frames:   []fenceFrame{open, cloneOpen, begin1, edited(end1, func(f *fenceFrame) { f.Slot = "clone" })},
			refuseAt: 3,
		},
		"error: a step_end naming the same slot in another branch is refused": {
			frames:   []fenceFrame{open, rehObsTSlotFrame("slot_begin", h, ks, "main", 1), begin1, edited(end1, func(f *fenceFrame) { f.Branch = ks })},
			refuseAt: 3,
		},
		"error: a repeated step_end after its window closed is refused": {frames: []fenceFrame{open, begin1, end1, end1}, refuseAt: 3},
		"error: a slot_end with an open step is refused":                {frames: []fenceFrame{open, begin1, closeSlot}, refuseAt: 2},
		"error: a slot_end of a slot that is not open is refused":       {frames: []fenceFrame{closeSlot}, refuseAt: 0},
		"error: a seq reused after its window closed is refused":        {frames: []fenceFrame{open, begin1, end1, begin1}, refuseAt: 3},
		"error: a seq reused in another slot of the cycle is refused": {
			frames:   []fenceFrame{open, begin1, end1, cloneOpen, edited(begin1, func(f *fenceFrame) { f.Slot = "clone" })},
			refuseAt: 4,
		},
		"error: a seq reused in a later epoch of the slot is refused":      {frames: []fenceFrame{open, begin1, end1, closeSlot, reopen, begin1}, refuseAt: 5},
		"error: an unknown operation is refused":                           {frames: []fenceFrame{open, edited(begin1, func(f *fenceFrame) { f.Op = "step_abort" })}, refuseAt: 1},
		"error: a step_begin with seq zero is refused":                     {frames: []fenceFrame{open, edited(begin1, func(f *fenceFrame) { f.Seq = 0 })}, refuseAt: 1},
		"error: a step_begin with an empty step is refused":                {frames: []fenceFrame{open, edited(begin1, func(f *fenceFrame) { f.Step = "" })}, refuseAt: 1},
		"error: finish with an open step refuses instead of discarding it": {frames: []fenceFrame{open, begin1}, refuseAt: 2},
		"error: finish with an open slot refuses":                          {frames: []fenceFrame{open, begin1, end1}, refuseAt: 3},
		"error: a first slot_begin without an epoch is refused": {
			frames: []fenceFrame{edited(open, func(f *fenceFrame) { f.Epoch = 0 })}, refuseAt: 0,
		},
		"error: a slot_begin that skips an epoch is refused": {
			frames: []fenceFrame{open, closeSlot, edited(open, func(f *fenceFrame) { f.Epoch = 3 })}, refuseAt: 2,
		},
		"error: a stale slot_begin of epoch one after the slot closed is refused": {
			frames: []fenceFrame{open, closeSlot, open}, refuseAt: 2,
		},
		"error: a stale step_end of the first opening against the reopened slot's step is refused": {
			frames:   []fenceFrame{open, begin1, end1, closeSlot, reopen, rehObsTStepFrame("step_begin", h, st, "main", 2, "old-hook"), end1},
			refuseAt: 6,
		},
		"error: a slot_end of epoch two against a slot open at epoch one is refused": {
			frames: []fenceFrame{open, edited(closeSlot, func(f *fenceFrame) { f.Epoch = 2 })}, refuseAt: 1,
		},
		"error: a stale slot_end of epoch one against the reopened idle slot is refused": {
			frames: []fenceFrame{open, closeSlot, reopen, closeSlot}, refuseAt: 3,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			l := newFenceLedger()
			_, refusedAt, err := rehObsTApply(l, tt.frames)
			if refusedAt == -1 {
				_, err = l.finish()
				refusedAt = len(tt.frames)
			}
			if refusedAt == len(tt.frames) && err == nil && tt.afterFinish != nil {
				_, err = l.apply(*tt.afterFinish, uint64(len(tt.frames)+1))
				refusedAt = len(tt.frames) + 1
			}
			if err == nil {
				t.Fatalf("every frame and finish were admitted; want refusal at %d of %d frames", tt.refuseAt, len(tt.frames))
			}
			if refusedAt != tt.refuseAt {
				t.Fatalf("first refusal at %d (%v), want at %d of %d frames", refusedAt, err, tt.refuseAt, len(tt.frames))
			}
			rehObsTRefused(t, err, "fence")
		})
	}
}

func TestReportedClaim(t *testing.T) {
	tests := map[string]struct {
		dispatched   bool
		exit, signal *uint64
		want         privateClaim
	}{
		"success: a dispatched command with exit zero reports exit zero":                {dispatched: true, exit: new(uint64(0)), want: privateClaim{Kind: "reported", Exit: new(uint64(0))}},
		"success: a dispatched command with a nonzero exit reports it":                  {dispatched: true, exit: new(uint64(3)), want: privateClaim{Kind: "reported", Exit: new(uint64(3))}},
		"success: a dispatched command ended by a signal reports the signal":            {dispatched: true, signal: new(uint64(9)), want: privateClaim{Kind: "reported", Signal: new(uint64(9))}},
		"success: a dispatched command with no reported wait is unknown, not exit zero": {dispatched: true, want: privateClaim{Kind: "unknown"}},
		"success: a command that was not dispatched is logical":                         {want: privateClaim{Kind: "logical"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if diff := gocmp.Diff(tt.want, reportedClaim(tt.dispatched, tt.exit, tt.signal)); diff != "" {
				t.Fatalf("claim mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLabelContainment(t *testing.T) {
	test := privateProc{PID: 100, Birth: 5, Exec: strings.Repeat("a", 64)}
	child := privateProc{PID: 200, Birth: 6, Exec: strings.Repeat("c", 64)}
	label := func(source string) privateContainmentLabel {
		return privateContainmentLabel{Label: "unproved", Source: source}
	}
	tests := map[string]struct {
		detached            privateProc
		inventoryAt, waitAt uint64
		want                privateContainmentLabels
	}{
		"success: another reported process is not measured and keeps its reported source": {
			detached: child, inventoryAt: 7, waitAt: 9, want: privateContainmentLabels{Detached: label("reported"), PreReturn: label("reported")},
		},
		"success: a reused fence peer pid with another birth is a reported process, not measured": {
			detached: privateProc{PID: test.PID, Birth: 8, Exec: test.Exec}, inventoryAt: 7, waitAt: 9,
			want: privateContainmentLabels{Detached: label("reported"), PreReturn: label("reported")},
		},
		"success: the fence peer reported as the detached child is unproved as the fence peer": {
			detached: test, inventoryAt: 7, waitAt: 9, want: privateContainmentLabels{Detached: label("fence-peer"), PreReturn: label("reported")},
		},
		"success: no detached child is unproved with no source": {
			inventoryAt: 7, waitAt: 9, want: privateContainmentLabels{Detached: label("none"), PreReturn: label("reported")},
		},
		"success: an inventory taken after the unit's wait is unproved as after the wait": {
			detached: child, inventoryAt: 10, waitAt: 9, want: privateContainmentLabels{Detached: label("reported"), PreReturn: label("after-wait")},
		},
		"success: an inventory at the wait's own tick is unproved as after the wait": {
			detached: child, inventoryAt: 9, waitAt: 9, want: privateContainmentLabels{Detached: label("reported"), PreReturn: label("after-wait")},
		},
		"success: no inventory is unproved with no source": {
			detached: child, waitAt: 9, want: privateContainmentLabels{Detached: label("reported"), PreReturn: label("none")},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if diff := gocmp.Diff(tt.want, labelContainment(test, tt.detached, tt.inventoryAt, tt.waitAt)); diff != "" {
				t.Fatalf("containment labels mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTHealthDoc is a relay /healthz document whose worker generation differs from its supervisorGeneration.
func rehObsTHealthDoc(supervisor string) string {
	return `{"ok":true,"generation":"` + rehObsTGenOther + `","supervisorVersion":"0.57.0","supervisorPid":4242,` +
		`"proxyRecovery":true,"supervisorGeneration":` + supervisor + `}`
}

// rehObsTHealthLimit is the 1 MiB health body limit, written independently of the product.
const rehObsTHealthLimit = 1 << 20

// rehObsTPaddedHealth is a valid health document of exactly size bytes.
func rehObsTPaddedHealth(size int) string {
	head, tail := `{"pad":"`, `","supervisorGeneration":"`+rehObsTGen+`"}`
	return head + strings.Repeat("x", size-len(head)-len(tail)) + tail
}

func TestParseHealthGeneration(t *testing.T) {
	q := `"` + rehObsTGen + `"`
	tests := map[string]struct {
		body string
		want string
	}{
		"success: the relay document yields supervisorGeneration, not the worker generation": {body: rehObsTHealthDoc(q), want: rehObsTGen},
		"success: a final LF is insignificant whitespace":                                    {body: rehObsTHealthDoc(q) + "\n", want: rehObsTGen},
		"success: a body of exactly the health limit is read":                                {body: rehObsTPaddedHealth(rehObsTHealthLimit), want: rehObsTGen},
		"success: a nested member of the same name is not the top-level one": {
			body: `{"worker":{"supervisorGeneration":"` + rehObsTGenOther + `"},"supervisorGeneration":` + q + `}`, want: rehObsTGen,
		},
		"error: a worker generation without supervisorGeneration is refused":               {body: `{"ok":true,"generation":` + q + `}`},
		"error: an empty supervisorGeneration beside a valid worker generation is refused": {body: `{"generation":` + q + `,"supervisorGeneration":""}`},
		"error: a null supervisorGeneration is refused":                                    {body: rehObsTHealthDoc(`null`)},
		"error: a top-level null is refused":                                               {body: `null`},
		"error: a supervisorGeneration spelled with another case is refused":               {body: `{"SupervisorGeneration":` + q + `}`},
		"error: an uppercase generation is refused":                                        {body: rehObsTHealthDoc(`"` + strings.ToUpper(rehObsTGen) + `"`)},
		"error: a version-1 UUID is refused":                                               {body: rehObsTHealthDoc(`"ad2a0d4d-e6cb-1e3e-8595-e4f7268c6859"`)},
		"error: a UUID of another variant is refused":                                      {body: rehObsTHealthDoc(`"ad2a0d4d-e6cb-4e3e-c595-e4f7268c6859"`)},
		"error: a UUID one character short is refused":                                     {body: rehObsTHealthDoc(`"ad2a0d4d-e6cb-4e3e-8595-e4f7268c685"`)},
		"error: a UUID with a character that is not hex is refused":                        {body: rehObsTHealthDoc(`"ad2a0d4d-e6cb-4e3e-8595-e4f7268c685g"`)},
		"error: a UUID with a misplaced hyphen is refused":                                 {body: rehObsTHealthDoc(`"ad2a0d4de-6cb-4e3e-8595-e4f7268c6859"`)},
		"error: a repeated supervisorGeneration member is refused":                         {body: `{"supervisorGeneration":` + q + `,"supervisorGeneration":"` + rehObsTGenOther + `"}`},
		"error: a repeated unrelated top-level member is refused":                          {body: `{"a":1,"a":2,"supervisorGeneration":` + q + `}`},
		"error: a repeated member spelled with an escape is refused": {
			body: `{"supervisorGeneration":` + q + `,"supervisor` + "\\u0047" + `eneration":"` + rehObsTGenOther + `"}`,
		},
		"error: a repeated member in a nested object is refused":        {body: `{"supervisorGeneration":` + q + `,"worker":{"a":1,"a":2}}`},
		"error: a second document after the first is refused":           {body: rehObsTHealthDoc(q) + `{}`},
		"error: trailing bytes after the document are refused":          {body: rehObsTHealthDoc(q) + `x`},
		"error: a top-level array is refused":                           {body: `[{"supervisorGeneration":` + q + `}]`},
		"error: a generation only inside a nested object is refused":    {body: `{"worker":{"supervisorGeneration":` + q + `}}`},
		"error: invalid UTF-8 is refused":                               {body: `{"supervisorGeneration":` + q + `,"note":"` + "\xff" + `"}`},
		"error: a body one byte over the health limit is refused":       {body: rehObsTPaddedHealth(rehObsTHealthLimit + 1)},
		"error: a limit-sized document followed by one byte is refused": {body: rehObsTPaddedHealth(rehObsTHealthLimit) + " "},
		"error: an empty body is refused":                               {body: ""},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := parseHealthGeneration([]byte(tt.body))
			if tt.want == "" {
				rehObsTRefused(t, err, "health")
				return
			}
			if err != nil {
				t.Fatalf("parseHealthGeneration: %v", err)
			}
			if got != tt.want {
				t.Fatalf("generation = %q, want %q", got, tt.want)
			}
		})
	}
}

// Mirrors of the migration journal records, in their encoding order, so that the journal specimens are written in
// the canonical encoding the replay requires.
type (
	rehObsTJournalImage struct {
		Kind   string  `json:"kind"`
		Mode   uint32  `json:"mode"`
		SHA256 *string `json:"sha256"`
	}
	rehObsTJournalAlias struct {
		Path string  `json:"path"`
		Link *string `json:"link"`
	}
	rehObsTJournalItem struct {
		ID        uint64                `json:"id"`
		Role      string                `json:"role"`
		Path      string                `json:"path"`
		Target    string                `json:"target"`
		Link      *string               `json:"link"`
		Aliases   []rehObsTJournalAlias `json:"aliases"`
		LinkGroup uint64                `json:"linkGroup"`
		Before    rehObsTJournalImage   `json:"before"`
		After     rehObsTJournalImage   `json:"after"`
	}
	rehObsTJournalManifest struct {
		Schema     int64                `json:"schema"`
		EndState   string               `json:"endState"`
		OldCLI     string               `json:"oldCLI"`
		ProjectDir string               `json:"projectDir"`
		Items      []rehObsTJournalItem `json:"items"`
	}
	rehObsTJournalEvent struct {
		Seq        uint64  `json:"seq"`
		Action     string  `json:"action"`
		Op         string  `json:"op"`
		Item       uint64  `json:"item"`
		Pre        *string `json:"pre"`
		Post       *string `json:"post"`
		Generation *string `json:"generation"`
	}
)

// rehObsTHistory selects the replay a journal specimen records.
type rehObsTHistory int

const (
	// rehObsTKeepStoppedCommitted is a committed keep-stopped migration.
	rehObsTKeepStoppedCommitted rehObsTHistory = iota
	// rehObsTStartCommitted is a committed start migration with its start generation.
	rehObsTStartCommitted
	// rehObsTStartPending is a start migration whose start intent has no result.
	rehObsTStartPending
	// rehObsTForwardOpen is a migration whose first effect intent has no result: unfinished.
	rehObsTForwardOpen
	// rehObsTRolledBack is a keep-stopped migration reversed by the operator and rolled back.
	rehObsTRolledBack
)

// Journal names in the canonical UTC layout of the migration root, and the paths the specimens record.
const (
	rehObsTJournalEarly = "20261202T120000.000000000Z"
	rehObsTJournalLate  = "20261202T130000.000000000Z"
	rehObsTJournalState = "/stage/slots/hosts-start/main/home/.claude/model-gateway"
	rehObsTJournalProj  = "/stage/slots/hosts-start/main/proj"
)

// rehObsTJournal returns the manifest and events of a valid journal of the given replay, built from the migration
// journal grammar: one stable executable, launcher, updater and stop marker, each applied in order, then for a start
// migration the start with generation gen, then the commit; or, for a rollback, an operator reversal that restores the
// four items from the last and ends rolled back. The builder replays its own output and fails the row if the specimen
// is not the replay it names, so a broken fixture never passes for an observer result.
func rehObsTJournal(t testing.TB, kind rehObsTHistory, gen string) (manifest, events []byte) {
	t.Helper()
	digest := func(c string) *string { return new(strings.Repeat(c, 64)) }
	absent := rehObsTJournalImage{Kind: "absent"}
	endState := "keep-stopped"
	if kind == rehObsTStartCommitted || kind == rehObsTStartPending || kind == rehObsTForwardOpen {
		endState = "start"
	}
	marker := rehObsTJournalImage{Kind: "regular", Mode: 0o600, SHA256: digest("4")}
	if endState == "start" {
		marker = absent
	}
	items := []rehObsTJournalItem{
		{ID: 1, Role: "stable", After: rehObsTJournalImage{Kind: "regular", Mode: 0o755, SHA256: digest("1")}},
		{ID: 2, Role: "launcher", After: rehObsTJournalImage{Kind: "regular", Mode: 0o600, SHA256: digest("2")}},
		{ID: 3, Role: "updater", After: rehObsTJournalImage{Kind: "regular", Mode: 0o600, SHA256: digest("3")}},
		{ID: 4, Role: "marker", After: marker},
	}
	for i, name := range []string{"bin/model-gateway", "bin/launcher", "bin/updater", "intentionally-stopped.json"} {
		items[i].Path = rehObsTJournalState + "/" + name
		items[i].Target = items[i].Path
		items[i].Before = absent
	}
	m, err := json.Marshal(&rehObsTJournalManifest{Schema: 1, EndState: endState, OldCLI: "/usr/local/bin/claude-code-proxy", ProjectDir: rehObsTJournalProj, Items: items})
	if err != nil {
		t.Fatalf("marshal journal manifest: %v", err)
	}
	var evs []rehObsTJournalEvent
	add := func(action, op string, item uint64, pre, post, generation *string) {
		evs = append(evs, rehObsTJournalEvent{Seq: uint64(len(evs) + 1), Action: action, Op: op, Item: item, Pre: pre, Post: post, Generation: generation})
	}
	ops := []string{"install", "publish", "publish", "marker"}
	for i, it := range items {
		add("intent", ops[i], it.ID, it.Before.SHA256, it.After.SHA256, nil)
		if kind == rehObsTForwardOpen {
			break
		}
		add("done", ops[i], it.ID, it.Before.SHA256, it.After.SHA256, nil)
	}
	switch kind {
	case rehObsTStartCommitted, rehObsTStartPending:
		add("intent", "start", 0, nil, nil, new(gen))
		if kind == rehObsTStartCommitted {
			add("done", "start", 0, nil, nil, new(gen))
		}
	case rehObsTRolledBack:
		add("intent", "reverse", 0, nil, nil, nil)
		add("done", "reverse", 0, nil, nil, nil)
		for _, it := range slices.Backward(items) {
			add("intent", "restore", it.ID, it.After.SHA256, it.Before.SHA256, nil)
			add("done", "restore", it.ID, it.After.SHA256, it.Before.SHA256, nil)
		}
		add("intent", "rolled-back", 0, nil, nil, nil)
		add("done", "rolled-back", 0, nil, nil, nil)
	}
	if kind == rehObsTKeepStoppedCommitted || kind == rehObsTStartCommitted {
		add("intent", "commit", 0, nil, nil, nil)
		add("done", "commit", 0, nil, nil, nil)
	}
	for i := range evs {
		line, err := json.Marshal(&evs[i])
		if err != nil {
			t.Fatalf("marshal journal event: %v", err)
		}
		events = append(append(events, line...), '\n')
	}
	manifest = append(m, '\n')
	want := map[rehObsTHistory]struct{ phase, pending string }{
		rehObsTKeepStoppedCommitted: {phase: "committed"},
		rehObsTStartCommitted:       {phase: "committed"},
		rehObsTStartPending:         {phase: "forward", pending: "start"},
		rehObsTForwardOpen:          {phase: "forward", pending: "install"},
		rehObsTRolledBack:           {phase: "rolled-back"},
	}[kind]
	state, err := migrate.InspectJournal(manifest, events)
	if err != nil || state.Torn || state.Phase != want.phase || state.PendingOp != want.pending {
		t.Fatalf("journal specimen %d does not replay as %+v: state %+v, error %v\nmanifest: %s\nevents:\n%s", kind, want, state, err, manifest, events)
	}
	return manifest, events
}

// rehObsTEditLine replaces line n (from 0) of LF-terminated data with edit of it.
func rehObsTEditLine(data []byte, n int, edit func(string) string) []byte {
	lines := strings.SplitAfter(string(data), "\n")
	lines[n] = edit(strings.TrimSuffix(lines[n], "\n")) + "\n"
	return []byte(strings.Join(lines, ""))
}

// rehObsTJournalFile is one journal of a migration root listing for selectJournalHistory.
type rehObsTJournalFile struct {
	manifest, events []byte
	err              error
}

// rehObsTSelection is one listing a selection row hands to selectJournalHistory, with what it must yield.
type rehObsTSelection struct {
	names    []string
	journals map[string]rehObsTJournalFile
	want     journalHistory
	reads    []string
	refuse   bool
}

func TestSelectJournalHistory(t *testing.T) {
	committed := func(name, endState string, j rehObsTJournalFile, gen string) journalHistory {
		return journalHistory{
			Name:       name,
			State:      migrate.JournalState{Phase: "committed", EndState: endState, ProjectDir: rehObsTJournalProj, ValidBytes: len(j.events)},
			Generation: gen, Manifest: j.manifest, Events: j.events,
		}
	}
	spec := func(t *testing.T, kind rehObsTHistory, gen string) rehObsTJournalFile {
		m, e := rehObsTJournal(t, kind, gen)
		return rehObsTJournalFile{manifest: m, events: e}
	}
	one := func(j rehObsTJournalFile) map[string]rehObsTJournalFile {
		return map[string]rehObsTJournalFile{rehObsTJournalEarly: j}
	}
	early := []string{rehObsTJournalEarly}
	both := []string{rehObsTJournalEarly, rehObsTJournalLate}
	many := func(t *testing.T, n int) rehObsTSelection {
		in := rehObsTSelection{journals: map[string]rehObsTJournalFile{}}
		j := spec(t, rehObsTKeepStoppedCommitted, "")
		for i := range n {
			name := fmt.Sprintf("20261202T12%02d00.000000000Z", i)
			in.names, in.reads = append(in.names, name), append(in.reads, name)
			in.journals[name] = j
		}
		in.want = committed(in.names[n-1], "keep-stopped", j, "")
		return in
	}
	tests := map[string]func(t *testing.T) rehObsTSelection{
		"success: an empty listing is an absent history": func(*testing.T) rehObsTSelection {
			return rehObsTSelection{want: journalHistory{Absent: true}}
		},
		"success: a listing of only a preparation is absent and the preparation is not read": func(*testing.T) rehObsTSelection {
			return rehObsTSelection{names: []string{".preparing-a1b2"}, want: journalHistory{Absent: true}}
		},
		"success: one committed keep-stopped journal has no generation": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			return rehObsTSelection{names: early, journals: one(j), want: committed(rehObsTJournalEarly, "keep-stopped", j, ""), reads: early}
		},
		"success: a committed start journal carries the generation of its validated start": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTStartCommitted, rehObsTGen)
			return rehObsTSelection{names: early, journals: one(j), want: committed(rehObsTJournalEarly, "start", j, rehObsTGen), reads: early}
		},
		"success: a pending start is read from the validated events": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTStartPending, rehObsTGen)
			return rehObsTSelection{names: early, journals: one(j), reads: early, want: journalHistory{
				Name:       rehObsTJournalEarly,
				State:      migrate.JournalState{Phase: "forward", EndState: "start", ProjectDir: rehObsTJournalProj, PendingOp: "start", ValidBytes: len(j.events)},
				Generation: rehObsTGen, Manifest: j.manifest, Events: j.events,
			}}
		},
		"success: a rolled-back latest journal is selected": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTRolledBack, "")
			return rehObsTSelection{names: early, journals: one(j), reads: early, want: journalHistory{
				Name:     rehObsTJournalEarly,
				State:    migrate.JournalState{Phase: "rolled-back", EndState: "keep-stopped", ProjectDir: rehObsTJournalProj, ValidBytes: len(j.events)},
				Manifest: j.manifest, Events: j.events,
			}}
		},
		"success: an older rolled-back journal before a later committed one is finished": func(t *testing.T) rehObsTSelection {
			late := spec(t, rehObsTStartCommitted, rehObsTGenOther)
			return rehObsTSelection{
				names: both, reads: both, want: committed(rehObsTJournalLate, "start", late, rehObsTGenOther),
				journals: map[string]rehObsTJournalFile{rehObsTJournalEarly: spec(t, rehObsTRolledBack, ""), rehObsTJournalLate: late},
			}
		},
		"success: the later of two finished journals is selected whatever the listing order": func(t *testing.T) rehObsTSelection {
			late := spec(t, rehObsTStartCommitted, rehObsTGenOther)
			return rehObsTSelection{
				names: []string{rehObsTJournalLate, rehObsTJournalEarly}, reads: both, want: committed(rehObsTJournalLate, "start", late, rehObsTGenOther),
				journals: map[string]rehObsTJournalFile{rehObsTJournalEarly: spec(t, rehObsTKeepStoppedCommitted, ""), rehObsTJournalLate: late},
			}
		},
		"success: a preparation beside a journal is skipped unread": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			return rehObsTSelection{names: []string{".preparing-a1b2", rehObsTJournalEarly}, journals: one(j), want: committed(rehObsTJournalEarly, "keep-stopped", j, ""), reads: early}
		},
		"success: exactly the entry budget of journals is read": func(t *testing.T) rehObsTSelection { return many(t, 4) },
		"error: one entry over the budget is refused before anything is read": func(t *testing.T) rehObsTSelection {
			in := many(t, 5)
			in.refuse, in.reads = true, []string{}
			return in
		},
		"error: an entry that is not a journal name beside a valid journal is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			return rehObsTSelection{names: []string{rehObsTJournalEarly, "zz-not-a-journal"}, journals: map[string]rehObsTJournalFile{rehObsTJournalEarly: j, "zz-not-a-journal": j}, refuse: true}
		},
		"error: a hidden entry that is not a preparation is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			return rehObsTSelection{names: []string{rehObsTJournalEarly, ".hidden"}, journals: map[string]rehObsTJournalFile{rehObsTJournalEarly: j, ".hidden": j}, refuse: true}
		},
		"error: a timestamp in a non-canonical spelling is refused": func(t *testing.T) rehObsTSelection {
			return rehObsTSelection{names: []string{"20261202T130000Z"}, journals: map[string]rehObsTJournalFile{"20261202T130000Z": spec(t, rehObsTKeepStoppedCommitted, "")}, refuse: true}
		},
		"error: an older unfinished journal before a later committed one is ambiguous": func(t *testing.T) rehObsTSelection {
			return rehObsTSelection{names: both, refuse: true, journals: map[string]rehObsTJournalFile{
				rehObsTJournalEarly: spec(t, rehObsTForwardOpen, rehObsTGen), rehObsTJournalLate: spec(t, rehObsTKeepStoppedCommitted, ""),
			}}
		},
		"error: an older torn journal before a later committed one is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			torn := rehObsTJournalFile{manifest: j.manifest, events: append(slices.Clone(j.events), `{"seq":11,"action":"intent"`...)}
			return rehObsTSelection{names: both, refuse: true, journals: map[string]rehObsTJournalFile{rehObsTJournalEarly: torn, rehObsTJournalLate: j}}
		},
		"error: an older invalid journal before a later committed one is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			bad := rehObsTJournalFile{manifest: []byte("{}\n"), events: j.events}
			return rehObsTSelection{names: both, refuse: true, journals: map[string]rehObsTJournalFile{rehObsTJournalEarly: bad, rehObsTJournalLate: j}}
		},
		"error: a torn latest journal is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			j.events = append(slices.Clone(j.events), `{"seq":11,"action":"intent"`...)
			return rehObsTSelection{names: early, journals: one(j), refuse: true}
		},
		"error: an event with one unknown member is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			j.events = rehObsTEditLine(j.events, 4, func(l string) string { return strings.TrimSuffix(l, "}") + `,"note":1}` })
			return rehObsTSelection{names: early, journals: one(j), refuse: true}
		},
		"error: an event with its members out of canonical order is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			j.events = rehObsTEditLine(j.events, 4, func(l string) string {
				return strings.Replace(l, `"action":"intent","op":"publish"`, `"op":"publish","action":"intent"`, 1)
			})
			return rehObsTSelection{names: early, journals: one(j), refuse: true}
		},
		"error: events out of sequence order are refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			lines := strings.SplitAfter(string(j.events), "\n")
			lines[0], lines[1] = lines[1], lines[0]
			j.events = []byte(strings.Join(lines, ""))
			return rehObsTSelection{names: early, journals: one(j), refuse: true}
		},
		"error: a result without its intent is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			j.events = []byte(`{"seq":1,"action":"done","op":"install","item":1,"pre":null,"post":"` + strings.Repeat("1", 64) + `","generation":null}` + "\n")
			return rehObsTSelection{names: early, journals: one(j), refuse: true}
		},
		"error: a manifest with a repeated member is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			j.manifest = []byte(strings.Replace(string(j.manifest), `{"schema":1,`, `{"schema":1,"schema":1,`, 1))
			return rehObsTSelection{names: early, journals: one(j), refuse: true}
		},
		"error: a manifest without its final LF is refused": func(t *testing.T) rehObsTSelection {
			j := spec(t, rehObsTKeepStoppedCommitted, "")
			j.manifest = j.manifest[:len(j.manifest)-1]
			return rehObsTSelection{names: early, journals: one(j), refuse: true}
		},
		"error: an unreadable journal is an invalid history, not an absent one": func(*testing.T) rehObsTSelection {
			return rehObsTSelection{names: early, journals: one(rehObsTJournalFile{err: errors.New("events.jsonl: permission denied")}), refuse: true}
		},
	}
	for name, build := range tests {
		t.Run(name, func(t *testing.T) {
			tt := build(t)
			reads := []string{}
			read := func(name string) ([]byte, []byte, error) {
				reads = append(reads, name)
				j, ok := tt.journals[name]
				if !ok {
					return nil, nil, fmt.Errorf("journal %q is not in the listing fixture", name)
				}
				return j.manifest, j.events, j.err
			}
			got, err := selectJournalHistory(tt.names, 4, read)
			if tt.refuse {
				rehObsTRefused(t, err, "journal")
				if tt.reads != nil && !slices.Equal(tt.reads, reads) {
					t.Fatalf("journals read %q, want %q", reads, tt.reads)
				}
				return
			}
			if err != nil {
				t.Fatalf("selectJournalHistory: %v", err)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("history mismatch (-want +got):\n%s", diff)
			}
			slices.Sort(reads)
			if diff := gocmp.Diff(append([]string{}, tt.reads...), reads); diff != "" {
				t.Errorf("journals read mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveOwner(t *testing.T) {
	testImage, goImage := strings.Repeat("a", 64), strings.Repeat("c", 64)
	live := []privateProc{{PID: 100, Birth: 5, Exec: testImage}, {PID: 200, Birth: 6, Exec: goImage}, {PID: 300, Birth: 7, Exec: goImage}}
	owner := privateProc{PID: 200, Birth: 6, Exec: goImage, Generation: new(rehObsTGen)}
	tests := map[string]struct {
		records []pidRecord
		gen     string
		want    *privateProc
	}{
		"success: one record with the generation names its live process":                         {records: []pidRecord{{PID: 200, Generation: rehObsTGen}}, gen: rehObsTGen, want: &owner},
		"success: guardian and shim records naming the same live process count once":             {records: []pidRecord{{PID: 200, Generation: rehObsTGen}, {PID: 200, Generation: rehObsTGen}}, gen: rehObsTGen, want: &owner},
		"success: a record with another generation beside the matching one is ignored":           {records: []pidRecord{{PID: 300, Generation: rehObsTGenOther}, {PID: 200, Generation: rehObsTGen}}, gen: rehObsTGen, want: &owner},
		"error: no record with the generation is refused without falling back to a live process": {records: []pidRecord{{PID: 200, Generation: rehObsTGenOther}}, gen: rehObsTGen},
		"error: a record with an empty generation names no owner":                                {records: []pidRecord{{PID: 200}}, gen: rehObsTGen},
		"error: matching records that name two live processes are ambiguous":                     {records: []pidRecord{{PID: 200, Generation: rehObsTGen}, {PID: 300, Generation: rehObsTGen}}, gen: rehObsTGen},
		"error: a matching record whose process is not live is refused":                          {records: []pidRecord{{PID: 400, Generation: rehObsTGen}}, gen: rehObsTGen},
		"error: an empty generation is refused even when a record carries none":                  {records: []pidRecord{{PID: 200}}, gen: ""},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := resolveOwner(tt.records, slices.Clone(live), tt.gen)
			if tt.want == nil {
				rehObsTRefused(t, err, "identity")
				return
			}
			if err != nil {
				t.Fatalf("resolveOwner: %v", err)
			}
			if diff := gocmp.Diff(*tt.want, got); diff != "" {
				t.Fatalf("owner mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestPrivateWindowsName pins the file name of the private window stream that the Linux intake rows read by literal.
func TestPrivateWindowsName(t *testing.T) {
	tests := map[string]struct {
		want string
	}{
		"success: the window stream is windows.jsonl": {want: "windows.jsonl"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if diff := gocmp.Diff(tt.want, privateWindowsName); diff != "" {
				t.Errorf("window stream name mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestObserverJournalLimits pins the observer's journal limits, declared once in the carrier, as independent literals.
func TestObserverJournalLimits(t *testing.T) {
	type limits struct {
		Manifest, Events, Entries int
	}
	tests := map[string]struct {
		want limits
	}{
		"success: a manifest holds at most one mebibyte, an events file sixteen and a root sixty-four entries": {
			want: limits{Manifest: 1048576, Events: 16777216, Entries: 64},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := limits{Manifest: observeMaxJournalManifest, Events: observeMaxJournalEvents, Entries: observeMaxJournalEntries}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("journal limits mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
