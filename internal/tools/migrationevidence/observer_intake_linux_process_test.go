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

//go:build process && linux && !android

package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// rehObsTHeld is a helper child the row holds live: the observer peer helper in mode hold, connected to a socket
// server of the row that keeps the connection open until the row releases it. Its identity is measured by the row
// from procfs and from its executable's bytes, independently of the observer.
type rehObsTHeld struct {
	pid   int
	birth uint64
	exec  string
	// started is when the row started the child; its fixture deadline is rehObsTChildLimit after it.
	started time.Time
}

// identity is the child's sampled identity as the observer must record it.
func (h rehObsTHeld) identity() privateProc {
	return privateProc{PID: uint64(h.pid), Birth: h.birth, Exec: h.exec}
}

// rehObsTProcStat returns the state letter and the start time in clock ticks of process pid.
func rehObsTProcStat(pid int) (byte, uint64, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, 0, err
	}
	_, after, ok := strings.CutLast(string(data), ")")
	fields := strings.Fields(after)
	if !ok || len(fields) < 20 || len(fields[0]) != 1 {
		return 0, 0, fmt.Errorf("malformed stat %q", data)
	}
	birth, err := strconv.ParseUint(fields[19], 10, 64)
	return fields[0][0], birth, err
}

// alive is a precondition of the row, checked around the sampled interval: the child still runs under the same PID
// and birth, is not a zombie, and is far enough from its fixture deadline that the deadline cannot end it inside the
// interval. Any doubt stops the row as a failed precondition, never as evidence about the observer.
func (h rehObsTHeld) alive(t *testing.T) {
	t.Helper()
	if left := rehObsTChildLimit - time.Since(h.started); left < rehObsTBound {
		t.Fatalf("precondition: the held helper %d is %v from its fixture deadline", h.pid, left)
	}
	state, birth, err := rehObsTProcStat(h.pid)
	if err != nil || birth != h.birth || state == 'Z' || state == 'X' {
		t.Fatalf("precondition: the held helper %d is not the live child it was (state %q, birth %d, want %d): %v", h.pid, state, birth, h.birth, err)
	}
}

// rehObsTHoldChild starts the observer peer helper in mode hold through gatewaytest and returns once the helper's
// connection has been accepted and its holding line read, with its PID taken from the connection's peer credentials.
// The row owns everything it starts: the server's join is registered before the child starts, and the release that
// closes the helper's connection is registered after the child's reaping path, so on every exit of the row, fatal ones
// included, the helper is released first, then reaped, then the server is joined.
func rehObsTHoldChild(t *testing.T) rehObsTHeld {
	t.Helper()
	ln, path := rehObsTListen(t)
	type accepted struct {
		pid   int32
		first string
		err   error
	}
	acc := make(chan accepted, 1)
	stop, done := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() {
		close(stop)
		_ = ln.Close()
	})
	t.Cleanup(func() {
		release()
		if !rehObsTWaitBound(done) {
			rehObsTLeak(t)
			t.Error("the held helper's socket server did not return")
		}
	})
	go func() {
		defer close(done)
		c, err := ln.Accept()
		if err != nil {
			acc <- accepted{err: err}
			return
		}
		defer func() { _ = c.Close() }()
		var got accepted
		raw, err := c.(*net.UnixConn).SyscallConn()
		if err == nil {
			err = raw.Control(func(fd uintptr) {
				cred, cerr := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
				if cerr != nil {
					got.err = cerr
					return
				}
				got.pid = cred.Pid
			})
		}
		if err == nil && got.err == nil {
			err = c.SetReadDeadline(time.Now().Add(rehObsTBound))
		}
		if err == nil && got.err == nil {
			got.first, err = bufio.NewReader(io.LimitReader(c, 64)).ReadString('\n')
		}
		if got.err == nil {
			got.err = err
		}
		acc <- got
		<-stop
	}()
	started := time.Now()
	child := rehObsTStartChild(t, path, "hold")
	t.Cleanup(release)
	timer := time.NewTimer(rehObsTChildLimit + rehObsTBound)
	defer timer.Stop()
	var a accepted
	select {
	case a = <-acc:
	case <-timer.C:
		t.Fatalf("the held helper did not connect within %v", rehObsTChildLimit+rehObsTBound)
	}
	if a.err != nil || a.first != rehObsTHolding {
		output, _ := child.out.kept()
		t.Fatalf("the held helper is not holding its connection: first line %q, error %v\n%s", a.first, a.err, output)
	}
	if a.pid <= 0 || int(a.pid) == os.Getpid() {
		t.Fatalf("the held helper's peer credentials name PID %d, not a child of the row", a.pid)
	}
	held := rehObsTHeld{pid: int(a.pid), started: started}
	state, birth, err := rehObsTProcStat(held.pid)
	if err != nil || state == 'Z' || state == 'X' {
		t.Fatalf("the held helper %d is not live in procfs (state %q): %v", held.pid, state, err)
	}
	held.birth = birth
	exe, err := os.Open(fmt.Sprintf("/proc/%d/exe", held.pid))
	if err != nil {
		t.Fatalf("open the held helper's executable: %v", err)
	}
	defer func() { _ = exe.Close() }()
	sum := sha256.New()
	if _, err := io.Copy(sum, exe); err != nil {
		t.Fatalf("hash the held helper's executable: %v", err)
	}
	held.exec = hex.EncodeToString(sum.Sum(nil))
	return held
}

// TestObserverIntakeHealthProcess drives a Go-listener step at the ordinary main-slot key with live helper children
// of the row listed in the unit's cgroup.procs, a valid health document and a committed start of the probed
// generation. A child named alone, by the guardian or by the shim PID record with the probed generation, is the
// selected owner with its independently measured identity. Two live children named by both records are an identity
// refusal after the exact probe, with no owner record and nothing else of the refused step. Each child's liveness is
// checked right before the step_end and again after the outcome; a child that is not provably live across that
// interval stops the row as a failed precondition.
func TestObserverIntakeHealthProcess(t *testing.T) {
	rehObsTSocketParent(t)
	tests := map[string]struct {
		files   []string
		refused string
	}{
		"success: the live guardian PID-record child is selected":                                {files: []string{"guardian.pid.json"}},
		"success: the live shim PID-record child is selected":                                    {files: []string{"shim.pid.json"}},
		"error: two live PID records matching the probed generation refuse with no owner record": {files: []string{"guardian.pid.json", "shim.pid.json"}, refused: "identity"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var held []rehObsTHeld
			var records []rehObsTPIDRecord
			var members []int
			for _, file := range tt.files {
				h := rehObsTHoldChild(t)
				for _, other := range held {
					if other.pid == h.pid {
						t.Fatalf("two held helpers are PID %d", h.pid)
					}
				}
				held = append(held, h)
				records = append(records, rehObsTPIDRecord{File: file, PID: h.pid, Generation: rehEvTGenHostsStart})
				members = append(members, h.pid)
			}
			c := rehObsTHealthCase{
				listener:  "go",
				hint:      func(p, _ uint16) uint16 { return p },
				answer:    rehObsTHealthBody(rehEvTGenHostsStart),
				records:   records,
				members:   members,
				history:   []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTStartCommitted, Gen: rehEvTGenHostsStart}},
				refused:   tt.refused,
				wantDials: func(p, _ uint16) []uint16 { return []uint16{p} },
				bracket: func() {
					for _, h := range held {
						h.alive(t)
					}
				},
			}
			if tt.refused == "" {
				owner := held[0].identity()
				c.owner, c.wantEntry, c.wantHealth = &owner, rehObsTJournalEarly, true
			}
			rehObsTRunHealth(t, c)
		})
	}
}

// TestObserverIntakeSamplingProcess lists one live helper child of the row as a member of the unit that is not the
// fence peer. In the error row the wrapped procfs operations report, for that member only, an executable node other
// than the one its executable opens as; the fence peer's pin and every recheck of it stay unchanged, and the later
// pin comparison concerns the peer's PID only, so only the comparison of the opened executable with the sampled one
// can refuse. The control lists the same child with its honest sampled identity. The child's liveness is checked at
// the start of a bracket and again once the outcome is joined: in the error row the bracket starts after the admitted
// prefix, right before the step_end; in the control it starts before the first frame, so it covers the whole
// exchange. A child that is not provably live across its bracket stops the row as a failed precondition, never as
// evidence about the observer.
func TestObserverIntakeSamplingProcess(t *testing.T) {
	rehObsTSocketParent(t)
	tests := map[string]struct {
		mismatch bool
	}{
		"success: a listed member whose sampled executable is the one it opens is admitted": {},
		"error: a listed member's opened executable does not match its sampled executable":  {mismatch: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			member := rehObsTHoldChild(t)
			mode := "birth"
			if tt.mismatch {
				mode = "member-exe"
			}
			ops := rehObsTSetSampledOps(t, mode)
			if tt.mismatch {
				var st unix.Stat_t
				if err := unix.Stat(fmt.Sprintf("/proc/%d/exe", member.pid), &st); err != nil {
					t.Fatalf("stat the member's executable: %v", err)
				}
				opened := privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino}
				if sampled := rehObsTOtherNode(opened); sampled == opened {
					t.Fatalf("the sampled node %+v is the member's own executable node", sampled)
				}
				ops.exePID.Store(int64(member.pid))
			}
			in := rehObsTNewIntake(t)
			in.listMembers(t, "\n"+strconv.Itoa(member.pid))
			c := rehObsTDial(t, in.sock)
			frames := rehObsTStepFrames()
			if tt.mismatch {
				// The member must be provably the same live child right before the step_end and again once the
				// refusal is joined; otherwise a refusal could come from a vanished member rather than from the
				// opened executable, and the row stops as a failed precondition instead.
				in.refusedEnd(t, c, frames, 2, "identity", func() { member.alive(t) })
				return
			}
			member.alive(t)
			in.admit(t, c, frames)
			in.settle(t, c)
			member.alive(t)
			if gate := observePostJoinGate(in.obs, nil); gate != nil {
				t.Fatalf("post-join gate refused an honest member: %v", gate)
			}
			states := in.stream(t, privateStatesName)
			if len(states) != 1 {
				t.Fatalf("states.jsonl holds %d lines, want 1: %q", len(states), states)
			}
			var st privateStateRecord
			rehObsTDecode(t, privateStatesName, states[0], &st)
			want := []privateProc{{PID: uint64(os.Getpid()), Birth: in.self.Birth, Exec: in.self.Image}, member.identity()}
			if diff := gocmp.Diff(want, st.Live); diff != "" {
				t.Errorf("sampled members mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
