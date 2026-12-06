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

package migrate_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// seamTPublicPort returns, in decimal, a loopback port that nothing listens on while the row runs. The number comes
// from gatewaytest.ReservePort, which the process tests of every package share, so no cooperating test process is
// handed it while the row holds its lock. The row then binds 127.0.0.1 and that number, without SO_REUSEADDR, on a
// socket that never listens, and keeps the lock and the socket until its cleanup; a failed bind fails the row. The held
// socket covers only the IPv4 endpoint 127.0.0.1 and the number, and a connection to it is refused. The row runs no
// guardian, so nothing answers for the port.
func seamTPublicPort(t *testing.T) string {
	t.Helper()
	port := gatewaytest.ReservePort(t, os.TempDir())
	// Close-on-exec is set under the fork lock, as the net package does, so that no child inherits the socket. Only raw
	// system calls run while the lock is held.
	syscall.ForkLock.RLock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, syscall.IPPROTO_TCP)
	if err == nil {
		syscall.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("socket(AF_INET, SOCK_STREAM): %v", err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(fd); err != nil {
			t.Errorf("close the socket that holds the row's port: %v", err)
		}
	})
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("bind 127.0.0.1:%d, the number the shared allocator reserved: %v", port, err)
	}
	return strconv.Itoa(port)
}

// outside lists, sorted and once each, the names asked that seamTAllowedNames does not hold.
func (in *seamTInput) outside() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	var names []string
	for _, name := range in.asked {
		if _, ok := seamTAllowedNames[name]; !ok && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// seamTSetObserver sets cli.Process.ObserveMigration, reached by name so that the rows compile before it exists.
func seamTSetObserver(t *testing.T, p *cli.Process, observe migrate.EffectObserver) {
	t.Helper()
	field := reflect.ValueOf(p).Elem().FieldByName("ObserveMigration")
	if !field.IsValid() {
		t.Fatalf("cli.Process has no field ObserveMigration")
	}
	if field.Type() != reflect.TypeFor[migrate.EffectObserver]() {
		t.Fatalf("cli.Process.ObserveMigration has type %v, want migrate.EffectObserver", field.Type())
	}
	if !field.IsNil() {
		t.Fatalf("cli.Process.ObserveMigration is not nil by default")
	}
	field.Set(reflect.ValueOf(observe))
}

// seamTRollbackArgv is the admitted command of the routing rows.
var seamTRollbackArgv = []string{"model-gateway", "migrate", "--rollback"}

// seamTCommitted commits the layout with the engine and returns the number of journal lines it wrote.
func seamTCommitted(t *testing.T, f *seamTFixture) uint64 {
	t.Helper()
	if out := seamTForward(t, f, nil, f.effects()); out.Code != 0 {
		t.Fatalf("forward run before the rollback: %+v", out)
	}
	events, err := seamTEvents(f)
	if err != nil {
		t.Fatalf("events before the rollback: %v", err)
	}
	return uint64(len(events))
}

// seamTCommandRollback commits the layout with the engine, then runs migrate --rollback through the command with
// its real dependencies, the synthetic input in and the row's cancellable context. The input carries the public port
// its row configured, and the fixture holds no guardian record, so the command finds no gateway to keep running.
// observe, when non-nil, is set as the command's observer.
func seamTCommandRollback(t *testing.T, f *seamTFixture, col *seamTCollector, observe migrate.EffectObserver, in *seamTInput) (seamTOutcome, uint64) {
	t.Helper()
	linesBefore := seamTCommitted(t, f)
	p := f.process(in)
	if observe != nil {
		seamTSetObserver(t, &p, observe)
	}
	got := seamTRunToEnd(t, col, "migrate --rollback", func(ctx context.Context, out, errOut io.Writer) int {
		return cli.RunProcessContext(ctx, seamTRollbackArgv, strings.NewReader(""), out, errOut, p)
	})
	return got, linesBefore
}

func TestEffectObserverRoutedFromProcess(t *testing.T) {
	tests := map[string]seamTLayout{
		"success: migrate --rollback after keep-stopped reports every checkpoint, registered shape": {shape: seamTRegistered, endState: "keep-stopped", marker: true},
		"success: migrate --rollback after keep-stopped reports every checkpoint, project shape":    {shape: seamTProject, endState: "keep-stopped"},
	}
	for name, l := range tests {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), l)
			col := &seamTCollector{}
			sc := seamTScenario{layout: l, rollback: true}
			got, linesBefore := seamTCommandRollback(t, f, col, col.observe, &seamTInput{port: seamTPublicPort(t)})
			seamTCheckOutcome(t, "migrate --rollback", sc, f, got)
			col.checkStrays(t)
			frames, _, _ := col.snapshot()
			if diff := gocmp.Diff(seamTWantFrames(sc, f.items, linesBefore), frames); diff != "" {
				t.Errorf("frames delivered to Process.ObserveMigration (-want +got):\n%s", diff)
			}
			if phase := seamTJournalPhase(t, f); phase != "rolled-back" {
				t.Errorf("journal ends %q, want rolled-back", phase)
			}
			seamTCheckRestored(t, f)
		})
	}
}

// seamTCheckRestored requires every destination of the fixture to be back at its pre-image.
func seamTCheckRestored(t *testing.T, f *seamTFixture) {
	t.Helper()
	for _, it := range f.items {
		im, err := seamTImageOf(it.Path)
		if err != nil {
			t.Fatalf("image of %s: %v", it.Path, err)
		}
		if msg := it.Before.mismatch(im); msg != "" {
			t.Errorf("%s after the rollback: %s", it.Path, msg)
		}
	}
}

// TestEffectObserverCancellation pins that the command's context reaches the migration: a rollback parked at a
// checkpoint, whose context is then cancelled and whose observer is then released, ends at its next cancellation
// point, refused, with nothing done after the checkpoint, and its goroutine is joined before the row returns.
func TestEffectObserverCancellation(t *testing.T) {
	tests := map[string]struct {
		layout seamTLayout
		op     string
		phase  migrate.EffectPhase
	}{
		"error: cancelling the command's context ends a rollback parked after its reversal": {
			layout: seamTLayout{shape: seamTRegistered, endState: "keep-stopped", marker: true},
			op:     "reverse",
			phase:  migrate.PhaseResultDurable,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), tt.layout)
			linesBefore := seamTCommitted(t, f)
			h := &seamTHold{op: tt.op, phase: tt.phase, reached: make(chan struct{}), release: make(chan struct{})}
			col := &seamTCollector{hold: h}
			p := f.process(&seamTInput{port: seamTPublicPort(t)})
			seamTSetObserver(t, &p, col.observe)
			r := seamTStart(t, col, func(ctx context.Context, out, errOut io.Writer) int {
				return cli.RunProcessContext(ctx, seamTRollbackArgv, strings.NewReader(""), out, errOut, p)
			})
			expired, stopTimer := r.deadline()
			defer stopTimer()
			select {
			case <-h.reached:
			case o := <-r.done:
				seamTFailOnPanic(t, "the rollback before its checkpoint", o)
				t.Fatalf("the rollback ended (%+v) without reaching %s %s", o, tt.op, tt.phase)
			case <-expired:
				r.stop(t)
				t.Fatalf("%s %s not reached before the run's deadline", tt.op, tt.phase)
			}
			r.cancel()
			h.unblock()
			got := r.wait(t, "the cancelled rollback")
			if got.Code != 1 || got.Stdout != "" {
				t.Errorf("cancelled rollback %+v, want exit status 1 (a refusal) with no stdout", got)
			}
			col.checkStrays(t)
			frames, _, _ := col.snapshot()
			want := &seamTPlan{mode: "rollback", seq: linesBefore + 1}
			want.effect(tt.op, 0)
			if diff := gocmp.Diff(want.frames, frames); diff != "" {
				t.Errorf("frames of the cancelled rollback, want none after the checkpoint (-want +got):\n%s", diff)
			}
			if phase := seamTJournalPhase(t, f); phase != "rollback" {
				t.Errorf("journal is %q after the cancelled rollback, want the reversal recorded and nothing restored (rollback)", phase)
			}
			for _, it := range f.items {
				im, err := seamTImageOf(it.Path)
				if err != nil {
					t.Fatalf("image of %s: %v", it.Path, err)
				}
				if msg := it.After.mismatch(im); msg != "" {
					t.Errorf("%s after the cancelled rollback, want its post-image: %s", it.Path, msg)
				}
			}
		})
	}
}

func TestEffectObserverHasNoProductTrigger(t *testing.T) {
	seamTNoTriggerCommandLine(t)
	t.Run("admitted rollback with and without the observer", func(t *testing.T) {
		tests := map[string]seamTLayout{
			"success: same output with Process.ObserveMigration set and nil, registered shape": {shape: seamTRegistered, endState: "keep-stopped", marker: true},
			"success: same output with Process.ObserveMigration set and nil, project shape":    {shape: seamTProject, endState: "keep-stopped", marker: true},
		}
		for name, l := range tests {
			t.Run(name, func(t *testing.T) {
				dir := filepath.Join(seamTTempDir(t), "case")
				// Both runs use one port, so that they differ only in the observer.
				port := seamTPublicPort(t)
				sc := seamTScenario{layout: l, rollback: true}
				type result struct {
					Outcome seamTOutcome
					Phase   string
				}
				runOnce := func(observe bool) (result, []migrate.EffectFrame, uint64, *seamTFixture) {
					t.Helper()
					if err := os.RemoveAll(dir); err != nil {
						t.Fatalf("RemoveAll(%s): %v", dir, err)
					}
					f := seamTNewFixture(t, dir, l)
					col := &seamTCollector{}
					var obs migrate.EffectObserver
					if observe {
						obs = col.observe
					}
					in := &seamTInput{port: port}
					got, linesBefore := seamTCommandRollback(t, f, col, obs, in)
					seamTCheckOutcome(t, fmt.Sprintf("migrate --rollback (observer set %t)", observe), sc, f, got)
					col.checkStrays(t)
					if names := in.outside(); len(names) != 0 {
						t.Errorf("migrate --rollback (observer set %t) asked for environment names outside the literal allowlist: %v", observe, names)
					}
					phase := seamTJournalPhase(t, f)
					if phase != "rolled-back" {
						t.Errorf("migrate --rollback (observer set %t): journal ends %q, want rolled-back", observe, phase)
					}
					seamTCheckRestored(t, f)
					frames, _, _ := col.snapshot()
					return result{Outcome: got, Phase: phase}, frames, linesBefore, f
				}
				without, _, _, _ := runOnce(false)
				with, frames, linesBefore, f := runOnce(true)
				if diff := gocmp.Diff(without, with); diff != "" {
					t.Errorf("run with Process.ObserveMigration set differs from one with it nil (-nil +set):\n%s", diff)
				}
				if diff := gocmp.Diff(seamTWantFrames(sc, f.items, linesBefore), frames); diff != "" {
					t.Errorf("frames delivered to Process.ObserveMigration (-want +got):\n%s", diff)
				}
			})
		}
	})
}
