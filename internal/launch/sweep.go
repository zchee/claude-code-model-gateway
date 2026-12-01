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

package launch

import (
	"context"
	"slices"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// OrphanHandle sends at most one terminate signal through a lifetime-bound process reference.
type OrphanHandle interface {
	Terminate() error
	Close() error
}

// OrphanSweeper reaps orphaned workers from an older version beside a protected supervisor of StateDir.
type OrphanSweeper struct {
	// StateDir is the clean absolute state root whose birth directory is swept.
	StateDir string
	// Version is the sweeping gateway's version; only births of an older version are reaped.
	Version string
	// Executables are the resolved executable paths this installation launches workers from.
	Executables []string
	// Processes supplies live process evidence; nil uses procinfo.New(nil).
	Processes ownership.Processes
	// OpenHandle opens a lifetime-bound handle on pid; nil uses ownership.OpenHandle.
	OpenHandle func(pid int) (OrphanHandle, error)
}

// Sweep checks supervisor's protection and reaps eligible orphaned workers, returning the process numbers whose
// terminate signal succeeded.
func (s OrphanSweeper) Sweep(ctx context.Context, supervisor ownership.Owner) []int {
	if supervisor.Class != ownership.Ours || ctx.Err() != nil {
		return nil
	}
	births := workerproc.Births{Root: s.StateDir}
	entries, err := births.Read(ctx)
	if err != nil || ctx.Err() != nil || len(entries) == 0 {
		return nil
	}
	if !slices.ContainsFunc(entries, func(e workerproc.Stored) bool { return e.Err == nil }) {
		return nil
	}
	processes := s.Processes
	if processes == nil {
		processes = procinfo.New(nil)
	}
	openHandle := s.OpenHandle
	if openHandle == nil {
		openHandle = defaultOpenHandle
	}
	table, err := processes.Table(ctx)
	if err != nil || ctx.Err() != nil {
		return nil
	}
	supID, supErr := processes.Identity(ctx, supervisor.Record.PID)
	if ctx.Err() != nil {
		return nil
	}
	rule := workerproc.OrphanRule{
		Root:        s.StateDir,
		Version:     s.Version,
		Executables: s.Executables,
		Supervisor:  supervisor.Record,
		Table:       table,
		Fresh: workerproc.Sample{
			PID:      supervisor.Record.PID,
			Identity: supID,
			Err:      supErr,
		},
	}
	if !rule.Protected() {
		return nil
	}
	var reaped []int
	for _, entry := range entries {
		if ctx.Err() != nil {
			break
		}
		if entry.Err != nil {
			continue
		}
		if pid, signaled := sweepBirth(ctx, rule, births, processes, openHandle, entry.Birth); signaled {
			reaped = append(reaped, pid)
		}
	}
	return reaped
}

func defaultOpenHandle(pid int) (OrphanHandle, error) {
	h, err := ownership.OpenHandle(pid)
	if err != nil {
		return nil, err
	}
	return h, nil
}

func sweepBirth(
	ctx context.Context,
	rule workerproc.OrphanRule,
	births workerproc.Births,
	processes ownership.Processes,
	openHandle func(int) (OrphanHandle, error),
	b workerproc.Birth,
) (int, bool) {
	var samples workerproc.OrphanSamples
	verdict := rule.Decide(b, samples)
	if verdict == workerproc.OrphanPending {
		s, ok := sampleOrphanPID(ctx, processes, b.PID)
		if !ok {
			return 0, false
		}
		samples.Worker = s
		verdict = rule.Decide(b, samples)
	}
	if verdict == workerproc.OrphanPending {
		s, ok := sampleOrphanPID(ctx, processes, b.Parent.PID)
		if !ok {
			return 0, false
		}
		samples.Parent = s
		verdict = rule.Decide(b, samples)
	}
	if verdict == workerproc.OrphanPending {
		s, ok := sampleOrphanPID(ctx, processes, rule.Supervisor.PID)
		if !ok {
			return 0, false
		}
		samples.Supervisor = s
		verdict = rule.Decide(b, samples)
	}
	if verdict == workerproc.OrphanPending {
		if ctx.Err() != nil {
			return 0, false
		}
		h, err := openHandle(b.PID)
		if err != nil {
			return 0, false
		}
		closed := false
		closeHandle := func() {
			if !closed {
				closed = true
				_ = h.Close()
			}
		}
		defer closeHandle()

		s, ok := sampleOrphanPID(ctx, processes, b.PID)
		if !ok {
			return 0, false
		}
		samples.Recheck = s
		if rule.Decide(b, samples) != workerproc.OrphanTerminate {
			return 0, false
		}
		var sendErr error
		attempted, _ := births.Signal(ctx, b, func() error {
			sendErr = h.Terminate()
			return sendErr
		})
		closeHandle()
		if !attempted {
			return 0, false
		}
		if ctx.Err() == nil {
			afterID, afterErr := processes.Identity(ctx, b.PID)
			after := workerproc.Sample{PID: b.PID, Identity: afterID, Err: afterErr}
			if ctx.Err() == nil && workerproc.Ended(b, after) {
				_, _ = births.Retire(ctx, b)
			}
		}
		return b.PID, sendErr == nil
	}
	if verdict == workerproc.OrphanRetire && ctx.Err() == nil {
		_, _ = births.Retire(ctx, b)
	}
	return 0, false
}

func sampleOrphanPID(ctx context.Context, processes ownership.Processes, pid int) (workerproc.Sample, bool) {
	if ctx.Err() != nil {
		return workerproc.Sample{}, false
	}
	id, err := processes.Identity(ctx, pid)
	if ctx.Err() != nil {
		return workerproc.Sample{}, false
	}
	return workerproc.Sample{PID: pid, Identity: id, Err: err}, true
}
