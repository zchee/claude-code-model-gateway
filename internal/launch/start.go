// Copyright 2026 The claude-model-gateway Authors.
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
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/shimevidence"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
)

// replaceStopBudget bounds both the Unowned closed-listener observation and the public port-release wait during replace.
const replaceStopBudget = 3 * time.Second

func (g Gateway) start(ctx context.Context, req StartRequest) (Outcome, error) {
	if err := g.checkLegacy(ctx); err != nil {
		return Outcome{}, err
	}
	files := g.files()
	marked, err := files.StopMarkerPresent()
	if err != nil {
		return Outcome{}, err
	}
	// Evaluate the marker before stating the proxy binary so a marked non-resumed call refuses without probing it.
	if marked && !req.ResumeIntent {
		return Outcome{Reason: Admit(req, true, true)}, nil
	}
	_, statErr := os.Stat(g.ProxyBinary)
	if reason := Admit(req, marked, statErr == nil); reason != "" {
		return Outcome{Reason: reason}, nil
	}

	if err := g.checkLegacy(ctx); err != nil {
		return Outcome{}, err
	}
	if err := g.prepareState(); err != nil {
		return Outcome{}, err
	}

	s, expected := g.readShim(ctx)
	if err := ctx.Err(); err != nil {
		return Outcome{}, err
	}
	if !req.Quiet && g.Log != nil {
		_, _ = fmt.Fprintln(g.Log, shimstate.Describe(s, int(g.PublicPort)))
	}
	if err := ctx.Err(); err != nil {
		return Outcome{}, err
	}

	if s.State == shimstate.Starting {
		if _, err := g.Readiness.Await(ctx, nil, StartupLimit(req.Quiet, g.DrainTimeoutMS)); err != nil {
			return Outcome{}, err
		}
		if err := g.checkLegacy(ctx); err != nil {
			return Outcome{}, err
		}
		s, expected = g.readShim(ctx)
		if err := ctx.Err(); err != nil {
			return Outcome{}, err
		}
	}

	if err := g.checkLegacy(ctx); err != nil {
		return Outcome{}, err
	}
	p := Choose(req, s, g.Version, int(g.PublicPort))
	switch p.Action {
	case Refuse:
		if p.OwnerUnknownEvent != "" {
			op := req.Operation
			if op == "" {
				op = "start"
			}
			files.Record(p.OwnerUnknownEvent, map[string]any{
				"component": op,
				"pid":       os.Getpid(),
				"outcome":   "owner-unknown",
			})
		}
		if err := ctx.Err(); err != nil {
			return Outcome{}, err
		}
		return Outcome{Reason: p.Reason}, nil

	case KeepRunning:
		if p.ReapOrphans && g.Sweep != nil {
			if err := g.anchor.CheckWorkerBirths(); err != nil {
				return Outcome{}, err
			}
			g.Sweep(ctx, s.Owner)
			if err := ctx.Err(); err != nil {
				return Outcome{}, err
			}
		}
		if notice := StaleSessionNotice(g.Version, s.Health); notice != "" && g.Error != nil {
			_, _ = fmt.Fprintln(g.Error, notice)
		}
		if err := ctx.Err(); err != nil {
			return Outcome{}, err
		}
		if p.AwaitReadiness {
			return g.waitExisting(ctx, req, s.PID)
		}
		return Outcome{OK: true}, nil

	case WaitForRunning:
		return g.waitExisting(ctx, req, s.PID)

	case Replace:
		return g.replaceAndLaunch(ctx, req, files, p, expected)
	}
	return Outcome{}, nil
}

func (g Gateway) prepareState() error {
	if g.anchor == nil {
		for _, dir := range []string{g.StateDir, filepath.Join(g.StateDir, "logs"), filepath.Join(g.StateDir, "bin")} {
			if err := os.MkdirAll(dir, 0o777); err != nil {
				return err
			}
		}
		return nil
	}
	if err := g.checkScope(); err != nil {
		return err
	}
	parent, err := atomicfile.DupDir(g.anchor.Gateway())
	if err != nil {
		return err
	}
	defer func() { _ = parent.Close() }()
	for _, name := range []string{"logs", "bin"} {
		if err := g.checkScope(); err != nil {
			return err
		}
		open := parent.OpenChildDir
		if g.anchor.Linked() {
			open = parent.OpenChildDirNoFollow
		}
		dir, err := open(name, true, 0o777)
		if err != nil {
			return err
		}
		if err := dir.Close(); err != nil {
			return err
		}
	}
	return g.checkScope()
}

func (g Gateway) readShim(ctx context.Context) (shimstate.Shim, procinfo.Record) {
	res := shimevidence.Collect(ctx, shimevidence.Reader[shimstate.Health]{
		Authority:   g.Shim.Authority,
		Processes:   g.Shim.Processes,
		PublicPort:  g.Shim.PublicPort,
		HealthPort:  g.Shim.HealthPort,
		Warn:        g.Shim.Warn,
		FetchHealth: shimstate.FetchHealth,
		HealthOK:    func(h *shimstate.Health) bool { return h != nil && h.OK },
	})
	s := shimstate.Decide(shimstate.Evidence{
		Owner:    res.Owner,
		Health:   res.Health,
		Recorded: shimstate.Recorded{PID: res.RecordedPID, StartedAt: res.RecordedStartedAt},
	})
	return s, res.Expected
}

func (g Gateway) waitExisting(ctx context.Context, req StartRequest, pid int) (Outcome, error) {
	limit := StartupLimit(req.Quiet, g.DrainTimeoutMS)
	res, err := g.Readiness.Await(ctx, nil, limit)
	if err != nil {
		return Outcome{}, err
	}
	if res.TimedOut && pid > 0 {
		alive, err := g.Readiness.Alive(ctx, pid)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Outcome{}, ctxErr
		}
		if err != nil {
			return Outcome{}, err
		}
		res.StillStarting = alive
	}
	return Finish(res, nil, pid, limit, filepath.Join(g.StateDir, "logs"), req.Quiet), nil
}

func (g Gateway) replaceAndLaunch(
	ctx context.Context,
	req StartRequest,
	files lifecycle.Files,
	p Plan,
	expected procinfo.Record,
) (Outcome, error) {
	recoveryAttempted := false
	recordStarted := func() {
		if req.Operation == "" || recoveryAttempted {
			return
		}
		recoveryAttempted = true
		files.Record(req.Operation+"-recovery-started", map[string]any{
			"component": req.Operation,
			"pid":       os.Getpid(),
			"startedAt": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		})
	}
	recordFinished := func(o Outcome) {
		if !recoveryAttempted || req.Operation == "" {
			return
		}
		files.Record(req.Operation+"-recovery-finished", map[string]any{
			"component": req.Operation,
			"pid":       os.Getpid(),
			"outcome":   o.RecoveryOutcome(),
		})
	}

	if err := CheckProxyOwner(ctx, g.Authority, g.ProxyPort); err != nil {
		return Outcome{}, err
	}
	if err := g.checkLegacy(ctx); err != nil {
		return Outcome{}, err
	}
	if p.StopFirst {
		recordStarted()
		failure, err := g.replaceStop(ctx, req, files, expected)
		if err != nil {
			return Outcome{}, err
		}
		if failure != "" {
			out := Outcome{Reason: failure, RecoveryAttempted: recoveryAttempted}
			recordFinished(out)
			return out, nil
		}
	} else {
		if err := g.recordedStop().orphans(ctx); err != nil {
			return Outcome{}, err
		}
		if err := ctx.Err(); err != nil {
			return Outcome{}, err
		}
	}

	gen, err := g.generation()
	if err != nil {
		return Outcome{}, err
	}
	if gen == "" || !utf8.ValidString(gen) {
		return Outcome{}, errors.New("the startup generation is empty or not valid UTF-8")
	}

	if err := g.checkLaunch(ctx); err != nil {
		return Outcome{}, err
	}
	recordStarted()
	_ = files.ClearStartupFailure()
	spawnEnv := buildSpawnEnv(g.Environ, gen)
	logPath := filepath.Join(g.StateDir, "logs", "guardian.log")

	var pid int
	if req.ResumeIntent {
		fence, err := lifecycle.NewStartFence(g.StateDir)
		if err != nil {
			return Outcome{}, err
		}
		pid, err = g.resumeStartWithFence(ctx, fence.Acquire, g.Executable, spawnEnv, logPath)
		if err != nil {
			return Outcome{}, err
		}
	} else {
		if err := ctx.Err(); err != nil {
			return Outcome{}, err
		}
		pid, err = g.spawn(ctx, g.Executable, spawnEnv, logPath)
		if err != nil {
			return Outcome{}, err
		}
		if pid <= 0 {
			return Outcome{}, fmt.Errorf("guardian launch produced no process id for %s; see %s", g.Executable, logPath)
		}
	}

	limit := StartupLimit(req.Quiet, g.DrainTimeoutMS)
	res, err := g.Readiness.Await(ctx, &Ticket{PID: pid, Generation: gen}, limit)
	if err != nil {
		return Outcome{}, err
	}
	out := Finish(res, []string{"shim"}, pid, limit, filepath.Join(g.StateDir, "logs"), req.Quiet)
	out.RecoveryAttempted = recoveryAttempted
	if out.OK && !req.Quiet && g.Log != nil && len(out.Started) > 0 {
		_, _ = fmt.Fprintf(g.Log, "started: %s\n", strings.Join(out.Started, ", "))
	}
	recordFinished(out)
	return out, nil
}

func (g Gateway) replaceStop(
	ctx context.Context,
	req StartRequest,
	files lifecycle.Files,
	expected procinfo.Record,
) (string, error) {
	var validation ownership.Owner
	if g.PublicPort == 0 {
		validation = ownership.Owner{Class: ownership.Unowned}
	} else {
		var resolveErr error
		validation, resolveErr = g.Authority.Resolve(ctx, guardianRecord, g.PublicPort)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if resolveErr != nil {
			validation = unidentifiedOwner(g.PublicPort, validation.PID)
		}
	}
	op := req.Operation
	if op == "" {
		op = "restart"
	}
	switch validation.Class {
	case ownership.Foreign, ownership.LegacyNode:
		return validation.Reason, nil
	case ownership.Unknown, ownership.PortOwned:
		files.Record(op+"-owner-unknown", map[string]any{
			"component": op,
			"pid":       os.Getpid(),
			"outcome":   "owner-unknown",
		})
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return validation.Reason, nil
	}

	if err := g.checkLegacy(ctx); err != nil {
		return "", err
	}
	rs := g.recordedStop()
	rs.Requested = func(exp procinfo.Record) { g.requestedFor(op, guardianRecord, exp) }
	failure, err := rs.replace(ctx, expected, validation, time.Now().Add(replaceStopBudget))
	if err != nil {
		return "", err
	}
	if failure != "" {
		return failure, nil
	}
	if g.PublicPort != 0 {
		unreleased, err := rs.awaitRelease(ctx, validation.PID, time.Now().Add(replaceStopBudget))
		if err != nil {
			return "", err
		}
		if unreleased != "" {
			return unreleased, nil
		}
	}
	if err := rs.orphans(ctx); err != nil {
		return "", err
	}
	if !req.Quiet && g.Output != nil {
		if validation.PID != 0 {
			_, _ = fmt.Fprintf(g.Output, "model-gateway: stopped stale shim supervisor (PID %d).\n", validation.PID)
		} else {
			_, _ = fmt.Fprintln(g.Output, "model-gateway: stopped stale shim supervisor.")
		}
	}
	return "", ctx.Err()
}

func (g Gateway) resumeStartWithFence(
	ctx context.Context,
	acquire func(context.Context) (release func() error, err error),
	exe string,
	env []string,
	logPath string,
) (int, error) {
	release, err := acquire(ctx)
	if err != nil {
		return 0, err
	}
	relErr := error(nil)
	defer func() {
		if release != nil {
			_ = release()
		}
	}()
	giveUp := func() error {
		relErr = release()
		release = nil
		return relErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, joinReleaseErr(ctxErr, giveUp())
	}
	if err := g.checkLaunch(ctx); err != nil {
		return 0, joinReleaseErr(err, giveUp())
	}
	pid, err := g.spawn(ctx, exe, env, logPath)
	if err != nil {
		return 0, joinReleaseErr(err, giveUp())
	}
	if pid <= 0 {
		pidErr := fmt.Errorf("guardian launch produced no process id for %s; see %s", exe, logPath)
		return 0, joinReleaseErr(pidErr, giveUp())
	}
	// Hold the start fence until marker removal finishes so a first worker cannot observe the stale marker.
	resumeErr := g.files().Resume()
	relErr = giveUp()
	if resumeErr != nil {
		return 0, joinReleaseErr(resumeErr, relErr)
	}
	if relErr != nil {
		return 0, relErr
	}
	return pid, nil
}

func joinReleaseErr(primary, relErr error) error {
	if relErr != nil {
		return errors.Join(primary, relErr)
	}
	return primary
}

// spawn launches the supervisor after the last admission check: legacy evidence, both endpoints, cancellation and
// the bound directory are checked after every collaborator that runs before the launch (the injected preparation, or
// the linked working-directory and executable preparation) and before the log is created and the process started.
// The endpoint vacancy check never runs after the launch, where the child's own listener may legitimately appear.
func (g Gateway) spawn(ctx context.Context, exe string, env []string, logPath string) (int, error) {
	g.beforeSpawn = func() error { return g.checkLaunch(ctx) }
	if g.Spawn != nil {
		if prepare, _ := ctx.Value(spawnPreparationKey{}).(func() error); prepare != nil {
			if err := prepare(); err != nil {
				return 0, err
			}
		}
		if err := g.beforeSpawn(); err != nil {
			return 0, err
		}
		pid, err := g.Spawn(exe, env, logPath)
		return pid, errors.Join(err, g.checkScope())
	}
	if g.anchor != nil {
		return g.spawnAnchored(exe, env, logPath)
	}
	if err := g.beforeSpawn(); err != nil {
		return 0, err
	}
	return SpawnDetached(exe, env, logPath)
}

func (g Gateway) generation() (string, error) {
	if g.NewGeneration != nil {
		return g.NewGeneration(), nil
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func buildSpawnEnv(environ []string, gen string) []string {
	out := make([]string, 0, len(environ)+1)
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		switch name {
		case "NODE_CHANNEL_FD",
			"MODEL_GATEWAY_CONTROL_FDS",
			"MODEL_GATEWAY_WORKER_LISTENER_FD",
			"MODEL_GATEWAY_WORKER_DRAIN_FD",
			"MODEL_GATEWAY_WORKER_GENERATION",
			"MODEL_GATEWAY_STARTUP_GENERATION":
			continue
		}
		out = append(out, entry)
	}
	return append(out, "MODEL_GATEWAY_STARTUP_GENERATION="+gen)
}
