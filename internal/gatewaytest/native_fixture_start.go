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

package gatewaytest

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"syscall"
	"time"
)

const (
	// nativeStartAttempts bounds the starts StartVerified makes of a busy staged image. The pause before attempt n+1
	// is n times nativeStartStep, so the pauses it schedules add up to 1.225 seconds; the verification, the starts
	// and the scheduler's delays come on top of that and are not bounded by it.
	nativeStartAttempts = 50
	nativeStartStep     = time.Millisecond
)

// nativeStartPolicy bounds the retry of a busy staged image. after, when set, replaces time.After as the source of
// each pause's expiry; observe, when set, sees every attempt's command and error right after its Start returned and
// before any pause. Both run on the caller's goroutine.
type nativeStartPolicy struct {
	attempts int
	step     time.Duration
	after    func(d time.Duration) <-chan time.Time
	observe  func(attempt int, cmd *exec.Cmd, err error)
}

// StartVerified starts the trial's verified staged image as template describes and returns the started command.
//
// A process this test binary forks inherits every descriptor the controller has open at that moment, including the
// writer that staging holds briefly, and keeps it until its own exec closes it. Until then the kernel may refuse to
// run the staged image with ETXTBSY. StartVerified retries only that refusal, at most a bounded number of times with
// a growing pause, and stops when ctx is done.
//
// Every attempt first rechecks the staged image with VerifiedPath and requires template.Path to be the path that
// check returns, then checks ctx, and only then starts a fresh command with template's path, arguments,
// environment, directory, standard streams, extra files and process attributes. No other field of template is used,
// and template itself is never started. The check and the exec are two separate steps, not one atomic operation:
// that the exec runs the file the check verified rests on the fixture's preconditions, which the caller keeps. The
// stage directory is private to the test user and nothing but the trial changes it; one caller owns the trial and
// never calls StartVerified on it concurrently; and the trial is not closed while StartVerified runs.
//
// It returns either the started command and a nil error, or a nil command and an error, never both: exec.Cmd.Start
// reports an error only when it started no process. A refused image, a template that names another path, any start
// error other than ETXTBSY and the last ETXTBSY once the bound is spent are returned as they are; a done ctx returns
// its cause, joined with the last ETXTBSY when an attempt was refused before.
//
// It is for a fixture start the harness owns. A launch made by the product under test starts the image itself, and
// its errors stay the product's.
func (t *NativeTrial) StartVerified(ctx context.Context, template *exec.Cmd) (*exec.Cmd, error) {
	return t.startVerified(ctx, template, nativeStartPolicy{attempts: nativeStartAttempts, step: nativeStartStep})
}

func (t *NativeTrial) startVerified(ctx context.Context, template *exec.Cmd, policy nativeStartPolicy) (*exec.Cmd, error) {
	after := policy.after
	if after == nil {
		after = time.After
	}
	var busy error
	for attempt := 1; ; attempt++ {
		path, err := t.VerifiedPath()
		if err != nil {
			return nil, err
		}
		if template.Path != path {
			return nil, fmt.Errorf("%w: the command does not name the verified staged image", ErrNativeImage)
		}
		// The last check before the start, so a cancellation that arrived during the verification starts nothing.
		if ctx.Err() != nil {
			return nil, errors.Join(busy, context.Cause(ctx))
		}
		cmd := &exec.Cmd{
			Path:        path,
			Args:        slices.Clone(template.Args),
			Env:         slices.Clone(template.Env),
			Dir:         template.Dir,
			Stdin:       template.Stdin,
			Stdout:      template.Stdout,
			Stderr:      template.Stderr,
			ExtraFiles:  slices.Clone(template.ExtraFiles),
			SysProcAttr: template.SysProcAttr,
		}
		err = cmd.Start()
		if policy.observe != nil {
			policy.observe(attempt, cmd, err)
		}
		switch {
		case err == nil:
			return cmd, nil
		case !errors.Is(err, syscall.ETXTBSY) || attempt >= policy.attempts:
			return nil, err
		}
		busy = err
		select {
		case <-ctx.Done():
			return nil, errors.Join(busy, context.Cause(ctx))
		case <-after(time.Duration(attempt) * policy.step):
		}
	}
}
