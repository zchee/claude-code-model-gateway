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

package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/version"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

// readinessGateName is the one command that is given the interruptible read of the process input.
const (
	readinessGateName = "readiness-gate"
	maxStdinBytes     = 1 << 20
)

var (
	errNoExecutable     = errors.New("executable is not available")
	errNotInterruptible = errors.New("readiness input cannot be interrupted")
	errInputTooLarge    = fmt.Errorf("readiness input exceeds %d bytes", maxStdinBytes)
)

// statusError carries the nonzero exit status of a command that has already written its own diagnostics. The root
// prints nothing for it, and runProcess returns the status unchanged.
type statusError int

func (e statusError) Error() string {
	return fmt.Sprintf("%s: command exited with status %d", installedName, int(e))
}

// adaptStatus gives a command that returns its exit status the root's handler slot. The command receives the
// root's context, its scan (nil on the early stdin dispatch), its streams and the process facts as callbacks; no
// fact is resolved and the input is not read unless the command asks. Status 0 is success and any other status is a
// statusError.
func adaptStatus(run func(context.Context, cmdctx.Call, *commandScan) int) func(invocation) error {
	return func(inv invocation) error {
		environ := inv.environ
		if environ == nil {
			environ = func() []string { return nil }
		}
		executable := inv.executable
		if executable == nil {
			executable = func() (string, error) { return "", errNoExecutable }
		}
		call := cmdctx.Call{
			Paths:      paths.New(inv.lookup, inv.home, inv.cwd),
			Lookup:     inv.lookup,
			Environ:    environ,
			Executable: executable,
			Version:    version.String,
			Cwd:        inv.cwd,
			Stdin:      inv.stdin,
			Streams:    inv.streams,
		}
		if inv.name == readinessGateName {
			call.ReadInput = func(ctx context.Context) ([]byte, error) { return readFinite(ctx, inv.stdin) }
		}
		if status := run(inv.ctx, call, inv.scan); status != 0 {
			return statusError(status)
		}
		return nil
	}
}

// readFinite reads up to maxStdinBytes from an in-memory reader or OS file within ctx. Any other reader is refused
// without being read, because an arbitrary blocked Read cannot be interrupted.
func readFinite(ctx context.Context, r io.Reader) ([]byte, error) {
	switch v := r.(type) {
	case *strings.Reader, *bytes.Reader, *bytes.Buffer:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return readAllBounded(r)
	case *os.File:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return readFileWithin(ctx, v)
	default:
		return nil, errNotInterruptible
	}
}

func readFileWithin(ctx context.Context, f *os.File) ([]byte, error) {
	if deadline, ok := ctx.Deadline(); ok {
		if err := f.SetReadDeadline(deadline); err == nil {
			return readDeadlineFile(ctx, f)
		}
	} else if err := f.SetReadDeadline(time.Time{}); err == nil {
		return readDeadlineFile(ctx, f)
	}
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, err := readAllBounded(f)
		done <- result{data, err}
	}()
	select {
	case res := <-done:
		return res.data, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func readDeadlineFile(ctx context.Context, f *os.File) ([]byte, error) {
	stop := context.AfterFunc(ctx, func() { _ = f.SetReadDeadline(time.Unix(1, 0)) })
	data, readErr := readAllBounded(f)
	stop()
	_ = f.SetReadDeadline(time.Time{})
	if readErr != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return data, readErr
}

func readAllBounded(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxStdinBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxStdinBytes {
		return nil, errInputTooLarge
	}
	return data, nil
}
