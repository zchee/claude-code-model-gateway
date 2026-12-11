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

package login

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/proxyentry"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

const (
	missingProxyLine = "model-gateway: proxy binary missing, run setup first\n"
	unsafeProxyLine  = "model-gateway: unsafe proxy executable\n"
	pickupAdviceLine = "signed in; the proxy picks up the new credential on the next request\n"
	setupAdviceLine  = "signed in; run setup once more to finish wiring Claude Code\n"
)

// Run delegates sign-in to the installed proxy and returns the child status.
func Run(ctx context.Context, call cmdctx.Call, device bool) int {
	if ctx == nil {
		return 1
	}
	outStream, errStream, logStream := commandStreams(call)
	if err := ctx.Err(); err != nil {
		_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", err)
		return 1
	}

	stateDir, err := call.Paths.StateDir()
	if err != nil {
		_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", err)
		return 1
	}
	proxyPath := installedProxyPath(stateDir)
	imagePath := validateProxyBinary(proxyPath, stateDir, errStream)
	if imagePath == "" {
		return 1
	}

	subcommand := "login"
	if device {
		subcommand = "device"
	}
	environ := []string{}
	if call.Environ != nil {
		// An empty non-nil slice prevents os/exec from inheriting the ambient process environment.
		environ = append(environ, call.Environ()...)
	}
	cmd := &exec.Cmd{
		Path:   imagePath,
		Args:   []string{proxyPath, "codex", "auth", subcommand},
		Env:    environ,
		Stdin:  call.Stdin,
		Stdout: outStream,
		Stderr: errStream,
	}
	if err := cmd.Start(); err != nil {
		if imagePath == proxyPath {
			_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", err)
		} else {
			if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
				err = pathErr.Err
			}
			_, _ = fmt.Fprintf(errStream, "model-gateway: start proxy binary %s (resolved to %q): %v\n", proxyPath, imagePath, err)
		}
		return 1
	}
	if err := cmd.Wait(); err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok && exitErr.Exited() && exitErr.ExitCode() > 0 {
			return exitErr.ExitCode()
		}
		return 1
	}

	if canPickUpImmediately(ctx, call) {
		_, _ = io.WriteString(logStream, pickupAdviceLine)
	} else {
		_, _ = io.WriteString(logStream, setupAdviceLine)
	}
	return 0
}

func commandStreams(call cmdctx.Call) (outStream, errStream, logStream io.Writer) {
	outStream = call.Streams.Output
	if outStream == nil {
		outStream = io.Discard
	}
	errStream = call.Streams.Error
	if errStream == nil {
		errStream = io.Discard
	}
	logStream = call.Streams.Log
	if logStream == nil {
		logStream = io.Discard
	}
	return outStream, errStream, logStream
}

func installedProxyPath(stateDir string) string {
	name := "claude-code-proxy"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return filepath.Join(stateDir, "bin", name)
}

func validateProxyBinary(proxyPath, stateDir string, errStream io.Writer) string {
	entry, _ := proxyentry.Inspect(proxyPath, stateDir, nil)
	switch entry.Kind {
	case proxyentry.Accepted:
		return entry.Target
	case proxyentry.Dangling, proxyentry.Missing:
		_, _ = io.WriteString(errStream, missingProxyLine)
		return ""
	case proxyentry.Refused:
		_, _ = io.WriteString(errStream, unsafeProxyLine)
		return ""
	}
	info, err := os.Lstat(proxyPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			_, _ = io.WriteString(errStream, missingProxyLine)
			return ""
		}
		_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", err)
		return ""
	}
	if !info.Mode().IsRegular() || !ownedByCaller(info) {
		_, _ = io.WriteString(errStream, unsafeProxyLine)
		return ""
	}
	if runtime.GOOS != "windows" {
		perm := info.Mode().Perm()
		if perm&0o111 == 0 || perm&0o022 != 0 {
			_, _ = io.WriteString(errStream, unsafeProxyLine)
			return ""
		}
	}
	return proxyPath
}

func canPickUpImmediately(ctx context.Context, call cmdctx.Call) bool {
	var health *shimstate.Health
	port := config.WorkerPort(call.Lookup)
	if port == math.Trunc(port) && port >= 1 && port <= math.MaxUint16 {
		health = shimstate.FetchHealth(ctx, uint16(port))
	}
	if health == nil || !health.OK {
		return false
	}
	installed := ""
	if call.Version != nil {
		installed = call.Version()
	}
	if shimstate.NeedsRestart(installed, health) {
		return false
	}
	if call.Cwd == nil {
		return false
	}
	project, err := call.Cwd()
	if err != nil {
		return false
	}
	store := wiring.Store{
		Paths:   call.Paths,
		Project: project,
		Lookup:  call.Lookup,
	}
	wired, err := store.WiredMode()
	if err != nil || wired == nil || wired.Mode != "default" {
		return false
	}
	res, err := store.EffectiveBaseURL()
	if err != nil {
		return false
	}
	return store.BypassedWiring(res) == nil
}
