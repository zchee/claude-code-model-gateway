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

package status

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/upstreamstate"
)

const (
	// authWaitDelay bounds how long the output pipes of an auth status command are drained after its deadline killed
	// it, so that a child that keeps them open cannot hold the sample past the readiness package's command bound.
	authWaitDelay = time.Second
	// maxAuthOutput bounds each output stream of an auth status command: Node's execFile default maxBuffer, which the
	// source's call keeps (lib/request-worker.js:49-53).
	maxAuthOutput = 1 << 20
)

// errAuthOutput reports an auth status command that printed more than maxAuthOutput bytes on one stream.
var errAuthOutput = errors.New("model-gateway: auth status output exceeded its limit")

// inputs is everything one sample needs, resolved from the call before anything is probed, so that a call that
// cannot be sampled is refused before any connection or command is started.
type inputs struct {
	shim    shimstate.Reader
	probe   readiness.ProxyAuthProbe
	options readiness.CodexReadinessOptions
	// listing, when set, makes the proxy check's one /v1/models request within these bounds without following a
	// redirect, and keeps its answer for the caller (sampleAnswer). Nil keeps the check exactly as ProbeProxyAndAuth
	// makes it.
	listing *readiness.ListingBudget
}

// sampleInputs resolves the state root, the three ports, the installed proxy and the advice command of the call.
func sampleInputs(call cmdctx.Call) (inputs, error) {
	state, err := stateRoot(call)
	if err != nil {
		return inputs{}, err
	}
	public, err := portSetting(config.PublicPort.Get(call.Lookup), "CODEX_GATEWAY_PORT")
	if err != nil {
		return inputs{}, err
	}
	// The health document, and with it the model count and the serving version, is read on the listing port, which
	// is the worker port when one is configured (lib/runtime.js:25); ownership is judged on the public port.
	listing, err := portSetting(config.WorkerPort(call.Lookup), "CODEX_GATEWAY_WORKER_PORT")
	if err != nil {
		return inputs{}, err
	}
	// The readiness advice names the stable binary. A stable path that cannot be resolved is the call's error, before
	// anything is probed: no other executable may stand in for it in the advice.
	command, err := selfinstall.StableCommandPath(call.Paths)
	if err != nil {
		return inputs{}, err
	}
	legacy, err := legacyPredicate(call)
	if err != nil {
		return inputs{}, err
	}
	// The authority's own native probe reads the call's configuration, never the process's, each time its budget is
	// used, so that the call's probe budget bounds both the classification of the public port and the identity sample
	// of the recorded supervisor.
	authority := ownership.Authority{Records: ownership.Store{Root: state}, Probe: new(procinfo.New(call.Lookup)), Legacy: legacy}
	return inputs{
		shim: shimstate.Reader{
			Authority:  authority,
			PublicPort: uint16(public),
			HealthPort: uint16(listing),
			Warn:       call.Streams.Error,
		},
		probe: readiness.ProxyAuthProbe{
			ProxyBinary:    proxyBinary(state),
			ProxyModelsURL: "http://127.0.0.1:" + numberText(config.ProxyPort.Get(call.Lookup)) + "/v1/models",
			RunAuthStatus:  authStatusRunner(call),
		},
		options: readiness.CodexReadinessOptions{
			InstalledVersion: call.Version(),
			CommandPath:      command,
			LogsDir:          filepath.Join(state, "logs"),
			UpstreamStore:    upstreamstate.Store{Dir: state, CommandPath: command},
		},
	}, nil
}

// sample takes the proxy and auth check and the shim reading at the same time, as the source's Promise.all does
// (lib/request-worker.js:90-95), joins both on every path, and classifies the readiness from this one sample. The
// shared readiness cache is never consulted: its first answer is "checking", and the shim's own cached readiness is
// another process's older sample.
//
// A panic in either half cancels the other and is raised again on the caller's goroutine once both have returned,
// with the shim reading's value first when both panic. When the caller's context ended during the sample, the cut
// probes prove nothing and the context's error is returned instead of a snapshot.
func (in inputs) sample(ctx context.Context) (Snapshot, error) {
	snapshot, _, err := in.sampleAnswer(ctx)
	return snapshot, err
}

// sampleAnswer is sample that also returns the proxy check's /v1/models answer when in.listing asks for it, and the zero
// answer otherwise. The answer is returned only after both halves have been joined, and only beside a snapshot: when
// the caller's context ended during the sample, the answer is dropped with the snapshot.
func (in inputs) sampleAnswer(ctx context.Context) (Snapshot, readiness.ProxyModelsAnswer, error) {
	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()
	shimCtx, cancelShim := context.WithCancel(ctx)
	defer cancelShim()
	var (
		checked               readiness.ProxyAuthResult
		answer                readiness.ProxyModelsAnswer
		shim                  shimstate.Shim
		probePanic, shimPanic any
		wg                    sync.WaitGroup
	)
	wg.Go(func() {
		defer func() {
			if p := recover(); p != nil {
				probePanic = p
				cancelShim()
			}
		}()
		if in.listing != nil {
			checked, answer = readiness.ProbeProxyAndAuthAnswer(probeCtx, in.probe, *in.listing)
		} else {
			checked = readiness.ProbeProxyAndAuth(probeCtx, in.probe)
		}
		// The check is stamped when it completes, as the shared check stamps its own results.
		checked.CheckedAt = time.Now()
	})
	wg.Go(func() {
		defer func() {
			if p := recover(); p != nil {
				shimPanic = p
				cancelProbe()
			}
		}()
		shim = in.shim.Read(shimCtx)
	})
	wg.Wait()
	if shimPanic != nil {
		panic(shimPanic)
	}
	if probePanic != nil {
		panic(probePanic)
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, readiness.ProxyModelsAnswer{}, err
	}

	// The readiness's shim check and serving version come from the same health document the shim reading carries,
	// whoever holds the public port: the source asks only whether that document says ok (lib/request-worker.js:140).
	var health readiness.HealthInfo
	if h := shim.Health; h != nil {
		health = readiness.HealthInfo{OK: h.OK, SupervisorVersion: h.ServingVersion}
	}
	codex := readiness.HealthzCodexReadiness(&checked, health, time.Now(), in.options)
	// The classification reads the upstream holds; a caller that ended while it ran gets its error, not a snapshot.
	if err := ctx.Err(); err != nil {
		return Snapshot{}, readiness.ProxyModelsAnswer{}, err
	}
	return Snapshot{Shim: shim, Codex: codex}, answer, nil
}

// stateRoot returns the call's clean absolute state root; the ownership records and every state file are read
// below it, and a relative root would be resolved against whatever the process's working directory happens to be.
func stateRoot(call cmdctx.Call) (string, error) {
	state, err := call.Paths.StateDir()
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(state) {
		return "", fmt.Errorf("model-gateway: the state directory %s is not absolute", state)
	}
	return filepath.Clean(state), nil
}

// portSetting accepts a configured port only when it is a whole number from 0 to 65535, the rule the shim supervisor
// applies to the same settings.
func portSetting(value float64, name string) (int, error) {
	if math.IsNaN(value) || value < 0 || value > 65535 || value != math.Trunc(value) {
		return 0, fmt.Errorf("model-gateway: %s is not a valid port", name)
	}
	return int(value), nil
}

// proxyBinary is the installed claude-code-proxy below the state root (lib/runtime.js:18,23).
func proxyBinary(state string) string {
	name := "claude-code-proxy"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return filepath.Join(state, "bin", name)
}

// legacyPredicate recognizes a Node gateway's command line against this install's root: the plugin root setting when
// the environment names one, and otherwise the gateway home, where the compiled gateway is installed when it runs on
// its own, as the source derives its root from where its CLI is installed (lib/process-supervision.js:500-501). The
// state root and the working directory never name the install. The registry directories only let a sibling version
// in the same plugin cache count as this install.
func legacyPredicate(call cmdctx.Call) (func(argv []string) (root, current string, ours bool), error) {
	home, err := call.Paths.GatewayHome()
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(home) {
		return nil, fmt.Errorf("model-gateway: the gateway home %s is not absolute", home)
	}
	root, err := call.Paths.PluginRoot(filepath.Clean(home))
	if err != nil {
		return nil, err
	}
	var dirs []string
	if registries, err := call.Paths.PluginRegistryPaths(); err == nil {
		for _, registry := range registries {
			dirs = append(dirs, filepath.Dir(registry))
		}
	}
	return ownership.NodeGateway(root, dirs), nil
}

// authStatusRunner returns the runner of the proxy's auth status command. The command inherits the call's own
// environment, never the process's, so that the sample consults nothing the call did not supply.
func authStatusRunner(call cmdctx.Call) func(ctx context.Context, binary string, args []string) (stdout, stderr []byte, err error) {
	environ := []string{}
	if call.Environ != nil {
		// A nil environment would make the command inherit the process's; an empty one passes nothing.
		environ = append(environ, call.Environ()...)
	}
	return func(ctx context.Context, binary string, args []string) (stdout, stderr []byte, err error) {
		return runAuthStatus(ctx, slices.Clone(environ), binary, args)
	}
}

// runAuthStatus runs one auth status command until it exits or ctx ends, and returns what it printed. The readiness
// package bounds ctx by the source's fifteen-second command timeout; after that the child is killed and its pipes
// are drained for at most authWaitDelay. Each stream holds at most maxAuthOutput bytes; a stream that goes past it
// stops the command, which is killed and reaped, and the run fails with errAuthOutput and no output.
func runAuthStatus(ctx context.Context, environ []string, binary string, args []string) (stdout, stderr []byte, err error) {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = environ
	out, errOut := &cappedOutput{overflow: stop}, &cappedOutput{overflow: stop}
	cmd.Stdout, cmd.Stderr = out, errOut
	cmd.WaitDelay = authWaitDelay
	err = cmd.Run()
	// Run has joined the goroutines that copy the two streams, so their state is settled here.
	if out.exceeded || errOut.exceeded {
		return nil, nil, errAuthOutput
	}
	return out.buf.Bytes(), errOut.buf.Bytes(), err
}

// cappedOutput collects one output stream of a command up to maxAuthOutput bytes. The write that would go past the
// limit stores nothing, calls overflow and fails, which ends the copy of the stream; every later write fails too.
// Only one goroutine writes to it.
type cappedOutput struct {
	buf      bytes.Buffer
	overflow func()
	exceeded bool
}

func (c *cappedOutput) Write(p []byte) (int, error) {
	if c.exceeded || c.buf.Len()+len(p) > maxAuthOutput {
		if !c.exceeded {
			c.exceeded = true
			c.overflow()
		}
		return 0, errAuthOutput
	}
	return c.buf.Write(p)
}
