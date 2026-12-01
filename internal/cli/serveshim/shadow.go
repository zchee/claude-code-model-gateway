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

package serveshim

import (
	"errors"
	"net"
	"path/filepath"
	"strconv"

	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/shadow"
)

// ShadowResources declares supervisor and recorder resources without creating them.
func ShadowResources(opts Options, into *shadow.Resources) error {
	if into == nil {
		return errors.New("serveshim: nil shadow resources destination")
	}
	env := newEnvironment(opts.Environment)
	resolver := paths.New(env.lookup, opts.Home, func() (string, error) {
		return "", errors.New("the supervisor does not resolve paths against a working directory")
	})
	state, err := resolver.StateDir()
	if err != nil {
		return err
	}
	publicPort, err := portSetting(config.PublicPort.Get(env.lookup), "CODEX_GATEWAY_PORT")
	if err != nil {
		return err
	}
	into.Binds = append(into.Binds, net.JoinHostPort("127.0.0.1", strconv.Itoa(publicPort)))
	logsDir := filepath.Join(state, "logs")
	birthsDir := filepath.Join(state, "worker-births")
	into.Writes = append(into.Writes,
		filepath.Join(state, "control-token"),
		filepath.Join(state, "soak.key"),
		filepath.Join(state, "soak.order"),
		logsDir,
		filepath.Join(logsDir, "shim.log"),
		filepath.Join(logsDir, "lifecycle.jsonl"),
		filepath.Join(logsDir, "soak.jsonl"),
		filepath.Join(state, "guardian.pid"),
		filepath.Join(state, "guardian.pid.json"),
		filepath.Join(state, "shim.pid"),
		filepath.Join(state, "shim.pid.json"),
		filepath.Join(state, "process-records.lock"),
		filepath.Join(state, "worker-start.lock"),
		filepath.Join(state, "shim-supervisor-failure.txt"),
		filepath.Join(state, "intentionally-stopped.json"),
		birthsDir,
		filepath.Join(birthsDir, "births.lock"),
	)
	return nil
}
