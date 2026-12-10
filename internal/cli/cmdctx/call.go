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

// Package cmdctx defines the inputs passed to gateway commands.
package cmdctx

import (
	"context"
	"io"
	"strings"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// Call supplies lazy process facts, streams and the gate's interruptible read.
type Call struct {
	Paths      paths.Resolver
	Lookup     config.LookupEnv
	Environ    func() []string
	Executable func() (string, error)
	Version    func() string
	Cwd        func() (string, error)
	Stdin      io.Reader
	ReadInput  func(context.Context) ([]byte, error)
	Streams    argscan.Streams
	// AdmitStateDir checks the state directory using the command's working directory and path policy.
	AdmitStateDir func(cwd func() (string, error), normalize func(string) string) (state string, explicit bool, err error)
}

// BindStateDir admits state at the command's first state-dependent operation. It binds the
// resolver and child environment to that path, while keeping an implicit default implicit for
// diagnostics. Calls supplied without an admission callback retain their injected paths.
func (c *Call) BindStateDir(cwd func() (string, error), normalize func(string) string) error {
	if c.AdmitStateDir == nil {
		return nil
	}
	state, explicit, err := c.AdmitStateDir(cwd, normalize)
	if err != nil {
		return err
	}
	c.AdmitStateDir = nil
	c.Paths = c.Paths.WithStateDir(state)
	lookup, environ := c.Lookup, c.Environ
	const key = "MODEL_GATEWAY_STATE_DIR"
	c.Lookup = func(name string) (string, bool) {
		if name == key {
			if explicit {
				return state, true
			}
			return "", false
		}
		if lookup == nil {
			return "", false
		}
		return lookup(name)
	}
	c.Environ = func() []string {
		var entries []string
		if environ != nil {
			entries = environ()
		}
		out := make([]string, 0, len(entries)+1)
		for _, entry := range entries {
			if !strings.HasPrefix(entry, key+"=") {
				out = append(out, entry)
			}
		}
		return append(out, key+"="+state)
	}
	return nil
}
