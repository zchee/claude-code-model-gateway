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

package env_test

import (
	"bytes"
	"context"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/env"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

type envCLITOutcome struct {
	Code   int
	Stdout string
	Stderr string
}

// envCLITTempBase returns a symlink-resolved temporary directory so path checks that use O_NOFOLLOW along
// ancestors succeed on hosts whose temp root traverses a symlink.
func envCLITTempBase(t *testing.T) string {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return base
}

// envCLITRun invokes env.Run inside a private call context and turns a stub panic into a test failure so every row
// reports on its own.
func envCLITRun(t *testing.T, base string, extraEnv map[string]string, args []string, flags map[string]bool, nilFacts bool) (out envCLITOutcome) {
	t.Helper()
	home := filepath.Join(base, "home")
	proj := filepath.Join(base, "proj")
	envMap := map[string]string{
		"HOME":                         home,
		"CLAUDE_CONFIG_DIR":            filepath.Join(home, ".claude"),
		"CLAUDE_CODE_PLUGIN_CACHE_DIR": filepath.Join(base, "plugin-cache"),
		"CODEX_GATEWAY_CLAUDE_BIN":     filepath.Join(base, "bin", "missing-claude"),
		"CODEX_GATEWAY_HOSTS_FILE":     filepath.Join(base, "hosts"),
	}
	maps.Copy(envMap, extraEnv)
	lookup := func(key string) (string, bool) {
		v, ok := envMap[key]
		return v, ok
	}
	var resolver paths.Resolver
	if nilFacts {
		resolver = paths.New(lookup, nil, nil)
	} else {
		resolver = paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return proj, nil })
	}
	var stdout, stderr bytes.Buffer
	scan := argscan.Scan(args)
	call := cmdctx.Call{
		Paths:     resolver,
		Lookup:    lookup,
		Version:   func() string { return "1.2.3" },
		Stdin:     strings.NewReader(""),
		ReadInput: func(context.Context) ([]byte, error) { return nil, nil },
		Streams:   scan.Streams(&stdout, &stderr),
	}
	if !nilFacts {
		call.Environ = func() []string {
			entries := make([]string, 0, len(envMap))
			for _, key := range slices.Sorted(maps.Keys(envMap)) {
				entries = append(entries, key+"="+envMap[key])
			}
			return entries
		}
		call.Executable = func() (string, error) { return filepath.Join(base, "bin", "model-gateway"), nil }
		call.Cwd = func() (string, error) { return proj, nil }
	}
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("env.Run(%v) panicked: %v", flags, r)
			out = envCLITOutcome{Code: -1, Stdout: stdout.String(), Stderr: stderr.String()}
		}
	}()
	code := env.Run(t.Context(), call, maps.Clone(flags))
	return envCLITOutcome{Code: code, Stdout: stdout.String(), Stderr: stderr.String()}
}
