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

package cli_test

import (
	"bytes"
	"io"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-model-gateway/internal/migrate"
)

const migrateRefusal = "model-gateway: migration is unavailable; keep using the Node plugin.\n"

type forbiddenMigrateEffect struct{}

type noMigrateInput func(string)

func (record noMigrateInput) Read([]byte) (int, error) {
	record("Read(stdin)")
	panic(forbiddenMigrateEffect{})
}

type migrateDispatchResult struct {
	Code   int
	Stdout string
	Stderr string
	Calls  []string
}

// Record before panicking so even a recovered forbidden call is observable. The process fixture may
// supply synthetic path facts to let dispatch reach filesystem code; starting effects is never allowed.
func observeMigrateDispatch(p cli.Process, strict bool, run func(io.Reader, io.Writer, io.Writer, cli.Process) int) (result migrateDispatchResult) {
	var stdout, stderr bytes.Buffer
	defer func() {
		if v := recover(); v != nil {
			if _, ok := v.(forbiddenMigrateEffect); !ok {
				panic(v)
			}
		}
		result.Stdout, result.Stderr = stdout.String(), stderr.String()
	}()
	record := func(name string) { result.Calls = append(result.Calls, name) }
	forbid := func(name string) {
		record(name)
		panic(forbiddenMigrateEffect{})
	}
	fact := func(name string, get func() (string, error)) func() (string, error) {
		return func() (string, error) {
			record(name)
			if strict {
				panic(forbiddenMigrateEffect{})
			}
			return get()
		}
	}
	spy := cli.Process{
		Lookup: func(name string) (string, bool) {
			allowed := name == "MODEL_GATEWAY_SHADOW" && len(result.Calls) == 0
			record("Lookup(" + name + ")")
			if !allowed && strict {
				panic(forbiddenMigrateEffect{})
			}
			return p.Lookup(name)
		},
		Environ: func() []string {
			record("Environ")
			if strict {
				panic(forbiddenMigrateEffect{})
			}
			return p.Environ()
		},
		Home:       fact("Home", p.Home),
		Cwd:        fact("Cwd", p.Cwd),
		Executable: fact("Executable", p.Executable),
		Exit:       func(int) { forbid("Exit") },
		ObserveWorkerStartFence: func(serveshim.WorkerStartFencePhase, int) {
			forbid("ObserveWorkerStartFence")
		},
		ObserveMigration: func(migrate.EffectFrame) { forbid("ObserveMigration") },
	}
	result.Code = run(noMigrateInput(record), &stdout, &stderr, spy)
	return result
}

func observeStrictMigrateDispatch(args []string, shadow, stateOverride string) migrateDispatchResult {
	values := map[string]string{"MODEL_GATEWAY_SHADOW": shadow, "MODEL_GATEWAY_STATE_DIR": stateOverride}
	p := cli.Process{Lookup: func(name string) (string, bool) {
		value := values[name]
		return value, value != ""
	}}
	return observeMigrateDispatch(p, true, func(stdin io.Reader, stdout, stderr io.Writer, p cli.Process) int {
		return cli.RunProcess(append([]string{"model-gateway"}, args...), stdin, stdout, stderr, p)
	})
}

func TestMigrateDispatchRefusesWithoutEffects(t *testing.T) {
	const (
		usage         = "usage: model-gateway migrate (--start | --keep-stopped | --rollback) [--sessions-closed]\n"
		shadowRefusal = "model-gateway: command unavailable in shadow mode.\n"
	)
	tests := map[string]struct {
		args     []string
		shadow   string
		override bool
		code     int
		stderr   string
	}{
		"error: start":                           {args: []string{"--start"}, code: 1, stderr: migrateRefusal},
		"error: start with trailing flag":        {args: []string{"--start", "--sessions-closed"}, code: 1, stderr: migrateRefusal},
		"error: start with leading flag":         {args: []string{"--sessions-closed", "--start"}, code: 1, stderr: migrateRefusal},
		"error: keep-stopped":                    {args: []string{"--keep-stopped"}, code: 1, stderr: migrateRefusal},
		"error: keep-stopped with trailing flag": {args: []string{"--keep-stopped", "--sessions-closed"}, code: 1, stderr: migrateRefusal},
		"error: keep-stopped with leading flag":  {args: []string{"--sessions-closed", "--keep-stopped"}, code: 1, stderr: migrateRefusal},
		"error: rollback":                        {args: []string{"--rollback"}, code: 1, stderr: migrateRefusal},
		"error: rollback with trailing flag":     {args: []string{"--rollback", "--sessions-closed"}, code: 1, stderr: migrateRefusal},
		"error: rollback with leading flag":      {args: []string{"--sessions-closed", "--rollback"}, code: 1, stderr: migrateRefusal},
		"error: reserved state override":         {args: []string{"--start"}, override: true, code: 1, stderr: migrateRefusal},
		"error: shadow gate takes precedence":    {args: []string{"--keep-stopped"}, shadow: "1", code: 1, stderr: shadowRefusal},
		"error: shadow gate before validation":   {shadow: "1", code: 1, stderr: shadowRefusal},
		"error: mode missing":                    {code: 2, stderr: usage},
		"error: sessions-closed alone":           {args: []string{"--sessions-closed"}, code: 2, stderr: usage},
		"error: conflicting modes":               {args: []string{"--start", "--rollback"}, code: 2, stderr: usage},
		"error: duplicate mode":                  {args: []string{"--keep-stopped", "--keep-stopped"}, code: 2, stderr: usage},
		"error: duplicate attestation":           {args: []string{"--sessions-closed", "--rollback", "--sessions-closed"}, code: 2, stderr: usage},
		"error: unrecognized option":             {args: []string{"--start", "--dry-run"}, code: 2, stderr: usage},
		"error: positional argument":             {args: []string{"--start", "extra"}, code: 2, stderr: usage},
		"error: help retains usage status":       {args: []string{"--help"}, code: 2, stderr: usage},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var stateOverride string
			if tt.override {
				stateOverride = filepath.Join(t.TempDir(), ".claude", "model-gateway")
			}
			got := observeStrictMigrateDispatch(append([]string{"migrate"}, tt.args...), tt.shadow, stateOverride)
			want := migrateDispatchResult{
				Code: tt.code, Stderr: tt.stderr, Calls: []string{"Lookup(MODEL_GATEWAY_SHADOW)"},
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("dispatch mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestMigrateDispatchSpyDetectsSwallowedPanics(t *testing.T) {
	tests := map[string]struct {
		call func(io.Reader, cli.Process)
		want string
	}{
		"error: repeated shadow lookup": {
			call: func(_ io.Reader, p cli.Process) { p.Lookup("MODEL_GATEWAY_SHADOW") },
			want: "Lookup(MODEL_GATEWAY_SHADOW)",
		},
		"error: current directory lookup": {
			call: func(_ io.Reader, p cli.Process) { _, _ = p.Cwd() },
			want: "Cwd",
		},
		"error: stdin read": {
			call: func(in io.Reader, _ cli.Process) { _, _ = in.Read(make([]byte, 1)) },
			want: "Read(stdin)",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			p := cli.Process{Lookup: func(string) (string, bool) { return "", false }}
			got := observeMigrateDispatch(p, true, func(stdin io.Reader, _, stderr io.Writer, p cli.Process) int {
				p.Lookup("MODEL_GATEWAY_SHADOW")
				func() {
					defer func() { _ = recover() }()
					tt.call(stdin, p)
				}()
				_, _ = io.WriteString(stderr, migrateRefusal)
				return 1
			})
			want := migrateDispatchResult{Code: 1, Stderr: migrateRefusal, Calls: []string{"Lookup(MODEL_GATEWAY_SHADOW)", tt.want}}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("dispatch observations mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestMigrateDispatchSpyDetectsForbiddenLookup(t *testing.T) {
	got := observeStrictMigrateDispatch([]string{"not-a-command"}, "", "")
	want := []string{"Lookup(MODEL_GATEWAY_SHADOW)", "Lookup(MODEL_GATEWAY_STATE_DIR)"}
	if diff := gocmp.Diff(want, got.Calls); diff != "" {
		t.Errorf("lookup observations mismatch (-want +got):\n%s", diff)
	}
}
