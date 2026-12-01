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

// Package contextwindow implements the context-window command: it reports the context windows in force for Claude,
// Codex and Grok, or saves a batch of window changes and carries a Claude change into the wired projects.
package contextwindow

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

const (
	// stateName is the saved windows file below the gateway state directory.
	stateName = "context-window.json"

	// projectRequired refuses a Claude cap that no project-wired settings file could carry: autoCompactWindow is
	// Claude Code's only per-project window setting, and written at user scope it would cap every project and model.
	projectRequired = "a Claude context window cap is written as autoCompactWindow into each project-wired .claude/settings.local.json, and no project is wired to the gateway at project scope. Run /model-gateway:model-gateway, then use its env --write-project command inside the project first; nothing was saved."

	// restartNotice tells the user how running processes pick up the change; the command changes no process itself.
	restartNotice = "The running gateway serves new Codex and Grok windows after it restarts (stop, then ensure). Restart open Claude Code sessions to pick up a Claude change."
)

// Run reports the configured windows or applies a fully validated batch and synchronizes project caps.
//
// Run first reads the windows in force from context-window.json in the gateway state directory. With no pairs it
// prints the report: "context window " before each line, Claude, Codex then Grok, on the log stream. With pairs it
// parses each pair in order and applies it to the explicitly saved values only, never to a value resolved from the
// environment or a default; the first refused pair writes "model-gateway: " and the refusal to the error stream and
// returns 2.
//
// Run never starts, stops or signals a process, invokes an executable, enumerates the process environment or reads
// stdin; it prints the restart notice instead.
//
// Run resolves environment and paths only through the supplied call; syntax refusals do not resolve Cwd, and a failed
// Cwd lookup skips both project settings without falling back to process cwd or suppressing user settings. A user
// settings path that is not absolute is skipped too, so no settings file is opened against the process's own
// working directory.
//
// ReadWindows errors produce one nonempty diagnostic and status 1. The initial ReadWindows failure returns without
// mutation; a failure of the reread after a successful save leaves that save in place. Validate and apply every pair
// to Saved before any project or state write.
//
// Compare the previous resolved Claude window with the final saved Claude window or full; enumerate only on change
// using Store.Projects(false), and pass all surviving registrations to Store.SyncWindow with previous ownership and nil
// for full. A changed Claude cap other than full with no surviving registration is refused with status 2 and nothing
// is saved; the enumeration may then already have repaired an existing project registry, as any writable scan may.
// It does not rewrite a missing registry or one whose project list is unchanged.
//
// On enumeration or sync error, do not save state; emit returned changes before skips, then one diagnostic and status
// 1, without rolling back earlier project writes.
//
// After successful WriteWindows, print the complete saved-path line, reread state with ReadWindows, render
// Windows.Report with the call lookup, and only then print the restart notice. A failed save or reread is one
// diagnostic and status 1, and prints neither the report nor the restart notice.
func Run(ctx context.Context, call cmdctx.Call, pairs []argscan.Pair) int {
	streams := call.Streams
	// fail writes one diagnostic, the cause after the command's prefix, and returns the exit status.
	fail := func(status int, cause any) int {
		_, _ = fmt.Fprintf(streams.Error, "model-gateway: %v\n", cause)
		return status
	}

	dir, err := call.Paths.StateDir()
	if err != nil {
		return fail(1, err)
	}
	file := filepath.Join(dir, stateName)
	current, err := policy.ReadWindows(file, call.Lookup)
	if err != nil {
		return fail(1, err)
	}
	if len(pairs) == 0 {
		report(call, current)
		return 0
	}

	// The whole batch is validated and applied in memory before any project or state write, so a refused pair
	// leaves every file as it was, even after earlier valid pairs.
	saved := current.Saved()
	for _, pair := range pairs {
		var value *string // nil is a missing operand, which the refusal names as undefined.
		if pair.HasValue {
			value = &pair.Value
		}
		update, err := policy.ParseUpdate(pair.Option, value)
		if err != nil {
			return fail(2, err)
		}
		if saved, err = update.Apply(saved); err != nil {
			return fail(1, err)
		}
	}

	previous := capOf(current.Cap("claude"))
	next, err := savedClaude(saved)
	if err != nil {
		return fail(1, err)
	}
	if !sameCap(previous, next) {
		store := wiring.Store{Paths: call.Paths, Lookup: call.Lookup}
		registrations, _, err := store.Projects(false)
		if err != nil {
			return fail(1, err)
		}
		if next != nil && len(registrations) == 0 {
			return fail(2, projectRequired)
		}
		files := make([]string, len(registrations))
		for i, r := range registrations {
			files[i] = r.File
		}
		changes, err := store.SyncWindow(files, previous, next)
		// Files changed before a failure stay changed: each settings file is replaced on its own, with no group
		// transaction, so they are reported whether or not the synchronization completed.
		for _, changed := range changes.Changed {
			_, _ = fmt.Fprintf(streams.Log, "updated autoCompactWindow in %s\n", changed)
		}
		for _, skipped := range changes.Skipped {
			_, _ = fmt.Fprintf(streams.Log, "skipped %s: %s\n", skipped.File, skipped.Reason)
		}
		if err != nil {
			return fail(1, err)
		}
	}

	if err := policy.WriteWindows(file, saved); err != nil {
		return fail(1, err)
	}
	_, _ = fmt.Fprintf(streams.Log, "saved context windows to %s\n", file)
	// The report is resolved again from the file just written and the call's environment as it is now.
	windows, err := policy.ReadWindows(file, call.Lookup)
	if err != nil {
		return fail(1, err)
	}
	report(call, windows)
	_, _ = fmt.Fprintln(streams.Log, restartNotice)
	return 0
}

// report prints the windows in force, each line prefixed with "context window ", with the Claude window lowered by
// the session's own autoCompactWindow setting when that setting is lower.
func report(call cmdctx.Call, windows policy.Windows) {
	for _, line := range windows.Report(sessionWindow(call), call.Lookup) {
		_, _ = fmt.Fprintf(call.Streams.Log, "context window %s\n", line)
	}
}

// capOf returns a Claude cap as SyncWindow takes it: nil for the full window, which a zero cap means.
func capOf(tokens int64) *int {
	if tokens == 0 {
		return nil
	}
	return new(int(tokens))
}

// sameCap reports whether two Claude caps, nil meaning full, are the same window.
func sameCap(a, b *int) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// savedClaude returns the Claude window of the saved values: a token count, or nil when the window is saved as full
// or not saved at all, which leaves the full default in force.
func savedClaude(saved []byte) (*int, error) {
	root, err := jsonx.DecodeWire(saved)
	if err != nil {
		return nil, err
	}
	claude, ok := member(root, "claude")
	switch {
	case !ok:
		return nil, nil
	case claude.Kind == '"' && text(claude) == "full":
		return nil, nil
	case claude.Kind == '0':
		return capOf(int64(claude.Number)), nil
	}
	return nil, errors.New("the saved Claude context window is neither a token count nor full")
}
