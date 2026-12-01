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
	"io"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"unicode/utf16"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
)

const (
	// maxSettingsBytes bounds the read of one Claude settings file, the bound the gateway's settings writer reads
	// under; a larger file is skipped.
	maxSettingsBytes = 16 << 20
	// maxSessionWindow is where a session setting is clamped before it becomes an integer. The window report compares
	// it only with a native window of at most one million tokens, so every larger setting has the same effect, and the
	// clamp keeps a setting beyond the 64-bit range from wrapping into a small cap.
	maxSessionWindow = 1 << 53
)

// sessionWindow returns the session's own autoCompactWindow with the context-window command's precedence
// (lib/commands.js:1249-1263): the first candidate whose JavaScript Number value is a positive whole number, from
// CLAUDE_CODE_AUTO_COMPACT_WINDOW in the call's environment, then the top-level member of the project-local,
// project-shared and user settings. It returns nil when no candidate qualifies.
//
// The project settings are those of the call's working directory; when the call's Cwd lookup fails or does not
// return an absolute directory, both are skipped and the user settings are still consulted. A user settings path that
// is not absolute is skipped rather than opened against the process's own working directory. A settings file that is
// missing, unreadable, not a regular file, too large or malformed is skipped, as the source skips it, because the
// setting only explains the report.
func sessionWindow(call cmdctx.Call) *policy.AutoCompact {
	if n := config.ClaudeAutoCompactWindow.Get(call.Lookup); n != nil {
		return autoCompact(*n, "CLAUDE_CODE_AUTO_COMPACT_WINDOW")
	}
	type settingsFile struct{ source, path string }
	var files []settingsFile
	if call.Cwd != nil {
		if dir, err := call.Cwd(); err == nil && filepath.IsAbs(dir) {
			files = append(files,
				settingsFile{"settings project-local", filepath.Join(dir, ".claude", "settings.local.json")},
				settingsFile{"settings project-shared", filepath.Join(dir, ".claude", "settings.json")})
		}
	}
	if user, err := call.Paths.UserSettingsPath(); err == nil && filepath.IsAbs(user) {
		files = append(files, settingsFile{"settings user", user})
	}
	for _, f := range files {
		value, ok := readAutoCompact(f.path)
		if !ok {
			continue
		}
		if n := config.JSNumber(numberInput(value)); n > 0 && n == math.Trunc(n) && !math.IsInf(n, 0) {
			return autoCompact(n, f.source)
		}
	}
	return nil
}

// autoCompact records a positive whole session setting and its source.
func autoCompact(n float64, source string) *policy.AutoCompact {
	return &policy.AutoCompact{Window: int64(min(n, maxSessionWindow)), Source: source}
}

// readAutoCompact returns the top-level autoCompactWindow member of a settings file, with JSON.parse semantics. It
// reports false when the file cannot be read or parsed, or has no such member. The open does not wait on a named
// pipe (Windows does not interpret the flag), and the type is checked on the opened file before it is read.
func readAutoCompact(path string) (jsonx.WireValue, bool) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return jsonx.WireValue{}, false
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxSettingsBytes {
		return jsonx.WireValue{}, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSettingsBytes+1))
	if err != nil || len(data) > maxSettingsBytes {
		return jsonx.WireValue{}, false
	}
	root, err := jsonx.DecodeWire(data)
	if err != nil {
		return jsonx.WireValue{}, false
	}
	value := member(root, "autoCompactWindow")
	return value, value.Kind != 0
}

// numberInput converts a decoded JSON value into the form config.JSNumber coerces as JavaScript's Number does. An
// object becomes an empty map, which coerces to NaN, so it is never a candidate.
func numberInput(v jsonx.WireValue) any {
	switch v.Kind {
	case 'n':
		return nil
	case 't':
		return true
	case 'f':
		return false
	case '0':
		return v.Number
	case '"':
		return string(utf16.Decode(v.Text))
	case '[':
		elements := make([]any, len(v.Elements))
		for i, e := range v.Elements {
			elements[i] = numberInput(e)
		}
		return elements
	}
	return map[string]any{}
}
