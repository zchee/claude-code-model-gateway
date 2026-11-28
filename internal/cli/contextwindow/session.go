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

package contextwindow

import (
	"io"
	"math"
	"path/filepath"
	"unicode/utf16"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
)

const (
	// maxSettingsBytes bounds the read of one settings file, the bound the gateway's settings writer reads under.
	maxSettingsBytes = 16 << 20

	// maxSessionWindow is where a session setting is clamped before it becomes an integer. The report compares the
	// setting only with a native window of at most one million tokens, so every larger setting has the same effect,
	// and the clamp keeps a setting beyond the 64-bit range from wrapping into a small cap.
	maxSessionWindow = 1 << 53
)

// settingsFile is one Claude settings file that can set the session's autoCompactWindow, named as the report names it.
type settingsFile struct {
	source, path string
}

// sessionWindow returns the session's own autoCompactWindow: the first candidate whose JavaScript Number value is a
// positive whole number, from CLAUDE_CODE_AUTO_COMPACT_WINDOW in the call's environment, then the top-level member of
// the project-local, project-shared and user settings. It returns nil when no candidate qualifies.
//
// The project settings are those of the call's working directory; when the call's Cwd lookup fails or does not return
// an absolute directory, both are skipped and the user settings are still consulted. A user settings path that is
// not absolute, which a relative HOME produces, is skipped rather than opened against the process's own working
// directory. A settings file that is missing, unreadable, not a regular file, too large or malformed is skipped,
// because the setting only explains the report.
func sessionWindow(call cmdctx.Call) *policy.AutoCompact {
	if n := config.ClaudeAutoCompactWindow.Get(call.Lookup); n != nil {
		return autoCompact(*n, "CLAUDE_CODE_AUTO_COMPACT_WINDOW")
	}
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
		value, ok := readSetting(f.path)
		if !ok {
			continue
		}
		if n := config.JSNumber(jsValue(value)); n > 0 && n == math.Trunc(n) && !math.IsInf(n, 0) {
			return autoCompact(n, f.source)
		}
	}
	return nil
}

// autoCompact records a positive whole session setting and its source.
func autoCompact(n float64, source string) *policy.AutoCompact {
	return &policy.AutoCompact{Window: int64(min(n, maxSessionWindow)), Source: source}
}

// readSetting returns the top-level autoCompactWindow member of a settings file, with JSON.parse semantics: a
// repeated member counts with its last value. It reports false when the file cannot be read or parsed as an object,
// or has no such member.
func readSetting(path string) (jsonx.WireValue, bool) {
	f, err := openForRead(path)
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
	return member(root, "autoCompactWindow")
}

// member returns an object's member by name. jsonx.DecodeWire already keeps only the last of repeated members.
func member(object jsonx.WireValue, name string) (jsonx.WireValue, bool) {
	if object.Kind != '{' {
		return jsonx.WireValue{}, false
	}
	for _, m := range object.Members {
		if string(utf16.Decode(m.Name)) == name {
			return m.Value, true
		}
	}
	return jsonx.WireValue{}, false
}

// text returns a string value's text; an unpaired surrogate becomes U+FFFD.
func text(v jsonx.WireValue) string {
	return string(utf16.Decode(v.Text))
}

// jsValue converts a decoded JSON value into the form config.JSNumber coerces as JavaScript's Number does. An object
// becomes an empty map, which coerces to NaN; an object whose own toString member would make JavaScript's conversion
// throw is therefore not a candidate either.
func jsValue(v jsonx.WireValue) any {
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
		return text(v)
	case '[':
		elements := make([]any, len(v.Elements))
		for i, e := range v.Elements {
			elements[i] = jsValue(e)
		}
		return elements
	}
	return map[string]any{}
}
