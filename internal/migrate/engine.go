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

package migrate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf16"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/jsonx"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

const legacyInstallationReason = "model-gateway: legacy installation detected; keep using the Node plugin"

// LegacyInstallationMessage is the diagnostic for a legacy installation that blocks ordinary publication.
const LegacyInstallationMessage = legacyInstallationReason + "."

// ErrLegacy indicates that a legacy installation prevents ordinary publication.
var ErrLegacy = errors.New(legacyInstallationReason)

// Options contains injected absolute paths and the selected end state.
type Options struct {
	Home, ProjectDir, StateDir, StableBinary, SourceBinary, PluginRoot, Version, EndState string
	SessionsClosed                                                                        bool
}

// Snapshot names the settings, installed legacy CLI and ordered read-only findings.
type Snapshot struct {
	Settings []string
	NodeCLI  string
	Findings []string
}

// Effects supplies generation-bound operations and owned settings edits.
type Effects struct {
	Check        func(context.Context, Options, string) (Snapshot, error)
	HookImage    func(string, []byte) ([]byte, error)
	RestoreHooks func(string, []byte, []byte, []byte) ([]byte, bool, error)
	Install      func(ctx context.Context, sourceBinary, stableBinary, journalDir string) error
	Start        func(ctx context.Context, generation, journalDir string) error
	Observe      func(ctx context.Context, generation, journalDir string) (string, procinfo.Record, error)
	Stop         func(ctx context.Context, expected procinfo.Record) error

	// observer receives the checkpoints of a run; nil reports nothing.
	observer EffectObserver
	// frameMode is the Mode of every checkpoint, set by the command that runs.
	frameMode string
	storage   *migrationStorage
}

// migrationStorage is the operation's retained directory and journal-entry authority.
// Its keys are lookup labels for bindings derived independently of journal strings.
type migrationStorage struct {
	anchor   *configanchor.Anchor
	dirs     map[string]*migrationDirectory
	files    map[string]*os.File
	settings map[string]migrationSetting
	lost     error
}

type migrationDirectory struct {
	file    *os.File
	parent  *os.File
	name    string
	private bool
}

type migrationSetting struct {
	target string
	link   *string
}

// report delivers one checkpoint to the observer, if there is one, and returns once the observer has returned.
func (fx Effects) report(op string, item, seq uint64, phase EffectPhase) {
	if fx.observer == nil {
		return
	}
	fx.observer(EffectFrame{Mode: fx.frameMode, Op: op, Item: item, Seq: seq, Phase: phase})
}

// Forward applies or resumes a selected end state.
func Forward(ctx context.Context, o Options, fx Effects, out, errOut io.Writer) int {
	out, errOut = normalizeStreams(out, errOut)
	if !validateCommon(o, fx, errOut) {
		return 1
	}
	if o.EndState != endStateStart && o.EndState != endStateKeepStopped {
		writeRefusal(errOut, fmt.Sprintf("unknown end state %q", o.EndState))
		return 1
	}
	fx.frameMode = o.EndState
	return forwardPlatform(ctx, o, fx, out, errOut)
}

// Rollback reverses the latest migration without starting either runtime.
func Rollback(ctx context.Context, o Options, fx Effects, out, errOut io.Writer) int {
	out, errOut = normalizeStreams(out, errOut)
	if !validateCommon(o, fx, errOut) {
		return 1
	}
	fx.frameMode = "rollback"
	return rollbackPlatform(ctx, o, fx, out, errOut)
}

func normalizeStreams(out, errOut io.Writer) (io.Writer, io.Writer) {
	if out == nil {
		out = io.Discard
	}
	if errOut == nil {
		errOut = io.Discard
	}
	return out, errOut
}

func validateCommon(o Options, fx Effects, errOut io.Writer) bool {
	if fx.Check == nil || fx.HookImage == nil || fx.RestoreHooks == nil ||
		fx.Install == nil || fx.Start == nil || fx.Observe == nil || fx.Stop == nil {
		writeRefusal(errOut, "missing migration effect callback")
		return false
	}
	if err := checkClean("home", o.Home); err != nil {
		writeRefusal(errOut, err.Error())
		return false
	}
	if err := checkClean("state directory", o.StateDir); err != nil {
		writeRefusal(errOut, "migration requires the normal state directory")
		return false
	}
	if o.StateDir != filepath.Join(o.Home, ".claude", paths.LegacyGatewayDirName) {
		writeRefusal(errOut, "migration requires the normal state directory")
		return false
	}
	return true
}

func writeRefusal(errOut io.Writer, reason string) {
	reason = strings.TrimSpace(reason)
	reason = strings.TrimPrefix(reason, "model-gateway: migration refused:")
	reason = strings.TrimSpace(reason)
	reason = strings.TrimSuffix(reason, ".")
	_, _ = fmt.Fprintf(errOut, "model-gateway: migration refused: %s.\n", reason)
}

func posixQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

func writeRollbackInstructions(out io.Writer, firstLine, projectDir, oldCLI string) {
	qp := posixQuote(projectDir)
	qc := posixQuote(oldCLI)
	_, _ = fmt.Fprintf(out, "%s\n%s\n%s\n%s\n%s\n%s\n",
		firstLine,
		"claude plugin enable model-gateway@eigenwise-toolshed --scope user",
		"cd -- "+qp+" && claude plugin enable model-gateway@eigenwise-toolshed --scope project",
		"cd -- "+qp+" && claude plugin enable model-gateway@eigenwise-toolshed --scope local",
		"# If the Node gateway should serve:",
		"node "+qc+" start",
	)
}

// launcherImage and updaterImage freeze the pre-split in-place format for the isolated migration engine fixtures.
// Live publication does not use them for recognition.
const launcherImage = `#!/usr/bin/env node
'use strict';
const { spawn } = require('node:child_process');
const { join } = require('node:path');
const file = join(__dirname, 'bin', 'model-gateway');
const args = process.argv.slice(2);
const child = spawn(file, args, { stdio: 'inherit', shell: false });
const handlers = new Map();
for (const signal of ['SIGHUP', 'SIGINT', 'SIGTERM', 'SIGQUIT']) {
  const forward = () => { child.kill(signal); };
  handlers.set(signal, forward);
  process.on(signal, forward);
}
function detach() {
  for (const [signal, forward] of handlers) process.removeListener(signal, forward);
}
child.once('error', () => {
  detach();
  process.stderr.write('model-gateway: could not run the stable binary; run claude-model-gateway setup.\n');
  process.exitCode = args[0] === 'readiness-gate' ? 2 : 1;
});
child.once('exit', (status, signal) => {
  detach();
  if (signal) process.kill(process.pid, signal);
  else process.exitCode = status;
});
`

const updaterImage = `#!/usr/bin/env node
'use strict';
const { spawn } = require('node:child_process');
const { join } = require('node:path');
const file = join(__dirname, 'bin', 'model-gateway');
const args = ['setup', '--preserve-wiring'];
const child = spawn(file, args, { stdio: 'inherit', shell: false });
const handlers = new Map();
for (const signal of ['SIGHUP', 'SIGINT', 'SIGTERM', 'SIGQUIT']) {
  const forward = () => { child.kill(signal); };
  handlers.set(signal, forward);
  process.on(signal, forward);
}
function detach() {
  for (const [signal, forward] of handlers) process.removeListener(signal, forward);
}
child.once('error', () => {
  detach();
  process.stderr.write('model-gateway: could not run the stable binary; run claude-model-gateway setup.\n');
  process.exitCode = args[0] === 'readiness-gate' ? 2 : 1;
});
child.once('exit', (status, signal) => {
  detach();
  if (signal) process.kill(process.pid, signal);
  else process.exitCode = status;
});
`

func isFutureBreadcrumb(data []byte) bool {
	doc, err := jsonx.DecodeWire(data)
	if err != nil || doc.Kind != '{' {
		return false
	}
	schema, ok := effectiveMember(doc, "schemaVersion")
	if !ok || schema.Kind != '0' {
		return false
	}
	n := schema.Number
	return !math.IsInf(n, 0) && n == math.Trunc(n) && n > 1
}

func renderBreadcrumb(pluginRoot, version, catalogPath string, manifest []byte) ([]byte, error) {
	doc, err := jsonx.DecodeWire(manifest)
	if err != nil {
		return nil, err
	}
	if doc.Kind != '{' {
		return nil, errors.New("plugin manifest is not a JSON object")
	}
	name, ok := effectiveMember(doc, "name")
	if !ok || name.Kind != '"' || !slices.Equal(name.Text, utf16.Encode([]rune("model-gateway"))) {
		return nil, errors.New("plugin manifest does not name model-gateway")
	}
	ver, ok := effectiveMember(doc, "version")
	if !ok || ver.Kind != '"' || len(ver.Text) == 0 || !slices.Equal(ver.Text, utf16.Encode([]rune(version))) {
		return nil, fmt.Errorf("plugin manifest version does not match %q", version)
	}

	text := func(units []uint16) jsonx.WireValue { return jsonx.WireValue{Kind: '"', Text: units} }
	str := func(s string) jsonx.WireValue { return text(utf16.Encode([]rune(s))) }
	num := func(n float64) jsonx.WireValue { return jsonx.WireValue{Kind: '0', Number: n} }
	member := func(k string, v jsonx.WireValue) jsonx.Member {
		return jsonx.Member{Name: utf16.Encode([]rune(k)), Value: v}
	}
	val := jsonx.WireValue{Kind: '{', Members: []jsonx.Member{
		member("schemaVersion", num(1)),
		member("name", str("model-gateway")),
		member("version", text(ver.Text)),
		member("root", str(pluginRoot)),
		member("capabilities", jsonx.WireValue{Kind: '[', Elements: []jsonx.WireValue{str("model-catalog")}}),
		member("catalog", jsonx.WireValue{Kind: '{', Members: []jsonx.Member{
			member("path", str(catalogPath)),
			member("schemaVersion", num(4)),
		}}),
	}}
	return jsonx.EncodeState(val)
}

func effectiveMember(obj jsonx.WireValue, name string) (jsonx.WireValue, bool) {
	units := utf16.Encode([]rune(name))
	for _, m := range slices.Backward(obj.Members) {
		if slices.Equal(m.Name, units) {
			return m.Value, true
		}
	}
	return jsonx.WireValue{}, false
}

// replayJournal parses manifest and complete LF-terminated events into a full journalReplay.
func replayJournal(manifestData, eventsData []byte) (*journalManifest, *journalReplay, []journalEvent, error) {
	m, err := parseManifest(manifestData)
	if err != nil {
		return nil, nil, nil, err
	}
	r := newJournalReplay(m)
	valid := bytes.LastIndexByte(eventsData, '\n') + 1
	var parsed []journalEvent
	var seq uint64
	for line := range bytes.Lines(eventsData[:valid]) {
		seq++
		e, err := parseEvent(line[:len(line)-1], seq)
		if err != nil {
			return nil, nil, nil, err
		}
		if err := r.apply(e); err != nil {
			return nil, nil, nil, err
		}
		parsed = append(parsed, e)
	}
	return m, r, parsed, nil
}
