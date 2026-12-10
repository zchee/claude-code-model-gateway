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

//go:build process && unix

package selfinstall

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// slTSpawnGatePreload holds the launcher inside spawn until the test releases it, without blocking the real child.
const slTSpawnGatePreload = `'use strict';
const childProcess = require('node:child_process');
const fs = require('node:fs');
const spawn = childProcess.spawn;
const gate = 3;
childProcess.spawn = function (...args) {
  const child = Reflect.apply(spawn, this, args);
  try {
    const release = Buffer.alloc(1);
    if (fs.readSync(gate, release, 0, release.length, null) === 0) {
      throw new Error('closed without release');
    }
    if (release.toString() !== 'R') {
      throw new Error('invalid release byte');
    }
    fs.closeSync(gate);
  } catch (error) {
    fs.writeSync(2, 'launcher spawn gate: ' + error.message + '\n');
    process.exit(1);
  }
  return child;
};
`

func TestLauncherSignalWaitsForForwarder(t *testing.T) {
	tests := map[string]struct {
		updater bool
	}{
		// The helper sends SIGTERM only after model-gateway.js can forward it.
		"success: command can forward SIGTERM when the helper sends it": {},
		// The helper sends SIGTERM only after update.js can forward it.
		"success: updater can forward SIGTERM when the helper sends it": {updater: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sb := slTPrepare(t, true)
			sb.launcherPreload = filepath.Join(sb.root, "spawn-gate.cjs")
			sinsTWrite(t, sb.launcherPreload, []byte(slTSpawnGatePreload), 0o600)
			script := sb.launcher
			if tt.updater {
				script = sb.updater
			}

			gateR, gateW, err := os.Pipe()
			if err != nil {
				t.Fatalf("create launcher spawn gate: %v", err)
			}
			sb.launcherGateR, sb.launcherGateW = gateR, gateW
			defer func() { _ = sb.launcherGateW.Close() }()
			got := slTRunSignal(t, sb, script, syscall.SIGTERM, "SIGTERM", true)
			want := slTOutcome{Status: slTForwardExitStatus, Log: "caught:SIGTERM\n"}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("signal outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
