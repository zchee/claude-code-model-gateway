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

package launch_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

func startRecTCallResume(
	t *testing.T,
	g launch.Gateway,
	ctx context.Context,
	acquire func(context.Context) (func() error, error),
	exe string,
	env []string,
	logPath string,
) (int, error, bool) {
	t.Helper()
	var pid int
	var err error
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		pid, err = launch.ResumeStart(g, ctx, acquire, exe, env, logPath)
	}()
	if panicked != nil {
		t.Errorf("ResumeStart panicked: %v", panicked)
		return 0, nil, false
	}
	return pid, err, true
}

func TestResumedStartFence(t *testing.T) {
	errAcquire := errors.New("planted fence acquire failure")
	errSpawn := errors.New("planted spawn failure")
	errRelease := errors.New("planted fence release failure")

	const testExe = "/opt/model-gateway/bin/model-gateway"

	tests := map[string]struct {
		cancelBeforeSpawn bool
		acquireErr        error
		spawnPID          int
		spawnErr          error
		releaseErr        error
		dirMarker         bool
		wantPID           int
		wantMarkerPresent bool
		wantSpawnCalls    int32
		wantReleaseCalls  int32
		wantErr           bool
		wantIs            []error
		wantPrimarySubstr string
		wantSecondSubstr  string
	}{
		"success: fence acquired before spawn marker removed before release once": {
			spawnPID:          4321,
			wantPID:           4321,
			wantMarkerPresent: false,
			wantSpawnCalls:    1,
			wantReleaseCalls:  1,
		},
		"error: acquire failure leaves marker intact and skips spawn and release": {
			acquireErr:        errAcquire,
			wantMarkerPresent: true,
			wantSpawnCalls:    0,
			wantReleaseCalls:  0,
			wantErr:           true,
			wantIs:            []error{errAcquire},
		},
		"error: ended caller before spawn releases once and leaves marker intact": {
			cancelBeforeSpawn: true,
			wantMarkerPresent: true,
			wantSpawnCalls:    0,
			wantReleaseCalls:  1,
			wantErr:           true,
			wantIs:            []error{context.Canceled},
		},
		"error: spawn failure releases once and leaves marker intact": {
			spawnErr:          errSpawn,
			wantMarkerPresent: true,
			wantSpawnCalls:    1,
			wantReleaseCalls:  1,
			wantErr:           true,
			wantIs:            []error{errSpawn},
		},
		"error: spawn and release failures report spawn error first": {
			spawnErr:          errSpawn,
			releaseErr:        errRelease,
			wantMarkerPresent: true,
			wantSpawnCalls:    1,
			wantReleaseCalls:  1,
			wantErr:           true,
			wantIs:            []error{errSpawn, errRelease},
			wantPrimarySubstr: errSpawn.Error(),
			wantSecondSubstr:  errRelease.Error(),
		},
		"error: nonpositive pid with nil spawn error releases once and keeps marker": {
			spawnPID:          0,
			wantMarkerPresent: true,
			wantSpawnCalls:    1,
			wantReleaseCalls:  1,
			wantErr:           true,
			wantPrimarySubstr: "guardian launch produced no process id for " + testExe + "; see ",
		},
		"error: nonpositive pid and release failure keep pid error primary": {
			spawnPID:          -1,
			releaseErr:        errRelease,
			wantMarkerPresent: true,
			wantSpawnCalls:    1,
			wantReleaseCalls:  1,
			wantErr:           true,
			wantIs:            []error{errRelease},
			wantPrimarySubstr: "guardian launch produced no process id for " + testExe + "; see ",
			wantSecondSubstr:  errRelease.Error(),
		},
		"error: marker removal error releases fence once": {
			spawnPID:          4321,
			dirMarker:         true,
			wantMarkerPresent: true,
			wantSpawnCalls:    1,
			wantReleaseCalls:  1,
			wantErr:           true,
		},
		"error: release error after marker removal is returned": {
			spawnPID:          4321,
			releaseErr:        errRelease,
			wantMarkerPresent: false,
			wantSpawnCalls:    1,
			wantReleaseCalls:  1,
			wantErr:           true,
			wantIs:            []error{errRelease},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			stateDir := t.TempDir()
			files := lifecycle.Files{StateDir: stateDir}
			if tt.dirMarker {
				markerDir := filepath.Join(stateDir, "intentionally-stopped.json")
				if err := os.MkdirAll(filepath.Join(markerDir, "keep"), 0o700); err != nil {
					t.Fatal(err)
				}
			} else if err := files.Stop(); err != nil {
				t.Fatal(err)
			}

			var acquireCalls, spawnCalls, releaseCalls atomic.Int32
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			acquire := func(context.Context) (func() error, error) {
				acquireCalls.Add(1)
				if tt.acquireErr != nil {
					return nil, tt.acquireErr
				}
				if tt.cancelBeforeSpawn {
					cancel()
				}
				return func() error {
					releaseCalls.Add(1)
					return tt.releaseErr
				}, nil
			}

			logPath := filepath.Join(stateDir, "logs", "guardian.log")
			var markerRemovedDuringSpawn bool
			g := launch.Gateway{
				StateDir: stateDir,
				Spawn: func(string, []string, string) (int, error) {
					spawnCalls.Add(1)
					if releaseCalls.Load() != 0 {
						t.Errorf("fence was released before Spawn returned")
					}
					present, _ := files.StopMarkerPresent()
					markerRemovedDuringSpawn = !present
					return tt.spawnPID, tt.spawnErr
				},
			}

			pid, err, ok := startRecTCallResume(t, g, ctx, acquire, testExe, []string{"TEST=1"}, logPath)
			if !ok {
				return
			}
			if markerRemovedDuringSpawn {
				t.Errorf("stop marker was removed before Spawn returned")
			}
			if diff := gocmp.Diff(int32(1), acquireCalls.Load()); diff != "" {
				t.Errorf("acquire calls mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantSpawnCalls, spawnCalls.Load()); diff != "" {
				t.Errorf("spawn calls mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantReleaseCalls, releaseCalls.Load()); diff != "" {
				t.Errorf("release calls mismatch (-want +got):\n%s", diff)
			}
			if tt.wantErr {
				if err == nil {
					t.Fatalf("ResumeStart() err = nil, want non-nil")
				}
				for _, target := range tt.wantIs {
					if !errors.Is(err, target) {
						t.Errorf("ResumeStart() err = %v, want errors.Is(_, %v)", err, target)
					}
				}
				if tt.wantPrimarySubstr != "" {
					pIdx := strings.Index(err.Error(), tt.wantPrimarySubstr)
					if pIdx < 0 {
						t.Errorf("ResumeStart() err = %q, want substring %q", err.Error(), tt.wantPrimarySubstr)
					}
					if tt.wantSecondSubstr != "" {
						sIdx := strings.Index(err.Error(), tt.wantSecondSubstr)
						if sIdx <= pIdx {
							t.Errorf("ResumeStart() err = %q, want %q before %q", err.Error(), tt.wantPrimarySubstr, tt.wantSecondSubstr)
						}
					}
				}
			} else {
				if err != nil {
					t.Fatalf("ResumeStart() unexpected err = %v", err)
				}
				if diff := gocmp.Diff(tt.wantPID, pid); diff != "" {
					t.Errorf("ResumeStart() pid mismatch (-want +got):\n%s", diff)
				}
			}

			present, _ := files.StopMarkerPresent()
			if diff := gocmp.Diff(tt.wantMarkerPresent, present); diff != "" {
				t.Errorf("stop marker presence mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
