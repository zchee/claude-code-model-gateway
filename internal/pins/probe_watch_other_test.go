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

//go:build !linux

package pins_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

// pinsTWatcher stands in for the Linux rename watch; elsewhere the publication count is not decided.
type pinsTWatcher struct{}

// pinsTWatch creates the private staging subdirectory, as the Linux watch does, so the state trees
// are the same on every platform, and returns a watcher that decides nothing.
func pinsTWatch(t *testing.T, dir, _ string) *pinsTWatcher {
	t.Helper()
	if err := os.Mkdir(filepath.Join(dir, atomicfile.StagingDirName), 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		t.Fatal(err)
	}
	return &pinsTWatcher{}
}

// arrivals reports that the count is not decided on this platform.
func (*pinsTWatcher) arrivals(*testing.T) (count int, decided bool) { return 0, false }
