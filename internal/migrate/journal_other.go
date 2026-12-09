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

//go:build !unix

package migrate

import (
	"errors"

	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
)

func openAnchoredMigrationRoot(*configanchor.Anchor) (*migrationRoot, bool, error) {
	return nil, false, errors.ErrUnsupported
}

// migrationRoot is not available here: the history cannot be read without
// following symlinks, so it is never classified.
type migrationRoot struct{}

// openMigrationRoot fails closed on platforms without descriptor-relative
// no-follow opens.
func openMigrationRoot(string) (*migrationRoot, bool, error) {
	return nil, false, errors.ErrUnsupported
}

func (*migrationRoot) nextNames(int) ([]string, error) { return nil, errors.ErrUnsupported }

func (*migrationRoot) readJournal(string) (manifest, events []byte, err error) {
	return nil, nil, errors.ErrUnsupported
}

func (*migrationRoot) close() {}
