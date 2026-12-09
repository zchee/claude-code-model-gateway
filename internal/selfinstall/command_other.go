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

package selfinstall

import (
	"errors"
	"io/fs"

	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
)

type homeLock struct{}

// readBoundedRegular returns errors.ErrUnsupported on non-Unix platforms.
func readBoundedRegular(string, int64) ([]byte, bool, error) {
	return nil, false, errors.ErrUnsupported
}

// acquireHomeLock returns errors.ErrUnsupported on non-Unix platforms.
func acquireHomeLock(home, _ string, _ ...*configanchor.Anchor) (*homeLock, error) {
	return nil, &prefixedPathError{
		prefix: diagLockPrefix,
		err:    &fs.PathError{Op: "lock", Path: home, Err: errors.ErrUnsupported},
	}
}

// releaseHomeLock is a no-op on non-Unix platforms.
func releaseHomeLock(*homeLock) error { return nil }

// revalidateHomeLock always reports false on non-Unix platforms.
func revalidateHomeLock(*homeLock, string, string) bool { return false }

// publishImagesAt returns errors.ErrUnsupported on non-Unix platforms.
func publishImagesAt(_ *homeLock, gatewayHome string, images []Image) error {
	target := gatewayHome
	if len(images) > 0 {
		target = images[0].Path
	}
	return publishFailure(target, errors.ErrUnsupported)
}
