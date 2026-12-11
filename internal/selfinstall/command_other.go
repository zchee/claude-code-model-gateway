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

//go:build !unix

package selfinstall

import (
	"context"
	"errors"
	"io/fs"
	"os"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

type homeLock struct {
	anchor     *configanchor.Anchor
	registries []registryObservation
}

func inspectLegacyRuntime(context.Context, *configanchor.Anchor) (string, error) {
	return "", errors.ErrUnsupported
}

func collectLegacyRuntime(context.Context, *configanchor.Anchor) []string { return nil }

// readBoundedRegular returns errors.ErrUnsupported on non-Unix platforms.
func readBoundedRegular(string, int64) ([]byte, bool, error) {
	return nil, false, errors.ErrUnsupported
}

// readBoundedRegularAt returns errors.ErrUnsupported on non-Unix platforms.
func readBoundedRegularAt(*os.File, string, int64) ([]byte, fs.FileInfo, error) {
	return nil, nil, errors.ErrUnsupported
}

// acquireHomeLock returns errors.ErrUnsupported on non-Unix platforms.
func acquireHomeLock(home, _ string, _ ...*configanchor.Anchor) (*homeLock, error) {
	return nil, &prefixedPathError{
		prefix: diagLockPrefix,
		err:    &fs.PathError{Op: "lock", Path: home, Err: errors.ErrUnsupported},
	}
}

// homeLockBusy reports false on non-Unix platforms, where the home lock is unsupported.
func homeLockBusy(error) bool { return false }

// releaseHomeLock is a no-op on non-Unix platforms.
func releaseHomeLock(*homeLock) error { return nil }

// revalidateHomeLock always reports false on non-Unix platforms.
func revalidateHomeLock(*homeLock, string, string) bool { return false }

// publishImagesAt returns errors.ErrUnsupported on non-Unix platforms.
func publishImagesAt(_ context.Context, _ *homeLock, _ paths.Resolver, images []Image, _ int) (func() error, error) {
	return nil, publishFailure(images[0].Path, errors.ErrUnsupported)
}
