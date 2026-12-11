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

//go:build !linux && !darwin

package configanchor

import (
	"errors"
	"os"
)

type observation struct {
	home, config, link       *os.File
	goGateway, legacyGateway struct{ file *os.File }
	target                   string
}

// Observe is unsupported without descriptor-relative access and link pinning.
func Observe(string) (*Anchor, error) { return nil, errors.ErrUnsupported }

// Check is unsupported on this platform.
func (*Anchor) Check() error { return errors.ErrUnsupported }

// LockHome is unsupported on this platform.
// CheckHomeTrust returns errors.ErrUnsupported when a home cannot be observed.
func (*Anchor) CheckHomeTrust(bool) error { return errors.ErrUnsupported }

func (*Anchor) LockHome(bool) error { return errors.ErrUnsupported }

// PinLink is unsupported on this platform.
func PinLink(*os.File, string) (*os.File, error) { return nil, errors.ErrUnsupported }

// CheckWorkerBirths is a no-op without linked configuration support.
func (*Anchor) CheckWorkerBirths() error { return nil }

// PinLaunchPath is unsupported on this platform.
func PinLaunchPath(string, bool) (*os.File, error) { return nil, errors.ErrUnsupported }

// HomeMatches reports false on this platform.
func (*Anchor) HomeMatches() bool { return false }

// UnlockHome is unsupported on this platform.
func (*Anchor) UnlockHome() error { return errors.ErrUnsupported }

// Initialize is unsupported on this platform.
func (*Anchor) Initialize() error { return errors.ErrUnsupported }

// InitializeGoGateway is unsupported on this platform.
func (*Anchor) InitializeGoGateway() error { return errors.ErrUnsupported }

// InitializeLegacyGateway is unsupported on this platform.
func (*Anchor) InitializeLegacyGateway() error { return errors.ErrUnsupported }

// Close has nothing to release on this platform.
func (*Anchor) Close() error { return nil }
