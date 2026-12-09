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

//go:build !linux && !darwin

package release

import (
	"context"
	"os"
)

// stage is never opened on this system: it lacks the descriptor-relative calls that keep every operation inside
// the held staging directory, so the release fails closed.
type stage struct{}

// tempFile is never created on this system.
type tempFile struct{ f *os.File }

// openStage refuses every staging directory on this system.
func openStage(string) (*stage, error) { return nil, errInvalidStage }

func openHeldStage(*os.File, func() error) (*stage, error) { return nil, errInvalidStage }

func (*stage) close() {}

func (*stage) checkAbsent() error { return errInvalidStage }

func (*stage) createTemp(string) (*tempFile, error) { return nil, errInvalidStage }

func (*stage) discard(*tempFile) error { return nil }

func (*stage) publish(context.Context, *tempFile, func(*os.File) error) (string, error) {
	return "", errInvalidStage
}

// ghToken never runs a helper on this system; the request stays anonymous.
func ghToken(context.Context, []string) (string, error) { return "", nil }
