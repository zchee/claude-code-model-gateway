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
	"context"
	"errors"
	"os"
)

// transact fails closed on non-Unix platforms: they offer neither the descriptor-relative publication nor the
// execution of an opened descriptor that the installation requires.
func transact(context.Context, Options, func(string) error, func(*os.File) error) (bool, error) {
	return false, errors.ErrUnsupported
}

// sweep returns errors.ErrUnsupported on non-Unix platforms.
func sweep(context.Context, string) ([]string, error) { return nil, errors.ErrUnsupported }
