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

package selfinstall

import (
	"context"
	"os"

	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

// StableCommandPath resolves the installed path even when the file does not exist.
func StableCommandPath(resolver paths.Resolver) (string, error) { panic("not implemented") }

// Options supplies the running executable, its claimed release version and child environment.
type Options struct {
	Paths      paths.Resolver
	Executable string
	Version    string
	Environ    []string
}

// CheckRelease rejects an unversioned or development build without filesystem access.
func CheckRelease(version string) error { panic("not implemented") }

// install uses the same transaction as Install with an optional acknowledged transition barrier.
func install(ctx context.Context, opts Options, transition func(point string) error, syncFile func(*os.File) error) (bool, error) {
	panic("not implemented")
}

// Install reports whether the stable directory entry was replaced, even on a subsequent sync error.
func Install(ctx context.Context, opts Options) (bool, error) { panic("not implemented") }

// Sweep reports retained prior image basenames in bytewise order; it never deletes an image.
func Sweep(ctx context.Context, resolver paths.Resolver) ([]string, error) { panic("not implemented") }
