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

// The process tier on darwin and linux exercises the launch adapters. Every other build of the package's tests
// refers to them here, with their declared types, so that no build reports them as unused before the supervisor
// calls them and every build fails when a declaration changes.

//go:build !process || !(darwin || linux)

package serveshim

import (
	"context"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

var (
	_ func(string) (workerproc.Executable, error)             = inspect
	_ func(context.Context, string, []string) ([]byte, error) = readVersion
)
