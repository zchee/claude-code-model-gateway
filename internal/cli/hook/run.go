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

package hook

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// Run validates the hook arguments and invokes the guarded publisher once.
func Run(ctx context.Context, args []string, publish func(context.Context) (string, error), stderr io.Writer) int {
	if stderr == nil {
		stderr = io.Discard
	}
	if len(args) != 1 || args[0] != "session-start" {
		_, _ = io.WriteString(stderr, "usage: model-gateway hook session-start\n")
		return 2
	}
	if publish == nil {
		_, _ = io.WriteString(stderr, "model-gateway: cannot publish.\n")
		return 1
	}
	path, err := publish(ctx)
	if err == nil {
		return 0
	}
	if errors.Is(err, migrate.ErrLegacy) {
		_, _ = io.WriteString(stderr, "model-gateway: legacy installation; run migrate.\n")
		return 1
	}
	if path == "" {
		_, _ = io.WriteString(stderr, "model-gateway: cannot publish.\n")
		return 1
	}
	_, _ = fmt.Fprintf(stderr, "model-gateway: cannot publish %s.\n", path)
	return 1
}
