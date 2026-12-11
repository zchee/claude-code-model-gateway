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

package hook

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
)

// AnchorChangedDiagnostic is the stderr line for a changed configuration anchor during session start.
const AnchorChangedDiagnostic = "model-gateway: configuration anchor changed; retry after initialization finishes if the layout is unchanged.\n"

// Run validates the hook arguments and checks installation eligibility without writing state.
func Run(ctx context.Context, args []string, check func(context.Context) (string, error), stderr io.Writer) int {
	if stderr == nil {
		stderr = io.Discard
	}
	if len(args) != 1 || args[0] != "session-start" {
		_, _ = io.WriteString(stderr, "usage: model-gateway hook session-start\n")
		return 2
	}
	if check == nil {
		_, _ = io.WriteString(stderr, "model-gateway: cannot publish.\n")
		return 1
	}
	path, err := check(ctx)
	if err == nil {
		return 0
	}
	if errors.Is(err, migrate.ErrLegacy) {
		if !cmdctx.WriteLegacyRefusal(stderr, err) {
			_, _ = io.WriteString(stderr, migrate.LegacyInstallationMessage+"\n")
		}
		return 1
	}
	if errors.Is(err, configanchor.ErrChanged) {
		_, _ = io.WriteString(stderr, AnchorChangedDiagnostic)
		return 1
	}
	if path == "" {
		_, _ = io.WriteString(stderr, "model-gateway: cannot publish.\n")
		return 1
	}
	_, _ = fmt.Fprintf(stderr, "model-gateway: cannot publish %s.\n", path)
	return 1
}
