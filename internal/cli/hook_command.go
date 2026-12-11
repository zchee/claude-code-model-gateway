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

package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"sync"

	"github.com/spf13/cobra"

	"github.com/zchee/claude-model-gateway/internal/cli/hook"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

func newHookCommand(p Process) *cobra.Command {
	return &cobra.Command{
		Use:                "hook",
		Short:              "Run internal Claude Code hook handlers",
		Hidden:             true,
		DisableFlagParsing: true,
		SilenceUsage:       true,
		SilenceErrors:      true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			stderr := cmd.ErrOrStderr()
			if len(args) != 1 || args[0] != "session-start" {
				return statusError(hook.Run(ctx, args, nil, stderr))
			}
			proc := p
			if proc.Cwd != nil {
				proc.Cwd = sync.OnceValues(proc.Cwd)
			}
			resolver := paths.New(proc.Lookup, proc.Home, proc.Cwd)
			// Keep admitting the cleaned spelling as well as the original state path.
			state, explicit, err := proc.admitStateDir(proc.Cwd, filepath.Clean)
			if err != nil {
				switch {
				case !explicit:
					_, _ = io.WriteString(stderr, "model-gateway: cannot publish.\n")
				case errors.Is(err, configanchor.ErrChanged) && !errors.Is(err, migrate.ErrLegacy):
					_, _ = io.WriteString(stderr, hook.AnchorChangedDiagnostic)
				default:
					_, _ = fmt.Fprintf(stderr, "model-gateway: %v\n", err)
				}
				return statusError(1)
			}
			status := hook.Run(ctx, args, func(checkCtx context.Context) (string, error) {
				return checkSessionStartHome(checkCtx, resolver.WithStateDir(state))
			}, stderr)
			if status != 0 {
				return statusError(status)
			}
			return nil
		},
	}
}

func checkSessionStartHome(ctx context.Context, resolver paths.Resolver) (string, error) {
	home, err := resolver.HomeDir()
	if err != nil {
		return "", err
	}
	legacyHome := filepath.Join(home, ".claude", paths.LegacyGatewayDirName)
	anchor, err := configanchor.Observe(home)
	if err != nil {
		return legacyHome, err
	}
	defer func() { _ = anchor.Close() }()
	if err := anchor.Check(); err != nil {
		return legacyHome, err
	}
	err = selfinstall.CheckLegacy(configanchor.With(ctx, anchor), resolver)
	if err == nil {
		if err := anchor.CheckHomeTrust(true); err != nil {
			return home, err
		}
		err = selfinstall.CheckLegacyLauncherDirectory(anchor)
	}
	if err != nil {
		if pathErr, ok := errors.AsType[*fs.PathError](err); ok && pathErr.Path != "" {
			return pathErr.Path, err
		}
		return legacyHome, err
	}
	return "", nil
}
