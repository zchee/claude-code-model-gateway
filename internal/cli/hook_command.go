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

package cli

import (
	"cmp"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/zchee/claude-code-model-gateway/internal/cli/hook"
	"github.com/zchee/claude-code-model-gateway/internal/cli/version"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
)

const maxHookManifestBytes = 1 << 20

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
			status := hook.Run(ctx, args, func(pubCtx context.Context) (string, error) {
				return publishSessionStart(pubCtx, p)
			}, cmd.ErrOrStderr())
			if status != 0 {
				return statusError(status)
			}
			return nil
		},
	}
}

func publishSessionStart(ctx context.Context, p Process) (string, error) {
	resolver := paths.New(p.Lookup, p.Home, p.Cwd)
	home, err := resolver.HomeDir()
	if err != nil {
		return "", err
	}
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return "", err
	}
	pub := sessionStartPublication(p.Lookup, home, cmp.Or(version.String(), "0.0.0-dev"))
	err = selfinstall.WithEligibleHome(ctx, resolver, func(lockCtx context.Context) error {
		_, pubErr := selfinstall.PublishSessionStart(lockCtx, resolver, pub)
		return pubErr
	})
	if err != nil {
		if pathErr, ok := errors.AsType[*fs.PathError](err); ok && pathErr.Path != "" {
			return pathErr.Path, err
		}
		return gatewayHome, err
	}
	return "", nil
}

func sessionStartPublication(lookup func(string) (string, bool), home, ver string) selfinstall.Publication {
	base := selfinstall.Publication{Home: home, Version: ver}
	pluginRoot := config.PluginRoot.Get(lookup)
	if pluginRoot == "" || !filepath.IsAbs(pluginRoot) || filepath.Clean(pluginRoot) != pluginRoot {
		return base
	}
	manifest, ok := readBoundedPluginManifest(pluginRoot)
	if !ok {
		return base
	}
	candidate := selfinstall.Publication{
		Home:       home,
		PluginRoot: pluginRoot,
		Version:    ver,
		Manifest:   manifest,
	}
	if _, err := selfinstall.PublisherFiles(candidate); err != nil {
		return base
	}
	return candidate
}

func readBoundedPluginManifest(pluginRoot string) ([]byte, bool) {
	dirInfo, err := os.Lstat(pluginRoot)
	if err != nil || !dirInfo.IsDir() {
		return nil, false
	}
	root, err := os.OpenRoot(pluginRoot)
	if err != nil {
		return nil, false
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(".claude-plugin/plugin.json")
	if err != nil {
		return nil, false
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxHookManifestBytes {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxHookManifestBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxHookManifestBytes {
		return nil, false
	}
	return data, true
}
