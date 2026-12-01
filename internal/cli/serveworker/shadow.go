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

package serveworker

import (
	"errors"
	"math"
	"net"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/shadow"
)

// ShadowResources declares worker, routing, usage and cache resources without creating them.
func ShadowResources(opts Options, into *shadow.Resources) error {
	if into == nil {
		return errors.New("serveworker: nil shadow resources destination")
	}
	lookup := opts.Lookup
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	resolver := paths.New(lookup, opts.Home, opts.Cwd)
	state, err := resolver.StateDir()
	if err != nil {
		return err
	}
	rawPort := config.SupervisorWorkerPort(lookup)
	if math.IsNaN(rawPort) || rawPort <= 0 || rawPort > 65535 || rawPort != math.Trunc(rawPort) {
		return errors.New("model-gateway: shadow worker requires a nonzero CODEX_GATEWAY_WORKER_PORT")
	}
	into.Binds = append(into.Binds, net.JoinHostPort("127.0.0.1", strconv.Itoa(int(rawPort))))

	sock, err := resolver.SocketPath()
	if err != nil {
		return err
	}
	dispatchPath, err := resolver.DispatchCachePath()
	if err != nil {
		return err
	}
	bodyDir, err := resolver.RequestBodyDir()
	if err != nil {
		return err
	}
	into.Writes = append(into.Writes,
		filepath.Join(state, "logs"),
		filepath.Join(state, "anthropic-models.json"),
		sock,
		dispatchPath,
		bodyDir,
	)
	if config.RequestLog.Get(lookup) {
		logPath, err := resolver.RequestLogPath()
		if err != nil {
			return err
		}
		into.Writes = append(into.Writes, logPath)
	}
	into.Dials = append(into.Dials, "unix:"+sock)

	into.Upstreams = append(into.Upstreams,
		canonicalUpstreamAuthority(config.Upstream.Get(lookup)),
		canonicalUpstreamAuthority(config.GrokEndpoint.Get(lookup)),
	)
	if enabled := config.LMStudioEnabled.Get(lookup); enabled != nil && *enabled {
		lm := config.LMStudioBaseURL.Get(lookup)
		switch {
		case lm.Reason != "":
			into.Upstreams = append(into.Upstreams, "<invalid>")
		case lm.Origin != "":
			into.Upstreams = append(into.Upstreams, canonicalUpstreamAuthority(lm.Origin))
		default:
			into.Upstreams = append(into.Upstreams, "127.0.0.1:1234")
		}
	}
	if llama := config.LlamaServerPort.Get(lookup); llama.Configured {
		if llama.Invalid != "" || llama.Port == 0 {
			into.Upstreams = append(into.Upstreams, "<invalid>")
		} else {
			into.Upstreams = append(into.Upstreams, net.JoinHostPort("127.0.0.1", strconv.Itoa(int(llama.Port))))
		}
	}
	return nil
}

func canonicalUpstreamAuthority(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return "<invalid>"
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "<invalid>"
	}
	host := u.Hostname()
	if host == "" {
		return "<invalid>"
	}
	port := u.Port()
	if port == "" {
		if scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return net.JoinHostPort(strings.ToLower(host), port)
}
