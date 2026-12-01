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

//go:build process && darwin

package gatewaytest

import (
	"context"
	"errors"
	"fmt"
	"os/signal"

	"golang.org/x/sys/unix"
)

type containmentPlatform struct{}

func setupContainment(ctx context.Context) (containmentPlatform, error) {
	if signal.Ignored(unix.SIGCHLD) {
		return containmentPlatform{}, errors.New("containment requires waitable SIGCHLD, currently ignored")
	}
	wpid, _, werr := waitAnyNoHang()
	if !errors.Is(werr, unix.ECHILD) {
		return containmentPlatform{}, fmt.Errorf("containment requires no pre-existing children (wait-any %d, %w)", wpid, werr)
	}
	if _, err := stableDirectChildPIDs(ctx); err != nil {
		return containmentPlatform{}, fmt.Errorf("preflight direct child enumeration: %w", err)
	}
	return containmentPlatform{}, nil
}

func finishContainment(_ context.Context, _ containmentPlatform, _ TokenReader, _, _, _ map[int]struct{}) ([]int, bool, error) {
	return nil, false, nil
}
