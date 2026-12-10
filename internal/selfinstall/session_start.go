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

package selfinstall

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

const breadcrumbFutureReason = "future-schema"

// SessionStartResult describes the breadcrumb outcome of one SessionStart publication pass.
type SessionStartResult struct {
	BreadcrumbPath    string
	BreadcrumbWritten bool
	BreadcrumbReason  string // "" when written or omitted; "future-schema" when preserved
}

// PublishSessionStart publishes the command and updater launchers and, when a plugin root and manifest are supplied,
// atomically writes or preserves the toolshed registry breadcrumb while the home publication lock is held.
func PublishSessionStart(ctx context.Context, resolver paths.Resolver, p Publication) (SessionStartResult, error) {
	lock, gatewayHome, err := validatePublicationLock(ctx, resolver, p)
	if err != nil {
		return SessionStartResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return SessionStartResult{}, err
	}
	cmdTarget := filepath.Join(gatewayHome, commandLauncherName)
	updTarget := filepath.Join(gatewayHome, updateLauncherName)
	images, err := PublisherFiles(p)
	if err != nil {
		return SessionStartResult{}, publishFailure(cmdTarget, err)
	}
	if len(images) < 2 || images[0].Path != cmdTarget || images[1].Path != updTarget {
		return SessionStartResult{}, publishFailure(cmdTarget, errors.New("unexpected launcher images"))
	}
	verifySettled, err := publishImagesAt(ctx, lock, resolver, images[:2], 2)
	if err != nil {
		return SessionStartResult{}, err
	}
	if len(images) < 3 {
		return SessionStartResult{}, nil
	}
	breadcrumb := images[2]
	written, reason, err := publishBreadcrumbAt(lock, breadcrumb, verifySettled)
	if err != nil {
		return SessionStartResult{}, err
	}
	return SessionStartResult{
		BreadcrumbPath:    breadcrumb.Path,
		BreadcrumbWritten: written,
		BreadcrumbReason:  reason,
	}, nil
}
