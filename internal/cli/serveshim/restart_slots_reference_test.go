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

// The restart's acceptance, its ticketed start and the state they keep have no caller in the supervisor yet: only the
// process tier's tests reach them. Every build of the package's tests refers to them here, with their declared types,
// so that no build reports them as unused and every build fails when a declaration changes.

package serveshim

import (
	"context"
	"time"
)

var (
	_ func(*shim, context.Context, []byte) error = (*shim).restart
	_ func(*shim, uint64)                        = (*shim).startWorkerTicket
	_ func(*shim)                                = testHooks{}.supervisorReady

	_ uint64         = shim{}.startSeq
	_ uint64         = shim{}.pendingStart
	_ bool           = shim{}.pendingImmediate
	_ *workerProc    = shim{}.ending
	_ *restartAction = shim{}.launchAction
	_ chan struct{}  = shim{}.lastRequested
	_ chan struct{}  = shim{}.restartSlot
	_ *restartAction = workerProc{}.restart
	_ chan struct{}  = workerProc{}.lastRequested
	_ chan struct{}  = restartAction{}.requested
	_ *time.Timer    = restartAction{}.deadline
	_ bool           = restartAction{}.expired
)
