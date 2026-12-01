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

package launch

// PublishUnderFence exposes the stop marker's fenced publication to the external tests of this package.
var PublishUnderFence = publishUnderFence

// ResumeStart exposes the resumed-start fence sequence to the external tests of this package.
var ResumeStart = Gateway.resumeStart

// RecordedStop exposes the common recorded-stop helper to the external tests of this package.
type RecordedStop = recordedStop

// The steps of the common recorded-stop helper, its failure texts and their sentinel errors, for the external tests
// of this package.
var (
	RecordedStopReplace        = recordedStop.replace
	RecordedStopClosedListener = recordedStop.closedListener
	RecordedStopAwaitRelease   = recordedStop.awaitRelease
	RecordedStopOrphans        = recordedStop.orphans
	StopFailure                = stopFailure
	ErrRecordReplaced          = errRecordReplaced
	ErrExitUnconfirmed         = errExitUnconfirmed
)
