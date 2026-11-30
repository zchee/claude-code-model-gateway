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

//go:build process && (linux || darwin)

package gatewaytest

import "context"

// NativeScriptedVersion observes a version invocation and performs one bounded output script.
const NativeScriptedVersion NativeRole = 'a'

// NativeVersionEnv selects fixed synthetic environment probes; bits 0 and 1 select supplied and ambient.
type NativeVersionEnv uint8

// NativeVersionOutput selects empty (0), literal line (1), numeric version (2), or counted pattern (3).
type NativeVersionOutput uint8

// NativeVersionScript specifies stdout and either an acknowledged exit or an unacknowledged hold.
type NativeVersionScript struct {
	Output  NativeVersionOutput
	Line    string
	Version [3]uint32
	Count   uint16
	Hold    bool
	Status  uint8
}

// NativeInvocation reports argc, exact argv[1] comparison and selected environment classes in catalog order.
type NativeInvocation struct {
	Argc           uint32
	Argv1IsVersion bool
	Classes        []uint8
}

// PrepareNativeScripted stages one verified scripted-version launch and fixes its environment selection.
func PrepareNativeScripted(env Environment, dir string, probes NativeVersionEnv) (*NativeTrial, error) {
	panic("not implemented")
}

// AdmitScripted binds the authenticated peer to an independently witnessed launch and sends its validated script.
func (p *NativePeer) AdmitScripted(ctx context.Context, boundPID int, script NativeVersionScript) error {
	panic("not implemented")
}

// ReadScriptedAnnounce receives and validates the invocation report without releasing stdout.
func (p *NativePeer) ReadScriptedAnnounce(ctx context.Context) (NativeInvocation, error) {
	panic("not implemented")
}

// ReleaseScripted authorizes output without waiting for a write, exit, or acknowledgment.
func (p *NativePeer) ReleaseScripted(ctx context.Context) error {
	panic("not implemented")
}

// ReadScriptedPrinted witnesses the completed stdout write of an exit script; it rejects a hold locally.
func (p *NativePeer) ReadScriptedPrinted(ctx context.Context) error {
	panic("not implemented")
}
