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

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/bits"
	"os"
)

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
	// The selection is refused before anything is opened or created, so a reserved bit stages nothing.
	if probes&^nativeVersionEnvAll != 0 {
		return nil, fmt.Errorf("%w: a reserved environment probe bit", ErrNativeImage)
	}
	return stageNativeTrial(env, dir, NativeScriptedVersion, nativeFixtureIdentity, func(t *NativeTrial, trialID string) (string, error) {
		id, err := t.writeTickets(trialID, 1, 0)
		if err != nil {
			return "", err
		}
		// The one ticket is the first of the file's version bank, and it admits only the scripted role: the trial
		// keeps it under that role alone, so no other role or index reaches it.
		t.tickets = map[NativeRole][][nativeSecretLen]byte{NativeScriptedVersion: t.tickets[NativeVersion]}
		t.burned = map[NativeRole][]bool{NativeScriptedVersion: t.burned[NativeVersion]}
		t.probes = probes
		return fmt.Sprintf("mgwf1.%c.%d.%s.%d.%d", rune(NativeScriptedVersion), os.Getpid(), trialID, id.dev, id.ino), nil
	})
}

// AdmitScripted binds the authenticated peer to an independently witnessed launch and sends its validated script.
func (p *NativePeer) AdmitScripted(ctx context.Context, boundPID int, script NativeVersionScript) error {
	// An invalid script is refused before the peer is locked: nothing is sent or read and the peer is unchanged.
	operand, err := scriptOperand(script)
	if err != nil {
		return err
	}
	return p.transition(p.role == NativeScriptedVersion, []nativeState{nativeAuthenticated}, func() error {
		if err := p.bind(boundPID); err != nil {
			return err
		}
		var after byte
		if script.Hold {
			after = 1
		}
		payload := make([]byte, 0, nativeScriptAdmitFixed+len(operand))
		payload = append(payload, byte(p.trial.probes), after, script.Status, byte(script.Output))
		payload = binary.BigEndian.AppendUint16(payload, uint16(len(operand)))
		payload = append(payload, operand...)
		if err := p.send(ctx, p.end, nativeOpAdmit, payload); err != nil {
			return err
		}
		p.hold = script.Hold
		p.state = nativeAdmitted
		return nil
	})
}

// ReadScriptedAnnounce receives and validates the invocation report without releasing stdout.
func (p *NativePeer) ReadScriptedAnnounce(ctx context.Context) (NativeInvocation, error) {
	var inv NativeInvocation
	err := p.transition(p.role == NativeScriptedVersion, []nativeState{nativeAdmitted}, func() error {
		selected := bits.OnesCount8(uint8(p.trial.probes))
		payload, err := p.receive(ctx, p.end, nativeOpAnnounce, nativeAnnounceFixed+selected)
		if err != nil {
			return err
		}
		// Errors name the rule that failed, never a received value.
		got := NativeInvocation{Argc: binary.BigEndian.Uint32(payload), Argv1IsVersion: payload[4] == 1, Classes: make([]uint8, selected)}
		switch {
		case payload[4] > 1:
			return fmt.Errorf("%w: an argv[1] flag other than zero or one", ErrNativeProtocol)
		case got.Argv1IsVersion && got.Argc < 2:
			return fmt.Errorf("%w: an argv[1] flag with fewer than two arguments", ErrNativeProtocol)
		}
		for i, class := range payload[nativeAnnounceFixed:] {
			if class > nativeClassOther {
				return fmt.Errorf("%w: an environment class outside the catalog's classes", ErrNativeProtocol)
			}
			got.Classes[i] = class
		}
		inv = got
		p.state = nativeAnnounced
		return nil
	})
	return inv, err
}

// ReleaseScripted authorizes output without waiting for a write, exit, or acknowledgment.
func (p *NativePeer) ReleaseScripted(ctx context.Context) error {
	return p.transition(p.role == NativeScriptedVersion, []nativeState{nativeAnnounced}, func() error {
		if err := p.send(ctx, p.end, nativeOpRelease, nil); err != nil {
			return err
		}
		p.state = nativeReleased
		if p.hold {
			p.state = nativeHeld
		}
		return nil
	})
}

// ReadScriptedPrinted witnesses the completed stdout write of an exit script; it rejects a hold locally.
func (p *NativePeer) ReadScriptedPrinted(ctx context.Context) error {
	return p.transition(p.role == NativeScriptedVersion, []nativeState{nativeReleased}, func() error {
		if _, err := p.receive(ctx, p.end, nativeOpPrinted, 0); err != nil {
			return err
		}
		p.state = nativePrinted
		return nil
	})
}

const (
	// nativeVersionEnvAll is the catalog: bit 0 selects SERVESHIM_LAUNCH_CHOICE_SUPPLIED, expected to be "supplied",
	// and bit 1 selects SERVESHIM_LAUNCH_CHOICE_AMBIENT, expected to be "ambient". Every other bit is reserved.
	nativeVersionEnvAll NativeVersionEnv = 3
	// nativeClassOther is the largest class: 0 absent, 1 present once with the expected bytes, 2 present otherwise.
	nativeClassOther = 2
	// nativeScriptAdmitFixed is the ADMIT prefix: mask, after, status, output kind and the operand's length.
	nativeScriptAdmitFixed = 6
	// nativeAnnounceFixed is the ANNOUNCE prefix: argc and the argv[1] flag; one class per selected key follows.
	nativeAnnounceFixed  = 5
	nativeScriptMaxLine  = 96
	nativeScriptMaxPart  = 999_999_999
	nativeScriptMinCount = 8
	nativeScriptMaxCount = 8192
	// nativeScriptMaxExit is the most stdout bytes an exit script may select.
	nativeScriptMaxExit = 4096
)

// scriptOperand validates script and returns its ADMIT operand. Every field the output kind does not use must be
// zero, a hold must select status zero, and an exit script may not select more than nativeScriptMaxExit bytes. The
// error names the rule that failed, never the script's text.
func scriptOperand(s NativeVersionScript) ([]byte, error) {
	unused := func(line, version, count bool) bool {
		return (line && s.Line != "") || (version && s.Version != [3]uint32{}) || (count && s.Count != 0)
	}
	if s.Hold && s.Status != 0 {
		return nil, fmt.Errorf("%w: a hold script with a nonzero status", ErrNativeProtocol)
	}
	switch s.Output {
	case 0:
		if unused(true, true, true) {
			return nil, fmt.Errorf("%w: an empty output with an operand", ErrNativeProtocol)
		}
		return nil, nil
	case 1:
		if unused(false, true, true) {
			return nil, fmt.Errorf("%w: a literal line with another operand", ErrNativeProtocol)
		}
		if len(s.Line) < 1 || len(s.Line) > nativeScriptMaxLine {
			return nil, fmt.Errorf("%w: a literal line of %d bytes, want 1 to %d", ErrNativeProtocol, len(s.Line), nativeScriptMaxLine)
		}
		for i := 0; i < len(s.Line); i++ {
			if c := s.Line[i]; c < 0x20 || c > 0x7e {
				return nil, fmt.Errorf("%w: a literal line holding a byte that is not printable ASCII", ErrNativeProtocol)
			}
		}
		return []byte(s.Line), nil
	case 2:
		if unused(true, false, true) {
			return nil, fmt.Errorf("%w: a numeric version with another operand", ErrNativeProtocol)
		}
		operand := make([]byte, 0, 12)
		for _, part := range s.Version {
			if part > nativeScriptMaxPart {
				return nil, fmt.Errorf("%w: a version component over %d", ErrNativeProtocol, nativeScriptMaxPart)
			}
			operand = binary.BigEndian.AppendUint32(operand, part)
		}
		return operand, nil
	case 3:
		if unused(true, true, false) {
			return nil, fmt.Errorf("%w: a counted pattern with another operand", ErrNativeProtocol)
		}
		if s.Count < nativeScriptMinCount || s.Count > nativeScriptMaxCount {
			return nil, fmt.Errorf("%w: a pattern count of %d, want %d to %d", ErrNativeProtocol, s.Count, nativeScriptMinCount, nativeScriptMaxCount)
		}
		if !s.Hold && s.Count > nativeScriptMaxExit {
			return nil, fmt.Errorf("%w: an exit script of %d bytes, over %d", ErrNativeProtocol, s.Count, nativeScriptMaxExit)
		}
		return binary.BigEndian.AppendUint16(nil, s.Count), nil
	default:
		return nil, fmt.Errorf("%w: an unknown output kind", ErrNativeProtocol)
	}
}
