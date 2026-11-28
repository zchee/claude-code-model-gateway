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

package shimstate_test

import (
	"slices"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

const (
	shimTSince      = "Wed Sep  9 23:24:12 2026"
	shimTOtherSince = "Thu Sep 10 08:00:00 2026"
	shimTThisRoot   = "/home/user/.claude/plugins/cache/eigenwise-toolshed/model-gateway/0.50.0"
	shimTOtherRoot  = "/home/user/.claude/plugins/cache/other-marketplace/model-gateway/0.49.0"
	shimTGatewayExe = "/opt/model-gateway/bin/model-gateway"
)

// The health documents the decision cases are read on. Every call returns a new value, so that each case's evidence
// and its expected reading are independent: a Decide that changed the health it was given could not change the
// expected value with it.
func shimTHealthyDoc() *shimstate.Health {
	return &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true}
}

func shimTEmptyVersion() *shimstate.Health {
	return &shimstate.Health{OK: true, HasServingVersion: true, ProxyRecovery: true}
}

func shimTNoVersion() *shimstate.Health { return &shimstate.Health{OK: true, ProxyRecovery: true} }

func shimTUnhealthyDoc() *shimstate.Health {
	return &shimstate.Health{HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true}
}

// shimTNestedBody is a healthy document with nested arrays and objects, as a supervisor's document with worker
// details could be.
const shimTNestedBody = `{"ok":true,"supervisorVersion":"0.50.0","proxyRecovery":true,"workers":[{"pid":4242,"tags":["a",null,[1,2]]},[]]}`

// shimTNestedDoc returns a new healthy Health whose Document is shimTNestedBody, decoded afresh on every call, so
// that no two calls share an array.
func shimTNestedDoc(t *testing.T) *shimstate.Health {
	t.Helper()
	doc, err := jsonx.DecodeWire([]byte(shimTNestedBody))
	if err != nil {
		t.Fatalf("decode the nested document: %v", err)
	}
	return &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true, Document: doc}
}

// shimTCloneWire copies a document tree deeply: no slice of the copy is shared with v.
func shimTCloneWire(v jsonx.WireValue) jsonx.WireValue {
	c := jsonx.WireValue{Kind: v.Kind, Number: v.Number, Text: slices.Clone(v.Text)}
	for _, e := range v.Elements {
		c.Elements = append(c.Elements, shimTCloneWire(e))
	}
	for _, m := range v.Members {
		c.Members = append(c.Members, jsonx.Member{Name: slices.Clone(m.Name), Value: shimTCloneWire(m.Value)})
	}
	return c
}

// shimTCloneEvidence copies e, the health it points at and that health's whole document, so that a change Decide
// makes anywhere in its input can be seen.
func shimTCloneEvidence(e shimstate.Evidence) shimstate.Evidence {
	if e.Health != nil {
		h := *e.Health
		h.Document = shimTCloneWire(e.Health.Document)
		e.Health = &h
	}
	return e
}

var (
	shimTForeignOwner   = ownership.Owner{Class: ownership.Foreign, PID: 42, Reason: "refusing to stop PID 42 on :18764; it belongs to a different install root (" + shimTOtherRoot + "), not " + shimTThisRoot, Image: "/usr/bin/node", Root: shimTOtherRoot}
	shimTLegacyOwner    = ownership.Owner{Class: ownership.LegacyNode, PID: 42, Reason: "refusing to stop PID 42 on :18764; it is the Node model-gateway of this install, not this gateway; stop it with its own command; left the listener untouched", Image: "/usr/bin/node", Root: shimTThisRoot}
	shimTUnknownOwner   = ownership.Owner{Class: ownership.Unknown, PID: 42, Reason: "could not confirm the owner of :18764 (last observed PID 42); the owning process could not be identified as this model-gateway install; left the listener untouched", Image: shimTGatewayExe, Cause: "unidentified"}
	shimTPortOwnedOwner = ownership.Owner{Class: ownership.PortOwned, Reason: "could not confirm the owner of :18764 (last observed PID unknown); the owning process could not be identified as this model-gateway install; left the listener untouched", Cause: "unidentified"}
	shimTOursOwner      = ownership.Owner{Class: ownership.Ours, PID: 42, Image: shimTGatewayExe}
	shimTOursNoPID      = ownership.Owner{Class: ownership.Ours, Image: shimTGatewayExe}
	shimTUnownedOwner   = ownership.Owner{Class: ownership.Unowned}
	// shimTVanishedOwner is the Unowned owner of a port whose observed holder vanished: it keeps the holder's number.
	shimTVanishedOwner = ownership.Owner{Class: ownership.Unowned, PID: 42}
)

// TestDecide decides the reading of the evidence: a foreign or legacy holder and an unestablished one are refused
// before the health document is consulted, a healthy holder of this root is running, an unhealthy one is starting
// with the start of its own record only, an Unowned port is starting or stopped by the record alone, and every
// reading carries its owner and health unchanged.
func TestDecide(t *testing.T) {
	tests := map[string]struct {
		evidence shimstate.Evidence
		want     shimstate.Shim
		// anyResult decides only that Decide returns without failing and leaves its evidence as it was.
		anyResult bool
	}{
		"success: a healthy supervisor with a nested document is running and its document is carried unchanged": {
			evidence: shimstate.Evidence{Owner: shimTOursOwner, Health: shimTNestedDoc(t), Recorded: shimstate.Recorded{PID: 42, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Version: "0.50.0", Owner: shimTOursOwner, Health: shimTNestedDoc(t)},
		},
		"success: a foreign install with a nested document is refused and its document is carried unchanged": {
			evidence: shimstate.Evidence{Owner: shimTForeignOwner, Health: shimTNestedDoc(t)},
			want:     shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Image: shimTOtherRoot, Owner: shimTForeignOwner, Health: shimTNestedDoc(t)},
		},
		"success: an unowned port with a nested document is stopped and its document is carried unchanged": {
			evidence: shimstate.Evidence{Owner: shimTUnownedOwner, Health: shimTNestedDoc(t)},
			want:     shimstate.Shim{State: shimstate.Stopped, Owner: shimTUnownedOwner, Health: shimTNestedDoc(t)},
		},
		"success: zero evidence is decided without failing": {
			anyResult: true,
		},
		"success: a foreign install is refused before its healthy document is looked at": {
			evidence: shimstate.Evidence{Owner: shimTForeignOwner, Health: shimTHealthyDoc(), Recorded: shimstate.Recorded{PID: 42, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Image: shimTOtherRoot, Owner: shimTForeignOwner, Health: shimTHealthyDoc()},
		},
		"success: a foreign install without a health document": {
			evidence: shimstate.Evidence{Owner: shimTForeignOwner},
			want:     shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Image: shimTOtherRoot, Owner: shimTForeignOwner},
		},
		"success: this install's Node gateway is refused, never ours, though it is healthy": {
			evidence: shimstate.Evidence{Owner: shimTLegacyOwner, Health: shimTHealthyDoc()},
			want:     shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Image: shimTThisRoot, Owner: shimTLegacyOwner, Health: shimTHealthyDoc()},
		},
		"success: this install's Node gateway is refused, never starting, when it is not healthy": {
			evidence: shimstate.Evidence{Owner: shimTLegacyOwner, Health: shimTUnhealthyDoc(), Recorded: shimstate.Recorded{PID: 42, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Image: shimTThisRoot, Owner: shimTLegacyOwner, Health: shimTUnhealthyDoc()},
		},
		"success: an unestablished holder is refused before its healthy document is looked at": {
			evidence: shimstate.Evidence{Owner: shimTUnknownOwner, Health: shimTHealthyDoc(), Recorded: shimstate.Recorded{PID: 42, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Owner: shimTUnknownOwner, Health: shimTHealthyDoc()},
		},
		"success: an unestablished holder without a health document": {
			evidence: shimstate.Evidence{Owner: shimTUnknownOwner},
			want:     shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Owner: shimTUnknownOwner},
		},
		"success: a bound port without a resolved holder is refused before its healthy document is looked at": {
			evidence: shimstate.Evidence{Owner: shimTPortOwnedOwner, Health: shimTHealthyDoc()},
			want:     shimstate.Shim{State: shimstate.RunningForeign, Owner: shimTPortOwnedOwner, Health: shimTHealthyDoc()},
		},
		"success: a healthy supervisor of this root is running with its serving version": {
			evidence: shimstate.Evidence{Owner: shimTOursOwner, Health: shimTHealthyDoc(), Recorded: shimstate.Recorded{PID: 42, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Version: "0.50.0", Owner: shimTOursOwner, Health: shimTHealthyDoc()},
		},
		"success: a healthy supervisor whose selected version has empty text has a version": {
			evidence: shimstate.Evidence{Owner: shimTOursOwner, Health: shimTEmptyVersion()},
			want:     shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Owner: shimTOursOwner, Health: shimTEmptyVersion()},
		},
		"success: a healthy supervisor without a selected version has none": {
			evidence: shimstate.Evidence{Owner: shimTOursOwner, Health: shimTNoVersion()},
			want:     shimstate.Shim{State: shimstate.RunningOurs, PID: 42, Owner: shimTOursOwner, Health: shimTNoVersion()},
		},
		"success: a healthy holder of this root with process number zero is still running": {
			evidence: shimstate.Evidence{Owner: shimTOursNoPID, Health: shimTHealthyDoc()},
			want:     shimstate.Shim{State: shimstate.RunningOurs, HasVersion: true, Version: "0.50.0", Owner: shimTOursNoPID, Health: shimTHealthyDoc()},
		},
		"success: a supervisor of this root that is not healthy is starting since its record's start": {
			evidence: shimstate.Evidence{Owner: shimTOursOwner, Health: shimTUnhealthyDoc(), Recorded: shimstate.Recorded{PID: 42, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.Starting, PID: 42, Since: shimTSince, Owner: shimTOursOwner, Health: shimTUnhealthyDoc()},
		},
		"success: a supervisor of this root without a health document is starting": {
			evidence: shimstate.Evidence{Owner: shimTOursOwner, Recorded: shimstate.Recorded{PID: 42, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.Starting, PID: 42, Since: shimTSince, Owner: shimTOursOwner},
		},
		"success: a starting supervisor takes no start from a record of another process": {
			evidence: shimstate.Evidence{Owner: shimTOursOwner, Recorded: shimstate.Recorded{PID: 43, StartedAt: shimTOtherSince}},
			want:     shimstate.Shim{State: shimstate.Starting, PID: 42, Owner: shimTOursOwner},
		},
		"success: a starting supervisor without a record has no start": {
			evidence: shimstate.Evidence{Owner: shimTOursOwner, Health: shimTUnhealthyDoc()},
			want:     shimstate.Shim{State: shimstate.Starting, PID: 42, Owner: shimTOursOwner, Health: shimTUnhealthyDoc()},
		},
		"success: a holder of this root with process number zero that is not healthy is stopped": {
			evidence: shimstate.Evidence{Owner: shimTOursNoPID, Health: shimTUnhealthyDoc(), Recorded: shimstate.Recorded{PID: 7, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.Stopped, Owner: shimTOursNoPID, Health: shimTUnhealthyDoc()},
		},
		"success: a holder of this root with process number zero and no document is stopped": {
			evidence: shimstate.Evidence{Owner: shimTOursNoPID},
			want:     shimstate.Shim{State: shimstate.Stopped, Owner: shimTOursNoPID},
		},
		"success: an unowned port with a live recorded supervisor is starting with the record's number": {
			evidence: shimstate.Evidence{Owner: shimTUnownedOwner, Recorded: shimstate.Recorded{PID: 77, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.Starting, PID: 77, Since: shimTSince, Owner: shimTUnownedOwner},
		},
		"success: an unowned port with a record without a start text is starting without one": {
			evidence: shimstate.Evidence{Owner: shimTUnownedOwner, Recorded: shimstate.Recorded{PID: 77}},
			want:     shimstate.Shim{State: shimstate.Starting, PID: 77, Owner: shimTUnownedOwner},
		},
		"success: an unowned port without a record is stopped": {
			evidence: shimstate.Evidence{Owner: shimTUnownedOwner},
			want:     shimstate.Shim{State: shimstate.Stopped, Owner: shimTUnownedOwner},
		},
		"success: an unowned port whose record has no number is stopped": {
			evidence: shimstate.Evidence{Owner: shimTUnownedOwner, Recorded: shimstate.Recorded{StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.Stopped, Owner: shimTUnownedOwner},
		},
		"success: a healthy document from an unowned port is not running-ours": {
			evidence: shimstate.Evidence{Owner: shimTUnownedOwner, Health: shimTHealthyDoc()},
			want:     shimstate.Shim{State: shimstate.Stopped, Owner: shimTUnownedOwner, Health: shimTHealthyDoc()},
		},
		"success: a healthy document from an unowned port with a live record is starting": {
			evidence: shimstate.Evidence{Owner: shimTUnownedOwner, Health: shimTHealthyDoc(), Recorded: shimstate.Recorded{PID: 77, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.Starting, PID: 77, Since: shimTSince, Owner: shimTUnownedOwner, Health: shimTHealthyDoc()},
		},
		"success: a vanished holder's number is not the reading's when the port is unowned": {
			evidence: shimstate.Evidence{Owner: shimTVanishedOwner},
			want:     shimstate.Shim{State: shimstate.Stopped, Owner: shimTVanishedOwner},
		},
		"success: an unowned port reads the record's number, not the vanished holder's": {
			evidence: shimstate.Evidence{Owner: shimTVanishedOwner, Recorded: shimstate.Recorded{PID: 77, StartedAt: shimTSince}},
			want:     shimstate.Shim{State: shimstate.Starting, PID: 77, Since: shimTSince, Owner: shimTVanishedOwner},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			before := shimTCloneEvidence(tt.evidence)
			got, ok := shimTRun(t, "Decide", func() shimstate.Shim { return shimstate.Decide(tt.evidence) })
			if !ok {
				return
			}
			if diff := gocmp.Diff(before, tt.evidence); diff != "" {
				t.Errorf("Decide changed its evidence (-before +after):\n%s", diff)
			}
			if tt.anyResult {
				return
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Decide (-want +got):\n%s", diff)
			}
		})
	}
}

// TestDescribe decides the status line of every state byte for byte, for the port it is given, without a line end.
func TestDescribe(t *testing.T) {
	tests := map[string]struct {
		shim shimstate.Shim
		port int
		want string
	}{
		"success: running-ours with its serving version": {
			shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Version: "0.50.0"},
			port: 18764,
			want: "shim (model router) on :18764: running-ours (serving 0.50.0)",
		},
		"success: running-ours with a selected version whose text is empty": {
			shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true},
			port: 18764,
			want: "shim (model router) on :18764: running-ours (serving )",
		},
		"success: running-ours without a selected version": {
			shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42},
			port: 18764,
			want: "shim (model router) on :18764: running-ours (serving version unavailable)",
		},
		"success: running-ours with a replaced surrogate in its version writes the replacement's bytes": {
			shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Version: "1.2.3-�"},
			port: 18764,
			want: "shim (model router) on :18764: running-ours (serving 1.2.3-\xef\xbf\xbd)",
		},
		"success: running-foreign names the holder's install root": {
			shim: shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Image: shimTOtherRoot, Owner: shimTForeignOwner},
			port: 18764,
			want: "shim (model router) on :18764: running-foreign (PID 42, " + shimTOtherRoot + ")",
		},
		"success: running-foreign without an install root names the cause": {
			shim: shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Owner: ownership.Owner{Class: ownership.Unknown, PID: 42, Cause: "unreadable-command"}},
			port: 18764,
			want: "shim (model router) on :18764: running-foreign (PID 42, owner unidentified: unreadable-command)",
		},
		"success: running-foreign without a number prints unknown": {
			shim: shimstate.Shim{State: shimstate.RunningForeign, Owner: ownership.Owner{Class: ownership.Unknown, Cause: "timeout"}},
			port: 18764,
			want: "shim (model router) on :18764: running-foreign (PID unknown, owner unidentified: timeout)",
		},
		"success: running-foreign prints the install root rather than the cause": {
			shim: shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Image: shimTThisRoot, Owner: ownership.Owner{Class: ownership.LegacyNode, PID: 42, Root: shimTThisRoot, Cause: "unidentified"}},
			port: 18764,
			want: "shim (model router) on :18764: running-foreign (PID 42, " + shimTThisRoot + ")",
		},
		"success: running-foreign writes the bytes of its install root as they are": {
			shim: shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Image: "/srv/caf\xc3\xa9/\xff", Owner: shimTForeignOwner},
			port: 18764,
			want: "shim (model router) on :18764: running-foreign (PID 42, /srv/caf\xc3\xa9/\xff)",
		},
		"success: starting without a start": {
			shim: shimstate.Shim{State: shimstate.Starting, PID: 42},
			port: 18764,
			want: "shim (model router) on :18764: starting (PID 42)",
		},
		"success: starting since its record's start": {
			shim: shimstate.Shim{State: shimstate.Starting, PID: 42, Since: shimTSince},
			port: 18764,
			want: "shim (model router) on :18764: starting (PID 42 since " + shimTSince + ")",
		},
		"success: starting prints process number zero as it is": {
			shim: shimstate.Shim{State: shimstate.Starting},
			port: 18764,
			want: "shim (model router) on :18764: starting (PID 0)",
		},
		"success: stopped has no details": {
			shim: shimstate.Shim{State: shimstate.Stopped},
			port: 18764,
			want: "shim (model router) on :18764: stopped",
		},
		"success: stopped prints no details even with a number and a start": {
			shim: shimstate.Shim{State: shimstate.Stopped, PID: 42, Since: shimTSince, Version: "1.2.3", HasVersion: true},
			port: 18764,
			want: "shim (model router) on :18764: stopped",
		},
		"success: the port printed is the argument": {
			shim: shimstate.Shim{State: shimstate.Stopped},
			port: 1,
			want: "shim (model router) on :1: stopped",
		},
		"success: the highest port": {
			shim: shimstate.Shim{State: shimstate.Starting, PID: 42},
			port: 65535,
			want: "shim (model router) on :65535: starting (PID 42)",
		},
		"success: a state outside the four prints only its name": {
			shim: shimstate.Shim{State: "paused", PID: 42, Image: shimTOtherRoot, Since: shimTSince},
			port: 18764,
			want: "shim (model router) on :18764: paused",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, ok := shimTRun(t, "Describe", func() string { return shimstate.Describe(tt.shim, tt.port) })
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Describe (-want +got):\n%s", diff)
			}
		})
	}
}

// TestNeedsRestart decides the version comparison: a missing health or one without proxyRecovery always needs a
// restart; otherwise the first X.Y.Z of each text is compared numerically, part by part, and an unparsable text needs
// a restart. ServingCurrentVersion holds only for a running-ours reading that needs none.
func TestNeedsRestart(t *testing.T) {
	t.Run("NeedsRestart", func(t *testing.T) {
		tests := map[string]struct {
			installed string
			health    *shimstate.Health
			want      bool
		}{
			"success: no health document needs a restart": {
				installed: "0.50.0",
				want:      true,
			},
			"success: a document without proxyRecovery needs a restart although its version is current": {
				installed: "0.50.0",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.50.0"},
				want:      true,
			},
			"success: a recovering supervisor of the installed version that answers not ok needs no restart": {
				installed: "0.50.0",
				health:    &shimstate.Health{HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true},
			},
			"success: the same version needs no restart": {
				installed: "0.50.0",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true},
			},
			"success: an older version by a numeric part needs a restart": {
				installed: "0.1.14",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.1.9", ProxyRecovery: true},
				want:      true,
			},
			"success: a newer version by a numeric part needs no restart": {
				installed: "0.1.9",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.1.14", ProxyRecovery: true},
			},
			"success: an older major version needs a restart": {
				installed: "2.0.0",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "1.99.99", ProxyRecovery: true},
				want:      true,
			},
			"success: a prefix and a suffix around the first X.Y.Z are ignored": {
				installed: "0.50.0",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "v0.50.0-dev+abc", ProxyRecovery: true},
			},
			"success: the installed text is read the same way": {
				installed: "model-gateway 0.50.0 (devel)",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true},
			},
			"success: the first X.Y.Z of the text is the version": {
				installed: "1.0.0",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "build 2.0.0 of 0.9.0", ProxyRecovery: true},
			},
			"success: a fourth part is not part of the version": {
				installed: "1.2.4",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "1.2.3.9", ProxyRecovery: true},
				want:      true,
			},
			"success: leading zeros are numbers": {
				installed: "1.2.3",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "01.002.3", ProxyRecovery: true},
			},
			"success: parts beyond double precision compare as JavaScript numbers": {
				installed: "99999999999999999999.0.0",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "99999999999999999998.0.0", ProxyRecovery: true},
			},
			"error: a serving version without three parts needs a restart": {
				installed: "1.2.0",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "1.2", ProxyRecovery: true},
				want:      true,
			},
			"error: no serving version needs a restart": {
				installed: "1.2.0",
				health:    &shimstate.Health{OK: true, ProxyRecovery: true},
				want:      true,
			},
			"error: a selected version with empty text needs a restart": {
				installed: "1.2.0",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ProxyRecovery: true},
				want:      true,
			},
			"error: an unparsable installed version needs a restart": {
				installed: "dev",
				health:    &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "1.2.0", ProxyRecovery: true},
				want:      true,
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				got, ok := shimTRun(t, "NeedsRestart", func() bool { return shimstate.NeedsRestart(tt.installed, tt.health) })
				if !ok {
					return
				}
				if got != tt.want {
					t.Errorf("NeedsRestart(%q, %+v) = %v; want %v", tt.installed, tt.health, got, tt.want)
				}
			})
		}
	})

	t.Run("ServingCurrentVersion", func(t *testing.T) {
		tests := map[string]struct {
			shim shimstate.Shim
			want bool
		}{
			"success: a running supervisor of the installed version is current": {
				shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Version: "0.50.0", Health: shimTHealthyDoc()},
				want: true,
			},
			"success: a running supervisor of an older version is not current": {
				shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Version: "0.49.0", Health: &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.49.0", ProxyRecovery: true}},
			},
			"success: the decision is the health's, not the reading's version text": {
				shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Version: "0.50.0", Health: &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.49.0", ProxyRecovery: true}},
			},
			"success: a worker's own document is not current": {
				shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42, HasVersion: true, Version: "0.50.0", Health: &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: "0.50.0"}},
			},
			"success: a running reading without health is not current": {
				shim: shimstate.Shim{State: shimstate.RunningOurs, PID: 42},
			},
			"error: a starting supervisor with a current document is not current": {
				shim: shimstate.Shim{State: shimstate.Starting, PID: 42, Health: shimTHealthyDoc()},
			},
			"error: a foreign holder with a current document is not current": {
				shim: shimstate.Shim{State: shimstate.RunningForeign, PID: 42, Health: shimTHealthyDoc()},
			},
			"error: a stopped reading with a current document is not current": {
				shim: shimstate.Shim{State: shimstate.Stopped, Health: shimTHealthyDoc()},
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				got, ok := shimTRun(t, "ServingCurrentVersion", func() bool { return shimstate.ServingCurrentVersion(tt.shim, "0.50.0") })
				if !ok {
					return
				}
				if got != tt.want {
					t.Errorf("ServingCurrentVersion(%+v, %q) = %v; want %v", tt.shim, "0.50.0", got, tt.want)
				}
			})
		}
	})
}
