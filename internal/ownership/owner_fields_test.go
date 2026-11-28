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

package ownership_test

import (
	"context"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// ownFieldTOwner is the projection of a resolved owner that the install root and the cause are decided on.
type ownFieldTOwner struct {
	Class ownership.Class
	PID   int
	Root  string
	Cause string
}

// ownFieldTSetup is one classification: its state root, host, authority, port and context.
type ownFieldTSetup struct {
	root   string
	host   *fakeHost
	auth   ownership.Authority
	port   uint16
	ctx    context.Context
	cancel context.CancelFunc
}

// TestOwnerRootAndCause decides the two fields that carry a refused holder's details: Root is the install root that
// Legacy returned for a Foreign or LegacyNode holder and empty for every other class, and Cause is the kind of the
// final finding the owner is rendered from, spelled timeout, unidentified or unreadable-command, always unidentified
// for PortOwned, and empty for every other class and for a request that never produced a finding.
func TestOwnerRootAndCause(t *testing.T) {
	recorded := func(t *testing.T, s *ownFieldTSetup) {
		seed(t, s.root, recordName, recordFor(s.root, s.host.processes[holderPID].id, roleSupervisor, publicPort))
	}
	node := func(script string) func(*testing.T, *ownFieldTSetup) {
		return func(t *testing.T, s *ownFieldTSetup) {
			s.host.processes[holderPID].id.Argv = []string{"/usr/bin/node", script, "serve-shim"}
			s.auth.Legacy = nodeGateway(thisInstall)
		}
	}
	// reported makes Legacy read the holder's Node command line as naming root, a root that neither the command line
	// nor this install's root shows, so that the case proves Root is what Legacy returned.
	reported := func(root string, ours bool) func(*testing.T, *ownFieldTSetup) {
		return func(t *testing.T, s *ownFieldTSetup) {
			s.host.processes[holderPID].id.Argv = []string{"/usr/bin/node", otherInstall + "/bin/model-gateway.js", "serve-shim"}
			s.auth.Legacy = func([]string) (string, string, bool) { return root, thisInstall, ours }
		}
	}
	tests := map[string]struct {
		prepare func(*testing.T, *ownFieldTSetup)
		want    ownFieldTOwner
		// wantErr marks a case whose Resolve returns an error beside the owner.
		wantErr bool
	}{
		"success: a supervisor of this root has neither field": {
			prepare: recorded,
			want:    ownFieldTOwner{Class: ownership.Ours, PID: holderPID},
		},
		"success: another install's Node gateway carries the root of its command line": {
			prepare: node(otherInstall + "/bin/model-gateway.js"),
			want:    ownFieldTOwner{Class: ownership.Foreign, PID: holderPID, Root: otherInstall},
		},
		"success: this install's Node gateway carries the root of its command line": {
			prepare: node(thisInstall + "/bin/model-gateway.js"),
			want:    ownFieldTOwner{Class: ownership.LegacyNode, PID: holderPID, Root: thisInstall},
		},
		"success: a foreign holder carries exactly the root Legacy returned": {
			prepare: reported("/srv/reported-by-legacy/foreign-root", false),
			want:    ownFieldTOwner{Class: ownership.Foreign, PID: holderPID, Root: "/srv/reported-by-legacy/foreign-root"},
		},
		"success: a legacy holder carries exactly the root Legacy returned": {
			prepare: reported("/srv/reported-by-legacy/legacy-root", true),
			want:    ownFieldTOwner{Class: ownership.LegacyNode, PID: holderPID, Root: "/srv/reported-by-legacy/legacy-root"},
		},
		"success: a free port has neither field": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				s.host.listener = []listenerAnswer{listenerState(procinfo.ListenerAbsent)}
			},
			want: ownFieldTOwner{Class: ownership.Unowned},
		},
		"success: a port its vanished holder released has neither field": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				s.host.processes[holderPID].exited = true
				s.host.listener = []listenerAnswer{identified(holderPID), listenerState(procinfo.ListenerAbsent)}
			},
			want: ownFieldTOwner{Class: ownership.Unowned, PID: holderPID},
		},
		"error: a bound port without a resolved holder is unidentified": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				s.host.listener = []listenerAnswer{listenerState(procinfo.ListenerUnresolved)}
			},
			want: ownFieldTOwner{Class: ownership.PortOwned, Cause: "unidentified"},
		},
		"error: several holders are unidentified": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				s.host.listener = []listenerAnswer{listenerState(procinfo.ListenerAmbiguous)}
			},
			want: ownFieldTOwner{Class: ownership.Unknown, Cause: "unidentified"},
		},
		"error: the same executable without a record is unidentified and its image is no install root": {
			want: ownFieldTOwner{Class: ownership.Unknown, PID: holderPID, Cause: "unidentified"},
		},
		"error: a record that names the holder and contradicts it is unidentified": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				r := recordFor(s.root, s.host.processes[holderPID].id, roleSupervisor, publicPort)
				r.StartToken = "2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/1"
				seed(t, s.root, recordName, r)
			},
			want: ownFieldTOwner{Class: ownership.Unknown, PID: holderPID, Cause: "unidentified"},
		},
		"error: a Node gateway command line contradicted by the record naming its number carries no root": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				node(otherInstall+"/bin/model-gateway.js")(t, s)
				seed(t, s.root, recordName, recordFor(s.root, supervisorSample(holderPID), roleSupervisor, publicPort))
			},
			want: ownFieldTOwner{Class: ownership.Unknown, PID: holderPID, Cause: "unidentified"},
		},
		"error: a holder that hides its command line is unreadable-command": {
			prepare: func(t *testing.T, s *ownFieldTSetup) { s.host.processes[holderPID].hiddenArgv = true },
			want:    ownFieldTOwner{Class: ownership.Unknown, PID: holderPID, Cause: "unreadable-command"},
		},
		"error: a listener query that timed out is timeout": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				s.host.listener = []listenerAnswer{{listener: procinfo.Listener{State: procinfo.ListenerTimedOut}, err: context.DeadlineExceeded}}
			},
			want: ownFieldTOwner{Class: ownership.Unknown, Cause: "timeout"},
		},
		"error: an identity sample that keeps running out of budget is timeout": {
			prepare: func(t *testing.T, s *ownFieldTSetup) { s.host.processes[holderPID].unreadable = errProbeTimeout },
			want:    ownFieldTOwner{Class: ownership.Unknown, PID: holderPID, Cause: "timeout"},
		},
		"error: a timed-out first inspection whose retry finds a hidden command line is unreadable-command": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				s.host.beforeIdentity = func(h *fakeHost, pid, n int) {
					if n == 1 {
						h.processes[pid].unreadable = errProbeTimeout
						return
					}
					h.processes[pid].unreadable = nil
					h.processes[pid].hiddenArgv = true
				}
			},
			want: ownFieldTOwner{Class: ownership.Unknown, PID: holderPID, Cause: "unreadable-command"},
		},
		"error: a hidden first inspection whose retry times out is timeout": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				s.host.beforeIdentity = func(h *fakeHost, pid, n int) {
					if n == 1 {
						h.processes[pid].hiddenArgv = true
						return
					}
					h.processes[pid].hiddenArgv = false
					h.processes[pid].unreadable = errProbeTimeout
				}
			},
			want: ownFieldTOwner{Class: ownership.Unknown, PID: holderPID, Cause: "timeout"},
		},
		"error: a timed-out first inspection whose retry finds another recorded holder is unidentified": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				s.host.add(supervisorSample(nextPID))
				seed(t, s.root, recordName, recordFor(s.root, supervisorSample(nextPID), roleSupervisor, publicPort))
				s.host.beforeIdentity = func(h *fakeHost, pid, n int) {
					if pid == holderPID {
						h.processes[holderPID].unreadable = errProbeTimeout
						h.ports = map[uint16]int{publicPort: nextPID}
					}
				}
			},
			want: ownFieldTOwner{Class: ownership.Unknown, PID: nextPID, Cause: "unidentified"},
		},
		"error: a classification cancelled during its sample keeps the cause of the finding it renders": {
			prepare: func(t *testing.T, s *ownFieldTSetup) {
				recorded(t, s)
				s.host.beforeIdentity = func(*fakeHost, int, int) { s.cancel() }
			},
			want:    ownFieldTOwner{Class: ownership.Unknown, PID: holderPID, Cause: "timeout"},
			wantErr: true,
		},
		"error: an invalid request has no finding and so no cause": {
			prepare: func(t *testing.T, s *ownFieldTSetup) { s.port = 0 },
			want:    ownFieldTOwner{Class: ownership.Unknown},
			wantErr: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := stateRoot(t)
			h := newHost(supervisorSample(holderPID))
			h.listener = []listenerAnswer{identified(holderPID)}
			s := &ownFieldTSetup{root: root, host: h, auth: authorityOn(root, h), port: publicPort}
			s.ctx, s.cancel = context.WithCancel(t.Context())
			defer s.cancel()
			if tt.prepare != nil {
				tt.prepare(t, s)
			}
			got, err := resolve(t, s.auth, s.ctx, recordName, s.port)
			if tt.wantErr != (err != nil) {
				t.Errorf("Resolve error = %v; want an error: %v", err, tt.wantErr)
			}
			if diff := gocmp.Diff(tt.want, ownFieldTOwner{Class: got.Class, PID: got.PID, Root: got.Root, Cause: got.Cause}); diff != "" {
				t.Errorf("owner (-want +got):\n%s\nevents: %s", diff, describe(s.host.snapshot()))
			}
		})
	}
}
