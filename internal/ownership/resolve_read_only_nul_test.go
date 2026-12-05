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

//go:build linux || darwin

package ownership

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// roNulTIdentity is which refusal an error is: an invalid request, an invalid state root, or a missing state root or
// entry, which a read meets only when it opened the state root and passed on what it met there.
type roNulTIdentity struct {
	Invalid   bool
	StateRoot bool
	NotExist  bool
}

// roNulTIdentityOf returns the refusal err is.
func roNulTIdentityOf(err error) roNulTIdentity {
	return roNulTIdentity{
		Invalid:   errors.Is(err, fs.ErrInvalid),
		StateRoot: errors.Is(err, procinfo.ErrStateRoot),
		NotExist:  errors.Is(err, fs.ErrNotExist),
	}
}

// roNulTRefusal is the part of a resolution's Owner that a refused request fixes: the class, the cause and the record.
type roNulTRefusal struct {
	Class  Class
	Cause  string
	Record procinfo.Record
}

// roNulTLexicallyValid is a precondition of the fixture, not an expected value of any row: it reports whether name
// passes the lexical checks the store makes of a record name today, so that a row refusing it decides the refusal of
// the NUL byte and not one of those checks.
func roNulTLexicallyValid(name string) bool {
	return name != "" && name != "." && filepath.IsLocal(name) && filepath.Base(name) == name
}

// TestResolveReadOnlyRefusesNUL decides that a record name or a state root holding a NUL byte is a request the
// read-only reads cannot answer, refused as the invalid requests are: a name with a NUL at its start, inside it, at its
// end or alone gives an error matching fs.ErrInvalid, and a clean absolute state root with a NUL inside it or at its end
// gives an error matching procinfo.ErrStateRoot; neither error matches fs.ErrNotExist. The record read returns the zero
// record. The resolution returns, beside its error, an Unknown owner with no record and no cause, as its refusal of an
// invalid request does, and sends no signal. The refusal wins over a context that has already ended, cancelled or past
// its deadline: the error is the request's sentinel and not the context's, and the resolution gives no timeout refusal.
// The store reports no step at any entry, no process-evidence call is made, and nothing under the fixture's parent
// changes.
//
// A missing state root does not change the refusal, so a read that opened the state root before refusing and passed on
// what the open gave fails these rows. They cannot show that no open was attempted: an open whose result is discarded
// leaves no trace in the step log, the evidence counters or the inventory, and with a NUL in the state root the path
// conversion fails before any system call. That the refusal comes before any open is left to an inspection of the body.
//
// Every spelling is lexically valid, so only the NUL byte refuses it. In the interior and trailing spellings the part
// before the NUL names the real record or state root, which holds a valid record of the live holder, so a read that cut
// the request at the NUL would find that record instead of refusing. A leading or lone NUL, cut there, leaves an empty
// name, which the existing check refuses; and where the state root is missing, the part before the NUL names nothing.
func TestResolveReadOnlyRefusesNUL(t *testing.T) {
	sep := string(filepath.Separator)
	interiorRoot := func(root string) string { return root + "\x00" + sep + "elsewhere" }
	trailingRoot := func(root string) string { return root + "\x00" }
	cancelled := func(t *testing.T) context.Context {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		return ctx
	}
	expired := func(t *testing.T) context.Context {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		t.Cleanup(cancel)
		return ctx
	}
	invalidName := roNulTIdentity{Invalid: true}
	invalidRoot := roNulTIdentity{StateRoot: true}
	tests := map[string]struct {
		resolve bool
		name    string
		// root, when set, is the state root the store is given, spelled from the fixture's own, which stays in place.
		root func(root string) string
		// noRoot removes the fixture's state root, so that a read that opened it before refusing the request, and passed
		// on what the open gave, would meet a missing state root instead.
		noRoot bool
		// ended, when set, returns the context of the call, already ended; otherwise the call has a live one.
		ended func(t *testing.T) context.Context
		want  roNulTIdentity
	}{
		"error: a record read of a name that starts with a NUL":                             {name: "\x00" + roTName, want: invalidName},
		"error: a record read of a name with a NUL inside it":                               {name: roTName + "\x00suffix", want: invalidName},
		"error: a record read of a name that ends with a NUL":                               {name: roTName + "\x00", want: invalidName},
		"error: a record read of a name that is a NUL alone":                                {name: "\x00", want: invalidName},
		"error: a record read of a name with a NUL inside it, the state root missing":       {name: roTName + "\x00suffix", noRoot: true, want: invalidName},
		"error: a record read in a state root with a NUL inside it":                         {name: roTName, root: interiorRoot, want: invalidRoot},
		"error: a record read in a state root that ends with a NUL":                         {name: roTName, root: trailingRoot, want: invalidRoot},
		"error: a record read of a name with a NUL inside it and a cancelled context":       {name: roTName + "\x00suffix", ended: cancelled, want: invalidName},
		"error: a record read of a name with a NUL inside it and an expired context":        {name: roTName + "\x00suffix", ended: expired, want: invalidName},
		"error: a record read in a state root with a NUL inside it and a cancelled context": {name: roTName, root: interiorRoot, ended: cancelled, want: invalidRoot},
		"error: a record read in a state root with a NUL inside it and an expired context":  {name: roTName, root: interiorRoot, ended: expired, want: invalidRoot},
		"error: a resolution of a name that starts with a NUL":                              {resolve: true, name: "\x00" + roTName, want: invalidName},
		"error: a resolution of a name with a NUL inside it":                                {resolve: true, name: roTName + "\x00suffix", want: invalidName},
		"error: a resolution of a name that ends with a NUL":                                {resolve: true, name: roTName + "\x00", want: invalidName},
		"error: a resolution of a name that is a NUL alone":                                 {resolve: true, name: "\x00", want: invalidName},
		"error: a resolution of a name with a NUL inside it, the state root missing":        {resolve: true, name: roTName + "\x00suffix", noRoot: true, want: invalidName},
		"error: a resolution in a state root with a NUL inside it":                          {resolve: true, name: roTName, root: interiorRoot, want: invalidRoot},
		"error: a resolution in a state root that ends with a NUL":                          {resolve: true, name: roTName, root: trailingRoot, want: invalidRoot},
		"error: a resolution of a name with a NUL inside it and a cancelled context":        {resolve: true, name: roTName + "\x00suffix", ended: cancelled, want: invalidName},
		"error: a resolution of a name with a NUL inside it and an expired context":         {resolve: true, name: roTName + "\x00suffix", ended: expired, want: invalidName},
		"error: a resolution in a state root with a NUL inside it and a cancelled context":  {resolve: true, name: roTName, root: interiorRoot, ended: cancelled, want: invalidRoot},
		"error: a resolution in a state root with a NUL inside it and an expired context":   {resolve: true, name: roTName, root: interiorRoot, ended: expired, want: invalidRoot},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if !roNulTLexicallyValid(tt.name) {
				t.Fatalf("fixture precondition: the record name %q fails a lexical check of its own; the row would decide that check, not the NUL", tt.name)
			}
			fx, _ := roTRecordsComplete(t)
			if tt.root != nil {
				root := tt.root(fx.root)
				if !filepath.IsAbs(root) || filepath.Clean(root) != root {
					t.Fatalf("fixture precondition: the state root %q is not a clean absolute spelling; the row would decide that check, not the NUL", root)
				}
				fx.auth.Records.Root = root
			}
			if tt.noRoot {
				if err := os.RemoveAll(fx.root); err != nil {
					t.Fatal(err)
				}
			}
			roTAge(t, fx.parent)
			before := roTInventory(t, fx.parent)
			var ctx context.Context
			if tt.ended != nil {
				ctx = tt.ended(t)
			} else {
				ctx = roTCtx(t, roTOpLimit)
			}

			var err error
			if tt.resolve {
				got := roTRun(t, fx, "ResolveReadOnly", ctx, func(ctx context.Context) roTResolved {
					owner, err := fx.auth.ResolveReadOnly(ctx, tt.name, roTPort)
					return roTResolved{owner, err}
				})
				err = got.err
				// The class, the cause and the record of the refusal of an invalid request: Unknown, formed before any
				// finding, so with no cause, and no record.
				if diff := gocmp.Diff(roNulTRefusal{Class: Unknown}, roNulTRefusal{got.owner.Class, got.owner.Cause, got.owner.Record}); diff != "" {
					t.Errorf("ResolveReadOnly(%q) in %q = %+v; want an Unknown owner with no cause and no record beside the refusal, never a timeout refusal (-want +got):\n%s", tt.name, fx.auth.Records.Root, got.owner, diff)
				}
				if sent := fx.host.sent(); len(sent) != 0 {
					t.Errorf("ResolveReadOnly(%q) in %q signalled %v; it never signals", tt.name, fx.auth.Records.Root, sent)
				}
			} else {
				var got procinfo.Record
				got, err = fx.readReadOnly(t, ctx, tt.name)
				if got != (procinfo.Record{}) {
					t.Errorf("ReadAuthoritativeReadOnly(%q) in %q returned the record %+v; a refused request returns the zero record", tt.name, fx.auth.Records.Root, got)
				}
			}
			if diff := gocmp.Diff(tt.want, roNulTIdentityOf(err)); diff != "" {
				t.Errorf("the request %q in %q ended with %v (matching EINVAL: %t); want it refused as an invalid request, never as a missing state root or entry, which only a read that opened the state root and passed on what it met gives (-want +got):\n%s", tt.name, fx.auth.Records.Root, err, errors.Is(err, syscall.EINVAL), diff)
			}
			if tt.ended != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				t.Errorf("the request %q in %q with an ended context ended with %v; the refusal of the invalid request wins over the context, so its error is not the context's", tt.name, fx.auth.Records.Root, err)
			}
			if steps := fx.seen(); len(steps) != 0 {
				t.Errorf("the store reported the steps %q; a request holding a NUL is refused before any step at any entry", steps)
			}
			if n := fx.host.evidence(); n != 0 {
				t.Errorf("the call made %d process-evidence calls; a request holding a NUL is refused before any", n)
			}
			if diff := gocmp.Diff(before, roTInventory(t, fx.parent)); diff != "" {
				t.Errorf("the call changed the state root or its parent (-before +after):\n%s", diff)
			}
		})
	}
}
