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

//go:build linux && !android

package main

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

const (
	rehObsTOK         = "{\"ok\":true}\n"
	rehObsTFenceReply = "{\"ok\":false,\"error\":\"fence\"}\n"
)

// rehObsTRefusal is the fixed reply of a frame refused with class.
func rehObsTRefusal(class string) string {
	return "{\"ok\":false,\"error\":\"" + class + "\"}\n"
}

// rehObsTWire is one intake frame of a row. A constant is sent byte for byte with one LF. A template names the row's
// paths through the placeholders of rehObsTPlaceholders and is the only kind that is rendered; rendering replaces
// exactly those placeholders and nothing else.
type rehObsTWire struct {
	text     string
	template bool
}

// rehObsTPlaceholders are the path placeholders a template may hold: the main slot's root, home and project
// directory, and the control slot's root and home.
var rehObsTPlaceholders = []string{"@ROOT@", "@HOME@", "@PROJ@", "@CROOT@", "@CHOME@"}

// rehObsTLit is a constant frame; it must name no path placeholder.
func rehObsTLit(text string) rehObsTWire { return rehObsTWire{text: text} }

// rehObsTTpl is a template frame; it must name at least one path placeholder.
func rehObsTTpl(text string) rehObsTWire { return rehObsTWire{text: text, template: true} }

// controlRoot and controlHome are the second slot of a row, beside the main slot.
func (in *rehObsTIntake) controlRoot() string {
	return filepath.Join(in.stageDir, "slots", "hosts-start", "control")
}

func (in *rehObsTIntake) controlHome() string { return filepath.Join(in.controlRoot(), "home") }

// wire returns the bytes a row sends for w: a constant verbatim with its LF, a template with the row's paths put in.
func (in *rehObsTIntake) wire(t *testing.T, w rehObsTWire) string {
	t.Helper()
	named := slices.ContainsFunc(rehObsTPlaceholders, func(p string) bool { return strings.Contains(w.text, p) })
	if !w.template {
		if named {
			t.Fatalf("constant frame %q names a path placeholder; only a template is rendered", w.text)
		}
		return w.text + "\n"
	}
	if !named {
		t.Fatalf("template frame %q names no path placeholder", w.text)
	}
	r := strings.NewReplacer("@ROOT@", in.slotRoot, "@HOME@", in.slotHome, "@PROJ@", in.projDir,
		"@CROOT@", in.controlRoot(), "@CHOME@", in.controlHome())
	return r.Replace(w.text) + "\n"
}

// makeControl creates the control slot's root and home.
func (in *rehObsTIntake) makeControl(t *testing.T) {
	t.Helper()
	for _, d := range []string{in.controlRoot(), in.controlHome(), filepath.Join(in.controlHome(), ".claude"), filepath.Join(in.controlHome(), ".claude", "model-gateway")} {
		rehEvTMkdir(t, d, 0o700)
	}
}

// The frames of the rows, built from their parts. A slot is "main" (purpose main, under @ROOT@) or "control" (purpose
// control, under @CROOT@); the case is hosts and the branch start throughout.
func rehObsTSlotBegin(slot string, epoch uint64) rehObsTWire {
	root, home, purpose, ports := "@ROOT@", "@HOME@", "main", "41001,41002,41003,41004"
	if slot == "control" {
		root, home, purpose, ports = "@CROOT@", "@CHOME@", "control", "41011,41012,41013,41014"
	}
	return rehObsTTpl(`{"op":"slot_begin","case":"hosts","branch":"start","slot":"` + slot + `","epoch":` + strconv.FormatUint(epoch, 10) +
		`,"purpose":"` + purpose + `","root":"` + root + `","home":"` + home + `","projectDir":"@PROJ@","ports":[` + ports + `],"paths":{}}`)
}

func rehObsTSlotEnd(slot string, epoch uint64) rehObsTWire {
	return rehObsTLit(`{"op":"slot_end","case":"hosts","branch":"start","slot":"` + slot + `","epoch":` + strconv.FormatUint(epoch, 10) + `}`)
}

func rehObsTStepBegin(slot string, seq uint64, step, operation string) rehObsTWire {
	return rehObsTTpl(`{"op":"step_begin","case":"hosts","branch":"start","slot":"` + slot + `","seq":` + strconv.FormatUint(seq, 10) +
		`,"step":"` + step + `","operation":"` + operation + `","cwd":"@PROJ@"}`)
}

// rehObsTStepEnd ends a step; wait is the reported wait member with its leading comma (`,"exit":0`, `,"signal":9`) or
// empty for none, and hooks the members of the hooks array.
func rehObsTStepEnd(slot string, seq uint64, step, operation, wait, hooks string) rehObsTWire {
	return rehObsTTpl(`{"op":"step_end","case":"hosts","branch":"start","slot":"` + slot + `","seq":` + strconv.FormatUint(seq, 10) +
		`,"step":"` + step + `","operation":"` + operation + `","cwd":"@PROJ@"` + wait + `,"listener":"none","hooks":[` + hooks + `]}`)
}

// rehObsTThreeHooks are three hook members in frame order: a dispatched hook that reported exit 3, a dispatched hook
// whose wait nobody reported, and a hook that was not dispatched.
const rehObsTThreeHooks = `{"plugin":"legacy","event":"SessionStart","matcher":null,"trigger":"startup","disabled":false,"dispatched":true,"form":"shell","exit":3},` +
	`{"plugin":"legacy","event":"SessionStart","matcher":null,"trigger":"resume","disabled":false,"dispatched":true,"form":"shell","exit":null},` +
	`{"plugin":"legacy","event":"Stop","matcher":null,"trigger":null,"disabled":true,"dispatched":false,"form":"shell","exit":null}`

// rehObsTThreeHookWants are rehObsTThreeHooks as a row expects them: each hook's sent identity and the window's claim
// for it.
func rehObsTThreeHookWants() []rehObsTHookWant {
	return []rehObsTHookWant{
		{Plugin: "legacy", Event: "SessionStart", Trigger: new("startup"), Dispatched: true, Form: "shell", Claim: privateClaim{Kind: "reported", Exit: new(uint64(3))}},
		{Plugin: "legacy", Event: "SessionStart", Trigger: new("resume"), Dispatched: true, Form: "shell", Claim: privateClaim{Kind: "unknown"}},
		{Plugin: "legacy", Event: "Stop", Disabled: true, Form: "shell", Claim: privateClaim{Kind: "logical"}},
	}
}

// ask sends every frame of prefix and requires each reply to be exactly the admission reply; on the first other
// reply it stops the row there, so nothing is written after a refusal.
func (in *rehObsTIntake) admit(t *testing.T, c *rehObsTClient, prefix []rehObsTWire) {
	t.Helper()
	for _, w := range prefix {
		f := in.wire(t, w)
		if got := c.ask(t, f); got != rehObsTOK {
			t.Fatalf("prefix frame %q answered %q, want %q; no further frame is sent", f, got, rehObsTOK)
		}
	}
}

// settle closes the row's client and joins the server as executeObserve does, and stops the row when the joins miss
// their bound. It does not read the gate.
func (in *rehObsTIntake) settle(t *testing.T, c *rehObsTClient) {
	t.Helper()
	_ = c.conn.Close()
	if !in.join() {
		t.Fatalf("the accept loop or a connection worker was still running %v after the listener close; nothing of the observer is read", rehObsTBound)
	}
}

// rehObsTSnapshot is what the observer holds at one moment: every private record stream and object by its path below
// the observation directory, and its protocol state rendered under its own lock.
type rehObsTSnapshot struct {
	Records map[string]string
	State   string
}

// rehObsTStateExcluded are the observer members a refusal may change: its sticky refusal, the lock itself and the tick
// counter, which orders records but is no record or protocol state of its own.
var rehObsTStateExcluded = []string{"mu", "observerErr", "tickSeq"}

// snapshot reads the observer's records and renders its protocol state under its lock. It is taken at the last
// admitted frame of a prefix and again after a refusal and the joins, before the gate.
func (in *rehObsTIntake) snapshot(t *testing.T) rehObsTSnapshot {
	t.Helper()
	// The lock is held only while the state is rendered and is released by defer on every exit of the rendering; a
	// rendering failure is reported only after the lock is released.
	state, err := func() (string, error) {
		in.obs.mu.Lock()
		defer in.obs.mu.Unlock()
		var b strings.Builder
		r := rehObsTRenderer{b: &b}
		v := reflect.ValueOf(in.obs).Elem()
		for i := range v.NumField() {
			f := v.Type().Field(i)
			if slices.Contains(rehObsTStateExcluded, f.Name) {
				continue
			}
			b.WriteString(f.Name + "=")
			if err := r.render(v.Field(i), 0); err != nil {
				return "", fmt.Errorf("member %s: %w", f.Name, err)
			}
			b.WriteString("\n")
		}
		return b.String(), nil
	}()
	if err != nil {
		t.Fatalf("render the observer's protocol state: %v", err)
	}
	records := map[string]string{}
	err = filepath.WalkDir(in.obsDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(in.obsDir, p)
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			return nil
		case !d.Type().IsRegular():
			return fmt.Errorf("%s is not a regular file", rel)
		}
		data, err := os.ReadFile(p)
		records[rel] = string(data)
		return err
	})
	if err != nil {
		t.Fatalf("read the observation directory: %v", err)
	}
	return rehObsTSnapshot{Records: records, State: state}
}

// rehObsTPkg is the import path of the observer's own types. A named type of another package (a file, a lock) is
// rendered by its type only, so its internals never enter a comparison; predeclared types such as uint64 and string
// have no package and are rendered by value.
var rehObsTPkg = reflect.TypeFor[hostObserver]().PkgPath()

// rehObsTForeign reports whether t is a named type declared in a package other than the observer's.
func rehObsTForeign(t reflect.Type) bool { return t.PkgPath() != "" && t.PkgPath() != rehObsTPkg }

// rehObsTRenderer writes a deep, deterministic rendering of a value: maps in key order, pointers by what they point
// to, nil distinct from empty. It reads unexported members without calling any method of them. It is bounded: a
// value nested deeper than rehObsTRenderDepth, or a pointer that leads back to a value on its own path, ends the
// rendering with an error instead of recursing.
type rehObsTRenderer struct {
	b *strings.Builder
	// path holds the addresses of the pointers being rendered on the current path.
	path []uintptr
}

// rehObsTRenderDepth is the deepest nesting the renderer follows.
const rehObsTRenderDepth = 32

func (r *rehObsTRenderer) render(v reflect.Value, depth int) error {
	b := r.b
	if depth > rehObsTRenderDepth {
		return fmt.Errorf("nests deeper than %d levels at %s", rehObsTRenderDepth, v.Type())
	}
	switch v.Kind() {
	case reflect.Pointer:
		switch {
		case v.IsNil():
			b.WriteString("nil")
		case rehObsTForeign(v.Type().Elem()):
			b.WriteString("&" + v.Type().Elem().String())
		default:
			at := v.Pointer()
			if slices.Contains(r.path, at) {
				return fmt.Errorf("a pointer to %s leads back to a value on its own path", v.Type().Elem())
			}
			r.path = append(r.path, at)
			b.WriteString("&")
			err := r.render(v.Elem(), depth+1)
			r.path = r.path[:len(r.path)-1]
			return err
		}
	case reflect.Struct:
		if rehObsTForeign(v.Type()) {
			b.WriteString(v.Type().String() + "{}")
			return nil
		}
		b.WriteString(v.Type().Name() + "{")
		for i := range v.NumField() {
			b.WriteString(v.Type().Field(i).Name + ":")
			if err := r.render(v.Field(i), depth+1); err != nil {
				return err
			}
			b.WriteString(" ")
		}
		b.WriteString("}")
	case reflect.Map:
		if v.IsNil() {
			b.WriteString("nil")
			return nil
		}
		type entry struct{ key, val string }
		var entries []entry
		for _, k := range v.MapKeys() {
			var kb, vb strings.Builder
			kr, vr := rehObsTRenderer{b: &kb, path: r.path}, rehObsTRenderer{b: &vb, path: r.path}
			if err := kr.render(k, depth+1); err != nil {
				return err
			}
			if err := vr.render(v.MapIndex(k), depth+1); err != nil {
				return err
			}
			entries = append(entries, entry{kb.String(), vb.String()})
		}
		slices.SortFunc(entries, func(a, b entry) int { return cmp.Compare(a.key, b.key) })
		b.WriteString("map[")
		for _, e := range entries {
			b.WriteString(e.key + ":" + e.val + " ")
		}
		b.WriteString("]")
	case reflect.Slice:
		if v.IsNil() {
			b.WriteString("nil")
			return nil
		}
		fallthrough
	case reflect.Array:
		b.WriteString("[")
		for i := range v.Len() {
			if err := r.render(v.Index(i), depth+1); err != nil {
				return err
			}
			b.WriteString(" ")
		}
		b.WriteString("]")
	case reflect.Interface:
		if v.IsNil() {
			b.WriteString("nil")
			return nil
		}
		return r.render(v.Elem(), depth+1)
	case reflect.String:
		b.WriteString(strconv.Quote(v.String()))
	case reflect.Bool:
		b.WriteString(strconv.FormatBool(v.Bool()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.WriteString(strconv.FormatInt(v.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		b.WriteString(strconv.FormatUint(v.Uint(), 10))
	default:
		b.WriteString(v.Type().String())
	}
	return nil
}

// rehObsTOpening is one slot opening a row expects in slots.jsonl, with its full cycle identity.
type rehObsTOpening struct {
	Case, Branch, Slot, Purpose string
	Epoch                       uint64
}

// rehObsTHostsOpening is the opening of slot at epoch in the hosts/start cycle.
func rehObsTHostsOpening(slot, purpose string, epoch uint64) rehObsTOpening {
	return rehObsTOpening{Case: "hosts", Branch: "start", Slot: slot, Purpose: purpose, Epoch: epoch}
}

// rehObsTHookWant is one hook of a step a row expects: its sent identity and the window's claim for it.
type rehObsTHookWant struct {
	Plugin, Event        string
	Matcher, Trigger     *string
	Disabled, Dispatched bool
	Form                 string
	Claim                privateClaim
}

// rehObsTStepWant is one closed step a row expects, keyed by its slot, epoch and seq independently of the records.
type rehObsTStepWant struct {
	Slot            string
	Epoch, Seq      uint64
	Step, Operation string
	Claim           privateClaim
	Hooks           []rehObsTHookWant
}

// rehObsTIngress is every producer record of the intake a row compares, decoded strictly: the slot openings, then
// per closed step its window, its operation, its hooks and its state after the step, each joined to the others by
// the full key, with the spans compared by containment and order rather than by tick values.
type rehObsTIngress struct {
	Slots      []rehObsTOpening
	Windows    []rehObsTWindowView
	Operations []rehObsTOperationView
	Hooks      []rehObsTHookView
	States     []rehObsTStateView
	// Syncs is the number of effect lines that claim a sync.
	Syncs int
	// Problems are duplicate keys and failed joins; each is a refusal of the record stream, not an overwrite.
	Problems []string
}

// rehObsTWindowView is a window line with its span replaced by its containment in its own slot opening.
type rehObsTWindowView struct {
	Case, Branch, Slot, Step, Operation, Cwd string
	Epoch, Seq                               uint64
	Claim                                    privateClaim
	Hooks                                    []privateClaim
	// InsideSlot is true when slot begin < window begin < window end < slot end for the slot record of the same case,
	// branch, slot and epoch.
	InsideSlot bool
}

// rehObsTOperationView is an operation line: NonEmpty is true when its span begins before it ends, and InsideWindow
// when it lies strictly inside the window of the same full key.
type rehObsTOperationView struct {
	Key                     privateKey
	Step, Operation, Cwd    string
	Ordinal                 uint64
	NoInvocation, NoFixture bool
	NonEmpty, InsideWindow  bool
}

// rehObsTHookView is a hook line: its key, ordinal and sent identity, whether its invocation member is exactly null,
// whether its span begins before it ends, whether it lies strictly inside the operation of the same full key, and
// whether it begins after the previous hook of that key ended.
type rehObsTHookView struct {
	Key                    privateKey
	Ordinal                uint64
	Plugin, Event          string
	Matcher, Trigger       *string
	Disabled, Dispatched   bool
	Form                   string
	NoInvocation, NonEmpty bool
	InsideOperation, After bool
}

// rehObsTStateView is a state line's key, phase and listener; OfWindow is true when a window of the same full key
// precedes it.
type rehObsTStateView struct {
	Key             privateKey
	Phase, Listener string
	OfWindow        bool
}

// rehObsTNull reports whether member name of the JSON object line is present and exactly null.
func rehObsTNull(t *testing.T, line, name string) bool {
	t.Helper()
	var members map[string]jsontext.Value
	if err := json.Unmarshal([]byte(line), &members); err != nil {
		t.Fatalf("decode %q: %v", line, err)
	}
	v, ok := members[name]
	return ok && string(v) == "null"
}

// rehObsTDecode decodes one record line strictly into out.
func rehObsTDecode(t *testing.T, stream, line string, out any) {
	t.Helper()
	if err := json.Unmarshal([]byte(line), out, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("decode %s line %q: %v", stream, line, err)
	}
}

// ingress decodes the producer streams of the observation strictly and joins them by full key.
func (in *rehObsTIntake) ingress(t *testing.T) rehObsTIngress {
	t.Helper()
	var out rehObsTIngress
	type slotKey struct {
		Slot  string
		Epoch uint64
		Case  string
		Br    string
	}
	slots := map[slotKey]privateSlotRecord{}
	for _, line := range in.stream(t, privateSlotsName) {
		var s privateSlotRecord
		rehObsTDecode(t, privateSlotsName, line, &s)
		k := slotKey{s.Slot, s.Epoch, s.Case, s.Branch}
		if _, dup := slots[k]; dup {
			out.Problems = append(out.Problems, fmt.Sprintf("slot opening %+v recorded twice; the first is kept", k))
		} else {
			slots[k] = s
		}
		out.Slots = append(out.Slots, rehObsTOpening{Case: s.Case, Branch: s.Branch, Slot: s.Slot, Purpose: s.Purpose, Epoch: s.Epoch})
	}
	windows := map[privateKey]privateWindowRecord{}
	for _, line := range in.stream(t, "windows.jsonl") {
		var w privateWindowRecord
		rehObsTDecode(t, "windows.jsonl", line, &w)
		k := privateKey{Case: w.Case, Branch: w.Branch, Seq: w.Seq, Slot: w.Slot}
		if _, dup := windows[k]; dup {
			out.Problems = append(out.Problems, fmt.Sprintf("window %+v recorded twice; the first is kept", k))
		} else {
			windows[k] = w
		}
		s, ok := slots[slotKey{w.Slot, w.Epoch, w.Case, w.Branch}]
		out.Windows = append(out.Windows, rehObsTWindowView{
			Case: w.Case, Branch: w.Branch, Slot: w.Slot, Step: w.Step, Operation: w.Operation, Cwd: w.Cwd,
			Epoch: w.Epoch, Seq: w.Seq, Claim: w.Claim, Hooks: w.Hooks,
			InsideSlot: ok && s.Begin < w.Span.Begin && w.Span.Begin < w.Span.End && w.Span.End < s.End,
		})
	}
	ops := map[privateKey]privateOperationRecord{}
	for _, line := range in.stream(t, privateOperationsName) {
		var op privateOperationRecord
		rehObsTDecode(t, privateOperationsName, line, &op)
		if _, dup := ops[op.Key]; dup {
			out.Problems = append(out.Problems, fmt.Sprintf("operation %+v recorded twice; the first is kept", op.Key))
		} else {
			ops[op.Key] = op
		}
		w, ok := windows[op.Key]
		out.Operations = append(out.Operations, rehObsTOperationView{
			Key: op.Key, Step: op.Step, Operation: op.Operation, Cwd: op.Cwd, Ordinal: op.Ordinal,
			NoInvocation: rehObsTNull(t, line, "invocation"), NoFixture: rehObsTNull(t, line, "fixtureResult"),
			NonEmpty:     op.Span.Begin < op.Span.End,
			InsideWindow: ok && w.Span.Begin < op.Span.Begin && op.Span.End < w.Span.End,
		})
	}
	lastEnd := map[privateKey]uint64{}
	for _, line := range in.stream(t, privateHooksName) {
		var h privateHookRecord
		rehObsTDecode(t, privateHooksName, line, &h)
		op, ok := ops[h.Key]
		prev, seen := lastEnd[h.Key]
		lastEnd[h.Key] = h.Span.End
		out.Hooks = append(out.Hooks, rehObsTHookView{
			Key: h.Key, Ordinal: h.Ordinal, Plugin: h.Plugin, Event: h.Event, Matcher: h.Matcher, Trigger: h.Trigger,
			Disabled: h.Disabled, Dispatched: h.Dispatched, Form: h.Form, NoInvocation: rehObsTNull(t, line, "invocation"),
			NonEmpty:        h.Span.Begin < h.Span.End,
			InsideOperation: ok && op.Span.Begin < h.Span.Begin && h.Span.End < op.Span.End,
			After:           !seen || prev < h.Span.Begin,
		})
	}
	for _, line := range in.stream(t, privateStatesName) {
		var st privateStateRecord
		rehObsTDecode(t, privateStatesName, line, &st)
		_, ofWindow := windows[st.Key]
		out.States = append(out.States, rehObsTStateView{Key: st.Key, Phase: st.Phase, Listener: st.Listener, OfWindow: ofWindow})
	}
	for _, line := range in.stream(t, privateEffectsName) {
		var eff privateEffectRecord
		rehObsTDecode(t, privateEffectsName, line, &eff)
		if eff.Kind == "sync" {
			out.Syncs++
		}
	}
	return out
}

// expectIngress derives, from the openings and closed steps a row declares, the records the intake must leave: the
// openings in closing order, and per closed step in closing order its window, one operation with ordinal 1 and no
// invocation, its hooks with ordinals from 1 in frame order, and one state after the step.
func (in *rehObsTIntake) expectIngress(slots []rehObsTOpening, steps []rehObsTStepWant) rehObsTIngress {
	want := rehObsTIngress{Slots: slots}
	for _, s := range steps {
		key := privateKey{Case: "hosts", Branch: "start", Seq: s.Seq, Slot: s.Slot}
		claims := []privateClaim{}
		for i, h := range s.Hooks {
			claims = append(claims, h.Claim)
			want.Hooks = append(want.Hooks, rehObsTHookView{
				Key: key, Ordinal: uint64(i + 1), Plugin: h.Plugin, Event: h.Event, Matcher: h.Matcher, Trigger: h.Trigger,
				Disabled: h.Disabled, Dispatched: h.Dispatched, Form: h.Form, NoInvocation: true, NonEmpty: true, InsideOperation: true, After: true,
			})
		}
		want.Windows = append(want.Windows, rehObsTWindowView{
			Case: "hosts", Branch: "start", Slot: s.Slot, Step: s.Step, Operation: s.Operation, Cwd: in.projDir,
			Epoch: s.Epoch, Seq: s.Seq, Claim: s.Claim, Hooks: claims, InsideSlot: true,
		})
		want.Operations = append(want.Operations, rehObsTOperationView{
			Key: key, Step: s.Step, Operation: s.Operation, Cwd: in.projDir, Ordinal: 1, NoInvocation: true, NoFixture: true, NonEmpty: true, InsideWindow: true,
		})
		want.States = append(want.States, rehObsTStateView{Key: key, Phase: "after", Listener: "none", OfWindow: true})
	}
	return want
}

// expectPrefix stops the row unless the producer records the admitted prefix left are exactly those derived from
// the openings and steps it closed; it runs before a refused frame is sent.
func (in *rehObsTIntake) expectPrefix(t *testing.T, slots []rehObsTOpening, steps []rehObsTStepWant) {
	t.Helper()
	if diff := gocmp.Diff(in.expectIngress(slots, steps), in.ingress(t)); diff != "" {
		t.Fatalf("the admitted prefix's producer records mismatch (-want +got):\n%s", diff)
	}
}

// TestObserverIntake drives LF-terminated frames through the observer executeObserve builds and serves:
// newHostObserver, openStreams, the real accept loop and connection handler, then the post-join gate. Every reply is
// compared whole. An admitted transcript's producer records are compared whole against the openings and steps the
// row declares; a refused frame must leave the observer's records and protocol state exactly as its admitted prefix
// left them.
func TestObserverIntake(t *testing.T) {
	rehObsTSocketParent(t)
	exit0 := privateClaim{Kind: "reported", Exit: new(uint64(0))}
	tests := map[string]struct {
		// control creates the control slot's directories.
		control bool
		// prefix is admitted frame by frame; bad, when set, is then refused with the fence reply and the connection
		// closed.
		prefix []rehObsTWire
		bad    *rehObsTWire
		// prefixSlots and prefixSteps are the openings and steps the admitted prefix closed: the records it must have
		// left, compared before the refused frame is sent.
		prefixSlots []rehObsTOpening
		prefixSteps []rehObsTStepWant
		wantGate    string
		wantSlots   []rehObsTOpening
		wantSteps   []rehObsTStepWant
	}{
		"success: a closed transcript writes one window line with its epoch, its step and its reported exit": {
			prefix: []rehObsTWire{
				rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook"),
				rehObsTStepEnd("main", 1, "old-hook", "old-hook", `,"exit":0`, ""), rehObsTSlotEnd("main", 1),
			},
			wantSlots: []rehObsTOpening{rehObsTHostsOpening("main", "main", 1)},
			wantSteps: []rehObsTStepWant{{Slot: "main", Epoch: 1, Seq: 1, Step: "old-hook", Operation: "old-hook", Claim: exit0}},
		},
		"success: a reopened slot writes its second window with epoch two and the reported signal": {
			prefix: []rehObsTWire{
				rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook"),
				rehObsTStepEnd("main", 1, "old-hook", "old-hook", `,"exit":0`, ""), rehObsTSlotEnd("main", 1),
				rehObsTSlotBegin("main", 2), rehObsTStepBegin("main", 2, "new-start", "migrate-start"),
				rehObsTStepEnd("main", 2, "new-start", "migrate-start", `,"signal":9`, ""), rehObsTSlotEnd("main", 2),
			},
			wantSlots: []rehObsTOpening{rehObsTHostsOpening("main", "main", 1), rehObsTHostsOpening("main", "main", 2)},
			wantSteps: []rehObsTStepWant{
				{Slot: "main", Epoch: 1, Seq: 1, Step: "old-hook", Operation: "old-hook", Claim: exit0},
				{Slot: "main", Epoch: 2, Seq: 2, Step: "new-start", Operation: "migrate-start", Claim: privateClaim{Kind: "reported", Signal: new(uint64(9))}},
			},
		},
		"success: the end frame's hook claims are kept in frame order and nothing is filled in": {
			prefix: []rehObsTWire{
				rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook"),
				rehObsTStepEnd("main", 1, "old-hook", "old-hook", "", rehObsTThreeHooks), rehObsTSlotEnd("main", 1),
			},
			wantSlots: []rehObsTOpening{rehObsTHostsOpening("main", "main", 1)},
			wantSteps: []rehObsTStepWant{{Slot: "main", Epoch: 1, Seq: 1, Step: "old-hook", Operation: "old-hook", Claim: privateClaim{Kind: "unknown"}, Hooks: rehObsTThreeHookWants()}},
		},
		"success: two slots that both open epoch one and a reopened slot keep every record under its own slot, epoch and step": {
			control: true,
			prefix: []rehObsTWire{
				rehObsTSlotBegin("main", 1), rehObsTSlotBegin("control", 1),
				rehObsTStepBegin("main", 4, "old-hook", "old-hook"), rehObsTStepEnd("main", 4, "old-hook", "old-hook", `,"exit":0`, ""),
				rehObsTStepBegin("control", 7, "old-status", "old-status"), rehObsTStepEnd("control", 7, "old-status", "old-status", `,"exit":0`, ""),
				rehObsTSlotEnd("control", 1), rehObsTSlotEnd("main", 1),
				rehObsTSlotBegin("main", 2), rehObsTStepBegin("main", 9, "new-start", "migrate-start"),
				rehObsTStepEnd("main", 9, "new-start", "migrate-start", `,"exit":0`, ""), rehObsTSlotEnd("main", 2),
			},
			wantSlots: []rehObsTOpening{rehObsTHostsOpening("control", "control", 1), rehObsTHostsOpening("main", "main", 1), rehObsTHostsOpening("main", "main", 2)},
			wantSteps: []rehObsTStepWant{
				{Slot: "main", Epoch: 1, Seq: 4, Step: "old-hook", Operation: "old-hook", Claim: exit0},
				{Slot: "control", Epoch: 1, Seq: 7, Step: "old-status", Operation: "old-status", Claim: exit0},
				{Slot: "main", Epoch: 2, Seq: 9, Step: "new-start", Operation: "migrate-start", Claim: exit0},
			},
		},
		"error: a transcript that ends with its step open is refused at the gate": {
			prefix:   []rehObsTWire{rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook")},
			wantGate: "fence",
		},
		"error: a transcript that ends with its slot open is refused at the gate": {
			prefix: []rehObsTWire{
				rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook"),
				rehObsTStepEnd("main", 1, "old-hook", "old-hook", `,"exit":0`, ""),
			},
			wantGate: "fence",
		},
		"error: a stale slot_end of the first opening against the reopened idle slot is refused": {
			prefix:      []rehObsTWire{rehObsTSlotBegin("main", 1), rehObsTSlotEnd("main", 1), rehObsTSlotBegin("main", 2)},
			bad:         new(rehObsTSlotEnd("main", 1)),
			prefixSlots: []rehObsTOpening{rehObsTHostsOpening("main", "main", 1)},
			wantGate:    "fence",
		},
		"error: a stale step_end of the first opening against the reopened slot's step is refused": {
			prefix: []rehObsTWire{
				rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook"),
				rehObsTStepEnd("main", 1, "old-hook", "old-hook", `,"exit":0`, ""), rehObsTSlotEnd("main", 1),
				rehObsTSlotBegin("main", 2), rehObsTStepBegin("main", 2, "new-start", "migrate-start"),
			},
			bad:         new(rehObsTStepEnd("main", 1, "old-hook", "old-hook", `,"exit":0`, "")),
			prefixSlots: []rehObsTOpening{rehObsTHostsOpening("main", "main", 1)},
			prefixSteps: []rehObsTStepWant{{Slot: "main", Epoch: 1, Seq: 1, Step: "old-hook", Operation: "old-hook", Claim: exit0}},
			wantGate:    "fence",
		},
		"error: a step_end whose seq alone differs from its open step is refused": {
			prefix:   []rehObsTWire{rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook")},
			bad:      new(rehObsTStepEnd("main", 2, "old-hook", "old-hook", `,"exit":0`, "")),
			wantGate: "fence",
		},
		"error: a step_end whose step alone differs from its open step is refused": {
			prefix:   []rehObsTWire{rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook")},
			bad:      new(rehObsTStepEnd("main", 1, "old-status", "old-hook", `,"exit":0`, "")),
			wantGate: "fence",
		},
		"error: a step_end whose operation alone differs from its open step is refused": {
			prefix:   []rehObsTWire{rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook")},
			bad:      new(rehObsTStepEnd("main", 1, "old-hook", "old-status", `,"exit":0`, "")),
			wantGate: "fence",
		},
		"error: a step_end whose cwd alone differs from its open step is refused": {
			prefix:   []rehObsTWire{rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook")},
			bad:      new(rehObsTTpl(`{"op":"step_end","case":"hosts","branch":"start","slot":"main","seq":1,"step":"old-hook","operation":"old-hook","cwd":"@ROOT@","exit":0,"listener":"none","hooks":[]}`)),
			wantGate: "fence",
		},
		"error: a first slot_begin that skips to epoch two is refused": {
			bad:      new(rehObsTSlotBegin("main", 2)),
			wantGate: "fence",
		},
		"error: a slot_begin that names three ports is refused and opens nothing": {
			bad:      new(rehObsTTpl(`{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":1,"purpose":"main","root":"@ROOT@","home":"@HOME@","projectDir":"@PROJ@","ports":[41001,41002,41003],"paths":{}}`)),
			wantGate: "fence",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			in := rehObsTNewIntake(t)
			if tt.control {
				in.makeControl(t)
			}
			c := rehObsTDial(t, in.sock)
			in.admit(t, c, tt.prefix)
			if tt.bad == nil {
				in.settle(t, c)
				gate := observePostJoinGate(in.obs, nil)
				if diff := gocmp.Diff(tt.wantGate, rehObsTClass(gate)); diff != "" {
					t.Errorf("post-join gate class mismatch (-want +got):\n%s\ngate error: %v", diff, gate)
				}
				if tt.wantGate == "" {
					if diff := gocmp.Diff(in.expectIngress(tt.wantSlots, tt.wantSteps), in.ingress(t)); diff != "" {
						t.Errorf("producer records mismatch (-want +got):\n%s", diff)
					}
				}
				return
			}
			in.expectPrefix(t, tt.prefixSlots, tt.prefixSteps)
			before := in.snapshot(t)
			type tail struct {
				Reply, Rest string
				Closed      bool
			}
			var got tail
			got.Reply = c.ask(t, in.wire(t, *tt.bad))
			got.Rest, got.Closed = c.drain(t)
			in.settle(t, c)
			if diff := gocmp.Diff(tail{Reply: rehObsTFenceReply, Closed: true}, got); diff != "" {
				t.Errorf("refused frame mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(before, in.snapshot(t)); diff != "" {
				t.Errorf("the refused frame changed the observer's records or protocol state (-prefix +after):\n%s", diff)
			}
			gate := observePostJoinGate(in.obs, nil)
			if diff := gocmp.Diff(tt.wantGate, rehObsTClass(gate)); diff != "" {
				t.Errorf("post-join gate class mismatch (-want +got):\n%s\ngate error: %v", diff, gate)
			}
		})
	}
}

// TestObserverIntakeRawFrames sends one malformed frame through the real intake after the frames it needs to be
// otherwise admissible, each admitted with the exact admission reply. Each breaks exactly one decoding or dispatch
// rule. The observer must answer it with the fixed fence reply and nothing else, close the connection, leave its
// records and protocol state exactly as the admitted prefix left them, and refuse at the post-join gate.
func TestObserverIntakeRawFrames(t *testing.T) {
	rehObsTSocketParent(t)
	const slotBeginTail = `,"purpose":"main","root":"@ROOT@","home":"@HOME@","projectDir":"@PROJ@","ports":[41001,41002,41003,41004],"paths":{}`
	const hook = `"plugin":"legacy","event":"SessionStart","matcher":null,"trigger":"startup","disabled":false,"dispatched":true,"form":"shell","exit":0`
	const stepEndHead = `{"op":"step_end","case":"hosts","branch":"start","slot":"main","seq":1,"step":"old-hook","operation":"old-hook","cwd":"@PROJ@","exit":0,"listener":"none","hooks":[`
	slotBegin := rehObsTSlotBegin("main", 1)
	stepBegin := rehObsTStepBegin("main", 1, "old-hook", "old-hook")
	tests := map[string]struct {
		prefix []rehObsTWire
		bad    rehObsTWire
	}{
		"error: an unknown top-level member is refused": {
			bad: rehObsTTpl(`{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":1` + slotBeginTail + `,"color":"red"}`),
		},
		"error: a repeated top-level member is refused": {
			bad: rehObsTTpl(`{"op":"slot_begin","case":"hosts","case":"hosts","branch":"start","slot":"main","epoch":1` + slotBeginTail + `}`),
		},
		"error: an epoch of the wrong kind is refused": {
			bad: rehObsTTpl(`{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":"1"` + slotBeginTail + `}`),
		},
		"error: a slot_begin with a null epoch is refused": {
			bad: rehObsTTpl(`{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":null` + slotBeginTail + `}`),
		},
		"error: a slot_begin without an epoch is refused": {
			bad: rehObsTTpl(`{"op":"slot_begin","case":"hosts","branch":"start","slot":"main"` + slotBeginTail + `}`),
		},
		"error: a slot_end with a null epoch is refused": {
			prefix: []rehObsTWire{slotBegin},
			bad:    rehObsTLit(`{"op":"slot_end","case":"hosts","branch":"start","slot":"main","epoch":null}`),
		},
		"error: a step_begin that carries an epoch is refused": {
			prefix: []rehObsTWire{slotBegin},
			bad:    rehObsTTpl(`{"op":"step_begin","case":"hosts","branch":"start","slot":"main","epoch":1,"seq":1,"step":"old-hook","operation":"old-hook","cwd":"@PROJ@"}`),
		},
		"error: a step_begin that carries a zero epoch is refused": {
			prefix: []rehObsTWire{slotBegin},
			bad:    rehObsTTpl(`{"op":"step_begin","case":"hosts","branch":"start","slot":"main","epoch":0,"seq":1,"step":"old-hook","operation":"old-hook","cwd":"@PROJ@"}`),
		},
		"error: a step_begin that carries a null epoch is refused": {
			prefix: []rehObsTWire{slotBegin},
			bad:    rehObsTTpl(`{"op":"step_begin","case":"hosts","branch":"start","slot":"main","epoch":null,"seq":1,"step":"old-hook","operation":"old-hook","cwd":"@PROJ@"}`),
		},
		"error: a step_end that carries an epoch is refused": {
			prefix: []rehObsTWire{slotBegin, stepBegin},
			bad:    rehObsTTpl(`{"op":"step_end","case":"hosts","branch":"start","slot":"main","epoch":1,"seq":1,"step":"old-hook","operation":"old-hook","cwd":"@PROJ@","exit":0,"listener":"none","hooks":[]}`),
		},
		"error: a step_begin with a null seq is refused": {
			prefix: []rehObsTWire{slotBegin},
			bad:    rehObsTTpl(`{"op":"step_begin","case":"hosts","branch":"start","slot":"main","seq":null,"step":"old-hook","operation":"old-hook","cwd":"@PROJ@"}`),
		},
		"error: an unknown member of a hook is refused": {
			prefix: []rehObsTWire{slotBegin, stepBegin},
			bad:    rehObsTTpl(stepEndHead + `{` + hook + `,"color":"red"}]}`),
		},
		"error: a repeated member of a hook is refused": {
			prefix: []rehObsTWire{slotBegin, stepBegin},
			bad:    rehObsTTpl(stepEndHead + `{"plugin":"legacy",` + hook + `}]}`),
		},
		"error: a hook exit of the wrong kind is refused": {
			prefix: []rehObsTWire{slotBegin, stepBegin},
			bad:    rehObsTTpl(stepEndHead + `{"plugin":"legacy","event":"SessionStart","matcher":null,"trigger":"startup","disabled":false,"dispatched":true,"form":"shell","exit":"0"}]}`),
		},
		"error: a value after the frame object is refused": {
			bad: rehObsTTpl(`{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":1` + slotBeginTail + `} 7`),
		},
		"error: a second object on the frame line is refused": {
			bad: rehObsTTpl(`{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":1` + slotBeginTail + `}` +
				`{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":1` + slotBeginTail + `}`),
		},
		// The array holds one otherwise valid slot_begin, so only the rule that a frame is one object refuses it.
		"error: a frame that is not an object is refused": {
			bad: rehObsTTpl(`[{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":1` + slotBeginTail + `}]`),
		},
		"error: an unknown fence operation is refused": {
			prefix: []rehObsTWire{slotBegin},
			bad:    rehObsTLit(`{"op":"slot_reset","case":"hosts","branch":"start","slot":"main"}`),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			in := rehObsTNewIntake(t)
			c := rehObsTDial(t, in.sock)
			in.admit(t, c, tt.prefix)
			// No prefix of these rows closes a record.
			in.expectPrefix(t, nil, nil)
			before := in.snapshot(t)
			type outcome struct {
				Reply, Rest string
				Closed      bool
				Gate        string
			}
			var got outcome
			got.Reply = c.ask(t, in.wire(t, tt.bad))
			got.Rest, got.Closed = c.drain(t)
			in.settle(t, c)
			if diff := gocmp.Diff(before, in.snapshot(t)); diff != "" {
				t.Errorf("the refused frame changed the observer's records or protocol state (-prefix +after):\n%s", diff)
			}
			gate := observePostJoinGate(in.obs, nil)
			got.Gate = rehObsTClass(gate)
			if diff := gocmp.Diff(outcome{Reply: rehObsTFenceReply, Closed: true, Gate: "fence"}, got); diff != "" {
				t.Errorf("malformed frame outcome mismatch (-want +got):\n%s\ngate error: %v", diff, gate)
			}
		})
	}
}

// TestObserverIntakeProducerRecords checks the producer records of one closed step, decoded strictly: the observer
// saw no child of the fence peer, so no operation or hook carries an invocation, the window keeps the step's reported
// claim and each hook's claim in frame order, each hook keeps its sent identity and ordinal inside its operation's
// span, and no effect claims a sync. The records carry no containment member at all, so none claims containment.
func TestObserverIntakeProducerRecords(t *testing.T) {
	rehObsTSocketParent(t)
	tests := map[string]struct {
		end  rehObsTWire
		want rehObsTStepWant
	}{
		"success: a step with a reported exit and three hooks records no invocation anywhere": {
			end:  rehObsTStepEnd("main", 1, "old-hook", "old-hook", `,"exit":0`, rehObsTThreeHooks),
			want: rehObsTStepWant{Slot: "main", Epoch: 1, Seq: 1, Step: "old-hook", Operation: "old-hook", Claim: privateClaim{Kind: "reported", Exit: new(uint64(0))}, Hooks: rehObsTThreeHookWants()},
		},
		"success: a step without hooks and without a reported wait records no invocation": {
			end:  rehObsTStepEnd("main", 1, "old-hook", "old-hook", "", ""),
			want: rehObsTStepWant{Slot: "main", Epoch: 1, Seq: 1, Step: "old-hook", Operation: "old-hook", Claim: privateClaim{Kind: "unknown"}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			in := rehObsTNewIntake(t)
			c := rehObsTDial(t, in.sock)
			in.admit(t, c, []rehObsTWire{rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook"), tt.end, rehObsTSlotEnd("main", 1)})
			in.settle(t, c)
			if gate := observePostJoinGate(in.obs, nil); gate != nil {
				t.Fatalf("post-join gate refused a closed transcript: %v", gate)
			}
			want := in.expectIngress([]rehObsTOpening{rehObsTHostsOpening("main", "main", 1)}, []rehObsTStepWant{tt.want})
			if diff := gocmp.Diff(want, in.ingress(t)); diff != "" {
				t.Errorf("producer records mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestObserverIntakeImages restores, as a row of its own, the loader-level check of the image stream: the image lines
// the real intake writes for a slot with two declared paths decode one by one through the verifier's own image record
// decoder and shape check, name the slot, and record each declared path as the regular file it is, with its
// permission bits and the digest of its bytes. Which phases repeat a path, and the content reference, are not compared.
func TestObserverIntakeImages(t *testing.T) {
	rehObsTSocketParent(t)
	type image struct {
		Role, Kind, SHA256 string
		Mode               uint64
	}
	tests := map[string]struct {
		frames []string
	}{
		"success: the image lines of a slot with two declared paths load through the verifier's image decoder": {
			frames: []string{"slot_begin 1 paths", "step_begin 1", "step_end 1", "slot_end 1"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			in := rehObsTNewIntake(t)
			hosts := []byte("127.0.0.1 localhost\n")
			rehEvTCreate(t, in.slotRoot, "hosts", hosts, 0o600)
			m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
			rehObsTPublish(t, in.migration(t), rehObsTJournalEarly, m, e, "keep-stopped", true, false)
			c := rehObsTDial(t, in.sock)
			for _, f := range tt.frames {
				if got := c.ask(t, in.frame(t, f)); got != "{\"ok\":true}\n" {
					t.Fatalf("frame %q answered %q", f, got)
				}
			}
			if gate := in.finish(c); gate != nil {
				t.Fatalf("post-join gate refused a closed transcript: %v", gate)
			}
			digest := func(data []byte) string {
				sum := sha256.Sum256(data)
				return hex.EncodeToString(sum[:])
			}
			want := []image{
				{Role: "hosts", Kind: "regular", SHA256: digest(hosts), Mode: 0o600},
				{Role: "manifest", Kind: "regular", SHA256: digest(m), Mode: 0o600},
			}
			lines := in.stream(t, privateImagesName)
			if len(lines) == 0 {
				t.Fatal("images.jsonl holds no line for a slot with two declared paths")
			}
			var got []image
			for _, line := range lines {
				rec, err := parsePrivateImageRecord([]byte(line))
				if err != nil {
					t.Fatalf("the verifier's image decoder refused %q: %v", line, err)
				}
				if err := validatePrivateImageShape(rec); err != nil {
					t.Fatalf("the verifier's image shape check refused %q: %v", line, err)
				}
				if rec.Key.Case != "hosts" || rec.Key.Branch != "start" || rec.Key.Slot != "main" {
					t.Fatalf("image line %q names another slot", line)
				}
				img := image{Role: rec.Role, Kind: rec.Image.Kind, Mode: rec.Image.Mode}
				if rec.Image.SHA256 != nil {
					img.SHA256 = *rec.Image.SHA256
				}
				if !slices.Contains(got, img) {
					got = append(got, img)
				}
			}
			slices.SortFunc(got, func(a, b image) int { return strings.Compare(a.Role, b.Role) })
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("distinct image records mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTStepFrames are the frames of one closed main-slot step with no listener.
func rehObsTStepFrames() []rehObsTWire {
	return []rehObsTWire{
		rehObsTSlotBegin("main", 1), rehObsTStepBegin("main", 1, "old-hook", "old-hook"),
		rehObsTStepEnd("main", 1, "old-hook", "old-hook", `,"exit":0`, ""), rehObsTSlotEnd("main", 1),
	}
}

// refusedEnd admits frames[:end], calls change when it is not nil, and sends frames[end], which must be refused with
// class and the connection closed with nothing more; the refused frame must leave the observer's records and protocol
// state exactly as the admitted prefix left them, and the gate must refuse with the same class. change is called
// again once the outcome is joined and before anything is compared, so that a row can require a precondition across
// the whole exchange; a change that is called twice must therefore be idempotent.
func (in *rehObsTIntake) refusedEnd(t *testing.T, c *rehObsTClient, frames []rehObsTWire, end int, class string, change func()) {
	t.Helper()
	in.admit(t, c, frames[:end])
	// The prefix opens a slot and begins a step: it has closed no record yet.
	in.expectPrefix(t, nil, nil)
	before := in.snapshot(t)
	if change != nil {
		change()
	}
	type outcome struct {
		Reply, Rest string
		Closed      bool
		Gate        string
	}
	var got outcome
	got.Reply = c.ask(t, in.wire(t, frames[end]))
	got.Rest, got.Closed = c.drain(t)
	in.settle(t, c)
	if change != nil {
		change()
	}
	if diff := gocmp.Diff(before, in.snapshot(t)); diff != "" {
		t.Errorf("the refused step_end left records or protocol state of its own (-prefix +after):\n%s", diff)
	}
	gate := observePostJoinGate(in.obs, nil)
	got.Gate = rehObsTClass(gate)
	if diff := gocmp.Diff(outcome{Reply: rehObsTRefusal(class), Closed: true, Gate: class}, got); diff != "" {
		t.Errorf("refused step_end outcome mismatch (-want +got):\n%s\ngate error: %v", diff, gate)
	}
}

// TestObserverIntakeState drives one closed step through the real intake and compares what the state assembly made of
// the slot home's migration root: the journal member of the state line and the effect lines. A history is recorded
// only from replay-validated bytes and under its own name; the observer claims no durability it did not observe, so no
// effect line is a sync. The journal record's ClaimFree and OwnerPresent and the kinds of the other effect lines are
// not stated by the ratified design and are not compared. A refused step_end leaves nothing of its own.
func TestObserverIntakeState(t *testing.T) {
	rehObsTSocketParent(t)
	type outcome struct {
		Journal *privateJournalRecord
		// Syncs is the number of effect lines that claim a sync.
		Syncs int
	}
	tests := map[string]struct {
		setup func(t *testing.T, in *rehObsTIntake) *privateJournalRecord
		// refused is the class of the step_end's refusal; empty when the step is admitted.
		refused string
	}{
		"success: an absent migration root records no journal and no sync": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord { return nil },
		},
		"success: an empty migration root records no journal": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				in.migration(t)
				return nil
			},
		},
		"success: a committed history is recorded from its validated bytes under its own name": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rec := rehObsTPublish(t, in.migration(t), rehObsTJournalEarly, m, e, "keep-stopped", true, false)
				return &rec
			},
		},
		"success: a committed start history keeps its name without a generation suffix": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				m, e := rehObsTJournal(t, rehObsTStartCommitted, rehEvTGenHostsStart)
				rec := rehObsTPublish(t, in.migration(t), rehObsTJournalEarly, m, e, "started", true, false)
				return &rec
			},
		},
		"success: the latest of two finished histories is recorded and a preparing entry is ignored": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				dir := in.migration(t)
				m, e := rehObsTJournal(t, rehObsTRolledBack, "")
				rehObsTPublish(t, dir, rehObsTJournalEarly, m, e, "keep-stopped", false, true)
				m2, e2 := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rec := rehObsTPublish(t, dir, rehObsTJournalLate, m2, e2, "keep-stopped", true, false)
				prep := filepath.Join(dir, ".preparing-20261202T140000.000000000Z")
				rehEvTMkdir(t, prep, 0o700)
				rehEvTCreate(t, prep, "manifest.json", []byte("not a manifest"), 0o000)
				return &rec
			},
		},
		"success: a manifest of exactly one mebibyte is read and replayed": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rec := rehObsTPublish(t, in.migration(t), rehObsTJournalEarly, rehObsTPadManifest(t, m, 1<<20), e, "keep-stopped", true, false)
				return &rec
			},
		},
		"error: a replay-valid manifest of one mebibyte and one byte is a journal refusal": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rehObsTPublish(t, in.migration(t), rehObsTJournalEarly, rehObsTPadManifest(t, m, 1<<20+1), e, "keep-stopped", true, false)
				return nil
			},
			refused: "journal",
		},
		"success: a migration root of exactly sixty-four entries is read": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				dir := in.migration(t)
				m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rec := rehObsTPublish(t, dir, rehObsTJournalEarly, m, e, "keep-stopped", true, false)
				rehObsTPreparing(t, dir, 63)
				return &rec
			},
		},
		"error: a migration root of sixty-five entries is a journal refusal": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				dir := in.migration(t)
				m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rehObsTPublish(t, dir, rehObsTJournalEarly, m, e, "keep-stopped", true, false)
				rehObsTPreparing(t, dir, 64)
				return nil
			},
			refused: "journal",
		},
		"error: a migration root that is a regular file is a path refusal, not an absent history": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				rehEvTCreate(t, filepath.Join(in.slotHome, ".claude", "model-gateway"), "migration", []byte("x\n"), 0o600)
				return nil
			},
			refused: "path",
		},
		"error: a published history whose manifest is a directory is a journal refusal": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				jDir := filepath.Join(in.migration(t), rehObsTJournalEarly)
				rehEvTMkdir(t, jDir, 0o700)
				rehEvTMkdir(t, filepath.Join(jDir, "manifest.json"), 0o700)
				_, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rehEvTCreate(t, jDir, "events.jsonl", e, 0o600)
				return nil
			},
			refused: "journal",
		},
		"error: an unreadable published events file is a journal refusal, not absent": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rehObsTPublish(t, in.migration(t), rehObsTJournalEarly, m, e, "keep-stopped", true, false)
				events := filepath.Join(in.migration(t), rehObsTJournalEarly, "events.jsonl")
				// The mode is restored at cleanup before the row's directories are removed.
				t.Cleanup(func() {
					if err := os.Chmod(events, 0o600); err != nil {
						t.Errorf("restore the events file's mode: %v", err)
					}
				})
				if err := os.Chmod(events, 0o000); err != nil {
					t.Fatalf("make the events file unreadable: %v", err)
				}
				f, err := os.Open(events)
				if err == nil {
					_ = f.Close()
				}
				if !errors.Is(err, unix.EACCES) {
					t.Fatalf("precondition: opening the mode-0 events file must fail with EACCES for this nonroot row, got %v", err)
				}
				return nil
			},
			refused: "journal",
		},
		"error: an older torn history before a later committed one is a journal refusal": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				dir := in.migration(t)
				m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rehObsTPublish(t, dir, rehObsTJournalEarly, m, append(slices.Clone(e), `{"seq":11,"action":"intent"`...), "", false, false)
				rehObsTPublish(t, dir, rehObsTJournalLate, m, e, "keep-stopped", true, false)
				return nil
			},
			refused: "journal",
		},
		"error: an older unfinished history before a later committed one is a journal refusal": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				dir := in.migration(t)
				m, e := rehObsTJournal(t, rehObsTForwardOpen, "")
				rehObsTPublish(t, dir, rehObsTJournalEarly, m, e, "", false, false)
				m2, e2 := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rehObsTPublish(t, dir, rehObsTJournalLate, m2, e2, "keep-stopped", true, false)
				return nil
			},
			refused: "journal",
		},
		"error: a latest history whose events do not replay is a journal refusal": {
			setup: func(t *testing.T, in *rehObsTIntake) *privateJournalRecord {
				m, e := rehObsTJournal(t, rehObsTKeepStoppedCommitted, "")
				rehObsTPublish(t, in.migration(t), rehObsTJournalEarly, m, rehObsTEditLine(e, 1, func(l string) string { return strings.Replace(l, `"seq":2`, `"seq":3`, 1) }), "", false, false)
				return nil
			},
			refused: "journal",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			in := rehObsTNewIntake(t)
			wantJournal := tt.setup(t, in)
			c := rehObsTDial(t, in.sock)
			if tt.refused != "" {
				in.refusedEnd(t, c, rehObsTStepFrames(), 2, tt.refused, nil)
				return
			}
			in.admit(t, c, rehObsTStepFrames())
			in.settle(t, c)
			if gate := observePostJoinGate(in.obs, nil); gate != nil {
				t.Fatalf("post-join gate refused an admitted step: %v", gate)
			}
			var got outcome
			states := in.stream(t, privateStatesName)
			if len(states) != 1 {
				t.Fatalf("states.jsonl holds %d lines, want 1: %q", len(states), states)
			}
			var st privateStateRecord
			rehObsTDecode(t, privateStatesName, states[0], &st)
			got.Journal = st.Journal
			if got.Journal != nil {
				got.Journal.ClaimFree, got.Journal.OwnerPresent = false, false
			}
			for _, line := range in.stream(t, privateEffectsName) {
				var eff privateEffectRecord
				rehObsTDecode(t, privateEffectsName, line, &eff)
				if eff.Kind == "sync" {
					got.Syncs++
				}
			}
			if diff := gocmp.Diff(outcome{Journal: wantJournal}, got); diff != "" {
				t.Errorf("state assembly outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestObserverIntakeSampling changes what procfs reports about the fence peer between its step_begin and its step_end,
// or lists a member procfs will not open, and requires the step_end to be refused as an identity refusal that leaves
// nothing of its own: a pinned process that changed is never relabelled, and a listed member is never dropped. The
// control runs through the same wrapper with nothing changed.
func TestObserverIntakeSampling(t *testing.T) {
	rehObsTSocketParent(t)
	tests := map[string]struct {
		what    string
		members string
		refused bool
	}{
		"success: an unchanged fence peer read through the wrapped operations passes": {
			what: "birth",
		},
		"error: a fence peer whose birth changed before its step_end is refused": {
			what:    "birth",
			refused: true,
		},
		"error: a fence peer whose executable changed before its step_end is refused": {
			what:    "exe",
			refused: true,
		},
		"error: a listed member that procfs will not open is refused, not dropped": {
			what:    "member",
			members: "\n" + strconv.Itoa(rehObsTUnreadablePID),
			refused: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ops := rehObsTSetSampledOps(t, tt.what)
			in := rehObsTNewIntake(t)
			if tt.members != "" {
				in.listMembers(t, tt.members)
			}
			c := rehObsTDial(t, in.sock)
			frames := rehObsTStepFrames()
			if !tt.refused {
				in.admit(t, c, frames)
				in.settle(t, c)
				if gate := observePostJoinGate(in.obs, nil); gate != nil {
					t.Errorf("post-join gate refused an unchanged peer: %v", gate)
				}
				return
			}
			drift := func() { ops.drift.Store(true) }
			if tt.what == "member" {
				drift = nil
			}
			in.refusedEnd(t, c, frames, 2, "identity", drift)
		})
	}
}

// listMembers writes the row's cgroup.procs: the test process, then the lines of more.
func (in *rehObsTIntake) listMembers(t *testing.T, more string) {
	t.Helper()
	procs := filepath.Join(in.cgDir, strings.TrimPrefix(in.self.Cgroup, "/"), "cgroup.procs")
	if err := os.WriteFile(procs, []byte(strconv.Itoa(os.Getpid())+more+"\n"), 0o600); err != nil {
		t.Fatalf("list the members: %v", err)
	}
}

// rehObsTHealthWorkerGen is the worker generation of every health document of the rows.
const rehObsTHealthWorkerGen = "0b5c6f1e-9a7d-4c21-b3e4-5f6a7b8c9d0e"

// rehObsTHealthBody is a health document with the rows' worker generation and the given supervisor generation.
func rehObsTHealthBody(supervisor string) string {
	return `{"ok":true,"generation":"` + rehObsTHealthWorkerGen + `","supervisorGeneration":"` + supervisor + `"}`
}

// rehObsTPIDRecord is one PID record a health row writes into the probed state directory.
type rehObsTPIDRecord struct {
	File string
	// PID is the process the record names; zero names the test process.
	PID        int
	Generation string
}

// rehObsTHistorySpec is one published journal of the probed state directory's migration root.
type rehObsTHistorySpec struct {
	Name string
	Kind rehObsTHistory
	Gen  string
}

// rehObsTWindowKey is the full key of a window as the sender names it: case, branch, slot and step.
type rehObsTWindowKey struct{ Case, Branch, Slot, Step string }

// The window keys of the health rows. They are the rehearsal sender's own keys, written here as literals.
var (
	rehObsTKeyMain        = rehObsTWindowKey{Case: "hosts", Branch: "start", Slot: "main", Step: "forward"}
	rehObsTKeyClone       = rehObsTWindowKey{Case: "hosts", Branch: "start", Slot: "forced-clone", Step: "forced-clone"}
	rehObsTKeyOther       = rehObsTWindowKey{Case: "neither", Branch: "start", Slot: "ctrl-foreign-generation", Step: "foreign-generation"}
	rehObsTKeyNeitherMain = rehObsTWindowKey{Case: "neither", Branch: "start", Slot: "main", Step: "forward"}
	// rehObsTKeyMissing is a legal key no schedule entry names: forced-clone runs only on the clone slot.
	rehObsTKeyMissing = rehObsTWindowKey{Case: "hosts", Branch: "start", Slot: "main", Step: "forced-clone"}
)

// rehObsTScheduleTable is the test's own literal table of the Go-listener windows the host's schedule authorizes and
// the policy of each, independently written from the sender's schedule; it is never built from the observer, a
// received frame, a listener label or a generation comparison. A key the table lacks is refused at schedule dispatch.
var rehObsTScheduleTable = map[rehObsTWindowKey]string{
	rehObsTKeyMain:        "ordinary",
	rehObsTKeyClone:       "ordinary",
	rehObsTKeyNeitherMain: "ordinary",
	rehObsTKeyOther:       "other-generation",
}

// rehObsTHealthCase is one Go-listener or unscheduled step of a health row.
type rehObsTHealthCase struct {
	// key is the step's window key; the zero value is rehObsTKeyMain.
	key rehObsTWindowKey
	// listener is the step_end's listener: "go" with a healthPort, or "none" with none.
	listener string
	// hint picks the healthPort of the step_end from the probed slot's server port and the clone's.
	hint    func(probedPort, clonePort uint16) uint16
	answer  string
	records []rehObsTPIDRecord
	// members are more cgroup.procs lines after the test process.
	members []int
	history []rehObsTHistorySpec
	// refused is the step_end's refusal class; empty when the step is admitted.
	refused   string
	wantDials func(probedPort, clonePort uint16) []uint16
	// wantEntry is the selected history's name in the admitted step's state line; empty for none.
	wantEntry string
	// wantHealth is true when the admitted step's state line holds a health sample and its owner.
	wantHealth bool
	// preserve requires the admitted step's selected history to be recorded exactly as published (still pending,
	// unpromoted, under its own name), no sync effect, no live member beside the test process, the published
	// manifest and events files unchanged, and both held by the observation as object files with their original bytes.
	preserve bool
	// owner, when not nil, is the identity the owner must have instead of the test process's.
	owner *privateProc
	// bracket, when not nil, runs right before the step_end is sent and again once the outcome was collected.
	bracket func()
}

// rehObsTHealthOutcome is what a health row compares: the replies, the gate, the dials the probe made and the requests
// each health server received, and for an admitted step what its state line says about the probe, the owner and the
// selected history.
type rehObsTHealthOutcome struct {
	Replies []string
	Gate    string
	Dials   []uint16
	// ProbedRequests and OtherRequests are the request logs of the probed slot's server and of the other server, kept
	// apart: a request the other server received is never counted as the probe of the prescribed port.
	ProbedRequests, OtherRequests []string
	Health                        *rehObsTHealthView
	Owners                        []*privateProc
	Entry                         string
	// State and Windows are compared only for an admitted Go-listener step: the state line's full key, phase and
	// listener, and every window line by its full key, step and epoch.
	State   *rehObsTStateView
	Windows []rehObsTGoWindowView
	// Journal, Syncs, Live, Sources and Objects are compared only when the case preserves its history. Sources are the
	// published history's manifest and events files after the call; Objects are the observation's object files named
	// by the digests of the history's original manifest and events bytes.
	Journal *privateJournalRecord
	Syncs   int
	Live    []uint64
	Sources []string
	Objects []string
}

// rehObsTGoWindowView is a window line of a Go-listener health row: its full key and the step and epoch it closed.
type rehObsTGoWindowView struct {
	Key   privateKey
	Step  string
	Epoch uint64
}

// rehObsTHealthView is the health sample of a state line, with the sampled owner compared whole.
type rehObsTHealthView struct {
	Port       uint64
	Generation string
	Owner      privateProc
}

// slotDirs returns the root and home of slot in the start branch of case kase, creating them with the home's state
// directory; the hosts main slot is the fixture's own.
func (in *rehObsTIntake) slotDirs(t *testing.T, kase, slot string) (root, home string) {
	t.Helper()
	if kase == "hosts" && slot == "main" {
		return in.slotRoot, in.slotHome
	}
	cycle := filepath.Join(in.stageDir, "slots", kase+"-start")
	root = filepath.Join(cycle, slot)
	home = filepath.Join(root, "home")
	for _, d := range []string{cycle, root, home, filepath.Join(home, ".claude"), filepath.Join(home, ".claude", "model-gateway")} {
		if _, err := os.Lstat(d); err == nil {
			continue
		}
		rehEvTMkdir(t, d, 0o700)
	}
	return root, home
}

// rehObsTPublishSpec publishes h into the migration root dir and returns the journal record the observer must write
// for it when it is selected, with the manifest and events bytes it published.
func rehObsTPublishSpec(t *testing.T, dir string, h rehObsTHistorySpec) (rec privateJournalRecord, manifest, events []byte) {
	t.Helper()
	m, e := rehObsTJournal(t, h.Kind, h.Gen)
	switch h.Kind {
	case rehObsTStartCommitted:
		rec = rehObsTPublish(t, dir, h.Name, m, e, "started", true, false)
	case rehObsTStartPending:
		rec = rehObsTPublish(t, dir, h.Name, m, e, "started", false, false)
		rec.Pending = new(h.Gen)
	case rehObsTRolledBack:
		rec = rehObsTPublish(t, dir, h.Name, m, e, "keep-stopped", false, true)
	case rehObsTForwardOpen:
		rec = rehObsTPublish(t, dir, h.Name, m, e, "started", false, false)
	default:
		rec = rehObsTPublish(t, dir, h.Name, m, e, "keep-stopped", true, false)
	}
	return rec, m, e
}

// rehObsTReadArtifact reads the artifact name below the row's own fixture root, descending from the borrowed
// directory descriptor root through every directory component of sub. Each component and name are opened relative to
// the previous directory without following a link, and name also without blocking, so a link or a FIFO in place of an
// artifact or of any directory on its way is never read through. root stays open and is never closed here. The
// opened node must be a regular file, and at most limit+1 bytes are read, limit being the byte count the row expects.
// Any failure is returned as a line naming it, which the row's comparison then reports as a missing artifact.
func rehObsTReadArtifact(root int, sub []string, name string, limit int) string {
	fd := root
	closeOwned := func() {
		if fd != root {
			_ = unix.Close(fd)
		}
	}
	for _, c := range sub {
		next, err := unix.Openat(fd, c, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		closeOwned()
		if err != nil {
			return fmt.Sprintf("unreadable: open %s: %v", c, err)
		}
		fd = next
	}
	afd, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	closeOwned()
	if err != nil {
		return fmt.Sprintf("unreadable: open %s: %v", name, err)
	}
	f := os.NewFile(uintptr(afd), name)
	defer func() { _ = f.Close() }()
	var st unix.Stat_t
	if err := unix.Fstat(afd, &st); err != nil {
		return fmt.Sprintf("unreadable: stat %s: %v", name, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Sprintf("not a regular file: %s has mode %#o", name, st.Mode)
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return fmt.Sprintf("unreadable: read %s: %v", name, err)
	}
	return string(data)
}

// rehObsTRunHealth runs one health case through the real intake with the observer's health dial replaced by a
// loopback dial that records the ports it is asked for, and compares its outcome. A refused step_end must leave the
// admitted prefix's records exactly as derived from it and the observer's records and protocol state exactly as the
// prefix left them: no state, owner, health, journal or object of its own; the host answers it once and closes. An
// admitted Go-listener step must leave exactly one window, the one its own frames close at epoch one, and its one
// state line must carry the literal listener go, the phase after and that window's full key.
func rehObsTRunHealth(t *testing.T, tt rehObsTHealthCase) {
	t.Helper()
	key := tt.key
	if key == (rehObsTWindowKey{}) {
		key = rehObsTKeyMain
	}
	if _, authorized := rehObsTScheduleTable[key]; tt.listener == "go" && !authorized && tt.refused != "fence" {
		t.Fatalf("fixture: the key %+v has no schedule entry, so a Go-listener step there must expect fence", key)
	}
	clone := key.Slot == "forced-clone"
	var dials rehObsTDialLog
	in := rehObsTNewIntake(t)
	dial := dials.dial
	in.dial.Store(&dial)
	probedPort, probedLog := rehObsTHealthServer(t, rehObsTAnswer(http.StatusOK, tt.answer))
	clonePort, cloneLog := rehObsTHealthServer(t, rehObsTAnswer(http.StatusOK, tt.answer))
	stepRoot, stepHome := in.slotDirs(t, key.Case, key.Slot)
	stateHome := stepHome
	var mainRoot, mainHome string
	if clone {
		mainRoot, mainHome = in.slotDirs(t, key.Case, "main")
		stateHome = mainHome
	}
	stateDir := filepath.Join(stateHome, ".claude", "model-gateway")
	for _, r := range tt.records {
		pid := r.PID
		if pid == 0 {
			pid = os.Getpid()
		}
		rehEvTCreate(t, stateDir, r.File, fmt.Appendf(nil, `{"pid":%d,"generation":"%s"}`+"\n", pid, r.Generation), 0o600)
	}
	if len(tt.members) > 0 {
		var more strings.Builder
		for _, pid := range tt.members {
			more.WriteString("\n" + strconv.Itoa(pid))
		}
		in.listMembers(t, more.String())
	}
	var selected *privateJournalRecord
	// The latest history's directory and the bytes it was published with, kept by the row before the call.
	var selectedDir string
	var selectedBytes []string
	if len(tt.history) > 0 {
		migration := filepath.Join(stateDir, "migration")
		rehEvTMkdir(t, migration, 0o700)
		for _, h := range tt.history {
			rec, m, e := rehObsTPublishSpec(t, migration, h)
			selected = &rec
			selectedDir = filepath.Join(migration, h.Name)
			selectedBytes = []string{string(m), string(e)}
		}
	}
	// A preserving row reads its artifacts after the call through the row's own fixture root, the directory that holds
	// the stage and the observation directories. The root is opened and kept before the step is sent, and the
	// components below it are derived now from the fixture's own paths, never from anything the observer wrote.
	rootFD := -1
	var sourceSub, objectsSub []string
	if tt.preserve {
		root := filepath.Dir(in.obsDir)
		if filepath.Dir(in.stageDir) != root || selectedDir == "" {
			t.Fatalf("fixture: the stage %s and the observation %s must share one root, and a preserving row needs a history", in.stageDir, in.obsDir)
		}
		components := func(path string) []string {
			rel, err := filepath.Rel(root, path)
			if err != nil || rel == "." || !filepath.IsLocal(rel) {
				t.Fatalf("fixture: %s is not a path below the fixture root %s (%q, %v)", path, root, rel, err)
			}
			return strings.Split(rel, string(filepath.Separator))
		}
		sourceSub = components(selectedDir)
		objectsSub = append(components(in.obsDir), "objects")
		fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("fixture: open the fixture root %s: %v", root, err)
		}
		t.Cleanup(func() { _ = unix.Close(fd) })
		rootFD = fd
	}
	// These frames name loopback ports chosen at run time; each is rendered here from its declared parts.
	slotBegin := func(slot, purpose, root, home string, epochPort uint16, others string) string {
		return `{"op":"slot_begin","case":"` + key.Case + `","branch":"` + key.Branch + `","slot":"` + slot + `","epoch":1,"purpose":"` + purpose +
			`","root":"` + root + `","home":"` + home + `","projectDir":"` + in.projDir + `","ports":[` + strconv.Itoa(int(epochPort)) + `,` + others + `],"paths":{}}` + "\n"
	}
	slotEnd := func(slot string) string {
		return `{"op":"slot_end","case":"` + key.Case + `","branch":"` + key.Branch + `","slot":"` + slot + `","epoch":1}` + "\n"
	}
	var frames []string
	if clone {
		frames = append(frames, slotBegin("main", "main", mainRoot, mainHome, probedPort, "1031,1032,1033"),
			slotBegin(key.Slot, "forced-old", stepRoot, stepHome, clonePort, "1041,1042,1043"))
	} else {
		purpose := "control"
		if key.Slot == "main" {
			purpose = "main"
		}
		frames = append(frames, slotBegin(key.Slot, purpose, stepRoot, stepHome, probedPort, "1031,1032,1033"))
	}
	listener := `"listener":"none"`
	var hint uint16
	if tt.listener == "go" {
		hint = tt.hint(probedPort, clonePort)
		listener = `"listener":"go","healthPort":` + strconv.Itoa(int(hint))
	}
	head := `{"case":"` + key.Case + `","branch":"` + key.Branch + `","slot":"` + key.Slot + `","seq":1,"step":"` + key.Step + `","operation":"migrate-start","cwd":"` + in.projDir + `"`
	frames = append(frames,
		`{"op":"step_begin",`+head[1:]+`}`+"\n",
		`{"op":"step_end",`+head[1:]+`,"exit":0,`+listener+`,"hooks":[]}`+"\n")
	end := len(frames) - 1
	frames = append(frames, slotEnd(key.Slot))
	if clone {
		frames = append(frames, slotEnd("main"))
	}

	c := rehObsTDial(t, in.sock)
	var got rehObsTHealthOutcome
	for _, f := range frames[:end] {
		reply := c.ask(t, f)
		got.Replies = append(got.Replies, reply)
		if reply != rehObsTOK {
			t.Fatalf("prefix frame %q answered %q; no further frame is sent", f, reply)
		}
	}
	// The prefix opens slots and begins a step: it has closed no record yet.
	in.expectPrefix(t, nil, nil)
	before := in.snapshot(t)
	if tt.bracket != nil {
		tt.bracket()
	}
	want := rehObsTHealthOutcome{Dials: tt.wantDials(probedPort, clonePort), Replies: slices.Repeat([]string{rehObsTOK}, end)}
	if len(want.Dials) == 1 {
		want.ProbedRequests = []string{"GET /healthz"}
	}
	if tt.refused != "" {
		got.Replies = append(got.Replies, c.ask(t, frames[end]))
		rest, closed := c.drain(t)
		in.settle(t, c)
		if diff := gocmp.Diff(before, in.snapshot(t)); diff != "" {
			t.Errorf("the refused step_end left records or protocol state of its own (-prefix +after):\n%s", diff)
		}
		if rest != "" || !closed {
			t.Errorf("after the refusal the connection held %q and closed=%t, want no bytes and a close by the host", rest, closed)
		}
		want.Replies = append(want.Replies, rehObsTRefusal(tt.refused))
		want.Gate = tt.refused
	} else {
		for _, f := range frames[end:] {
			reply := c.ask(t, f)
			got.Replies = append(got.Replies, reply)
			if reply != rehObsTOK {
				t.Fatalf("frame %q answered %q; no further frame is sent", f, reply)
			}
		}
		in.settle(t, c)
		want.Replies = slices.Repeat([]string{rehObsTOK}, len(frames))
		states := in.stream(t, privateStatesName)
		if len(states) != 1 {
			t.Fatalf("states.jsonl holds %d lines, want 1: %q", len(states), states)
		}
		var st privateStateRecord
		rehObsTDecode(t, privateStatesName, states[0], &st)
		if st.Health != nil {
			got.Health = &rehObsTHealthView{Port: st.Health.Port, Generation: st.Health.Generation, Owner: st.Health.Owner}
		}
		got.Owners = []*privateProc{st.Owner, st.Primary, st.ListenerOwner}
		if st.Journal != nil {
			got.Entry = st.Journal.Entry
		}
		want.Owners = []*privateProc{nil, nil, nil}
		want.Entry = tt.wantEntry
		if tt.wantHealth {
			owner := privateProc{PID: uint64(os.Getpid()), Birth: in.self.Birth, Exec: in.self.Image}
			if tt.owner != nil {
				owner = *tt.owner
			}
			owner.Generation = new(rehEvTGenHostsStart)
			want.Health = &rehObsTHealthView{Port: uint64(hint), Generation: rehEvTGenHostsStart, Owner: owner}
			want.Owners = []*privateProc{&owner, &owner, &owner}
		}
		if tt.listener == "go" {
			// The designated window is derived from the row's own key and frames: one step, seq 1, in a slot opened
			// at epoch 1. The state is joined to a window by its full key; it carries no epoch of its own.
			stepKey := privateKey{Case: key.Case, Branch: key.Branch, Seq: 1, Slot: key.Slot}
			want.Windows = []rehObsTGoWindowView{{Key: stepKey, Step: key.Step, Epoch: 1}}
			want.State = &rehObsTStateView{Key: stepKey, Phase: "after", Listener: "go", OfWindow: true}
			windowKeys := map[privateKey]bool{}
			for _, line := range in.stream(t, "windows.jsonl") {
				var w privateWindowRecord
				rehObsTDecode(t, "windows.jsonl", line, &w)
				k := privateKey{Case: w.Case, Branch: w.Branch, Seq: w.Seq, Slot: w.Slot}
				windowKeys[k] = true
				got.Windows = append(got.Windows, rehObsTGoWindowView{Key: k, Step: w.Step, Epoch: w.Epoch})
			}
			got.State = &rehObsTStateView{Key: st.Key, Phase: st.Phase, Listener: st.Listener, OfWindow: windowKeys[st.Key]}
		}
		if tt.preserve {
			got.Journal = st.Journal
			if got.Journal != nil {
				got.Journal.ClaimFree, got.Journal.OwnerPresent = false, false
			}
			for _, line := range in.stream(t, privateEffectsName) {
				var eff privateEffectRecord
				rehObsTDecode(t, privateEffectsName, line, &eff)
				if eff.Kind == "sync" {
					got.Syncs++
				}
			}
			for _, p := range st.Live {
				got.Live = append(got.Live, p.PID)
			}
			want.Journal = selected
			want.Live = []uint64{uint64(os.Getpid())}
			// The published history is still the bytes it was published with, and the observation holds each of
			// them as a regular object file, not a link, named by the digest of those original bytes.
			for i, name := range []string{"manifest.json", "events.jsonl"} {
				b := selectedBytes[i]
				sum := sha256.Sum256([]byte(b))
				got.Sources = append(got.Sources, rehObsTReadArtifact(rootFD, sourceSub, name, len(b)))
				got.Objects = append(got.Objects, rehObsTReadArtifact(rootFD, objectsSub, hex.EncodeToString(sum[:]), len(b)))
			}
			want.Sources, want.Objects = selectedBytes, selectedBytes
		}
	}
	if tt.bracket != nil {
		tt.bracket()
	}
	got.Gate = rehObsTClass(observePostJoinGate(in.obs, nil))
	got.Dials = dials.dialed()
	got.ProbedRequests, got.OtherRequests = probedLog(), cloneLog()
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("health path outcome mismatch (-want +got):\n%s", diff)
	}
}

// TestObserverIntakeHealth drives one step through the real intake. A step_end that names the Go listener is looked
// up by its full window key in the host's closed schedule: a key the schedule lacks is a fence refusal before any
// probe. At an authorized key the probed slot is the step's own slot, or the bound main slot for a forced-old clone;
// exactly one connection to the frame's healthPort is opened and exactly one "GET /healthz" is sent; the owner is the
// one live process a PID record names with exactly the probed supervisor generation. At an ordinary key the selected
// history must be a replay-validated committed start of exactly that generation; at the one other-generation key it
// must be a replay-validated open start of another generation, recorded as it is. Anything else is a journal refusal.
// A window that names no listener is not compared, probed or sampled.
func TestObserverIntakeHealth(t *testing.T) {
	rehObsTSocketParent(t)
	good := rehObsTHealthBody(rehEvTGenHostsStart)
	owner := []rehObsTPIDRecord{{File: "guardian.pid.json", Generation: rehEvTGenHostsStart}}
	start := []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTStartCommitted, Gen: rehEvTGenHostsStart}}
	// openOther is an open start of another generation than the probed one.
	openOther := []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTStartPending, Gen: rehEvTGenHostsStartAgain}}
	probedHint := func(p, _ uint16) uint16 { return p }
	probedDial := func(p, _ uint16) []uint16 { return []uint16{p} }
	noDial := func(_, _ uint16) []uint16 { return nil }
	tests := map[string]rehObsTHealthCase{
		"success: a main-slot step probes its prescribed port once and names the owner by the supervisor generation": {
			listener: "go", hint: probedHint, answer: good, records: owner, history: start,
			wantDials: probedDial, wantEntry: rehObsTJournalEarly, wantHealth: true,
		},
		"success: a forced-old clone step probes the bound main slot's port and never its own": {
			key: rehObsTKeyClone, listener: "go", hint: probedHint, answer: good, records: owner, history: start,
			wantDials: probedDial, wantEntry: rehObsTJournalEarly, wantHealth: true,
		},
		"success: a started history beside the probed listener keeps its own name without the probed generation": {
			listener: "go", hint: probedHint, answer: good, records: owner, history: start,
			wantDials: probedDial, wantEntry: rehObsTJournalEarly, wantHealth: true,
		},
		"success: an unscheduled window is not compared, probed or sampled although its committed start names another generation": {
			listener: "none", answer: good, records: owner,
			history:   []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTStartCommitted, Gen: rehEvTGenHostsStartAgain}},
			wantDials: noDial, wantEntry: rehObsTJournalEarly,
		},
		"success: special key preserves unequal open start": {
			key: rehObsTKeyOther, listener: "go", hint: probedHint, answer: good, records: owner, history: openOther,
			wantDials: probedDial, wantEntry: rehObsTJournalEarly, wantHealth: true, preserve: true,
		},
		"error: a forced-old clone step whose healthPort is its own slot's port is a health refusal with no dial": {
			key: rehObsTKeyClone, listener: "go", hint: func(_, c uint16) uint16 { return c }, answer: good, records: owner, history: start,
			refused: "health", wantDials: noDial,
		},
		"error: an invalid supervisor generation beside a valid worker generation is a health refusal": {
			listener: "go", hint: probedHint, answer: rehObsTHealthBody("not-a-generation"),
			records: []rehObsTPIDRecord{{File: "guardian.pid.json", Generation: rehObsTHealthWorkerGen}}, history: start,
			refused: "health", wantDials: probedDial,
		},
		"error: no PID record with the probed generation is an identity refusal with no fallback to a live process": {
			listener: "go", hint: probedHint, answer: good,
			records: []rehObsTPIDRecord{{File: "guardian.pid.json", Generation: rehEvTGenHostsStartAgain}}, history: start,
			refused: "identity", wantDials: probedDial,
		},
		"error: a PID record with an empty generation names no owner": {
			listener: "go", hint: probedHint, answer: good,
			records: []rehObsTPIDRecord{{File: "guardian.pid.json", Generation: ""}}, history: start,
			refused: "identity", wantDials: probedDial,
		},
		"error: a scheduled window whose committed start names another generation is a journal refusal": {
			listener: "go", hint: probedHint, answer: good, records: owner,
			history: []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTStartCommitted, Gen: rehEvTGenHostsStartAgain}},
			refused: "journal", wantDials: probedDial,
		},
		"error: a scheduled window with no migration history is a journal refusal": {
			listener: "go", hint: probedHint, answer: good, records: owner,
			refused: "journal", wantDials: probedDial,
		},
		"error: a scheduled window whose latest history is a committed keep-stopped is a journal refusal": {
			listener: "go", hint: probedHint, answer: good, records: owner,
			history: []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTKeepStoppedCommitted}},
			refused: "journal", wantDials: probedDial,
		},
		"error: a scheduled window whose latest history is rolled back is a journal refusal": {
			listener: "go", hint: probedHint, answer: good, records: owner,
			history: []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTRolledBack}},
			refused: "journal", wantDials: probedDial,
		},
		"error: a scheduled window whose latest start is still pending with the probed generation is a journal refusal": {
			listener: "go", hint: probedHint, answer: good, records: owner,
			history: []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTStartPending, Gen: rehEvTGenHostsStart}},
			refused: "journal", wantDials: probedDial,
		},
		"error: an older committed start with the probed generation does not stand in for a later keep-stopped history": {
			listener: "go", hint: probedHint, answer: good, records: owner,
			history: []rehObsTHistorySpec{
				{Name: rehObsTJournalEarly, Kind: rehObsTStartCommitted, Gen: rehEvTGenHostsStart},
				{Name: rehObsTJournalLate, Kind: rehObsTKeepStoppedCommitted},
			},
			refused: "journal", wantDials: probedDial,
		},
		"error: special key refuses an equal open start": {
			key: rehObsTKeyOther, listener: "go", hint: probedHint, answer: good, records: owner,
			history: []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTStartPending, Gen: rehEvTGenHostsStart}},
			refused: "journal", wantDials: probedDial,
		},
		"error: ordinary key refuses the same unequal open start": {
			key: rehObsTKeyNeitherMain, listener: "go", hint: probedHint, answer: good, records: owner, history: openOther,
			refused: "journal", wantDials: probedDial,
		},
		"error: missing schedule key refuses an otherwise valid Go claim": {
			key: rehObsTKeyMissing, listener: "go", hint: probedHint, answer: good, records: owner, history: start,
			refused: "fence", wantDials: noDial,
		},
		"error: special key refuses an unequal committed start": {
			key: rehObsTKeyOther, listener: "go", hint: probedHint, answer: good, records: owner,
			history: []rehObsTHistorySpec{{Name: rehObsTJournalEarly, Kind: rehObsTStartCommitted, Gen: rehEvTGenHostsStartAgain}},
			refused: "journal", wantDials: probedDial,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { rehObsTRunHealth(t, tt) })
	}
}

func rehObsTNewIntake(t *testing.T) *rehObsTIntake {
	t.Helper()
	return rehObsTNewIntakeBound(t, func(self observerPeer) string { return self.Cgroup })
}

// rehObsTMigration creates the slot home's migration root and returns its path.
func (in *rehObsTIntake) migration(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(in.slotHome, ".claude", "model-gateway", "migration")
	if _, err := os.Lstat(dir); err == nil {
		return dir
	}
	rehEvTMkdir(t, dir, 0o700)
	return dir
}

// rehObsTPublish creates one published journal named name in the migration root dir and returns the journal record
// the observer must write for it when it is the selected history with no listener: the exact bytes, their digests and
// sizes, the journal directory's own device and inode, and the replay's flags, with no suffix on the name. ClaimFree
// and OwnerPresent are left zero: the ratified design does not state them, so the rows compare the record without them.
func rehObsTPublish(t *testing.T, dir, name string, manifest, events []byte, endState string, committed, rolledBack bool) privateJournalRecord {
	t.Helper()
	jDir := filepath.Join(dir, name)
	rehEvTMkdir(t, jDir, 0o700)
	rehEvTCreate(t, jDir, "manifest.json", manifest, 0o600)
	rehEvTCreate(t, jDir, "events.jsonl", events, 0o600)
	var st unix.Stat_t
	if err := unix.Stat(jDir, &st); err != nil {
		t.Fatalf("stat %s: %v", jDir, err)
	}
	ref := func(kind string, data []byte) privateObjectRef {
		sum := sha256.Sum256(data)
		return privateObjectRef{Kind: kind, Digest: hex.EncodeToString(sum[:]), Size: uint64(len(data))}
	}
	return privateJournalRecord{
		Root:       privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino},
		Entry:      name,
		Manifest:   ref("manifest", manifest),
		Events:     ref("events", events),
		EventCount: uint64(bytes.Count(events, []byte{'\n'})),
		EndState:   endState,
		Committed:  committed,
		RolledBack: rolledBack,
	}
}

// rehObsTPadManifest returns manifest with its oldCLI path lengthened so that the manifest is exactly size bytes. The
// manifest stays canonical and replay-valid: oldCLI is only checked to be absolute.
func rehObsTPadManifest(t *testing.T, manifest []byte, size int) []byte {
	t.Helper()
	const key = `"oldCLI":"`
	at := bytes.Index(manifest, []byte(key))
	if at < 0 {
		t.Fatalf("manifest has no oldCLI member: %q", manifest)
	}
	start := at + len(key)
	end := start + bytes.IndexByte(manifest[start:], '"')
	grow := size - len(manifest)
	if grow < 0 {
		t.Fatalf("manifest of %d bytes is already larger than %d", len(manifest), size)
	}
	out := slices.Concat(manifest[:start], []byte("/"+strings.Repeat("o", end-start-1+grow)), manifest[end:])
	if len(out) != size {
		t.Fatalf("padded manifest is %d bytes, want %d", len(out), size)
	}
	return out
}

// rehObsTPreparing creates n preparing entries in the migration root dir; the observer lists them but never reads them.
func rehObsTPreparing(t *testing.T, dir string, n int) {
	t.Helper()
	for i := range n {
		rehEvTMkdir(t, filepath.Join(dir, fmt.Sprintf(".preparing-20261202T14%04d.000000000Z", i)), 0o700)
	}
}

// rehObsTUnreadablePID is a PID the rows list in cgroup.procs whose procfs directory the wrapped operations refuse to
// open; it is above any default pid_max, so no live process of the venue is named by it.
const rehObsTUnreadablePID = 4194304 + 7

// rehObsTSampledOps wraps the observer's own procfs operations for one row: once drift is set, the test process's
// stat file reports another birth (birth) or its executable entry another inode (exe); the unreadable PID never opens;
// and in mode "member-exe" the executable entry of the process exePID is reported with another inode from the start,
// while the executable it opens stays the real one.
type rehObsTSampledOps struct {
	base   procReadOps
	what   string
	drift  atomic.Bool
	exePID atomic.Int64
	mu     sync.Mutex
	pids   map[int]int
}

func rehObsTSetSampledOps(t *testing.T, what string) *rehObsTSampledOps {
	t.Helper()
	rehObsTInstall(t, "observerProcOps")
	w := &rehObsTSampledOps{base: observerProcOps, what: what, pids: map[int]int{}}
	old := observerProcOps
	observerProcOps = procReadOps{
		Open: func(pid int) (int, error) {
			if pid == rehObsTUnreadablePID {
				return -1, unix.EACCES
			}
			fd, err := w.base.Open(pid)
			if err == nil {
				w.mu.Lock()
				w.pids[fd] = pid
				w.mu.Unlock()
			}
			return fd, err
		},
		ReadAt: func(dirfd int, name string) ([]byte, error) {
			data, err := w.base.ReadAt(dirfd, name)
			if err == nil && name == "stat" && w.what == "birth" && w.drift.Load() && w.pid(dirfd) == os.Getpid() {
				// The server goroutine reads this, so a stat that cannot be edited is reported, not fatal here.
				end := bytes.LastIndexByte(data, ')')
				fields := strings.Fields(string(data[end+1:]))
				if end < 0 || len(fields) < 20 {
					t.Errorf("malformed stat %q", data)
					return data, nil
				}
				birth, perr := strconv.ParseUint(fields[19], 10, 64)
				if perr != nil {
					t.Errorf("parse birth of %q: %v", data, perr)
					return data, nil
				}
				fields[19] = strconv.FormatUint(birth+1, 10)
				return []byte(string(data[:end+1]) + " " + strings.Join(fields, " ") + "\n"), nil
			}
			return data, err
		},
		StatAt: func(dirfd int, name string) (privateNodeID, error) {
			id, err := w.base.StatAt(dirfd, name)
			if err == nil && name == "exe" && w.what == "exe" && w.drift.Load() && w.pid(dirfd) == os.Getpid() {
				return privateNodeID{Dev: id.Dev, Ino: id.Ino + 1}, nil
			}
			if err == nil && name == "exe" && w.what == "member-exe" && w.pid(dirfd) == int(w.exePID.Load()) && w.exePID.Load() != 0 {
				return rehObsTOtherNode(id), nil
			}
			return id, err
		},
		Close: func(fd int) error {
			w.mu.Lock()
			delete(w.pids, fd)
			w.mu.Unlock()
			return w.base.Close(fd)
		},
	}
	rehObsTRestore(t, "observerProcOps", func() { observerProcOps = old })
	return w
}

// rehObsTOtherNode is the node the "member-exe" wrapper reports in place of id: same device, the next inode.
func rehObsTOtherNode(id privateNodeID) privateNodeID {
	return privateNodeID{Dev: id.Dev, Ino: id.Ino + 1}
}

func (w *rehObsTSampledOps) pid(fd int) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pids[fd]
}
