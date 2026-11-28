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

package migrate

import (
	"bytes"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"
)

// JournalState describes the replayed prefix without performing recovery.
type JournalState struct {
	Phase, EndState, ProjectDir, PendingOp string
	PendingItem                            uint64
	ValidBytes                             int
	Torn                                   bool
}

// Phases of a replayed journal. A journal starts forward; the first reversal
// intent switches it to rollback for good; only a matched terminal result makes
// it committed or rolled back.
const (
	phaseForward    = "forward"
	phaseCommitted  = "committed"
	phaseRollback   = "rollback"
	phaseRolledBack = "rolled-back"
)

// End states a manifest may select.
const (
	endStateStart       = "start"
	endStateKeepStopped = "keep-stopped"
)

// Item roles, in the order their effects are applied.
const (
	roleStable     = "stable"
	roleLauncher   = "launcher"
	roleUpdater    = "updater"
	roleBreadcrumb = "breadcrumb"
	roleSettings   = "settings"
	roleMarker     = "marker"
)

// Image kinds.
const (
	kindAbsent  = "absent"
	kindRegular = "regular"
)

// Event actions.
const (
	actionIntent = "intent"
	actionDone   = "done"
)

// Event operations.
const (
	opInstall     = "install"
	opPublish     = "publish"
	opSettings    = "settings"
	opMarker      = "marker"
	opStart       = "start"
	opStop        = "stop"
	opRestore     = "restore"
	opCommit      = "commit"
	opRolledBack  = "rolled-back"
	opReverse     = "reverse"
	opReverseAuto = "reverse-auto"
	opSkip        = "skip"
	opConflict    = "conflict"
	opSuperseded  = "superseded"
	opPreserved   = "preserved"
)

// roleRank orders the roles by effect: the stable binary is installed first,
// then the launcher, the updater and an optional breadcrumb are published, then
// the settings files are edited, and the stop marker comes last.
var roleRank = map[string]int{
	roleStable:     0,
	roleLauncher:   1,
	roleUpdater:    2,
	roleBreadcrumb: 3,
	roleSettings:   4,
	roleMarker:     5,
}

// roleOp is the forward operation that applies an item of each role.
var roleOp = map[string]string{
	roleStable:     opInstall,
	roleLauncher:   opPublish,
	roleUpdater:    opPublish,
	roleBreadcrumb: opPublish,
	roleSettings:   opSettings,
	roleMarker:     opMarker,
}

// journalImage is the recorded state of one destination: absent, or a regular
// file with its permission bits and SHA-256 digest.
type journalImage struct {
	Kind   string  `json:"kind"`
	Mode   uint32  `json:"mode"`
	SHA256 *string `json:"sha256"`
}

// journalAlias is a further enumerated settings entry that reaches the same
// resolved destination as its item.
type journalAlias struct {
	Path string  `json:"path"`
	Link *string `json:"link"`
}

// journalItem is one logical destination of the migration.
type journalItem struct {
	ID        uint64         `json:"id"`
	Role      string         `json:"role"`
	Path      string         `json:"path"`
	Target    string         `json:"target"`
	Link      *string        `json:"link"`
	Aliases   []journalAlias `json:"aliases"`
	LinkGroup uint64         `json:"linkGroup"`
	Before    journalImage   `json:"before"`
	After     journalImage   `json:"after"`
}

// journalManifest is the content of manifest.json. The field order of every
// record type here is the order of the journal encoding.
type journalManifest struct {
	Schema     int64         `json:"schema"`
	EndState   string        `json:"endState"`
	OldCLI     string        `json:"oldCLI"`
	ProjectDir string        `json:"projectDir"`
	Items      []journalItem `json:"items"`
}

// journalEvent is one line of events.jsonl.
type journalEvent struct {
	Seq        uint64  `json:"seq"`
	Action     string  `json:"action"`
	Op         string  `json:"op"`
	Item       uint64  `json:"item"`
	Pre        *string `json:"pre"`
	Post       *string `json:"post"`
	Generation *string `json:"generation"`
}

// decodeCanonical decodes one journal record and requires data to be exactly
// the bytes the journal writer produces for it. Unknown and duplicate members
// and invalid UTF-8 are rejected while decoding; re-encoding the decoded record
// with the same encoder and comparing it with data byte for byte then rejects
// members out of the fixed order, insignificant whitespace, an omitted member,
// a null where a value is required, and any other spelling of the same value.
func decodeCanonical(data []byte, v any) error {
	if err := json.Unmarshal(data, v, json.RejectUnknownMembers(true)); err != nil {
		return err
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if !bytes.Equal(canonical, data) {
		return errors.New("not in the canonical compact encoding")
	}
	return nil
}

// InspectJournal validates the manifest and complete events preceding a possible torn tail.
//
// The whole manifest is checked first: its canonical encoding with one final LF,
// the schema, the end state, the legacy CLI and project paths, and the invariants
// of every item descriptor. Among them, every entry path and alias, and the link
// text of a settings entry or alias, must be able to name a regular file, so a
// spelling that ends in a separator or a dot or dot-dot component is invalid;
// entries are compared after dropping only repeated separators and single-dot
// components, never by collapsing a dot-dot across an unresolved component,
// while resolved targets must be unique as recorded and must not be the file
// system root, and a target below another target is refused when both are
// regular files at the same point of the migration. The stable executable is
// either an unchanged trusted executable, keeping its digest and mode with no
// group or other write bit, or is installed with mode 0755. Every LF-terminated
// event line is then decoded in its canonical encoding and replayed in
// sequence against the manifest's item order, roles and images, the journaled
// start generation and the outstanding intent. A restore
// intent must admit an exact, preserved or conflict receipt, and one that only a
// conflict can complete must end in that conflict, not in a supersession.
// Bytes after the last LF are an unacknowledged torn tail: they are not parsed,
// ValidBytes ends at that LF and Torn is set, which is not an error by itself.
// Any invalid complete evidence returns the zero state and an error. Neither
// slice is modified, and nothing outside the two slices is consulted.
func InspectJournal(manifest, events []byte) (JournalState, error) {
	m, err := parseManifest(manifest)
	if err != nil {
		return JournalState{}, fmt.Errorf("migration journal manifest: %w", err)
	}
	r := newJournalReplay(m)
	valid := bytes.LastIndexByte(events, '\n') + 1
	var seq uint64
	for line := range bytes.Lines(events[:valid]) {
		seq++
		e, err := parseEvent(line[:len(line)-1], seq)
		if err == nil {
			err = r.apply(e)
		}
		if err != nil {
			return JournalState{}, fmt.Errorf("migration journal event %d: %w", seq, err)
		}
	}
	state := JournalState{
		Phase:      r.phase,
		EndState:   m.EndState,
		ProjectDir: m.ProjectDir,
		ValidBytes: valid,
		Torn:       valid < len(events),
	}
	if n := len(r.open); n > 0 {
		state.PendingOp, state.PendingItem = r.open[n-1].Op, r.open[n-1].Item
	}
	return state, nil
}

// parseManifest decodes manifest.json and checks every descriptor invariant.
func parseManifest(data []byte) (*journalManifest, error) {
	body, ok := bytes.CutSuffix(data, []byte{'\n'})
	if !ok {
		return nil, errors.New("does not end in an LF")
	}
	m := new(journalManifest)
	if err := decodeCanonical(body, m); err != nil {
		return nil, err
	}
	if m.Schema != 1 {
		return nil, fmt.Errorf("unknown schema %d", m.Schema)
	}
	if m.EndState != endStateStart && m.EndState != endStateKeepStopped {
		return nil, fmt.Errorf("unknown end state %q", m.EndState)
	}
	if err := checkAbsolute("oldCLI", m.OldCLI); err != nil {
		return nil, err
	}
	if err := checkClean("projectDir", m.ProjectDir); err != nil {
		return nil, err
	}
	if err := checkItems(m); err != nil {
		return nil, err
	}
	return m, nil
}

// checkItems checks the item list: unique nonzero ids, the effect order of the
// roles with exactly one stable binary, launcher, updater and stop marker, at
// most one breadcrumb and the settings files in lexicographic path order, the
// descriptor invariants of each item, one logical item per resolved destination,
// entry paths that occur once and never name another item's destination, and
// link groups numbered by their first member whose members share that member's
// preimage, since they are one file before the migration.
func checkItems(m *journalManifest) error {
	ids := make(map[uint64]bool, len(m.Items))
	// entries and targets map an entry path, spelled as by entryKey, and a
	// resolved destination to the index of the item that records it.
	entries := make(map[string]int)
	targets := make(map[string]int, len(m.Items))
	count := make(map[string]int, len(roleRank))
	var groups []journalImage // the first member's preimage, by group number - 1
	prev := -1
	var prevSettings string
	for i := range m.Items {
		it := &m.Items[i]
		if it.ID == 0 || ids[it.ID] {
			return fmt.Errorf("item %d: id %d is zero or repeated", i+1, it.ID)
		}
		ids[it.ID] = true
		rank, ok := roleRank[it.Role]
		if !ok {
			return fmt.Errorf("item %d: unknown role %q", it.ID, it.Role)
		}
		if rank < prev || (rank == prev && it.Role != roleSettings) {
			return fmt.Errorf("item %d: role %q is out of the effect order", it.ID, it.Role)
		}
		if it.Role == roleSettings {
			if prev == rank && it.Path <= prevSettings {
				return fmt.Errorf("item %d: settings files are not in lexicographic path order", it.ID)
			}
			prevSettings = it.Path
		}
		prev = rank
		count[it.Role]++
		if err := checkItem(m.EndState, it); err != nil {
			return fmt.Errorf("item %d: %w", it.ID, err)
		}
		if _, ok := targets[it.Target]; ok {
			return fmt.Errorf("item %d: another item has the same target", it.ID)
		}
		targets[it.Target] = i
		paths := []string{it.Path}
		for _, a := range it.Aliases {
			paths = append(paths, a.Path)
		}
		for _, p := range paths {
			p = entryKey(p)
			if _, ok := entries[p]; ok {
				return fmt.Errorf("item %d: an entry path is recorded twice", it.ID)
			}
			entries[p] = i
		}
		switch g := it.LinkGroup; {
		case g == 0:
		case g == uint64(len(groups))+1:
			groups = append(groups, it.Before)
		case g > uint64(len(groups)):
			return fmt.Errorf("item %d: link group %d is not numbered by its first member", it.ID, g)
		case !sameImage(it.Before, groups[g-1]):
			return fmt.Errorf("item %d: preimage differs from the first member of link group %d", it.ID, g)
		}
	}
	for _, role := range []string{roleStable, roleLauncher, roleUpdater, roleMarker} {
		if count[role] != 1 {
			return fmt.Errorf("%d items of role %q, want exactly one", count[role], role)
		}
	}
	// An entry of one item that is another item's resolved destination would
	// let two logical items change one file.
	for p, i := range entries {
		if j, ok := targets[p]; ok && j != i {
			return fmt.Errorf("item %d: an entry path is the target of item %d", m.Items[i].ID, m.Items[j].ID)
		}
	}
	return checkNestedTargets(m.Items)
}

// checkNestedTargets rejects a resolved target below another item's target
// when both are regular files at one point of the migration, which no file
// system allows. Effects are applied in item order and undone in reverse, so
// for items i before j the images that coexist are both preimages, both
// postimages, and i's postimage with j's preimage. Only the recorded paths are
// compared.
func checkNestedTargets(items []journalItem) error {
	for i := range items {
		for j := range items {
			outer, inner := &items[i], &items[j]
			if i == j || !strings.HasPrefix(inner.Target, outer.Target+"/") {
				continue
			}
			first, second := outer, inner
			if j < i {
				first, second = inner, outer
			}
			regular := func(a, b journalImage) bool { return a.Kind == kindRegular && b.Kind == kindRegular }
			if regular(first.Before, second.Before) || regular(first.After, second.After) || regular(first.After, second.Before) {
				return fmt.Errorf("item %d: target is below the target of item %d, which is a regular file at the same point", inner.ID, outer.ID)
			}
		}
	}
	return nil
}

// publishedMode is the mode of a published launcher, updater or breadcrumb and
// of a stop marker the migration creates.
const publishedMode = 0o600

// stableMode is the mode of a newly installed stable executable: the installer
// stages it explicitly 0755 and renames it over the current one. An install of
// equal bytes whose version is verified is a no-op that keeps the prior inode
// and mode.
const stableMode = 0o755

// untrustedWrite holds the group and other write bits; the installer refuses
// an executable with either of them, also when the install is a no-op.
const untrustedWrite = 0o022

// checkItem checks one descriptor: absolute entry paths that can name a regular
// file and a clean absolute target, a link, aliases and a link group only on a settings entry, settings
// entries of the enumerated shape, both images well formed, and the images the
// role implies:
//   - the launcher and the updater are published with mode 0600;
//   - a breadcrumb is either left untouched, as a protected newer schema or
//     unchanged bytes are, or written with mode 0600;
//   - a settings file was a regular file before its replacement and keeps
//     its mode;
//   - a start migration removes the stop marker; a keep-stopped one keeps an
//     existing marker untouched or creates it with mode 0600;
//   - the stable executable is a regular file afterwards: an unchanged image,
//     with the digest it had before, keeps its prior mode exactly, so a mode
//     change alone is refused, and that mode must pass the installer's trust
//     check of no group or other write bit; a first install or a replacement
//     has mode 0755.
func checkItem(endState string, it *journalItem) error {
	if err := checkEntryPath("path", it.Path); err != nil {
		return err
	}
	if err := checkClean("target", it.Target); err != nil {
		return err
	}
	if it.Target == "/" {
		return errors.New("target is the file system root, which cannot be a file destination")
	}
	if it.Role != roleSettings && (it.Link != nil || len(it.Aliases) > 0 || it.LinkGroup != 0) {
		return fmt.Errorf("role %q records a link, an alias or a link group, which only a settings entry may have", it.Role)
	}
	if err := checkLink(it.Link); err != nil {
		return err
	}
	if it.Role == roleSettings {
		if err := checkSettingsEntry(it.Path); err != nil {
			return err
		}
	}
	for _, a := range it.Aliases {
		if err := checkEntryPath("alias path", a.Path); err != nil {
			return err
		}
		if err := checkSettingsEntry(a.Path); err != nil {
			return err
		}
		if err := checkLink(a.Link); err != nil {
			return err
		}
	}
	if err := checkImage(it.Before); err != nil {
		return fmt.Errorf("before: %w", err)
	}
	if err := checkImage(it.After); err != nil {
		return fmt.Errorf("after: %w", err)
	}
	before, after := it.Before, it.After
	written := after.Kind == kindRegular && after.Mode == publishedMode
	var ok bool
	switch it.Role {
	case roleStable:
		if before.Kind == kindRegular && sameDigest(before.SHA256, after.SHA256) {
			ok = sameImage(before, after) && after.Mode&untrustedWrite == 0
		} else {
			ok = after.Kind == kindRegular && after.Mode == stableMode
		}
	case roleLauncher, roleUpdater:
		ok = written
	case roleBreadcrumb:
		ok = written || (before.Kind == kindRegular && sameImage(before, after))
	case roleSettings:
		ok = before.Kind == kindRegular && after.Kind == kindRegular && after.Mode == before.Mode
	case roleMarker:
		switch {
		case endState == endStateStart:
			ok = after.Kind == kindAbsent
		case before.Kind == kindRegular:
			ok = sameImage(before, after)
		default:
			ok = written
		}
	}
	if !ok {
		return fmt.Errorf("role %q with end state %q does not allow the recorded images", it.Role, endState)
	}
	return nil
}

// sameImage compares two images by kind, mode and digest.
func sameImage(a, b journalImage) bool {
	return a.Kind == b.Kind && a.Mode == b.Mode && sameDigest(a.SHA256, b.SHA256)
}

// checkSettingsEntry requires the shape of an enumerated settings file: the
// user's or a project's .claude/settings.json or .claude/settings.local.json.
// The shape is checked on the entry as spelled by entryKey, never on its
// resolved destination; checkEntryPath has already checked the original final
// component.
func checkSettingsEntry(p string) error {
	components := strings.Split(entryKey(p), "/")
	n := len(components)
	if n < 3 || components[n-2] != ".claude" || (components[n-1] != "settings.json" && components[n-1] != "settings.local.json") {
		return fmt.Errorf("settings entry %q is not a .claude/settings.json or .claude/settings.local.json file", p)
	}
	return nil
}

// checkEntryPath requires an absolute entry path that can name a regular file:
// its original spelling must not end in a separator or in a dot or dot-dot
// component, each of which forces a directory.
func checkEntryPath(field, p string) error {
	if err := checkAbsolute(field, p); err != nil {
		return err
	}
	if forcesDirectory(p) {
		return fmt.Errorf("%s %q ends in a separator or a dot component and can only name a directory", field, p)
	}
	return nil
}

// entryKey is the spelling of an entry path used to compare entries. It drops
// only what provably names the same entry: repeated separators and single-dot
// components. A dot-dot component is kept, since collapsing it across a
// component that was never resolved could join entries that are different
// files when that component is a link.
func entryKey(p string) string {
	var b strings.Builder
	for component := range strings.SplitSeq(p, "/") {
		if component == "" || component == "." {
			continue
		}
		b.WriteByte('/')
		b.WriteString(component)
	}
	if b.Len() == 0 {
		return "/"
	}
	return b.String()
}

// checkAbsolute requires an absolute path without NUL bytes.
func checkAbsolute(field, p string) error {
	if !filepath.IsAbs(p) || strings.ContainsRune(p, 0) {
		return fmt.Errorf("%s %q is not an absolute path", field, p)
	}
	return nil
}

// checkClean requires an absolute, clean path without NUL bytes.
func checkClean(field, p string) error {
	if err := checkAbsolute(field, p); err != nil {
		return err
	}
	if filepath.Clean(p) != p {
		return fmt.Errorf("%s %q is not a clean path", field, p)
	}
	return nil
}

// checkLink accepts null or the text of a symlink, relative or absolute and
// with interior dot-dot components: it is recorded as read, not resolved here.
// The link of a settings entry must reach a regular file, so link text whose
// final component is empty (a trailing separator), "." or ".." is refused.
func checkLink(link *string) error {
	if link == nil {
		return nil
	}
	if *link == "" || strings.ContainsRune(*link, 0) {
		return errors.New("link text is empty or contains NUL")
	}
	if forcesDirectory(*link) {
		return fmt.Errorf("link text %q ends in a separator or a dot component and can only reach a directory", *link)
	}
	return nil
}

// forcesDirectory reports whether the final component of a path or link text
// is empty, "." or "..", each of which can only name a directory.
func forcesDirectory(p string) bool {
	final := p[strings.LastIndexByte(p, '/')+1:]
	return final == "" || final == "." || final == ".."
}

// checkImage requires an absent image to carry mode zero and a null digest, and
// a regular image to carry POSIX permission bits and a lowercase SHA-256 digest.
func checkImage(im journalImage) error {
	switch im.Kind {
	case kindAbsent:
		if im.Mode != 0 || im.SHA256 != nil {
			return errors.New("absent image with a mode or a digest")
		}
	case kindRegular:
		if im.Mode&^0o777 != 0 {
			return fmt.Errorf("mode %d is beyond the permission bits", im.Mode)
		}
		if im.SHA256 == nil || !isDigest(*im.SHA256) {
			return errors.New("regular image without a lowercase SHA-256 digest")
		}
	default:
		return fmt.Errorf("unknown image kind %q", im.Kind)
	}
	return nil
}

// isDigest reports whether s is a lowercase hexadecimal SHA-256 digest.
func isDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		if !isLowerHex(s[i]) {
			return false
		}
	}
	return true
}

// isGeneration reports whether s is a lowercase RFC 4122 version-4 UUID.
func isGeneration(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := range len(s) {
		switch i {
		case 8, 13, 18, 23:
			if s[i] != '-' {
				return false
			}
		default:
			if !isLowerHex(s[i]) {
				return false
			}
		}
	}
	return s[14] == '4' && strings.IndexByte("89ab", s[19]) >= 0
}

func isLowerHex(c byte) bool { return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' }

// parseEvent decodes one complete event line and checks the shape of its
// fields: the expected sequence number, a known action and operation, digests
// and a generation that are well formed when present.
func parseEvent(line []byte, seq uint64) (journalEvent, error) {
	var e journalEvent
	if err := decodeCanonical(line, &e); err != nil {
		return journalEvent{}, err
	}
	if e.Seq != seq {
		return journalEvent{}, fmt.Errorf("sequence number %d, want %d", e.Seq, seq)
	}
	switch e.Action {
	case actionIntent:
		switch e.Op {
		case opInstall, opPublish, opSettings, opMarker, opStart, opStop, opRestore, opCommit, opRolledBack, opReverse, opReverseAuto:
		default:
			return journalEvent{}, fmt.Errorf("unknown intent operation %q", e.Op)
		}
	case actionDone:
		switch e.Op {
		case opInstall, opPublish, opSettings, opMarker, opStart, opStop, opRestore, opCommit, opRolledBack, opReverse, opReverseAuto,
			opSkip, opConflict, opSuperseded, opPreserved:
		default:
			return journalEvent{}, fmt.Errorf("unknown result operation %q", e.Op)
		}
	default:
		return journalEvent{}, fmt.Errorf("unknown action %q", e.Action)
	}
	if (e.Pre != nil && !isDigest(*e.Pre)) || (e.Post != nil && !isDigest(*e.Post)) {
		return journalEvent{}, errors.New("pre or post is not a lowercase SHA-256 digest")
	}
	if e.Generation != nil && !isGeneration(*e.Generation) {
		return journalEvent{}, errors.New("generation is not a lowercase version-4 UUID")
	}
	return e, nil
}

// startState is what the journal records about the supervisor start.
type startState int

const (
	startNone    startState = iota // no start intent
	startOpen                      // intent recorded, no result yet
	startDone                      // served: the supervisor must be stopped before a restore
	startSkipped                   // proven not served; a stop pair may still follow for a saved owner
)

// journalReplay is the replay machine over the events of one manifest.
type journalReplay struct {
	m     *journalManifest
	phase string
	// open holds the unresolved intents, oldest first. Two can be open at
	// once: a forward intent interrupted by a reversal intent, which is
	// resolved first.
	open []journalEvent
	// forward counts the manifest items whose forward intent has a result.
	forward int
	// effected lists, in effect order, the manifest indexes whose forward
	// effect is recorded as applied; each needs one restore result.
	effected []int
	// restored counts the effected items, from the last, with a restore
	// result; a superseded plan is not a result.
	restored   int
	restoring  bool
	start      startState
	generation string
	stopped    bool
	stopIntent bool
	// conflictOnly marks an outstanding restore plan whose only possible
	// receipt is a conflict.
	conflictOnly bool
}

func newJournalReplay(m *journalManifest) *journalReplay {
	return &journalReplay{m: m, phase: phaseForward}
}

// apply replays one event that has passed parseEvent.
func (r *journalReplay) apply(e journalEvent) error {
	if e.Action == actionIntent {
		return r.intent(e)
	}
	return r.done(e)
}

// isForwardOp reports whether op is an intent of the forward migration.
func isForwardOp(op string) bool {
	switch op {
	case opInstall, opPublish, opSettings, opMarker, opStart, opCommit:
		return true
	}
	return false
}

// isGlobal reports whether e names no item and carries no digest or generation.
func isGlobal(e journalEvent) bool {
	return e.Item == 0 && e.Pre == nil && e.Post == nil && e.Generation == nil
}

// sameDigest compares two nullable digests by value.
func sameDigest(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// sameFields reports whether a result repeats its intent's item, digests and
// generation.
func sameFields(a, b journalEvent) bool {
	return a.Item == b.Item && sameDigest(a.Pre, b.Pre) && sameDigest(a.Post, b.Post) && sameDigest(a.Generation, b.Generation)
}

func (r *journalReplay) intent(e journalEvent) error {
	if n := len(r.open); n > 0 {
		// Only a reversal may interrupt an open forward intent; every other
		// intent waits for the outstanding one's result.
		if r.phase == phaseForward && (e.Op == opReverse || e.Op == opReverseAuto) {
			return r.reverse(e)
		}
		return fmt.Errorf("%s intent while the %s intent is unresolved", e.Op, r.open[n-1].Op)
	}
	switch r.phase {
	case phaseForward:
		if e.Op == opReverse || e.Op == opReverseAuto {
			return r.reverse(e)
		}
		return r.forwardIntent(e)
	case phaseCommitted:
		if e.Op == opReverse {
			return r.reverse(e)
		}
		return fmt.Errorf("%s intent after the commit", e.Op)
	case phaseRollback:
		return r.rollbackIntent(e)
	default:
		return fmt.Errorf("%s intent after the terminal result", e.Op)
	}
}

// reverse records an operator or automatic reversal intent. Its durable intent
// fixes the direction at once, also while a forward intent is open. An
// automatic reversal compensates a failed forward migration only, never a
// committed one, and a journal has at most one reversal of either kind.
func (r *journalReplay) reverse(e journalEvent) error {
	if !isGlobal(e) {
		return fmt.Errorf("%s intent names an item, a digest or a generation", e.Op)
	}
	if e.Op == opReverseAuto && r.phase != phaseForward {
		return errors.New("automatic reverse of a journal that is not a forward migration")
	}
	r.phase = phaseRollback
	r.open = append(r.open, e)
	return nil
}

// forwardIntent accepts only the next forward step: the next manifest item with
// its role's operation and its manifest images, then for a start migration one
// start with a fresh generation, then the commit.
func (r *journalReplay) forwardIntent(e journalEvent) error {
	switch {
	case r.forward < len(r.m.Items):
		it := &r.m.Items[r.forward]
		if e.Op != roleOp[it.Role] || e.Item != it.ID || !sameDigest(e.Pre, it.Before.SHA256) ||
			!sameDigest(e.Post, it.After.SHA256) || e.Generation != nil {
			return fmt.Errorf("%s intent for item %d, want %s of item %d with its manifest images", e.Op, e.Item, roleOp[it.Role], it.ID)
		}
	case r.m.EndState == endStateStart && r.start == startNone:
		if e.Op != opStart || e.Item != 0 || e.Pre != nil || e.Post != nil || e.Generation == nil {
			return fmt.Errorf("%s intent, want the start with its generation", e.Op)
		}
		r.start, r.generation = startOpen, *e.Generation
	default:
		if e.Op != opCommit || !isGlobal(e) {
			return fmt.Errorf("%s intent, want the commit", e.Op)
		}
	}
	r.open = append(r.open, e)
	return nil
}

// rollbackIntent accepts, once nothing is outstanding, the stop of the
// journaled supervisor, the restore of the next effected item in reverse
// effect order, or the terminal rolled-back intent.
func (r *journalReplay) rollbackIntent(e journalEvent) error {
	mustStop := r.start == startDone && !r.stopped
	switch e.Op {
	case opStop:
		switch {
		case r.start != startDone && r.start != startSkipped:
			return errors.New("stop intent without a resolved journaled start")
		case r.stopIntent:
			return errors.New("second stop intent")
		case r.restoring:
			return errors.New("stop intent after a restore")
		case e.Item != 0 || e.Pre != nil || e.Post != nil || e.Generation == nil || *e.Generation != r.generation:
			return errors.New("stop intent without the journaled start's generation")
		}
		r.stopIntent = true
	case opRestore:
		if mustStop {
			return errors.New("restore intent before the started supervisor is stopped")
		}
		if r.restored == len(r.effected) {
			return errors.New("restore intent with every effected item restored")
		}
		it := r.restoreItem()
		if e.Item != it.ID || e.Generation != nil {
			return fmt.Errorf("restore intent for item %d, want item %d", e.Item, it.ID)
		}
		// A plan that no receipt could complete is invalid evidence now, not
		// only when a result is recorded; a superseded result would otherwise
		// leave it behind unchecked.
		writes := checkReceipt(it, opRestore, e) == nil || checkReceipt(it, opPreserved, e) == nil
		if !writes && checkReceipt(it, opConflict, e) != nil {
			return fmt.Errorf("restore intent for item %d plans neither an exact restore, a preserved merge nor a conflict", it.ID)
		}
		// A plan that only a conflict can complete is final: superseding and
		// retrying it would replace the recorded conflict with a later write.
		r.conflictOnly = !writes
		r.restoring = true
	case opRolledBack:
		if mustStop {
			return errors.New("rolled-back intent before the started supervisor is stopped")
		}
		if r.restored < len(r.effected) {
			return errors.New("rolled-back intent before every effected item is restored")
		}
		if !isGlobal(e) {
			return errors.New("rolled-back intent names an item, a digest or a generation")
		}
	default:
		return fmt.Errorf("%s intent during a rollback", e.Op)
	}
	r.open = append(r.open, e)
	return nil
}

// done resolves the newest unresolved intent. A result repeats its intent's
// item, digests and generation, and its operation is the intent's own except
// where the intent admits another outcome: after a reversal, an interrupted
// forward intent proven not applied is skipped, and an interrupted commit can
// only be skipped; a restore ends as an exact restore, a preserved merge, a
// no-write conflict or a superseded plan.
func (r *journalReplay) done(e journalEvent) error {
	n := len(r.open)
	if n == 0 {
		return fmt.Errorf("%s result without an intent", e.Op)
	}
	in := r.open[n-1]
	if !sameFields(e, in) {
		return fmt.Errorf("%s result does not repeat its %s intent's item, digests and generation", e.Op, in.Op)
	}
	interrupted := r.phase == phaseRollback && isForwardOp(in.Op)
	switch {
	case e.Op == in.Op && (!interrupted || in.Op != opCommit):
	case e.Op == opSkip && interrupted:
	case in.Op == opRestore && (e.Op == opPreserved || e.Op == opConflict || e.Op == opSuperseded):
	default:
		return fmt.Errorf("%s result for a %s intent", e.Op, in.Op)
	}
	if in.Op == opRestore {
		if r.conflictOnly && e.Op != opConflict {
			return fmt.Errorf("%s result for a restore plan of item %d that only a conflict can complete", e.Op, e.Item)
		}
		if e.Op != opSuperseded {
			if err := checkReceipt(r.restoreItem(), e.Op, e); err != nil {
				return err
			}
		}
	}
	r.open = r.open[:n-1]
	applied := e.Op == in.Op
	switch in.Op {
	case opInstall, opPublish, opSettings, opMarker:
		if applied {
			r.effected = append(r.effected, r.forward)
		}
		r.forward++
	case opStart:
		r.start = startSkipped
		if applied {
			r.start = startDone
		}
	case opCommit:
		if applied {
			r.phase = phaseCommitted
		}
	case opStop:
		r.stopped = true
	case opRestore:
		if e.Op != opSuperseded {
			r.restored++
		}
	case opRolledBack:
		r.phase = phaseRolledBack
	}
	return nil
}

// restoreItem is the effected item whose restore is due: the effected items are
// restored from the last one applied to the first.
func (r *journalReplay) restoreItem() *journalItem {
	return &r.m.Items[r.effected[len(r.effected)-1-r.restored]]
}

// checkReceipt checks that a restore plan with the halves of e can end with the
// receipt op for item it. An exact restore undoes the effect, post image to pre
// image, or records an item already at its pre image as pre to pre. A preserved
// receipt is an owned-hook merge of a settings file against its current regular
// bytes. A conflict writes nothing, so its halves are equal, both null for an
// entry that is not a regular file. A superseded plan is no receipt: it is
// replaced by a new plan for the same item.
func checkReceipt(it *journalItem, op string, e journalEvent) error {
	before, after := it.Before.SHA256, it.After.SHA256
	switch op {
	case opRestore:
		if !sameDigest(e.Post, before) || (!sameDigest(e.Pre, after) && !sameDigest(e.Pre, before)) {
			return fmt.Errorf("exact restore of item %d does not lead from its post or pre image to its pre image", it.ID)
		}
	case opPreserved:
		if it.Role != roleSettings || e.Pre == nil || e.Post == nil {
			return fmt.Errorf("preserved result for item %d is not a merge of a regular settings file", it.ID)
		}
	case opConflict:
		if !sameDigest(e.Pre, e.Post) {
			return fmt.Errorf("conflict result for item %d plans a write", it.ID)
		}
	}
	return nil
}

// Names of the migration root's entries.
const (
	// preparingPrefix starts the name of an unpublished preparation.
	preparingPrefix = ".preparing-"
	// journalNameLayout is the UTC timestamp, with nanoseconds, that names a
	// published journal.
	journalNameLayout = "20060102T150405.000000000Z"
	// listBatch bounds the entry names read from the migration root at once.
	listBatch = 256
)

// PublisherAllowed inspects legacy state and journal history without changing either.
//
// stateDir must be clean and absolute. It is opened one component at a time,
// each relative to the directory opened before it and without following a
// symbolic link: only a component absent from its opened parent makes the
// history absent, while a component that is a link or not a directory, or a
// final directory not owned by the caller, is an error. A caller whose state
// directory is reached through links resolves the path first. The migration root inside it is opened without following
// a symlink and must be a directory owned by the caller and not writable by
// others; its absence is no history. The root is listed in bounded batches.
// Entries named ".preparing-..." are unpublished preparations and are ignored;
// every other entry must be a journal named by a valid UTC timestamp. Each
// journal is validated as it is met: its directory (mode 0700), manifest.json
// and events.jsonl (mode 0600) are opened without following symlinks and must
// be owned by the caller, each file is read up to 16 MiB, a larger one being an
// error, and the two are checked with InspectJournal. Only the latest journal's
// timestamp and state are kept; an older journal that is unfinished or torn
// makes the history ambiguous. Unsafe metadata, an unreadable, oversized or
// invalid journal, or an ambiguous history returns false and an error, and no
// answer other than an error is given before the whole root has been listed.
// Then the journal with the greatest timestamp by name decides: a matched
// commit with no torn tail allows publication; an active, torn or rolled-back
// latest journal refuses it. Only with no published journal is legacy
// consulted, and the answer is !legacy. Nothing is created, repaired, truncated
// or removed, and no lock is taken: callers repeat the call under their
// publication lock.
func PublisherAllowed(stateDir string, legacy bool) (bool, error) {
	if err := checkClean("state directory", stateDir); err != nil {
		return false, err
	}
	root, found, err := openMigrationRoot(stateDir)
	if err != nil {
		return false, err
	}
	if !found {
		return !legacy, nil
	}
	defer root.close()
	var (
		latest      string
		latestAt    time.Time
		latestState JournalState
	)
	for {
		names, listErr := root.nextNames(listBatch)
		for _, name := range names {
			if strings.HasPrefix(name, preparingPrefix) {
				continue
			}
			at, err := time.Parse(journalNameLayout, name)
			if err != nil || at.Format(journalNameLayout) != name {
				return false, fmt.Errorf("migration root entry %q is not a journal named by a valid UTC timestamp", name)
			}
			manifest, events, err := root.readJournal(name)
			if err != nil {
				return false, err
			}
			state, err := InspectJournal(manifest, events)
			if err != nil {
				return false, fmt.Errorf("migration journal %s: %w", name, err)
			}
			older, olderState := name, state
			if latest == "" || at.After(latestAt) {
				older, olderState = latest, latestState
				latest, latestAt, latestState = name, at, state
			}
			if older != "" && unfinished(olderState) {
				return false, fmt.Errorf("migration journal %s is unfinished but %s is later", older, latest)
			}
		}
		if errors.Is(listErr, io.EOF) {
			break
		}
		if listErr != nil {
			return false, listErr
		}
	}
	if latest == "" {
		return !legacy, nil
	}
	return latestState.Phase == phaseCommitted && !latestState.Torn, nil
}

// unfinished reports whether a journal still needs recovery or completion: it
// has a torn tail or is neither committed nor rolled back.
func unfinished(s JournalState) bool {
	return s.Torn || (s.Phase != phaseCommitted && s.Phase != phaseRolledBack)
}
