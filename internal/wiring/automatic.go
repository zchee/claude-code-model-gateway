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

package wiring

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

// automaticEvaluations bounds how often one automatic wiring decides what to do. A move of the shared project file
// and the refresh of the local file after it take two decisions; the others absorb a decision that went stale
// because another writer changed a settings file in between.
const automaticEvaluations = 4

// automaticAction is what an automatic wiring does with the definitions it found.
type automaticAction int

const (
	// automaticLeave writes nothing: an endpoint other than the default URL is effective or persisted, or the
	// default URL is defined only by the process environment.
	automaticLeave automaticAction = iota
	// automaticFresh wires the project's local file because no definition exists anywhere.
	automaticFresh
	// automaticRefresh completes the default wiring in the file that defines it.
	automaticRefresh
	// automaticMove moves a winning default out of the shared project file into the local file.
	automaticMove
	// automaticDeclined writes nothing because a settings file the decision depends on is not usable as evidence:
	// it cannot be resolved to one regular file (see setupReadKind). It ends the call as a decline, without an
	// error and without being taken for an absent file or decided again.
	automaticDeclined
)

// automaticDecision is one evaluation of the definitions: the action and the settings file it acts on. Project is
// set when that file is a project file, which must never turn out to be the user settings file.
type automaticDecision struct {
	action  automaticAction
	file    string
	project bool
}

// SetupWiring fills an absent project wiring or refreshes an existing default file without switching an endpoint.
//
// Limits a caller must know. It makes at most four decisions about what to write, a successful move of the shared
// project file counting as one; if another decision is needed it returns an error without making a fifth. When a
// move commits the local copy but the cleanup of the shared file then declines or fails, the copy is kept, and a
// later call refreshes the winning local default without resuming that cleanup. The final check of each write and
// its rename are separate operations, so a competing edit in between can still be lost: the settings replacement
// does not serialize writers, and this method takes no lock.
func (s Store) SetupWiring() (EditResult, error) {
	// Every write below re-runs this decision before it publishes, on each edit attempt and at the final check
	// before each commit attempt. A fill or refresh whose decision changed is dropped and the decision is taken
	// again; a move whose copy or deletion is no longer authorized declines and the call stops. A settings file
	// that is not usable as evidence ends the call as a decline wherever it is met, and a failed or malformed read
	// as an error; neither is taken for an absent file.
	for range automaticEvaluations {
		decision, err := s.decideAutomatic()
		if err != nil {
			return EditResult{}, err
		}
		switch decision.action {
		case automaticLeave, automaticDeclined:
			return EditResult{}, nil
		case automaticMove:
			// The automatic migration keeps both the process-effective and the persisted effective URL, copies the
			// owned entries before it deletes from the shared file only those still holding the copied values, and
			// re-reads every file inside both replacements. A decline stops here, so nothing else is written in this
			// call; a local copy already committed is kept.
			_, declined, err := s.migrateLegacyStatus(false, &decision)
			if err != nil || declined {
				return EditResult{}, err
			}
			// After a move the local file holds the default and the next decision refreshes it there. A migration
			// that neither moved nor declined found the shared file changed since the decision, and the next
			// decision starts from what it holds now.
			continue
		}
		result, stale, err := s.writeAutomatic(decision)
		if err != nil || !stale {
			return result, err
		}
	}
	return EditResult{}, errors.New("automatic wiring stopped because the settings files kept changing while it decided what to write")
}

// decideAutomatic classifies the definitions of the base URL as setup must: strictly, unlike the store's own
// resolver, which takes any file it cannot read for an absent one. The process value decides first: any value other
// than the default URL, the empty string included, leaves the settings alone without reading a file. Then the local,
// shared and user files are read in that order until one defines the base URL as a string; a document whose base URL
// is not a string defines none. That file must hold the default URL exactly; a foreign or legacy URL there is left
// alone, and with no such file a process default has no settings file to refresh. Only when no file defines the base
// URL and the process does not either is the project's local file wired.
//
// Each file read on the way is one of four outcomes (see setupReadKind): a document; absent, which counts as no
// document; not usable as evidence, which declines the whole call (automaticDeclined); or a failed read or a
// document that cannot be parsed, which is returned as an error. So every input a fresh wiring or a refresh depends
// on has been read before it is authorized.
func (s Store) decideAutomatic() (automaticDecision, error) {
	var files [3]string
	for i, source := range [...]string{"project-local", "project-shared", "user"} {
		file, err := s.settingsPath(source)
		if err != nil {
			return automaticDecision{}, err
		}
		files[i] = file
	}
	localFile, sharedFile, userFile := files[0], files[1], files[2]
	def := s.defaultBaseURL()
	process := config.AnthropicBaseURL.Get(s.Lookup)
	if process != nil && *process != def {
		return automaticDecision{}, nil
	}
	for _, file := range files {
		doc, kind, err := readSetupInput(file)
		if err != nil {
			return automaticDecision{}, err
		}
		switch kind {
		case setupInputAbsent:
			continue
		case setupInputUnusable:
			return automaticDecision{action: automaticDeclined}, nil
		}
		v, ok := doc.envValue(baseURLKey)
		if !ok || v.Kind != '"' {
			continue
		}
		if wtf8(v.Text) != def {
			return automaticDecision{}, nil
		}
		switch file {
		case localFile:
			return automaticDecision{action: automaticRefresh, file: localFile, project: true}, nil
		case sharedFile:
			// With the home directory as the project, the shared project file is the user settings file itself,
			// which the migration never moves; its default is refreshed where it is.
			if filepath.Clean(sharedFile) == filepath.Clean(userFile) {
				return automaticDecision{action: automaticRefresh, file: userFile}, nil
			}
			return automaticDecision{action: automaticMove, file: sharedFile, project: true}, nil
		}
		return automaticDecision{action: automaticRefresh, file: userFile}, nil
	}
	if process != nil {
		return automaticDecision{}, nil
	}
	return automaticDecision{action: automaticFresh, file: localFile, project: true}, nil
}

// writeAutomatic fills or refreshes the default wiring in the decided file through the settings replacement. On
// every edit attempt, and again at the final check before every commit attempt, it refuses a project file that may
// be the user settings file, checks that the opened file still holds what the decision read from it, and re-runs the
// decision. A target proven to be the user settings file is an error naming the file; a failed lookup made by that
// check, or a failed or malformed read made by the decision, is returned as an error; a decision that changed
// publishes nothing and reports stale, so the caller decides again; alias evidence or a decision input not usable
// as evidence publishes nothing and ends the call as a decline, with a zero result, no error and no retry. The settings writer's own reads
// and errors keep their meaning. A changed result is returned only after the file read back holds the default URL;
// a failed read-back is an error, never "nothing written".
func (s Store) writeAutomatic(decision automaticDecision) (result EditResult, stale bool, err error) {
	userFile, err := s.settingsPath("user")
	if err != nil {
		return EditResult{}, false, err
	}
	refusal := fmt.Errorf("%s: refuses to edit project settings aliasing user settings", decision.file)
	def := s.defaultBaseURL()
	// declined is set by an attempt whose decision met an input not usable as evidence.
	var declined bool
	// holds re-runs the decision and reports whether the write may go on; otherwise it has set stale or declined.
	holds := func() (bool, error) {
		now, err := s.decideAutomatic()
		switch {
		case err != nil:
			return false, err
		case now.action == automaticDeclined:
			declined = true
		case now != decision:
			stale = true
		default:
			return true, nil
		}
		return false, nil
	}
	var preserved []string
	change := func(doc *document, info fs.FileInfo) error {
		// The writer may run this edit again after another writer changed the file; only the attempt it commits may
		// describe the result.
		stale, declined, preserved = false, false, nil
		if decision.project {
			switch alias, err := setupEditTargetMayBeUserSettings(decision.file, info, userFile); {
			case err != nil:
				return err
			case alias == setupAliasRefused:
				return refusal
			case alias == setupAliasUnusable:
				declined = true
				return errUnchanged
			}
		}
		own, ok := doc.envValue(baseURLKey)
		switch decision.action {
		case automaticFresh:
			if ok && own.Kind == '"' {
				stale = true
			}
		case automaticRefresh:
			if !isString(own, def) {
				stale = true
			}
		}
		if stale {
			return errUnchanged
		}
		holding, err := holds()
		if err != nil {
			return err
		}
		if !holding {
			return errUnchanged
		}
		preserved, err = s.fillDefaultEnv(doc, decision.file)
		return err
	}
	veto := func(parent fs.FileInfo, _ string, current fs.FileInfo) error {
		if decision.project {
			switch alias, err := setupMayBeUserSettings(parent, current, userFile); {
			case err != nil:
				return err
			case alias == setupAliasRefused:
				return refusal
			case alias == setupAliasUnusable:
				declined = true
				return errUnchanged
			}
		}
		holding, err := holds()
		if err != nil {
			return err
		}
		if !holding {
			return errUnchanged
		}
		return nil
	}
	changed, err := s.writeSettingsChecked(decision.file, change, veto)
	if err != nil {
		return EditResult{}, false, err
	}
	if declined {
		return EditResult{}, false, nil
	}
	if stale {
		return EditResult{}, true, nil
	}
	result = EditResult{File: decision.file, Changed: changed, PreservedPins: preserved}
	if !changed {
		return result, false, nil
	}
	verified, err := readSettingsForWrite(decision.file)
	if err != nil {
		return EditResult{}, false, err
	}
	if got, ok := verified.envValue(baseURLKey); !ok || !isString(got, def) {
		return EditResult{}, false, fmt.Errorf("Could not verify gateway settings in %s", decision.file) //nolint:staticcheck // The message is the source's user-facing wording.
	}
	return result, false, nil
}

// fillDefaultEnv adds the entries of the default block that the env object lacks and replaces a pin that holds a
// value the gateway wrote earlier. A present entry keeps its value otherwise: a personal pin or static value is the
// user's, and the socket setting, a personal context cap and any other key are never touched. A base URL that is not
// a string defines no endpoint and is replaced. It returns the pin keys left holding a personal value.
func (s Store) fillDefaultEnv(doc *document, file string) ([]string, error) {
	block := s.EnvBlock("default")
	env, has := doc.env()
	if !has || !truthy(env) {
		members := make([]jsonx.Member, len(block))
		for i, e := range block {
			members[i] = field(e.Key, text(e.Value))
		}
		e, err := set(object(members...), "env")
		if err != nil {
			return nil, err
		}
		return nil, doc.edit(e)
	}
	if env.Kind != '{' {
		return nil, fmt.Errorf("settings env in %s is not an object", file)
	}
	pins := s.expectedPins()
	isPin := func(key string) bool {
		return slices.ContainsFunc(pins, func(p Entry) bool { return p.Key == key })
	}
	var (
		edits     []jsonx.Edit
		preserved []string
	)
	for _, e := range block {
		current, ok := member(env, e.Key)
		if ok && isString(current, e.Value) {
			// Leave an equal value as written so its authored spelling survives.
			continue
		}
		pin := isPin(e.Key)
		replace := !ok ||
			(e.Key == baseURLKey && current.Kind != '"') ||
			(pin && slices.Contains(s.Pins.Owned[e.Key], jsString(current)))
		if !replace {
			if pin {
				preserved = append(preserved, e.Key)
			}
			continue
		}
		edit, err := set(text(e.Value), "env", e.Key)
		if err != nil {
			return nil, err
		}
		edits = append(edits, edit)
	}
	return preserved, doc.edit(edits...)
}

// setupMoveCheck authorizes the two publications of setup's move of a winning shared default into the local file.
// It holds what the migration read before either write: the three files, the shared file's original document and
// identity, the entries to copy and drop, and the original value of each copied entry.
type setupMoveCheck struct {
	active                          bool
	store                           Store
	decision                        automaticDecision
	legacyFile, localFile, userFile string
	legacy                          document
	legacyInfo                      fs.FileInfo
	entries                         []jsonx.Member
	drop                            []string
	origValues                      map[string]jsonx.WireValue
}

// copyAllowed is the edit-time check of the copy into the local file, on top of the migration's own checks of the
// shared file's identity and bytes, of the aliases and of both effective URLs: setup's decision must still be this
// move, the local file must end up holding the default URL as a string, and the opened local file, or the entry
// the replacement would create, must not be the user settings file.
func (c setupMoveCheck) copyAllowed(local document, info fs.FileInfo) (bool, error) {
	if alias, err := setupEditTargetMayBeUserSettings(c.localFile, info, c.userFile); err != nil || alias != setupAliasDistinct {
		return false, err
	}
	if planned := plannedLocalBaseURL(local, info != nil, c.entries); planned != (baseURLState{present: true, value: c.store.defaultBaseURL()}) {
		return false, nil
	}
	now, err := c.store.decideAutomatic()
	return now == c.decision, err
}

// copyStillAllowed is the final check before every commit attempt of the copy, made after the replacement verified
// that the local file still holds the bytes the edit started from (local, present when localOK). It repeats every
// check the edit made against the other files as they are now: the user settings name, followed through its links,
// must not designate the entry being published in the held directory parent; the shared file must be the same file
// with the same bytes; no two of the three files may be the same file; both effective URLs must survive the move;
// and setup's decision must still be this move.
func (c setupMoveCheck) copyStillAllowed(parent, current fs.FileInfo, local document, localOK bool) (bool, error) {
	if alias, err := setupMayBeUserSettings(parent, current, c.userFile); err != nil || alias != setupAliasDistinct {
		return false, err
	}
	sharedData, sharedInfo, err := readRegularFile(c.legacyFile)
	if _, err := setupReadKind(c.legacyFile, err); err != nil {
		return false, err
	}
	if err := setupChangedDocument(c.legacyFile, sharedData, sharedInfo, c.legacyInfo, c.legacy.data); err != nil {
		return false, err
	}
	if err != nil || !sameFile(sharedInfo, c.legacyInfo) || !bytes.Equal(sharedData, c.legacy.data) || sameFile(current, sharedInfo) {
		return false, nil
	}
	user, userInfo, userOK, skipUser, err := c.readUser(sharedInfo)
	if err != nil {
		return false, err
	}
	if skipUser || sameFile(current, userInfo) {
		return false, nil
	}
	planned := plannedLocalBaseURL(local, localOK, c.entries)
	if planned != (baseURLState{present: true, value: c.store.defaultBaseURL()}) {
		return false, nil
	}
	if !effectiveBaseURLPreserved(c.store.Lookup, docBaseURL(local, localOK), planned, docBaseURL(c.legacy, true), docBaseURLAfterDrop(c.legacy, c.drop), docBaseURL(user, userOK)) {
		return false, nil
	}
	now, err := c.store.decideAutomatic()
	return now == c.decision, err
}

// afterCopy is the decision the copy must have produced before the shared file may lose its entries: the local file
// holds the default URL, outranks the shared file and is what setup refreshes next.
func (c setupMoveCheck) afterCopy() automaticDecision {
	return automaticDecision{action: automaticRefresh, file: c.localFile, project: true}
}

// deleteAllowed is the edit-time check of the deletion from the shared file, on top of the migration's own checks
// of the shared file's identity and URL, of the aliases, of the copied keys and values and of both effective URLs:
// the local file read for that attempt must hold the default URL as a string, and setup's decision must be the
// refresh of that local file. Any other file still supplying the default URL does not authorize the deletion.
func (c setupMoveCheck) deleteAllowed(local document) (bool, error) {
	if own, ok := local.envValue(baseURLKey); !ok || !isString(own, c.store.defaultBaseURL()) {
		return false, nil
	}
	now, err := c.store.decideAutomatic()
	return now == c.afterCopy(), err
}

// deleteStillAllowed is the final check before every commit attempt of the deletion, made after the replacement
// verified that the shared file still holds the bytes the edit started from (shared) and is the file current names.
// It re-reads the local file and requires, for the deletion set the attempt staged (drop): the local file is a
// regular file distinct from the shared and the user settings file, holds the default URL as a string and every
// copied key, both effective URLs survive dropping exactly that set, and setup's decision is the refresh of the
// local file.
func (c setupMoveCheck) deleteStillAllowed(current fs.FileInfo, shared document, drop []string) (bool, error) {
	if len(drop) == 0 || !sameFile(current, c.legacyInfo) {
		return false, nil
	}
	localData, localInfo, err := readRegularFile(c.localFile)
	if _, err := setupReadKind(c.localFile, err); err != nil {
		return false, err
	}
	if err != nil || sameFile(localInfo, current) {
		return false, nil
	}
	local, err := parseDocument(localData)
	if err != nil {
		return false, formatParseError(c.localFile, err)
	}
	user, userInfo, userOK, skipUser, err := c.readUser(current)
	if err != nil {
		return false, err
	}
	if skipUser || sameFile(localInfo, userInfo) {
		return false, nil
	}
	if own, ok := local.envValue(baseURLKey); !ok || !isString(own, c.store.defaultBaseURL()) {
		return false, nil
	}
	for key := range c.origValues {
		if _, present := local.envValue(key); !present {
			return false, nil
		}
	}
	if !effectiveBaseURLPreserved(c.store.Lookup, docBaseURL(local, true), docBaseURL(local, true), docBaseURL(shared, true), docBaseURLAfterDrop(shared, drop), docBaseURL(user, userOK)) {
		return false, nil
	}
	now, err := c.store.decideAutomatic()
	return now == c.afterCopy(), err
}

// setupInput is what one read of a settings file gives setup when it does not fail.
type setupInput int

const (
	// setupInputDocument is a regular file that was read and parsed.
	setupInputDocument setupInput = iota
	// setupInputAbsent is a file that does not exist, a missing directory on its path included; it counts as no
	// document.
	setupInputAbsent
	// setupInputUnusable is an entry that cannot be resolved to one regular file: a link chain that does not resolve,
	// a path component that is not a directory, or an entry whose opened descriptor is not a regular file. It is
	// never taken for an absent file.
	setupInputUnusable
)

// setupReadKind classifies err, the result of opening, stating or reading a settings file setup depends on (file):
// no error is a document, "no such file" is absent, an unresolvable link chain, a path component that is not a
// directory and a descriptor positively identified as not a regular file are unusable, and anything else, a file over
// the size bound included, is a failed read returned as an error that wraps the cause. Whether an absent or unusable
// file declines depends on the caller: a file that must still be the one recorded before declines when it is gone.
func setupReadKind(file string, err error) (setupInput, error) {
	switch {
	case err == nil:
		return setupInputDocument, nil
	case errors.Is(err, fs.ErrNotExist):
		return setupInputAbsent, nil
	case errors.Is(err, syscall.ENOTDIR), errors.Is(err, syscall.ELOOP):
		return setupInputUnusable, nil
	}
	if _, nonRegular := errors.AsType[*atomicfile.NonRegularError](err); nonRegular {
		return setupInputUnusable, nil
	}
	return 0, formatReadError(file, err)
}

// readSetupInput reads one settings file for setup's decision. A document that cannot be parsed is an error with the
// sanitized parse diagnostic, never no document; a parsed document whose base URL is not a string is a document
// without a definition.
func readSetupInput(file string) (document, setupInput, error) {
	data, _, err := readRegularFile(file)
	kind, err := setupReadKind(file, err)
	if err != nil || kind != setupInputDocument {
		return document{}, kind, err
	}
	doc, err := parseDocument(data)
	if err != nil {
		return document{}, 0, formatParseError(file, err)
	}
	return doc, setupInputDocument, nil
}

// readUser reads the user settings file for a check of the migration (see readMigrationUserDoc).
func (c setupMoveCheck) readUser(other fs.FileInfo) (doc document, userInfo fs.FileInfo, ok, aliasOrUncertain bool, err error) {
	return readMigrationUserDoc(c.active, c.userFile, other)
}

// readMigrationUserDoc reads the user settings file once for the migration, with other the file the user settings
// file must not be. Without a setup move (strict false) it is readOptionalUserDoc, unchanged. For a setup move the
// read is classified by setupReadKind: an absent user file is no document; an unusable one, or one that is the file
// other, refuses the alias check (aliasOrUncertain), which declines; a failed read, or a document that cannot be
// parsed, is returned as an error.
func readMigrationUserDoc(strict bool, userFile string, other fs.FileInfo) (doc document, userInfo fs.FileInfo, ok, aliasOrUncertain bool, err error) {
	if !strict {
		return readOptionalUserDoc(userFile, other)
	}
	data, info, readErr := readRegularFile(userFile)
	kind, err := setupReadKind(userFile, readErr)
	switch {
	case err != nil:
		return document{}, nil, false, false, err
	case kind == setupInputAbsent:
		return document{}, nil, false, false, nil
	case kind == setupInputUnusable || sameFile(other, info):
		return document{}, info, false, true, nil
	}
	parsed, err := parseDocument(data)
	if err != nil {
		return document{}, nil, false, false, formatParseError(userFile, err)
	}
	return parsed, info, true, false, nil
}

// setupLookupError wraps a failed lookup made to decide whether file may be the user settings file.
func setupLookupError(file string, err error) error {
	return fmt.Errorf("could not decide whether %s is the user settings file: %w", file, err)
}

// setupUnresolved reports whether a lookup error says that a path cannot be resolved to an entry at all: a component
// that is not a directory or a link chain that does not resolve. Such a path is unusable evidence, never an absent
// entry and never a proven alias.
func setupUnresolved(err error) bool {
	return errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ELOOP)
}

// setupAlias is what one of setup's alias lookups concludes about a target it may publish when the lookup does not
// fail; a lookup that fails is the fourth outcome, an error that wraps its cause.
type setupAlias int

const (
	// setupAliasDistinct is a target established as another file than the user settings file.
	setupAliasDistinct setupAlias = iota
	// setupAliasRefused is a target proven to be the user settings file: the same file as the one the user settings
	// name opens, or a missing entry in the directory where the user settings name designates a missing file. A check
	// with neither an opened target nor a held directory refuses too.
	setupAliasRefused
	// setupAliasUnusable is evidence that cannot be resolved: a user settings entry that is not a regular file, a
	// path component that is not a directory, a link chain that does not resolve or changes while it is followed,
	// or a target directory that is missing. It proves no alias, and setup declines without writing.
	setupAliasUnusable
)

// setupUserAliasState is userAliasState for setup with the four outcomes: an absent user settings file is distinct,
// one that cannot be resolved to a regular file is unusable, the same file as targetInfo is refused, and a failure
// to open or stat it is returned as an error with its cause.
func setupUserAliasState(targetInfo fs.FileInfo, userFile string) (setupAlias, error) {
	userInfo, err := statRegularFile(userFile)
	kind, err := setupReadKind(userFile, err)
	switch {
	case err != nil:
		return 0, err
	case kind == setupInputAbsent:
		return setupAliasDistinct, nil
	case kind == setupInputUnusable:
		return setupAliasUnusable, nil
	case sameFile(targetInfo, userInfo):
		return setupAliasRefused, nil
	}
	return setupAliasDistinct, nil
}

// setupMayBeUserSettings is mayBeUserSettings for setup with the four outcomes, through setupUserAliasState for an
// existing entry and setupUserDestination for a missing one. Every target mayBeUserSettings refuses is refused or
// unusable here, or an error; none becomes distinct.
func setupMayBeUserSettings(parent, current fs.FileInfo, userFile string) (setupAlias, error) {
	if current != nil {
		return setupUserAliasState(current, userFile)
	}
	if parent == nil {
		return setupAliasRefused, nil
	}
	userParent, state, err := setupUserDestination(userFile)
	switch {
	case err != nil:
		return 0, err
	case state == destinationExists, state == destinationWithoutParent:
		return setupAliasDistinct, nil
	case state == destinationUnknown:
		return setupAliasUnusable, nil
	case sameFile(parent, userParent):
		return setupAliasRefused, nil
	}
	return setupAliasDistinct, nil
}

// setupEditTargetMayBeUserSettings is editTargetMayBeUserSettings for setup with the four outcomes. A directory part
// that does not exist or cannot be resolved is unusable; any other failure to stat it is returned with its cause.
func setupEditTargetMayBeUserSettings(file string, info fs.FileInfo, userFile string) (setupAlias, error) {
	if info != nil {
		return setupMayBeUserSettings(nil, info, userFile)
	}
	dir, _ := filepath.Split(file)
	if dir == "" {
		dir = "."
	}
	parent, err := os.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist) || setupUnresolved(err):
		return setupAliasUnusable, nil
	case err != nil:
		return 0, setupLookupError(file, err)
	}
	return setupMayBeUserSettings(parent, nil, userFile)
}

// setupChangedDocument returns the sanitized parse diagnostic when file is still the file recorded before (was) but
// now holds other bytes (data, read with info) that cannot be parsed. Other bytes that parse, another file and the
// same bytes give nil, and the caller declines or goes on as it did.
func setupChangedDocument(file string, data []byte, info, was fs.FileInfo, before []byte) error {
	if !sameFile(info, was) || bytes.Equal(data, before) {
		return nil
	}
	if _, err := parseDocument(data); err != nil {
		return formatParseError(file, err)
	}
	return nil
}

// setupUserDestination is userDestination for setup. It follows the user settings name through at most 40 links in
// the same way and gives the same states, with two differences: a component that is not a directory is not taken
// for a missing entry but makes the destination unknown; and a failure of Lstat, Readlink or the parent's Stat other
// than "no such file" and an unresolvable path is returned with its cause. Readlink classifies as Lstat does: a link
// that disappears, stops being a link, or whose path stops resolving between its Lstat and its Readlink makes the
// destination unknown. An unknown destination is unusable evidence.
func setupUserDestination(userFile string) (fs.FileInfo, destinationState, error) {
	name := userFile
	for hops := range 41 {
		info, err := os.Lstat(name)
		switch {
		case err == nil && info.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(name)
			switch {
			case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.EINVAL) || setupUnresolved(err):
				return nil, destinationUnknown, nil
			case err != nil:
				return nil, destinationUnknown, setupLookupError(userFile, err)
			}
			if !filepath.IsAbs(target) {
				dir, _ := filepath.Split(name)
				target = dir + target
			}
			name = target
			continue
		case err == nil:
			return nil, destinationExists, nil
		case setupUnresolved(err):
			return nil, destinationUnknown, nil
		case !errors.Is(err, fs.ErrNotExist):
			return nil, destinationUnknown, setupLookupError(userFile, err)
		}
		dir, _ := filepath.Split(name)
		if dir == "" {
			dir = "."
		}
		parent, err := os.Stat(dir)
		switch {
		case err == nil:
			return parent, destinationMissing, nil
		case errors.Is(err, fs.ErrNotExist) && hops == 0:
			return nil, destinationWithoutParent, nil
		case errors.Is(err, fs.ErrNotExist) || setupUnresolved(err):
			return nil, destinationUnknown, nil
		}
		return nil, destinationUnknown, setupLookupError(userFile, err)
	}
	return nil, destinationUnknown, nil
}
