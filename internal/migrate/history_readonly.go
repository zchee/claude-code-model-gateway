// Copyright 2026 The claude-model-gateway Authors.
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
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// HistoryState is what a readable migration history shows about the latest published journal.
type HistoryState string

// The states of a readable history.
const (
	// HistoryAbsent means no journal is published: the migration root, or a directory above it, does not exist, or the
	// root holds only unpublished preparations.
	HistoryAbsent HistoryState = "absent"
	// HistoryUnfinished means the latest journal still needs recovery or completion: it is neither committed nor rolled
	// back, or it has a torn tail, whatever phase its complete prefix reached.
	HistoryUnfinished HistoryState = "unfinished"
	// HistoryCommitted means the latest journal ends in a matched commit.
	HistoryCommitted HistoryState = "committed"
	// HistoryRolledBack means the latest journal ends in a matched rolled-back result.
	HistoryRolledBack HistoryState = "rolled-back"
)

// History is a readable migration history.
type History struct {
	State HistoryState
	// Phase is the latest journal's replayed phase ("forward", "rollback", "committed" or "rolled-back"); it is empty
	// for an absent history.
	Phase string
	// PendingOp is the operation of the latest journal's outstanding intent, or empty when no intent is outstanding.
	PendingOp string
	// Torn reports that the latest journal ends in bytes after its last complete event; Phase and PendingOp then
	// describe the complete prefix only.
	Torn bool
}

// HistoryProblem is why a migration history cannot be used.
type HistoryProblem string

// The problems of a history that cannot be used.
const (
	// HistoryUnreadable means the migration root, or a directory above it, could not be opened or listed.
	HistoryUnreadable HistoryProblem = "unreadable"
	// HistoryInvalid means an entry of the root is not a journal, or a journal could not be read or replayed.
	HistoryInvalid HistoryProblem = "invalid"
	// HistoryAmbiguous means an older journal is unfinished beside a later one.
	HistoryAmbiguous HistoryProblem = "ambiguous"
)

// HistoryError reports a migration history that cannot be used. Path is the failing journal's directory for a journal
// that cannot be read or replayed, and the migration root otherwise; Err is the cause.
type HistoryError struct {
	Problem HistoryProblem
	Path    string
	Err     error
	replay  bool
}

func (e *HistoryError) Error() string { return "migration history " + e.Path + ": " + e.Err.Error() }

func (e *HistoryError) Unwrap() error { return e.Err }

// ReadHistory classifies the migration history below home, the directory that holds the migration root, and changes
// nothing: it opens and validates the root and every published journal exactly as PublisherAllowed does, without a
// lock, and creates, repairs, truncates or removes nothing. Every failure is a *HistoryError. An entry that is not a
// journal named by a valid UTC timestamp is invalid at the root; a journal that cannot be read or replayed is invalid
// at its own directory; an unfinished journal older than another is ambiguous at the root. Otherwise the journal with
// the greatest timestamp decides the state. The classification grants nothing: callers that write repeat their own
// checks under their own lock.
//
// ctx is checked before the root is opened, and again as soon as each synchronous step returns, before its outcome is
// used or the next step starts: after the root is opened, after each batch of names is listed, after each journal is
// read and after each replay. Once it has ended, ReadHistory returns ctx's error itself, whatever the step returned, and
// starts nothing more. An opened root is closed by a deferred call registered before that check. Nothing it starts
// outlives the call.
func ReadHistory(ctx context.Context, home string) (History, error) {
	return readHistory(ctx, home, nil)
}

// ReadNormalHistory reads normal gateway history for an explicit home without taking a lock.
func ReadNormalHistory(ctx context.Context, home, stateDir string) (History, error) {
	if err := ctx.Err(); err != nil {
		return History{}, err
	}
	if stateDir != filepath.Join(home, ".claude", paths.LegacyGatewayDirName) {
		return ReadHistory(ctx, stateDir)
	}
	anchor, err := configanchor.Observe(home)
	if err != nil {
		return History{}, &HistoryError{Problem: HistoryUnreadable, Path: filepath.Join(stateDir, "migration"), Err: err}
	}
	defer func() { _ = anchor.Close() }()
	return readHistory(ctx, stateDir, anchor)
}

// HistoryPermitsPublication reports whether observed legacy history supplies no veto on publication.
// A committed history does not authorize publication over other evidence of a Node installation.
func HistoryPermitsPublication(ctx context.Context, anchor *configanchor.Anchor) (bool, error) {
	_, allowed, err := PublicationHistoryState(ctx, anchor)
	return allowed, err
}

// PublicationHistoryState reports the observed history state and whether it permits publication on the retained anchor.
// It changes nothing and reports observation errors in the publication diagnostic format.
func PublicationHistoryState(ctx context.Context, anchor *configanchor.Anchor) (HistoryState, bool, error) {
	h, err := readHistory(ctx, anchor.LegacyGatewayPath(), anchor)
	if historyErr, ok := errors.AsType[*HistoryError](err); ok {
		switch {
		case historyErr.Problem == HistoryAmbiguous:
			return "", false, fmt.Errorf("migration %w", historyErr.Err)
		case historyErr.replay:
			return "", false, fmt.Errorf("migration journal %s: %w", filepath.Base(historyErr.Path), historyErr.Err)
		default:
			return "", false, historyErr.Err
		}
	}
	return h.State, err == nil && (h.State == HistoryCommitted || h.State == HistoryAbsent), err
}

func readHistory(ctx context.Context, home string, anchor *configanchor.Anchor) (result History, err error) {
	root := filepath.Join(home, "migration")
	if err := checkClean("gateway home", home); err != nil {
		return History{}, &HistoryError{Problem: HistoryUnreadable, Path: root, Err: err}
	}
	if err := ctx.Err(); err != nil {
		return History{}, err
	}
	var dir *migrationRoot
	var found bool
	if anchor == nil {
		dir, found, err = openMigrationRoot(home)
	} else {
		dir, found, err = openAnchoredMigrationRoot(anchor)
		defer func() {
			if err == nil {
				checkErr := anchor.Check()
				if ctxErr := ctx.Err(); ctxErr != nil {
					result, err = History{}, ctxErr
				} else if checkErr != nil {
					result, err = History{}, &HistoryError{Problem: HistoryUnreadable, Path: root, Err: checkErr}
				}
			}
		}()
	}
	if dir != nil {
		defer dir.close()
	}
	if err := ctx.Err(); err != nil {
		return History{}, err
	}
	if err != nil {
		return History{}, &HistoryError{Problem: HistoryUnreadable, Path: root, Err: err}
	}
	if !found {
		return History{State: HistoryAbsent}, nil
	}
	var (
		latest      string
		latestAt    time.Time
		latestState JournalState
	)
	for {
		if err := ctx.Err(); err != nil {
			return History{}, err
		}
		names, listErr := dir.nextNames(listBatch)
		if err := ctx.Err(); err != nil {
			return History{}, err
		}
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return History{}, err
			}
			if strings.HasPrefix(name, preparingPrefix) {
				continue
			}
			at, err := time.Parse(journalNameLayout, name)
			if err != nil || at.Format(journalNameLayout) != name {
				return History{}, &HistoryError{Problem: HistoryInvalid, Path: root, Err: fmt.Errorf("migration root entry %q is not a journal named by a valid UTC timestamp", name)}
			}
			journal := filepath.Join(root, name)
			manifest, events, err := dir.readJournal(name)
			if err := ctx.Err(); err != nil {
				return History{}, err
			}
			if err != nil {
				return History{}, &HistoryError{Problem: HistoryInvalid, Path: journal, Err: err}
			}
			state, err := InspectJournal(manifest, events)
			if err := ctx.Err(); err != nil {
				return History{}, err
			}
			if err != nil {
				return History{}, &HistoryError{Problem: HistoryInvalid, Path: journal, Err: err, replay: true}
			}
			older, olderState := name, state
			if latest == "" || at.After(latestAt) {
				older, olderState = latest, latestState
				latest, latestAt, latestState = name, at, state
			}
			if older != "" && unfinished(olderState) {
				return History{}, &HistoryError{Problem: HistoryAmbiguous, Path: root, Err: fmt.Errorf("journal %s is unfinished but %s is later", older, latest)}
			}
		}
		if errors.Is(listErr, io.EOF) {
			break
		}
		if listErr != nil {
			return History{}, &HistoryError{Problem: HistoryUnreadable, Path: root, Err: listErr}
		}
	}
	h := History{Phase: latestState.Phase, PendingOp: latestState.PendingOp, Torn: latestState.Torn}
	switch {
	case latest == "":
		return History{State: HistoryAbsent}, nil
	case unfinished(latestState):
		h.State = HistoryUnfinished
	case latestState.Phase == phaseCommitted:
		h.State = HistoryCommitted
	default:
		h.State = HistoryRolledBack
	}
	return h, nil
}
