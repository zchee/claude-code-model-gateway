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

package launch

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/zchee/claude-model-gateway/internal/controlauth"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

const (
	// stopObservationBudget is the one deadline of each observation the command stop makes against the clock: the
	// wait for a recorded supervisor whose listener is closed, counted from the start of that wait, and everything
	// observed after a proven self-stop, counted from the return of the self-stop exchange.
	stopObservationBudget = 30 * time.Second
	// stopUnconfirmed is the result of every stop whose supervisor proved this state root's token and was asked to
	// stop itself: an accepted request is not proof of an exit, and nothing observed afterwards is correlated to that
	// supervisor's lifetime.
	stopUnconfirmed = "stop completion unconfirmed"
)

// stop is the body of Stop; ctx carries the lifecycle lock.
//
// The stop marker is published first, under the start fence: a supervisor admits a worker start only while it holds
// that fence and finds no marker, so once the marker is published no start is admitted. Nothing is classified or
// observed before the publication and the fence's release have both succeeded, and a failure of either is returned
// unchanged. The holder of the public port is classified next, and its class decides the rest.
func (g Gateway) stop(ctx context.Context) (string, error) {
	fence, err := lifecycle.NewStartFence(g.StateDir)
	if err != nil {
		return "", err
	}
	if err := publishUnderFence(ctx, fence.Acquire, func() error {
		if err := g.checkLegacy(ctx); err != nil {
			return err
		}
		return g.files().Stop()
	}); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var owner ownership.Owner
	if g.PublicPort == 0 {
		owner = ownership.Owner{Class: ownership.Unowned}
	} else {
		var resolveErr error
		owner, resolveErr = g.Authority.Resolve(ctx, guardianRecord, g.PublicPort)
		// A classification the caller's end interrupted is not a finding about the holder.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if resolveErr != nil {
			owner = unidentifiedOwner(g.PublicPort, owner.PID)
		}
	}
	if err := g.checkLegacy(ctx); err != nil {
		return "", err
	}
	switch owner.Class {
	case ownership.Foreign, ownership.LegacyNode:
		// The marker stays: the user asked for the stop, even though this holder may not be acted on. Writing the
		// refusal can take time: the caller is checked again before the refusal is returned.
		line := g.refuse(owner.Reason)
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return line, nil
	case ownership.Unknown, ownership.PortOwned:
		return g.stopSelf(ctx, owner.Reason)
	case ownership.Ours, ownership.Unowned:
		return g.stopRecorded(ctx, owner)
	}
	return "", fmt.Errorf("the holder of :%d has the unrecognized ownership class %q; nothing was signalled", g.PublicPort, owner.Class)
}

// refuse writes the refusal of a holder that may not be stopped to Output as one line, with one prefix and a final
// period, and returns that line's text for the caller to print on its error stream. The reason is made one line here,
// once, so that both streams carry the same line: a reason can hold a line break, since it can name a path that has
// one. A CRLF pair is one break, and a lone CR and a lone LF are one break each; each becomes "; ".
func (g Gateway) refuse(reason string) string {
	line := strings.NewReplacer("\r\n", "; ", "\r", "; ", "\n", "; ").Replace(reason)
	_, _ = fmt.Fprintf(g.Output, "model-gateway: %s.\n", line)
	return line
}

// stopSelf asks a holder that no record of this state root names to stop itself, but only when this state root has a
// control token: the holder must prove that it holds that token before the stop is sent, and the request is sent at
// most once. Without a token, or when the holder does not prove itself, the holder is refused and the refusal is
// journaled; reason is the refusal when no exchange said otherwise.
//
// The exchange's error is classified in this order, because one error can match both a protocol outcome and the
// caller's end: an acknowledged or a proven but unacknowledged stop gives the fixed unconfirmed result, whatever
// happened to the caller; otherwise an ended caller gets its own error, checked after the error has been matched; then
// an unproven listener is refused with the exchange's own text, which names the process its health reported; any other
// error is returned as it is. The caller is checked again after the refusal is written and after it is journaled.
func (g Gateway) stopSelf(ctx context.Context, reason string) (string, error) {
	token, err := controlauth.ReadToken(filepath.Join(g.StateDir, "control-token"))
	// The token was read by pathname: the bound state directory is checked before the token is used.
	if scopeErr := g.checkScope(); scopeErr != nil {
		return "", scopeErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	if err == nil && token != "" {
		exchange := g.StopSelf
		if exchange == nil {
			exchange = ownership.StopSelf
		}
		_, exchangeErr := exchange(ctx, g.PublicPort, token)
		// The one deadline of everything observed after a proof is counted from the exchange's return.
		deadline := time.Now().Add(stopObservationBudget)
		// An admitted proof is latched before anything else is looked at.
		if exchangeErr == nil || errors.Is(exchangeErr, ownership.ErrStopUnacknowledged) {
			return stopUnconfirmed, g.afterProof(ctx, deadline)
		}
		// Matching the error can take time: the caller is checked before the next match and after it, before either
		// disposition.
		if err := ctx.Err(); err != nil {
			return "", err
		}
		unproven := errors.Is(exchangeErr, ownership.ErrUnproven)
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if !unproven {
			return "", exchangeErr
		}
		reason = exchangeErr.Error()
	}
	// Rendering the exchange's error can take time: the caller is checked again before anything is written.
	if err := ctx.Err(); err != nil {
		return "", err
	}
	line := g.refuse(reason)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	g.files().Record("stop-owner-unknown", map[string]any{"component": "stop", "pid": os.Getpid(), "outcome": "owner-unknown"})
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return line, nil
}

// afterProof observes what follows a proven self-stop, until deadline: whether the public port is released and then,
// when it was released in time, one read of the supervisor record. Nothing it observes changes the result, which is
// fixed already, and nothing is adopted, removed or signalled: the observation is not correlated to the stopped
// supervisor's lifetime, so neither a free port nor a record read afterwards proves what became of it.
//
// It returns the caller's error when the caller has ended, and nil otherwise. Once the caller has ended or the
// deadline has passed, it starts nothing more. Only a connection refusal returned in time establishes the release.
// The record is read only from its authoritative file, under a lock wait that ends at the same deadline, so the read
// neither repairs nor touches the record's decimal mirror; what it returns is not looked at.
func (g Gateway) afterProof(ctx context.Context, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	unreleased, err := g.recordedStop().awaitRelease(ctx, 0, deadline)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	// The port was not seen released in time: no record is read.
	if err != nil || unreleased != "" {
		return nil
	}
	obs, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if observationOver(obs, deadline) {
		return nil
	}
	_, _ = g.Authority.Records.ReadAuthoritativeContext(obs, guardianRecord)
	return ctx.Err()
}

// stopRecorded stops this state root's supervisor, then its remaining worker, then its proxy, each by its record. The
// first failure ends the stop and the names after it are not visited.
//
// The supervisor is the one the classification chose: for Ours, the record that classified it, never a later read;
// for Unowned, the first usable record read now, which is disposed of by the closed-listener rule within its own
// deadline and is never signalled. A supervisor record read later can confirm, reject or retire that publication; it
// never becomes the target, and after the supervisor the stop visits only the worker and the proxy. A worker or proxy
// record that is absent or cannot be read is skipped: nothing is signalled on the strength of its decimal mirror
// alone.
func (g Gateway) stopRecorded(ctx context.Context, owner ownership.Owner) (string, error) {
	s := g.recordedStop()
	switch owner.Class {
	case ownership.Ours:
		if text, err := g.stopName(ctx, s, guardianRecord, owner.Record); text != "" || err != nil {
			return text, err
		}
	case ownership.Unowned:
		exp, err := s.Read(ctx, guardianRecord)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if recordPresent(err) {
			// The wait's deadline is counted from its start, here.
			if text, err := s.closedListener(ctx, exp, time.Now().Add(stopObservationBudget)); text != "" || err != nil {
				return text, err
			}
		}
	}
	for _, name := range [...]string{"shim", "proxy"} {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		rec, err := s.Read(ctx, name)
		// An ended caller is never read as an absent record.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if !recordPresent(err) {
			continue
		}
		if text, err := g.stopName(ctx, s, name, rec); text != "" || err != nil {
			return text, err
		}
	}
	// The last stop's own checks precede its return: a caller that ended after them is not given a complete stop.
	return "", ctx.Err()
}

// stopName stops the process exp of the record name, exp being the publication the caller selected. It returns the
// empty text when exp's lifetime is gone, the failure text of the stop otherwise, and the caller's error when the
// caller ended; the caller is checked after every call, before its result is interpreted.
//
// One preliminary sample comes first. When it proves exp's lifetime gone, no request is made or journaled and only
// exp's own publication is retired. Otherwise the intent to ask for the stop is journaled and the stop is asked for
// once, never again. A stop that found exp's record absent, or found it gone when it re-read it once, samples exp's
// process number once more, and only a proven exit lets exp's publication be retired and the stop go on; a record that
// is still there, or a read that cannot tell, keeps the ownership failure.
func (g Gateway) stopName(ctx context.Context, s recordedStop, name string, exp procinfo.Record) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id, err := s.Processes.Identity(ctx, exp.PID)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	if lifetimeGone(exp, id, err) {
		return g.retireGone(ctx, s, name, exp)
	}
	// Unwrapping the sample's error can take time: the caller is checked again before the intent is journaled.
	if err := ctx.Err(); err != nil {
		return "", err
	}
	g.requested(name, exp)
	// Journaling can take time: the caller is checked again before the stop is asked for.
	if err := ctx.Err(); err != nil {
		return "", err
	}
	stopErr := s.Stop(ctx, name, exp)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	if stopErr == nil {
		return "", nil
	}
	// Matching the error against the sentinels and rendering it can take time: the caller is checked again before a
	// failure is reported.
	fail := func() (string, error) {
		failure := stopFailure(name, g.PublicPort, exp.PID, stopErr)
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return failure, nil
	}
	if !errors.Is(stopErr, ownership.ErrNotOwned) {
		return fail()
	}
	// The stop's entry read wraps an absence; its last check before a signal reports a changed record without saying
	// whether it is gone, so that case is told apart by one more read.
	if !errors.Is(stopErr, fs.ErrNotExist) {
		// Matching the error can take time: the caller is checked before the read is started.
		if err := ctx.Err(); err != nil {
			return "", err
		}
		_, readErr := s.Read(ctx, name)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if recordPresent(readErr) || !errors.Is(readErr, fs.ErrNotExist) {
			return fail()
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id, err = s.Processes.Identity(ctx, exp.PID)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	if !lifetimeGone(exp, id, err) {
		return fail()
	}
	return g.retireGone(ctx, s, name, exp)
}

// retireGone retires the record name of exp, whose lifetime is proven gone, only while the store still names exp's
// publication: a record published meanwhile is another lifetime's and is kept. Removing nothing is a success. The
// caller is checked before the removal's result is interpreted, so a removal that returns after the caller ended is
// never taken as a success.
func (g Gateway) retireGone(ctx context.Context, s recordedStop, name string, exp procinfo.Record) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	_, err := s.RemoveIf(ctx, name, exp)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	if err != nil {
		// A failure of the store is an unfinished stop, never a judgment about the process. Rendering the error's text
		// can take time: the caller is checked again before the failure is reported.
		failure := unfinishedText(componentName(name), g.PublicPort, exp.PID, err)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return failure, nil
	}
	return "", nil
}

// requested journals the controller's intent to ask for the stop of exp, the process of the record name. It records
// the intent, not a delivery: the stop may still decide not to signal.
func (g Gateway) requested(name string, exp procinfo.Record) {
	g.requestedFor("stop", name, exp)
}

// requestedFor journals the controller's intent for op to ask for the stop of exp under record name.
func (g Gateway) requestedFor(op, name string, exp procinfo.Record) {
	component := name
	if name == guardianRecord {
		component = "supervisor"
	}
	g.files().Record(op+"-"+component+"-stop-requested", map[string]any{
		"component": "controller",
		"pid":       os.Getpid(),
		"child":     map[string]any{"component": component, "pid": exp.PID},
		"signal":    "SIGTERM",
	})
}

// recordedStop returns the common recorded-stop helper wired to this Gateway's authority and record store. Every
// identity sample the stop takes goes through the Authority's own probe, so that the classification, the stops and
// the command's own samples share one source of evidence.
func (g Gateway) recordedStop() recordedStop {
	processes := g.Authority.Processes
	if processes == nil {
		processes = procinfo.New(nil)
	}
	return recordedStop{
		Port:          g.PublicPort,
		StableCommand: g.StableCommand,
		Processes:     processes,
		Warn:          g.Error,
		Stop:          g.Authority.Stop,
		Read:          g.Authority.Records.ReadContext,
		RemoveIf:      g.Authority.Records.RemoveIfContext,
		Dial:          (&net.Dialer{}).DialContext,
		Wait:          pauseFor,
		Requested:     func(exp procinfo.Record) { g.requested(guardianRecord, exp) },
	}
}

// pauseFor pauses for d, or until ctx ends, when it returns ctx's error.
func pauseFor(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// unidentifiedOwner is the owner of a public port whose classification failed: one holder that could not be
// established, whatever the classification returned beside its error, named by the process number it last observed.
func unidentifiedOwner(port uint16, pid int) ownership.Owner {
	observed := "unknown"
	if pid != 0 {
		observed = strconv.Itoa(pid)
	}
	return ownership.Owner{
		Class:  ownership.Unknown,
		PID:    pid,
		Cause:  "unidentified",
		Reason: fmt.Sprintf("could not confirm the owner of :%d (last observed PID %s); the owning process could not be identified as this model-gateway install; left the listener untouched", port, observed),
	}
}
