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

// Package shimevidence collects the port-classification, health and guardian-record evidence shared by shimstate
// readings and launch decisions without retaining two reads of the supervisor record.
package shimevidence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const recordName = "guardian"

// Reader configures one combined shim-state and guardian-record reading.
type Reader[H any] struct {
	Authority   ownership.Authority
	Processes   ownership.Processes
	PublicPort  uint16
	HealthPort  uint16
	Warn        io.Writer
	FetchHealth func(context.Context, uint16) *H
	HealthOK    func(*H) bool
	// ReadOnly makes the reading change nothing it observes: the holder is classified with Authority.ObserveReadOnly,
	// an unowned port's guardian record is read with Store.ReadAuthoritativeReadOnly, and a record whose process is
	// proven gone or replaced is shown as no supervisor but is neither retired nor reported on Warn. The zero value
	// reads and retires as Authority.Resolve and the store's ordinary reads do.
	ReadOnly bool
}

// Result is one reading's evidence together with the usable guardian record selected for a replace-stop, if any.
type Result[H any] struct {
	Owner ownership.Owner
	// Affirmative is set, on a read-only reading only, when Owner rests on affirmative evidence of the current holder
	// (ownership.Observation); it is false whenever the classification failed and Owner was replaced here.
	Affirmative       bool
	Health            *H
	RecordedPID       int
	RecordedStartedAt string
	Expected          procinfo.Record
}

// Collect classifies the public port holder and fetches health concurrently, then reads and checks any unowned
// guardian record once, retiring it if proven gone (unless the reader is read-only) and otherwise returning it in
// Expected for callers that replace it.
func Collect[H any](ctx context.Context, r Reader[H]) Result[H] {
	resolveCtx, cancelResolve := context.WithCancel(ctx)
	defer cancelResolve()
	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()
	var (
		owner                    ownership.Owner
		affirmative              bool
		err                      error
		health                   *H
		resolvePanic, fetchPanic any
		wg                       sync.WaitGroup
	)
	if r.PublicPort == 0 {
		owner = ownership.Owner{Class: ownership.Unowned}
	} else {
		wg.Go(func() {
			defer func() {
				if p := recover(); p != nil {
					resolvePanic = p
					cancelFetch()
				}
			}()
			if r.ReadOnly {
				var observed ownership.Observation
				observed, err = r.Authority.ObserveReadOnly(resolveCtx, recordName, r.PublicPort)
				owner, affirmative = observed.Owner, observed.Affirmative
				return
			}
			owner, err = r.Authority.Resolve(resolveCtx, recordName, r.PublicPort)
		})
	}
	if r.FetchHealth != nil && r.HealthPort != 0 {
		wg.Go(func() {
			defer func() {
				if p := recover(); p != nil {
					fetchPanic = p
					cancelResolve()
				}
			}()
			health = r.FetchHealth(fetchCtx, r.HealthPort)
		})
	}
	wg.Wait()
	if resolvePanic != nil {
		panic(resolvePanic)
	}
	if fetchPanic != nil {
		panic(fetchPanic)
	}

	if err != nil {
		// Every failed classification is one holder that could not be established, whatever the error returned
		// beside it.
		affirmative = false
		observed := "unknown"
		if owner.PID != 0 {
			observed = strconv.Itoa(owner.PID)
		}
		owner = ownership.Owner{
			Class:  ownership.Unknown,
			PID:    owner.PID,
			Cause:  "unidentified",
			Reason: fmt.Sprintf("could not confirm the owner of :%d (last observed PID %s); the owning process could not be identified as this model-gateway install; left the listener untouched", r.PublicPort, observed),
		}
	}

	var recordedPID int
	var recordedStartedAt string
	var expected procinfo.Record
	switch owner.Class {
	case ownership.Ours:
		// A healthy supervisor of this root needs no record for display, while a replace-stop still targets the
		// classified publication; a starting one takes its start from that same classified record without re-reading.
		expected = owner.Record
		if r.HealthOK == nil || !r.HealthOK(health) {
			recordedPID = owner.Record.PID
			recordedStartedAt = owner.Record.StartedAt
		}
	case ownership.Unowned:
		if ctx.Err() != nil {
			break
		}
		if rec, ok := readGuardian(ctx, r.Authority, r.ReadOnly); ok {
			pid, startedAt, kept := sampleGuardian(ctx, r, rec)
			recordedPID = pid
			recordedStartedAt = startedAt
			if kept {
				expected = rec
			}
		}
	}
	return Result[H]{
		Owner:             owner,
		Affirmative:       affirmative,
		Health:            health,
		RecordedPID:       recordedPID,
		RecordedStartedAt: recordedStartedAt,
		Expected:          expected,
	}
}

func readGuardian(ctx context.Context, auth ownership.Authority, readOnly bool) (procinfo.Record, bool) {
	if readOnly {
		rec, err := auth.Records.ReadAuthoritativeReadOnly(ctx, recordName)
		return rec, err == nil
	}
	rec, err := auth.Records.ReadContext(ctx, recordName)
	if err != nil && !errors.Is(err, procinfo.ErrMirrorRepair) {
		return procinfo.Record{}, false
	}
	return rec, true
}

func sampleGuardian[H any](ctx context.Context, r Reader[H], rec procinfo.Record) (pid int, startedAt string, kept bool) {
	if ctx.Err() != nil {
		return rec.PID, rec.StartedAt, true
	}
	p := r.Processes
	if p == nil {
		p = r.Authority.NativeProbe()
	}
	budget := r.Authority.NativeProbe().Timeout()
	// The sample's deadline is the earlier of the caller's reported deadline and the budget from now. Passing that
	// earlier deadline itself, rather than a later one, makes WithDeadline arm a timer of its own, so that a caller
	// whose Done never reports its passed deadline still ends the sample; the deferred cancel stops that timer.
	limit := time.Now().Add(budget)
	if reported, ok := ctx.Deadline(); ok && reported.Before(limit) {
		limit = reported
	}
	sampleCtx, cancel := context.WithDeadline(ctx, limit)
	defer cancel()
	deadline, _ := sampleCtx.Deadline()
	// The clock is compared as well as both contexts: a deadline can pass before its timer has recorded it.
	timely := func() bool { return ctx.Err() == nil && sampleCtx.Err() == nil && time.Now().Before(deadline) }
	// Checked again after the configuration lookup, which runs arbitrary code and takes time, and immediately before
	// the sample: a caller that ended meanwhile, or a deadline already passed, starts no sample.
	if !timely() {
		return rec.PID, rec.StartedAt, true
	}
	id, err := p.Identity(sampleCtx, rec.PID)
	accepted := timely()
	cancel()
	if !accepted {
		return rec.PID, rec.StartedAt, true
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		if !r.ReadOnly {
			retireGuardian(ctx, r.Authority, r.Warn, rec, fmt.Sprintf("PID %d is gone", rec.PID))
		}
		return 0, "", false
	case err == nil && rec.StartToken != "" && id.StartToken != "" && id.StartToken != rec.StartToken:
		command := strings.Join(id.Argv, " ")
		if command == "" {
			command = "not a gateway process"
		}
		if !r.ReadOnly {
			retireGuardian(ctx, r.Authority, r.Warn, rec, fmt.Sprintf("PID %d no longer belongs to this gateway: %s", rec.PID, command))
		}
		return 0, "", false
	}
	return rec.PID, rec.StartedAt, true
}

func retireGuardian(ctx context.Context, auth ownership.Authority, warn io.Writer, rec procinfo.Record, reason string) {
	if ctx.Err() != nil {
		return
	}
	removed, _ := auth.Records.RemoveIfContext(ctx, recordName, rec)
	if removed && warn != nil {
		_, _ = fmt.Fprintf(warn, "model-gateway: pid record %s retired because %s\n", recordName, reason)
	}
}
