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

package setup

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/zchee/claude-model-gateway/internal/controlauth"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

const (
	controlRequestTimeout = 2 * time.Second
	drainPollInterval     = 50 * time.Millisecond
	unownedExitSettle     = 3 * time.Second
)

func newLocalHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:              nil,
			DialContext:        (&net.Dialer{}).DialContext,
			DisableKeepAlives:  true,
			DisableCompression: true,
		},
	}
}

func handoffGuardianRestart(
	ctx context.Context,
	lc Lifecycle,
	authority ownership.Authority,
	stateDir string,
	stableCmd string,
	publicPort uint16,
	drainMS float64,
	logOut io.Writer,
) (preserveRunning bool, err error) {
	owner, err := authority.Resolve(ctx, "guardian", publicPort)
	if err != nil {
		return false, fmt.Errorf("could not restart shim supervisor: %w", err)
	}
	if owner.Class == ownership.Unowned {
		return false, nil
	}
	if owner.Class != ownership.Ours {
		return false, fmt.Errorf("could not restart shim supervisor: %s", owner.Reason)
	}

	original := owner.Record
	headers, err := controlauth.RequestHeaders(filepath.Join(stateDir, "control-token"))
	if err != nil {
		return false, fmt.Errorf("could not restart shim supervisor: %w", err)
	}

	client := lc.HTTPClient
	if client == nil {
		ownClient := newLocalHTTPClient()
		defer ownClient.CloseIdleConnections()
		client = ownClient
	}

	drainSec := ceilSeconds(time.Duration(drainMS) * time.Millisecond)
	_, _ = fmt.Fprintf(logOut, "model-gateway: restarting shim without dropping its listener; waiting up to %ds for in-flight requests.\n", drainSec)

	restartBody, err := json.Marshal(struct {
		Script string `json:"script"`
	}{Script: stableCmd})
	if err != nil {
		return false, fmt.Errorf("could not restart shim supervisor: %w", err)
	}

	baseURL := "http://127.0.0.1:" + strconv.Itoa(int(publicPort))
	if err := selfinstall.CheckAdmittedEvidence(ctx); err != nil {
		return false, err
	}
	status, err := postControlJSON(ctx, client, baseURL+"/restart", headers, restartBody)
	if err != nil {
		return false, errors.New("could not restart shim supervisor: restart request failed")
	}
	if status == http.StatusAccepted {
		return true, selfinstall.CheckAdmittedEvidence(ctx)
	}
	if status != http.StatusNotFound {
		return false, fmt.Errorf("could not restart shim supervisor: restart endpoint returned %d", status)
	}

	_, _ = fmt.Fprintln(logOut, "model-gateway: upgrading the legacy shim to a supervised listener; this one transition reconnects live sessions.")
	return handleLegacyRestart404(ctx, client, authority, baseURL, headers, publicPort, original, drainMS, logOut)
}

func handleLegacyRestart404(
	ctx context.Context,
	client *http.Client,
	authority ownership.Authority,
	baseURL string,
	headers http.Header,
	publicPort uint16,
	original procinfo.Record,
	drainMS float64,
	logOut io.Writer,
) (bool, error) {
	nextOwner, err := authority.Resolve(ctx, "guardian", publicPort)
	if err != nil {
		return false, fmt.Errorf("could not restart shim supervisor: %w", err)
	}

	switch nextOwner.Class {
	case ownership.Unowned:
		return false, handleUnownedAfter404(ctx, authority, original)
	case ownership.Ours:
		if !sameGuardianRecord(original, nextOwner.Record) {
			return false, fmt.Errorf("could not restart shim supervisor: shim supervisor changed before drain (was PID %d, now PID %d)", original.PID, nextOwner.PID)
		}
	default:
		return false, fmt.Errorf("could not restart shim supervisor: %s", nextOwner.Reason)
	}

	drainDur := time.Duration(drainMS) * time.Millisecond
	drainSec := ceilSeconds(drainDur)
	_, _ = fmt.Fprintf(logOut, "model-gateway: restarting shim. It stopped accepting new requests and is waiting up to %ds for in-flight requests to finish.\n", drainSec)

	body, err := json.Marshal(struct {
		Timeout int `json:"timeout"`
	}{Timeout: int(drainMS)})
	if err != nil {
		return false, fmt.Errorf("could not restart shim supervisor: %w", err)
	}

	if err := selfinstall.CheckAdmittedEvidence(ctx); err != nil {
		return false, err
	}
	drainStatus, drainErr := postControlJSON(ctx, client, baseURL+"/drain", headers, body)
	switch {
	case drainErr != nil:
		_, _ = fmt.Fprintln(logOut, "model-gateway: could not ask the shim to drain (drain request failed); force-stopping it.")
		return false, forceStopOriginal(ctx, authority, publicPort, original)
	case drainStatus != http.StatusAccepted:
		_, _ = fmt.Fprintf(logOut, "model-gateway: could not ask the shim to drain (drain endpoint returned %d); force-stopping it.\n", drainStatus)
		return false, forceStopOriginal(ctx, authority, publicPort, original)
	}

	exited, err := pollDrainExit(ctx, authority, original, drainDur)
	if err != nil {
		return false, fmt.Errorf("could not restart shim supervisor: %w", err)
	}
	if exited {
		_, _ = fmt.Fprintln(logOut, "model-gateway: in-flight shim requests finished; restarting shim.")
		_, _ = authority.Records.RemoveIfContext(ctx, "guardian", original)
		return false, nil
	}

	_, _ = fmt.Fprintf(logOut, "model-gateway: shim drain timed out after %ds; force-stopping it.\n", drainSec)
	return false, forceStopOriginal(ctx, authority, publicPort, original)
}

func handleUnownedAfter404(ctx context.Context, authority ownership.Authority, original procinfo.Record) error {
	probe := authority.NativeProbe()
	deadline := time.Now().Add(unownedExitSettle)
	ticker := time.NewTicker(drainPollInterval)
	defer ticker.Stop()

	for {
		gone, idErr := checkOriginalExited(ctx, probe, original)
		if gone {
			_, _ = authority.Records.RemoveIfContext(ctx, "guardian", original)
			return nil
		}
		if !time.Now().Before(deadline) {
			if idErr == nil {
				return fmt.Errorf("could not restart shim supervisor: shim supervisor PID %d closed its listener without exiting", original.PID)
			}
			return fmt.Errorf("could not restart shim supervisor: shim supervisor PID %d could not be confirmed exited: %w", original.PID, idErr)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("could not restart shim supervisor: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func pollDrainExit(ctx context.Context, authority ownership.Authority, original procinfo.Record, drainDur time.Duration) (bool, error) {
	probe := authority.NativeProbe()
	deadline := time.Now().Add(drainDur)
	ticker := time.NewTicker(drainPollInterval)
	defer ticker.Stop()

	for {
		if gone, _ := checkOriginalExited(ctx, probe, original); gone {
			return true, nil
		}
		if !time.Now().Before(deadline) {
			gone, _ := checkOriginalExited(ctx, probe, original)
			return gone, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-ticker.C:
		}
	}
}

func forceStopOriginal(ctx context.Context, authority ownership.Authority, publicPort uint16, original procinfo.Record) error {
	owner, err := authority.Resolve(ctx, "guardian", publicPort)
	if err != nil {
		return fmt.Errorf("could not restart shim supervisor: %w", err)
	}

	switch owner.Class {
	case ownership.Ours:
		if !sameGuardianRecord(original, owner.Record) {
			return fmt.Errorf("could not restart shim supervisor: shim supervisor PID %d was replaced by PID %d before force-stop", original.PID, owner.PID)
		}
		if err := selfinstall.CheckAdmittedEvidence(ctx); err != nil {
			return err
		}
		if err := authority.Stop(ctx, "guardian", original); err != nil {
			return fmt.Errorf("could not restart shim supervisor: %w", err)
		}
		return nil
	case ownership.Unowned:
		gone, idErr := checkOriginalExited(ctx, authority.NativeProbe(), original)
		if gone {
			_, _ = authority.Records.RemoveIfContext(ctx, "guardian", original)
			return nil
		}
		if idErr != nil {
			return fmt.Errorf("could not restart shim supervisor: could not confirm state of shim supervisor PID %d: %w", original.PID, idErr)
		}
		rec, rerr := authority.Records.ReadContext(ctx, "guardian")
		if rerr != nil {
			return fmt.Errorf("could not restart shim supervisor: %w", rerr)
		}
		if !sameGuardianRecord(original, rec) {
			return fmt.Errorf("could not restart shim supervisor: shim supervisor record changed before force-stop (expected PID %d, stored PID %d)", original.PID, rec.PID)
		}
		if err := selfinstall.CheckAdmittedEvidence(ctx); err != nil {
			return err
		}
		if err := authority.Stop(ctx, "guardian", original); err != nil {
			return fmt.Errorf("could not restart shim supervisor: %w", err)
		}
		return nil
	default:
		return fmt.Errorf("could not restart shim supervisor: %s (original PID %d)", owner.Reason, original.PID)
	}
}

func checkOriginalExited(ctx context.Context, probe procinfo.Probe, original procinfo.Record) (bool, error) {
	probeCtx, cancel := context.WithTimeout(ctx, probe.Timeout())
	defer cancel()
	id, err := probe.Identity(probeCtx, original.PID)
	if errors.Is(err, fs.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !originalMatchesIdentity(original, id) {
		return true, nil
	}
	return false, nil
}

func originalMatchesIdentity(original procinfo.Record, id procinfo.Identity) bool {
	if id.PID != original.PID || original.StartToken == "" || id.StartToken != original.StartToken {
		return false
	}
	if procinfo.LegacyStart(id.Birth) != original.StartedAt {
		return false
	}
	if strings.Join(id.Argv, " ") != original.Command {
		return false
	}
	if id.Image.DirectFromExecutable && (id.Image.Device != original.Image.Device || id.Image.Inode != original.Image.Inode) {
		return false
	}
	return true
}

func sameGuardianRecord(a, b procinfo.Record) bool {
	return a.PID == b.PID &&
		a.StartToken == b.StartToken &&
		a.StartedAt == b.StartedAt &&
		a.Command == b.Command &&
		a.Generation == b.Generation &&
		a.Image == b.Image &&
		a.Port == b.Port
}

func postControlJSON(ctx context.Context, client *http.Client, urlStr string, headers http.Header, body []byte) (int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, controlRequestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, urlStr, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	for k, vals := range headers {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func ceilSeconds(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	sec := int64(d / time.Second)
	if d%time.Second != 0 {
		sec++
	}
	return sec
}
