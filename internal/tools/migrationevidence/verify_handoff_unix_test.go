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

package main

import (
	"bytes"
	json "encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func buildTestOraclePipe(t *testing.T, s *privVerTSpecimen, stageDev, stageIno uint64, observerUID uint32) (*os.File, func()) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	payload := privateOraclePayload{
		Schema:               1,
		RunID:                s.source.runID,
		Attempt:              s.source.attempt,
		StageDev:             stageDev,
		StageIno:             stageIno,
		RecipeDigest:         s.source.recipeDigest,
		ObserverUID:          observerUID,
		ExpectedServiceUID:   s.oracle.ExpectedServiceUID,
		ExpectedRunner:       s.oracle.ExpectedRunner,
		ExpectedOS:           s.oracle.ExpectedOS,
		ExpectedGo:           s.oracle.ExpectedGo,
		ExpectedNode:         s.oracle.ExpectedNode,
		ExpectedAjv:          s.oracle.ExpectedAjv,
		ExpectedSourceCommit: s.oracle.ExpectedSourceCommit,
		ExpectedSourceTree:   s.oracle.ExpectedSourceTree,
		ExpectedPluginTree:   s.oracle.ExpectedPluginTree,
		ExpectedPackage:      s.oracle.ExpectedPackage,
		ExpectedUnit:         s.oracle.ExpectedUnit,
		ExpectedFilterDigest: s.oracle.ExpectedFilterDigest,
		MinProjectionRows:    s.oracle.MinProjectionRows,
	}
	data, err := json.Marshal(&payload)
	if err != nil {
		_ = r.Close()
		_ = w.Close()
		t.Fatalf("marshal oracle payload: %v", err)
	}
	data = append(data, '\n')
	if _, err := w.Write(data); err != nil {
		_ = r.Close()
		_ = w.Close()
		t.Fatalf("write oracle pipe: %v", err)
	}
	_ = w.Close()
	return r, func() { _ = r.Close() }
}

func TestRunVerifyDescriptorHandoff(t *testing.T) {
	t.Run("error: unset observer env refuses with fixed message", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		t.Setenv(observerFDEnv, "")
		t.Setenv(oracleFDEnv, "")
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyFromEnv(inv, &stderr)
		if got != statusRefused {
			t.Fatalf("status = %d, want %d", got, statusRefused)
		}
		const want = "migration-evidence: the independent checks of the stage are not available; nothing is verified\n"
		if stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
		if _, err := os.Lstat(filepath.Join(s.fx.evidence, "status")); !os.IsNotExist(err) {
			t.Fatalf("status file must not be created, stat err=%v", err)
		}
	})

	t.Run("error: invalid descriptor number refuses", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		t.Setenv(observerFDEnv, "99999")
		t.Setenv(oracleFDEnv, "99998")
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyFromEnv(inv, &stderr)
		if got != statusRefused {
			t.Fatalf("status = %d, want %d", got, statusRefused)
		}
		const want = "migration-evidence: the independent checks of the stage are not available; nothing is verified\n"
		if stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
	})

	t.Run("error: non-0700 observation root is refused", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		if err := os.Chmod(s.observation, 0o755); err != nil {
			t.Fatalf("chmod observation: %v", err)
		}
		oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno, uint32(os.Geteuid()))
		defer cleanup()
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr)
		if got != statusRefused {
			t.Fatalf("status = %d, want %d", got, statusRefused)
		}
		if stderr.String() != "migration-evidence: invalid observation source\n" {
			t.Fatalf("stderr = %q, want invalid observation source", stderr.String())
		}
	})

	t.Run("error: stage inode mismatch in oracle is refused", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno+1, uint32(os.Geteuid()))
		defer cleanup()
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr)
		if got != statusRefused {
			t.Fatalf("status = %d, want %d", got, statusRefused)
		}
		if stderr.String() != "migration-evidence: invalid observation source\n" {
			t.Fatalf("stderr = %q, want invalid observation source", stderr.String())
		}
	})

	t.Run("success: authentic preopened observation root and oracle pipe verify specimen", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno, uint32(os.Geteuid()))
		defer cleanup()
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr)
		if got != 0 {
			t.Fatalf("status = %d, want 0 (stderr=%q)", got, stderr.String())
		}
		if stderr.Len() != 0 {
			t.Fatalf("stderr = %q, want empty", stderr.String())
		}
		statusData, err := os.ReadFile(filepath.Join(s.fx.evidence, "status"))
		if err != nil {
			t.Fatalf("read status: %v", err)
		}
		if string(statusData) != privateExpectedStatus {
			t.Fatalf("status = %q, want %q", string(statusData), privateExpectedStatus)
		}
		var st unix.Stat_t
		if err := unix.Lstat(filepath.Join(s.fx.evidence, "status"), &st); err != nil {
			t.Fatalf("lstat status: %v", err)
		}
		if uint32(st.Mode)&0o7777 != 0o600 || uint64(st.Nlink) != 1 {
			t.Fatalf("status mode=%#o nlink=%d, want 0600 and 1", uint32(st.Mode)&0o7777, st.Nlink)
		}
	})

	t.Run("success: stable role accepts migration hard-link count > 1 while non-stable rejects", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		linked := strings.Replace(string(s.records["images.jsonl"]), `"nlink":1`, `"nlink":2`, 2)
		privVerTRewriteFile(t, s.observation, "images.jsonl", []byte(linked), s.fx)
		oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno, uint32(os.Geteuid()))
		defer cleanup()
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		if got := runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr); got != 0 {
			t.Fatalf("stable nlink=2 status = %d, want 0 (stderr=%q)", got, stderr.String())
		}

		s2 := privVerTNewGoldenSpecimen(t)
		nonStable := strings.Replace(string(s2.records["images.jsonl"]), `"role":"stable"`, `"role":"launcher"`, 1)
		nonStable = strings.Replace(nonStable, `"nlink":1`, `"nlink":2`, 2)
		privVerTRewriteFile(t, s2.observation, "images.jsonl", []byte(nonStable), s2.fx)
		oraclePipe2, cleanup2 := buildTestOraclePipe(t, s2, s2.source.stageDev, s2.source.stageIno, uint32(os.Geteuid()))
		defer cleanup2()
		var stderr2 bytes.Buffer
		inv2 := invocation{
			operation: operationVerify,
			evidence:  s2.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s2.stage,
		}
		if got := runVerifyWithDescriptors(inv2, int(s2.source.root.Fd()), int(oraclePipe2.Fd()), &stderr2); got != statusRefused {
			t.Fatalf("non-stable nlink=2 status = %d, want %d", got, statusRefused)
		}
		if stderr2.String() != "migration-evidence: "+privateClassFileMismatch+"\n" {
			t.Fatalf("stderr = %q, want file observation mismatch", stderr2.String())
		}
	})

	t.Run("success: forced-old slot validates go health port against main slot ports and rejects arbitrary port", func(t *testing.T) {
		runWithPort := func(healthPort string) (int, string) {
			s := privVerTNewGoldenSpecimen(t)
			forcedSlot := strings.Replace(string(s.records["slots.jsonl"]), `"slot":"main","purpose":"main"`, `"slot":"forced-clone","purpose":"forced-old"`, 1)
			forcedSlot = strings.Replace(forcedSlot, `[41001,41002,41003,41004]`, `[42001,42002,42003,42004]`, 1)
			privVerTRewriteFile(t, s.observation, "slots.jsonl", append(bytes.Clone(s.records["slots.jsonl"]), []byte(forcedSlot)...), s.fx)

			forcedState := strings.Replace(string(s.records["states.jsonl"]), `"slot":"main"`, `"slot":"forced-clone"`, 1)
			forcedState = strings.Replace(forcedState, `"port":41001`, `"port":`+healthPort, 1)
			privVerTRewriteFile(t, s.observation, "states.jsonl", []byte(forcedState), s.fx)

			oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno, uint32(os.Geteuid()))
			defer cleanup()
			var stderr bytes.Buffer
			inv := invocation{
				operation: operationVerify,
				evidence:  s.fx.evidence,
				revision:  rehEvTRevision,
				stage:     s.stage,
			}
			return runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr), stderr.String()
		}

		if code, errOut := runWithPort("41001"); code != 0 {
			t.Fatalf("forced-old with main slot port status = %d, want 0 (stderr=%q)", code, errOut)
		}
		if code, errOut := runWithPort("43001"); code != statusRefused || errOut != "migration-evidence: "+privateClassLifecycleMismatch+"\n" {
			t.Fatalf("forced-old with arbitrary port status=%d stderr=%q, want lifecycle mismatch", code, errOut)
		}
	})
}
