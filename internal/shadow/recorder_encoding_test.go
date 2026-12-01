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

package shadow

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/worker/sentry"
)

const (
	srecTSup1    = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	srecTSup2    = "a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2"
	srecTWorker1 = "b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1"
)

func srecTMakePrivateDir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
}

func srecTHMAC(key []byte, domain, raw string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(domain))
	mac.Write([]byte{0})
	mac.Write([]byte(raw))
	return hex.EncodeToString(mac.Sum(nil))
}

func srecTTopKeys(t *testing.T, line []byte) []string {
	t.Helper()
	dec := jsontext.NewDecoder(bytes.NewReader(line))
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != '{' {
		t.Fatalf("expected JSON object in %q: %v", line, err)
	}
	var keys []string
	for dec.PeekKind() != '}' {
		k, err := dec.ReadToken()
		if err != nil || k.Kind() != '"' {
			t.Fatalf("expected key token in %q: %v", line, err)
		}
		keys = append(keys, k.String())
		if _, err := dec.ReadValue(); err != nil {
			t.Fatalf("expected value in %q: %v", line, err)
		}
	}
	return keys
}

func srecTRecordClose(t *testing.T, r *Recorder) {
	t.Helper()
	if r == nil {
		return
	}
	srepTRecover(t, func() {
		if err := r.Close(); err != nil {
			t.Errorf("close recorder: %v", err)
		}
	})
}

func TestSoakEncoding(t *testing.T) {
	t.Run("OpenRecorderLockAndResume", func(t *testing.T) {
		tests := map[string]struct {
			run func(t *testing.T)
		}{
			"success: fresh stateDir creates soak.key 0600, logs 0700, run-open, and rejects concurrent owner": {
				run: func(t *testing.T) {
					stateDir := filepath.Join(t.TempDir(), "state")
					srecTMakePrivateDir(t, stateDir)

					var rec *Recorder
					var openErr error
					if !srepTRecover(t, func() { rec, openErr = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if openErr != nil {
						t.Fatalf("OpenRecorder: %v", openErr)
					}
					defer srecTRecordClose(t, rec)

					keyPath := filepath.Join(stateDir, "soak.key")
					keyInfo, err := os.Stat(keyPath)
					if err != nil {
						t.Fatalf("stat soak.key: %v", err)
					}
					if keyInfo.Mode().Perm() != 0o600 || keyInfo.Size() != 32 {
						t.Errorf("soak.key mode=%#o size=%d, want 0600 size 32", keyInfo.Mode().Perm(), keyInfo.Size())
					}
					logsInfo, err := os.Stat(filepath.Join(stateDir, "logs"))
					if err != nil {
						t.Fatalf("stat logs: %v", err)
					}
					if !logsInfo.IsDir() || logsInfo.Mode().Perm() != 0o700 {
						t.Errorf("logs mode=%#o isDir=%v, want 0700 dir", logsInfo.Mode().Perm(), logsInfo.IsDir())
					}
					logPath := filepath.Join(stateDir, "logs", "soak.jsonl")
					logInfo, err := os.Stat(logPath)
					if err != nil {
						t.Fatalf("stat soak.jsonl: %v", err)
					}
					if logInfo.Mode().Perm() != 0o600 {
						t.Errorf("soak.jsonl mode=%#o, want 0600", logInfo.Mode().Perm())
					}

					keyBefore, err := os.ReadFile(keyPath)
					if err != nil {
						t.Fatal(err)
					}
					logBefore, err := os.ReadFile(logPath)
					if err != nil {
						t.Fatal(err)
					}

					var second *Recorder
					var dupErr error
					if !srepTRecover(t, func() { second, dupErr = OpenRecorder(stateDir, srecTSup2) }) {
						return
					}
					if dupErr == nil {
						srecTRecordClose(t, second)
						t.Fatal("second OpenRecorder succeeded while StateRoot lock was held")
					}
					keyAfter, err := os.ReadFile(keyPath)
					if err != nil {
						t.Fatal(err)
					}
					logAfter, err := os.ReadFile(logPath)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(keyBefore, keyAfter) || !bytes.Equal(logBefore, logAfter) {
						t.Error("contended OpenRecorder modified soak.key or soak.jsonl")
					}
				},
			},
			"success: interrupted initialization reuses lone verified 32-byte soak.key when log is empty": {
				run: func(t *testing.T) {
					stateDir := filepath.Join(t.TempDir(), "state")
					srecTMakePrivateDir(t, stateDir)
					wantKey := bytes.Repeat([]byte{0x42}, 32)
					keyPath := filepath.Join(stateDir, "soak.key")
					if err := os.WriteFile(keyPath, wantKey, 0o600); err != nil {
						t.Fatal(err)
					}
					if err := os.Chmod(keyPath, 0o600); err != nil {
						t.Fatal(err)
					}

					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("OpenRecorder with lone verified soak.key: %v", err)
					}
					defer srecTRecordClose(t, rec)

					gotKey, err := os.ReadFile(keyPath)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(gotKey, wantKey) {
						t.Errorf("soak.key replaced during interrupted-init recovery")
					}
				},
			},
			"error: missing or wrong-length soak.key on nonempty log is refused without truncation": {
				run: func(t *testing.T) {
					for name, keyBytes := range map[string][]byte{
						"missing": nil,
						"short":   bytes.Repeat([]byte{0x11}, 31),
						"long":    bytes.Repeat([]byte{0x22}, 33),
					} {
						t.Run(name, func(t *testing.T) {
							stateDir := filepath.Join(t.TempDir(), "state")
							srecTMakePrivateDir(t, stateDir)
							srecTMakePrivateDir(t, filepath.Join(stateDir, "logs"))
							wantLog := []byte(`{"v":1,"run":"5a1b2c3d4e5f60718293a4b5c6d7e8f9","supervisor":"` + srecTSup1 + `","seq":1,"time":"2026-11-01T00:00:00Z","kind":"lifecycle","event":"run-open","worker":null,"cause":null,"order":1}` + "\n")
							logPath := filepath.Join(stateDir, "logs", "soak.jsonl")
							if err := os.WriteFile(logPath, wantLog, 0o600); err != nil {
								t.Fatal(err)
							}
							if err := os.Chmod(logPath, 0o600); err != nil {
								t.Fatal(err)
							}
							if keyBytes != nil {
								keyPath := filepath.Join(stateDir, "soak.key")
								if err := os.WriteFile(keyPath, keyBytes, 0o600); err != nil {
									t.Fatal(err)
								}
								if err := os.Chmod(keyPath, 0o600); err != nil {
									t.Fatal(err)
								}
							}

							var rec *Recorder
							var err error
							if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup2) }) {
								return
							}
							if err == nil {
								srecTRecordClose(t, rec)
								t.Fatal("OpenRecorder succeeded despite invalid soak.key on nonempty log")
							}
							gotLog, readErr := os.ReadFile(logPath)
							if readErr != nil || !bytes.Equal(gotLog, wantLog) {
								t.Errorf("soak.jsonl changed on refused resume (err=%v)", readErr)
							}
						})
					}
				},
			},
			"error: invalid supervisor generation or missing stateDir is refused": {
				run: func(t *testing.T) {
					base := t.TempDir()
					goodDir := filepath.Join(base, "good")
					srecTMakePrivateDir(t, goodDir)
					missingDir := filepath.Join(base, "missing")

					cases := []struct {
						dir, sup string
					}{
						{goodDir, ""},
						{goodDir, "not-a-generation"},
						{goodDir, strings.ToUpper(srecTSup1)},
						{missingDir, srecTSup1},
					}
					for _, tc := range cases {
						var rec *Recorder
						var err error
						if !srepTRecover(t, func() { rec, err = OpenRecorder(tc.dir, tc.sup) }) {
							return
						}
						if err == nil {
							srecTRecordClose(t, rec)
							t.Errorf("OpenRecorder(%q, %q) succeeded, want error", tc.dir, tc.sup)
						}
					}
				},
			},
			"success: restart appends monotonically without truncating or rewriting run-open": {
				run: func(t *testing.T) {
					stateDir := filepath.Join(t.TempDir(), "state")
					srecTMakePrivateDir(t, stateDir)

					var rec1 *Recorder
					var err error
					if !srepTRecover(t, func() { rec1, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("first OpenRecorder: %v", err)
					}
					ctx := t.Context()
					if err := rec1.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"supervisor-exit","cause":"clean"}}`)); err != nil {
						srecTRecordClose(t, rec1)
						t.Fatalf("first checkpoint: %v", err)
					}
					if err := rec1.Close(); err != nil {
						t.Fatalf("first Close: %v", err)
					}

					key1, err := os.ReadFile(filepath.Join(stateDir, "soak.key"))
					if err != nil {
						t.Fatal(err)
					}
					prefix, err := os.ReadFile(filepath.Join(stateDir, "logs", "soak.jsonl"))
					if err != nil {
						t.Fatal(err)
					}

					var rec2 *Recorder
					if !srepTRecover(t, func() { rec2, err = OpenRecorder(stateDir, srecTSup2) }) {
						return
					}
					if err != nil {
						t.Fatalf("second OpenRecorder: %v", err)
					}
					defer srecTRecordClose(t, rec2)
					if err := rec2.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"supervisor-exit","cause":"clean"}}`)); err != nil {
						t.Fatalf("second checkpoint: %v", err)
					}

					key2, err := os.ReadFile(filepath.Join(stateDir, "soak.key"))
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(key1, key2) {
						t.Error("soak.key changed across restart")
					}
					full, err := os.ReadFile(filepath.Join(stateDir, "logs", "soak.jsonl"))
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.HasPrefix(full, prefix) || len(full) <= len(prefix) {
						t.Fatalf("restart did not append strictly after prior checkpoint prefix")
					}
					lines := strings.Split(strings.TrimSuffix(string(full), "\n"), "\n")
					var runOpenCount int
					var runID string
					for i, line := range lines {
						if !evidenceSyntax([]byte(line)) {
							t.Fatalf("line %d failed evidenceSyntax", i+1)
						}
						rec, ok := decodeEvidenceRecord([]byte(line))
						if !ok {
							t.Fatalf("line %d failed decodeEvidenceRecord", i+1)
						}
						if rec.seq != uint64(i+1) {
							t.Errorf("line %d seq=%d, want %d", i+1, rec.seq, i+1)
						}
						if runID == "" {
							runID = rec.run
						} else if rec.run != runID {
							t.Errorf("line %d run=%q, want %q", i+1, rec.run, runID)
						}
						if rec.lifecycle && rec.event == "run-open" {
							runOpenCount++
						}
					}
					if runOpenCount != 1 {
						t.Errorf("run-open count=%d, want 1", runOpenCount)
					}
				},
			},
			"success: resumes over an unsealed prefix without prior supervisor-exit": {
				run: func(t *testing.T) {
					stateDir := filepath.Join(t.TempDir(), "state")
					srecTMakePrivateDir(t, stateDir)

					var rec1 *Recorder
					var err error
					if !srepTRecover(t, func() { rec1, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("first OpenRecorder: %v", err)
					}
					if _, err := rec1.OpenRequest(t.Context()); err != nil {
						srecTRecordClose(t, rec1)
						t.Fatalf("OpenRequest: %v", err)
					}
					if err := rec1.Close(); err != nil {
						t.Fatalf("first Close: %v", err)
					}
					prefix, err := os.ReadFile(filepath.Join(stateDir, "logs", "soak.jsonl"))
					if err != nil {
						t.Fatal(err)
					}

					var rec2 *Recorder
					if !srepTRecover(t, func() { rec2, err = OpenRecorder(stateDir, srecTSup2) }) {
						return
					}
					if err != nil {
						t.Fatalf("resume over unsealed prefix: %v", err)
					}
					defer srecTRecordClose(t, rec2)
					if err := rec2.Record(t.Context(), jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"stop-request","cause":null}}`)); err != nil {
						t.Fatalf("stop-request after resume: %v", err)
					}
					full, err := os.ReadFile(filepath.Join(stateDir, "logs", "soak.jsonl"))
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.HasPrefix(full, prefix) || len(full) <= len(prefix) {
						t.Error("unsealed resume truncated or failed to append to soak.jsonl")
					}
				},
			},
			"error: partial final line in soak.jsonl is refused on resume without truncation": {
				run: func(t *testing.T) {
					stateDir := filepath.Join(t.TempDir(), "state")
					srecTMakePrivateDir(t, stateDir)
					srecTMakePrivateDir(t, filepath.Join(stateDir, "logs"))

					keyPath := filepath.Join(stateDir, "soak.key")
					if err := os.WriteFile(keyPath, bytes.Repeat([]byte{0x33}, 32), 0o600); err != nil {
						t.Fatal(err)
					}
					if err := os.Chmod(keyPath, 0o600); err != nil {
						t.Fatal(err)
					}
					torn := []byte(`{"v":1,"run":"5a1b2c3d4e5f60718293a4b5c6d7e8f9","supervisor":"` + srecTSup1 + `","seq":1,"time":"2026-11-01T00:00:00Z","kind":"lifecycle","event":"run-open","worker":null,"cause":null,"order":1}` + "\n" + `{"v":1,"run":`)
					logPath := filepath.Join(stateDir, "logs", "soak.jsonl")
					if err := os.WriteFile(logPath, torn, 0o600); err != nil {
						t.Fatal(err)
					}
					if err := os.Chmod(logPath, 0o600); err != nil {
						t.Fatal(err)
					}

					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup2) }) {
						return
					}
					if err == nil {
						srecTRecordClose(t, rec)
						t.Fatal("OpenRecorder succeeded despite partial final line in soak.jsonl")
					}
					gotLog, readErr := os.ReadFile(logPath)
					if readErr != nil || !bytes.Equal(gotLog, torn) {
						t.Errorf("soak.jsonl altered on refused partial-line resume (err=%v)", readErr)
					}
				},
			},
		}
		for name, tt := range tests {
			t.Run(name, tt.run)
		}
	})

	t.Run("HashIdentifiers", func(t *testing.T) {
		key := bytes.Repeat([]byte{0x5a}, 32)
		setupDir := func(t *testing.T, keyData []byte) string {
			t.Helper()
			dir := filepath.Join(t.TempDir(), "state")
			srecTMakePrivateDir(t, dir)
			if keyData != nil {
				p := filepath.Join(dir, "soak.key")
				if err := os.WriteFile(p, keyData, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(p, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			return dir
		}

		tests := map[string]struct {
			keyData                        []byte
			session                        string
			agent                          *string
			enabled                        bool
			wantSession, wantAgent, wantSK *string
			wantErr                        bool
		}{
			"success: enabled session and agent compute all three domain-separated HMACs": {
				keyData:     key,
				session:     "session-alpha",
				agent:       new("agent-beta"),
				enabled:     true,
				wantSession: new(srecTHMAC(key, "session", "session-alpha")),
				wantAgent:   new(srecTHMAC(key, "agent", "agent-beta")),
				wantSK:      new(srecTHMAC(key, "sentry", sentry.SessionKey(true, "session-alpha", new("agent-beta")))),
			},
			"success: nil agent keeps agentHash nil while hashing sentry key with null": {
				keyData:     key,
				session:     "session-alpha",
				agent:       nil,
				enabled:     true,
				wantSession: new(srecTHMAC(key, "session", "session-alpha")),
				wantAgent:   nil,
				wantSK:      new(srecTHMAC(key, "sentry", sentry.SessionKey(true, "session-alpha", nil))),
			},
			"success: empty string agent hashes empty bytes and differs from nil agent sentry key": {
				keyData:     key,
				session:     "session-alpha",
				agent:       new(""),
				enabled:     true,
				wantSession: new(srecTHMAC(key, "session", "session-alpha")),
				wantAgent:   new(srecTHMAC(key, "agent", "")),
				wantSK:      new(srecTHMAC(key, "sentry", sentry.SessionKey(true, "session-alpha", new("")))),
			},
			"success: disabled sentry returns null sentryHash while keeping sessionHash and agentHash": {
				keyData:     key,
				session:     "session-alpha",
				agent:       new("agent-beta"),
				enabled:     false,
				wantSession: new(srecTHMAC(key, "session", "session-alpha")),
				wantAgent:   new(srecTHMAC(key, "agent", "agent-beta")),
				wantSK:      nil,
			},
			"success: empty session returns null sessionHash and sentryHash": {
				keyData:     key,
				session:     "",
				agent:       new("agent-beta"),
				enabled:     true,
				wantSession: nil,
				wantAgent:   new(srecTHMAC(key, "agent", "agent-beta")),
				wantSK:      nil,
			},
			"success: invalid UTF-8 session returns null sessionHash and sentryHash": {
				keyData:     key,
				session:     "\xff\xfe",
				agent:       new("agent-beta"),
				enabled:     true,
				wantSession: nil,
				wantAgent:   new(srecTHMAC(key, "agent", "agent-beta")),
				wantSK:      nil,
			},
			"success: invalid UTF-8 agent returns null agentHash and sentryHash": {
				keyData:     key,
				session:     "session-alpha",
				agent:       new("\xff"),
				enabled:     true,
				wantSession: new(srecTHMAC(key, "session", "session-alpha")),
				wantAgent:   nil,
				wantSK:      nil,
			},
			"error: missing soak.key returns error": {
				keyData: nil,
				session: "session-alpha",
				agent:   nil,
				enabled: true,
				wantErr: true,
			},
			"error: short soak.key returns error": {
				keyData: bytes.Repeat([]byte{0x5a}, 31),
				session: "session-alpha",
				agent:   nil,
				enabled: true,
				wantErr: true,
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				dir := setupDir(t, tt.keyData)
				var gotSess, gotAgent, gotSentry *string
				var err error
				if !srepTRecover(t, func() {
					gotSess, gotAgent, gotSentry, err = HashIdentifiers(dir, tt.session, tt.agent, tt.enabled)
				}) {
					return
				}
				if (err != nil) != tt.wantErr {
					t.Fatalf("HashIdentifiers err=%v, wantErr=%v", err, tt.wantErr)
				}
				if tt.wantErr {
					if gotSess != nil || gotAgent != nil || gotSentry != nil {
						t.Errorf("expected all-nil hashes on error, got (%v, %v, %v)", gotSess, gotAgent, gotSentry)
					}
					return
				}
				if diff := gocmp.Diff(tt.wantSession, gotSess); diff != "" {
					t.Errorf("sessionHash mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantAgent, gotAgent); diff != "" {
					t.Errorf("agentHash mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantSK, gotSentry); diff != "" {
					t.Errorf("sentryHash mismatch (-want +got):\n%s", diff)
				}
			})
		}
	})

	t.Run("WireOrderSecrecyAndForgedInput", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		srecTMakePrivateDir(t, stateDir)

		var rec *Recorder
		var err error
		if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
			return
		}
		if err != nil {
			t.Fatalf("OpenRecorder: %v", err)
		}
		defer srecTRecordClose(t, rec)

		ctx := t.Context()
		reqID, err := rec.OpenRequest(ctx)
		if err != nil {
			t.Fatalf("OpenRequest: %v", err)
		}

		// Record full lifecycle and request sequence, including an unknown model and unknown stopReason.
		secretModel := "unrecognized-secret-model-xyz"
		secretStop := "unrecognized-secret-stop-reason"
		secretSess := "raw-secret-session-token-999"
		secretAgent := "raw-secret-agent-token-888"
		sessHash, agentHash, sentryHash, err := HashIdentifiers(stateDir, secretSess, &secretAgent, true)
		if err != nil || sessHash == nil || agentHash == nil || sentryHash == nil {
			t.Fatalf("HashIdentifiers failed: (%v, %v, %v, %v)", sessHash, agentHash, sentryHash, err)
		}

		records := []string{
			fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-start","cause":null}}`, srecTWorker1),
			fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, reqID, srecTWorker1),
			fmt.Sprintf(`{"op":"prepare-submission","id":%q,"worker":%q,"data":{"cause":"initial"}}`, reqID, srecTWorker1),
			fmt.Sprintf(`{"op":"submission","id":%q,"worker":%q,"data":{"cause":"initial","backend":"anthropic","provider":null,"model":%q}}`, reqID, srecTWorker1, secretModel),
			fmt.Sprintf(`{"op":"sentry","id":%q,"worker":%q,"data":{"key":%q,"modelKey":"grok-4.7","route":"other","enabled":true,"event":"admission","u":null,"completed":false,"trigger":100000,"before":"absent","after":"armed-low","refused":false}}`, reqID, srecTWorker1, *sentryHash),
			fmt.Sprintf(`{"op":"finish","id":%q,"worker":%q,"data":{"session":%q,"agent":%q,"backend":"anthropic","provider":null,"model":%q,"phase":"ordinary","status":200,"outcome":"ok","stopReason":%q,"inputTokens":10,"outputTokens":20,"compaction":null,"sentry":{"key":%q,"modelKey":"grok-4.7","route":"other","enabled":true,"trigger":100000,"before":"absent","after":"armed-low","refused":false}}}`, reqID, srecTWorker1, *sessHash, *agentHash, secretModel, secretStop, *sentryHash),
			fmt.Sprintf(`{"op":"terminal","id":%q,"worker":null,"data":{"outcome":"ok","status":200}}`, reqID),
			fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-exit","cause":"clean"}}`, srecTWorker1),
			`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"supervisor-exit","cause":"clean"}}`,
		}
		for i, payload := range records {
			if err := rec.Record(ctx, jsontext.Value(payload)); err != nil {
				t.Fatalf("Record[%d]: %v", i, err)
			}
		}

		rawLog, err := os.ReadFile(filepath.Join(stateDir, "logs", "soak.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		for _, secret := range []string{secretModel, secretStop, secretSess, secretAgent} {
			if bytes.Contains(rawLog, []byte(secret)) {
				t.Errorf("soak.jsonl leaked raw secret string %q", secret)
			}
		}

		lines := strings.Split(strings.TrimSuffix(string(rawLog), "\n"), "\n")
		if len(lines) != 6 {
			t.Fatalf("got %d log lines, want 6 (run-open, request-open, worker-start, request, worker-exit, supervisor-exit)", len(lines))
		}

		wantKeyOrders := [][]string{
			{"v", "run", "supervisor", "seq", "time", "kind", "event", "worker", "cause", "order"},
			{"v", "run", "supervisor", "seq", "time", "kind", "event", "worker", "cause", "order", "id"},
			{"v", "run", "supervisor", "seq", "time", "kind", "event", "worker", "cause", "order"},
			{"v", "run", "supervisor", "seq", "time", "kind", "id", "session", "agent", "backend", "provider", "model", "phase", "status", "outcome", "stopReason", "inputTokens", "outputTokens", "compaction", "sentry", "deliveries", "submissions"},
			{"v", "run", "supervisor", "seq", "time", "kind", "event", "worker", "cause", "order"},
			{"v", "run", "supervisor", "seq", "time", "kind", "event", "worker", "cause", "order", "requests", "records", "open"},
		}
		for i, line := range lines {
			if !evidenceSyntax([]byte(line)) {
				t.Fatalf("line %d failed evidenceSyntax", i)
			}
			decoded, ok := decodeEvidenceRecord([]byte(line))
			if !ok {
				t.Fatalf("line %d failed decodeEvidenceRecord", i)
			}
			if diff := gocmp.Diff(wantKeyOrders[i], srecTTopKeys(t, []byte(line))); diff != "" {
				t.Errorf("line %d key order mismatch (-want +got):\n%s", i, diff)
			}
			if i == 3 && decoded.request != nil {
				if decoded.request.model != nil {
					t.Errorf("unrecognized model=%q, want null", *decoded.request.model)
				}
				if decoded.request.stopReason == nil || *decoded.request.stopReason != "unknown" {
					t.Errorf("unrecognized stopReason=%v, want \"unknown\"", decoded.request.stopReason)
				}
			}
		}

		// Caller-forged envelope fields, unknown op, and >1 MiB records must be rejected.
		oversized := `{"op":"lifecycle","id":null,"worker":null,"data":{"event":"stop-request","cause":null,"pad":"` + strings.Repeat("a", reportMaxRecord) + `"}}`
		for name, bad := range map[string]string{
			"error: forged v/run/seq":       `{"v":1,"run":"5a1b2c3d4e5f60718293a4b5c6d7e8f9","seq":99,"op":"lifecycle","id":null,"worker":null,"data":{"event":"stop-request","cause":null}}`,
			"error: forged envelope order":  `{"op":"lifecycle","id":null,"worker":null,"order":999,"data":{"event":"stop-request","cause":null}}`,
			"error: forged run-open op":     `{"op":"run-open","id":null,"worker":null,"data":{}}`,
			"error: unknown op":             `{"op":"unknown-op","id":null,"worker":null,"data":{}}`,
			"error: record exceeding 1 MiB": oversized,
		} {
			t.Run(name, func(t *testing.T) {
				if err := rec.Record(ctx, jsontext.Value(bad)); err == nil {
					t.Errorf("Record accepted forbidden input %s", name)
				}
			})
		}

		// Check private key file mode wasn't weakened.
		info, err := os.Stat(filepath.Join(stateDir, "soak.key"))
		if err != nil || info.Mode().Perm() != fs.FileMode(0o600) {
			t.Errorf("soak.key mode=%v err=%v, want 0600", info, err)
		}
	})
}
