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

//go:build process && (linux || darwin)

package shadow

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const (
	srecTW2             = "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2"
	srecTMaxFrame       = 65536
	srecTQueueLimit     = 64
	srecTFrameTimeout   = 10 * time.Second
	srecTCorrelationFD  = 7
	srecTWorkerHelper   = "shadow-worker"
	srecTStandaloneHelp = "shadow-standalone"
	srecTOrdinaryHelper = "ordinary-mode"
)

func TestGatewayFixtureHelper(t *testing.T) {
	helpers := map[string]gatewaytest.HelperFunc{
		srecTWorkerHelper: func(t testing.TB, args []string) {
			if len(args) != 5 {
				t.Fatalf("worker helper args=%d, want 5", len(args))
			}
			sock := os.NewFile(srecTCorrelationFD, "shadow-worker-socket")
			if sock == nil {
				t.Fatal("missing correlation fd 7")
			}
			defer func() { _ = sock.Close() }()

			soType, err := unix.GetsockoptInt(int(sock.Fd()), unix.SOL_SOCKET, unix.SO_TYPE)
			if err != nil || soType != unix.SOCK_STREAM {
				t.Fatalf("fd 7 is not a stream socket (type=%d err=%v)", soType, err)
			}
			sa, err := unix.Getsockname(int(sock.Fd()))
			if err != nil {
				t.Fatalf("fd 7 getsockname: %v", err)
			}
			if _, ok := sa.(*unix.SockaddrUnix); !ok {
				t.Fatalf("fd 7 socket family %T, want *unix.SockaddrUnix", sa)
			}

			ch, err := Accept(t.Context(), args[0], args[1], sock)
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer func() {
				if err := ch.Close(); err != nil {
					t.Errorf("channel close: %v", err)
				}
			}()

			reqID := args[2]
			peerPort, err := strconv.ParseUint(args[3], 10, 16)
			if err != nil {
				t.Fatal(err)
			}
			workerPort, err := strconv.ParseUint(args[4], 10, 16)
			if err != nil {
				t.Fatal(err)
			}
			gotID, err := ch.Consume(t.Context(), uint16(peerPort), uint16(workerPort))
			if err != nil {
				t.Fatalf("Consume: %v", err)
			}
			if gotID != reqID {
				t.Fatalf("Consume id=%q, want %q", gotID, reqID)
			}
			order0, err := ch.Observe(t.Context(), "prepare-submission", gotID, jsontext.Value(`{"cause":"initial"}`))
			if err != nil || order0 != 0 {
				t.Fatalf("prepare-submission=(%d, %v), want (0, nil)", order0, err)
			}
			order1, err := ch.Observe(t.Context(), "submission", gotID, jsontext.Value(`{"cause":"initial","backend":"anthropic","provider":null,"model":"claude-sonnet-4-5"}`))
			if err != nil || order1 == 0 {
				t.Fatalf("submission=(%d, %v), want (>0, nil)", order1, err)
			}
			order2, err := ch.Observe(t.Context(), "finish", gotID, jsontext.Value(`{"session":null,"agent":null,"backend":"anthropic","provider":null,"model":"claude-sonnet-4-5","phase":"ordinary","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":10,"outputTokens":5,"compaction":null,"sentry":{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false}}`))
			if err != nil || order2 != 0 {
				t.Fatalf("finish=(%d, %v), want (0, nil)", order2, err)
			}
		},
		srecTStandaloneHelp: func(t testing.TB, args []string) {
			if len(args) != 2 {
				t.Fatalf("standalone helper args=%d, want 2", len(args))
			}
			rec, err := OpenRecorder(args[0], args[1])
			if err == nil {
				_ = rec.Close()
				t.Fatal("standalone OpenRecorder succeeded while supervisor held StateRoot lock")
			}
		},
		srecTOrdinaryHelper: func(t testing.TB, args []string) {
			if len(args) != 1 {
				t.Fatalf("ordinary helper args=%d, want 1", len(args))
			}
			// Ordinary mode never inherits a connected Unix stream socket at fd 7.
			if sa, err := unix.Getsockname(srecTCorrelationFD); err == nil {
				if _, ok := sa.(*unix.SockaddrUnix); ok {
					t.Fatal("ordinary helper unexpectedly inherited a Unix socket on fd 7")
				}
			}
			if _, err := os.Stat(filepath.Join(args[0], "soak.key")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("ordinary mode created soak.key: %v", err)
			}
		},
	}
	gatewaytest.DispatchHelper(t, helpers)
}

func srecTSocketpair(t *testing.T) (sup, worker *os.File) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	unix.CloseOnExec(fds[0])
	sup = os.NewFile(uintptr(fds[0]), "shadow-sup-sock")
	worker = os.NewFile(uintptr(fds[1]), "shadow-worker-sock")
	t.Cleanup(func() {
		_ = sup.Close()
		_ = worker.Close()
	})
	return sup, worker
}

func srecTWriteFrame(t *testing.T, w io.Writer, body []byte) {
	t.Helper()
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(body)))
	if _, err := w.Write(hdr[:]); err != nil {
		t.Fatalf("write frame header: %v", err)
	}
	if _, err := w.Write(body); err != nil {
		t.Fatalf("write frame body: %v", err)
	}
}

func srecTReadFrame(t *testing.T, r io.Reader) []byte {
	t.Helper()
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		t.Fatalf("read frame header: %v", err)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > srecTMaxFrame {
		t.Fatalf("invalid frame length %d", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		t.Fatalf("read frame body: %v", err)
	}
	return buf
}

func srecTSetupState(t *testing.T) string {
	t.Helper()
	stateDir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	return stateDir
}

func TestCorrelationFrames(t *testing.T) {
	t.Run("SubprocessFD7AndStandaloneLock", func(t *testing.T) {
		tests := map[string]struct {
			run func(t *testing.T)
		}{
			"success: supervisor passes socketpair at fd 7 via gatewaytest helper and exchanges correlation frames": {
				run: func(t *testing.T) {
					stateDir := srecTSetupState(t)
					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("OpenRecorder: %v", err)
					}
					defer func() {
						if err := rec.Close(); err != nil {
							t.Errorf("close recorder: %v", err)
						}
					}()

					ctx, cancel := context.WithTimeout(t.Context(), srecTFrameTimeout)
					defer cancel()
					if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-start","cause":null}}`, srecTWorker1))); err != nil {
						t.Fatalf("worker-start: %v", err)
					}
					reqID, err := rec.OpenRequest(ctx)
					if err != nil {
						t.Fatalf("OpenRequest: %v", err)
					}
					if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, reqID, srecTWorker1))); err != nil {
						t.Fatalf("delivery: %v", err)
					}

					supSock, workerSock := srecTSocketpair(t)
					devNull, err := os.Open(os.DevNull)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = devNull.Close() })

					env := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
					cmd, err := env.HelperCommand(t, srecTWorkerHelper, stateDir, srecTWorker1, reqID, "41001", "42001")
					if err != nil {
						t.Fatal(err)
					}
					// RunFixture prepends the working directory at fd 3; three fillers place workerSock at fd 7.
					cmd.ExtraFiles = []*os.File{devNull, devNull, devNull, workerSock}
					var out bytes.Buffer
					cmd.Stdout, cmd.Stderr = &out, &out

					done := make(chan error, 1)
					go func() { done <- env.RunFixtureWithin(cmd, 15*time.Second) }()

					ch, err := rec.Attach(ctx, srecTWorker1, supSock)
					if err != nil {
						_ = supSock.Close()
						runErr := <-done
						t.Fatalf("Attach: %v (helper err=%v, output: %s)", err, runErr, out.String())
					}
					defer func() { _ = ch.Close() }()

					if err := ch.Associate(ctx, reqID, 41001, 42001); err != nil {
						_ = ch.Close()
						_ = supSock.Close()
						runErr := <-done
						t.Fatalf("Associate: %v (helper err=%v, output: %s)", err, runErr, out.String())
					}
					if err := <-done; err != nil {
						t.Fatalf("worker helper failed: %v\n%s", err, out.String())
					}
				},
			},
			"error: standalone OpenRecorder is refused while supervisor holds lock": {
				run: func(t *testing.T) {
					home := t.TempDir()
					stateDir := srecTSetupState(t)
					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("OpenRecorder: %v", err)
					}
					defer func() { _ = rec.Close() }()

					env := gatewaytest.NewEnv(home, nil, nil, nil)
					cmd, err := env.HelperCommand(t, srecTStandaloneHelp, stateDir, srecTSup2)
					if err != nil {
						t.Fatal(err)
					}
					if err := env.RunFixtureWithin(cmd, 10*time.Second); err != nil {
						t.Fatalf("standalone lock refusal helper failed: %v", err)
					}
				},
			},
			"success: ordinary mode helper receives no fd 7 and writes no shadow files": {
				run: func(t *testing.T) {
					home := t.TempDir()
					stateDir := srecTSetupState(t)
					env := gatewaytest.NewEnv(home, nil, nil, nil)
					cmd, err := env.HelperCommand(t, srecTOrdinaryHelper, stateDir)
					if err != nil {
						t.Fatal(err)
					}
					if err := env.RunFixtureWithin(cmd, 10*time.Second); err != nil {
						t.Fatalf("ordinary helper failed: %v", err)
					}
					for _, rel := range []string{"soak.key", "soak.order", filepath.Join("logs", "soak.jsonl")} {
						if _, err := os.Stat(filepath.Join(stateDir, rel)); !errors.Is(err, fs.ErrNotExist) {
							t.Errorf("ordinary mode created %s: %v", rel, err)
						}
					}
				},
			},
		}
		for name, tt := range tests {
			t.Run(name, tt.run)
		}
	})

	t.Run("WireProtocolAndFailures", func(t *testing.T) {
		tests := map[string]struct {
			run func(t *testing.T)
		}{
			"success: Attach, Associate, and Forget emit exact 4-byte BE frames with contiguous n": {
				run: func(t *testing.T) {
					stateDir := srecTSetupState(t)
					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("OpenRecorder: %v", err)
					}
					defer func() { _ = rec.Close() }()

					ctx, cancel := context.WithTimeout(t.Context(), srecTFrameTimeout)
					defer cancel()
					reqID, err := rec.OpenRequest(ctx)
					if err != nil {
						t.Fatalf("OpenRequest: %v", err)
					}

					supSock, peerSock := srecTSocketpair(t)
					var wg sync.WaitGroup
					wg.Go(func() {
						f1 := srecTReadFrame(t, peerSock)
						if diff := gocmp.Diff([]string{"v", "n", "op", "id", "data"}, srecTTopKeys(t, f1)); diff != "" {
							t.Errorf("hello key order (-want +got):\n%s", diff)
						}
						if !bytes.Contains(f1, []byte(`"n":1,"op":"hello","id":null`)) {
							t.Errorf("unexpected hello frame: %s", f1)
						}
						srecTWriteFrame(t, peerSock, []byte(`{"v":1,"ack":1,"order":0}`))

						f2 := srecTReadFrame(t, peerSock)
						wantAssoc := fmt.Sprintf(`{"v":1,"n":2,"op":"associate","id":%q,"data":{"peerPort":50001,"workerPort":51001}}`, reqID)
						if string(f2) != wantAssoc {
							t.Errorf("associate frame=%s, want %s", f2, wantAssoc)
						}
						srecTWriteFrame(t, peerSock, []byte(`{"v":1,"ack":2,"order":0}`))

						f3 := srecTReadFrame(t, peerSock)
						wantForget := fmt.Sprintf(`{"v":1,"n":3,"op":"forget","id":%q,"data":{"peerPort":50001,"workerPort":51001}}`, reqID)
						if string(f3) != wantForget {
							t.Errorf("forget frame=%s, want %s", f3, wantForget)
						}
						srecTWriteFrame(t, peerSock, []byte(`{"v":1,"ack":3,"order":0}`))
					})

					ch, err := rec.Attach(ctx, srecTWorker1, supSock)
					if err != nil {
						_ = peerSock.Close()
						wg.Wait()
						t.Fatalf("Attach: %v", err)
					}
					defer func() { _ = ch.Close() }()
					if err := ch.Associate(ctx, reqID, 50001, 51001); err != nil {
						_ = peerSock.Close()
						wg.Wait()
						t.Fatalf("Associate: %v", err)
					}
					if err := ch.Forget(ctx, reqID, 50001, 51001); err != nil {
						_ = peerSock.Close()
						wg.Wait()
						t.Fatalf("Forget: %v", err)
					}
					wg.Wait()
				},
			},
			"error: Accept refuses wrong worker generation in hello": {
				run: func(t *testing.T) {
					stateDir := srecTSetupState(t)
					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("OpenRecorder: %v", err)
					}
					defer func() { _ = rec.Close() }()

					supPeer, workerSock := srecTSocketpair(t)
					var wg sync.WaitGroup
					wg.Go(func() {
						srecTWriteFrame(t, supPeer, []byte(`{"v":1,"n":1,"op":"hello","id":null,"data":{"run":"5a1b2c3d4e5f60718293a4b5c6d7e8f9","supervisor":"`+srecTSup1+`","worker":"`+srecTW2+`"}}`))
					})
					ctx, cancel := context.WithTimeout(t.Context(), srecTFrameTimeout)
					defer cancel()
					var ch *Channel
					if !srepTRecover(t, func() { ch, err = Accept(ctx, stateDir, srecTWorker1, workerSock) }) {
						_ = supPeer.Close()
						wg.Wait()
						return
					}
					wg.Wait()
					if err == nil {
						_ = ch.Close()
						t.Fatal("Accept succeeded despite mismatched worker generation")
					}
				},
			},
			"error: Consume enforces one-shot tuple consumption and rejects forgotten tuple": {
				run: func(t *testing.T) {
					stateDir := srecTSetupState(t)
					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("OpenRecorder: %v", err)
					}
					defer func() { _ = rec.Close() }()

					ctx, cancel := context.WithTimeout(t.Context(), srecTFrameTimeout)
					defer cancel()
					reqID, err := rec.OpenRequest(ctx)
					if err != nil {
						t.Fatalf("OpenRequest: %v", err)
					}
					supSock, workerSock := srecTSocketpair(t)

					var chWork *Channel
					var acceptErr error
					var wg sync.WaitGroup
					wg.Go(func() {
						chWork, acceptErr = Accept(ctx, stateDir, srecTWorker1, workerSock)
					})
					chSup, err := rec.Attach(ctx, srecTWorker1, supSock)
					if err != nil {
						_ = workerSock.Close()
						wg.Wait()
						t.Fatalf("Attach: %v", err)
					}
					defer func() { _ = chSup.Close() }()
					wg.Wait()
					if acceptErr != nil {
						t.Fatalf("Accept: %v", acceptErr)
					}
					defer func() { _ = chWork.Close() }()

					if err := chSup.Associate(ctx, reqID, 52001, 53001); err != nil {
						t.Fatalf("Associate: %v", err)
					}
					gotID, err := chWork.Consume(ctx, 52001, 53001)
					if err != nil || gotID != reqID {
						t.Fatalf("first Consume=(%q, %v), want (%q, nil)", gotID, err, reqID)
					}

					shortCtx, shortCancel := context.WithTimeout(ctx, 150*time.Millisecond)
					defer shortCancel()
					if _, err := chWork.Consume(shortCtx, 52001, 53001); err == nil {
						t.Fatal("second Consume of same tuple succeeded")
					}

					if err := chSup.Associate(ctx, reqID, 52002, 53002); err != nil {
						t.Fatalf("second Associate: %v", err)
					}
					if err := chSup.Forget(ctx, reqID, 52002, 53002); err != nil {
						t.Fatalf("Forget: %v", err)
					}
					shortCtx2, shortCancel2 := context.WithTimeout(ctx, 150*time.Millisecond)
					defer shortCancel2()
					if _, err := chWork.Consume(shortCtx2, 52002, 53002); err == nil {
						t.Fatal("Consume succeeded for forgotten tuple")
					}
				},
			},
			"error: zero-length, oversized (>65536), truncated, and duplicate-key frames fail": {
				run: func(t *testing.T) {
					stateDir := srecTSetupState(t)
					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("OpenRecorder: %v", err)
					}
					defer func() { _ = rec.Close() }()

					ctx, cancel := context.WithTimeout(t.Context(), srecTFrameTimeout)
					defer cancel()

					for caseName, send := range map[string]func(w *os.File){
						"zero-length": func(w *os.File) {
							_, _ = w.Write([]byte{0, 0, 0, 0})
						},
						"oversized": func(w *os.File) {
							var hdr [4]byte
							binary.BigEndian.PutUint32(hdr[:], srecTMaxFrame+1)
							_, _ = w.Write(hdr[:])
						},
						"truncated": func(w *os.File) {
							var hdr [4]byte
							binary.BigEndian.PutUint32(hdr[:], 40)
							_, _ = w.Write(hdr[:])
							_, _ = w.Write([]byte(`{"v":1,"n":1`))
							_ = w.Close()
						},
						"duplicate-key": func(w *os.File) {
							srecTWriteFrame(t, w, []byte(`{"v":1,"v":1,"n":1,"op":"hello","id":null,"data":{"run":"5a1b2c3d4e5f60718293a4b5c6d7e8f9","supervisor":"`+srecTSup1+`","worker":"`+srecTWorker1+`"}}`))
						},
					} {
						t.Run(caseName, func(t *testing.T) {
							peerSock, workerSock := srecTSocketpair(t)
							var wg sync.WaitGroup
							wg.Go(func() { send(peerSock) })
							var ch *Channel
							var acceptErr error
							if !srepTRecover(t, func() { ch, acceptErr = Accept(ctx, stateDir, srecTWorker1, workerSock) }) {
								_ = peerSock.Close()
								wg.Wait()
								return
							}
							wg.Wait()
							if acceptErr == nil {
								_ = ch.Close()
								t.Errorf("%s frame accepted", caseName)
							}
						})
					}
				},
			},
			"error: queue overflow beyond 64 pending exchanges fails stream and leaves request incomplete": {
				run: func(t *testing.T) {
					stateDir := srecTSetupState(t)
					var rec *Recorder
					var err error
					if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
						return
					}
					if err != nil {
						t.Fatalf("OpenRecorder: %v", err)
					}
					defer func() { _ = rec.Close() }()

					ctx, cancel := context.WithTimeout(t.Context(), srecTFrameTimeout)
					defer cancel()
					reqID, err := rec.OpenRequest(ctx)
					if err != nil {
						t.Fatalf("OpenRequest: %v", err)
					}
					supSock, workerSock := srecTSocketpair(t)
					var peerWG sync.WaitGroup
					peerWG.Go(func() {
						_ = srecTReadFrame(t, workerSock)
						srecTWriteFrame(t, workerSock, []byte(`{"v":1,"ack":1,"order":0}`))
						// Do not read or ack subsequent frames so concurrent Associates exhaust the 64-entry queue.
					})
					ch, err := rec.Attach(ctx, srecTWorker1, supSock)
					if err != nil {
						_ = workerSock.Close()
						peerWG.Wait()
						t.Fatalf("Attach: %v", err)
					}
					peerWG.Wait()

					const total = srecTQueueLimit + 8
					errCh := make(chan error, total)
					var assocWG sync.WaitGroup
					for i := range total {
						assocWG.Go(func() {
							errCh <- ch.Associate(ctx, reqID, uint16(54000+i), 55000)
						})
					}

					// Queue exhaustion must refuse excess calls immediately, well before the 2 s monotonic ack deadline.
					select {
					case overflowErr := <-errCh:
						if overflowErr == nil {
							t.Error("expected queue overflow error, got nil")
						}
					case <-time.After(1500 * time.Millisecond):
						t.Error("queue overflow did not refuse before ack deadline")
					}
					_ = ch.Close()
					_ = workerSock.Close()
					assocWG.Wait()

					if _, admErr := rec.OpenRequest(ctx); admErr == nil {
						t.Error("OpenRequest succeeded after observation stream failed on queue overflow")
					}
					_ = rec.Close()
					var stdout, stderr bytes.Buffer
					if code := ReportFile(stateDir, &stdout, &stderr); code != 1 || stderr.String() != "model-gateway: invalid shadow evidence: incomplete\n" {
						t.Errorf("ReportFile after overflow = (%d, %q, %q), want incomplete", code, stdout.String(), stderr.String())
					}
				},
			},
		}
		for name, tt := range tests {
			t.Run(name, tt.run)
		}
	})
}

func TestRecordConcurrentRequests(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: interleaved completion, worker exit + relay-resend, restart order persistence, and 20-session ReportFile PASS": {
			run: func(t *testing.T) {
				stateDir := srecTSetupState(t)
				var rec *Recorder
				var err error
				if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
					return
				}
				if err != nil {
					t.Fatalf("OpenRecorder: %v", err)
				}

				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()

				supSock1, workSock1 := srecTSocketpair(t)
				var chSup1, chWork1 *Channel
				var wg1 sync.WaitGroup
				wg1.Go(func() {
					var aErr error
					chWork1, aErr = Accept(ctx, stateDir, srecTWorker1, workSock1)
					if aErr != nil {
						t.Errorf("Accept w1: %v", aErr)
					}
				})
				chSup1, err = rec.Attach(ctx, srecTWorker1, supSock1)
				if err != nil {
					_ = workSock1.Close()
					wg1.Wait()
					t.Fatalf("Attach w1: %v", err)
				}
				wg1.Wait()

				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-start","cause":null}}`, srecTWorker1))); err != nil {
					t.Fatalf("worker-start w1: %v", err)
				}

				// Open R1 (Codex) then R2 (Anthropic) concurrently; R2 finishes before R1.
				r1, err := rec.OpenRequest(ctx)
				if err != nil {
					t.Fatalf("OpenRequest R1: %v", err)
				}
				r2, err := rec.OpenRequest(ctx)
				if err != nil {
					t.Fatalf("OpenRequest R2: %v", err)
				}

				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, r1, srecTWorker1))); err != nil {
					t.Fatalf("delivery R1: %v", err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, r2, srecTWorker1))); err != nil {
					t.Fatalf("delivery R2: %v", err)
				}

				if err := chSup1.Associate(ctx, r1, 60001, 61001); err != nil {
					t.Fatalf("Associate R1: %v", err)
				}
				if err := chSup1.Associate(ctx, r2, 60002, 61002); err != nil {
					t.Fatalf("Associate R2: %v", err)
				}
				gotR1, err := chWork1.Consume(ctx, 60001, 61001)
				if err != nil || gotR1 != r1 {
					t.Fatalf("Consume R1=(%q, %v)", gotR1, err)
				}
				gotR2, err := chWork1.Consume(ctx, 60002, 61002)
				if err != nil || gotR2 != r2 {
					t.Fatalf("Consume R2=(%q, %v)", gotR2, err)
				}

				// R1 confirms Codex submission before W1 restarts.
				if _, err := chWork1.Observe(ctx, "prepare-submission", r1, jsontext.Value(`{"cause":"initial"}`)); err != nil {
					t.Fatalf("R1 prepare: %v", err)
				}
				if _, err := chWork1.Observe(ctx, "submission", r1, jsontext.Value(`{"cause":"initial","backend":"proxy","provider":"codex","model":"gpt-6.1-sol"}`)); err != nil {
					t.Fatalf("R1 submission: %v", err)
				}

				// R2 completes first while R1 is still open.
				s2, _, _, err := HashIdentifiers(stateDir, "sess-02", nil, false)
				if err != nil || s2 == nil {
					t.Fatalf("HashIdentifiers s2: %v", err)
				}
				if _, err := chWork1.Observe(ctx, "prepare-submission", r2, jsontext.Value(`{"cause":"initial"}`)); err != nil {
					t.Fatalf("R2 prepare: %v", err)
				}
				if _, err := chWork1.Observe(ctx, "submission", r2, jsontext.Value(`{"cause":"initial","backend":"anthropic","provider":null,"model":"claude-sonnet-4-5"}`)); err != nil {
					t.Fatalf("R2 submission: %v", err)
				}
				if _, err := chWork1.Observe(ctx, "finish", r2, jsontext.Value(fmt.Sprintf(`{"session":%q,"agent":null,"backend":"anthropic","provider":null,"model":"claude-sonnet-4-5","phase":"ordinary","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":15,"outputTokens":25,"compaction":null,"sentry":{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false}}`, *s2))); err != nil {
					t.Fatalf("R2 finish: %v", err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"terminal","id":%q,"worker":null,"data":{"outcome":"ok","status":200}}`, r2))); err != nil {
					t.Fatalf("R2 terminal: %v", err)
				}

				// W1 exits with requested restart; W2 redelivers and finishes R1.
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"restart-request","cause":null}}`, srecTWorker1))); err != nil {
					t.Fatalf("restart-request w1: %v", err)
				}
				_ = chWork1.Close()
				_ = chSup1.Close()
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-exit","cause":"requested"}}`, srecTWorker1))); err != nil {
					t.Fatalf("worker-exit w1: %v", err)
				}

				supSock2, workSock2 := srecTSocketpair(t)
				var chWork2 *Channel
				var wg2 sync.WaitGroup
				wg2.Go(func() {
					var aErr error
					chWork2, aErr = Accept(ctx, stateDir, srecTW2, workSock2)
					if aErr != nil {
						t.Errorf("Accept w2: %v", aErr)
					}
				})
				chSup2, err := rec.Attach(ctx, srecTW2, supSock2)
				if err != nil {
					_ = workSock2.Close()
					wg2.Wait()
					t.Fatalf("Attach w2: %v", err)
				}
				wg2.Wait()
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-start","cause":null}}`, srecTW2))); err != nil {
					t.Fatalf("worker-start w2: %v", err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, r1, srecTW2))); err != nil {
					t.Fatalf("delivery R1 on w2: %v", err)
				}
				if err := chSup2.Associate(ctx, r1, 60003, 61003); err != nil {
					t.Fatalf("Associate R1 on w2: %v", err)
				}
				if _, err := chWork2.Consume(ctx, 60003, 61003); err != nil {
					t.Fatalf("Consume R1 on w2: %v", err)
				}
				s1, _, _, err := HashIdentifiers(stateDir, "sess-01", nil, false)
				if err != nil || s1 == nil {
					t.Fatalf("HashIdentifiers s1: %v", err)
				}
				if _, err := chWork2.Observe(ctx, "prepare-submission", r1, jsontext.Value(`{"cause":"initial"}`)); err != nil {
					t.Fatalf("R1 w2 prepare: %v", err)
				}
				if _, err := chWork2.Observe(ctx, "submission", r1, jsontext.Value(`{"cause":"initial","backend":"proxy","provider":"codex","model":"gpt-6.1-sol"}`)); err != nil {
					t.Fatalf("R1 w2 submission: %v", err)
				}
				if _, err := chWork2.Observe(ctx, "finish", r1, jsontext.Value(fmt.Sprintf(`{"session":%q,"agent":null,"backend":"proxy","provider":"codex","model":"gpt-6.1-sol","phase":"ordinary","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":30,"outputTokens":40,"compaction":null,"sentry":{"key":null,"modelKey":null,"route":"proxy-messages","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false}}`, *s1))); err != nil {
					t.Fatalf("R1 w2 finish: %v", err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"terminal","id":%q,"worker":null,"data":{"outcome":"ok","status":200}}`, r1))); err != nil {
					t.Fatalf("R1 terminal: %v", err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"stop-request","cause":null}}`, srecTW2))); err != nil {
					t.Fatalf("stop-request w2: %v", err)
				}
				_ = chWork2.Close()
				_ = chSup2.Close()
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-exit","cause":"requested"}}`, srecTW2))); err != nil {
					t.Fatalf("worker-exit w2: %v", err)
				}
				if err := rec.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"stop-request","cause":null}}`)); err != nil {
					t.Fatalf("supervisor stop-request 1: %v", err)
				}
				if err := rec.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"supervisor-exit","cause":"clean"}}`)); err != nil {
					t.Fatalf("supervisor-exit 1: %v", err)
				}
				if err := rec.Close(); err != nil {
					t.Fatalf("Close 1: %v", err)
				}

				orderBytes, err := os.ReadFile(filepath.Join(stateDir, "soak.order"))
				if err != nil {
					t.Fatalf("read soak.order: %v", err)
				}
				if !bytes.HasPrefix(orderBytes, []byte(`{"run":"`)) || !bytes.HasSuffix(orderBytes, []byte("}\n")) {
					t.Errorf("unexpected soak.order format: %q", orderBytes)
				}
				var savedOrder struct {
					Run   string `json:"run"`
					Order uint64 `json:"order"`
				}
				if err := json.Unmarshal(bytes.TrimSuffix(orderBytes, []byte("\n")), &savedOrder); err != nil {
					t.Fatalf("decode soak.order: %v", err)
				}

				// Restart supervisor generation 2, complete compaction + sessions 3..20, and verify PASS.
				rec2, err := OpenRecorder(stateDir, srecTSup2)
				if err != nil {
					t.Fatalf("OpenRecorder restart: %v", err)
				}
				defer func() { _ = rec2.Close() }()

				const w3 = "b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3"
				if err := rec2.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-start","cause":null}}`, w3))); err != nil {
					t.Fatalf("worker-start w3: %v", err)
				}
				orderBytes2, err := os.ReadFile(filepath.Join(stateDir, "soak.order"))
				if err != nil {
					t.Fatalf("read soak.order after restart: %v", err)
				}
				var nextOrder struct {
					Run   string `json:"run"`
					Order uint64 `json:"order"`
				}
				if err := json.Unmarshal(bytes.TrimSuffix(orderBytes2, []byte("\n")), &nextOrder); err != nil {
					t.Fatalf("decode soak.order after restart: %v", err)
				}
				if nextOrder.Run != savedOrder.Run || nextOrder.Order <= savedOrder.Order {
					t.Errorf("soak.order across restart = %+v, want run=%q and order > %d", nextOrder, savedOrder.Run, savedOrder.Order)
				}
				for idx := 3; idx <= 20; idx++ {
					id, err := rec2.OpenRequest(ctx)
					if err != nil {
						t.Fatalf("OpenRequest %d: %v", idx, err)
					}
					sh, _, _, err := HashIdentifiers(stateDir, fmt.Sprintf("sess-%02d", idx), nil, false)
					if err != nil || sh == nil {
						t.Fatalf("HashIdentifiers %d: %v", idx, err)
					}
					phase, compaction := "ordinary", "null"
					if idx == 3 {
						phase, compaction = "compaction", `"completed"`
					}
					if err := rec2.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, id, w3))); err != nil {
						t.Fatalf("delivery %d: %v", idx, err)
					}
					if err := rec2.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"prepare-submission","id":%q,"worker":%q,"data":{"cause":"initial"}}`, id, w3))); err != nil {
						t.Fatalf("prepare %d: %v", idx, err)
					}
					if err := rec2.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"submission","id":%q,"worker":%q,"data":{"cause":"initial","backend":"anthropic","provider":null,"model":"claude-sonnet-4-5"}}`, id, w3))); err != nil {
						t.Fatalf("submission %d: %v", idx, err)
					}
					if err := rec2.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"finish","id":%q,"worker":%q,"data":{"session":%q,"agent":null,"backend":"anthropic","provider":null,"model":"claude-sonnet-4-5","phase":%q,"status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":10,"outputTokens":5,"compaction":%s,"sentry":{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false}}}`, id, w3, *sh, phase, compaction))); err != nil {
						t.Fatalf("finish %d: %v", idx, err)
					}
					if err := rec2.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"terminal","id":%q,"worker":null,"data":{"outcome":"ok","status":200}}`, id))); err != nil {
						t.Fatalf("terminal %d: %v", idx, err)
					}
				}
				if err := rec2.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"stop-request","cause":null}}`, w3))); err != nil {
					t.Fatalf("stop-request w3: %v", err)
				}
				if err := rec2.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-exit","cause":"requested"}}`, w3))); err != nil {
					t.Fatalf("worker-exit w3: %v", err)
				}
				if err := rec2.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"stop-request","cause":null}}`)); err != nil {
					t.Fatalf("supervisor stop-request 2: %v", err)
				}
				if err := rec2.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"supervisor-exit","cause":"clean"}}`)); err != nil {
					t.Fatalf("supervisor-exit 2: %v", err)
				}
				if err := rec2.Close(); err != nil {
					t.Fatalf("Close 2: %v", err)
				}

				var stdout, stderr bytes.Buffer
				code := ReportFile(stateDir, &stdout, &stderr)
				if code != 0 || stdout.String() != "shadow report: PASS sessions=20 requests=20\n" || stderr.String() != "" {
					t.Errorf("ReportFile = (%d, %q, %q), want PASS sessions=20 requests=20", code, stdout.String(), stderr.String())
				}
			},
		},
		"success: client-abort overrides healthy worker finish while retaining measured usage and status": {
			run: func(t *testing.T) {
				stateDir := srecTSetupState(t)
				var rec *Recorder
				var err error
				if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
					return
				}
				if err != nil {
					t.Fatalf("OpenRecorder: %v", err)
				}
				defer func() { _ = rec.Close() }()

				ctx := t.Context()
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-start","cause":null}}`, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				id, err := rec.OpenRequest(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"prepare-submission","id":%q,"worker":%q,"data":{"cause":"initial"}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"submission","id":%q,"worker":%q,"data":{"cause":"initial","backend":"anthropic","provider":null,"model":"claude-sonnet-4-5"}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"finish","id":%q,"worker":%q,"data":{"session":null,"agent":null,"backend":"anthropic","provider":null,"model":"claude-sonnet-4-5","phase":"ordinary","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":120,"outputTokens":45,"compaction":null,"sentry":{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false}}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"terminal","id":%q,"worker":null,"data":{"outcome":"client-abort","status":200}}`, id))); err != nil {
					t.Fatal(err)
				}
				raw, err := os.ReadFile(filepath.Join(stateDir, "logs", "soak.jsonl"))
				if err != nil {
					t.Fatal(err)
				}
				lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
				last, ok := decodeEvidenceRecord([]byte(lines[len(lines)-1]))
				if !ok || last.request == nil {
					t.Fatalf("failed to decode final request record: %s", lines[len(lines)-1])
				}
				if last.request.outcome != "client-abort" || last.request.status == nil || *last.request.status != 200 ||
					last.request.inputTokens == nil || *last.request.inputTokens != 120 ||
					last.request.outputTokens == nil || *last.request.outputTokens != 45 {
					t.Errorf("unexpected client-abort record: %+v", last.request)
				}
			},
		},
		"error: gateway-fault overrides worker ok and ReportFile reports FAIL fault": {
			run: func(t *testing.T) {
				stateDir := srecTSetupState(t)
				var rec *Recorder
				var err error
				if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
					return
				}
				if err != nil {
					t.Fatalf("OpenRecorder: %v", err)
				}
				defer func() { _ = rec.Close() }()

				ctx := t.Context()
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-start","cause":null}}`, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				id, err := rec.OpenRequest(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"prepare-submission","id":%q,"worker":%q,"data":{"cause":"initial"}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"submission","id":%q,"worker":%q,"data":{"cause":"initial","backend":"anthropic","provider":null,"model":"claude-sonnet-4-5"}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"finish","id":%q,"worker":%q,"data":{"session":null,"agent":null,"backend":"anthropic","provider":null,"model":"claude-sonnet-4-5","phase":"ordinary","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":10,"outputTokens":5,"compaction":null,"sentry":{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false}}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"terminal","id":%q,"worker":null,"data":{"outcome":"gateway-fault","status":502}}`, id))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"stop-request","cause":null}}`, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-exit","cause":"requested"}}`, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"stop-request","cause":null}}`)); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"supervisor-exit","cause":"clean"}}`)); err != nil {
					t.Fatal(err)
				}
				_ = rec.Close()

				var stdout, stderr bytes.Buffer
				code := ReportFile(stateDir, &stdout, &stderr)
				if code != 1 || stdout.String() != "shadow report: FAIL coverage,duration-or-sessions,fault\n" || stderr.String() != "" {
					t.Errorf("ReportFile = (%d, %q, %q), want FAIL coverage,duration-or-sessions,fault", code, stdout.String(), stderr.String())
				}
			},
		},
		"error: delivered and submitted request missing worker finish yields incomplete from ReportFile": {
			run: func(t *testing.T) {
				stateDir := srecTSetupState(t)
				var rec *Recorder
				var err error
				if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
					return
				}
				if err != nil {
					t.Fatalf("OpenRecorder: %v", err)
				}
				defer func() { _ = rec.Close() }()

				ctx := t.Context()
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-start","cause":null}}`, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				id, err := rec.OpenRequest(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"delivery","id":%q,"worker":%q,"data":{}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"prepare-submission","id":%q,"worker":%q,"data":{"cause":"initial"}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"submission","id":%q,"worker":%q,"data":{"cause":"initial","backend":"anthropic","provider":null,"model":"claude-sonnet-4-5"}}`, id, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"stop-request","cause":null}}`, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(fmt.Sprintf(`{"op":"lifecycle","id":null,"worker":%q,"data":{"event":"worker-exit","cause":"requested"}}`, srecTWorker1))); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"stop-request","cause":null}}`)); err != nil {
					t.Fatal(err)
				}
				if err := rec.Record(ctx, jsontext.Value(`{"op":"lifecycle","id":null,"worker":null,"data":{"event":"supervisor-exit","cause":"clean"}}`)); err != nil {
					t.Fatal(err)
				}
				_ = rec.Close()

				var stdout, stderr bytes.Buffer
				code := ReportFile(stateDir, &stdout, &stderr)
				if code != 1 || stdout.String() != "" || stderr.String() != "model-gateway: invalid shadow evidence: incomplete\n" {
					t.Errorf("ReportFile = (%d, %q, %q), want incomplete", code, stdout.String(), stderr.String())
				}
			},
		},
		"error: unclosed request or missing checkpoint yields incomplete from ReportFile": {
			run: func(t *testing.T) {
				stateDir := srecTSetupState(t)
				var rec *Recorder
				var err error
				if !srepTRecover(t, func() { rec, err = OpenRecorder(stateDir, srecTSup1) }) {
					return
				}
				if err != nil {
					t.Fatalf("OpenRecorder: %v", err)
				}
				if _, err := rec.OpenRequest(t.Context()); err != nil {
					_ = rec.Close()
					t.Fatal(err)
				}
				_ = rec.Close()

				var stdout, stderr bytes.Buffer
				code := ReportFile(stateDir, &stdout, &stderr)
				if code != 1 || stdout.String() != "" || stderr.String() != "model-gateway: invalid shadow evidence: incomplete\n" {
					t.Errorf("ReportFile = (%d, %q, %q), want incomplete", code, stdout.String(), stderr.String())
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, tt.run)
	}
}
