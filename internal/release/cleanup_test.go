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

package release

import (
	"archive/tar"
	"context"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// relTSyncDelegate is the production file sync, passed where a row injects limits but not a sync failure.
func relTSyncDelegate(f *os.File) error {
	return f.Sync()
}

// relTPlatforms are the four supported platforms in the order the metadata lists them.
var relTPlatforms = [][2]string{{"darwin", "arm64"}, {"darwin", "amd64"}, {"linux", "arm64"}, {"linux", "amd64"}}

func relTPlatformURL(goos, goarch, kind string) string {
	return "https://objects.githubusercontent.com/" + goos + "-" + goarch + "/" + kind
}

// servePlatforms lists the archive and checksum assets of every supported platform, each at its own URL.
func (w *relTWorld) servePlatforms(t testing.TB, archive []byte) {
	t.Helper()
	var assets [][2]string
	for _, p := range relTPlatforms {
		stem := "claude-code-proxy-" + p[0] + "-" + p[1]
		assets = append(assets, [2]string{stem + ".tar.gz", relTPlatformURL(p[0], p[1], "archive")}, [2]string{stem + ".sha256", relTPlatformURL(p[0], p[1], "checksum")})
		w.route(relTPlatformURL(p[0], p[1], "checksum"), relTBody([]byte(relTChecksum(archive, stem+".tar.gz"))))
		w.route(relTPlatformURL(p[0], p[1], "archive"), relTBody(archive))
	}
	w.route(relTMetadataURL, relTBody(relTMetadata(t, relTTag, assets...)))
}

// relTCleanupCase is one row of TestReleaseStagingCleanup.
type relTCleanupCase struct {
	// platform is passed verbatim when set; nil means linux/amd64.
	platform []string
	// stageArg returns the staging argument; nil passes the prepared staging directory itself.
	stageArg func(t *testing.T, stage string) string
	// prepare adds entries before the call and returns their state as read back.
	prepare func(t *testing.T, stage string) map[string]relTNode
	// setup replaces the ordinary release routes when set.
	setup          func(t *testing.T, w *relTWorld, archive []byte, stage string, cancel context.CancelFunc)
	canceledBefore bool
	wantErr        string
	// wantCanceled requires the parent context's own error value.
	wantCanceled bool
	// wantRequests nil leaves the requests unchecked; an empty slice requires that none was sent.
	wantRequests []string
	// wantLog holds the lines the log must contain in order; other safe lines may sit between them. Every
	// milestone it does not reach is forbidden, unless logOpen says the outcome does not prove where it stopped.
	wantLog string
	logOpen bool
	// watchPublication requires that claude-code-proxy was never created in the staging directory, not even
	// for a moment.
	watchPublication bool
	// after is the state of entries that a fixture created during the call.
	after map[string]relTNode
	// parentUnchanged requires the whole directory that holds the staging directory, the staging directory's
	// own mode and every sibling the row created, to be exactly as before the call.
	parentUnchanged bool
	// custom runs a row that needs its own observations.
	custom func(t *testing.T)
}

func TestReleaseStagingCleanup(t *testing.T) {
	t.Parallel()
	all := []string{relTMetadataURL, relTChecksumURL, relTArchiveURL}
	sibling := func(stage, name string) string { return filepath.Join(filepath.Dir(stage), name) }
	chmodStage := func(mode fs.FileMode) func(t *testing.T, stage string) string {
		return func(t *testing.T, stage string) string {
			// Both changes go through the staging directory's descriptor held from before the call, so the
			// restore cannot reach whatever a wrong implementation left under the staging name.
			held := relTHeld(t, stage).stage
			if err := unix.Fchmod(int(held.Fd()), uint32(mode)); err != nil {
				t.Fatalf("fixture: chmod staging directory: %v", err)
			}
			// Restore the owner's write bit so that the temporary directory can be removed.
			t.Cleanup(func() { _ = unix.Fchmod(int(held.Fd()), 0o700) })
			return stage
		}
	}
	tests := map[string]relTCleanupCase{
		// Catches an implementation that accepts Windows, whose asset is a zip.
		"error: windows/amd64 is unsupported": {
			platform: []string{"windows", "amd64"}, wantErr: "unsupported proxy platform windows/amd64", wantRequests: []string{}, parentUnchanged: true,
		},
		// Catches an implementation that maps any other architecture to amd64.
		"error: linux/386 is unsupported": {
			platform: []string{"linux", "386"}, wantErr: "unsupported proxy platform linux/386", wantRequests: []string{}, parentUnchanged: true,
		},
		// Catches an implementation that maps any other operating system to linux.
		"error: freebsd/amd64 is unsupported": {
			platform: []string{"freebsd", "amd64"}, wantErr: "unsupported proxy platform freebsd/amd64", wantRequests: []string{}, parentUnchanged: true,
		},
		// Catches an implementation that compares by prefix.
		"error: darwin/arm is unsupported": {
			platform: []string{"darwin", "arm"}, wantErr: "unsupported proxy platform darwin/arm", wantRequests: []string{}, parentUnchanged: true,
		},
		// Catches an implementation that reads the running platform instead of the arguments.
		"error: an empty platform is unsupported": {
			platform: []string{"", ""}, wantErr: "unsupported proxy platform /", wantRequests: []string{}, parentUnchanged: true,
		},
		// Catches an implementation that accepts a staging path relative to the working directory.
		"error: a relative staging directory": {
			stageArg: func(t *testing.T, stage string) string {
				wd, err := os.Getwd()
				if err != nil {
					t.Fatalf("fixture: working directory: %v", err)
				}
				rel, err := filepath.Rel(wd, stage)
				if err != nil {
					t.Fatalf("fixture: relative staging path: %v", err)
				}
				return rel
			},
			wantErr: relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that cleans the staging path instead of requiring it clean.
		"error: a trailing slash": {
			stageArg: func(_ *testing.T, stage string) string { return stage + "/" },
			wantErr:  relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that cleans a dot component away.
		"error: a dot component": {
			stageArg: func(_ *testing.T, stage string) string { return stage + "/." },
			wantErr:  relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that resolves a parent component through an existing directory.
		"error: a parent component": {
			stageArg: func(t *testing.T, stage string) string {
				if err := os.Mkdir(sibling(stage, "sibling"), 0o700); err != nil {
					t.Fatalf("fixture: sibling directory: %v", err)
				}
				return filepath.Dir(stage) + "/sibling/../stage"
			},
			wantErr: relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that follows a symbolic link at the staging entry, or writes through it.
		"error: a symbolic link to a private directory": {
			stageArg: func(t *testing.T, stage string) string {
				if err := os.Symlink(stage, sibling(stage, "stage-link")); err != nil {
					t.Fatalf("fixture: staging link: %v", err)
				}
				return sibling(stage, "stage-link")
			},
			wantErr: relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that does not check that the staging entry is a directory.
		"error: a regular file": {
			stageArg: func(t *testing.T, stage string) string {
				relTWriteFile(t, sibling(stage, "stage-file"), "", 0o700)
				return sibling(stage, "stage-file")
			},
			wantErr: relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that creates a missing staging directory.
		"error: a missing directory": {
			stageArg: func(_ *testing.T, stage string) string { return sibling(stage, "absent") },
			wantErr:  relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that accepts group access to the staging directory.
		"error: a 0750 staging directory": {
			stageArg: chmodStage(0o750), wantErr: relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that checks only the write bits of group and others.
		"error: a 0755 staging directory": {
			stageArg: chmodStage(0o755), wantErr: relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that checks only that group and others have no access, so a directory the
		// owner cannot write still counts as private staging.
		"error: a 0500 staging directory": {
			stageArg: chmodStage(0o500), wantErr: relTStageInvalid, parentUnchanged: true, logOpen: true,
		},
		// Catches an implementation that downloads first and checks for an existing output only at publication,
		// or that replaces it.
		"error: an existing claude-code-proxy file": {
			prepare: func(t *testing.T, stage string) map[string]relTNode {
				return map[string]relTNode{relTProxyName: relTWriteFile(t, filepath.Join(stage, relTProxyName), "existing\n", 0o700)}
			},
			wantErr: relTStagedExists, wantRequests: []string{}, parentUnchanged: true,
		},
		// Catches an implementation that tests existence by following the link, so a dangling one looks absent.
		"error: an existing dangling symlink named claude-code-proxy": {
			prepare: func(t *testing.T, stage string) map[string]relTNode {
				if err := os.Symlink("missing-proxy", filepath.Join(stage, relTProxyName)); err != nil {
					t.Fatalf("fixture: dangling proxy link: %v", err)
				}
				return map[string]relTNode{relTProxyName: relTLstatNode(t, filepath.Join(stage, relTProxyName))}
			},
			wantErr: relTStagedExists, wantRequests: []string{}, parentUnchanged: true,
		},
		// Catches an implementation that tests only for a regular file.
		"error: an existing directory named claude-code-proxy": {
			prepare: func(t *testing.T, stage string) map[string]relTNode {
				if err := os.Mkdir(filepath.Join(stage, relTProxyName), 0o700); err != nil {
					t.Fatalf("fixture: proxy directory: %v", err)
				}
				return map[string]relTNode{relTProxyName: relTLstatNode(t, filepath.Join(stage, relTProxyName))}
			},
			wantErr: relTStagedExists, wantRequests: []string{}, parentUnchanged: true,
		},
		// Catches an implementation that publishes with an overwriting rename, replacing an entry that appeared
		// after the first check.
		"error: claude-code-proxy appears during the download": {
			setup: func(t *testing.T, w *relTWorld, archive []byte, stage string, _ context.CancelFunc) {
				w.serveRelease(t, archive)
				// The foreign inode is made and registered in a directory of its own before the call, so no name
				// in the staging directory is taken; the archive response links it in under claude-code-proxy,
				// relative to the descriptors held from before the call and without replacing anything there.
				foreign := relTPrepareForeign(t)
				held := relTHeld(t, stage).stage
				w.route(relTArchiveURL, func(rw http.ResponseWriter, r *http.Request) {
					if err := foreign.introduce(t, held, stage, false); err != nil {
						t.Errorf("fixture: foreign proxy: %v", err)
					}
					relTBody(archive)(rw, r)
				})
			},
			wantErr: relTStagedExists, wantRequests: all, wantLog: relTLogFetch + relTLogDownload, logOpen: true,
			after: map[string]relTNode{relTProxyName: {Mode: 0o600, Data: relTForeignContent}},
		},
		// Catches an implementation that publishes the candidate, or keeps its extracted temporary file, when a
		// later member is a link.
		"error: a bad member after a complete candidate leaves only the bystanders": {
			setup: func(t *testing.T, w *relTWorld, _ []byte, _ string, _ context.CancelFunc) {
				w.serveRelease(t, relTGzip(t, relTTar(t, []relTMember{
					{Name: relTProxyName, Body: relTPayload, Mode: 0o755},
					{Name: "late-link", Type: tar.TypeSymlink, Link: relTProxyName},
				}, 0)))
			},
			wantErr: relTInvalidArchive, wantRequests: all, wantLog: relTLogSuccess, watchPublication: true,
		},
		// Catches an implementation that publishes after the end-of-archive blocks, or keeps its temporary files,
		// when the gzip checksum that follows is corrupt.
		"error: a bad gzip trailer after a complete archive leaves only the bystanders": {
			setup: func(t *testing.T, w *relTWorld, _ []byte, _ string, _ context.CancelFunc) {
				gz := relTGzip(t, relTTar(t, []relTMember{{Name: relTProxyName, Body: relTPayload, Mode: 0o755}}, 2048))
				gz[len(gz)-8] ^= 0xff
				w.serveRelease(t, gz)
			},
			wantErr: relTInvalidArchive, wantRequests: all, wantLog: relTLogSuccess, watchPublication: true,
		},
		// Catches an implementation that leaves its compressed temporary file behind, or prints the signed URL,
		// when the archive connection breaks.
		"error: the archive connection breaks mid-body": {
			setup: func(t *testing.T, w *relTWorld, archive []byte, _ string, _ context.CancelFunc) {
				w.serveRelease(t, archive)
				w.route(relTArchiveURL, func(rw http.ResponseWriter, _ *http.Request) {
					rw.Header().Set("Content-Length", strconv.Itoa(len(archive)+1000))
					rw.WriteHeader(http.StatusOK)
					_, _ = rw.Write(archive[:len(archive)/2])
					rw.(http.Flusher).Flush()
					panic(http.ErrAbortHandler)
				})
			},
			wantErr: "release request failed", wantRequests: all, wantLog: relTLogFetch + relTLogDownload,
		},
		// Catches an implementation that returns the transport error with its URL.
		"error: the metadata connection breaks": {
			setup: func(_ *testing.T, w *relTWorld, _ []byte, _ string, _ context.CancelFunc) {
				w.route(relTMetadataURL, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
			},
			wantErr: "release request failed", wantLog: relTLogFetch,
		},
		// Catches an implementation that reports parent cancellation as a failure or timeout, wraps the parent's
		// error, or leaves its temporary file behind.
		"error: parent cancellation during the archive": {
			setup: func(t *testing.T, w *relTWorld, archive []byte, _ string, cancel context.CancelFunc) {
				w.serveRelease(t, archive)
				w.route(relTArchiveURL, func(rw http.ResponseWriter, r *http.Request) {
					rw.Header().Set("Content-Length", strconv.Itoa(len(archive)))
					rw.WriteHeader(http.StatusOK)
					_, _ = rw.Write(archive[:len(archive)/2])
					rw.(http.Flusher).Flush()
					cancel()
					w.wait(r, relTWatchdog)
				})
			},
			wantCanceled: true, wantRequests: all, wantLog: relTLogFetch + relTLogDownload,
		},
		// Catches an implementation that ignores a context that is already cancelled, or wraps its error.
		"error: parent cancellation before the call": {
			canceledBefore: true, wantCanceled: true, logOpen: true,
		},
		// Catches an implementation that reopens the staging directory by its path after validating it, so a
		// directory swapped in under the same name receives the download or the executable.
		"success: a directory swapped in under the staging name is never written": {
			custom: relTSwapRow,
		},
	}
	for _, p := range relTPlatforms {
		goos, goarch := p[0], p[1]
		stem := "claude-code-proxy-" + goos + "-" + goarch
		// Catches an implementation that selects the asset of the running platform or of another argument pair.
		tests["success: "+goos+"/"+goarch+" stages its own asset"] = relTCleanupCase{
			platform: []string{goos, goarch},
			setup: func(t *testing.T, w *relTWorld, archive []byte, _ string, _ context.CancelFunc) {
				w.servePlatforms(t, archive)
			},
			wantRequests: []string{relTMetadataURL, relTPlatformURL(goos, goarch, "checksum"), relTPlatformURL(goos, goarch, "archive")},
			wantLog:      relTLogFetch + "downloading " + stem + ".tar.gz (v1.2.3)...\n" + relTLogVerified,
		}
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if tt.custom != nil {
				tt.custom(t)
				return
			}
			goos, goarch := "linux", "amd64"
			if tt.platform != nil {
				goos, goarch = tt.platform[0], tt.platform[1]
			}
			w := relTNewWorld(t)
			archive := relTArchive(t)
			stage := relTStage(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.setup != nil {
				tt.setup(t, w, archive, stage, cancel)
			} else {
				w.serveRelease(t, archive)
			}
			want := relTBystanders(t, stage)
			if tt.prepare != nil {
				want = relTWith(want, tt.prepare(t, stage))
			}
			arg := stage
			if tt.stageArg != nil {
				arg = tt.stageArg(t, stage)
			}
			parent := relTHeld(t, stage).dir
			parentBefore, parentIDs := relTReadAt(t, parent, nil, nil)
			var published func() []string
			if tt.watchPublication {
				published = relTWatchPublication(t, stage)
			}
			if tt.canceledBefore {
				cancel()
			}
			log := &relTLog{}
			path, err := relTRun(t, relTCall{ctx: ctx, client: w.client(t, relTEnviron(t), log), stage: arg, goos: goos, goarch: goarch, verbatim: true})
			if tt.wantCanceled {
				// The parent's own error value, not a wrapper with the same text.
				if parentErr := ctx.Err(); parentErr == nil || err != parentErr { //nolint:errorlint // Identity with the parent's error is the point.
					t.Errorf("error = %#v, want the parent's own %#v", err, parentErr)
				}
				if path != "" {
					t.Errorf("returned path = %q, want empty", path)
				}
			} else {
				relTCheckResult(t, stage, path, err, tt.wantErr)
			}
			if tt.wantRequests != nil {
				got := w.seenURLs()
				if len(tt.wantRequests) == 0 && len(got) != 0 {
					t.Errorf("requests = %q, want none", got)
				} else if len(tt.wantRequests) != 0 {
					if diff := gocmp.Diff(tt.wantRequests, got); diff != "" {
						t.Errorf("requests (-want +got):\n%s", diff)
					}
				}
			}
			w.checkGets(t)
			var unreached []string
			if !tt.logOpen {
				unreached = relTUnreached(tt.wantLog)
			}
			relTCheckLog(t, log.String(), tt.wantLog, unreached...)
			if tt.watchPublication && published == nil {
				t.Log("a publication removed again before the call returned is not decided on this system: no kernel event queue")
			}
			if published != nil && slices.Contains(published(), relTProxyName) {
				t.Errorf("claude-code-proxy was created in the staging directory although the archive was refused")
			}
			if tt.parentUnchanged {
				if !relTCheckBindingIdentity(t, stage) {
					return
				}
				parentAfter, _ := relTReadAt(t, parent, parentBefore, parentIDs)
				if diff := gocmp.Diff(parentBefore, parentAfter); diff != "" {
					t.Errorf("directory holding the staging directory (-before +after):\n%s", diff)
				}
				return
			}
			if tt.after != nil {
				want = relTWith(want, tt.after)
			}
			if tt.wantErr == "" && !tt.wantCanceled {
				want = relTWith(want, map[string]relTNode{relTProxyName: relTStaged})
			}
			relTCheckStage(t, stage, want)
		})
	}
	t.Run("file sync", relTSyncOrder)
	t.Run("controlled clock", relTClockRows)
}

// relTForeign is a foreign inode the fixture made and registered, before the call, in a directory of its own that
// no implementation is given.
type relTForeign struct {
	dir  *os.File
	info fs.FileInfo
}

// relTPrepareForeign makes the foreign file, 0600 with relTForeignContent, in a private directory and holds that
// directory.
func relTPrepareForeign(t testing.TB) *relTForeign {
	t.Helper()
	dirPath := relTPrivateDir(t)
	relTWriteFile(t, filepath.Join(dirPath, "foreign"), relTForeignContent, 0o600)
	info, err := os.Lstat(filepath.Join(dirPath, "foreign"))
	if err != nil {
		t.Fatalf("fixture: foreign file: %v", err)
	}
	dir, err := os.Open(dirPath)
	if err != nil {
		t.Fatalf("fixture: hold the foreign directory: %v", err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	return &relTForeign{dir: dir, info: info}
}

// introduce puts the foreign inode under claude-code-proxy in the held staging directory, relative to both held
// descriptors: replace renames it over the name, otherwise it is linked in and fails when the name exists. The
// final name is registered until the row ends. It reports instead of stopping the test, so a server handler or a
// sync hook may call it.
func (f *relTForeign) introduce(t testing.TB, stageDir *os.File, stage string, replace bool) error {
	var err error
	if replace {
		err = unix.Renameat(int(f.dir.Fd()), "foreign", int(stageDir.Fd()), relTProxyName)
	} else {
		err = unix.Linkat(int(f.dir.Fd()), "foreign", int(stageDir.Fd()), relTProxyName, 0)
	}
	if err != nil {
		return err
	}
	final := filepath.Join(stage, relTProxyName)
	relTCreated.Store(final, f.info)
	t.Cleanup(func() { relTCreated.Delete(final) })
	return nil
}

// relTSwapRow renames the validated staging directory away while the metadata request is in flight and puts a
// different test-owned directory under its name. The swapped-in directory must stay exactly as it was; the
// held directory receives the executable on success and keeps only its bystanders otherwise. Both renames and
// every later read go through descriptors held from before the call.
func relTSwapRow(t *testing.T) {
	w := relTNewWorld(t)
	archive := relTArchive(t)
	stage := relTStage(t)
	bystanders := relTBystanders(t, stage)
	held := relTHeld(t, stage)
	pfd := int(held.dir.Fd())
	replacement := filepath.Join(filepath.Dir(stage), "replacement")
	if err := os.Mkdir(replacement, 0o700); err != nil {
		t.Fatalf("fixture: replacement directory: %v", err)
	}
	if err := os.Chmod(replacement, 0o700); err != nil {
		t.Fatalf("fixture: replacement mode: %v", err)
	}
	relTWriteFile(t, filepath.Join(replacement, "sentinel"), "replacement\n", 0o600)
	replacementMade, err := relTFstatat(held.dir, "replacement")
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	rfd, err := relTOpenAt(pfd, "replacement", unix.O_DIRECTORY, relTIDOfStat(&replacementMade))
	if err != nil {
		t.Fatalf("fixture: hold the replacement directory: %v", err)
	}
	replacementDir := os.NewFile(uintptr(rfd), replacement)
	t.Cleanup(func() { _ = replacementDir.Close() })
	replacementWant, replacementIDs := relTReadAt(t, replacementDir, nil, nil)
	w.serveRelease(t, archive)
	metadata := relTMetadata(t, relTTag, relTStandardAssets...)
	var (
		mu      sync.Mutex
		swapped bool
		swapErr error
	)
	w.route(relTMetadataURL, func(rw http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if !swapped {
			swapped = true
			swapErr = unix.Renameat(pfd, "stage", pfd, "held")
			if swapErr == nil {
				swapErr = unix.Renameat(pfd, "replacement", pfd, "stage")
			}
		}
		mu.Unlock()
		relTBody(metadata)(rw, r)
	})
	log := &relTLog{}
	path, err := relTRun(t, relTCall{client: w.client(t, relTEnviron(t), log), stage: stage})
	mu.Lock()
	ok, fixtureErr := swapped, swapErr
	mu.Unlock()
	if !ok || fixtureErr != nil {
		t.Fatalf("fixture: swap the staging directory: swapped=%v err=%v", ok, fixtureErr)
	}
	want := bystanders
	if err == nil {
		relTCheckResult(t, stage, path, err, "")
		want = relTWith(bystanders, map[string]relTNode{relTProxyName: relTStaged})
	} else {
		relTCheckMarkers(t, "error", err.Error())
		if path != "" {
			t.Errorf("returned path = %q with error %v, want empty", path, err)
		}
	}
	// Each name, read through the held parent without following links, must be its own directory with its own
	// mode from before the call; only then are its entries read, through that directory's held descriptor: the
	// original under its new name with the bystanders (and the executable on success), the swapped-in one under
	// the staging name exactly as it was.
	if now, err := relTFstatat(held.dir, "held"); err != nil || !relTSameBinding(now, held.made) || now.Mode != held.made.Mode {
		t.Errorf("the held name is not the staging directory the row made, with its mode (%v)", err)
	} else {
		relTCheckEntries(t, held.stage, stage, want)
	}
	if now, err := relTFstatat(held.dir, "stage"); err != nil || !relTSameBinding(now, replacementMade) || now.Mode != replacementMade.Mode {
		t.Errorf("the staging name is not the swapped-in directory, with its mode (%v)", err)
	} else {
		got, _ := relTReadAt(t, replacementDir, replacementWant, replacementIDs)
		if diff := gocmp.Diff(replacementWant, got); diff != "" {
			t.Errorf("directory swapped in under the staging name (-want +got):\n%s", diff)
		}
	}
	relTCheckLog(t, log.String(), relTLogFetch)
}

// relTSyncCall is what the injected sync saw, without reading any file: the kind of the synced file, the mode and
// size of a regular one, whether a directory is the held staging directory, and the binding of claude-code-proxy
// at that moment, read through the held staging directory without following links; only "no such file" counts
// as its absence. For a regular file it keeps a close-on-exec duplicate of the descriptor it was given until the
// row ends, so the inode cannot be reused before the comparison.
type relTSyncCall struct {
	Kind     string
	Mode     fs.FileMode
	Size     int64
	StageDir bool
	DestOK   bool
	dest     unix.Stat_t
	dup      *os.File
}

// relTSyncTrace records the sync calls of one release call and fails the calls fail selects.
type relTSyncTrace struct {
	mu       sync.Mutex
	calls    []relTSyncCall
	failed   []int
	stageDir *os.File
	stage    fs.FileInfo
}

// sig is what tells one sync call from another without its file: its kind, mode, size, whether it is the held
// staging directory, and whether claude-code-proxy existed.
func (c relTSyncCall) sig() relTSyncCall {
	return relTSyncCall{Kind: c.Kind, Mode: c.Mode, Size: c.Size, StageDir: c.StageDir, DestOK: c.DestOK}
}

func (tr *relTSyncTrace) snapshot() ([]relTSyncCall, []int) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.calls), slices.Clone(tr.failed)
}

// relTCandidateCalls lists the 1-based numbers of the calls that synced the published inode before publication:
// a regular 0755 file whose duplicate has the published file's device, inode and size, synced while
// claude-code-proxy did not exist.
func relTCandidateCalls(calls []relTSyncCall, published unix.Stat_t) []int {
	var out []int
	for i, c := range calls {
		if c.Kind != "file" || c.Mode != 0o755 || c.DestOK || c.dup == nil {
			continue
		}
		var st unix.Stat_t
		if unix.Fstat(int(c.dup.Fd()), &st) == nil && relTSameBinding(st, published) && st.Size == published.Size && c.Size == published.Size {
			out = append(out, i+1)
		}
	}
	return out
}

// relTStageSyncAfter reports whether a sync of the held staging directory, made while claude-code-proxy was the
// published inode, follows call number n.
func relTStageSyncAfter(calls []relTSyncCall, n int, published unix.Stat_t) bool {
	return slices.ContainsFunc(calls[n:], func(c relTSyncCall) bool {
		return c.Kind == "directory" && c.StageDir && c.DestOK && relTSameBinding(c.dest, published)
	})
}

// relTInconclusive is the one fixed line a sync replay row logs when it cannot decide which call failed.
const relTInconclusive = "INCONCLUSIVE: sync replay cannot identify the candidate's sync"

// relTSyncRun is one release call with a recording sync. fail decides, from the calls so far (the current one
// last), whether the current call fails.
type relTSyncRun struct {
	stage     string
	want      map[string]relTNode
	trace     *relTSyncTrace
	published func() []string
	path      string
	err       error
	log       string
	// seen lists the URLs the fixture servers received, in order.
	seen []string
}

func relTRunSync(t *testing.T, archive []byte, fail func(calls []relTSyncCall) bool, replace bool) *relTSyncRun {
	t.Helper()
	w := relTNewWorld(t)
	w.serveRelease(t, archive)
	stage := relTStage(t)
	var foreign *relTForeign
	if replace {
		foreign = relTPrepareForeign(t)
	}
	run := &relTSyncRun{stage: stage, want: relTBystanders(t, stage), published: relTWatchPublication(t, stage)}
	stageDir, err := os.Open(stage)
	if err != nil {
		t.Fatalf("fixture: hold the staging directory: %v", err)
	}
	t.Cleanup(func() { _ = stageDir.Close() })
	stageInfo, err := stageDir.Stat()
	if err != nil {
		t.Fatalf("fixture: stat staging directory: %v", err)
	}
	tr := &relTSyncTrace{stageDir: stageDir, stage: stageInfo}
	run.trace = tr
	hook := func(f *os.File) error {
		info, err := f.Stat()
		if err != nil {
			t.Errorf("stat the synced file: %v", err)
			return err
		}
		dest, derr := relTFstatat(stageDir, relTProxyName)
		call := relTSyncCall{DestOK: derr == nil, dest: dest}
		if derr != nil && !errors.Is(derr, unix.ENOENT) {
			t.Errorf("fixture: observe claude-code-proxy at a sync: %v", derr)
		}
		if info.IsDir() {
			call.Kind, call.StageDir = "directory", os.SameFile(info, stageInfo)
		} else {
			call.Kind, call.Mode, call.Size = "file", info.Mode(), info.Size()
			if info.Mode().IsRegular() {
				fd, err := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
				if err != nil {
					t.Errorf("fixture: duplicate the synced descriptor: %v", err)
				} else {
					call.dup = os.NewFile(uintptr(fd), "synced file")
					t.Cleanup(func() { _ = call.dup.Close() })
				}
			}
		}
		tr.mu.Lock()
		tr.calls = append(tr.calls, call)
		n := len(tr.calls)
		failing := fail != nil && fail(tr.calls)
		if failing {
			tr.failed = append(tr.failed, n)
		}
		firstFailure := failing && len(tr.failed) == 1
		tr.mu.Unlock()
		if !failing {
			return f.Sync()
		}
		if foreign != nil && firstFailure {
			// The foreign inode, made before the call in its own directory, is renamed over the published name
			// at the first injected failure, relative to both held directories, so no name in the staging
			// directory is ever taken for it.
			if err := foreign.introduce(t, stageDir, stage, true); err != nil {
				t.Errorf("fixture: replace the published file: %v", err)
			}
		}
		return errors.New("injected sync failure")
	}
	max := relTDefaultLimits
	log := &relTLog{}
	run.path, run.err = relTRun(t, relTCall{client: w.client(t, relTEnviron(t), log), stage: stage, max: &max, sync: hook})
	run.log = log.String()
	run.seen = w.seenURLs()
	return run
}

// relTNotPublished requires that claude-code-proxy was never created in the staging directory during run, as the
// Linux event queue saw it; elsewhere it says the point is not decided.
func relTNotPublished(t *testing.T, run *relTSyncRun) {
	t.Helper()
	if run.published == nil {
		t.Log("a publication removed again before the call returned is not decided on this system: no kernel event queue")
		return
	}
	if slices.Contains(run.published(), relTProxyName) {
		t.Errorf("claude-code-proxy was created in the staging directory although the call failed")
	}
}

// relTSyncOrder decides the injected sync without reading any file. Some sync of the inode that is then published
// (a regular 0755 file of its size, synced while the destination did not exist) must be followed by a sync of the
// held staging directory while the destination is that inode; which call and under which name are not fixed.
func relTSyncOrder(t *testing.T) {
	t.Parallel()
	lateBad := relTGzip(t, relTTar(t, []relTMember{
		{Name: relTProxyName, Body: relTPayload, Mode: 0o755},
		{Name: "late-link", Type: tar.TypeSymlink, Link: relTProxyName},
	}, 0))
	failDir := func(calls []relTSyncCall) bool {
		c := calls[len(calls)-1]
		return c.Kind == "directory" && c.StageDir && c.DestOK
	}
	tests := map[string]struct {
		check func(t *testing.T)
	}{
		// Catches an implementation that skips either sync, syncs both before publication, syncs the file before
		// its mode is set or before its bytes are complete, or syncs another file instead of the one it publishes.
		"success: the published inode, then the staging directory after publication": {check: func(t *testing.T) {
			run := relTRunSync(t, relTArchive(t), nil, false)
			relTCheckResult(t, run.stage, run.path, run.err, "")
			relTCheckLog(t, run.log, relTLogSuccess)
			calls, _ := run.trace.snapshot()
			published, err := relTFstatat(run.trace.stageDir, relTProxyName)
			ordered := false
			if err == nil {
				for _, n := range relTCandidateCalls(calls, published) {
					ordered = ordered || relTStageSyncAfter(calls, n, published)
				}
			}
			if !ordered {
				t.Errorf("no sync of the published inode before publication followed by a sync of the staging directory with it published; calls: %+v", calls)
			}
			relTCheckStage(t, run.stage, relTWith(run.want, map[string]relTNode{relTProxyName: relTStaged}))
		}},
		// Catches an implementation that ignores a failed sync of the candidate and publishes anyway, even briefly.
		// A successful trace first identifies the candidate's call; a second call fails that call only when every
		// call up to it has the calibrated kind, mode, size and publication state. The contract fixes no number of
		// syncs, so optional ones may hide the candidate: when the calibration does not identify exactly one
		// candidate, the replay does not reach it, or another call of either trace cannot be told from it that way,
		// the row logs the fixed relTInconclusive line, which is neither a proof nor a caught wrong version, and
		// keeps only the assertions that hold whichever call failed.
		"error: a failed sync of the candidate publishes nothing": {check: func(t *testing.T) {
			first := relTRunSync(t, relTArchive(t), nil, false)
			calls, _ := first.trace.snapshot()
			published, err := relTFstatat(first.trace.stageDir, relTProxyName)
			if err != nil && !errors.Is(err, unix.ENOENT) {
				t.Fatalf("fixture: look up claude-code-proxy after the successful call: %v", err)
			}
			var candidates []int
			if first.err == nil && err == nil {
				candidates = relTCandidateCalls(calls, published)
			}
			if len(candidates) != 1 {
				t.Logf("replay detail: the successful trace does not identify exactly one candidate sync (%v, %v); calls: %+v", first.err, candidates, calls)
				t.Log(relTInconclusive)
				return
			}
			target := candidates[0]
			sig := calls[target-1].sig()
			lookalike := func(trace []relTSyncCall) bool {
				for i, c := range trace {
					if i != target-1 && c.sig() == sig {
						return true
					}
				}
				return false
			}
			run := relTRunSync(t, relTArchive(t), func(seen []relTSyncCall) bool {
				if len(seen) != target {
					return false
				}
				for i, c := range seen {
					if c.sig() != calls[i].sig() {
						return false
					}
				}
				return true
			}, false)
			again, failed := run.trace.snapshot()
			// These hold whichever call failed: an error carries no credential, an inode whose sync failed is
			// never published, and the bystanders stay as they were.
			if run.err != nil {
				relTCheckMarkers(t, "error", run.err.Error())
			}
			now, nowErr := relTFstatat(run.trace.stageDir, relTProxyName)
			if nowErr != nil && !errors.Is(nowErr, unix.ENOENT) {
				t.Fatalf("fixture: look up claude-code-proxy after the failing call: %v", nowErr)
			}
			if nowErr == nil {
				for _, n := range failed {
					var failedSt unix.Stat_t
					if dup := again[n-1].dup; dup != nil && unix.Fstat(int(dup.Fd()), &failedSt) == nil && relTSameBinding(failedSt, now) {
						t.Errorf("the inode whose sync failed was published")
					}
				}
			}
			if !slices.Contains(failed, target) || lookalike(calls) || lookalike(again) {
				want := run.want
				if nowErr == nil {
					want = relTWith(want, map[string]relTNode{relTProxyName: relTStaged})
				}
				relTCheckStage(t, run.stage, want)
				// Only the milestones the servers establish for this call are required: the fetch line precedes the
				// metadata request and the download line precedes the archive request. An optional sync may fail
				// before either, so the attempt of a sync establishes neither.
				switch {
				case slices.Contains(run.seen, relTArchiveURL):
					relTCheckLog(t, run.log, relTLogFetch+relTLogDownload)
				case slices.Contains(run.seen, relTMetadataURL):
					relTCheckLog(t, run.log, relTLogFetch)
				}
				t.Logf("replay detail: the candidate's sync is not identified in the second call (failed calls %v of target %d); calibrated: %+v; second: %+v", failed, target, calls, again)
				t.Log(relTInconclusive)
				return
			}
			// The candidate is extracted only after the archive's digest was verified, so its failed sync follows
			// the complete verification log whatever the implementation printed.
			relTCheckLog(t, run.log, relTLogSuccess)
			if run.err == nil || run.path != "" {
				t.Errorf("stageProxy = %q, %v; want an empty path and an error", run.path, run.err)
			}
			if slices.ContainsFunc(again, func(c relTSyncCall) bool { return c.DestOK }) {
				t.Errorf("a sync saw the executable published after the candidate's sync failed; calls: %+v", again)
			}
			relTNotPublished(t, run)
			relTCheckStage(t, run.stage, run.want)
		}},
		// Catches an implementation that reports success, or keeps the published file, when the directory sync fails.
		"error: a failed directory sync removes the published file": {check: func(t *testing.T) {
			run := relTRunSync(t, relTArchive(t), failDir, false)
			if _, failed := run.trace.snapshot(); len(failed) == 0 {
				t.Fatalf("the staging directory was never synced with the executable published")
			}
			if run.err == nil || run.path != "" {
				t.Errorf("stageProxy = %q, %v; want an empty path and an error", run.path, run.err)
			} else {
				relTCheckMarkers(t, "error", run.err.Error())
			}
			relTCheckLog(t, run.log, relTLogSuccess)
			relTCheckStage(t, run.stage, run.want)
		}},
		// Catches an implementation that removes by name and so unlinks a replacement it did not publish.
		"error: a failed directory sync keeps a replacement": {check: func(t *testing.T) {
			run := relTRunSync(t, relTArchive(t), failDir, true)
			if _, failed := run.trace.snapshot(); len(failed) == 0 {
				t.Fatalf("the staging directory was never synced with the executable published")
			}
			if run.err == nil || run.path != "" {
				t.Errorf("stageProxy = %q, %v; want an empty path and an error", run.path, run.err)
			} else {
				relTCheckMarkers(t, "error", run.err.Error())
			}
			relTCheckLog(t, run.log, relTLogSuccess)
			relTCheckStage(t, run.stage, relTWith(run.want, map[string]relTNode{relTProxyName: {Mode: 0o600, Data: relTForeignContent}}))
		}},
		// Catches an implementation that publishes the candidate and removes it again when a later member turns
		// out to be bad, with or without a sync in between.
		"error: a late bad member is never published, not even briefly": {check: func(t *testing.T) {
			run := relTRunSync(t, lateBad, nil, false)
			relTCheckResult(t, run.stage, run.path, run.err, relTInvalidArchive)
			relTCheckLog(t, run.log, relTLogSuccess)
			if calls, _ := run.trace.snapshot(); slices.ContainsFunc(calls, func(c relTSyncCall) bool { return c.DestOK }) {
				t.Errorf("a sync saw the executable published; calls: %+v", calls)
			}
			relTNotPublished(t, run)
			relTCheckStage(t, run.stage, run.want)
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.check(t)
		})
	}
}
