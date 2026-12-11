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
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/proxyentry"
	"github.com/zchee/claude-model-gateway/internal/release"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

const (
	maxVersionOutput    = 4096
	versionProbeTimeout = 10 * time.Second
	maxRetainedBackups  = 2
	maxBackupAttempts   = 64
	servingMarkerFile   = "proxy-serving-version.txt"
)

var semverTripleRe = regexp.MustCompile(`\d+\.\d+\.\d+`)

type proxySwapState struct {
	proxyPath     string
	stagedRaw     string
	stagedTriple  string
	diskTriple    string
	servingMarker string
	swapped       bool
	needHandoff   bool
	linked        bool
	priorExisted  bool
	backupPath    string
	wroteMarker   bool
	markerPath    string
	sweep         func() error
	close         func()
}

func proxyFileName() string {
	if runtime.GOOS == "windows" {
		return "claude-code-proxy.exe"
	}
	return "claude-code-proxy"
}

func proxyBinaryPath(stateDir string) string {
	return filepath.Join(stateDir, "bin", proxyFileName())
}

// stageAndInstallProxy downloads, verifies and installs the proxy. Setup admitted the legacy evidence before
// staging; the download and the version probes can outlast it, so the evidence carried in ctx is checked again
// after the last probe and before every change of the backups, the serving marker and the installed proxy.
func stageAndInstallProxy(ctx context.Context, lc Lifecycle, stateDir string, environ []string, stopped bool, logOut io.Writer) (proxySwapState, error) {
	if anchor := configanchor.From(ctx, stateDir); anchor != nil {
		return stageAndInstallProxyAnchored(ctx, lc, anchor, environ, stopped, logOut)
	}
	binDir := filepath.Join(stateDir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return proxySwapState{}, err
	}
	proxyDest := proxyBinaryPath(stateDir)
	if swap, err := preserveLinkedProxy(proxyDest, stateDir, nil, logOut); swap.linked || err != nil {
		return swap, err
	}
	cleanStaleStages(binDir)

	stageDir, err := os.MkdirTemp(binDir, "stage-*")
	if err != nil {
		return proxySwapState{}, err
	}
	defer func() { _ = os.RemoveAll(stageDir) }()
	if err := os.Chmod(stageDir, 0o700); err != nil {
		return proxySwapState{}, err
	}

	httpClient := lc.HTTPClient
	var ownClient *http.Client
	if httpClient == nil {
		ownClient = newLocalHTTPClient()
		defer ownClient.CloseIdleConnections()
		httpClient = ownClient
	}
	client := release.Client{HTTP: httpClient, Environ: environ, Log: logOut}

	var stagedPath string
	if lc.StageProxy != nil {
		stagedPath, err = lc.StageProxy(ctx, client, stageDir, runtime.GOOS, runtime.GOARCH)
	} else {
		stagedPath, err = client.StageProxy(ctx, stageDir, runtime.GOOS, runtime.GOARCH)
	}
	if err != nil {
		return proxySwapState{}, err
	}

	stagedInfo, err := os.Lstat(stagedPath)
	if err != nil {
		return proxySwapState{}, err
	}
	if err := validateExecutableFile(stagedPath, stagedInfo); err != nil {
		return proxySwapState{}, err
	}
	stagedRaw, stagedTriple, err := probeProxyVersion(ctx, stagedPath, environ)
	if err != nil {
		return proxySwapState{}, fmt.Errorf("could not verify staged proxy version: %w", err)
	}
	if stagedTriple == "" {
		return proxySwapState{}, errors.New("could not parse staged proxy version")
	}

	markerPath := filepath.Join(stateDir, servingMarkerFile)
	state := proxySwapState{
		proxyPath:    proxyDest,
		stagedRaw:    stagedRaw,
		stagedTriple: stagedTriple,
		markerPath:   markerPath,
	}

	if info, statErr := os.Lstat(proxyDest); statErr == nil {
		if err := validateExecutableFile(proxyDest, info); err != nil {
			return proxySwapState{}, err
		}
		state.priorExisted = true
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return proxySwapState{}, statErr
	}

	var diskTriple string
	if state.priorExisted {
		_, diskTriple, _ = probeProxyVersion(ctx, proxyDest, environ)
		state.diskTriple = diskTriple
	}

	check := func() error { return selfinstall.CheckAdmittedEvidence(ctx) }
	if err := check(); err != nil {
		return proxySwapState{}, err
	}
	marker, err := readServingMarker(markerPath)
	if err != nil {
		return proxySwapState{}, err
	}
	state.servingMarker = marker

	if state.priorExisted && diskTriple != "" && diskTriple == stagedTriple {
		if marker != "" && marker != stagedTriple {
			// Prior run swapped the binary on disk and wrote the previous serving marker before failing handoff.
			state.needHandoff = true
			return state, nil
		}
		if marker == stagedTriple {
			if err := check(); err != nil {
				return proxySwapState{}, err
			}
			_ = os.Remove(markerPath)
		}
		_, _ = fmt.Fprintln(logOut, "model-gateway: proxy unchanged; keeping its authenticated process running.")
		return state, nil
	}

	if state.priorExisted {
		oldLabel := cmp.Or(diskTriple, "unknown")
		backupPath, err := createExclusiveBackup(proxyDest, binDir, oldLabel, time.Now().UnixMilli(), check)
		if err != nil {
			return proxySwapState{}, err
		}
		state.backupPath = backupPath
		if diskTriple != "" && !stopped {
			if err := writeServingMarker(markerPath, diskTriple, atomicfile.BeforeCommit(check)); err != nil {
				_ = os.Remove(backupPath)
				return proxySwapState{}, err
			}
			state.wroteMarker = true
		}
	}

	if err := os.Chmod(stagedPath, 0o755); err != nil {
		return proxySwapState{}, rollbackOnSwapError(state, err)
	}
	if err := check(); err != nil {
		// A refusal keeps its own diagnostic; the swap's backup and marker are undone first.
		return proxySwapState{}, errors.Join(err, restoreProxyBackup(state))
	}
	if err := os.Rename(stagedPath, proxyDest); err != nil {
		return proxySwapState{}, rollbackOnSwapError(state, err)
	}
	state.swapped = true
	state.needHandoff = true
	return state, nil
}

func preserveLinkedProxy(path, stateDir string, bin *os.File, logOut io.Writer) (proxySwapState, error) {
	entry, err := proxyentry.Inspect(path, stateDir, bin)
	switch entry.Kind {
	case proxyentry.Accepted:
		_, _ = fmt.Fprintf(logOut, "model-gateway: proxy is a symlink to %q; leaving it unchanged.\n", entry.Target)
		return proxySwapState{linked: true}, nil
	case proxyentry.Dangling:
		return proxySwapState{}, fmt.Errorf("unsafe proxy binary %s: not a regular file", path)
	case proxyentry.Refused:
		return proxySwapState{}, fmt.Errorf("unsafe proxy binary %s: %w", path, err)
	default:
		// Leave ordinary entry errors to the existing install path.
		return proxySwapState{}, nil
	}
}

func validateExecutableFile(path string, info fs.FileInfo) error {
	if !info.Mode().IsRegular() {
		return fmt.Errorf("unsafe proxy binary %s: not a regular file", path)
	}
	if !ownedByCaller(info) {
		return fmt.Errorf("unsafe proxy binary %s: not owned by current user", path)
	}
	if info.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("unsafe proxy binary %s: writable by group or others", path)
	}
	return nil
}

func rollbackOnSwapError(state proxySwapState, cause error) error {
	if !state.priorExisted || state.backupPath == "" {
		return cause
	}
	if restoreErr := restoreProxyBackup(state); restoreErr != nil {
		return fmt.Errorf("%w (restore also failed: %w)", cause, restoreErr)
	}
	return fmt.Errorf("proxy upgrade failed (%w); original proxy restored", cause)
}

func restoreProxyBackup(state proxySwapState) error {
	if !state.priorExisted || state.backupPath == "" {
		return nil
	}
	bInfo, bErr := os.Lstat(state.backupPath)
	pInfo, pErr := os.Lstat(state.proxyPath)
	if bErr == nil && pErr == nil && os.SameFile(bInfo, pInfo) {
		if err := os.Remove(state.backupPath); err != nil {
			return err
		}
	} else if err := os.Rename(state.backupPath, state.proxyPath); err != nil {
		return err
	}
	if state.wroteMarker {
		// Put back the marker the swap replaced, so an abandoned swap leaves the serving record as it found it.
		if state.servingMarker != "" {
			return writeServingMarker(state.markerPath, state.servingMarker)
		}
		_ = os.Remove(state.markerPath)
	}
	return nil
}

func probeProxyVersion(ctx context.Context, binary string, environ []string) (raw, triple string, err error) {
	probeCtx, cancel := context.WithTimeout(ctx, versionProbeTimeout)
	defer cancel()

	envCopy := []string{}
	if environ != nil {
		envCopy = append(envCopy, environ...)
	}
	cmd := &exec.Cmd{
		Path:   binary,
		Args:   []string{binary, "--version"},
		Env:    envCopy,
		Stderr: io.Discard,
	}
	setProcessGroup(cmd)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", "", err
	}
	if err := cmd.Start(); err != nil {
		return "", "", err
	}

	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}

	var (
		waitMu sync.Mutex
		exited bool
	)
	stopKill := context.AfterFunc(probeCtx, func() {
		waitMu.Lock()
		defer waitMu.Unlock()
		if !exited {
			killProcessGroup(pid)
		}
	})

	var (
		out      []byte
		readErr  error
		exceeded bool
		wg       sync.WaitGroup
	)
	wg.Go(func() {
		out, exceeded, readErr = readBoundedOutput(stdout, maxVersionOutput, cancel)
	})
	wg.Wait()

	waitErr := cmd.Wait()
	waitMu.Lock()
	exited = true
	waitMu.Unlock()
	stopKill()

	if exceeded {
		return "", "", errors.New("proxy --version output exceeded limit")
	}
	if ctxErr := probeCtx.Err(); ctxErr != nil {
		return "", "", ctxErr
	}
	if readErr != nil {
		return "", "", readErr
	}
	if waitErr != nil {
		return "", "", waitErr
	}

	trimmed := strings.TrimSpace(string(out))
	return trimmed, semverTripleRe.FindString(trimmed), nil
}

func readBoundedOutput(r io.Reader, limit int, onExceed context.CancelFunc) ([]byte, bool, error) {
	buf := make([]byte, 0, min(limit, 512))
	chunk := make([]byte, 512)
	for {
		n, err := r.Read(chunk)
		if n > 0 {
			if len(buf)+n > limit {
				onExceed()
				_, _ = io.Copy(io.Discard, r)
				return nil, true, nil
			}
			buf = append(buf, chunk[:n]...)
		}
		if err == io.EOF {
			return buf, false, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
}

func createExclusiveBackup(proxyDest, binDir, oldLabel string, startMS int64, check func() error) (string, error) {
	prefix := proxyFileName() + ".old-" + oldLabel + "-"
	for offset := range int64(maxBackupAttempts) {
		if err := check(); err != nil {
			return "", err
		}
		candidate := filepath.Join(binDir, prefix+strconv.FormatInt(startMS+offset, 10))
		err := os.Link(proxyDest, candidate)
		if err == nil {
			return candidate, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return "", err
		}
	}
	return "", fmt.Errorf("could not create unique backup for %s", proxyDest)
}

func writeServingMarker(markerPath, version string, opts ...atomicfile.WriteOption) error {
	return atomicfile.WriteFile(markerPath, []byte(version+"\n"), 0o600, opts...)
}

func readServingMarker(markerPath string) (string, error) {
	data, err := os.ReadFile(markerPath)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

func cleanStaleStages(binDir string) {
	entries, err := os.ReadDir(binDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "stage-") {
			_ = os.RemoveAll(filepath.Join(binDir, entry.Name()))
		}
	}
}

func sweepOldProxyBackups(binDir, keepBackup string) {
	entries, err := os.ReadDir(binDir)
	if err != nil {
		return
	}
	prefix := proxyFileName() + ".old-"
	type backupItem struct {
		path    string
		modTime time.Time
		name    string
	}
	var backups []backupItem
	keepBase := ""
	if keepBackup != "" {
		keepBase = filepath.Base(keepBackup)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) || entry.IsDir() {
			continue
		}
		info, infoErr := entry.Info()
		var mod time.Time
		if infoErr == nil {
			mod = info.ModTime()
		}
		backups = append(backups, backupItem{
			path:    filepath.Join(binDir, name),
			modTime: mod,
			name:    name,
		})
	}
	if len(backups) <= maxRetainedBackups {
		return
	}
	slices.SortFunc(backups, func(a, b backupItem) int {
		if c := b.modTime.Compare(a.modTime); c != 0 {
			return c
		}
		return cmp.Compare(b.name, a.name)
	})
	kept := 0
	for _, b := range backups {
		if b.name == keepBase || kept < maxRetainedBackups {
			kept++
			continue
		}
		_ = os.Remove(b.path)
	}
}
