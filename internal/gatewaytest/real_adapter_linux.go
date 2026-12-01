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

//go:build process && linux

package gatewaytest

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

const realAdapterStreamLimit = 16 << 20

func readProcStatStartToken(pid int) (state string, ppid int, startToken string, err error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", 0, "", err
	}
	_, after, ok := strings.CutLast(string(data), ")")
	if !ok {
		return "", 0, "", fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	fields := strings.Fields(after)
	// Fields after ")": [0]=state [1]=ppid ... [19]=starttime (field 22 overall).
	if len(fields) < 20 {
		return "", 0, "", fmt.Errorf("short /proc/%d/stat (%d fields)", pid, len(fields))
	}
	ppid, err = strconv.Atoi(fields[1])
	if err != nil {
		return "", 0, "", fmt.Errorf("invalid ppid in /proc/%d/stat: %w", pid, err)
	}
	startTicks := fields[19]
	if startTicks == "" {
		return "", 0, "", fmt.Errorf("empty start time in /proc/%d/stat", pid)
	}
	return fields[0], ppid, fmt.Sprintf("%d:%s", pid, startTicks), nil
}

func statDevInode(info os.FileInfo) (uint64, uint64, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, fmt.Errorf("missing *syscall.Stat_t for %s", info.Name())
	}
	return st.Dev, st.Ino, nil
}

func runAdmittedRealCommand(ctx context.Context, req RealRequest, resolvedCwd string, entries []string, exeFile *os.File, exePinned PinnedFile, exeSHA [32]byte, cwdDir *os.File) (RealObservation, error) {
	emptySHA := sha256.Sum256(nil)
	refused := func(err error) (RealObservation, error) {
		return RealObservation{
			PreStartRefusal: true,
			StdoutSHA256:    emptySHA,
			StderrSHA256:    emptySHA,
		}, err
	}

	exeStatInfo, err := exeFile.Stat()
	if err != nil {
		return refused(fmt.Errorf("%w: stat retained executable: %w", ErrRealAdapterDigest, err))
	}
	wantExeDev, wantExeIno, err := statDevInode(exeStatInfo)
	if err != nil {
		return refused(fmt.Errorf("%w: %w", ErrRealAdapterDigest, err))
	}
	cwdStatInfo, err := cwdDir.Stat()
	if err != nil {
		return refused(errors.Join(ErrOutsideSandbox, err))
	}
	wantCwdDev, wantCwdIno, err := statDevInode(cwdStatInfo)
	if err != nil {
		return refused(errors.Join(ErrOutsideSandbox, err))
	}

	outR, outW, err := os.Pipe()
	if err != nil {
		return refused(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = outR.Close()
		_ = outW.Close()
		return refused(err)
	}

	var inR, inW *os.File
	if len(req.Stdin) > 0 {
		inR, inW, err = os.Pipe()
		if err != nil {
			_ = outR.Close()
			_ = outW.Close()
			_ = errR.Close()
			_ = errW.Close()
			return refused(err)
		}
	} else {
		inR, err = os.Open(os.DevNull)
		if err != nil {
			_ = outR.Close()
			_ = outW.Close()
			_ = errR.Close()
			_ = errW.Close()
			return refused(err)
		}
	}

	cmd := &exec.Cmd{
		Path:        "/proc/self/fd/3",
		Args:        slices.Clone(req.Cmd.Args),
		Env:         entries,
		Dir:         resolvedCwd,
		Stdin:       inR,
		Stdout:      outW,
		Stderr:      errW,
		ExtraFiles:  []*os.File{exeFile},
		SysProcAttr: &unix.SysProcAttr{Setpgid: true},
	}

	if err := cmd.Start(); err != nil {
		_ = inR.Close()
		if inW != nil {
			_ = inW.Close()
		}
		_ = outR.Close()
		_ = outW.Close()
		_ = errR.Close()
		_ = errW.Close()
		return refused(err)
	}

	_ = inR.Close()
	_ = outW.Close()
	_ = errW.Close()

	pid := cmd.Process.Pid
	obs := RealObservation{
		Admitted:     true,
		PID:          pid,
		ExeDev:       wantExeDev,
		ExeInode:     wantExeIno,
		ExeSHA256:    exeSHA,
		CwdDev:       wantCwdDev,
		CwdInode:     wantCwdIno,
		StdoutSHA256: emptySHA,
		StderrSHA256: emptySHA,
	}

	var (
		mu     sync.Mutex
		reaped bool
	)
	killGroup := func() {
		mu.Lock()
		defer mu.Unlock()
		if reaped || pid <= 1 {
			return
		}
		// Signal the isolated process group first so descendants holding pipes or FIFOs are torn down before Wait.
		_ = unix.Kill(-pid, unix.SIGKILL)
		_ = unix.Kill(pid, unix.SIGKILL)
	}

	reqCtx, cancelReq := context.WithTimeout(context.Background(), req.Timeout)
	defer cancelReq()

	callerDone := make(chan struct{})
	stopCaller := context.AfterFunc(ctx, func() {
		defer close(callerDone)
		killGroup()
	})
	timeoutDone := make(chan struct{})
	stopTimeout := context.AfterFunc(reqCtx, func() {
		defer close(timeoutDone)
		killGroup()
	})

	// Inspect /proc/<pid> while stdin is still held open (for stdin-reading processes) or immediately after start.
	procState, ppid, startToken, statErr := readProcStatStartToken(pid)
	var obsErr error
	switch {
	case statErr != nil:
		obsErr = fmt.Errorf("%w: process identity observation failed for pid %d: %w", ErrRealAdapterPolicy, pid, statErr)
	case ppid != os.Getpid() || startToken == "":
		obsErr = fmt.Errorf("%w: process identity observation failed for pid %d (ppid=%d)", ErrRealAdapterPolicy, pid, ppid)
	default:
		obs.StartToken = startToken
		if exeInfo, perr := os.Stat(fmt.Sprintf("/proc/%d/exe", pid)); perr == nil {
			gotDev, gotIno, derr := statDevInode(exeInfo)
			if derr != nil || gotDev != wantExeDev || gotIno != wantExeIno {
				obsErr = fmt.Errorf("%w: running image (%d:%d) differs from pinned %s (%d:%d)", ErrRealAdapterDigest, gotDev, gotIno, exePinned.Path, wantExeDev, wantExeIno)
			}
		} else if procState != "Z" {
			obsErr = fmt.Errorf("%w: live process %d /proc/exe stat failed: %w", ErrRealAdapterDigest, pid, perr)
		}
		if obsErr == nil {
			if cwdInfo, cerr := os.Stat(fmt.Sprintf("/proc/%d/cwd", pid)); cerr == nil {
				gotDev, gotIno, derr := statDevInode(cwdInfo)
				if derr != nil || gotDev != wantCwdDev || gotIno != wantCwdIno {
					obsErr = fmt.Errorf("%w: running cwd (%d:%d) differs from checked cwd (%d:%d)", ErrOutsideSandbox, gotDev, gotIno, wantCwdDev, wantCwdIno)
				}
			} else if procState != "Z" {
				obsErr = fmt.Errorf("%w: live process %d /proc/cwd stat failed: %w", ErrOutsideSandbox, pid, cerr)
			}
		}
	}

	var stdinErr error
	var stdinWG sync.WaitGroup
	if inW != nil {
		if obsErr != nil {
			_ = inW.Close()
		} else {
			stdinWG.Go(func() {
				_, werr := inW.Write(req.Stdin)
				cerr := inW.Close()
				if werr != nil && !errors.Is(werr, unix.EPIPE) {
					stdinErr = werr
				} else if cerr != nil && !errors.Is(cerr, os.ErrClosed) {
					stdinErr = cerr
				}
			})
		}
	}

	if obsErr != nil {
		killGroup()
	}

	type streamRead struct {
		data []byte
		err  error
	}
	outCh := make(chan streamRead, 1)
	errCh := make(chan streamRead, 1)
	readBounded := func(r *os.File, ch chan<- streamRead) {
		defer func() { _ = r.Close() }()
		b, rerr := io.ReadAll(io.LimitReader(r, realAdapterStreamLimit+1))
		ch <- streamRead{data: b, err: rerr}
	}
	go readBounded(outR, outCh)
	go readBounded(errR, errCh)

	outRes := <-outCh
	errRes := <-errCh
	stdinWG.Wait()

	// Wait for the child to reach an exited zombie state without reaping so timeout/cancel watchers stay active if
	// the child closed stdio early, then join callbacks before Wait consumes the PID.
	waitExitedNoReap(pid)

	callerFired := !stopCaller()
	if callerFired {
		<-callerDone
	}
	timeoutFired := !stopTimeout()
	if timeoutFired {
		<-timeoutDone
	}
	cancelReq()

	mu.Lock()
	reaped = true
	mu.Unlock()

	waitErr := cmd.Wait()
	obs.Reaped = true
	obs.Exited = true
	obs.Stdout = outRes.data
	obs.Stderr = errRes.data
	obs.StdoutSHA256 = sha256.Sum256(outRes.data)
	obs.StderrSHA256 = sha256.Sum256(errRes.data)

	if waitErr == nil {
		code := 0
		obs.ExitCode = &code
	} else if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
		if ws, sok := exitErr.Sys().(syscall.WaitStatus); sok {
			switch {
			case ws.Exited():
				code := ws.ExitStatus()
				obs.ExitCode = &code
				waitErr = nil
			case ws.Signaled():
				obs.Signal = int(ws.Signal())
			}
		}
	}

	if obs.ExitCode == nil {
		switch {
		case callerFired && ctx.Err() != nil:
			obs.Canceled = true
		case timeoutFired && errors.Is(reqCtx.Err(), context.DeadlineExceeded):
			obs.TimedOut = true
		}
	}

	if obsErr != nil {
		return obs, obsErr
	}
	if len(outRes.data) > realAdapterStreamLimit || len(errRes.data) > realAdapterStreamLimit {
		return obs, fmt.Errorf("%w: child output exceeded stream limit", ErrRealAdapterContext)
	}
	if outRes.err != nil {
		return obs, outRes.err
	}
	if errRes.err != nil {
		return obs, errRes.err
	}
	if stdinErr != nil && !obs.Canceled && !obs.TimedOut {
		return obs, stdinErr
	}
	if obs.Canceled {
		return obs, ctx.Err()
	}
	if obs.TimedOut {
		return obs, context.DeadlineExceeded
	}
	return obs, waitErr
}

func waitExitedNoReap(pid int) {
	if pid <= 1 {
		return
	}
	var siginfo unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, pid, &siginfo, unix.WEXITED|unix.WNOWAIT, nil)
		if !errors.Is(err, unix.EINTR) {
			return
		}
	}
}
