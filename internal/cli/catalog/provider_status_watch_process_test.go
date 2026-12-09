//go:build process && (darwin || linux)

package catalog_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// catalogOverflowWatch starts its cancellation deadline only after the status child emits the permitted prefix.
type catalogOverflowWatch struct {
	ready        string
	ack, release int
}

func newCatalogOverflowWatch(t *testing.T, ready, ack, release string) catalogOverflowWatch {
	t.Helper()
	open := func(path string) int {
		if err := unix.Mkfifo(path, 0o600); err != nil {
			t.Fatal(err)
		}
		rd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Close(rd) })
		wr, err := unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Close(wr) })
		return wr
	}
	return catalogOverflowWatch{ready: ready, ack: open(ack), release: open(release)}
}

func (w catalogOverflowWatch) observe(ctx context.Context) error {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	startup := time.NewTimer(5 * time.Second)
	defer startup.Stop()
	var pid int
	for pid == 0 {
		raw, err := os.ReadFile(w.ready)
		if err != nil && !os.IsNotExist(err) {
			return w.stop(fmt.Errorf("read overflow fixture ready record: %w", err))
		}
		if value, complete := strings.CutSuffix(string(raw), "\n"); complete {
			pid, err = strconv.Atoi(value)
			if err != nil || pid <= 1 || pid == os.Getpid() {
				return w.stop(fmt.Errorf("invalid overflow fixture PID record: %q", raw))
			}
			if err := unix.Kill(pid, 0); err != nil {
				return w.stop(fmt.Errorf("overflow fixture child was not outstanding before acknowledgement: %w", err))
			}
			break
		}
		select {
		case <-tick.C:
		case <-startup.C:
			return w.stop(fmt.Errorf("overflow fixture did not publish a complete ready record"))
		case <-ctx.Done():
			return w.stop(fmt.Errorf("overflow fixture ended before ready: %w", ctx.Err()))
		}
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	if _, err := unix.Write(w.ack, []byte("go\n")); err != nil {
		return w.stop(fmt.Errorf("acknowledge overflow fixture prefix: %w", err))
	}
	for {
		err := unix.Kill(pid, 0)
		switch err {
		case unix.ESRCH:
			return nil
		case nil:
		default:
			return w.releaseOutstanding(pid, fmt.Errorf("probe of overflow fixture child failed: %w", err))
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			if unix.Kill(pid, 0) == unix.ESRCH {
				return nil
			}
			return w.releaseOutstanding(pid, fmt.Errorf("overflow status child %d was outstanding at its release deadline", pid))
		case <-ctx.Done():
			return w.releaseOutstanding(pid, fmt.Errorf("overflow fixture context ended while observing child: %w", ctx.Err()))
		}
	}
}

func (w catalogOverflowWatch) stop(problem error) error {
	if _, err := unix.Write(w.ack, []byte("stop\n")); err != nil {
		return fmt.Errorf("%w; stop the unacknowledged fixture: %w", problem, err)
	}
	return problem
}

func (w catalogOverflowWatch) releaseOutstanding(pid int, problem error) error {
	if unix.Kill(pid, 0) == unix.ESRCH {
		return problem
	}
	if _, err := unix.Write(w.release, []byte("release\n")); err != nil {
		return fmt.Errorf("%w; release fixture: %w", problem, err)
	}
	return problem
}
