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

package pins_test

import (
	"bytes"
	"cmp"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

// Fixture names and the lifetime constants every row process and fixture process obeys. Each
// lifetime is counted from the process's own first statement.
const (
	// pinsTClaudeHelper stands in for the Claude CLI that the code under test starts.
	pinsTClaudeHelper = "pinst-claude"
	// pinsTRowHelper is the row process: the only process that calls RefreshDetected.
	pinsTRowHelper = "pinst-row"
	// pinsTFixtureLife ends every fixture, whatever it is doing.
	pinsTFixtureLife = 25 * time.Second
	// pinsTRowLife ends the row process; the launcher's own bound is pinsTLaunchLimit.
	pinsTRowLife = 28 * time.Second
	// pinsTLaunchLimit is the gatewaytest launcher's bound on the row process (its maximum).
	pinsTLaunchLimit = 30 * time.Second
	// pinsTHoldDefault is when a holding fixture ends naturally unless its step says
	// otherwise; it is longer than every probe timeout a row gives and shorter than the row's life,
	// so a probe without a timeout returns with the fixture's late output.
	pinsTHoldDefault = 20 * time.Second
	// pinsTWitnessBound is how long teardown waits for the witness's end of input.
	pinsTWitnessBound = 10 * time.Second
	// pinsTReleaseWait is waited after a failed teardown before anything of the row is released:
	// the longest fixture lifetime plus a margin.
	pinsTReleaseWait = pinsTFixtureLife + 5*time.Second
	// pinsTVersion is what the version fixture prints unless a row says otherwise.
	pinsTVersion = "fixture 2.0"
	// pinsTRowInput is the row process's own standard input; a probe that inherits it shows it.
	pinsTRowInput = "inherited row input\n"
	// pinsTSentinel is set for the row process and not given in the options; a probe that inherits
	// the ambient environment shows its name.
	pinsTSentinel = "PINST_AMBIENT_SENTINEL"
)

// pinsTShownEnv are the variables whose values a fixture records; of every other variable it records
// only the name.
var pinsTShownEnv = []string{
	"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "DISABLE_AUTOUPDATER", "DISABLE_TELEMETRY", "DISABLE_ERROR_REPORTING",
	"NO_PROXY", "no_proxy", "PINST_KEEP", "ANTHROPIC_MODEL", "ANTHROPIC_API_KEY_HELPER", "HOME", "PATH", "TMPDIR",
}

// pinsTChunk is one write of a fixture: Text repeated Repeat times (once when zero), to standard
// error when Stderr is set, after a pause of PauseMS milliseconds.
type pinsTChunk struct {
	Text    string `json:"text,omitzero"`
	Repeat  int    `json:"repeat,omitzero"`
	Stderr  bool   `json:"stderr,omitzero"`
	PauseMS int    `json:"pauseMS,omitzero"`
}

// pinsTStep is what one fixture invocation does after admission, in this order: ignore SIGTERM if
// IgnoreTerm; record what it was given; wait for the same attempt of Peer to start if Peer is set (exiting 1 if it does not within
// PeerWaitMS); read standard input to its end; sleep DelayMS; write Chunks; write its ready marker;
// then either hold (until HoldMS after its first statement, or until the row releases it when
// Release is set) and write HoldText and exit 0, or exit with Exit. It writes its natural-end marker
// right before it exits by itself.
type pinsTStep struct {
	Chunks     []pinsTChunk `json:"chunks,omitzero"`
	Exit       int          `json:"exit,omitzero"`
	Hold       bool         `json:"hold,omitzero"`
	HoldMS     int          `json:"holdMS,omitzero"`
	HoldText   string       `json:"holdText,omitzero"`
	Release    bool         `json:"release,omitzero"`
	IgnoreTerm bool         `json:"ignoreTerm,omitzero"`
	DelayMS    int          `json:"delayMS,omitzero"`
	Peer       string       `json:"peer,omitzero"`
	PeerWaitMS int          `json:"peerWaitMS,omitzero"`
	ReadState  bool         `json:"readState,omitzero"`
}

// pinsTConfig is a fixture's configuration file. Steps maps "version" and each alias to the steps
// of its successive invocations; the last step repeats.
type pinsTConfig struct {
	Dir      string                 `json:"dir"`
	StateDir string                 `json:"stateDir"`
	StateDev uint64                 `json:"stateDev"`
	StateIno uint64                 `json:"stateIno"`
	Steps    map[string][]pinsTStep `json:"steps"`
}

// pinsTRecord is what one fixture invocation saw. The base URL is reduced to an offline verdict and
// every variable outside pinsTShownEnv to its name.
type pinsTRecord struct {
	Args      []string          `json:"args"`
	EnvNames  []string          `json:"envNames"`
	EnvValues map[string]string `json:"envValues"`
	BaseURL   string            `json:"baseURL"`
	Stdin     string            `json:"stdin,omitzero"`
	StdinEOF  bool              `json:"stdinEOF,omitzero"`
	State     string            `json:"state,omitzero"`
	StateSeen bool              `json:"stateSeen,omitzero"`
	PeerSeen  bool              `json:"peerSeen,omitzero"`
}

// pinsTRowConfig is the row process's configuration file.
type pinsTRowConfig struct {
	Executable  string   `json:"executable"`
	Environ     []string `json:"environ"`
	StateDir    string   `json:"stateDir"`
	StateDev    uint64   `json:"stateDev"`
	StateIno    uint64   `json:"stateIno"`
	TimeoutMS   int64    `json:"timeoutMS"`
	TTLMS       int64    `json:"ttlMS"`
	Force       bool     `json:"force,omitzero"`
	Dir         string   `json:"dir"`
	Result      string   `json:"result"`
	CancelAfter []string `json:"cancelAfter,omitzero"`
	DelayMS     int      `json:"delayMS,omitzero"`
	BreakAfter  string   `json:"breakAfter,omitzero"`
	Release     string   `json:"release,omitzero"`
}

// pinsTOutcome is what the row process saw RefreshDetected return.
type pinsTOutcome struct {
	CLIVersion  string              `json:"cliVersion,omitzero"`
	Detected    map[string]string   `json:"detected,omitzero"`
	DetectedFor map[string]string   `json:"detectedFor,omitzero"`
	CatalogPins map[string]string   `json:"catalogPins,omitzero"`
	Retired     map[string][]string `json:"retired,omitzero"`
	Err         string              `json:"err,omitzero"`
	HasErr      bool                `json:"hasErr,omitzero"`
	Canceled    bool                `json:"canceled,omitzero"`
	Panic       string              `json:"panic,omitzero"`
	Reap        string              `json:"reap,omitzero"`
	Note        string              `json:"note,omitzero"`
}

func (o pinsTOutcome) cache() pins.Cache {
	return pins.Cache{CLIVersion: o.CLIVersion, Detected: o.Detected, DetectedFor: o.DetectedFor, CatalogPins: o.CatalogPins, Retired: o.Retired}
}

// TestGatewayFixtureHelper is the package's one entry for gatewaytest's subprocess helpers.
func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{
		pinsTClaudeHelper: pinsTFakeClaude,
		pinsTRowHelper:    pinsTRowProcess,
	})
}

// pinsTWitnessOf is the witness FIFO of the row whose fixture configuration is cfgPath: a fixed name
// in the same row directory, so admission needs no file to be read first.
func pinsTWitnessOf(cfgPath string) string {
	return filepath.Join(filepath.Dir(cfgPath), "admission", "witness")
}

// pinsTAdmit opens the row's witness FIFO for writing without blocking and without creating it, and
// checks that the name still refers to the FIFO it opened. It returns the raw descriptor, which has
// no finalizer and stays open until the process exits, or false when the row has closed admission.
func pinsTAdmit(witness string) (int, bool) {
	fd, err := unix.Open(witness, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, false
	}
	var opened, named unix.Stat_t
	if unix.Fstat(fd, &opened) != nil || unix.Stat(witness, &named) != nil ||
		opened.Mode&unix.S_IFMT != unix.S_IFIFO || opened.Dev != named.Dev || opened.Ino != named.Ino {
		_ = unix.Close(fd)
		return -1, false
	}
	return fd, true
}

// pinsTOpenState opens the row's home, which the row made before the code under test started, and
// from it the state directory through pinsTOpenAt, returning the descriptor only when it is the
// directory the row recorded (device dev, inode ino). stateDir itself is never opened by pathname, so
// a link or a FIFO put in its place fails the open without being followed or waited on.
func pinsTOpenState(stateDir string, dev, ino uint64) (*pinsTDir, bool) {
	home, err := pinsTOpenDirPath(filepath.Dir(stateDir))
	if err != nil {
		return nil, false
	}
	defer func() { _ = home.Close() }()
	dir, err := home.openDir(filepath.Base(stateDir), &pinsTID{dev: dev, ino: ino})
	if err != nil {
		return nil, false
	}
	return dir, true
}

// renameAt renames the entry old to new, both in d.
func (d *pinsTDir) renameAt(old, new string) error {
	if err := unix.Renameat(d.fd, old, d.fd, new); err != nil {
		return &fs.PathError{Op: "renameat", Path: old, Err: err}
	}
	return nil
}

// mkdirAt creates the directory name in d.
func (d *pinsTDir) mkdirAt(name string, perm uint32) error {
	if err := unix.Mkdirat(d.fd, name, perm); err != nil {
		return &fs.PathError{Op: "mkdirat", Path: name, Err: err}
	}
	return nil
}

// createAt creates the regular file name in d, failing when any entry, a link included, already has
// that name, and writes data to it.
func (d *pinsTDir) createAt(name, data string) error {
	fd, err := unix.Openat(d.fd, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return &fs.PathError{Op: "openat", Path: name, Err: err}
	}
	f := os.NewFile(uintptr(fd), name)
	_, err = f.WriteString(data)
	return errors.Join(err, f.Close())
}

// pinsTLoad reads a fixture configuration; any failure ends the process having written nothing.
func pinsTLoad(path string) pinsTConfig {
	raw, err := os.ReadFile(path)
	var cfg pinsTConfig
	if err != nil || json.Unmarshal(raw, &cfg) != nil {
		syscall.Exit(72)
	}
	return cfg
}

// pinsTKey is the invocation's key, built only from fixed names: "version", an alias the gateway
// pins, or "unknown-alias" for any other model argument.
func pinsTKey(product []string) string {
	if slices.Contains(product, "--version") {
		return "version"
	}
	i := slices.Index(product, "--model")
	if i >= 0 && i+1 < len(product) && slices.Contains([]string{"opus", "sonnet", "fable"}, product[i+1]) {
		return product[i+1]
	}
	return "unknown-alias"
}

// pinsTMark creates the empty marker dir/name.
func pinsTMark(dir, name string) {
	if os.WriteFile(filepath.Join(dir, name), nil, 0o600) != nil {
		syscall.Exit(77)
	}
}

// pinsTSeen reports whether the marker dir/name exists, polling until deadline and looking once more
// after it.
func pinsTSeen(dir, name string, deadline time.Time) bool {
	for {
		_, err := os.Stat(filepath.Join(dir, name))
		if err == nil {
			return true
		}
		if time.Now().After(deadline) {
			_, err = os.Stat(filepath.Join(dir, name))
			return err == nil
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// pinsTSave writes rec to dir/name.json through a temporary name, so a reader never sees a partial
// record.
func pinsTSave(dir, name string, rec pinsTRecord) {
	data, err := json.Marshal(rec)
	if err != nil {
		syscall.Exit(77)
	}
	tmp := filepath.Join(dir, name+".tmp")
	if os.WriteFile(tmp, data, 0o600) != nil || os.Rename(tmp, filepath.Join(dir, name+".json")) != nil {
		syscall.Exit(77)
	}
}

// pinsTURLVerdict classifies a base URL offline, without resolving or dialing it: "loopback" for
// http with a loopback IP literal or localhost and a nonzero port and nothing else, "absent" when
// the variable is not set, otherwise "not a loopback endpoint".
func pinsTURLVerdict(raw string, present bool) string {
	if !present {
		return "absent"
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "not a loopback endpoint"
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil || port < 1 || port > 65535 {
		return "not a loopback endpoint"
	}
	if host := u.Hostname(); host != "localhost" {
		addr, err := netip.ParseAddr(host)
		if err != nil || !addr.IsLoopback() || addr.Zone() != "" {
			return "not a loopback endpoint"
		}
	}
	return "loopback"
}

// pinsTReadInput reads standard input until its end, for at most three seconds.
func pinsTReadInput() (string, bool) {
	type read struct {
		data []byte
		err  error
	}
	done := make(chan read, 1)
	go func() {
		data, err := io.ReadAll(os.Stdin)
		done <- read{data, err}
	}()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case r := <-done:
		return string(r.data), r.err == nil
	case <-timer.C:
		select {
		case r := <-done:
			return string(r.data), r.err == nil
		default:
			return "", false
		}
	}
}

// pinsTFakeClaude is the fixture Claude CLI. Its first statement arms its lifetime timer; it then asks
// for admission through the witness next to its configuration (its first argument), and only once
// admitted does it read the configuration or write a row file. It never makes a network connection. It always ends the process itself.
func pinsTFakeClaude(_ testing.TB, args []string) {
	time.AfterFunc(pinsTFixtureLife, func() { syscall.Exit(70) })
	start := time.Now()
	if len(args) < 1 {
		syscall.Exit(71)
	}
	if _, admitted := pinsTAdmit(pinsTWitnessOf(args[0])); !admitted {
		syscall.Exit(73)
	}
	cfg := pinsTLoad(args[0])
	product := args[1:]
	key := pinsTKey(product)
	attempt := 0
	for n := 1; n <= 8 && attempt == 0; n++ {
		f, err := os.OpenFile(filepath.Join(cfg.Dir, fmt.Sprintf("%s-%d.attempt", key, n)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		switch {
		case err == nil:
			_ = f.Close()
			attempt = n
		case !errors.Is(err, fs.ErrExist):
			syscall.Exit(75)
		}
	}
	steps := cfg.Steps[key]
	if attempt == 0 || len(steps) == 0 {
		syscall.Exit(76)
	}
	step := steps[min(attempt, len(steps))-1]
	if step.IgnoreTerm {
		signal.Ignore(syscall.SIGTERM)
	}
	name := fmt.Sprintf("%s-%d", key, attempt)
	rec := pinsTRecord{Args: product, EnvValues: map[string]string{}}
	base, present := os.LookupEnv("ANTHROPIC_BASE_URL")
	rec.BaseURL = pinsTURLVerdict(base, present)
	for _, kv := range os.Environ() {
		envName, value, _ := strings.Cut(kv, "=")
		rec.EnvNames = append(rec.EnvNames, envName)
		if slices.Contains(pinsTShownEnv, envName) {
			rec.EnvValues[envName] = value
		}
	}
	slices.Sort(rec.EnvNames)
	if step.ReadState {
		// Read through the state directory the row recorded, never through a replacement.
		if dir, ok := pinsTOpenState(cfg.StateDir, cfg.StateDev, cfg.StateIno); ok {
			data, present, err := dir.readFile("detected-pins.json")
			rec.State, rec.StateSeen = string(data), present && err == nil
			_ = dir.Close()
		}
	}
	pinsTSave(cfg.Dir, name+".start", rec)
	if step.Peer != "" {
		rec.PeerSeen = pinsTSeen(cfg.Dir, fmt.Sprintf("%s-%d.start.json", step.Peer, attempt), time.Now().Add(time.Duration(step.PeerWaitMS)*time.Millisecond))
	}
	rec.Stdin, rec.StdinEOF = pinsTReadInput()
	pinsTSave(cfg.Dir, name, rec)
	if step.Peer != "" && !rec.PeerSeen {
		pinsTMark(cfg.Dir, name+".natural")
		syscall.Exit(1)
	}
	time.Sleep(time.Duration(step.DelayMS) * time.Millisecond)
	for _, c := range step.Chunks {
		time.Sleep(time.Duration(c.PauseMS) * time.Millisecond)
		out := os.Stdout
		if c.Stderr {
			out = os.Stderr
		}
		_, _ = out.WriteString(strings.Repeat(c.Text, max(c.Repeat, 1)))
	}
	pinsTMark(cfg.Dir, name+".ready")
	if step.Hold {
		if step.Release {
			pinsTSeen(cfg.Dir, name+".release", start.Add(pinsTFixtureLife-time.Second))
		} else {
			hold := time.Duration(cmp.Or(step.HoldMS, int(pinsTHoldDefault/time.Millisecond))) * time.Millisecond
			time.Sleep(time.Until(start.Add(hold)))
		}
		_, _ = os.Stdout.WriteString(step.HoldText)
		pinsTMark(cfg.Dir, name+".natural")
		syscall.Exit(0)
	}
	pinsTMark(cfg.Dir, name+".natural")
	syscall.Exit(step.Exit)
}

// pinsTRowProcess is the row process: the only process that calls RefreshDetected. Its first
// statement arms its lifetime timer. It runs the call, optionally cancels it or makes the state
// directory unusable once given fixture markers exist, decides on Linux whether the code under test
// left a child of this process unreaped, and writes the outcome.
func pinsTRowProcess(t testing.TB, args []string) {
	time.AfterFunc(pinsTRowLife, func() { syscall.Exit(80) })
	if len(args) != 1 {
		t.Fatalf("row process wants its configuration file, got %q", args)
	}
	raw, err := os.ReadFile(args[0])
	if err != nil {
		t.Fatal(err)
	}
	var cfg pinsTRowConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	// The state directory is held before the code under test starts; the obstruction below is made
	// relative to it.
	state, ok := pinsTOpenState(cfg.StateDir, cfg.StateDev, cfg.StateIno)
	if !ok {
		t.Fatalf("the state directory %s is not the one the row recorded", cfg.StateDir)
	}
	defer func() { _ = state.Close() }()
	opts := pins.ProbeOptions{
		Executable: cfg.Executable, Environ: cfg.Environ, StateDir: cfg.StateDir,
		Timeout: time.Duration(cfg.TimeoutMS) * time.Millisecond, TTL: time.Duration(cfg.TTLMS) * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan pinsTOutcome, 1)
	go func() {
		var o pinsTOutcome
		defer func() {
			if p := recover(); p != nil {
				o.Panic = fmt.Sprint(p)
			}
			done <- o
		}()
		c, err := pins.RefreshDetected(ctx, opts, cfg.Force)
		o = pinsTOutcome{CLIVersion: c.CLIVersion, Detected: c.Detected, DetectedFor: c.DetectedFor, CatalogPins: c.CatalogPins, Retired: c.Retired}
		if err != nil {
			o.Err, o.HasErr, o.Canceled = err.Error(), true, errors.Is(err, context.Canceled)
		}
	}()
	markers := cfg.CancelAfter
	if cfg.BreakAfter != "" {
		markers = []string{cfg.BreakAfter}
	}
	var out pinsTOutcome
	var returned bool
	if len(markers) > 0 {
		out, returned = pinsTAwaitMarkers(cfg.Dir, markers, done)
		if !returned {
			time.Sleep(time.Duration(cfg.DelayMS) * time.Millisecond)
			if cfg.BreakAfter != "" {
				// The prior record was read before the probe started. It is moved aside, and a
				// non-empty directory takes its name, so the publication that follows the release
				// cannot replace it, whatever handle the writer holds on the state directory.
				const record = "detected-pins.json"
				if err := state.renameAt(record, record+".backup"); err != nil {
					t.Fatal(err)
				}
				if err := state.mkdirAt(record, 0o700); err != nil {
					t.Fatal(err)
				}
				made, err := state.lstat(record)
				if err != nil {
					t.Fatal(err)
				}
				obstruction, err := state.openDir(record, &made.id)
				if err != nil {
					t.Fatal(err)
				}
				err = obstruction.createAt("obstruction", "kept")
				if err := errors.Join(err, obstruction.Close()); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(cfg.Dir, cfg.Release+".release"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			} else {
				cancel()
			}
		}
	}
	if !returned {
		out = <-done
	}
	out.Reap = pinsTReapVerdict()
	data, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.Result, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// pinsTAwaitMarkers waits up to fifteen seconds for every marker in dir. A call that returns first is
// taken (returned true); at the deadline a marker that appeared or a result that is ready is still
// used; otherwise the outcome carries a note that fails the row.
func pinsTAwaitMarkers(dir string, markers []string, done <-chan pinsTOutcome) (pinsTOutcome, bool) {
	all := func() bool {
		for _, m := range markers {
			if _, err := os.Stat(filepath.Join(dir, m)); err != nil {
				return false
			}
		}
		return true
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		select {
		case o := <-done:
			return o, true
		default:
		}
		if all() {
			return pinsTOutcome{}, false
		}
		if time.Now().After(deadline) {
			select {
			case o := <-done:
				return o, true
			default:
			}
			if all() {
				return pinsTOutcome{}, false
			}
			o := <-done
			o.Note = fmt.Sprintf("the markers %q did not all appear within 15s", markers)
			return o, true
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// pinsTInit is one stream-json init event naming model, with its LF.
func pinsTInit(model string) string {
	return `{"type":"system","subtype":"init","model":"` + model + `","session_id":"fixture"}` + "\n"
}

// pinsTSays is a step that prints text and exits 0.
func pinsTSays(text string) pinsTStep { return pinsTStep{Chunks: []pinsTChunk{{Text: text}}} }

// pinsTDetects is a step that prints one init event for model and exits 0.
func pinsTDetects(model string) pinsTStep { return pinsTSays(pinsTInit(model)) }

// pinsTFails is a step that prints a valid init event for model and exits 1.
func pinsTFails(model string) pinsTStep {
	s := pinsTDetects(model)
	s.Exit = 1
	return s
}

// pinsTShellQuote quotes s for a POSIX shell.
func pinsTShellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// pinsTRowRun is everything a row observed once its row process was reaped and every fixture had
// left.
type pinsTRowRun struct {
	home, state string
	environ     map[string]string
	prior       string
	records     map[string]pinsTRecord
	markers     []string
	outcome     pinsTOutcome
	ran         bool
	// staging holds the row's home from before the row process started, for the staging check.
	staging *pinsTStagingHold
}

// marked reports whether the fixture marker name exists.
func (rr *pinsTRowRun) marked(name string) bool { return slices.Contains(rr.markers, name) }

// started returns the sorted names of the fixture invocations that were admitted ("version-1").
func (rr *pinsTRowRun) started() []string {
	var out []string
	for _, m := range rr.markers {
		if name, ok := strings.CutSuffix(m, ".attempt"); ok {
			out = append(out, name)
		}
	}
	return out
}

// pinsTLaunchSpec is what pinsTLaunch needs from a row.
type pinsTLaunchSpec struct {
	prior               string
	priorAge            time.Duration
	files               map[string]string
	steps               map[string][]pinsTStep
	force               bool
	timeout, ttl        time.Duration
	environ             func(home string, env map[string]string)
	cancelAfter         []string
	delayMS             int
	breakAfter, release string
	watch               bool
}

// pinsTLaunch builds the row's private tree, holds the read end of its witness FIFO, registers the
// teardown, starts the row process through the gatewaytest launcher with a private environment,
// search path, temporary directory and standard input, and after the launcher reaped it runs the
// teardown and collects what the row observed. The watcher is nil unless spec.watch.
func pinsTLaunch(t *testing.T, spec pinsTLaunchSpec) (*pinsTRowRun, *pinsTWatcher) {
	t.Helper()
	home := t.TempDir()
	rr := &pinsTRowRun{home: home, state: filepath.Join(home, "state")}
	records, tmp, pathDir, bin, admission := filepath.Join(home, "fixture"), filepath.Join(home, "tmp"), filepath.Join(home, "path"), filepath.Join(home, "bin"), filepath.Join(home, "admission")
	for _, dir := range []string{rr.state, records, tmp, pathDir, bin, admission} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	rr.staging = pinsTHoldStaging(t, home, "state")
	witness := filepath.Join(admission, "witness")
	if err := unix.Mkfifo(witness, 0o600); err != nil {
		t.Fatal(err)
	}
	// A raw non-blocking descriptor: Go does not poll FIFOs on Darwin, so no read deadline is used.
	reader, err := unix.Open(witness, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Closed exactly once, so a descriptor number reused after the close is never closed again.
	closeReader := sync.OnceFunc(func() { _ = unix.Close(reader) })
	// Teardown runs once, on every exit of the row, after the launcher has reaped the row process:
	// it closes admission by renaming the FIFO's directory, then reads the FIFO to its end within a
	// bound. On every failure it first closes the read end, so that no later fixture can be admitted
	// (a non-blocking write open fails without a reader), then fails the row, and only then waits
	// until every writer admitted earlier must have ended before anything of the row is released.
	fail := func(format string, args ...any) {
		closeReader()
		t.Errorf(format+"; waiting %v before releasing the row", append(args, pinsTReleaseWait)...)
		time.Sleep(pinsTReleaseWait)
	}
	teardown := sync.OnceFunc(func() {
		defer closeReader()
		if err := os.Rename(admission, admission+".closed"); err != nil {
			fail("closing fixture admission: %v", err)
			return
		}
		// A read answers end of input (0, no error) once no writer holds the FIFO, and EAGAIN while
		// one does; fixtures never write data into it.
		deadline := time.Now().Add(pinsTWitnessBound)
		buf := make([]byte, 64)
		// read retries an interrupted read at once and reports end of input.
		read := func() (bool, error) {
			for {
				n, err := unix.Read(reader, buf)
				switch {
				case errors.Is(err, unix.EINTR):
					continue
				case n == 0 && err == nil:
					return true, nil
				case errors.Is(err, unix.EAGAIN) || n > 0:
					return false, nil
				default:
					return false, err
				}
			}
		}
		for {
			ended, err := read()
			if err != nil {
				fail("reading the witness: %v", err)
				return
			}
			if ended {
				return
			}
			if time.Now().After(deadline) {
				// An end of input that is already there is taken before the failure path runs.
				if ended, err := read(); err == nil && ended {
					return
				}
				fail("a fixture process still held the witness %v after the row process was reaped", pinsTWitnessBound)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
	// Until the teardown is registered, nothing has been started that could write.
	t.Cleanup(closeReader)

	if spec.prior != "" {
		rr.prior = strings.ReplaceAll(spec.prior, "STAMP", strconv.FormatInt(time.Now().Add(-spec.priorAge).UnixMilli(), 10))
		pinsTWrite(t, rr.state, pinsTDetectedFile, rr.prior)
	}
	for name, content := range spec.files {
		pinsTWrite(t, rr.state, name, content)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(home, "fixture.json")
	if pinsTWitnessOf(cfgPath) != witness {
		t.Fatalf("the fixture would look for its witness at %s, not %s", pinsTWitnessOf(cfgPath), witness)
	}
	stateDev, stateIno := rr.staging.dir.id.dev, rr.staging.dir.id.ino
	cfg, err := json.Marshal(pinsTConfig{Dir: records, StateDir: rr.state, StateDev: stateDev, StateIno: stateIno, Steps: spec.steps})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, cfg, 0o600); err != nil {
		t.Fatal(err)
	}
	// The wrapper is only the exec of the fixture entry, with the working directory open read-only
	// on descriptor 3 for the landed dispatcher.
	script := "#!/bin/sh\nexec " + strings.Join([]string{pinsTShellQuote(self), pinsTShellQuote("-test.run=^TestGatewayFixtureHelper$"), "--", pinsTShellQuote("--gatewaytest-helper=" + pinsTClaudeHelper), pinsTShellQuote(cfgPath)}, " ") + ` "$@" 3<.` + "\n"
	exe := filepath.Join(bin, "claude-fixture")
	if err := os.WriteFile(exe, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	rr.environ = gatewaytest.NewEnv(home, nil, map[string]string{"TMPDIR": tmp, "PATH": pathDir}, nil)
	if spec.environ != nil {
		spec.environ(home, rr.environ)
	}
	environ := make([]string, 0, len(rr.environ))
	for _, name := range slices.Sorted(maps.Keys(rr.environ)) {
		environ = append(environ, name+"="+rr.environ[name])
	}
	result := filepath.Join(home, "result.json")
	rowCfg, err := json.Marshal(pinsTRowConfig{
		Executable: exe, Environ: environ, StateDir: rr.state, StateDev: stateDev, StateIno: stateIno,
		TimeoutMS: spec.timeout.Milliseconds(), TTLMS: spec.ttl.Milliseconds(), Force: spec.force,
		Dir: records, Result: result, CancelAfter: spec.cancelAfter, DelayMS: spec.delayMS, BreakAfter: spec.breakAfter, Release: spec.release,
	})
	if err != nil {
		t.Fatal(err)
	}
	rowCfgPath := filepath.Join(home, "row.json")
	if err := os.WriteFile(rowCfgPath, rowCfg, 0o600); err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(home, "stdin.txt")
	if err := os.WriteFile(input, []byte(pinsTRowInput), 0o600); err != nil {
		t.Fatal(err)
	}
	stdin, err := os.Open(input)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close() }()
	var watch *pinsTWatcher
	if spec.watch {
		watch = pinsTWatch(t, rr.state, pinsTDetectedFile)
	}

	launcher := gatewaytest.NewEnv(home, nil, map[string]string{"TMPDIR": tmp, "PATH": pathDir, pinsTSentinel: "ambient"}, nil)
	cmd, err := launcher.HelperCommand(t, pinsTRowHelper, rowCfgPath)
	if err != nil {
		t.Fatal(err)
	}
	// Registered after the launcher's own cleanup, so it runs before that cleanup removes the row
	// process's directory, and before the row process starts.
	t.Cleanup(teardown)
	var output bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, &output, &output
	if err := launcher.RunFixtureWithin(cmd, pinsTLaunchLimit); err != nil {
		t.Errorf("row process: %v\n%s", err, output.Bytes())
	}
	teardown()

	entries, err := os.ReadDir(records)
	if err != nil {
		t.Fatal(err)
	}
	rr.records = map[string]pinsTRecord{}
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".start.json") || strings.HasSuffix(name, ".tmp") {
			continue
		}
		if stem, ok := strings.CutSuffix(name, ".json"); ok {
			data, err := os.ReadFile(filepath.Join(records, name))
			if err != nil {
				t.Fatal(err)
			}
			var rec pinsTRecord
			if err := json.Unmarshal(data, &rec); err != nil {
				t.Fatalf("fixture record %s: %v", name, err)
			}
			rr.records[stem] = rec
			continue
		}
		rr.markers = append(rr.markers, name)
	}
	slices.Sort(rr.markers)
	data, err := os.ReadFile(result)
	if err != nil {
		t.Errorf("the row process left no outcome: %v\n%s", err, output.Bytes())
		return rr, watch
	}
	if err := json.Unmarshal(data, &rr.outcome); err != nil {
		t.Fatalf("row outcome: %v", err)
	}
	rr.ran = true
	return rr, watch
}

var pinsTUpdatedAt = regexp.MustCompile(`(?m)^  "updatedAt": ([0-9]+),$`)

// pinsTNormalizeStamp replaces a written updatedAt with NOW after checking that it is an epoch
// millisecond time no earlier than before and no later than now.
func pinsTNormalizeStamp(t *testing.T, record string, before time.Time) string {
	t.Helper()
	m := pinsTUpdatedAt.FindStringSubmatch(record)
	if m == nil {
		return record
	}
	ms, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || ms < before.UnixMilli() || ms > time.Now().UnixMilli() {
		t.Errorf("written updatedAt %s is not an epoch millisecond time of the call (after %d)", m[1], before.UnixMilli())
	}
	return pinsTUpdatedAt.ReplaceAllString(record, `  "updatedAt": NOW,`)
}
