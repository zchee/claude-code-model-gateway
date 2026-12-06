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

//go:build process && rehearsal && containment && linux

package migrate_test

// Every row in this file starts real processes inside a real containment. A containment whose end is unproven can
// leave a process of the row behind, so the rows build only with the containment tag beside the rehearsal tag, never
// in the process or rehearsal tier, and each leaf is meant to run alone in its own run boundary. When a containment
// end is unproven the test binary stops at once with gatewaytest.ContainmentUnprovenMarker; that run has no verdict.
// The pure evidence rules the rows use, and their direct tests, are in rehearsal_kill_evidence_process_test.go.
//
// Deterministic crash rehearsal of migrate. A crash child runs the real command in process through a registered
// fixture helper, with the production observer routed to a harness pipe; it reports every journaled checkpoint and
// waits for an acknowledgement. The harness holds one chosen checkpoint, records the home's state independently of
// the frames, kills only that child with SIGKILL, and reruns the identical command, arguments, environment and
// working directory through the pinned shipped binary, without touching the home in between.
//
// The expected checkpoints, journal events and file images come from the fixture: the items a seeded home must
// yield, in the plan's order, and the event lines each command appends. A survey run of the shipped binary is only
// compared against that plan. Every row runs in a fresh home inside its own containment, whose authenticated
// descendant cleanup runs only after the rerun and its observations.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
)

const (
	// krkCrashHelper is the fixture helper that runs one migrate command with the effect observer installed.
	krkCrashHelper = "migrate-crash"
	// krkVersionHelper is the fixture helper that runs the real version command in the crash child's binary.
	krkVersionHelper = "migrate-crash-version"
	// krkSupervisorHelper is the fixture helper that launches a supervisor of a home under a generation the test chose.
	krkSupervisorHelper = "migrate-crash-supervisor"
	// krkFrameWait bounds the wait for one frame; the start effect can take up to the launch handshake.
	krkFrameWait = 60 * time.Second
	// krkReapBound bounds the wait for a crash child whose frame pipe ended.
	krkReapBound = 30 * time.Second
	// krkChildLimit bounds a crash child's whole lifetime.
	krkChildLimit = gatewaytest.LifecycleRealFixtureTimeout
	// krkLaunchBudgetFloor is the fixed allowance of the launch path's handshake budget, the smallest budget it can
	// have. A rerun that finds a start intent open and nothing to observe re-observes at least this long, counted from
	// the rerun's beginning, before it launches once.
	krkLaunchBudgetFloor = 12 * time.Second
	// krkStagePathLimit keeps the supervisor's socket paths below the stage within the kernel's Unix socket path bound.
	krkStagePathLimit = 48
	// krkStageClaim marks a stage as taken by one go test process; a stage that carries it is never reused.
	krkStageClaim = "kill-rows.claim"
	// krkFailStartDrainMS pins the drain allowance of a home whose start always fails, where no supervisor ever has to
	// become ready. The launch's handshake budget is then 12 s + 1 s = 13 s, which still satisfies the 12 s floor. The
	// longest automatic rerun re-observes an open start for one budget, makes its one failed attempt, waits one budget
	// after it and restores: about 2 x 13 s = 26 s plus refused connects and file work, against the adapter's admitted
	// 90 s bound, a margin above 60 s. Other homes keep the default allowance, so a healthy start is never cut short.
	krkFailStartDrainMS = "1000"
)

// krkClose ends a crash child on every path of a row and reports a teardown that did not complete.
func krkClose(t *testing.T, child *gatewaytest.MigrationCrashChild) {
	t.Helper()
	if err := child.Close(); err != nil {
		t.Errorf("crash child %d teardown: %v", child.PID(), err)
	}
}

func init() { //nolint:gochecknoinits // Map registration only: it runs no code that the venue guard must precede.
	fixtureHelpers[krkCrashHelper] = krkRunCrashChild
	fixtureHelpers[krkVersionHelper] = krkRunVersionChild
	fixtureHelpers[krkSupervisorHelper] = krkRunSupervisorChild
}

// krkChildProcess is the process the crash child runs the command with: the real dependencies of the shipped entry
// point, except that the executable the command installs and launches is the pinned CLI, not the test binary.
func krkChildProcess(pinned string, observe migrate.EffectObserver) cli.Process {
	return cli.Process{
		Lookup:           os.LookupEnv,
		Environ:          os.Environ,
		Home:             os.UserHomeDir,
		Cwd:              krkPhysicalWorkingDir,
		Executable:       func() (string, error) { return pinned, nil },
		Exit:             os.Exit,
		ObserveMigration: observe,
	}
}

// krkRunCrashChild runs args (the pinned CLI path followed by the migrate arguments) as the shipped entry point
// would and reports every checkpoint on the harness channel. It exits with the command's status.
func krkRunCrashChild(t testing.TB, args []string) {
	if len(args) < 2 || !filepath.IsAbs(args[0]) || args[1] != "migrate" {
		t.Fatalf("crash child arguments %q do not name the pinned CLI and a migrate command", args)
	}
	ch, err := gatewaytest.OpenMigrationCrashChannel()
	if err != nil {
		t.Fatal(err)
	}
	// The entry evidence (krkEntryLine), written once the channel is open and before the command runs: a child that
	// ends before its first frame is scored only when it entered the command.
	_, _ = fmt.Fprintln(os.Stderr, krkEntryLine)
	code := cli.RunProcessContext(t.Context(), args, os.Stdin, os.Stdout, os.Stderr, krkChildProcess(args[0], func(f migrate.EffectFrame) {
		ch.Report(gatewaytest.MigrationCrashFrame{Mode: f.Mode, Op: f.Op, Item: f.Item, Seq: f.Seq, Phase: string(f.Phase)})
	}))
	_ = ch.Close()
	os.Exit(code)
}

// krkRunVersionChild runs the real version command in the crash child's binary, so that the version the crash child
// migrates with is the one it reports.
func krkRunVersionChild(t testing.TB, args []string) {
	if len(args) != 1 || !filepath.IsAbs(args[0]) {
		t.Fatalf("version child arguments %q do not name the pinned CLI", args)
	}
	os.Exit(cli.RunProcessContext(t.Context(), []string{args[0], "version"}, os.Stdin, os.Stdout, os.Stderr, krkChildProcess(args[0], nil)))
}

// krkRunSupervisorChild launches the home's stable binary as a detached supervisor of generation args[1], through
// the same launch function and log file a migrate start uses, and exits; the supervisor publishes and authenticates
// its own record.
func krkRunSupervisorChild(t testing.TB, args []string) {
	if len(args) != 2 || !filepath.IsAbs(args[0]) || args[1] == "" {
		t.Fatalf("supervisor child arguments %q do not name a stable binary and a generation", args)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	// The detached supervisor must not inherit the harness's frame and acknowledgement ends, or the descriptor that
	// carried the working directory: the launcher's frame pipe would then never reach end of file. The channel is
	// taken and closed, and every remaining descriptor from 3 up is made close-on-exec and checked before the spawn.
	ch, err := gatewaytest.OpenMigrationCrashChannel()
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.Close(); err != nil {
		t.Fatal(err)
	}
	open, err := gatewaytest.NativeParentNonCLOEXECFDs(3)
	if err != nil {
		t.Fatal(err)
	}
	for _, fd := range open {
		syscall.CloseOnExec(int(fd))
	}
	if open, err := gatewaytest.NativeParentNonCLOEXECFDs(3); err != nil || len(open) != 0 {
		t.Fatalf("descriptors %v (%v) would leak into the detached supervisor", open, err)
	}
	env := slices.DeleteFunc(os.Environ(), func(e string) bool { return strings.HasPrefix(e, "MODEL_GATEWAY_STARTUP_GENERATION=") })
	env = append(env, "MODEL_GATEWAY_STARTUP_GENERATION="+args[1])
	if _, err := launch.SpawnDetached(args[0], env, filepath.Join(home, ".claude", "model-gateway", "logs", "guardian.log")); err != nil {
		t.Fatal(err)
	}
	os.Exit(0)
}

// krkNewGeneration returns a fresh version 4 UUID in its canonical spelling.
func krkNewGeneration(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		krkNoVerdict(t, "fixture failure: arrangement: %v", err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	x := hex.EncodeToString(b[:])
	return x[0:8] + "-" + x[8:12] + "-" + x[12:16] + "-" + x[16:20] + "-" + x[20:32]
}

func krkPhysicalWorkingDir() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(dir)
}

// ---- stage and identity ---------------------------------------------------------------------------------------

var krkStageState struct {
	sync.Mutex
	tried   bool
	assets  *rehStageAssets
	version string
	failure string
}

// krkStage claims the stage for this go test process and loads its pinned assets once. The stage must be fresh,
// short and unclaimed: a stage that another process claimed, or that already holds pinned assets or homes, would let
// two processes rewrite one another's executables or hand a row another run's journal.
func krkStage(t *testing.T) *rehStageAssets {
	t.Helper()
	krkStageState.Lock()
	defer krkStageState.Unlock()
	if krkStageState.tried {
		if krkStageState.assets == nil {
			krkNoVerdict(t, "fixture failure: the stage could not be prepared earlier in this process: %s", krkStageState.failure)
		}
		return krkStageState.assets
	}
	krkStageState.tried = true
	krkStageState.failure = "the stage preparation ended its test"
	stage, err := filepath.EvalSymlinks(strings.TrimSpace(os.Getenv("REHEARSAL_STAGE")))
	if err != nil {
		krkStageState.failure = fmt.Sprintf("resolve REHEARSAL_STAGE: %v", err)
		krkNoVerdict(t, "fixture failure: %s", krkStageState.failure)
	}
	if len(stage) > krkStagePathLimit {
		krkStageState.failure = fmt.Sprintf("REHEARSAL_STAGE %s is %d bytes, more than %d", stage, len(stage), krkStagePathLimit)
		krkNoVerdict(t, "fixture failure: %s", krkStageState.failure)
	}
	for _, sub := range []string{krkStageClaim, "pinned", "slots"} {
		if _, err := os.Lstat(filepath.Join(stage, sub)); !errors.Is(err, fs.ErrNotExist) {
			krkStageState.failure = fmt.Sprintf("REHEARSAL_STAGE %s already holds %s (%v); every go test invocation needs a fresh stage", stage, sub, err)
			krkNoVerdict(t, "fixture failure: %s", krkStageState.failure)
		}
	}
	claim, err := os.OpenFile(filepath.Join(stage, krkStageClaim), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		krkStageState.failure = fmt.Sprintf("claim the stage: %v", err)
		krkNoVerdict(t, "fixture failure: %s", krkStageState.failure)
	}
	_, werr := fmt.Fprintf(claim, "pid %d\n", os.Getpid())
	if err := errors.Join(werr, claim.Close()); err != nil {
		krkStageState.failure = fmt.Sprintf("write the stage claim: %v", err)
		krkNoVerdict(t, "fixture failure: %s", krkStageState.failure)
	}
	// The reused loader fails its test on a missing input; those inputs are proved first, so that a missing one is a
	// fixture failure with no verdict.
	_, self, _, _ := runtime.Caller(0)
	plugin := filepath.Join(filepath.Dir(self), "..", "..", "plugin")
	node, _ := os.LookupEnv("REHEARSAL_NODE")
	inputs := []string{
		filepath.Join(stage, "claude-code-model-gateway"), filepath.Join(stage, "legacy"), strings.TrimSpace(node), "/bin/sh", "ps", "lsof",
		filepath.Join(plugin, ".claude-plugin", "plugin.json"), filepath.Join(plugin, "hooks", "hooks.json"), filepath.Join(plugin, "hooks", "session-start.sh"),
	}
	exists := func(p string) error {
		if !filepath.IsAbs(p) {
			_, err := exec.LookPath(p)
			return err
		}
		_, err := os.Stat(p)
		return err
	}
	if err := krkStagePrecheck(os.LookupEnv, exists, inputs); err != nil {
		krkStageState.failure = err.Error()
		krkNoVerdict(t, "%v", err)
	}
	krkStageState.assets = loadRehearsalStageAssets(krkFixtureTB{TB: t})
	krkStageState.failure = ""
	return krkStageState.assets
}

// krkIdentity requires, once per process and before any matrix, that the two invocations run the same logic: the
// version the crash child's binary reports through the real version command equals the publication root's plugin
// version, and the publication root validates for it. The shipped binary's side is proven by every survey, whose
// breadcrumb exists and carries that version only when the shipped binary reports the same version.
func krkIdentity(t *testing.T, ctx context.Context, assets *rehStageAssets) string {
	t.Helper()
	krkStageState.Lock()
	known := krkStageState.version
	krkStageState.Unlock()
	if known != "" {
		return known
	}
	h := krkNewHome(t, ctx, assets, "identity")
	child, err := h.env.StartMigrationCrash(t, gatewaytest.MigrationCrashRequest{Helper: krkVersionHelper, Args: []string{assets.goCLIPath}, Dir: h.slot.proj, Limit: gatewaytest.ShortRealFixtureTimeout})
	if err != nil {
		krkNoVerdict(t, "fixture failure: start the version child: %v", err)
	}
	defer krkClose(t, child)
	res, err := child.Finish(ctx, gatewaytest.ShortRealFixtureTimeout)
	if err != nil || res.Exit() != 0 {
		krkNoVerdict(t, "fixture failure: version child: exit %d, %v\nstderr:\n%s", res.Exit(), err, res.Stderr)
	}
	version, ok := strings.CutSuffix(string(res.Stdout), "\n")
	if !ok || version == "" || strings.Contains(version, "\n") {
		krkNoVerdict(t, "fixture failure: version child printed %q, want one version line", res.Stdout)
	}
	manifest, err := os.ReadFile(filepath.Join(assets.newPluginRoot, ".claude-plugin", "plugin.json"))
	if err != nil {
		krkNoVerdict(t, "fixture failure: arrangement: %v", err)
	}
	var plugin struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(manifest, &plugin); err != nil {
		krkNoVerdict(t, "fixture failure: plugin manifest: %v", err)
	}
	// The shipped binary's own report, through the admitted probe of the pinned CLI, before any row is built.
	adapter := h.slot.buildAdapter(t, nil)
	req, err := adapter.GoVersionRequest(h.slot.proj)
	if err != nil {
		krkNoVerdict(t, "fixture failure: build the version probe: %v", err)
	}
	shipped, err := adapter.Run(ctx, h.env, req)
	if verdict := krkVersionVerdict(version, plugin.Version, shipped, err); verdict != nil {
		krkNoVerdict(t, "%v (stderr %q); link the test binary and the shipped binary with the same -ldflags '-X github.com/zchee/claude-code-model-gateway/internal/cli/version.releaseVersion=%s'", verdict, shipped.Stderr, plugin.Version)
	}
	if _, err := selfinstall.PublisherFiles(selfinstall.Publication{Home: h.slot.home, PluginRoot: assets.newPluginRoot, Version: version, Manifest: manifest}); err != nil {
		krkNoVerdict(t, "fixture failure: the publication root %s does not validate for version %q: %v", assets.newPluginRoot, version, err)
	}
	krkStageState.Lock()
	krkStageState.version = version
	krkStageState.Unlock()
	return version
}

// ---- homes ----------------------------------------------------------------------------------------------------

// krkHome is one fresh home: its slot, the environment both invocations use, built once before anything runs in it,
// and the expectations its seed implies.
type krkHome struct {
	slot *rehSlot
	env  gatewaytest.Environment
	want krkWant
}

// krkNewHome creates a fresh home with its own ports and a fixture upstream whose server goroutine is joined at
// cleanup. Its directory is named by a short digest of the row's full name and label, which keeps the supervisor's
// socket paths short; a directory that already exists is a fixture failure.
func krkNewHome(t *testing.T, ctx context.Context, assets *rehStageAssets, label string) *krkHome {
	t.Helper()
	sum := sha256.Sum256([]byte(t.Name() + "\x00" + label))
	id := hex.EncodeToString(sum[:5])
	root := filepath.Join(assets.sandboxRoot, "slots", "k-"+id)
	if _, err := os.Lstat(root); !errors.Is(err, fs.ErrNotExist) {
		krkNoVerdict(t, "fixture failure: home %s for %s (%s) already exists (%v)", root, t.Name(), label, err)
	}
	home := filepath.Join(root, "home")
	proj := filepath.Join(root, "proj")
	reg1 := filepath.Join(root, "reg1")
	reg2 := filepath.Join(root, "reg2")
	binDir := filepath.Join(root, "bin")
	for _, dir := range []string{
		filepath.Join(home, ".claude", "plugins"),
		filepath.Join(home, ".claude", "model-gateway", "bin"),
		filepath.Join(home, ".claude", "model-gateway", "logs"),
		filepath.Join(home, ".claude", "toolshed", "registry"),
		filepath.Join(home, ".config", "claude-code-proxy"),
		filepath.Join(proj, ".claude"),
		filepath.Join(reg1, ".claude"),
		filepath.Join(reg2, ".claude"),
		binDir,
		filepath.Join(root, "tmp"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			krkNoVerdict(t, "fixture failure: arrangement: %v", err)
		}
	}
	slot := &rehSlot{
		caseName:      "k",
		branch:        id,
		slotName:      label,
		purpose:       "crash",
		root:          root,
		home:          home,
		proj:          proj,
		reg1:          reg1,
		reg2:          reg2,
		binDir:        binDir,
		hostsPath:     filepath.Join(root, "hosts"),
		processEnv:    filepath.Join(root, "process.env"),
		userSettings:  filepath.Join(home, ".claude", "settings.json"),
		localSettings: filepath.Join(proj, ".claude", "settings.local.json"),
		sharedSet:     filepath.Join(proj, ".claude", "settings.json"),
		reg1Local:     filepath.Join(reg1, ".claude", "settings.local.json"),
		reg2Shared:    filepath.Join(reg2, ".claude", "settings.json"),
		registryPath:  filepath.Join(home, ".claude", "plugins", "installed_plugins.json"),
		wiredPath:     filepath.Join(home, ".claude", "model-gateway", "wired-projects.json"),
		stableGo:      filepath.Join(home, ".claude", "model-gateway", "bin", "model-gateway"),
		launcher:      filepath.Join(home, ".claude", "model-gateway", "model-gateway.js"),
		updater:       filepath.Join(home, ".claude", "model-gateway", "update.js"),
		breadcrumb:    filepath.Join(home, ".claude", "toolshed", "registry", "model-gateway.json"),
		markerPath:    filepath.Join(home, ".claude", "model-gateway", "intentionally-stopped.json"),
		proxyPath:     filepath.Join(home, ".claude", "model-gateway", "bin", "claude-code-proxy"),
		fakeClaude:    filepath.Join(binDir, "fake-claude"),
		ports:         allocUniquePorts(t, ctx),
		oldEnabled:    false,
		assets:        assets,
	}
	krkServeUpstream(t, ctx, slot)
	slot.writeSupportExecutables(t)
	t.Logf("home of %s (%s): %s", t.Name(), label, root)
	return &krkHome{slot: slot, env: slot.env(assets.newPluginRoot)}
}

// krkServeUpstream serves the fixture upstream on the home's upstream port. Its goroutine is joined at cleanup, and a
// shutdown that does not finish within its bound closes the server.
func krkServeUpstream(t *testing.T, ctx context.Context, s *rehSlot) {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(s.ports[2]))))
	if err != nil {
		krkNoVerdict(t, "fixture failure: listen upstream: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"object":"list","data":[]}`)
	})
	mux.HandleFunc("POST /v1/messages", func(w http.ResponseWriter, _ *http.Request) {
		s.upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_rehearsal","type":"message","role":"assistant","model":"claude-opus-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	})
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: mux}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			t.Errorf("fixture upstream shutdown: %v; closing it", err)
			if err := srv.Close(); err != nil {
				t.Errorf("fixture upstream close: %v", err)
			}
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("fixture upstream ended with %v", err)
		}
	})
}

// krkContained runs fn inside a containment whose authenticated cleanup of adopted descendants runs after fn, and hands
// fn the active containment, which every crash child and fixture helper fn starts must name. When fn ends its
// goroutine (a failed assertion or a fixture failure), the containment is ended there, on that unwind path. On every
// path an unproven end stops the test binary at once with the harness's marker, before any further assertion; a
// containment that was never entered, or whose proven end still reported an error, gives the row no verdict.
func krkContained(t *testing.T, ctx context.Context, fn func(c *gatewaytest.Containment)) {
	t.Helper()
	entered, finished := false, false
	report, err := gatewaytest.WithContainment(ctx, gatewaytest.ProcStartToken, func(c *gatewaytest.Containment) error {
		entered = true
		defer func() {
			if finished {
				return
			}
			rep, err := c.End()
			gatewaytest.StopUnlessContainmentProven(rep, err)
			if err != nil {
				t.Errorf("descendant cleanup after a failed row: %v (survivors %v children %+v); NO VERDICT", err, rep.Survivors, rep.Children)
				return
			}
			t.Logf("descendant cleanup after a failed row: survivors %v", rep.Survivors)
		}()
		fn(c)
		finished = true
		return nil
	})
	if entered {
		gatewaytest.StopUnlessContainmentProven(report, err)
	}
	if verdict := krkContainmentVerdict(entered, report, err); verdict != nil {
		krkNoVerdict(t, "%v", verdict)
	}
}

// ---- fixture and its expectations -------------------------------------------------------------------------------

// krkFixture selects the seed of a home.
type krkFixture struct {
	// mode is the forward command the home is prepared for: start or keep-stopped.
	mode string
	// keptMarker seeds a stop marker for keep-stopped, which the command keeps as a protected no-op.
	keptMarker bool
	// futureBreadcrumb seeds a breadcrumb of a newer schema, which the command keeps as a protected no-op.
	futureBreadcrumb bool
	// linked makes the registered projects' two settings files one hard-linked file: a leader and its follower.
	linked bool
	// failStart puts a directory at the supervisor's log file, so that the start effect fails before forking and the
	// command reverses automatically.
	failStart bool
	// priorBinary seeds a distinct regular stable binary, which the install replaces after hard-linking it as its
	// backup and which a reversal restores with its bytes and mode.
	priorBinary bool
	// symlink makes the first registered project's local settings entry a relative symbolic link to a regular file
	// beside it, which is not itself a settings name; the entry is the item, the file its physical target.
	symlink bool
}

// krkPriorBinary is the distinct regular prior stable image; it is never run.
var krkPriorBinary = []byte("#!/bin/sh\n# a prior stable binary of this home, never run by the rows\nexit 3\n")

// krkWantFile is the fixture's expectation of one destination: absent, or a regular file of a mode whose content is
// either known byte for byte (digest) or the product's to choose within a rule (match).
type krkWantFile struct {
	Kind   string
	Mode   fs.FileMode
	Digest string
	// Data holds the exact bytes of a small file the fixture wrote itself.
	Data  []byte
	Match func(data []byte) error
}

// krkWantItem is one manifest item the seed must yield.
type krkWantItem struct {
	ID   uint64
	Role string
	// Path is the entry the manifest names; Target the physical file it reaches; Link the literal link text of an
	// entry that is a symbolic link, or nil.
	Path   string
	Target string
	Link   *string
	Before krkWantFile
	After  krkWantFile
	// Protected is a destination the command keeps as a no-op; Seed is its identity as the fixture wrote it, which no
	// invocation may change, not even by an equal-byte rewrite.
	Protected bool
	Seed      krkFullID
	// Backup is the identity of a prior stable binary, whose before blob must be a hard link to it.
	Backup *krkFileID
}

// label names the item in row names and diagnostics.
func (w krkWantItem) label() string { return fmt.Sprintf("%s-%d", w.Role, w.ID) }

// krkWant is what a seeded home must yield: its items in the plan's order, and what its files hold.
type krkWant struct {
	fx      krkFixture
	items   []krkWantItem
	version string
	// projectDir is the physical project directory the manifest must name.
	projectDir string
	// linkEntry is the symlinked settings entry of the symlink fixture, and linkSeed its identity as the seed made it.
	linkEntry string
	linkSeed  krkFullID
}

func (w krkWant) item(id uint64) krkWantItem {
	for _, it := range w.items {
		if it.ID == id {
			return it
		}
	}
	return krkWantItem{}
}

// krkForwardOp is the forward operation of each item role.
var krkForwardOp = map[string]string{
	"stable":     "install",
	"launcher":   "publish",
	"updater":    "publish",
	"breadcrumb": "publish",
	"settings":   "settings",
	"marker":     "marker",
}

// krkHook and krkGroup spell a settings hook and hook group in the order Claude Code writes them.
type krkHook struct {
	Type    string `json:"type"`
	Command string `json:"command"`
}

type krkGroup struct {
	Matcher string    `json:"matcher,omitzero"`
	Hooks   []krkHook `json:"hooks"`
}

// krkSettingsDoc is a seeded settings file: the gateway URL, the legacy plugin's disable where the migration checks
// it, the legacy readiness hook in both readiness events, a foreign hook beside one of them and a foreign member.
func krkSettingsDoc(t *testing.T, h *krkHome, label string, disable bool) []byte {
	t.Helper()
	legacy := `node "` + h.slot.launcher + `" readiness-gate`
	doc := struct {
		Env            map[string]string `json:"env"`
		EnabledPlugins map[string]bool   `json:"enabledPlugins,omitzero"`
		Hooks          struct {
			SessionStart     []krkGroup `json:"SessionStart"`
			UserPromptSubmit []krkGroup `json:"UserPromptSubmit"`
		} `json:"hooks"`
		Sentinel string `json:"foreignSentinel"`
	}{
		Env:      map[string]string{"ANTHROPIC_BASE_URL": h.slot.defaultGatewayURL()},
		Sentinel: "foreign member of " + label,
	}
	if disable {
		doc.EnabledPlugins = map[string]bool{rehLegacyPluginKey: false}
	}
	doc.Hooks.SessionStart = []krkGroup{{Matcher: "startup|resume", Hooks: []krkHook{{Type: "command", Command: legacy}}}}
	doc.Hooks.UserPromptSubmit = []krkGroup{{Hooks: []krkHook{{Type: "command", Command: legacy}, {Type: "command", Command: "/bin/true foreign hook of " + label}}}}
	data, err := json.Marshal(doc, json.Deterministic(true))
	if err != nil {
		krkNoVerdict(t, "fixture failure: arrangement: %v", err)
	}
	return append(data, '\n')
}

// krkHooksAfter is the exact settings document the command must leave, as a JSON value: in each readiness event every
// gateway readiness hook (the legacy command form or the binary form) is removed, a group left without hooks is
// removed, the foreign hooks keep their group and order, and one fresh group is appended last: the binary form with
// its readiness-gate argument and a 35 second timeout, under the startup|resume matcher for SessionStart. Every other
// member is kept.
func krkHooksAfter(before []byte, legacy, bin string) ([]byte, error) {
	var doc map[string]any
	if err := json.Unmarshal(before, &doc); err != nil {
		return nil, err
	}
	hooks, _ := doc["hooks"].(map[string]any)
	for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
		groups, _ := hooks[event].([]any)
		kept := []any{}
		for _, g := range groups {
			group, _ := g.(map[string]any)
			list, _ := group["hooks"].([]any)
			var rest []any
			for _, hk := range list {
				hook, _ := hk.(map[string]any)
				command, _ := hook["command"].(string)
				_, hasArgs := hook["args"]
				owned := hook["type"] == "command" && ((command == legacy && !hasArgs) || (command == bin && reflect.DeepEqual(hook["args"], []any{"readiness-gate"})))
				if !owned {
					rest = append(rest, hk)
				}
			}
			switch {
			case len(rest) == 0 && len(list) > 0:
				continue
			case len(rest) != len(list):
				copied := maps.Clone(group)
				copied["hooks"] = rest
				group = copied
			}
			kept = append(kept, group)
		}
		fresh := map[string]any{"hooks": []any{map[string]any{"type": "command", "command": bin, "args": []any{"readiness-gate"}, "timeout": 35}}}
		if event == "SessionStart" {
			fresh["matcher"] = "startup|resume"
		}
		hooks[event] = append(kept, fresh)
	}
	return json.Marshal(doc, json.Deterministic(true))
}

// krkSameJSON is the rule for a document whose bytes are the product's to format: it decodes to want.
func krkSameJSON(want []byte) func([]byte) error {
	return func(got []byte) error {
		var w, g any
		if err := json.Unmarshal(want, &w); err != nil {
			return err
		}
		if err := json.Unmarshal(got, &g); err != nil {
			return fmt.Errorf("not JSON: %w", err)
		}
		if diff := gocmp.Diff(w, g); diff != "" {
			return fmt.Errorf("document differs (-want +got):\n%s", diff)
		}
		return nil
	}
}

// krkNewMarker is the rule for a stop marker the command creates: one member, stoppedAt, an RFC 3339 time.
func krkNewMarker(got []byte) error {
	var doc map[string]any
	if err := json.Unmarshal(got, &doc); err != nil {
		return fmt.Errorf("marker is not a JSON object: %w", err)
	}
	at, ok := doc["stoppedAt"].(string)
	if len(doc) != 1 || !ok {
		return fmt.Errorf("marker %s, want exactly one stoppedAt member", got)
	}
	if _, err := time.Parse(time.RFC3339Nano, at); err != nil {
		return fmt.Errorf("marker stoppedAt %q: %w", at, err)
	}
	return nil
}

// krkSeed prepares a fresh home for fx and returns what it must yield. The legacy plugin is installed and disabled,
// every one of the five settings files holds the legacy readiness hooks with foreign data beside them, and the
// publication root is the pinned plugin root of the environment both invocations use.
func krkSeed(t *testing.T, ctx context.Context, h *krkHome, fx krkFixture) {
	t.Helper()
	s := h.slot
	version := krkIdentity(t, ctx, s.assets)
	seedInitialSlotState(t, s, "neither")

	type settingsFile struct {
		path, label string
		disable     bool
	}
	files := []settingsFile{
		{s.userSettings, "user", true},
		{s.sharedSet, "project shared", true},
		{s.localSettings, "project local", true},
		{s.reg1Local, "registered project one", false},
		{s.reg2Shared, "registered project two", false},
	}
	if fx.linked {
		files[4].label = files[3].label
	}
	data := make(map[string][]byte, len(files))
	targets := make(map[string]string, len(files))
	links := make(map[string]*string, len(files))
	for _, f := range files {
		if fx.linked && f.path == s.reg2Shared {
			if err := os.Remove(s.reg2Shared); err != nil && !errors.Is(err, fs.ErrNotExist) {
				krkNoVerdict(t, "fixture failure: arrangement: %v", err)
			}
			if err := os.Link(s.reg1Local, s.reg2Shared); err != nil {
				krkNoVerdict(t, "fixture failure: arrangement: %v", err)
			}
			data[f.path] = data[s.reg1Local]
			continue
		}
		data[f.path] = krkSettingsDoc(t, h, f.label, f.disable)
		targets[f.path] = f.path
		if fx.symlink && f.path == s.reg1Local {
			// The entry is a relative link to a file beside it; the seed bytes live in the link's target.
			targets[f.path] = filepath.Join(filepath.Dir(f.path), krkSymlinkTarget)
			rehWriteFile(t, targets[f.path], data[f.path], 0o600)
			if err := os.Remove(f.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
				krkNoVerdict(t, "fixture failure: arrangement: %v", err)
			}
			if err := os.Symlink(krkSymlinkTarget, f.path); err != nil {
				krkNoVerdict(t, "fixture failure: arrangement: %v", err)
			}
			text := krkSymlinkTarget
			links[f.path] = &text
			continue
		}
		rehWriteFile(t, f.path, data[f.path], 0o600)
	}
	markerSeed := []byte(`{"stoppedAt":"2026-12-02T00:00:00Z"}` + "\n")
	if fx.mode == "start" || fx.keptMarker {
		rehWriteFile(t, s.markerPath, markerSeed, 0o600)
	}
	futureCrumb := []byte(`{"schemaVersion":2,"name":"model-gateway","note":"written by a newer publisher"}` + "\n")
	if fx.futureBreadcrumb {
		rehWriteFile(t, s.breadcrumb, futureCrumb, 0o644)
	}
	if fx.priorBinary {
		rehWriteFile(t, s.stableGo, krkPriorBinary, 0o755)
	}
	if fx.failStart {
		if err := os.Mkdir(krkGuardianLog(s), 0o755); err != nil {
			krkNoVerdict(t, "fixture failure: arrangement: %v", err)
		}
		// Still before anything runs in the home, so both invocations see the same environment.
		h.env["CODEX_GATEWAY_DRAIN_TIMEOUT_MS"] = krkFailStartDrainMS
	}

	manifest, err := os.ReadFile(filepath.Join(s.assets.newPluginRoot, ".claude-plugin", "plugin.json"))
	if err != nil {
		krkNoVerdict(t, "fixture failure: arrangement: %v", err)
	}
	pub, err := selfinstall.PublisherFiles(selfinstall.Publication{Home: s.home, PluginRoot: s.assets.newPluginRoot, Version: version, Manifest: manifest})
	if err != nil || len(pub) != 3 {
		krkNoVerdict(t, "fixture failure: publisher images: %d, %v", len(pub), err)
	}
	cliBytes, err := os.ReadFile(s.assets.goCLIPath)
	if err != nil {
		krkNoVerdict(t, "fixture failure: arrangement: %v", err)
	}
	absent := krkWantFile{Kind: "absent"}
	exact := func(data []byte, mode fs.FileMode) krkWantFile {
		w := krkWantFile{Kind: "regular", Mode: mode, Digest: krkDigest(data)}
		if len(data) < 1<<16 {
			w.Data = data
		}
		return w
	}
	gatewayHome := filepath.Join(s.home, ".claude", "model-gateway")
	legacy := `node "` + filepath.Join(gatewayHome, "model-gateway.js") + `" readiness-gate`
	bin := filepath.Join(gatewayHome, "bin", "model-gateway")

	items := []krkWantItem{
		{Role: "stable", Path: s.stableGo, Target: s.stableGo, Before: absent, After: exact(cliBytes, 0o755)},
		{Role: "launcher", Path: s.launcher, Target: s.launcher, Before: absent, After: exact(pub[0].Data, pub[0].Mode)},
		{Role: "updater", Path: s.updater, Target: s.updater, Before: absent, After: exact(pub[1].Data, pub[1].Mode)},
		{Role: "breadcrumb", Path: s.breadcrumb, Target: s.breadcrumb, Before: absent, After: krkWantFile{Kind: "regular", Mode: pub[2].Mode, Match: krkSameJSON(pub[2].Data)}},
	}
	if fx.futureBreadcrumb {
		items[3].Before = exact(futureCrumb, 0o644)
		items[3].After = items[3].Before
		items[3].Protected = true
	}
	if fx.priorBinary {
		items[0].Before = exact(krkPriorBinary, 0o755)
		backup, err := krkStatID(s.stableGo)
		if err != nil {
			krkNoVerdict(t, "fixture failure: arrangement: %v", err)
		}
		items[0].Backup = &backup
	}
	// Settings items follow in lexicographic order of their paths, as the plan orders them.
	paths := make([]string, 0, len(files))
	for _, f := range files {
		paths = append(paths, f.path)
	}
	slices.Sort(paths)
	for _, p := range paths {
		after, err := krkHooksAfter(data[p], legacy, bin)
		if err != nil {
			krkNoVerdict(t, "fixture failure: arrangement: %v", err)
		}
		items = append(items, krkWantItem{
			Role:   "settings",
			Path:   p,
			Target: targets[p],
			Link:   links[p],
			Before: exact(data[p], 0o600),
			After:  krkWantFile{Kind: "regular", Mode: 0o600, Match: krkSameJSON(after)},
		})
	}
	marker := krkWantItem{Role: "marker", Path: s.markerPath, Target: s.markerPath}
	switch {
	case fx.mode == "start":
		marker.Before, marker.After = exact(markerSeed, 0o600), absent
	case fx.keptMarker:
		marker.Before, marker.After = exact(markerSeed, 0o600), exact(markerSeed, 0o600)
		marker.Protected = true
	default:
		marker.Before, marker.After = absent, krkWantFile{Kind: "regular", Mode: 0o600, Match: krkNewMarker}
	}
	items = append(items, marker)
	for i := range items {
		items[i].ID = uint64(i + 1)
		if items[i].Protected {
			if items[i].Seed, err = krkStatFull(items[i].Target); err != nil {
				krkNoVerdict(t, "fixture failure: arrangement: %v", err)
			}
		}
	}
	projectDir, err := filepath.EvalSymlinks(s.proj)
	if err != nil {
		krkNoVerdict(t, "fixture failure: arrangement: %v", err)
	}
	h.want = krkWant{fx: fx, items: items, version: version, projectDir: projectDir}
	if fx.symlink {
		h.want.linkEntry = s.reg1Local
		if h.want.linkSeed, err = krkStatFull(s.reg1Local); err != nil {
			krkNoVerdict(t, "fixture failure: arrangement: %v", err)
		}
	}
}

// krkGuardianLog is the supervisor's log file, where a directory makes the detached spawn fail before it forks.
func krkGuardianLog(s *rehSlot) string {
	return filepath.Join(s.home, ".claude", "model-gateway", "logs", "guardian.log")
}

// krkCheckFile reports how the destination at path differs from want, or nil.
func krkCheckFile(path string, want krkWantFile) error {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		if want.Kind == "absent" {
			return nil
		}
		return fmt.Errorf("%s is absent, want a regular file", path)
	}
	if err != nil {
		return err
	}
	if want.Kind == "absent" {
		return fmt.Errorf("%s exists (%s), want it absent", path, info.Mode())
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is %s, want a regular file", path, info.Mode().Type())
	}
	if info.Mode().Perm() != want.Mode {
		return fmt.Errorf("%s has mode %#o, want %#o", path, info.Mode().Perm(), want.Mode)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if want.Digest != "" && krkDigest(data) != want.Digest {
		return fmt.Errorf("%s holds %d bytes of digest %.12s, want digest %.12s", path, len(data), krkDigest(data), want.Digest)
	}
	if want.Match != nil {
		if err := want.Match(data); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	return nil
}

// ---- journal, read without writing --------------------------------------------------------------------------------

// krkPublishedJournals lists the published journal names of a home, ignoring unpublished preparations.
func krkPublishedJournals(t testing.TB, slot *rehSlot) []string {
	t.Helper()
	entries, err := os.ReadDir(slot.migrationJournalDir())
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("list %s: %v", slot.migrationJournalDir(), err)
	}
	var names []string
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), ".preparing-") {
			names = append(names, e.Name())
		}
	}
	return names
}

// krkReadJournal reads the journal named name with plain reads, validates it with InspectJournal and decodes the
// events of its valid prefix, their numbering checked. An empty name requires exactly one published journal.
func krkReadJournal(t testing.TB, slot *rehSlot, name string) krkJournal {
	t.Helper()
	if name == "" {
		names := krkPublishedJournals(t, slot)
		if len(names) != 1 {
			t.Fatalf("published journals %q, want exactly one", names)
		}
		name = names[0]
	}
	dir := filepath.Join(slot.migrationJournalDir(), name)
	j := krkJournal{Name: name, Dir: dir}
	var err error
	if j.RawManifest, err = os.ReadFile(filepath.Join(dir, "manifest.json")); err != nil {
		t.Fatal(err)
	}
	if j.RawEvents, err = os.ReadFile(filepath.Join(dir, "events.jsonl")); err != nil {
		t.Fatal(err)
	}
	if j.ManifestID, err = krkStatID(filepath.Join(dir, "manifest.json")); err != nil {
		t.Fatal(err)
	}
	if j.EventsID, err = krkStatID(filepath.Join(dir, "events.jsonl")); err != nil {
		t.Fatal(err)
	}
	if j.State, err = migrate.InspectJournal(j.RawManifest, j.RawEvents); err != nil {
		t.Fatalf("journal %s is invalid: %v", name, err)
	}
	if err := json.Unmarshal(j.RawManifest, &j.Manifest); err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(j.RawEvents[:j.State.ValidBytes]), "\n") {
		if line == "" {
			continue
		}
		var e krkEvent
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatal(err)
		}
		if e.Seq != uint64(len(j.Events)+1) {
			t.Fatalf("journal %s: event %d carries seq %d", name, len(j.Events)+1, e.Seq)
		}
		j.Events = append(j.Events, e)
	}
	return j
}

// ---- kernel identity, listeners and one health exchange -----------------------------------------------------------

// krkListening reports whether the kernel's listen tables hold a TCP listener on port, on any address. A table that
// cannot be read is an error, never vacancy.
func krkListening(port uint16) (bool, error) {
	want := fmt.Sprintf(":%04X", port)
	for _, table := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		f, err := os.Open(table)
		if err != nil {
			return false, err
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			fields := strings.Fields(sc.Text())
			if len(fields) > 3 && strings.HasSuffix(fields[1], want) && fields[3] == "0A" {
				_ = f.Close()
				return true, nil
			}
		}
		err = errors.Join(sc.Err(), f.Close())
		if err != nil {
			return false, err
		}
	}
	return false, nil
}

func krkReadRecord(t *testing.T, slot *rehSlot) krkRecord {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(slot.home, ".claude", "model-gateway", "guardian.pid.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return krkRecord{}
	}
	if err != nil {
		t.Fatal(err)
	}
	var rec struct {
		PID        int    `json:"pid"`
		Generation string `json:"generation"`
		StartToken string `json:"startToken"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("decode supervisor record %q: %v", raw, err)
	}
	return krkRecord{Present: true, Raw: raw, PID: rec.PID, Generation: rec.Generation, StartToken: rec.StartToken}
}

// krkProbeHealth makes one bounded request without a proxy or redirects and refuses a body above its bound. A read
// that ends early is an error of the exchange, whatever bytes it returned.
func krkProbeHealth(ctx context.Context, slot *rehSlot, bound time.Duration) krkHealth {
	const limit = 1 << 16
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, slot.defaultGatewayURL()+"/healthz", nil)
	if err != nil {
		return krkHealth{Err: err}
	}
	client := &http.Client{
		Timeout:       bound,
		Transport:     &http.Transport{Proxy: nil, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return krkHealth{Err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	h := krkHealth{Status: resp.StatusCode, ShouldRetry: resp.Header.Get("X-Should-Retry"), Body: body, Err: err}
	if err == nil && len(body) > limit {
		h.Err = fmt.Errorf("health body exceeds %d bytes", limit)
	}
	if h.Err != nil || resp.StatusCode != http.StatusOK {
		return h
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		h.Err = fmt.Errorf("decode health %q: %w", body, err)
		return h
	}
	if ok, isBool := doc["ok"].(bool); isBool {
		h.OK = &ok
	}
	if gen, isString := doc["supervisorGeneration"].(string); isString {
		h.Generation = gen
	}
	if pid, isNumber := doc["supervisorPid"].(float64); isNumber && pid == float64(int(pid)) {
		h.PID = int(pid)
	}
	return h
}

// krkListenTables reads the kernel's IPv4 and IPv6 TCP listen tables.
func krkListenTables() (map[string][]byte, error) {
	out := make(map[string][]byte, 2)
	for _, name := range []string{"tcp", "tcp6"} {
		data, err := os.ReadFile("/proc/net/" + name)
		if err != nil {
			return nil, err
		}
		out[name] = data
	}
	return out, nil
}

// krkHolder returns the record's guardian when it holds the public listener itself, and the listener's inode. An
// unreadable listen table or descriptor table is returned as an unknown observation, never as a missing holder.
func krkHolder(rec krkRecord, port uint16) (krkLife, string, error) {
	tables, err := krkListenTables()
	if err != nil {
		return krkLife{}, "", fmt.Errorf("%w: read the listen tables: %w", errKrkUnknown, err)
	}
	inode, err := krkPublicListener(tables, port)
	if err != nil {
		return krkLife{}, "", nil
	}
	guardian := krkLife{PID: rec.PID, Birth: rec.StartToken}
	if rec.PID <= 1 {
		return krkLife{}, inode, nil
	}
	if err := krkGuardianHolds(krkKernelProc{}, guardian, inode); err != nil {
		if errors.Is(err, errKrkUnknown) {
			return krkLife{}, inode, err
		}
		return krkLife{}, inode, nil
	}
	return guardian, inode, nil
}

// krkTakeSample observes the public port with an ordinary health exchange.
func krkTakeSample(t *testing.T, ctx context.Context, slot *rehSlot) krkSample {
	t.Helper()
	return krkTakeSampleWithin(t, ctx, slot, krkHealthBound)
}

// krkTakeSampleWithin observes the public port through the kernel and one health exchange bounded by bound
// (krkObservePort).
func krkTakeSampleWithin(t *testing.T, ctx context.Context, slot *rehSlot, bound time.Duration) krkSample {
	t.Helper()
	return krkObservePort(t, krkKernelPort{t: t, ctx: ctx, slot: slot}, bound)
}

// krkKernelPort observes a home's public port through the kernel, its supervisor record and the fixture's health probe.
type krkKernelPort struct {
	t    *testing.T
	ctx  context.Context
	slot *rehSlot
}

func (p krkKernelPort) Record() krkRecord { return krkReadRecord(p.t, p.slot) }

func (p krkKernelPort) Token(pid int) (string, error) { return krkKernelToken(pid) }

func (p krkKernelPort) Listening() (bool, error) { return krkListening(p.slot.ports[0]) }

func (p krkKernelPort) Holder(rec krkRecord) (krkLife, string, error) {
	return krkHolder(rec, p.slot.ports[0])
}

func (p krkKernelPort) Health(bound time.Duration) krkHealth {
	return krkProbeHealth(p.ctx, p.slot, bound)
}

// krkLifetimes are the kernel lifetimes of the record's authenticated guardian and its descendants, from a settled
// census. A census that cannot be taken gives the row no verdict; it is never an empty owner set.
func krkLifetimes(t *testing.T, rec krkRecord) map[int]string {
	t.Helper()
	lives, err := krkCensus(krkKernelProc{}, krkLife{PID: rec.PID, Birth: rec.StartToken})
	if err != nil {
		krkNoVerdict(t, "fixture failure: census of the supervisor %q: %v", rec.Raw, err)
	}
	return lives
}

// krkLiveLifetimes returns the lifetimes of want that still run. A lifetime whose state cannot be read gives the row
// no verdict; it is never taken for a stopped process.
func krkLiveLifetimes(t *testing.T, want map[int]string) map[int]string {
	t.Helper()
	live, err := krkLiveOf(krkKernelProc{}, want)
	if err != nil {
		krkNoVerdict(t, "fixture failure: %v", err)
	}
	return live
}

// krkLaunches lists the launches migrate commands began in this home, in order.
func krkLaunches(t *testing.T, slot *rehSlot) []krkLaunch {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(slot.home, ".claude", "model-gateway", "logs", "lifecycle.jsonl"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []krkLaunch
	for line := range strings.SplitSeq(string(data), "\n") {
		var rec struct {
			Event     string `json:"event"`
			PID       int    `json:"pid"`
			StartedAt string `json:"startedAt"`
		}
		if line == "" || json.Unmarshal([]byte(line), &rec) != nil || rec.Event != "migrate-recovery-started" {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, rec.StartedAt)
		if err != nil {
			t.Fatalf("lifecycle launch record %q: %v", line, err)
		}
		out = append(out, krkLaunch{PID: rec.PID, StartedAt: at})
	}
	return out
}

// ---- plans: the events and checkpoints a command must produce --------------------------------------------------

// krkForwardPlan is a straight forward run of the seeded home.
func krkForwardPlan(w krkWant) krkPlan {
	p := krkPlan{mode: w.fx.mode}
	for _, it := range w.items {
		p.step(krkForwardOp[it.Role], it.ID, it.label(), krkForwardOp[it.Role])
	}
	if w.fx.mode == "start" {
		p.step("start", 0, "start", "start")
	}
	p.step("commit", 0, "commit", "commit")
	return p
}

// krkRestores appends the restore of each effected item, in reverse order, and the terminal pair.
func krkRestores(p *krkPlan, w krkWant, effected []uint64) {
	for _, id := range slices.Backward(effected) {
		p.step("restore", id, "restore-"+w.item(id).label(), "restore")
	}
	p.step("rolled-back", 0, "rolled-back", "rolled-back")
}

func krkAllItems(w krkWant) []uint64 {
	ids := make([]uint64, 0, len(w.items))
	for _, it := range w.items {
		ids = append(ids, it.ID)
	}
	return ids
}

// krkExplicitPlan is an explicit rollback of a committed forward run: the reversal, the stop of the started
// supervisor (none after keep-stopped), the restores and the terminal pair.
func krkExplicitPlan(w krkWant) krkPlan {
	p := krkPlan{mode: "rollback", events: slices.Clone(krkForwardPlan(w).events)}
	p.step("reverse", 0, "reverse", "reverse")
	if w.fx.mode == "start" {
		p.step("stop", 0, "stop", "stop")
	}
	krkRestores(&p, w, krkAllItems(w))
	return p
}

// krkAutomaticPlan is a forward --start whose start effect fails: the automatic reversal, the skip of the open start,
// no stop, the restores and the terminal pair.
func krkAutomaticPlan(w krkWant) krkPlan {
	p := krkPlan{mode: "start"}
	for _, it := range w.items {
		p.step(krkForwardOp[it.Role], it.ID, it.label(), krkForwardOp[it.Role])
	}
	startSeq := p.failed("start", 0, "start")
	p.step("reverse-auto", 0, "reverse-auto", "reverse-auto")
	p.resolve("start", 0, startSeq, "start", "skip")
	krkRestores(&p, w, krkAllItems(w))
	return p
}

// krkFileState is the image every item must hold at checkpoint k of p, starting from initial (true for the after
// image): a forward item's effect makes its after image, a restore's effect its before image.
func krkFileState(p krkPlan, k int, initial map[uint64]bool) map[uint64]bool {
	state := maps.Clone(initial)
	if state == nil {
		state = make(map[uint64]bool)
	}
	for _, c := range p.cps[:k+1] {
		if c.Frame.Phase != "effect-done" || c.Frame.Item == 0 {
			continue
		}
		switch {
		case c.Frame.Op == "restore":
			state[c.Frame.Item] = false
		case p.mode != "rollback" && krkForwardOpOf(c.Frame.Op):
			state[c.Frame.Item] = true
		}
	}
	return state
}

func krkForwardOpOf(op string) bool {
	switch op {
	case "install", "publish", "settings", "marker":
		return true
	}
	return false
}

// krkEffectOf reports whether checkpoint c is an effect of this command on item id that completed.
func krkEffectOf(p krkPlan, c krkCheckpoint, id uint64) bool {
	return c.Frame.Item == id && c.Frame.Phase == "effect-done" && (c.Frame.Op == "restore" || (p.mode != "rollback" && krkForwardOpOf(c.Frame.Op)))
}

// krkAdopts reports whether the rerun must adopt, unchanged, the output of an effect on item id that completed at or
// before checkpoint k: the last effect on the item in this command's epoch, with no later effect of the plan on the
// same item. A forward write that a later restore replaces belongs to another epoch, and a correct restore that
// replaces the file is not a repeated write.
func krkAdopts(p krkPlan, k int, id uint64) bool {
	return slices.ContainsFunc(p.cps[:k+1], func(c krkCheckpoint) bool { return krkEffectOf(p, c, id) }) &&
		!slices.ContainsFunc(p.cps[k+1:], func(c krkCheckpoint) bool { return krkEffectOf(p, c, id) })
}

// ---- invocations ---------------------------------------------------------------------------------------------

// krkArgs is the command line both invocations run: the pinned CLI and a migrate command.
func krkArgs(assets *rehStageAssets, mode string) []string {
	return []string{assets.goCLIPath, "migrate", "--" + mode, "--sessions-closed"}
}

// krkInvoke runs mode through the pinned shipped binary with the home's environment, from the project directory, and
// returns the observation and the time just before the run began.
func krkInvoke(t *testing.T, ctx context.Context, h *krkHome, mode string) (gatewaytest.RealObservation, time.Time) {
	t.Helper()
	adapter := h.slot.buildAdapter(t, nil)
	req, err := adapter.GoMigrateRequest(mode, h.slot.proj)
	if err != nil {
		krkNoVerdict(t, "fixture failure: build the migrate --%s request: %v", mode, err)
	}
	began := time.Now()
	obs, err := adapter.Run(ctx, h.env, req)
	if verdict := krkObservationVerdict(obs, err); verdict != nil {
		krkNoVerdict(t, "run migrate --%s: %v\nstdout:\n%s\nstderr:\n%s", mode, verdict, obs.Stdout, obs.Stderr)
	}
	return obs, began
}

// krkCommit runs a forward command straight to its commit as an arrangement and requires that it committed.
func krkCommit(t *testing.T, ctx context.Context, h *krkHome) {
	t.Helper()
	obs, _ := krkInvoke(t, ctx, h, h.want.fx.mode)
	if *obs.ExitCode != 0 || string(obs.Stdout) != "migration committed: "+h.want.fx.mode+"\n" {
		krkNoVerdict(t, "fixture failure: forward run: exit %d stdout %q stderr %q", *obs.ExitCode, obs.Stdout, obs.Stderr)
	}
}

// krkStartCrash starts the crash child for mode with the home's environment and working directory, reserved in the
// active containment c for the harness's own waiter.
func krkStartCrash(t *testing.T, c *gatewaytest.Containment, h *krkHome, mode string) *gatewaytest.MigrationCrashChild {
	t.Helper()
	if c == nil {
		krkNoVerdict(t, "fixture failure: a crash child must start inside the row's active containment")
	}
	child, err := h.env.StartMigrationCrash(t, gatewaytest.MigrationCrashRequest{Helper: krkCrashHelper, Args: krkArgs(h.slot.assets, mode), Dir: h.slot.proj, Limit: krkChildLimit, Containment: c})
	if err != nil {
		krkNoVerdict(t, "fixture failure: start crash child: %v", err)
	}
	return child
}

// krkRecoveryStateTimed is krkStateInventory of the home's state directory, read from the file system.
func krkRecoveryStateTimed(t testing.TB, slot *rehSlot, recordTimes bool) map[string]string {
	t.Helper()
	return krkStateInventory(t, filepath.Join(slot.home, ".claude", "model-gateway"), recordTimes, krkStateReads{Entry: krkEntry, Times: krkStatTimes})
}

// krkStateBefore is krkRecoveryStateTimed taken before the rerun is invoked, through krkBeforeInvoke: a read that fails
// there gives no verdict.
func krkStateBefore(t testing.TB, slot *rehSlot, recordTimes bool) map[string]string {
	t.Helper()
	var out map[string]string
	krkBeforeInvoke(t, func(t testing.TB) { out = krkRecoveryStateTimed(t, slot, recordTimes) })
	return out
}

// krkStatTimes returns the modification and change times of path itself.
func krkStatTimes(path string) (mtime, ctime int64, err error) {
	id, err := krkStatFull(path)
	return id.Mtime, id.Ctime, err
}

// krkEntry is one inventory entry: kind, mode, link target or size and digest, and the identity of the file.
func krkEntry(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	st := info.Sys().(*syscall.Stat_t)
	entry := fmt.Sprintf("%s %#o dev=%d ino=%d", info.Mode().Type(), info.Mode().Perm(), st.Dev, st.Ino)
	switch {
	case info.Mode()&fs.ModeSymlink != 0:
		link, err := os.Readlink(path)
		if err != nil {
			return "", err
		}
		entry += " -> " + link
	case info.Mode().IsRegular():
		data, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		entry += fmt.Sprintf(" size=%d sha256=%s", len(data), krkDigest(data))
	}
	return entry, nil
}

// krkInventoryOf is krkInventory with the change times of every entry timed selects, and without the entries skip
// selects: only the documented activity of a fixture that runs independently is ever skipped.
func krkInventoryOf(t testing.TB, slot *rehSlot, timed, skip func(rel string) bool) map[string]string {
	t.Helper()
	out := make(map[string]string)
	for _, root := range []string{slot.home, slot.proj, slot.reg1, slot.reg2} {
		err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(filepath.Dir(root), path)
			if skip(rel) {
				return nil
			}
			entry, err := krkEntry(path)
			if err != nil {
				return err
			}
			if timed(rel) {
				id, err := krkStatFull(path)
				if err != nil {
					return err
				}
				entry += fmt.Sprintf(" mtime=%d ctime=%d", id.Mtime, id.Ctime)
			}
			out[rel] = entry
			return nil
		})
		if err != nil {
			t.Fatalf("inventory %s: %v", root, err)
		}
	}
	return out
}

// ---- the crash row ----------------------------------------------------------------------------------------------

// krkSibling is another home's committed supervisor, an unrelated lifetime no command of the row may signal.
type krkSibling struct {
	h         *krkHome
	gen       string
	sample    krkSample
	lifetimes map[int]string
}

// krkRow is one crash: the command crashed and rerun, its plan and the checkpoint held, the home's state when the
// crash child starts, and what the rerun must produce.
type krkRow struct {
	h           *krkHome
	crash       string
	plan        krkPlan
	k           int
	initial     map[uint64]bool
	initialLive bool
	// held is an arrangement made while the child is held at the checkpoint, before the kill.
	held   func(t *testing.T, pre krkJournal)
	exit   int
	stdout string
	stderr string
	// stream builds the complete standard error from the generations the journal holds when the rerun must print one,
	// instead of the fixed stderr.
	stream     krkStream
	launches   int
	waitBudget bool
	// freshForward is a rerun that begins a new transaction after the completed reversal it found.
	freshForward bool
	// final overrides the image an item must hold at the end.
	final map[uint64]krkWantFile
	// repeat runs the command once more after the rerun and requires the identical terminal receipt.
	repeat  bool
	sibling *krkSibling
	// owner are the kernel lifetimes of the supervisor the row's command must stop, captured before any stop: at the
	// kill they run exactly when a supervisor must serve, and after a completed reversal none of them runs.
	owner map[int]string
	// restoreKind overrides the plan kind of an item's restore: conflict or preserved, for a third image planted
	// before the rollback started; otherwise the kind follows the item's before image.
	restoreKind map[uint64]string
	// restoreOutput is the payload a preserved restore must stage.
	restoreOutput map[uint64]func([]byte) error
	// planted overrides the image an item must hold at the kill until the plan's own effect on it.
	planted map[uint64]krkWantFile
	// pending is a supervisor of the journaled generation that is authenticated but not ready (its worker waits on the
	// start fence the harness holds) until the plan's stop effect.
	pending bool
	// plant is the third image planted before the rollback started, for a planted decision.
	plant *krkPlant
}

// krkStream is how the complete standard error of an automatic reversal is built.
type krkStream int

const (
	// krkStreamFixed is the row's fixed stderr.
	krkStreamFixed krkStream = iota
	// krkStreamAutomatic is the stream of an automatic reversal: the cause line when this invocation selects the
	// reversal, the replay line when an earlier invocation made the reverse-auto intent durable, then the outcome.
	krkStreamAutomatic
)

// krkLossLine is the ratified cause of an automatic reversal selected by this invocation after a launch that did not
// serve and a port proved empty: the recorded start generation is no longer serving.
func krkLossLine(gen string) string {
	return "model-gateway: the recorded start " + gen + " is no longer serving.\n"
}

// krkReplayLine is the ratified line of an automatic reversal that an earlier invocation selected and this one
// completes, with the generation of the journaled start.
func krkReplayLine(gen string) string {
	if gen == "" {
		gen = "none"
	}
	return "model-gateway: completing automatic migration rollback (recorded start generation: " + gen + ").\n"
}

// krkLiveAt reports whether a supervisor must serve at checkpoint k of p: a forward start's effect makes one, a stop's
// effect ends it.
func krkLiveAt(p krkPlan, k int, live, failStart bool) bool {
	for _, c := range p.cps[:k+1] {
		switch {
		case c.Frame.Op == "start" && c.Frame.Phase == "effect-done" && p.mode != "rollback" && !failStart:
			live = true
		case c.Frame.Op == "stop" && c.Frame.Phase == "effect-done":
			live = false
		}
	}
	return live
}

// krkRun crashes the row's command at its checkpoint, proves the held state from the journal, the destinations and
// the kernel, kills the child, reruns the identical command through the shipped binary and proves one correct
// completion. It runs inside the caller's active containment c.
func krkRun(t *testing.T, ctx context.Context, c *gatewaytest.Containment, r krkRow) {
	t.Helper()
	h, w, at := r.h, r.h.want, r.plan.cps[r.k]
	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("pre-kill state at %s: %s", at.Frame, fmt.Sprintf(format, args...))
	}
	child := krkStartCrash(t, c, h, r.crash)
	defer krkClose(t, child)
	// While the child waits at the held restore's prepared checkpoint, its sidecars are observed, so that the hold
	// can prove they are still the same files.
	var prepared map[string]krkOpened
	seen := func(i int) {
		cp := r.plan.cps[i]
		if i == r.k || at.Frame.Op != "restore" || cp.Frame.Op != "restore" || cp.Frame.Item != at.Frame.Item || cp.Frame.Seq != at.Frame.Seq || cp.Frame.Phase != "prepared" {
			return
		}
		var names []string
		krkBeforeInvoke(t, func(t testing.TB) { names = krkPublishedJournals(t, h.slot) })
		if len(names) != 1 {
			krkNoVerdict(t, "fixture failure: published journals %q at %s, want exactly one", names, cp.Frame)
		}
		var err error
		if prepared, err = krkSidecars(filepath.Join(h.slot.migrationJournalDir(), names[0]), cp.Frame.Seq); err != nil {
			fail("restore sidecars at the prepared checkpoint %s: %v", cp.Frame, err)
		}
	}
	krkHoldSeeing(t, ctx, child, r.plan, r.k, seen)
	// The held-frame witness, before any journal evidence: the frames the harness received are exactly the plan's up to
	// the held checkpoint. An arrangement that did not hold the child there has no verdict.
	if got := child.Frames(); len(got) != r.k+1 || got[r.k] != at.Frame {
		krkNoVerdict(t, "fixture failure: guard: held-frame witness: received frames %v, want %d ending at %s", got, r.k+1, at.Frame)
	}

	pre := krkReadJournal(t, h.slot, "")
	krkCheckManifest(t, pre, w, false)
	if pre.State.Torn {
		fail("the journal has a torn tail")
	}
	if diff := gocmp.Diff(r.plan.keys()[:at.Durable], pre.keys()); diff != "" {
		fail("journal events differ from the plan's first %d (-want +got):\n%s", at.Durable, diff)
	}
	state := krkFileState(r.plan, r.k, r.initial)
	ids := make(map[uint64]krkFileID, len(w.items))
	for _, it := range w.items {
		want := it.Before
		if state[it.ID] {
			want = it.After
		}
		if f, ok := r.planted[it.ID]; ok && !slices.ContainsFunc(r.plan.cps[:r.k+1], func(c krkCheckpoint) bool { return krkEffectOf(r.plan, c, it.ID) }) {
			want = f
		}
		if f, ok := r.final[it.ID]; ok && slices.ContainsFunc(r.plan.cps[:r.k+1], func(c krkCheckpoint) bool { return krkEffectOf(r.plan, c, it.ID) }) {
			want = f
		}
		if err := krkCheckFile(it.Target, want); err != nil {
			fail("item %s: %v", it.label(), err)
		}
		if id, err := krkStatID(it.Target); err == nil {
			ids[it.ID] = id
		}
	}
	live := krkLiveAt(r.plan, r.k, r.initialLive, w.fx.failStart)
	sample := krkScorePreKill(t, krkKernelPort{t: t, ctx: ctx, slot: h.slot}, at.Frame.String(), pre.generation(), live, r.pending)
	if w.fx.failStart {
		krkCalibrateFailedStart(t, r, child.PID(), pre, sample)
	}
	if r.owner != nil {
		running := krkLiveLifetimes(t, r.owner)
		switch {
		case live && !maps.Equal(running, r.owner):
			fail("the supervisor's lifetimes %v are not all running unchanged: %v", r.owner, running)
		case !live && len(running) != 0:
			fail("the stopped supervisor's lifetimes %v still run", running)
		}
	}
	krkCheckHeldImages(t, r, pre, state, prepared)
	if r.held != nil {
		r.held(t, pre)
	}
	// A terminal receipt is immutable: the whole named journal with its retained files and change times, and the
	// home's records and sockets, from the hold through the rerun. A fresh transaction after a completed reversal may
	// add its own journal, but never touches the completed one.
	terminal := at.Frame.Phase == "result-durable" && at.Durable == len(r.plan.events)
	var receipt map[string]string
	switch {
	case terminal && r.freshForward:
		krkBeforeInvoke(t, func(t testing.TB) { receipt = krkTreeTimed(t, pre.Dir) })
	case terminal:
		receipt = krkStateBefore(t, h.slot, true)
	}
	var records map[string]string
	if terminal && r.freshForward {
		// No supervisor ever runs in a failed-start home: its records and sockets are pinned through the new
		// transaction too.
		krkBeforeInvoke(t, func(t testing.TB) { records = krkRecordState(t, h.slot) })
	}
	scrubbable := krkStateBefore(t, h.slot, false)
	if _, err := child.Kill(); err != nil {
		krkNoVerdict(t, "fixture failure: kill at %s: %v", at.Frame, err)
	}
	switch {
	case terminal && r.freshForward:
		var before map[string]string
		krkBeforeInvoke(t, func(t testing.TB) { before = krkTreeTimed(t, pre.Dir) })
		if diff := gocmp.Diff(receipt, before); diff != "" {
			krkNoVerdict(t, "fixture failure: the completed receipt's journal changed before the rerun (-held +before rerun):\n%s", diff)
		}
	case terminal:
		if diff := gocmp.Diff(receipt, krkStateBefore(t, h.slot, true)); diff != "" {
			krkNoVerdict(t, "fixture failure: the terminal receipt is not immutable before the rerun (-held +before rerun):\n%s", diff)
		}
	}
	// The last independent guard, at the invoke boundary: nothing may have touched the records, sockets or journal
	// since the hold. A change here is the arrangement's, never the product's (the child is dead): no verdict.
	if diff := gocmp.Diff(scrubbable, krkStateBefore(t, h.slot, false)); diff != "" {
		krkNoVerdict(t, "fixture failure: guard: records, sockets or journal changed between the hold and the rerun (-held +before rerun):\n%s", diff)
	}
	obs, began := krkInvoke(t, ctx, h, r.crash)
	if *obs.ExitCode != r.exit || string(obs.Stdout) != r.stdout || (r.stream == krkStreamFixed && string(obs.Stderr) != r.stderr) {
		t.Fatalf("rerun after a crash at %s: exit %d, want %d\nstdout (-want +got):\n%s\nstderr (-want +got):\n%s", at.Frame, *obs.ExitCode, r.exit, gocmp.Diff(r.stdout, string(obs.Stdout)), gocmp.Diff(r.stderr, string(obs.Stderr)))
	}
	names := krkPublishedJournals(t, h.slot)
	wantNames := 1
	if r.freshForward {
		wantNames = 2
	}
	if len(names) != wantNames || names[0] != pre.Name {
		t.Errorf("published journals after the rerun %q, want %d beginning with %q", names, wantNames, pre.Name)
	}
	post := krkReadJournal(t, h.slot, pre.Name)
	if !bytes.Equal(post.RawManifest, pre.RawManifest) || post.ManifestID != pre.ManifestID {
		t.Errorf("the rerun rewrote the manifest")
	}
	if !bytes.HasPrefix(post.RawEvents, pre.RawEvents) || post.EventsID.Dev != pre.EventsID.Dev || post.EventsID.Ino != pre.EventsID.Ino {
		t.Errorf("the rerun replaced events.jsonl or rewrote its lines instead of appending")
	}
	if post.State.Torn {
		t.Errorf("the journal has a torn tail after the rerun")
	}
	if diff := gocmp.Diff(r.plan.keys(), post.keys()); diff != "" {
		t.Errorf("journal events after a crash at %s differ from the plan (-want +got):\n%s", at.Frame, diff)
	}
	gen, err := krkTransactionGeneration(r.plan, at.Durable, pre, post)
	if err != nil {
		t.Errorf("%v", err)
	}
	if err := krkGenerations(post, r.plan.events, gen); err != nil {
		t.Errorf("generations after a crash at %s:\n%v", at.Frame, err)
	}
	// The generation of the transaction whose start the stream reports: this one's, or the fresh one's.
	causeGen := gen
	if r.freshForward {
		// The completed receipt stays as it was, byte for byte and file for file; the fresh transaction is its own
		// epoch with its own new generation.
		if !bytes.Equal(post.RawEvents, pre.RawEvents) || post.EventsID != pre.EventsID {
			t.Errorf("the rerun changed the completed reversal's receipt instead of beginning a new transaction")
		}
		fresh := krkReadJournal(t, h.slot, names[len(names)-1])
		krkCheckManifest(t, fresh, w, false)
		freshPlan := krkAutomaticPlan(w)
		if diff := gocmp.Diff(freshPlan.keys(), fresh.keys()); diff != "" {
			t.Errorf("the new transaction's events differ from a straight automatic reversal (-want +got):\n%s", diff)
		}
		var ferr error
		causeGen, ferr = krkTransactionGeneration(freshPlan, 0, krkJournal{}, fresh)
		if ferr != nil || causeGen == gen {
			t.Errorf("the new transaction's generation %q (%v) is not a new generation distinct from %q", causeGen, ferr, gen)
		}
		if err := krkGenerations(fresh, freshPlan.events, causeGen); err != nil {
			t.Errorf("generations of the new transaction:\n%v", err)
		}
		if diff := gocmp.Diff(receipt, krkTreeTimed(t, pre.Dir)); diff != "" {
			t.Errorf("the new transaction touched the completed receipt's journal (-held +after):\n%s", diff)
		}
		if diff := gocmp.Diff(records, krkRecordState(t, h.slot)); diff != "" {
			t.Errorf("the new transaction changed the home's records or sockets (-held +after):\n%s", diff)
		}
	} else if terminal {
		if diff := gocmp.Diff(receipt, krkRecoveryStateTimed(t, h.slot, true)); diff != "" {
			t.Errorf("the rerun rewrote the terminal receipt's journal, records or sockets (-held +after):\n%s", diff)
		}
	}
	if err := krkCheckLinkEntry(w); err != nil {
		t.Errorf("after the rerun: %v", err)
	}
	if r.stream == krkStreamAutomatic {
		want := krkLossLine(causeGen) + krkAutomaticStderr
		if ra := r.plan.eventIndex("intent", "reverse-auto"); !r.freshForward && ra >= 0 && ra < at.Durable {
			want = krkReplayLine(pre.generation()) + krkAutomaticStderr
		}
		if string(obs.Stderr) != want {
			t.Errorf("rerun after a crash at %s: stderr (-want +got):\n%s", at.Frame, gocmp.Diff(want, string(obs.Stderr)))
		}
	}

	rolledBack := r.plan.events[len(r.plan.events)-1].Op == "rolled-back"
	for _, it := range w.items {
		want := it.After
		if rolledBack {
			want = it.Before
		}
		if f, ok := r.final[it.ID]; ok {
			want = f
		}
		if err := krkCheckFile(it.Target, want); err != nil {
			t.Errorf("item %s after the rerun: %v", it.label(), err)
		}
		if was, ok := ids[it.ID]; ok && !r.freshForward && krkAdopts(r.plan, r.k, it.ID) {
			if now, err := krkStatID(it.Target); err == nil && now != was {
				t.Errorf("item %s was written again after its effect completed before the crash at %s", it.label(), at.Frame)
			}
		}
	}
	for _, it := range w.items {
		if it.Protected {
			if now, err := krkStatFull(it.Target); err != nil || now != it.Seed {
				t.Errorf("the protected %s was rewritten after a crash at %s: %+v (%v), seeded %+v", it.label(), at.Frame, now, err, it.Seed)
			}
		}
	}
	if r.owner != nil && rolledBack {
		if running := krkLiveLifetimes(t, r.owner); len(running) != 0 {
			t.Errorf("after the reversal the stopped supervisor's lifetimes %v still run", running)
		}
	}
	if w.fx.failStart {
		if info, err := os.Lstat(krkGuardianLog(h.slot)); err != nil || !info.IsDir() {
			t.Errorf("the obstructing directory at the supervisor's log is gone after the rerun: %v", err)
		}
	}
	if w.fx.linked && rolledBack {
		a, errA := krkStatID(h.slot.reg1Local)
		b, errB := krkStatID(h.slot.reg2Shared)
		if errA != nil || errB != nil || a.Dev != b.Dev || a.Ino != b.Ino {
			t.Errorf("after the reversal the linked settings files do not share one file again: %+v %v, %+v %v", a, errA, b, errB)
		}
	}
	if w.fx.linked && !rolledBack {
		a, errA := krkStatID(h.slot.reg1Local)
		b, errB := krkStatID(h.slot.reg2Shared)
		if errA != nil || errB != nil || a.Dev != b.Dev || a.Ino != b.Ino {
			t.Errorf("the linked settings files no longer share one file: %+v %v, %+v %v", a, errA, b, errB)
		}
	}

	launches := krkLaunchesBy(krkLaunches(t, h.slot), obs.PID)
	if len(launches) != r.launches {
		t.Errorf("the rerun began %d supervisor launches, want %d: %+v", len(launches), r.launches, launches)
	}
	if r.waitBudget && len(launches) > 0 {
		if waited := launches[0].StartedAt.Sub(began); waited < krkLaunchBudgetFloor-time.Millisecond {
			t.Errorf("the rerun launched %s after it began, before the launch handshake budget of at least %s elapsed with nothing to observe", waited, krkLaunchBudgetFloor)
		}
	}
	end := krkTakeSample(t, ctx, h.slot)
	switch {
	case !rolledBack && w.fx.mode == "start":
		if err := end.ready(gen); err != nil {
			t.Errorf("after the rerun: %v", err)
		}
		if live && (end.Record.PID != sample.Record.PID || end.Record.StartToken != sample.Record.StartToken || !bytes.Equal(end.Record.Raw, sample.Record.Raw)) {
			t.Errorf("the supervisor that served before the crash was replaced or its record rewritten: %q -> %q", sample.Record.Raw, end.Record.Raw)
		}
		hits := h.slot.upstreamHits.Load()
		if err := h.slot.sendUpstreamProbeRequest(ctx); err != nil || h.slot.upstreamHits.Load() != hits+1 {
			t.Errorf("a request through the gateway did not reach the fixture upstream once: %v (hits %d -> %d)", err, hits, h.slot.upstreamHits.Load())
		}
	default:
		if err := end.vacant(); err != nil {
			t.Errorf("after the rerun: %v", err)
		}
	}
	if r.sibling != nil {
		now := krkTakeSample(t, ctx, r.sibling.h.slot)
		if err := errors.Join(now.ready(r.sibling.gen), krkSameHolder(r.sibling.sample.Holder, now.Holder)); err != nil {
			t.Errorf("the unrelated supervisor of another home was disturbed: before %s, now %s (%v)", r.sibling.sample, now, err)
		}
		if diff := gocmp.Diff(r.sibling.lifetimes, krkLiveLifetimes(t, r.sibling.lifetimes)); diff != "" {
			t.Errorf("a lifetime of the unrelated supervisor of another home ended (-before +still running):\n%s", diff)
		}
	}
	if r.repeat {
		receipt := krkRecoveryStateTimed(t, h.slot, true)
		again, _ := krkInvoke(t, ctx, h, r.crash)
		if diff := gocmp.Diff(receipt, krkRecoveryStateTimed(t, h.slot, true)); diff != "" {
			t.Errorf("a repeated --%s rewrote the terminal receipt's journal or records (-before +after):\n%s", r.crash, diff)
		}
		final := krkReadJournal(t, h.slot, pre.Name)
		if *again.ExitCode != r.exit || string(again.Stdout) != r.stdout || string(again.Stderr) != r.stderr {
			t.Errorf("a repeated --%s after the reversal: exit %d stdout %q stderr %q, want the identical receipt", r.crash, *again.ExitCode, again.Stdout, again.Stderr)
		}
		if !bytes.Equal(final.RawEvents, post.RawEvents) || final.EventsID != post.EventsID {
			t.Errorf("a repeated --%s after the reversal changed the journal", r.crash)
		}
	}
}

// krkCalibrateFailedStart proves the failed-launch arrangement before the row is scored: the obstructing directory is
// at the supervisor's log, no supervisor record exists and nothing serves, the journal holds no start result, and the
// crash child recorded exactly the launch attempts its checkpoint implies: none before its start effect, one from the
// failed effect on. The stock launch records the attempt before it opens the supervisor's log for append, which the
// directory refuses before any spawn, so the attempt and the directory together are the known failure before a fork.
// A broken arrangement is a fixture failure that gives the row no verdict.
func krkCalibrateFailedStart(t *testing.T, r krkRow, pid int, pre krkJournal, sample krkSample) {
	t.Helper()
	at := r.plan.cps[r.k]
	if info, err := os.Lstat(krkGuardianLog(r.h.slot)); err != nil || !info.IsDir() {
		krkNoVerdict(t, "fixture failure at %s: no obstructing directory at the supervisor's log: %v", at.Frame, err)
	}
	if sample.Record.Present || sample.Listening {
		krkNoVerdict(t, "fixture failure at %s: the failed start left a record or a listener: %s", at.Frame, sample)
	}
	if krkHasEv(pre.planEvents(), krkEv{Action: "done", Op: "start"}) {
		krkNoVerdict(t, "fixture failure at %s: the journal holds a start result although the start always fails", at.Frame)
	}
	attempts := 0
	if ra := r.plan.eventIndex("intent", "reverse-auto"); ra >= 0 && r.k >= r.plan.index("reverse-auto", "prepared") {
		attempts = 1
	}
	if err := krkAttemptVerdict(krkLaunches(t, r.h.slot), pid, attempts); err != nil {
		krkNoVerdict(t, "at %s: %v", at.Frame, err)
	}
}

// krkSurvey runs the plan's command straight to its end in a fresh home through the shipped binary and requires the
// plan's events, the seed's items, the exit, the standard output and the end images. It also proves the shipped
// binary's side of the version match: the breadcrumb exists and carries the crash child's version. A survey is a
// qualification, not a scored row: it is neutral to the staged blob modes and semantics and to the formatted after
// images (krkSurveyFile), and for an automatic reversal to the cause and replay lines, all of which the entered rows
// score exactly.
func krkSurvey(t *testing.T, ctx context.Context, assets *rehStageAssets, fx krkFixture, plan func(krkWant) krkPlan, arrange func(h *krkHome)) {
	t.Helper()
	h := krkNewHome(t, ctx, assets, "survey")
	krkSeed(t, ctx, h, fx)
	p := plan(h.want)
	krkContained(t, ctx, func(c *gatewaytest.Containment) {
		if arrange != nil {
			arrange(h)
		}
		mode := fx.mode
		if p.mode == "rollback" {
			mode = "rollback"
		}
		obs, _ := krkInvoke(t, ctx, h, mode)
		// The reused journal and manifest helpers fail the survey as a fixture failure, never as a red.
		j := krkReadJournal(krkFixtureTB{TB: t}, h.slot, "")
		krkCheckManifest(krkFixtureTB{TB: t}, j, h.want, true)
		if diff := gocmp.Diff(p.keys(), j.keys()); diff != "" {
			krkNoVerdict(t, "fixture failure: survey events differ from the plan (-want +got):\n%s\nexit %d stderr %q", diff, *obs.ExitCode, obs.Stderr)
		}
		// The survey's exit, streams and end images, as the plan's end implies. The standard error of an automatic
		// reversal is not compared: its cause and replay lines are what the entered rows score.
		rolledBack := p.events[len(p.events)-1].Op == "rolled-back"
		wantExit, wantOut, wantErr, checkErr := 0, "migration committed: "+fx.mode+"\n", "", true
		switch {
		case p.mode == "rollback":
			wantOut = krkReceipt(h, false)
		case rolledBack:
			wantExit, wantOut, checkErr = 1, "", false
		}
		if *obs.ExitCode != wantExit || string(obs.Stdout) != wantOut || (checkErr && string(obs.Stderr) != wantErr) {
			krkNoVerdict(t, "fixture failure: survey exit %d, want %d\nstdout (-want +got):\n%s\nstderr (-want +got):\n%s", *obs.ExitCode, wantExit, gocmp.Diff(wantOut, string(obs.Stdout)), gocmp.Diff(wantErr, string(obs.Stderr)))
		}
		for _, it := range h.want.items {
			if err := krkCheckFile(it.Target, krkSurveyFile(it, j, rolledBack)); err != nil {
				krkNoVerdict(t, "fixture failure: survey end image of %s: %v", it.label(), err)
			}
		}
		if err := krkCheckLinkEntry(h.want); err != nil {
			krkNoVerdict(t, "fixture failure: survey: %v", err)
		}
		// The manifest holds a breadcrumb item only when the shipped binary's version validated the publication root;
		// where the survey's breadcrumb survives, the one it wrote must carry the crash child's version, and a read
		// error is a fixture failure.
		if !rolledBack && !fx.futureBreadcrumb {
			data, err := os.ReadFile(h.slot.breadcrumb)
			if err != nil {
				krkNoVerdict(t, "fixture failure: read the shipped binary's breadcrumb: %v", err)
			}
			var crumb struct {
				Version string `json:"version"`
			}
			if err := json.Unmarshal(data, &crumb); err != nil || crumb.Version != h.want.version {
				krkNoVerdict(t, "fixture failure: the shipped binary's breadcrumb %q (%v) does not carry the crash child's version %q", data, err, h.want.version)
			}
		}
	})
}

// ---- receipts, from fixture literals ----------------------------------------------------------------------------

func krkQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// krkReceipt is the complete standard output of a completed explicit rollback of h: its first line, then the
// commands that re-enable the legacy plugin in every scope of the project and start the legacy gateway.
func krkReceipt(h *krkHome, conflicts bool) string {
	first := "migration rolled back; no gateway was started."
	if conflicts {
		first = "migration rolled back with conflicts; no gateway was started."
	}
	proj := krkQuote(h.slot.proj)
	return first + "\n" +
		"claude plugin enable " + rehLegacyPluginKey + " --scope user\n" +
		"cd -- " + proj + " && claude plugin enable " + rehLegacyPluginKey + " --scope project\n" +
		"cd -- " + proj + " && claude plugin enable " + rehLegacyPluginKey + " --scope local\n" +
		"# If the Node gateway should serve:\n" +
		"node " + krkQuote(h.slot.assets.oldCLIPath) + " start\n"
}

// krkAutomaticStderr is the complete standard error of a forward command that reversed automatically.
const krkAutomaticStderr = "model-gateway: migration failed; changes rolled back.\n"

// ---- forward rows -----------------------------------------------------------------------------------------------

// krkForwardSurvey surveys a forward fixture and returns its plan.
func krkForwardSurvey(t *testing.T, ctx context.Context, assets *rehStageAssets, fx krkFixture) krkPlan {
	t.Helper()
	var plan krkPlan
	krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan {
		plan = krkForwardPlan(w)
		return plan
	}, nil)
	return plan
}

func TestMigrationCrashCheckpoints(t *testing.T) {
	ctx := t.Context()
	assets := krkStage(t)
	families := []struct {
		name string
		fx   krkFixture
		// only limits the crashes to the checkpoints of these labels; the rest of the plan is covered by the
		// family without the variation.
		only []string
	}{
		{name: "start", fx: krkFixture{mode: "start"}},
		{name: "keep-stopped", fx: krkFixture{mode: "keep-stopped"}},
		{name: "keep-stopped-kept-marker", fx: krkFixture{mode: "keep-stopped", keptMarker: true}, only: []string{"marker-10"}},
		{name: "start-protected-breadcrumb", fx: krkFixture{mode: "start", futureBreadcrumb: true}, only: []string{"breadcrumb-4"}},
		{name: "start-linked-settings", fx: krkFixture{mode: "start", linked: true}, only: []string{"settings-8", "settings-9"}},
	}
	for _, fam := range families {
		t.Run(fam.name, func(t *testing.T) {
			plan := krkForwardSurvey(t, ctx, assets, fam.fx)
			startDone := plan.index("start", "effect-done")
			for k, cp := range plan.cps {
				if fam.only != nil && !slices.Contains(fam.only, cp.Label) {
					continue
				}
				t.Run(cp.name(), func(t *testing.T) {
					h := krkNewHome(t, ctx, assets, "row")
					krkSeed(t, ctx, h, fam.fx)
					r := krkRow{h: h, crash: fam.fx.mode, plan: plan, k: k, initial: map[uint64]bool{}, stdout: "migration committed: " + fam.fx.mode + "\n"}
					if fam.fx.mode == "start" && k < startDone {
						r.launches = 1
						r.waitBudget = cp.Label == "start" && cp.Frame.Phase == "intent-durable"
					}
					krkContained(t, ctx, func(c *gatewaytest.Containment) { krkRun(t, ctx, c, r) })
				})
			}
		})
	}
}

// krkOccupy holds the home's public port with a test-owned listener outside the home that answers every request
// with a healthy body naming no generation. It returns a check that the holder still listens and still serves.
func krkOccupy(t *testing.T, ctx context.Context, slot *rehSlot) func() error {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(slot.ports[0]))))
	if err != nil {
		krkNoVerdict(t, "fixture failure: occupy the public port: %v", err)
	}
	srv := &http.Server{ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	})}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			t.Errorf("occupying listener shutdown: %v", err)
			_ = srv.Close()
		}
		<-served
	})
	return func() error {
		select {
		case err := <-served:
			served <- err
			return fmt.Errorf("the occupying listener stopped serving: %w", err)
		default:
		}
		listening, err := krkListening(slot.ports[0])
		if err != nil || !listening {
			return fmt.Errorf("the occupying listener is not in the kernel's listen table: %s", krkErrText(err))
		}
		return krkHeldByThisProcess(slot.ports[0])
	}
}

// krkHeldByThisProcess proves from the kernel that the listener on port is a socket of this test process: the
// listen table's socket inode is one of this process's descriptors. Such a holder is neither a gateway supervisor
// nor a legacy Node install, so gateway ownership cannot identify it.
func krkHeldByThisProcess(port uint16) error {
	want := fmt.Sprintf(":%04X", port)
	var inodes []string
	for _, table := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		data, err := os.ReadFile(table)
		if err != nil {
			return err
		}
		for line := range strings.SplitSeq(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) > 9 && strings.HasSuffix(fields[1], want) && fields[3] == "0A" {
				inodes = append(inodes, fields[9])
			}
		}
	}
	if len(inodes) != 1 {
		return fmt.Errorf("the kernel lists %d listeners on port %d, want exactly the test's one", len(inodes), port)
	}
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return err
	}
	for _, fd := range fds {
		if link, err := os.Readlink(filepath.Join("/proc/self/fd", fd.Name())); err == nil && link == "socket:["+inodes[0]+"]" {
			return nil
		}
	}
	return fmt.Errorf("the listener on port %d (socket inode %s) is not a descriptor of this test process", port, inodes[0])
}

func TestMigrationCrashCommitReceipt(t *testing.T) {
	ctx := t.Context()
	assets := krkStage(t)
	fx := krkFixture{mode: "keep-stopped"}
	plan := krkForwardSurvey(t, ctx, assets, fx)
	tests := map[string]struct {
		label, phase string
	}{
		"success: a durable commit result is reported from its receipt while another listener holds the public port": {label: "commit", phase: "result-durable"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			k := plan.index(tt.label, tt.phase)
			h := krkNewHome(t, ctx, assets, "row")
			krkSeed(t, ctx, h, fx)
			krkContained(t, ctx, func(c *gatewaytest.Containment) {
				child := krkStartCrash(t, c, h, fx.mode)
				defer krkClose(t, child)
				krkHoldAt(t, ctx, child, plan, k)
				pre := krkReadJournal(t, h.slot, "")
				if diff := gocmp.Diff(plan.keys(), pre.keys()); diff != "" {
					t.Fatalf("pre-kill journal differs from the complete plan (-want +got):\n%s", diff)
				}
				receipt := krkStateBefore(t, h.slot, true)
				if _, err := child.Kill(); err != nil {
					krkNoVerdict(t, "fixture failure: kill: %v", err)
				}
				holder := krkOccupy(t, ctx, h.slot)
				if diff := gocmp.Diff(receipt, krkStateBefore(t, h.slot, true)); diff != "" {
					t.Fatalf("the receipt changed before the rerun (-held +before rerun):\n%s", diff)
				}
				obs, _ := krkInvoke(t, ctx, h, fx.mode)
				if *obs.ExitCode != 0 || string(obs.Stdout) != "migration committed: keep-stopped\n" || len(obs.Stderr) != 0 {
					t.Errorf("rerun at a durable commit result: exit %d stdout %q stderr %q, want 0, the commit line and nothing else", *obs.ExitCode, obs.Stdout, obs.Stderr)
				}
				post := krkReadJournal(t, h.slot, pre.Name)
				if !bytes.Equal(post.RawEvents, pre.RawEvents) || post.EventsID != pre.EventsID {
					t.Errorf("the receipt was not reported from an unchanged journal")
				}
				if diff := gocmp.Diff(receipt, krkRecoveryStateTimed(t, h.slot, true)); diff != "" {
					t.Errorf("the receipt's journal, records or sockets were rewritten (-held +after):\n%s", diff)
				}
				if err := holder(); err != nil {
					t.Error(err)
				}
			})
		})
	}
}

// ---- rollback rows ------------------------------------------------------------------------------------------------

// krkStartSibling commits --start in another fresh home and returns its serving supervisor.
func krkStartSibling(t *testing.T, ctx context.Context, assets *rehStageAssets) *krkSibling {
	t.Helper()
	h := krkNewHome(t, ctx, assets, "sibling")
	krkSeed(t, ctx, h, krkFixture{mode: "start"})
	krkCommit(t, ctx, h)
	gen := krkReadJournal(t, h.slot, "").generation()
	s := krkTakeSample(t, ctx, h.slot)
	if err := s.ready(gen); err != nil {
		krkNoVerdict(t, "fixture failure: sibling supervisor: %v", err)
	}
	return &krkSibling{h: h, gen: gen, sample: s, lifetimes: krkLifetimes(t, s.Record)}
}

// krkServingLifetimes proves that the home's committed supervisor serves and returns its kernel lifetimes and those
// of its descendants, captured before any command may stop it.
func krkServingLifetimes(t *testing.T, ctx context.Context, h *krkHome) map[int]string {
	t.Helper()
	gen := krkReadJournal(t, h.slot, "").generation()
	s := krkTakeSample(t, ctx, h.slot)
	if err := s.ready(gen); err != nil {
		krkNoVerdict(t, "fixture failure: the committed supervisor does not serve: %v", err)
	}
	return krkLifetimes(t, s.Record)
}

func krkAllAfter(w krkWant) map[uint64]bool {
	m := make(map[uint64]bool, len(w.items))
	for _, it := range w.items {
		m[it.ID] = true
	}
	return m
}

func TestRollbackCrashCheckpoints(t *testing.T) {
	ctx := t.Context()
	assets := krkStage(t)
	commit := func(t *testing.T) func(h *krkHome) {
		return func(h *krkHome) { krkCommit(t, ctx, h) }
	}

	t.Run("explicit", func(t *testing.T) {
		fx := krkFixture{mode: "start"}
		var plan krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { plan = krkExplicitPlan(w); return plan }, commit(t))
		for k, cp := range plan.cps {
			t.Run(cp.name(), func(t *testing.T) {
				h := krkNewHome(t, ctx, assets, "row")
				krkSeed(t, ctx, h, fx)
				krkContained(t, ctx, func(c *gatewaytest.Containment) {
					krkCommit(t, ctx, h)
					r := krkRow{h: h, crash: "rollback", plan: plan, k: k, initial: krkAllAfter(h.want), initialLive: true, stdout: krkReceipt(h, false), owner: krkServingLifetimes(t, ctx, h)}
					if cp.Label == "stop" {
						r.sibling = krkStartSibling(t, ctx, assets)
					}
					krkRun(t, ctx, c, r)
				})
			})
		}
	})

	t.Run("explicit-keep-stopped", func(t *testing.T) {
		fx := krkFixture{mode: "keep-stopped"}
		var plan krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { plan = krkExplicitPlan(w); return plan }, commit(t))
		for k, cp := range plan.cps {
			if !slices.Contains([]string{"reverse", "restore-marker-10", "rolled-back"}, cp.Label) {
				continue
			}
			t.Run(cp.name(), func(t *testing.T) {
				h := krkNewHome(t, ctx, assets, "row")
				krkSeed(t, ctx, h, fx)
				krkContained(t, ctx, func(c *gatewaytest.Containment) {
					krkCommit(t, ctx, h)
					krkRun(t, ctx, c, krkRow{h: h, crash: "rollback", plan: plan, k: k, initial: krkAllAfter(h.want), stdout: krkReceipt(h, false)})
				})
			})
		}
	})

	t.Run("explicit-absent-owner", func(t *testing.T) {
		fx := krkFixture{mode: "start"}
		var plan krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { plan = krkExplicitPlan(w); return plan }, commit(t))
		for k, cp := range plan.cps {
			if cp.Label != "stop" {
				continue
			}
			t.Run(cp.name(), func(t *testing.T) {
				h := krkNewHome(t, ctx, assets, "row")
				krkSeed(t, ctx, h, fx)
				// The committed supervisor is ended as an arrangement by the first containment's verified cleanup; its
				// record stays as it was.
				var owner map[int]string
				krkContained(t, ctx, func(c *gatewaytest.Containment) {
					krkCommit(t, ctx, h)
					owner = krkServingLifetimes(t, ctx, h)
				})
				if t.Failed() {
					return
				}
				if err := krkTakeSample(t, ctx, h.slot).vacant(); err != nil {
					krkNoVerdict(t, "fixture failure: the committed supervisor was not ended: %v", err)
				}
				if running := krkLiveLifetimes(t, owner); len(running) != 0 {
					krkNoVerdict(t, "fixture failure: the committed supervisor's lifetimes %v survived its containment", running)
				}
				krkContained(t, ctx, func(c *gatewaytest.Containment) {
					krkRun(t, ctx, c, krkRow{h: h, crash: "rollback", plan: plan, k: k, initial: krkAllAfter(h.want), stdout: krkReceipt(h, false), owner: owner})
				})
			})
		}
	})

	t.Run("automatic", func(t *testing.T) {
		fx := krkFixture{mode: "start", failStart: true}
		krkQualifyLostReversal(t, ctx, assets)
		var plan krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { plan = krkAutomaticPlan(w); return plan }, nil)
		for k, cp := range plan.cps {
			if krkForwardOpOf(cp.Frame.Op) {
				continue
			}
			t.Run(cp.name(), func(t *testing.T) {
				h := krkNewHome(t, ctx, assets, "row")
				krkSeed(t, ctx, h, fx)
				r := krkRow{h: h, crash: "start", plan: plan, k: k, initial: map[uint64]bool{}, exit: 1, stream: krkStreamAutomatic}
				switch {
				case cp.Label == "start" && cp.Frame.Phase == "prepared":
					r.launches = 1
				case (cp.Label == "start" && cp.Frame.Phase == "intent-durable") || (cp.Label == "reverse-auto" && cp.Frame.Phase == "prepared"):
					// The journal ends with the open start intent and nothing serves: the rerun re-observes for the
					// handshake budget and then launches once, which fails again and reverses.
					r.launches = 1
					r.waitBudget = true
				case cp.Label == "rolled-back" && cp.Frame.Phase == "result-durable":
					r.freshForward = true
					r.launches = 1
				}
				krkContained(t, ctx, func(c *gatewaytest.Containment) { krkRun(t, ctx, c, r) })
			})
		}
	})

	t.Run("inherited", func(t *testing.T) {
		fx := krkFixture{mode: "start"}
		var forward krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { forward = krkForwardPlan(w); return forward }, nil)
		kinds := []struct {
			label, op string
			item      uint64
		}{
			{"stable-1", "install", 1},
			{"launcher-2", "publish", 2},
			{"settings-5", "settings", 5},
			{"marker-10", "marker", 10},
			{"start", "start", 0},
			{"commit", "commit", 0},
		}
		for _, kind := range kinds {
			for _, fwdPhase := range []string{"intent-durable", "effect-done"} {
				for _, comp := range []string{"effect-done", "result-durable"} {
					t.Run(kind.label+"/"+fwdPhase+"/"+comp, func(t *testing.T) {
						h := krkNewHome(t, ctx, assets, "row")
						krkSeed(t, ctx, h, fx)
						fk := forward.index(kind.label, fwdPhase)
						open := forward.cps[fk]
						prefix := forward.events[:open.Durable]
						p := krkPlan{mode: "rollback", events: slices.Clone(prefix)}
						p.step("reverse", 0, "reverse", "reverse")
						result := "skip"
						if fwdPhase == "effect-done" && kind.op != "commit" {
							result = kind.op
						}
						p.resolve(kind.op, kind.item, open.Frame.Seq, kind.label, result)
						startDone := result == "start" || krkHasEv(prefix, krkEv{Action: "done", Op: "start"})
						if startDone {
							p.step("stop", 0, "stop", "stop")
						}
						initial := map[uint64]bool{}
						var effected []uint64
						for _, it := range h.want.items {
							if krkHasEv(prefix, krkEv{Action: "done", Op: krkForwardOp[it.Role], Item: it.ID}) || (it.ID == kind.item && result == kind.op) {
								effected = append(effected, it.ID)
								initial[it.ID] = true
							}
						}
						krkRestores(&p, h.want, effected)
						k := p.index(kind.label, comp)
						krkContained(t, ctx, func(c *gatewaytest.Containment) {
							// The first crash arranges the inherited open intent: a forward --start held at it and
							// killed. The second crash is the row's.
							first := krkStartCrash(t, c, h, "start")
							defer krkClose(t, first)
							krkHoldAt(t, ctx, first, forward, fk)
							if _, err := first.Kill(); err != nil {
								krkNoVerdict(t, "fixture failure: kill the forward run at %s: %v", open.Frame, err)
							}
							r := krkRow{h: h, crash: "rollback", plan: p, k: k, initial: initial, initialLive: startDone, stdout: krkReceipt(h, false)}
							if startDone {
								r.owner = krkServingLifetimes(t, ctx, h)
							}
							krkRun(t, ctx, c, r)
						})
					})
				}
			}
		}
	})

	t.Run("drift", func(t *testing.T) {
		fx := krkFixture{mode: "start"}
		var explicit krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { explicit = krkExplicitPlan(w); return explicit }, commit(t))
		const label, id = "restore-settings-5", uint64(5)
		for _, third := range []string{"conflict", "preserved"} {
			for _, phase := range []string{"prepared", "intent-durable"} {
				t.Run(third+"/"+label+"/"+phase, func(t *testing.T) {
					h := krkNewHome(t, ctx, assets, "row")
					krkSeed(t, ctx, h, fx)
					k := explicit.index(label, phase)
					at := explicit.cps[k]
					p := krkPlan{mode: "rollback", events: slices.Clone(explicit.events[:at.Durable]), cps: slices.Clone(explicit.cps[:k+1])}
					if phase == "intent-durable" {
						p.resolve("restore", id, at.Frame.Seq, label, "superseded")
					}
					p.step("restore", id, label, third)
					krkRestores(&p, h.want, []uint64{1, 2, 3, 4})
					target := h.want.item(id).Target
					var drift []byte
					r := krkRow{h: h, crash: "rollback", plan: p, k: k, initial: krkAllAfter(h.want), initialLive: true, repeat: true}
					r.held = func(t *testing.T, _ krkJournal) {
						cur, err := os.ReadFile(target)
						if err != nil {
							krkNoVerdict(t, "fixture failure: arrangement: %v", err)
						}
						if third == "conflict" {
							drift = []byte("a third image written while the rollback was held; not a settings document\n")
						} else {
							open := bytes.IndexByte(cur, '{')
							drift = slices.Concat(cur[:open+1], []byte(`"thirdImageMember":"written while the rollback was held",`), cur[open+1:])
						}
						if err := os.WriteFile(target, drift, 0o600); err != nil {
							krkNoVerdict(t, "fixture failure: arrangement: %v", err)
						}
					}
					if third == "conflict" {
						r.exit = 1
						r.stdout = krkReceipt(h, true)
						r.stderr = "migration conflict: " + target + "\n"
						r.final = map[uint64]krkWantFile{id: {Kind: "regular", Mode: 0o600, Match: func(got []byte) error {
							if !bytes.Equal(got, drift) {
								return fmt.Errorf("the third image was not kept byte for byte: %q", got)
							}
							return nil
						}}}
					} else {
						r.stdout = krkReceipt(h, false)
						r.stderr = "migration preserved edits: " + target + "\n"
						r.final = map[uint64]krkWantFile{id: {Kind: "regular", Mode: 0o600, Match: func(got []byte) error {
							var before, edited map[string]any
							if err := errors.Join(json.Unmarshal(h.want.item(id).Before.Data, &before), json.Unmarshal(drift, &edited)); err != nil {
								return err
							}
							edited["hooks"] = before["hooks"]
							want, err := json.Marshal(edited, json.Deterministic(true))
							if err != nil {
								return err
							}
							return krkSameJSON(want)(got)
						}}}
					}
					krkContained(t, ctx, func(c *gatewaytest.Containment) {
						krkCommit(t, ctx, h)
						krkRun(t, ctx, c, r)
					})
				})
			}
		}
	})
}

// ---- adoption of a live supervisor and launch for an absent one ------------------------------------------------

func TestMigrationCrashAdoptsLiveOrPending(t *testing.T) {
	ctx := t.Context()
	assets := krkStage(t)
	fx := krkFixture{mode: "start"}
	plan := krkForwardSurvey(t, ctx, assets, fx)
	k := plan.index("start", "effect-done")
	tests := map[string]struct {
		absent bool
		other  bool
	}{
		"success: pre-result: a ready supervisor of the journaled generation is adopted without a second launch":                                       {},
		"success: absent owner: a stale record of the journaled generation is replayed by one launch under that generation after the handshake budget": {absent: true},
		"error: another generation: an authenticated supervisor of the home with another generation is refused and left untouched":                     {other: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := krkNewHome(t, ctx, assets, "row")
			krkSeed(t, ctx, h, fx)
			if tt.other {
				krkAdoptOtherRow(t, ctx, h, plan)
				return
			}
			if !tt.absent {
				krkContained(t, ctx, func(c *gatewaytest.Containment) {
					krkRun(t, ctx, c, krkRow{h: h, crash: "start", plan: plan, k: k, initial: map[uint64]bool{}, stdout: "migration committed: start\n"})
				})
				return
			}
			var pre krkJournal
			var held krkSample
			var heldState map[string]string
			var owner map[int]string
			// The first containment holds the crash at the start effect, kills the child, and its verified cleanup
			// then ends the supervisor the child launched: the owner is absent and its record stays as it was.
			krkContained(t, ctx, func(c *gatewaytest.Containment) {
				child := krkStartCrash(t, c, h, "start")
				defer krkClose(t, child)
				krkHoldAt(t, ctx, child, plan, k)
				pre = krkReadJournal(krkFixtureTB{TB: t}, h.slot, "")
				// The held prefix is the open start: every line of the plan up to the start intent and no start result.
				if diff := gocmp.Diff(plan.keys()[:plan.cps[k].Durable], pre.keys()); diff != "" || pre.keys()[len(pre.keys())-1] != "intent/start/0" {
					t.Fatalf("pre-kill journal at %s is not the open start prefix (-want +got):\n%s", plan.cps[k].Frame, diff)
				}
				held = krkTakeSample(t, ctx, h.slot)
				if err := held.ready(pre.generation()); err != nil {
					t.Fatalf("pre-kill state at %s: %v", plan.cps[k].Frame, err)
				}
				owner = krkLifetimes(t, held.Record)
				// The held snapshot is taken before the kill: the journal, the guardian's record and mirror, and the
				// home's sockets and claims, each with its file identity and both change times. Nothing is exempt.
				heldState = krkStateBefore(t, h.slot, true)
				if _, err := child.Kill(); err != nil {
					krkNoVerdict(t, "fixture failure: kill: %v", err)
				}
			})
			if t.Failed() {
				return
			}
			gen := pre.generation()
			stale := krkTakeSample(t, ctx, h.slot)
			if err := stale.vacant(); err != nil || !bytes.Equal(stale.Record.Raw, held.Record.Raw) {
				krkNoVerdict(t, "fixture failure: the owner is not proven absent with its record untouched: %v; record %q, was %q", err, stale.Record.Raw, held.Record.Raw)
			}
			if running := krkLiveLifetimes(t, owner); len(running) != 0 {
				krkNoVerdict(t, "fixture failure: the owner's lifetimes %v survived its containment", running)
			}
			krkContained(t, ctx, func(c *gatewaytest.Containment) {
				// Immediately before the replay: one journal with its one manifest, and the journal, records and mirrors
				// exactly as they were held, change times included: the owner was eliminated, not scrubbed.
				var names []string
				krkBeforeInvoke(t, func(t testing.TB) { names = krkPublishedJournals(t, h.slot) })
				if !slices.Equal(names, []string{pre.Name}) {
					krkNoVerdict(t, "fixture failure: guard: published journals before the replay %q, want only %q", names, pre.Name)
				}
				// The arrangement must hold still: any change here is autonomous activity or an injected guard defect,
				// never the product's (nothing of the home runs), so it gives no verdict.
				if diff := gocmp.Diff(heldState, krkStateBefore(t, h.slot, true)); diff != "" {
					krkNoVerdict(t, "fixture failure: guard: journal, records or mirrors changed between the hold and the replay (-held +before the replay):\n%s", diff)
				}
				obs, began := krkInvoke(t, ctx, h, "start")
				if *obs.ExitCode != 0 || string(obs.Stdout) != "migration committed: start\n" || len(obs.Stderr) != 0 {
					t.Fatalf("rerun with an absent owner: exit %d stdout %q stderr %q", *obs.ExitCode, obs.Stdout, obs.Stderr)
				}
				if names := krkPublishedJournals(t, h.slot); !slices.Equal(names, []string{pre.Name}) {
					t.Errorf("published journals after the replay %q, want only %q", names, pre.Name)
				}
				post := krkReadJournal(t, h.slot, pre.Name)
				if diff := gocmp.Diff(plan.keys(), post.keys()); diff != "" {
					t.Errorf("journal events differ from the plan (-want +got):\n%s", diff)
				}
				if !bytes.HasPrefix(post.RawEvents, pre.RawEvents) || post.EventsID.Dev != pre.EventsID.Dev || post.EventsID.Ino != pre.EventsID.Ino || !bytes.Equal(post.RawManifest, pre.RawManifest) || post.ManifestID != pre.ManifestID {
					t.Errorf("the replay did not append to the one journal in place under its unchanged manifest")
				}
				if err := krkGenerations(post, plan.events, gen); err != nil {
					t.Errorf("generations after the replay:\n%v", err)
				}
				launches := krkLaunchesBy(krkLaunches(t, h.slot), obs.PID)
				if len(launches) != 1 {
					t.Fatalf("the rerun began %d admitted launch attempts, want exactly one: %+v", len(launches), launches)
				}
				if waited := launches[0].StartedAt.Sub(began); waited < krkLaunchBudgetFloor-time.Millisecond {
					t.Errorf("the rerun launched %s after it began, before the launch handshake budget of at least %s elapsed with nothing to observe", waited, krkLaunchBudgetFloor)
				}
				now := krkTakeSample(t, ctx, h.slot)
				// A lifetime is the pair of pid and start token: a reused pid with another start is a new lifetime.
				if err := now.ready(gen); err != nil || (now.Record.PID == held.Record.PID && now.Before == held.Before) {
					t.Errorf("after the rerun: %v; supervisor %d (%s), the absent one was %d (%s)", err, now.Record.PID, now.Before, held.Record.PID, held.Before)
				}
				hits := h.slot.upstreamHits.Load()
				if err := h.slot.sendUpstreamProbeRequest(ctx); err != nil || h.slot.upstreamHits.Load() != hits+1 {
					t.Errorf("a request through the gateway did not reach the fixture upstream once: %v", err)
				}
			})
		})
	}
}

// krkAdoptOtherRow holds the crash at the open start intent, before any launch, and while held launches a supervisor of
// the same home under a generation the test chose. The rerun must refuse with the generation the journal holds as
// expected and the one the authenticated record holds as observed, and stop, launch and rewrite nothing.
func krkAdoptOtherRow(t *testing.T, ctx context.Context, h *krkHome, plan krkPlan) {
	t.Helper()
	k := plan.index("start", "intent-durable")
	krkContained(t, ctx, func(c *gatewaytest.Containment) {
		child := krkStartCrash(t, c, h, "start")
		defer krkClose(t, child)
		krkHoldAt(t, ctx, child, plan, k)
		pre := krkReadJournal(krkFixtureTB{TB: t}, h.slot, "")
		if diff := gocmp.Diff(plan.keys()[:plan.cps[k].Durable], pre.keys()); diff != "" {
			t.Fatalf("pre-kill journal (-want +got):\n%s", diff)
		}
		expected := pre.generation()
		if expected == "" {
			t.Fatal("pre-kill journal holds no start generation")
		}
		if err := krkTakeSample(t, ctx, h.slot).vacant(); err != nil {
			t.Fatalf("pre-kill state: %v", err)
		}
		// The arrangement, made while the child is held: an independent supervisor of this home under another
		// generation, launched through the stable binary the migration installed, which must be the sandbox's own
		// executable with exactly the bytes of the independently pinned candidate.
		if !strings.HasPrefix(h.slot.stableGo, h.slot.assets.sandboxRoot+string(filepath.Separator)) {
			krkNoVerdict(t, "fixture failure: the stable executable %s is outside the sandbox %s", h.slot.stableGo, h.slot.assets.sandboxRoot)
		}
		if err := krkCheckFile(h.slot.stableGo, h.want.item(1).After); err != nil {
			krkNoVerdict(t, "fixture failure: the stable executable is not the pinned candidate: %v", err)
		}
		other := krkNewGeneration(t)
		if other == expected {
			krkNoVerdict(t, "fixture failure: the other generation %s equals the journaled one", other)
		}
		launcher, err := h.env.StartMigrationCrash(t, gatewaytest.MigrationCrashRequest{Helper: krkSupervisorHelper, Args: []string{h.slot.stableGo, other}, Dir: h.slot.proj, Limit: gatewaytest.ShortRealFixtureTimeout, Containment: c})
		if err != nil {
			krkNoVerdict(t, "fixture failure: start the supervisor launcher: %v", err)
		}
		defer krkClose(t, launcher)
		res, err := launcher.Finish(ctx, gatewaytest.ShortRealFixtureTimeout)
		if err != nil || res.Exit() != 0 || res.StdoutHeld || res.StderrHeld {
			krkNoVerdict(t, "fixture failure: supervisor launcher exit %d held %t/%t, %v\nstderr:\n%s", res.Exit(), res.StdoutHeld, res.StderrHeld, err, res.Stderr)
		}
		var held krkSample
		deadline := time.Now().Add(gatewaytest.ShortRealFixtureTimeout)
		for {
			held = krkTakeSample(t, ctx, h.slot)
			if held.ready(other) == nil {
				break
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				krkNoVerdict(t, "fixture failure: the supervisor of generation %s did not become ready: %s", other, held)
			}
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
		observed := held.Record.Generation
		if held.Record.PID == launcher.PID() || observed == expected {
			krkNoVerdict(t, "fixture failure: the supervisor %d of generation %s is not a separate lifetime of another generation than %s", held.Record.PID, observed, expected)
		}
		owner := krkLifetimes(t, held.Record)
		// An inert foreign claim in the project, planted before the measured boundary: a refusal preserves every
		// attribute of it.
		krkBeforeInvoke(t, func(t testing.TB) {
			rehWriteFile(t, filepath.Join(h.slot.proj, ".claude", "foreign.claim"), []byte("a foreign claim no command of the row owns\n"), 0o600)
		})
		// The stable scope, timed, from before the kill to before the rerun: a change is the arrangement's, never the
		// product's (the child is dead), and gives no verdict.
		scrubbable := krkStateBefore(t, h.slot, true)
		if _, err := child.Kill(); err != nil {
			krkNoVerdict(t, "fixture failure: kill: %v", err)
		}
		if diff := gocmp.Diff(scrubbable, krkStateBefore(t, h.slot, true)); diff != "" {
			krkNoVerdict(t, "fixture failure: guard: records, sockets or journal changed between the hold and the rerun (-held +before rerun):\n%s", diff)
		}

		// The no-rewrite evidence: the whole inventory of the home and the three projects with every change time.
		// Only the slot's log subtree is left out of the content comparison (its attempt log is read on its own
		// below); no record, socket or claim of the idle other supervisor is exempt.
		logs := filepath.Join("home", ".claude", "model-gateway", "logs")
		skip := func(rel string) bool { return rel == logs || strings.HasPrefix(rel, logs+string(filepath.Separator)) }
		timed := func(string) bool { return true }
		var inventory map[string]string
		krkBeforeInvoke(t, func(t testing.TB) { inventory = krkInventoryOf(t, h.slot, timed, skip) })
		obs, _ := krkInvoke(t, ctx, h, "start")
		want := krkOtherRecordRefusal(expected, observed)
		if *obs.ExitCode != 1 || len(obs.Stdout) != 0 || string(obs.Stderr) != want {
			t.Errorf("rerun with another generation's supervisor: exit %d stdout %q, want exit 1 and no output\nstderr (-want +got):\n%s", *obs.ExitCode, obs.Stdout, gocmp.Diff(want, string(obs.Stderr)))
		}
		post := krkReadJournal(t, h.slot, pre.Name)
		if !bytes.Equal(post.RawEvents, pre.RawEvents) || post.EventsID != pre.EventsID || !bytes.Equal(post.RawManifest, pre.RawManifest) || post.ManifestID != pre.ManifestID {
			t.Errorf("the refusal changed the journal")
		}
		if names := krkPublishedJournals(t, h.slot); !slices.Equal(names, []string{pre.Name}) {
			t.Errorf("published journals %q, want only %q", names, pre.Name)
		}
		if diff := gocmp.Diff(scrubbable, krkRecoveryStateTimed(t, h.slot, true)); diff != "" {
			t.Errorf("the refusal rewrote a record, socket or journal file (-before +after):\n%s", diff)
		}
		if diff := gocmp.Diff(inventory, krkInventoryOf(t, h.slot, timed, skip)); diff != "" {
			t.Errorf("the refusal changed the home or a project (-before +after):\n%s", diff)
		}
		if launches := krkLaunchesBy(krkLaunches(t, h.slot), obs.PID); len(launches) != 0 {
			t.Errorf("the refusal began %d admitted launch attempts: %+v", len(launches), launches)
		}
		if diff := gocmp.Diff(owner, krkLiveLifetimes(t, owner)); diff != "" {
			t.Errorf("a lifetime of the other generation's supervisor ended (-before +still running):\n%s", diff)
		}
		now := krkTakeSample(t, ctx, h.slot)
		if err := now.ready(observed); err != nil || now.Record.PID != held.Record.PID || now.Before != held.Before {
			t.Errorf("the other generation's supervisor was stopped or replaced: before %s, now %s (%v)", held, now, err)
		}
	})
}

// ---- torn tail ------------------------------------------------------------------------------------------------------

// krkUnidentifiedHolderRefusal is the complete standard error of a resumed migration refused because a listener that
// gateway ownership cannot identify holds the public port: the observation failed with the fixed cause for an
// unidentified holder, with no line before it.
const krkUnidentifiedHolderRefusal = "model-gateway: migration refused: could not observe the gateway: holder identity could not be established; retry after resolving that cause.\n"

// krkOtherRecordRefusal is the complete standard error of a resumed migration refused because the authenticated
// supervisor record of the home names generation observed instead of the journaled generation expected.
func krkOtherRecordRefusal(expected, observed string) string {
	return "model-gateway: migration refused: the supervisor record names another generation: expected generation " + expected + "; observed generation " + observed + "; the listener was left untouched.\n"
}

// krkPartialResult is the first bytes of the result line that would follow the open intent of cp, constructed in the
// event line's wire format (seq, action, op, item, pre, post, generation) and cut inside a value, without its LF.
func krkPartialResult(j krkJournal, cp krkCheckpoint) []byte {
	if cp.Frame.Item == 0 {
		return fmt.Appendf(nil, `{"seq":%d,"action":"done","op":%q,"item":0,"pre":nu`, cp.Frame.Seq+1, cp.Frame.Op)
	}
	var pre, post string
	for _, it := range j.Manifest.Items {
		if it.ID == cp.Frame.Item && it.Before.SHA256 != nil && it.After.SHA256 != nil {
			pre, post = *it.Before.SHA256, *it.After.SHA256
		}
	}
	return fmt.Appendf(nil, `{"seq":%d,"action":"done","op":%q,"item":%d,"pre":%q,"post":"%s`, cp.Frame.Seq+1, cp.Frame.Op, cp.Frame.Item, pre, post[:len(post)/2])
}

func TestMigrationCrashTornTailRefusal(t *testing.T) {
	ctx := t.Context()
	assets := krkStage(t)
	fx := krkFixture{mode: "keep-stopped"}
	plan := krkForwardSurvey(t, ctx, assets, fx)
	tests := map[string]struct {
		label string
	}{
		"error: a partial result line after an open settings intent is refused before any repair while another listener holds the public port": {label: "settings-5"},
		"error: a partial result line after an open commit intent is refused before any repair while another listener holds the public port":   {label: "commit"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			k := plan.index(tt.label, "intent-durable")
			h := krkNewHome(t, ctx, assets, "row")
			krkSeed(t, ctx, h, fx)
			krkContained(t, ctx, func(c *gatewaytest.Containment) {
				child := krkStartCrash(t, c, h, fx.mode)
				defer krkClose(t, child)
				krkHoldAt(t, ctx, child, plan, k)
				pre := krkReadJournal(t, h.slot, "")
				if diff := gocmp.Diff(plan.keys()[:plan.cps[k].Durable], pre.keys()); diff != "" {
					t.Fatalf("pre-kill journal (-want +got):\n%s", diff)
				}
				// The physical partial write happens while the child is held, so nothing touches the home after the
				// kill: the first bytes of the next result line, without its LF, appended and made durable.
				partial := krkPartialResult(pre, plan.cps[k])
				eventsPath := filepath.Join(pre.Dir, "events.jsonl")
				f, err := os.OpenFile(eventsPath, os.O_WRONLY|os.O_APPEND, 0)
				if err != nil {
					krkNoVerdict(t, "fixture failure: arrangement: %v", err)
				}
				_, werr := f.Write(partial)
				if err := errors.Join(werr, f.Sync(), f.Close()); err != nil {
					krkNoVerdict(t, "fixture failure: arrangement: %v", err)
				}
				raw := slices.Concat(pre.RawEvents, partial)
				if st, err := migrate.InspectJournal(pre.RawManifest, raw); err != nil || !st.Torn || st.ValidBytes != len(pre.RawEvents) {
					krkNoVerdict(t, "fixture failure: the partial write is not a torn tail at %d bytes: %+v %v", len(pre.RawEvents), st, err)
				}
				if _, err := child.Kill(); err != nil {
					krkNoVerdict(t, "fixture failure: kill: %v", err)
				}
				holder := krkOccupy(t, ctx, h.slot)
				if err := holder(); err != nil {
					krkNoVerdict(t, "fixture failure: the holder is not calibrated as this test's own listener: %v", err)
				}
				// Nothing of the home runs, so every entry is stable and its change times are compared too.
				all := func(string) bool { return true }
				none := func(string) bool { return false }
				var before map[string]string
				krkBeforeInvoke(t, func(t testing.TB) { before = krkInventoryOf(t, h.slot, all, none) })
				obs, _ := krkInvoke(t, ctx, h, fx.mode)
				if *obs.ExitCode != 1 || len(obs.Stdout) != 0 || string(obs.Stderr) != krkUnidentifiedHolderRefusal {
					t.Errorf("rerun over a torn tail: exit %d stdout %q, want exit 1 and no output\nstderr (-want +got):\n%s", *obs.ExitCode, obs.Stdout, gocmp.Diff(krkUnidentifiedHolderRefusal, string(obs.Stderr)))
				}
				if diff := gocmp.Diff(before, krkInventoryOf(t, h.slot, all, none)); diff != "" {
					t.Errorf("the refusal changed the home or a project (-before +after):\n%s", diff)
				}
				if got, err := os.ReadFile(eventsPath); err != nil || !bytes.Equal(got, raw) {
					t.Errorf("events.jsonl after the refusal = %q, %v; want the raw bytes with the partial line", got, err)
				}
				if err := holder(); err != nil {
					t.Error(err)
				}
			})
		})
	}
}

// ---- required rows of the closing round -----------------------------------------------------------------------

// krkStopMarkerMissing is the complete standard error of a refusal whose end-state proof finds the keep-stopped
// marker missing.
func krkStopMarkerMissing(path string) string {
	return "model-gateway: migration refused: stop marker " + path + ": expected the intended image; observed absent.\n"
}

// TestMigrationCrashCommitReproof holds a keep-stopped commit after its proof and before its result, removes the stop
// marker the proof relied on while the child is held, and requires the rerun to prove the end state again instead of
// trusting the earlier view: it refuses with the marker missing and appends nothing.
func TestMigrationCrashCommitReproof(t *testing.T) {
	ctx := t.Context()
	assets := krkStage(t)
	fx := krkFixture{mode: "keep-stopped"}
	plan := krkForwardSurvey(t, ctx, assets, fx)
	tests := map[string]struct {
		phase string
	}{
		"error: a stop marker removed after the commit proof is proved again on the rerun and refused": {phase: "effect-done"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			k := plan.index("commit", tt.phase)
			h := krkNewHome(t, ctx, assets, "row")
			krkSeed(t, ctx, h, fx)
			marker := h.want.item(10).Target
			krkContained(t, ctx, func(c *gatewaytest.Containment) {
				child := krkStartCrash(t, c, h, fx.mode)
				defer krkClose(t, child)
				krkHoldAt(t, ctx, child, plan, k)
				pre := krkReadJournal(t, h.slot, "")
				if diff := gocmp.Diff(plan.keys()[:plan.cps[k].Durable], pre.keys()); diff != "" {
					t.Fatalf("pre-kill journal (-want +got):\n%s", diff)
				}
				if err := krkCheckFile(marker, h.want.item(10).After); err != nil {
					t.Fatalf("pre-kill state: the proved marker: %v", err)
				}
				// The evidence changes while the child is held, so nothing touches the home after the kill.
				if err := os.Remove(marker); err != nil {
					krkNoVerdict(t, "fixture failure: arrangement: %v", err)
				}
				if _, err := child.Kill(); err != nil {
					krkNoVerdict(t, "fixture failure: kill: %v", err)
				}
				all := func(string) bool { return true }
				none := func(string) bool { return false }
				var before map[string]string
				krkBeforeInvoke(t, func(t testing.TB) { before = krkInventoryOf(t, h.slot, all, none) })
				obs, _ := krkInvoke(t, ctx, h, fx.mode)
				want := krkStopMarkerMissing(marker)
				if *obs.ExitCode != 1 || len(obs.Stdout) != 0 || string(obs.Stderr) != want {
					t.Errorf("rerun after the marker was removed: exit %d stdout %q, want exit 1 and no output\nstderr (-want +got):\n%s", *obs.ExitCode, obs.Stdout, gocmp.Diff(want, string(obs.Stderr)))
				}
				if diff := gocmp.Diff(before, krkInventoryOf(t, h.slot, all, none)); diff != "" {
					t.Errorf("the refusal changed the home or a project (-before +after):\n%s", diff)
				}
			})
		})
	}
}

// krkLostPlan is the second command of a start that was healthy and then lost: the forward lines up to the durable
// start result, then the automatic reversal, the stop of the lost generation, the restores and the terminal pair. Its
// checkpoints are the second command's only.
func krkLostPlan(w krkWant, forward krkPlan) krkPlan {
	at := forward.cps[forward.index("start", "result-durable")]
	p := krkPlan{mode: "start", events: slices.Clone(forward.events[:at.Durable])}
	p.step("reverse-auto", 0, "reverse-auto", "reverse-auto")
	p.step("stop", 0, "stop", "stop")
	krkRestores(&p, w, krkAllItems(w))
	return p
}

// krkLoseOwner arranges a start that was healthy and then lost: a forward --start held at its durable start result,
// proven ready and killed; the first containment's verified cleanup then ends the exact owner. It returns the owner's
// lifetimes.
func krkLoseOwner(t *testing.T, ctx context.Context, h *krkHome, forward krkPlan) map[int]string {
	t.Helper()
	k := forward.index("start", "result-durable")
	var owner map[int]string
	krkContained(t, ctx, func(c *gatewaytest.Containment) {
		child := krkStartCrash(t, c, h, "start")
		defer krkClose(t, child)
		// The first forward crash is arrangement: its hold, its journal read and its readiness give no verdict.
		krkHoldArrangement(t, ctx, child, forward, k)
		pre := krkReadJournal(krkFixtureTB{TB: t}, h.slot, "")
		s := krkTakeSample(t, ctx, h.slot)
		if err := s.ready(pre.generation()); err != nil {
			krkNoVerdict(t, "fixture failure: the start was not healthy at %s: %v", forward.cps[k].Frame, err)
		}
		owner = krkLifetimes(t, s.Record)
		if _, err := child.Kill(); err != nil {
			krkNoVerdict(t, "fixture failure: kill: %v", err)
		}
	})
	if t.Failed() {
		t.FailNow()
	}
	if err := krkTakeSample(t, ctx, h.slot).vacant(); err != nil {
		krkNoVerdict(t, "fixture failure: the healthy owner was not ended: %v", err)
	}
	if running := krkLiveLifetimes(t, owner); len(running) != 0 {
		krkNoVerdict(t, "fixture failure: the owner's lifetimes %v survived", running)
	}
	return owner
}

// TestRollbackCrashRequiredCheckpoints holds the reversal kinds the failed-launch family cannot reach: an automatic
// reversal of a start that was healthy and then lost, a third image planted before the rollback starts (a conflict and
// a preserved merge at their decision and their durable result), the linked settings through an explicit rollback, a
// prior stable binary restored from a keep-stopped seed, and the stop of an authenticated supervisor that is still
// pending behind the worker start fence the harness holds.
func TestRollbackCrashRequiredCheckpoints(t *testing.T) {
	ctx := t.Context()
	assets := krkStage(t)

	t.Run("automatic-lost", func(t *testing.T) {
		fx := krkFixture{mode: "start"}
		forward := krkForwardSurvey(t, ctx, assets, fx)
		var lost krkPlan
		for _, label := range []string{"reverse-auto", "stop"} {
			for _, phase := range []string{"prepared", "intent-durable", "effect-done", "result-durable"} {
				t.Run(label+"/"+phase, func(t *testing.T) {
					h := krkNewHome(t, ctx, assets, "row")
					krkSeed(t, ctx, h, fx)
					lost = krkLostPlan(h.want, forward)
					owner := krkLoseOwner(t, ctx, h, forward)
					k := lost.index(label, phase)
					krkContained(t, ctx, func(c *gatewaytest.Containment) {
						krkRun(t, ctx, c, krkRow{h: h, crash: "start", plan: lost, k: k, initial: krkAllAfter(h.want), exit: 1, stream: krkStreamAutomatic, owner: owner})
					})
				})
			}
		}
	})

	t.Run("planted", func(t *testing.T) {
		fx := krkFixture{mode: "start"}
		var explicit krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { explicit = krkExplicitPlan(w); return explicit }, func(h *krkHome) { krkCommit(t, ctx, h) })
		const label, id = "restore-settings-5", uint64(5)
		for _, third := range []string{"conflict", "preserved"} {
			for _, phase := range []string{"effect-done", "result-durable"} {
				t.Run(third+"/"+label+"/"+phase, func(t *testing.T) {
					h := krkNewHome(t, ctx, assets, "row")
					krkSeed(t, ctx, h, fx)
					target := h.want.item(id).Target
					// The plan of the planted run: item 5's restore ends as the third image's decision.
					p := krkPlan{mode: "rollback", events: slices.Clone(krkForwardPlan(h.want).events)}
					p.step("reverse", 0, "reverse", "reverse")
					p.step("stop", 0, "stop", "stop")
					for _, rid := range slices.Backward(krkAllItems(h.want)) {
						result := "restore"
						if rid == id {
							result = third
						}
						p.step("restore", rid, "restore-"+h.want.item(rid).label(), result)
					}
					p.step("rolled-back", 0, "rolled-back", "rolled-back")
					k := p.index(label, phase)
					var drift []byte
					r := krkRow{h: h, crash: "rollback", plan: p, k: k, initial: krkAllAfter(h.want), initialLive: true, repeat: true, restoreKind: map[uint64]string{id: third}}
					krkContained(t, ctx, func(c *gatewaytest.Containment) {
						krkCommit(t, ctx, h)
						r.owner = krkServingLifetimes(t, ctx, h)
						// The third image is planted before the rollback's observer starts, so the first plan of the
						// target is already the decision the row holds.
						cur, err := os.ReadFile(target)
						if err != nil {
							krkNoVerdict(t, "fixture failure: arrangement: %v", err)
						}
						if third == "conflict" {
							drift = []byte("a third image planted before the rollback; not a settings document\n")
						} else {
							open := bytes.IndexByte(cur, '{')
							drift = slices.Concat(cur[:open+1], []byte(`"thirdImageMember":"planted before the rollback",`), cur[open+1:])
						}
						if err := os.WriteFile(target, drift, 0o600); err != nil {
							krkNoVerdict(t, "fixture failure: arrangement: %v", err)
						}
						full, err := krkStatFull(target)
						if err != nil {
							krkNoVerdict(t, "fixture failure: arrangement: %v", err)
						}
						r.plant = &krkPlant{ID: id, Data: slices.Clone(drift), Perm: 0o600, Full: full}
						merged := func(got []byte) error {
							var before, edited map[string]any
							if err := errors.Join(json.Unmarshal(h.want.item(id).Before.Data, &before), json.Unmarshal(drift, &edited)); err != nil {
								return err
							}
							edited["hooks"] = before["hooks"]
							want, err := json.Marshal(edited, json.Deterministic(true))
							if err != nil {
								return err
							}
							return krkSameJSON(want)(got)
						}
						keep := func(got []byte) error {
							if !bytes.Equal(got, drift) {
								return fmt.Errorf("the third image was not kept byte for byte: %q", got)
							}
							return nil
						}
						if third == "conflict" {
							r.exit, r.stdout, r.stderr = 1, krkReceipt(h, true), "migration conflict: "+target+"\n"
							r.final = map[uint64]krkWantFile{id: {Kind: "regular", Mode: 0o600, Match: keep}}
						} else {
							r.stdout, r.stderr = krkReceipt(h, false), "migration preserved edits: "+target+"\n"
							r.final = map[uint64]krkWantFile{id: {Kind: "regular", Mode: 0o600, Match: merged}}
							r.restoreOutput = map[uint64]func([]byte) error{id: merged}
						}
						// The planted image is the item's image at the kill until a merge writes its output.
						r.planted = map[uint64]krkWantFile{id: {Kind: "regular", Mode: 0o600, Match: keep}}
						krkRun(t, ctx, c, r)
					})
				})
			}
		}
	})

	t.Run("explicit-linked", func(t *testing.T) {
		fx := krkFixture{mode: "start", linked: true}
		var plan krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { plan = krkExplicitPlan(w); return plan }, func(h *krkHome) { krkCommit(t, ctx, h) })
		for k, cp := range plan.cps {
			if cp.Label != "restore-settings-9" && cp.Label != "restore-settings-8" {
				continue
			}
			t.Run(cp.name(), func(t *testing.T) {
				h := krkNewHome(t, ctx, assets, "row")
				krkSeed(t, ctx, h, fx)
				krkContained(t, ctx, func(c *gatewaytest.Containment) {
					krkCommit(t, ctx, h)
					krkRun(t, ctx, c, krkRow{h: h, crash: "rollback", plan: plan, k: k, initial: krkAllAfter(h.want), initialLive: true, stdout: krkReceipt(h, false), owner: krkServingLifetimes(t, ctx, h)})
				})
			})
		}
	})

	t.Run("explicit-symlink-target", func(t *testing.T) {
		fx := krkFixture{mode: "start", symlink: true}
		var plan krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { plan = krkExplicitPlan(w); return plan }, func(h *krkHome) { krkCommit(t, ctx, h) })
		k := plan.index("restore-settings-8", "intent-durable")
		t.Run(plan.cps[k].name(), func(t *testing.T) {
			h := krkNewHome(t, ctx, assets, "row")
			krkSeed(t, ctx, h, fx)
			krkContained(t, ctx, func(c *gatewaytest.Containment) {
				krkCommit(t, ctx, h)
				if err := krkCheckLinkEntry(h.want); err != nil {
					t.Fatalf("after the initial commit: %v", err)
				}
				krkRun(t, ctx, c, krkRow{h: h, crash: "rollback", plan: plan, k: k, initial: krkAllAfter(h.want), initialLive: true, stdout: krkReceipt(h, false), owner: krkServingLifetimes(t, ctx, h)})
			})
		})
	})

	t.Run("explicit-keep-stopped-prior-binary", func(t *testing.T) {
		fx := krkFixture{mode: "keep-stopped", priorBinary: true}
		// The survey commits only: it qualifies the prior binary's backup and the installed candidate, and leaves the
		// restored mode to the rows, which follow the fixture's explicit plan.
		var plan krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { plan = krkExplicitPlan(w); return krkForwardPlan(w) }, nil)
		for k, cp := range plan.cps {
			if cp.Label != "restore-stable-1" {
				continue
			}
			t.Run(cp.name(), func(t *testing.T) {
				h := krkNewHome(t, ctx, assets, "row")
				krkSeed(t, ctx, h, fx)
				krkContained(t, ctx, func(c *gatewaytest.Containment) {
					krkCommit(t, ctx, h)
					krkRun(t, ctx, c, krkRow{h: h, crash: "rollback", plan: plan, k: k, initial: krkAllAfter(h.want), stdout: krkReceipt(h, false)})
				})
			})
		}
	})

	t.Run("explicit-pending-owner", func(t *testing.T) {
		fx := krkFixture{mode: "start"}
		var plan krkPlan
		krkSurvey(t, ctx, assets, fx, func(w krkWant) krkPlan { plan = krkExplicitPlan(w); return plan }, func(h *krkHome) { krkCommit(t, ctx, h) })
		for k, cp := range plan.cps {
			if cp.Label != "stop" {
				continue
			}
			t.Run(cp.name(), func(t *testing.T) {
				h := krkNewHome(t, ctx, assets, "row")
				krkSeed(t, ctx, h, fx)
				// The committed owner's ready census is captured inside its containment, whose end then ends it.
				var gen string
				var original map[int]string
				krkContained(t, ctx, func(*gatewaytest.Containment) {
					krkCommit(t, ctx, h)
					gen = krkReadJournal(t, h.slot, "").generation()
					original = krkServingLifetimes(t, ctx, h)
				})
				if t.Failed() {
					return
				}
				if err := krkTakeSample(t, ctx, h.slot).vacant(); err != nil {
					krkNoVerdict(t, "fixture failure: the committed supervisor was not ended: %v", err)
				}
				krkContained(t, ctx, func(c *gatewaytest.Containment) {
					// The fence's teardown is owned by this callback from its acquisition, before the launcher starts.
					fence := krkHoldFence(t, ctx, c, h)
					defer fence.done(t)
					owner := krkLaunchPending(t, ctx, c, h, gen, original, fence)
					krkRun(t, ctx, c, krkRow{h: h, crash: "rollback", plan: plan, k: k, initial: krkAllAfter(h.want), initialLive: true, pending: true, stdout: krkReceipt(h, false), owner: owner})
				})
			})
		}
	})
}

// krkLaunchPending launches a supervisor of generation gen through the stable binary, inside the active containment c,
// while the caller holds the home's worker start fence (krkHoldFence): the supervisor publishes and authenticates its
// record and serves the public port, but its worker waits on the fence, so its answer is the relay's retryable 503.
// Every lifetime of original, the home's earlier owner, must be gone before the launch, and the pending guardian must
// be none of them. It returns the pending owner's lifetimes and records them in fence, so that the fence's teardown
// proves exactly that owner gone.
func krkLaunchPending(t *testing.T, ctx context.Context, c *gatewaytest.Containment, h *krkHome, gen string, original map[int]string, fence *krkFence) map[int]string {
	t.Helper()
	if live := krkLiveLifetimes(t, original); len(live) != 0 {
		krkNoVerdict(t, "fixture failure: the original owner's lifetimes %v still run before its replacement is launched", live)
	}
	if err := krkCheckFile(h.slot.stableGo, h.want.item(1).After); err != nil {
		krkNoVerdict(t, "fixture failure: the stable executable is not the pinned candidate: %v", err)
	}
	launcher, err := h.env.StartMigrationCrash(t, gatewaytest.MigrationCrashRequest{Helper: krkSupervisorHelper, Args: []string{h.slot.stableGo, gen}, Dir: h.slot.proj, Limit: gatewaytest.ShortRealFixtureTimeout, Containment: c})
	if err != nil {
		krkNoVerdict(t, "fixture failure: start the supervisor launcher: %v", err)
	}
	defer krkClose(t, launcher)
	if res, err := launcher.Finish(ctx, gatewaytest.ShortRealFixtureTimeout); err != nil || res.Exit() != 0 || res.StdoutHeld || res.StderrHeld {
		krkNoVerdict(t, "fixture failure: supervisor launcher exit %d, %v\nstderr:\n%s", res.Exit(), err, res.Stderr)
	}
	deadline := time.Now().Add(gatewaytest.ShortRealFixtureTimeout)
	for {
		s := krkTakeSampleWithin(t, ctx, h.slot, krkPendingBound)
		if s.pending(gen) == nil {
			if err := krkReplacementVerdict(krkKernelProc{}, original, s.Holder); err != nil {
				krkNoVerdict(t, "%v", err)
			}
			fence.owner = krkLifetimes(t, s.Record)
			return fence.owner
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			krkNoVerdict(t, "fixture failure: no authenticated pending supervisor of %s: %s", gen, s)
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// krkCheckManifest requires the journal's manifest to hold exactly the items the seed must yield, in order: ids,
// roles, entry paths, physical targets, literal links, no aliases, the before images the fixture wrote with their
// modes, the after images by kind and mode with the exact digest where the fixture knows the bytes, the link topology,
// the end state and the physical project. It also inspects the staged blobs: before/<id> exists exactly for a regular
// before image and after/<id> exactly for a regular after image, each holding the manifest's digest. Outside a survey
// every blob is opened without following a link and must be a private regular file of mode 0600 (the prior stable
// binary's before blob is a hard link to the seeded binary and keeps its seed mode and identity), and its bytes must
// satisfy the fixture's own rule for that image: the exact bytes the fixture wrote or knows, the settings hook rule, the
// publisher's breadcrumb document or the new marker rule. A survey leaves those staged modes and semantics to the
// entered rows, which score them.
func krkCheckManifest(t testing.TB, j krkJournal, w krkWant, survey bool) {
	t.Helper()
	type image struct {
		Kind   string
		Mode   fs.FileMode
		Digest string
	}
	type row struct {
		ID                 uint64
		Role, Path, Target string
		Link               string
		Aliases            int
		Before, After      image
		Linked             bool
	}
	img := func(m krkImage, exact bool) image {
		out := image{Kind: m.Kind, Mode: fs.FileMode(m.Mode)}
		if m.SHA256 != nil && exact {
			out.Digest = *m.SHA256
		}
		return out
	}
	wimg := func(f krkWantFile) image {
		if f.Kind == "absent" {
			return image{Kind: f.Kind}
		}
		return image{Kind: f.Kind, Mode: f.Mode, Digest: f.Digest}
	}
	var got, want []row
	var groups []uint64
	for i, it := range j.Manifest.Items {
		exactAfter := i < len(w.items) && w.items[i].After.Digest != ""
		got = append(got, row{ID: it.ID, Role: it.Role, Path: it.Path, Target: it.Target, Link: krkGenText(it.Link), Aliases: len(it.Aliases), Before: img(it.Before, true), After: img(it.After, exactAfter), Linked: it.LinkGroup != 0})
		if it.LinkGroup != 0 {
			groups = append(groups, it.LinkGroup)
		}
	}
	for _, it := range w.items {
		// The registered projects' hard-linked files are items 8 (the leader) and 9 (its follower) in path order.
		linked := w.fx.linked && (it.ID == 8 || it.ID == 9)
		want = append(want, row{ID: it.ID, Role: it.Role, Path: it.Path, Target: it.Target, Link: krkGenText(it.Link), Before: wimg(it.Before), After: wimg(it.After), Linked: linked})
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Fatalf("journal %s manifest items differ from what the seed must yield (-want +got):\n%s", j.Name, diff)
	}
	if len(groups) != 0 && (len(groups) != 2 || groups[0] != groups[1]) {
		t.Fatalf("journal %s link groups %v, want the leader and its follower in one group", j.Name, groups)
	}
	if j.Manifest.EndState != w.fx.mode || j.Manifest.ProjectDir != w.projectDir {
		t.Fatalf("journal %s end state %q project %q, want %q and %q", j.Name, j.Manifest.EndState, j.Manifest.ProjectDir, w.fx.mode, w.projectDir)
	}
	for _, side := range []string{"before", "after"} {
		wantNames := map[string]string{}
		for _, it := range j.Manifest.Items {
			m := it.Before
			if side == "after" {
				m = it.After
			}
			if m.Kind == "regular" && m.SHA256 != nil {
				wantNames[strconv.FormatUint(it.ID, 10)] = *m.SHA256
			}
		}
		entries, err := os.ReadDir(filepath.Join(j.Dir, side))
		if err != nil && (!errors.Is(err, fs.ErrNotExist) || len(wantNames) != 0) {
			t.Fatalf("journal %s %s blobs: %v", j.Name, side, err)
		}
		gotNames := map[string]string{}
		for _, e := range entries {
			path := filepath.Join(j.Dir, side, e.Name())
			id, _ := strconv.ParseUint(e.Name(), 10, 64)
			it := w.item(id)
			if survey || it.ID == 0 {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("journal %s blob %s/%s: %v", j.Name, side, e.Name(), err)
				}
				gotNames[e.Name()] = krkDigest(data)
				continue
			}
			wantFile, perm := it.After, fs.FileMode(0o600)
			if side == "before" {
				wantFile = it.Before
				if it.Backup != nil {
					perm = it.Before.Mode
				}
			}
			blob, err := krkOpenPrivate(path, perm)
			if err != nil {
				t.Fatalf("journal %s staged blob of %s: %v", j.Name, it.label(), err)
			}
			gotNames[e.Name()] = krkDigest(blob.Data)
			if side == "before" && it.Backup != nil && (blob.ID.Dev != it.Backup.Dev || blob.ID.Ino != it.Backup.Ino) {
				t.Fatalf("journal %s before blob of %s is %+v, want a hard link to the prior binary %+v", j.Name, it.label(), blob.ID, *it.Backup)
			}
			if wantFile.Digest != "" && krkDigest(blob.Data) != wantFile.Digest {
				t.Fatalf("journal %s staged %s blob of %s holds digest %.12s, want the fixture's exact image %.12s", j.Name, side, it.label(), krkDigest(blob.Data), wantFile.Digest)
			}
			if wantFile.Match != nil {
				if err := wantFile.Match(blob.Data); err != nil {
					t.Fatalf("journal %s staged %s blob of %s does not satisfy the fixture's rule: %v", j.Name, side, it.label(), err)
				}
			}
		}
		if diff := gocmp.Diff(wantNames, gotNames); diff != "" {
			t.Fatalf("journal %s %s blobs differ from the manifest's regular images (-want +got):\n%s", j.Name, side, diff)
		}
	}
	for _, it := range w.items {
		if it.Backup == nil {
			continue
		}
		id, err := krkStatID(filepath.Join(j.Dir, "before", strconv.FormatUint(it.ID, 10)))
		if err != nil || id.Dev != it.Backup.Dev || id.Ino != it.Backup.Ino {
			t.Fatalf("journal %s before blob of %s is %+v (%v), want a hard link to the prior binary %+v", j.Name, it.label(), id, err, *it.Backup)
		}
	}
}

// krkSurveyFile is what a survey requires of an item's end image. An after image the product formats within a rule
// (settings, a new breadcrumb, a new marker) is required by kind, mode and the digest the manifest itself names, so
// that a survey stays neutral to the semantics the entered rows score; every image the fixture knows byte for byte is
// required exactly.
func krkSurveyFile(it krkWantItem, j krkJournal, rolledBack bool) krkWantFile {
	if rolledBack {
		return it.Before
	}
	if it.After.Match == nil || it.After.Digest != "" {
		return it.After
	}
	want := krkWantFile{Kind: it.After.Kind, Mode: it.After.Mode}
	for _, m := range j.Manifest.Items {
		if m.ID == it.ID && m.After.SHA256 != nil {
			want.Digest = *m.After.SHA256
		}
	}
	return want
}

// krkSymlinkTarget is the literal link text of the symlinked registered settings entry, relative to its directory.
const krkSymlinkTarget = "symlink-target.json"

// krkCheckLinkEntry requires the symlinked settings entry to be the very link the seed made: a symbolic link with the
// seeded identity and link text.
func krkCheckLinkEntry(w krkWant) error {
	if w.linkEntry == "" {
		return nil
	}
	info, err := os.Lstat(w.linkEntry)
	if err != nil || info.Mode()&fs.ModeSymlink == 0 {
		return fmt.Errorf("the settings entry %s is no longer a symbolic link: %v %s", w.linkEntry, info, krkErrText(err))
	}
	text, err := os.Readlink(w.linkEntry)
	if err != nil || text != krkSymlinkTarget {
		return fmt.Errorf("the settings entry %s links to %q (%s), want %q", w.linkEntry, text, krkErrText(err), krkSymlinkTarget)
	}
	if id, err := krkStatFull(w.linkEntry); err != nil || id != w.linkSeed {
		return fmt.Errorf("the settings entry link %s was replaced or touched: %+v (%s), seeded %+v", w.linkEntry, id, krkErrText(err), w.linkSeed)
	}
	return nil
}

// krkQualifyLostReversal qualifies the automatic family structurally, in a home of its own: a start that was healthy
// and then lost (krkLoseOwner) is run again, and that second --start must report exactly the checkpoints of a
// reversal up to reverse-auto/prepared, where it is aborted. No stream is compared, so the family's qualification does
// not depend on the cause and replay lines its rows score. A body that does not reverse a lost start (it commits
// instead) leaves the whole family without a verdict.
func krkQualifyLostReversal(t *testing.T, ctx context.Context, assets *rehStageAssets) {
	t.Helper()
	h := krkNewHome(t, ctx, assets, "qualify-lost")
	krkSeed(t, ctx, h, krkFixture{mode: "start"})
	forward := krkForwardPlan(h.want)
	krkLoseOwner(t, ctx, h, forward)
	lost := krkLostPlan(h.want, forward)
	k := lost.index("reverse-auto", "prepared")
	krkContained(t, ctx, func(c *gatewaytest.Containment) {
		child := krkStartCrash(t, c, h, "start")
		defer krkClose(t, child)
		for i := 0; i <= k; i++ {
			f, err := child.Next(ctx, krkFrameWait)
			if err != nil || f != lost.cps[i].Frame {
				res, abortErr := child.Abort()
				krkNoVerdict(t, "fixture failure: the automatic family is not qualified: after a verified loss the second --start reported %s (%v) at %d, want %s; abort %v; frames %v", f, err, i, lost.cps[i].Frame, abortErr, res.Frames)
			}
			if i < k {
				if err := child.Ack(); err != nil {
					krkNoVerdict(t, "fixture failure: acknowledge %s: %v", f, err)
				}
			}
		}
		if _, err := child.Abort(); err != nil {
			krkNoVerdict(t, "fixture failure: end the qualifying run at %s: %v", lost.cps[k].Frame, err)
		}
	})
}

// krkHoldAt acknowledges frames until checkpoint k of p and holds it. Every frame must equal the plan's checkpoint at
// its position: a missing, extra or reordered checkpoint fails the row with both. End of file, exit or the deadline
// before the frame is a fixture failure, never a crash row.
func krkHoldAt(t *testing.T, ctx context.Context, child *gatewaytest.MigrationCrashChild, p krkPlan, k int) {
	t.Helper()
	krkHoldSeeing(t, ctx, child, p, k, nil)
}

// krkHoldSeeing is krkHoldAt with seen called at every checkpoint i it receives, before that checkpoint is
// acknowledged, so that a row can observe the home while the child waits there.
func krkHoldSeeing(t *testing.T, ctx context.Context, child *gatewaytest.MigrationCrashChild, p krkPlan, k int, seen func(i int)) {
	t.Helper()
	krkHoldRouted(t, ctx, child, p, k, seen, false, krkFrameWait, krkReapBound)
}

// krkHoldArrangement holds the checkpoint of an arrangement's own crash child: a mismatch, an early completion or a
// missing frame there gives no verdict.
func krkHoldArrangement(t *testing.T, ctx context.Context, child *gatewaytest.MigrationCrashChild, p krkPlan, k int) {
	t.Helper()
	krkHoldRouted(t, ctx, child, p, k, nil, true, krkFrameWait, krkReapBound)
}

// krkSidecars opens every restore sidecar of sequence seq in the journal dir without following a link, each a
// private regular file of mode 0600, with its bytes and the identity of the opened file. Every file of that sequence
// is kept, an unexpected one included.
func krkSidecars(dir string, seq uint64) (map[string]krkOpened, error) {
	entries, err := os.ReadDir(filepath.Join(dir, "restore"))
	if err != nil {
		return nil, err
	}
	prefix := strconv.FormatUint(seq, 10) + "."
	out := make(map[string]krkOpened)
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), prefix) {
			continue
		}
		opened, err := krkOpenPrivate(filepath.Join(dir, "restore", e.Name()), 0o600)
		if err != nil {
			return nil, err
		}
		out[e.Name()] = opened
	}
	return out, nil
}

// krkPlant is a third image planted at an item's target before the rollback started: its bytes, its mode and the
// identity of the file as planted.
type krkPlant struct {
	ID   uint64
	Data []byte
	Perm fs.FileMode
	Full krkFullID
}

// krkCheckHeldImages proves the held checkpoint's durable side effects beyond the item images. A protected destination
// keeps its seeded identity, the symlinked settings entry keeps its link, and the linked leader and follower share one
// file exactly when both hold the same image. A restore's prepared and intent checkpoints, and a planted decision's
// effect, hold exactly the sidecars of its plan kind, as a set: the plan alone for a restore of absence and for a
// no-write conflict, the plan and its payload for an exact restore of a regular image and for a preserved merge. Each
// sidecar is a private regular file; the plan names exactly the kind, the held pre-effect image as input, the before
// image (an exact restore) or the decided image as output, the physical target and the literal link; the payload holds
// exactly the before image's bytes, or a merge that satisfies the fixture's rule and the plan's digest. Sidecars that
// existed at the restore's prepared checkpoint are the same files at the hold. A planted decision's durable result
// names the planted image and the verified output, and a conflict never rewrites the planted file.
func krkCheckHeldImages(t *testing.T, r krkRow, pre krkJournal, state map[uint64]bool, prepared map[string]krkOpened) {
	t.Helper()
	w, at := r.h.want, r.plan.cps[r.k]
	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("pre-kill state at %s: %s", at.Frame, fmt.Sprintf(format, args...))
	}
	for _, it := range w.items {
		if it.Protected {
			if now, err := krkStatFull(it.Target); err != nil || now != it.Seed {
				fail("the protected %s was rewritten: %+v (%v), seeded %+v", it.label(), now, err, it.Seed)
			}
		}
	}
	if err := krkCheckLinkEntry(w); err != nil {
		fail("%v", err)
	}
	if w.fx.linked {
		a, errA := krkStatID(r.h.slot.reg1Local)
		b, errB := krkStatID(r.h.slot.reg2Shared)
		if err := errors.Join(errA, errB); err != nil {
			fail("linked settings: %v", err)
		}
		if err := krkHeldTopology(state[8], state[9], a, b); err != nil {
			fail("%v", err)
		}
	}
	if at.Frame.Op != "restore" {
		return
	}
	it := w.item(at.Frame.Item)
	kind := r.restoreKind[it.ID]
	if kind == "" {
		kind = "exact"
	}
	plant := r.plant
	if plant != nil && plant.ID != it.ID {
		plant = nil
	}
	if plant != nil {
		if kind == "conflict" {
			if now, err := krkStatFull(it.Target); err != nil || now != plant.Full {
				fail("the conflict rewrote the planted %s: %+v (%v), planted %+v", it.label(), now, err, plant.Full)
			}
		}
		if at.Frame.Phase == "result-durable" {
			// The sidecars may be retired after the result: the durable result line itself carries the decision.
			out := krkDigest(plant.Data)
			if kind == "preserved" {
				data, err := os.ReadFile(it.Target)
				if err != nil {
					fail("planted %s: %v", it.label(), err)
				}
				if err := r.restoreOutput[it.ID](data); err != nil {
					fail("the preserved output of %s: %v", it.label(), err)
				}
				out = krkDigest(data)
			}
			if len(pre.Events) == 0 {
				fail("no durable result")
			}
			if err := krkPlantedResult(pre.Events[len(pre.Events)-1], kind, it.ID, at.Frame.Seq+1, krkDigest(plant.Data), out); err != nil {
				fail("%v", err)
			}
			return
		}
	}
	if at.Frame.Phase != "prepared" && at.Frame.Phase != "intent-durable" && (plant == nil || at.Frame.Phase != "effect-done") {
		return
	}
	seq := strconv.FormatUint(at.Frame.Seq, 10)
	sidecars, err := krkSidecars(pre.Dir, at.Frame.Seq)
	if err != nil {
		fail("restore sidecars of %s: %v", it.label(), err)
	}
	wantFiles := []string{seq + ".json"}
	if (kind == "exact" && it.Before.Kind == "regular") || kind == "preserved" {
		wantFiles = append(wantFiles, seq+".bin")
	}
	// The sidecars of one sequence are a set: compared in one canonical order, every same-sequence file kept.
	gotFiles := slices.Collect(maps.Keys(sidecars))
	slices.Sort(wantFiles)
	slices.Sort(gotFiles)
	if diff := gocmp.Diff(wantFiles, gotFiles); diff != "" {
		fail("the %s restore of %s stages other files (-want +got):\n%s", kind, it.label(), diff)
	}
	if prepared != nil {
		if diff := gocmp.Diff(prepared, sidecars); diff != "" {
			fail("the sidecars of %s changed between the restore's prepared checkpoint and the hold (-prepared +held):\n%s", it.label(), diff)
		}
	}
	var plan krkRestorePlan
	if err := json.Unmarshal(sidecars[seq+".json"].Data, &plan, json.RejectUnknownMembers(true)); err != nil {
		fail("restore plan of %s %q: %v", it.label(), sidecars[seq+".json"].Data, err)
	}
	// The input is the held pre-effect image, established independently: the planted image, or what the target
	// holds now, which the row has already matched against the image its checkpoint implies.
	var input krkImage
	if plant != nil {
		input = krkImageOf(plant.Data, plant.Perm, true)
	} else {
		data, err := os.ReadFile(it.Target)
		info, statErr := os.Lstat(it.Target)
		switch {
		case errors.Is(statErr, fs.ErrNotExist):
			input = krkImageOf(nil, 0, false)
		case err != nil || statErr != nil:
			fail("held image of %s: %v %v", it.label(), err, statErr)
		default:
			input = krkImageOf(data, info.Mode().Perm(), true)
		}
	}
	want := krkRestorePlan{Result: kind, Input: &input, Target: it.Target, Link: it.Link}
	switch kind {
	case "exact":
		before := krkImage{Kind: it.Before.Kind}
		if it.Before.Kind == "regular" {
			digest := it.Before.Digest
			before.Mode, before.SHA256 = uint32(it.Before.Mode), &digest
		}
		want.Output = &before
	case "conflict":
		want.Output = &input
	case "preserved":
		payload := sidecars[seq+".bin"].Data
		if err := r.restoreOutput[it.ID](payload); err != nil {
			fail("preserved payload of %s: %v", it.label(), err)
		}
		output := krkImageOf(payload, fs.FileMode(input.Mode), true)
		want.Output = &output
		if at.Frame.Phase == "effect-done" {
			data, err := os.ReadFile(it.Target)
			if err != nil || krkDigest(data) != krkDigest(payload) {
				fail("the preserved output of %s at its effect is not the staged payload: %v", it.label(), err)
			}
			if err := r.restoreOutput[it.ID](data); err != nil {
				fail("the preserved output of %s: %v", it.label(), err)
			}
		}
	}
	if diff := gocmp.Diff(want, plan); diff != "" {
		fail("restore plan of %s (-want +got):\n%s", it.label(), diff)
	}
	if kind == "exact" && it.Before.Kind == "regular" {
		if payload := sidecars[seq+".bin"].Data; krkDigest(payload) != it.Before.Digest {
			fail("restore payload of %s holds digest %.12s, want the before image %.12s", it.label(), krkDigest(payload), it.Before.Digest)
		}
	}
}

// krkTreeTimed is the inventory of the tree at dir: every entry with its kind, mode, size and digest or link target,
// the identity of its file and both of its change times.
func krkTreeTimed(t testing.TB, dir string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	err := filepath.WalkDir(dir, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		entry, err := krkEntry(path)
		if err != nil {
			return err
		}
		id, err := krkStatFull(path)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		out[rel] = entry + fmt.Sprintf(" mtime=%d ctime=%d", id.Mtime, id.Ctime)
		return nil
	})
	if err != nil {
		t.Fatalf("inventory %s: %v", dir, err)
	}
	return out
}

func krkStatFull(path string) (krkFullID, error) {
	var st syscall.Stat_t
	if err := syscall.Lstat(path, &st); err != nil {
		return krkFullID{}, &fs.PathError{Op: "lstat", Path: path, Err: err}
	}
	return krkFullID{Dev: uint64(st.Dev), Ino: st.Ino, Mtime: st.Mtim.Nano(), Ctime: st.Ctim.Nano()}, nil
}

func krkStatID(path string) (krkFileID, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return krkFileID{}, err
	}
	st := info.Sys().(*syscall.Stat_t)
	return krkFileID{Dev: uint64(st.Dev), Ino: st.Ino, Mtime: info.ModTime().UnixNano()}, nil
}

// planEvents returns the journal's lines as plan events, without their generations.
func (j krkJournal) planEvents() []krkEv {
	out := make([]krkEv, 0, len(j.Events))
	for _, e := range j.Events {
		out = append(out, krkEv{Action: e.Action, Op: e.Op, Item: e.Item})
	}
	return out
}

// keys names the events independently of their sequence numbers and generations.
func (j krkJournal) keys() []string {
	out := make([]string, 0, len(j.Events))
	for _, e := range j.Events {
		out = append(out, krkEv{Action: e.Action, Op: e.Op, Item: e.Item}.String())
	}
	return out
}

func (p krkPlan) keys() []string {
	out := make([]string, 0, len(p.events))
	for _, e := range p.events {
		out = append(out, e.String())
	}
	return out
}

// krkKernelToken reads the start token a supervisor record carries for a running process, in the record's own
// spelling, the boot identifier and the start ticks, from the kernel. A process that exited, a zombie included,
// matches fs.ErrNotExist.
func krkKernelToken(pid int) (string, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", err
	}
	// The command name in parentheses may itself hold ") ", so the fields begin after the last one.
	_, after, ok := bytes.CutLast(stat, []byte(") "))
	if !ok {
		return "", fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	fields := strings.Fields(string(after))
	if len(fields) < 20 {
		return "", fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	if fields[0] == "Z" || fields[0] == "X" {
		return "", fmt.Errorf("process %d has exited (state %s): %w", pid, fields[0], fs.ErrNotExist)
	}
	return strings.TrimSpace(string(boot)) + "/" + fields[19], nil
}

// krkHasEv reports whether evs holds a line of e's action, operation and item.
func krkHasEv(evs []krkEv, e krkEv) bool {
	return slices.ContainsFunc(evs, func(x krkEv) bool { return x.String() == e.String() })
}

func (c krkCheckpoint) name() string { return c.Label + "/" + c.Frame.Phase }

// failed is an intent the command writes whose effect fails; the intent stays open.
func (p *krkPlan) failed(op string, item uint64, label string) uint64 {
	seq := uint64(len(p.events) + 1)
	p.checkpoint(op, item, seq, label, "prepared")
	p.events = append(p.events, krkEv{Action: "intent", Op: op, Item: item, Gen: krkCarriesGen(op)})
	p.checkpoint(op, item, seq, label, "intent-durable")
	return seq
}

// resolve is the result the command writes for an open intent of seq it did not finish.
func (p *krkPlan) resolve(op string, item, seq uint64, label, result string) {
	p.checkpoint(op, item, seq, label, "effect-done")
	p.events = append(p.events, krkEv{Action: "done", Op: result, Item: item, Gen: krkCarriesGen(op)})
	p.checkpoint(op, item, seq, label, "result-durable")
}

// eventIndex returns the index of the first line of action and op, or -1.
func (p krkPlan) eventIndex(action, op string) int {
	return slices.IndexFunc(p.events, func(e krkEv) bool { return e.Action == action && e.Op == op })
}

func (p krkPlan) index(label, phase string) int {
	return slices.IndexFunc(p.cps, func(c krkCheckpoint) bool { return c.Label == label && c.Frame.Phase == phase })
}

// krkKernelProc is the kernel's procfs. Its boot identifier is read before every stat, so that a procfs that is not
// visible is an unreadable stat, never a process that is gone.
type krkKernelProc struct{}

func (krkKernelProc) PIDs() ([]int, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	var out []int
	for _, e := range entries {
		if n, err := strconv.Atoi(e.Name()); err == nil && n > 0 {
			out = append(out, n)
		}
	}
	return out, nil
}

func (krkKernelProc) Stat(pid int) (krkProcStat, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return krkProcStat{}, fmt.Errorf("procfs is not visible: %s", err.Error())
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return krkProcStat{}, err
	}
	return krkParseStat(pid, boot, stat)
}

func (krkKernelProc) FDLinks(pid int) ([]string, error) {
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		link, err := os.Readlink(filepath.Join(dir, e.Name()))
		if errors.Is(err, fs.ErrNotExist) {
			// A descriptor closed after the directory was listed.
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, link)
	}
	return out, nil
}

// krkRestorePlan is the plan sidecar of one restore.
type krkRestorePlan struct {
	Result string    `json:"result"`
	Input  *krkImage `json:"input"`
	Output *krkImage `json:"output"`
	Target string    `json:"target"`
	Link   *string   `json:"link"`
}

// krkImageOf is the journal image of an observed destination: absent, or regular with its mode and the digest of the
// exact bytes observed.
func krkImageOf(data []byte, perm fs.FileMode, present bool) krkImage {
	if !present {
		return krkImage{Kind: "absent"}
	}
	d := krkDigest(data)
	return krkImage{Kind: "regular", Mode: uint32(perm), SHA256: &d}
}

// krkParseStat parses /proc/<pid>/stat. The command name in parentheses may itself hold ") ", so the fields begin
// after the last one; the start token is the boot identifier and the start ticks, as a supervisor record spells it.
func krkParseStat(pid int, boot, stat []byte) (krkProcStat, error) {
	_, after, ok := bytes.CutLast(stat, []byte(") "))
	fields := strings.Fields(string(after))
	if !ok || len(fields) < 20 {
		return krkProcStat{}, fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	ppid, err := strconv.Atoi(fields[1])
	if err != nil {
		return krkProcStat{}, fmt.Errorf("malformed /proc/%d/stat parent %q", pid, fields[1])
	}
	return krkProcStat{PPID: ppid, State: fields[0], Birth: strings.TrimSpace(string(boot)) + "/" + fields[19]}, nil
}

// krkRecordState is the home's records, mirrors, claims and sockets of the state directory, each with its file
// identity and both change times, without the journal.
func krkRecordState(t testing.TB, slot *rehSlot) map[string]string {
	t.Helper()
	out := krkRecoveryStateTimed(t, slot, true)
	maps.DeleteFunc(out, func(rel, _ string) bool {
		return rel == "migration" || strings.HasPrefix(rel, "migration"+string(filepath.Separator))
	})
	return out
}

// krkFence is the start fence a pending row holds: its teardown ends the containment, proves the pending owner gone
// and only then releases the fence (krkFenceTeardown). It is owned by the row from the moment it is acquired.
type krkFence struct {
	teardown func() error
	owner    map[int]string
}

// krkHoldFence takes the home's existing worker start fence from the harness inside the active containment c,
// staging its lock file before any crash, and registers its idempotent teardown as a cleanup at once. The caller
// defers done right after this returns, before it launches anything, so that every later unwind writes the fence's
// warning before a fail-stop can end the binary.
func krkHoldFence(t *testing.T, ctx context.Context, c *gatewaytest.Containment, h *krkHome) *krkFence {
	t.Helper()
	fence, err := lifecycle.NewStartFence(filepath.Join(h.slot.home, ".claude", "model-gateway"))
	if err != nil {
		krkNoVerdict(t, "fixture failure: start fence: %v", err)
	}
	acquireCtx, cancel := context.WithTimeout(ctx, gatewaytest.ShortRealFixtureTimeout)
	release, err := fence.Acquire(acquireCtx)
	cancel()
	if err != nil {
		krkNoVerdict(t, "fixture failure: hold the start fence: %v", err)
	}
	f := &krkFence{}
	f.teardown = sync.OnceValue(func() error {
		return krkFenceTeardown(c.End, func() error {
			live, err := krkLiveOf(krkKernelProc{}, f.owner)
			if err != nil {
				return err
			}
			if len(live) != 0 {
				return fmt.Errorf("the pending owner's lifetimes %v still run", live)
			}
			return nil
		}, release)
	})
	t.Cleanup(func() {
		if err := f.teardown(); err != nil {
			t.Errorf("%v; NO VERDICT", err)
		}
	})
	return f
}

// done runs the fence's teardown once; a teardown that could not prove the guardian gone keeps the fence, writes the
// fence warning to standard error at once (a fail-stop may end the binary before the test log is flushed) and gives
// the row no verdict.
func (f *krkFence) done(t *testing.T) {
	t.Helper()
	if err := f.teardown(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "%s: %v; NO VERDICT\n", t.Name(), err)
		t.Errorf("%v; NO VERDICT", err)
	}
}
