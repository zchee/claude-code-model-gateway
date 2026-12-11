# claude-model-gateway

`model-gateway` is a local Go router, supervisor, and CLI tool for Claude Code that connects Claude Code to `claude-code-proxy` (Codex and proxy-advertised providers), native Grok message translation, and byte-preserving Anthropic passthrough on `api.anthropic.com`.

## Requirements

- Go `1.27` or newer (`go.mod`).
- Supported runtime platforms: Linux and macOS (`darwin`).
- Windows (`GOOS=windows GOARCH=amd64 go build ./...`) compiles cleanly as a stubbed target where process supervision and descriptor-relative operations return unsupported errors.

## Installation and Quick Start

If you already use the Node plugin, keep using it; [migration is unavailable](#migrating-from-the-node-plugin).

For a fresh Go installation, build at the root of a local checkout of `github.com/zchee/claude-model-gateway`. Set the build version to the plugin manifest's version (`0.57.0`); setup refuses a plain development build.

```sh
go build -ldflags='-X github.com/zchee/claude-model-gateway/internal/cli/version.releaseVersion=0.57.0' -o ./claude-model-gateway . &&
  GATEWAY_BIN="$PWD/claude-model-gateway"
```

After the build succeeds, change to the project you want to wire in the same shell and run:

```sh
"$GATEWAY_BIN" setup
```

`setup` installs the stable binary at `~/.claude/claude-model-gateway/bin/model-gateway`, downloads and checksum-verifies `claude-code-proxy` by default, starts the detached supervisor and worker, and wires `.claude/settings.local.json` when Codex sign-in is ready. Go state and the installed proxy (`bin/claude-code-proxy`) live under `~/.claude/claude-model-gateway` by default. `MODEL_GATEWAY_STATE_DIR` moves both, but not the stable binary or Claude settings. Use a clean absolute path for the override; see the [environment variable reference](docs/env.md). If it names the Node directory by spelling or filesystem identity, state-consuming commands refuse it.

On macOS and Linux, `setup`, `login` and `ensure` accept a symlink at the installed proxy entry. The caller must own both the symlink and its final target. Only the final target's POSIX permission bits are checked: at least one execute bit, and neither group nor other write. ACL grants and permissions on directories above the target are not evaluated. The target must be a regular file outside the resolved gateway state directory. The outside-state check assumes the target's parent directories do not change during inspection; the gateway does not pin the target for a later launch. Setup leaves the observed symlink alone during proxy installation; it may still update the gateway's own files independently. For an accepted link, `setup` skips the download and prints `model-gateway: proxy is a symlink to "<resolved absolute target>"; leaving it unchanged.` See the [linked proxy limits](docs/differences-from-node.md#user-managed-proxy-symlinks) before using a development build.

If ChatGPT sign-in is missing, choose one sign-in flow. For browser sign-in, run:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" login
```

For headless device-code sign-in instead, run:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" login --device
```

After signing in, run setup again:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" setup
```

Restart Claude Code after wiring so `/model` refreshes with the advertised gateway model rows.

## Claude Code Plugin

The repository ships a Claude Code plugin marketplace (`.claude-plugin/marketplace.json`) exporting `model-gateway` (`model-gateway@claude-model-gateway`, version `0.57.0`, under `plugin/`):

- `plugin/hooks/hooks.json` & `plugin/hooks/session-start.sh`: runs `model-gateway hook session-start` on `SessionStart` when `HOME` is a clean absolute path and the wrapper finds a regular executable at the expected path. Otherwise its JSON notice says `Model Gateway binary is missing. Build claude-model-gateway from a local checkout as the README section Installation and Quick Start shows, then run its setup command through the full path of the binary you built.`
- `plugin/skills/model-gateway/SKILL.md`: operator guidance for setup, sign-in, model routing, and troubleshooting.

Node state stays in `~/.claude/model-gateway`. Run operator commands directly with the stable Go binary at `~/.claude/claude-model-gateway/bin/model-gateway`. To upgrade without changing recorded wiring, run `setup --preserve-wiring` on the newly built binary instead of using the old updater.

Go no longer creates `~/.claude/model-gateway/model-gateway.js`, `~/.claude/model-gateway/update.js`, or `~/.claude/toolshed/registry/model-gateway.json`. `doctor` identifies retired Go compatibility files; nothing deletes them automatically. Before removing a retired file, switch any callers to the stable Go binary and check that no settings file names it. `doctor` cannot check unregistered projects. The supported `catalog.json` stays in the effective Go state directory. Old Go binaries and hooks pointing to `~/.claude/model-gateway/bin/model-gateway` are not owned by the current installation.

On macOS these operations support one caller-owned link at `~/.claude` to a caller-owned directory. Both routes must pass the ownership and POSIX mode checks; ACL grants are not evaluated. Do not administer the same target concurrently through different homes.

## CLI Commands

| Command | Summary |
| --- | --- |
| `setup [--preserve-wiring]` | Install or upgrade `model-gateway` and `claude-code-proxy`, hand off or restart the supervisor, and wire project settings. |
| `login [--device]` | Run `claude-code-proxy` OAuth login (browser or `--device` flow) and verify serving readiness. |
| `start` / `stop` | Start the detached supervisor and worker (clearing any intentional stop marker) or stop owned processes. `stop` does not read `CODEX_GATEWAY_PROXY_PORT`. |
| `ensure [--quiet]` | Maintain owned wiring and sync pins. Start the gateway only for an eligible, enabled, wired installation that is not intentionally stopped. `--quiet` emits at most one JSON hook object. If a launch or replacement cannot confirm that the managed proxy port is vacant or owned by this installation, exit 1 with a diagnostic, even in quiet mode. |
| `recover` | Restore supervisor/worker readiness without modifying settings, pins, or caches. |
| `status` | Report supervisor, worker, proxy, and Codex readiness state. |
| `models` | Print the model list advertised on the worker `/v1/models` endpoint. |
| `catalog [--json] [--refresh]` | Print (and optionally refresh) the Sidequest-readable model catalog. |
| `pin [--opus\|--sonnet\|--fable <id\|default>]` | Inspect pin sources or persist per-alias model overrides. |
| `context-window` | Show or persist per-backend context windows (`--claude`, `--codex`, `--grok`) and compaction thresholds (`--codex-compact-at`, `--grok-compact-at`). |
| `env [--write-project \| --write-user \| --remove] [--reconcile]` | Inspect or update Claude Code environment wiring and hooks. |
| `doctor` | Run full diagnostics across settings, hosts file, catalog age, pins, and processes. |
| `migrate (--start \| --keep-stopped \| --rollback) [--sessions-closed]` | Unavailable. Valid invocations exit 1 without changing the installation. |
| `shadow (preflight \| report)` | Inspect the proposed shadow resources or evaluate an existing evidence file; neither command starts a gateway. |
| `readiness-gate` | Internal hook command reading JSON hook input on stdin and restoring readiness within bounded deadlines. |
| `hook session-start` | Read-only installation eligibility check invoked by the plugin; silent on success. |
| `serve-shim` / `serve-worker` | Foreground supervisor and request worker entrypoints. |
| `version` / `completions` | Print build version or shell completion scripts. |

`remote-control` is intentionally omitted in the Go port. `doctor` reports legacy `/etc/hosts` blocks without rewriting them. Passing `--json` on commands that support it routes ordinary log lines to `stderr`.

Usage shows paths under `~/.claude/claude-model-gateway` by default. When resolving the home on macOS, usage and the commands require a nonempty `HOME`; they do not look up the account home.

## Supported Providers and Models

- **Codex**: routed through `claude-code-proxy` using the ChatGPT subscription signed in via `"$HOME/.claude/claude-model-gateway/bin/model-gateway" login`; tier ids and their windows are in [Supported providers](plugin/skills/model-gateway/SKILL.md#supported-providers).
- **Vertex AI (`vertex`)**: uses Google Application Default Credentials and a Google Cloud project (`vertex.project` or `CCP_VERTEX_PROJECT` / `GOOGLE_CLOUD_PROJECT`). Bare Gemini ids route here; [Priority PayGo and model access](plugin/skills/model-gateway/SKILL.md#supported-providers) are separate from authentication.
- **Gemini API (`gemini/`)**: uses an API key and Google's Interactions API; paid usage is billed to the key's Google Cloud project.
- **Google AI Ultra plan (`antigravity/`)**: uses Cloud Code PA and the user's subscription quota, not Google Cloud project billing. Read the [access warning before signing in](plugin/skills/model-gateway/SKILL.md#sign-in-versus-restart).
- **Ollama Cloud (`ollama/`)**: advertises models dynamically when enabled and a key is configured; use the full model name and tag.
- **Grok (`grok`)**: native Grok message translation and proxy-advertised Grok rows.
- **Other proxy providers**: Kimi (`kimi`), Cursor (`cursor`), Muse (`muse`), OpenCode Go (`opencode`), local `llama-server` (`local`), and LM Studio (`lmstudio`).
- **Anthropic**: byte-preserving passthrough to `api.anthropic.com`.

For a provider that needs a dev build of `claude-code-proxy`, `setup` can replace a dev build installed as a regular file with a release that lacks the provider and remove its rows. It leaves an [accepted symlink](#installation-and-quick-start) unchanged. The supervisor uses the proxy's `/healthz` to decide whether a restart is needed; a slow `/v1/models` can delay readiness or preserve the previous listing without restarting a healthy proxy. For stale picker rows, run `"$HOME/.claude/claude-model-gateway/bin/model-gateway" catalog --refresh` from a wired project and restart the Claude Code session. See [model listing and cache behavior](plugin/skills/model-gateway/SKILL.md#models-and-the-http-listing).

## Migrating from the Node Plugin

Migration from the Node plugin is unavailable. Keep the Node plugin enabled and its gateway running. `migrate` refuses every mode, including `--rollback`, without reading or changing the installation. Go does not transfer Node files or use a previous Go installation from the shared directory. Setup and launch checks can refuse on Node installation evidence even if no Node process is running. Separate directories do not make concurrent Node and Go operation safe. If `doctor` reports unfinished, conflicting, or unreadable migration history, leave the files unchanged and inspect the history. The [historical implementation notes](docs/port/model-gateway-go-port.md#open-points-of-the-migration-command) do not describe a supported switch.

## Shadow Mode

With `MODEL_GATEWAY_SHADOW=1`, only `shadow preflight` and `shadow report` are available on supported platforms. `shadow preflight` checks and lists proposed resources without starting a gateway. `shadow report` reads existing evidence; it does not collect it.

Shadow serving is not available in this version. Shadow mode refuses `serve-shim`, `serve-worker`, `stop`, `status` and `doctor` with exit 1 before accessing gateway state, even with flags. A successful preflight is not permission to start a second instance. Every other value of `MODEL_GATEWAY_SHADOW`, including an unset variable, leaves ordinary command behavior unchanged.

## Further Documentation

- [Environment variables](docs/env.md) — supported environment overrides, precedence, and parsing rules.
- [Behavioral differences from the Node plugin](docs/differences-from-node.md) — deliberate divergences between the Go port (`v0.57.0`) and the pinned Node plugin (`v0.56.3`), together with their replacement test coverage.
