# claude-code-model-gateway

`model-gateway` is a local Go router, supervisor, and CLI tool for Claude Code that connects Claude Code to `claude-code-proxy` (Codex and proxy-advertised providers), native Grok message translation, and byte-preserving Anthropic passthrough on `api.anthropic.com`.

## Requirements

- Go `1.27` or newer (`go.mod`).
- Supported runtime platforms: Linux and macOS (`darwin`).
- Windows (`GOOS=windows GOARCH=amd64 go build ./...`) compiles cleanly as a stubbed target where process supervision and descriptor-relative operations return unsupported errors.

## Installation and Quick Start

Install the CLI and plugin launcher binary:

```sh
go install github.com/zchee/claude-code-model-gateway@v0.57.0
```

Or build from a local checkout:

```sh
make build
```

Run initial setup from your project directory:

```sh
claude-code-model-gateway setup
```

`setup` installs the stable binary at `~/.claude/model-gateway/bin/model-gateway` (respecting `MODEL_GATEWAY_STATE_DIR`), downloads and checksum-verifies the `claude-code-proxy` release binary, starts the detached supervisor and worker, and wires `.claude/settings.local.json` when Codex sign-in is ready. If ChatGPT sign-in is missing, run:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" login          # browser sign-in
"$HOME/.claude/model-gateway/bin/model-gateway" login --device # headless device-code flow
"$HOME/.claude/model-gateway/bin/model-gateway" setup
```

Restart Claude Code after wiring so `/model` refreshes with the advertised gateway model rows.

## Claude Code Plugin

The repository ships a Claude Code plugin marketplace (`.claude-plugin/marketplace.json`) exporting `model-gateway` (`model-gateway@claude-code-model-gateway`, version `0.57.0`, under `plugin/`):

- `plugin/hooks/hooks.json` & `plugin/hooks/session-start.sh`: runs `model-gateway hook session-start` on `SessionStart` when the stable binary is installed, or prints setup instructions when missing.
- `plugin/skills/model-gateway/SKILL.md`: operator guidance for setup, sign-in, model routing, and troubleshooting.

When a home has no active legacy Node plugin installation (or has a committed migration journal), `hook session-start` and `setup` publish canonical LF-terminated compatibility shims at `~/.claude/model-gateway/model-gateway.js` and `~/.claude/model-gateway/update.js` plus the Sidequest registry breadcrumb `~/.claude/toolshed/registry/model-gateway.json`.

## CLI Commands

| Command | Summary |
| --- | --- |
| `setup [--preserve-wiring]` | Install or upgrade `model-gateway` and `claude-code-proxy`, hand off or restart the supervisor, and wire project settings. |
| `login [--device]` | Run `claude-code-proxy` OAuth login (browser or `--device` flow) and verify serving readiness. |
| `start` / `stop` | Start the detached supervisor and worker (clearing any intentional stop marker) or stop all owned processes. |
| `ensure [--quiet]` | Maintain installed wiring, sync pins, and start the gateway unless disabled or intentionally stopped (`--quiet` emits a single JSON hook object). |
| `recover` | Restore supervisor/worker readiness without modifying settings, pins, or caches. |
| `status` | Report supervisor, worker, proxy, and Codex readiness state. |
| `models` | Print the model list advertised on the worker `/v1/models` endpoint. |
| `catalog [--json] [--refresh]` | Print (and optionally refresh) the Sidequest-readable model catalog. |
| `pin [--opus\|--sonnet\|--fable <id\|default>]` | Inspect pin sources or persist per-alias model overrides. |
| `context-window` | Show or persist per-backend context windows (`--claude`, `--codex`, `--grok`) and compaction thresholds (`--codex-compact-at`, `--grok-compact-at`). |
| `env [--write-project \| --write-user \| --remove] [--reconcile]` | Inspect or update Claude Code environment wiring and hooks. |
| `doctor` | Run full diagnostics across settings, hosts file, catalog age, pins, and processes. |
| `migrate (--start \| --keep-stopped \| --rollback) [--sessions-closed]` | Perform offline journaled migration from the legacy Node plugin or restore pre-images on rollback. |
| `shadow (preflight \| report)` | Verify shadow-mode isolation constraints or inspect shadow state (`MODEL_GATEWAY_SHADOW=1`). |
| `readiness-gate` | Internal hook command reading JSON hook input on stdin and restoring readiness within bounded deadlines. |
| `hook session-start` | Internal plugin hook publisher for compatibility launchers and breadcrumb metadata. |
| `serve-shim` / `serve-worker` | Foreground supervisor and request worker entrypoints. |
| `version` / `completions` | Print build version or shell completion scripts. |

`remote-control` is intentionally omitted in the Go port; `doctor` and `migrate` check for legacy `/etc/hosts` blocks read-only and instruct the operator to remove them. All subcommands (`hook`, `migrate`, `readiness-gate`, and non-serve handlers) are wired directly into the root CLI; passing `--json` on non-catalog commands routes ordinary log lines to `stderr`.

## Supported Providers and Models

- **Codex**: routed through `claude-code-proxy` using the ChatGPT subscription signed in via `"$HOME/.claude/model-gateway/bin/model-gateway" login`; tier ids and their windows are in [Supported providers](plugin/skills/model-gateway/SKILL.md#supported-providers).
- **Google AI Ultra plan (`google-ai`)**: needs a `claude-code-proxy` dev build that has the `google-ai` provider; see [its builds, setup and rows](plugin/skills/model-gateway/SKILL.md#supported-providers) and [its sign-in and status](plugin/skills/model-gateway/SKILL.md#sign-in-versus-restart). Running `setup` again can replace that dev build with a release that lacks the provider, which removes these models.
- **Vertex AI (`vertex`)**: uses Google Application Default Credentials and project configuration (`vertex.project` or `CCP_VERTEX_PROJECT` / `GOOGLE_CLOUD_PROJECT`); the Gemini 4 `-fast` Priority PayGo names are in [Supported providers](plugin/skills/model-gateway/SKILL.md#supported-providers).
- **Grok (`grok`)**: native Grok message translation and proxy-advertised Grok rows.
- **Other proxy providers**: Kimi (`kimi`), Cursor (`cursor`), Muse (`muse`), OpenCode Go (`opencode`), local `llama-server` (`local`), and LM Studio (`lmstudio`).
- **Anthropic**: byte-preserving passthrough to `api.anthropic.com`.

## Migrating from the Node Plugin

If `~/.claude/plugins/installed_plugins.json` contains a legacy `model-gateway@eigenwise-toolshed` install, a legacy `/etc/hosts` block, or legacy `http://api.anthropic.com` wiring, `setup` refuses to overwrite existing artifacts in place. Stop active sessions and run:

```sh
claude-code-model-gateway migrate --start --sessions-closed
```

Use `--keep-stopped` to migrate without starting the Go supervisor afterward, or `--rollback --sessions-closed` to restore the journaled pre-images under `migration/<timestamp>/` while preserving deliberate foreign settings edits.

## Shadow Mode

Setting `MODEL_GATEWAY_SHADOW=1` restricts execution to an isolated shadow state directory and a minimal command allowlist (`serve-shim`, `serve-worker`, `status`, `status --json`, `doctor`, `stop`, `shadow preflight`, `shadow report`):

- Before starting any listener or worker, passive resource graph assembly checks that every prospective file write stays inside the shadow state root, public/worker binds use distinct `127.0.0.1` ports that do not collide with the normal instance, and no normal-instance settings, caches, or proxy credentials are mutated.
- `model-gateway shadow preflight` validates and prints the planned resource graph in plain text without touching disk or sockets.

## Further Documentation

- [Environment variables](docs/env.md) — supported environment overrides, precedence, and parsing rules.
- [Behavioral differences from the Node plugin](docs/differences-from-node.md) — deliberate divergences between the Go port (`v0.57.0`) and the pinned Node plugin (`v0.56.3`), together with their replacement test coverage.
