---
name: model-gateway
description: Set up, sign in, route and diagnose the local Model Gateway that puts Codex, Grok, Google AI Ultra plan, Vertex AI and other claude-code-proxy models in the Claude Code model picker. Use for gateway setup, login, model routing, missing models or failures.
---

# model-gateway

Model Gateway is a local router between Claude Code and its model providers. Two local services do the
work: the gateway itself, on `127.0.0.1:18764` by default (`CODEX_GATEWAY_PORT` changes it), which Claude Code
reaches through `ANTHROPIC_BASE_URL`, and `claude-code-proxy`, on `127.0.0.1:18765` by default
(`CODEX_GATEWAY_PROXY_PORT`), which handles authentication or server access for the providers it serves and
translates the Anthropic Messages API for them.

Claude Code's model discovery keeps only ids that contain `claude` or `anthropic`, compared without regard to
case. The gateway therefore advertises its rows with a `claude-` spelling (for example `claude-<backend id>`), but
the prefix never decides a route; the rest of the id and the gateway's routing policy do. Not every id the
gateway can route is advertised: aliases are filtered and some providers have their own spellings, and Grok rows
can be served by the gateway's own Grok backend under its policy. Tell the user to pick the id the gateway
advertises (in `/model` or in the `models` output) rather than composing one. A `[1m]` suffix is a client alias
that makes Claude Code assume a 1M window; it does not prove a 1M backend window (a 500k Grok row also carries
it). An id the gateway does not route passes through to api.anthropic.com with the user's normal Claude login.

The passthrough keeps the original request body bytes. It is not byte-identical on the wire: trace headers
(`traceparent`, `tracestate`, `baggage`) and hop-by-hop headers are dropped and `content-length` is recomputed.

## The command you run

Once `setup` (or a migration) has installed it, run every gateway command through the stable binary at its
absolute path, quoted as one shell word:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" status
```

The gateway's own invocations do not rely on `PATH`: the readiness hooks in settings and the gateway's advice
call the same absolute path. Three exceptions run something else:

- Before the stable binary exists, run the `claude-code-model-gateway` executable that `go install` built: for
  the first `setup`, and on a home that still needs a migration from the Node plugin (see the last sections).
- Provider sign-in for most proxy providers runs the proxy binary itself (see "Sign-in versus restart").
- The Node gateway's own commands, only while migrating away from it.

Superseded: the Node plugin told you to run `node ~/.claude/model-gateway/model-gateway.js <command>`. Do not
use that form. `~/.claude/model-gateway/model-gateway.js` and `~/.claude/model-gateway/update.js` still exist,
but only as compatibility launchers that hand their arguments to the stable binary (`update.js` takes no
arguments and runs `setup --preserve-wiring`). They keep older callers and settings files that still hold the
Node hook string working; they are not the entry point.

## First-time setup

1. Install the binary and run its setup:

   ```sh
   go install github.com/zchee/claude-code-model-gateway@v0.57.0
   claude-code-model-gateway setup
   ```

   `setup` installs the stable binary, downloads the `claude-code-proxy` release into the gateway's `bin`
   directory, verifies its checksum (a missing or mismatching checksum stops setup before extraction; never skip
   it) and starts the gateway. If the ChatGPT sign-in is missing it prints
   `next: "<stable>" login   (ChatGPT browser sign-in), then setup again to wire Claude Code` and stops there.
   With a valid sign-in it handles the current project's wiring by what it finds, and never switches an
   endpoint on its own:
   - no base URL defined in the process environment or applicable project/user settings: it writes the
     project's `.claude/settings.local.json` and says `written to <file>`;
   - wiring already in a settings file: it refreshes only the gateway-owned entries in that scope
     (`already wired; refreshed Claude alias pins. Restart Claude Code and open /model`);
   - wiring only in the process environment: no project wiring is written, and the notice says the wiring is
     not permanent and names `env --write-project`;
   - another endpoint in effect: `model-gateway: existing endpoint left unchanged; use an explicit env write to switch it.`;
   - the retired `http://api.anthropic.com` in effect: `model-gateway: legacy endpoint left unchanged; use an explicit env write to switch it.`

   To switch a project to the gateway on purpose, use the explicit `env` commands below. Re-running `setup`
   later is also the upgrade path for the proxy.

2. If setup says sign-in is needed, have the user complete `login` and run `setup` again:

   ```sh
   "$HOME/.claude/model-gateway/bin/model-gateway" login   # browser ChatGPT sign-in
   "$HOME/.claude/model-gateway/bin/model-gateway" setup
   ```

   `login` opens the user's browser and they finish it themselves. Use `login --device` on a machine without a
   browser.

3. After the project is wired, the user must fully restart the Claude Code process for this project before
   selecting a model.

The plugin is `model-gateway` in the `claude-code-model-gateway` marketplace, so its id in `enabledPlugins` is
`model-gateway@claude-code-model-gateway`; an absent entry counts as enabled. Installing or enabling the plugin
and reloading plugins makes this skill and the plugin's hook available. It does not reload settings or the model
picker cache: wiring and new model rows still need a full restart of Claude Code.

### What the plugin's own SessionStart hook does

The plugin's hook only publishes files. When the stable binary is missing or not executable, the hook prints one
notice that gives the two install commands above and exits 0; this also happens on a home that still holds the
Node plugin. When the stable binary is present, the hook runs `model-gateway hook session-start`, which checks
that the home may be published to and then rewrites the two compatibility launchers and the Sidequest breadcrumb
when their bytes or permissions differ (a file with the right bytes but the wrong mode is replaced too). A
breadcrumb written for a newer schema is left alone. On success it exits 0 with no output. It never starts or
recovers the gateway, never wires a project, never discovers models and never changes an endpoint.

Two refusals are reported on stderr. Both exit 1; only the legacy refusal names its fix:

- `model-gateway: legacy installation; run migrate.`: the home holds a Node install that has not been
  migrated, or a migration is in progress or rolled back. Nothing was written; this is a refusal, not a failed
  write (see "Moving from the Node plugin").
- `model-gateway: cannot publish <path>.`: publication could not proceed at the named path. That covers a busy
  lock on the home, a file or migration journal that cannot be read or validated, and a failed write.

`setup`, `ensure` and the mutating `env` operations use the same eligibility check before publishing the
command launcher or editing settings (`setup` refuses with
`model-gateway: legacy installation detected; run migrate`).

Superseded: the Node plugin's documentation said its SessionStart hook waited up to 12 seconds for the gateway
and ran `ensure --quiet`. The Node hook itself only wrote the launchers and the breadcrumb, and the Go hook does
not wait or run `ensure` either.

## Readiness before a model request

Wiring installs readiness hooks in the settings file of the wired scope: on `SessionStart` (matcher
`startup|resume`) and on `UserPromptSubmit`. Each runs the stable binary with the single argument
`readiness-gate`, with a 35 second hook timeout and no `onFailure`, so a gate the host could not run at all
lets the prompt through rather than dropping it. A host setting that disables all hooks is honored.

The gate is bounded. It reads the hook input for at most 2 seconds; missing or malformed input counts as empty.
Then it has one 25 second budget for its whole check, repair and any recovery. Its refusals exit 2 for
`UserPromptSubmit`, which blocks that prompt with the guidance shown to the user, and 1 for every other event,
including `SessionStart`, which blocks nothing. When the budget runs out, the guidance names the phase it was in
(`readiness deadline exceeded during <phase>`). On a refusal, ask the user to fix the named problem and
resubmit the prompt.

Superseded: the Node gate had no deadline on its input and gave its recovery child 25 seconds before killing it;
the Node launcher exited 2 for its own errors whatever the event.

The gate first decides which case applies, from the effective `ANTHROPIC_BASE_URL` (process environment first,
even when empty, then the project's `.claude/settings.local.json`, the project's `.claude/settings.json`, then
`~/.claude/settings.json`):

- **unwired**: the effective URL is neither the gateway's configured loopback URL (`http://127.0.0.1:` and the
  configured gateway port) nor the retired legacy URL. The gate does not recover or start anything and never
  switches the endpoint. It repairs gateway-owned wiring entries where that is permitted and exits 0 when the
  repair succeeds; a repair that fails is reported with the refusal guidance below and the event's status.
- **disabled**: the URL is the gateway's or the legacy one, and the first settings file that holds a boolean for
  `model-gateway@claude-code-model-gateway` in `enabledPlugins` sets it to `false`. The gate prints
  `Model Gateway recovery is explicitly disabled; re-enable model-gateway@claude-code-model-gateway in enabledPlugins or unwire with env --remove.`
  on stderr, exits 0, and repairs, dials and starts nothing.
- **legacy**: the effective URL is the retired `http://api.anthropic.com`. Nothing serves it, so the gate
  refuses, exit 2 for a prompt and 1 otherwise, with
  `Model Gateway cannot serve the legacy endpoint http://api.anthropic.com. Use an explicit env write to switch it, or env --remove to unwire.`
  An explicit disable takes precedence over this case.
- **not yet migrated**: on a home that still holds the Node install without a committed migration (or after a
  rollback), the gate neither repairs nor dials. For the gateway URL, and even for an unwired or foreign one, it
  refuses (2 for a prompt, 1 otherwise) with
  `Model Gateway cannot maintain this legacy installation. Run migrate before using the Go readiness gate.`
  An explicit disable still gives the disabled notice and 0.
- **stopped**: the gateway was stopped on purpose with `stop`. The stop survives reboots and upgrades, and
  automatic recovery honors it, so in a wired project the prompt gate refuses until the user runs `start` (or
  `setup`), which clears the stop. `setup --preserve-wiring`, what the updater runs, keeps an intentional stop
  and never starts a stopped gateway.
- Otherwise the gate takes its fast path only when the gateway's recorded supervisor belongs to this
  installation, a local health request (750 ms) reports that same supervisor PID, and the serving version is
  exactly the installed one; an answering health endpoint alone is not enough. Without that proof it recovers
  the gateway within the budget, and a failed recovery refuses with
  `Model Gateway isn't ready: <reason>. Run "<stable>" start (resumes an intentional stop), "<stable>" recover, or "<stable>" doctor. ...`

The prompt gate does not cover hooks the host disabled, or a gateway that dies inside an active turn
(subagents and compaction included). Do not promise recovery for those; use `start`, `recover` or `doctor`
locally. `recover` restores readiness without changing settings, pins or caches.

## Wiring scopes and removal

These are alternatives: run the one command that matches what the user wants, not all of them in sequence. Every
wiring change applies to new sessions, so restart Claude Code after it. A process export of
`ANTHROPIC_BASE_URL` always wins over every settings file, and the gateway never edits the shell environment; if
the process value bypasses the gateway, the user must unset or correct it in the shell that launches Claude Code.
Retired: `env --mode` and `env --show-mode` exit 2.

To see the suggested settings without changing anything, run plain `env`. It prints a line of guidance, an
example JSON `env` block for this project's `.claude/settings.local.json` and a few more lines of advice; the JSON
is not the whole output:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" env
```

An explicit write is not additive. In the file it targets it removes `ANTHROPIC_UNIX_SOCKET` by key and replaces
conflicting entries with the gateway's, the alias pins included. A user-scope write can first move gateway entries
from the current project's shared `.claude/settings.json` to its local `.claude/settings.local.json`.

To wire this project (the standard), write its `.claude/settings.local.json`, which keeps a machine-local
endpoint out of committed files:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" env --write-project
```

To wire a shared fallback for every project instead, write `~/.claude/settings.json`. A project's own settings
win over it. This lists recorded projects whose local URL overrides the user-scoped one, without changing them:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" env --write-user
```

Adding `--reconcile` is itself the confirmation, with no further prompt: it writes the user fallback and removes
only the gateway-owned entries from those listed projects, where personal settings survive the cleanup. Run it
only when the user has decided to do that:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" env --write-user --reconcile
```

To unwire, know the effect first: `env --remove` clears the gateway-owned routing, discovery, static env values
and alias pins from both project settings files, and preserves and names pins the user set; with
`--write-user` it does the same for the user fallback. Removing project wiring can expose user wiring; an
exported process URL already wins. Unwire every scope before uninstalling the plugin. For this project:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" env --remove
```

For the user fallback:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" env --remove --write-user
```

## Sign-in versus restart

Keep the two recovery paths apart:

- **Auth.** Restoring or refreshing sign-in on an already-wired install needs no restart of Claude Code; the
  proxy is a separate process. Run `login` and follow what it prints: on a healthy, current, wired install a
  successful `login` alone is enough (`signed in; the proxy picks up the new credential on the next request`);
  otherwise it says `signed in; run setup once more to finish wiring Claude Code`, and then run `setup`. Do not
  tell the user to restart Claude Code just to bring auth back; that can kill a session in the middle of work
  that was about to use it.
- **Reload.** Reload plugins for plugin changes; restart Claude Code for settings or picker changes.
  `/reload-plugins` does not reload settings or the picker cache.

`login` is the ChatGPT sign-in for Codex; it runs the installed proxy's Codex sign-in. Other providers differ:

- **Interactive proxy sign-in** (for example `google-ai`, `kimi`, `cursor`, `muse` or `grok`): run the proxy binary
  that `setup` installed, naming the provider, for example:

  ```sh
  "$HOME/.claude/model-gateway/bin/claude-code-proxy" google-ai auth login
  "$HOME/.claude/model-gateway/bin/claude-code-proxy" kimi auth login
  ```

  If `MODEL_GATEWAY_STATE_DIR` is set, the proxy lives in the `bin` directory under that state directory
  instead; the stable binary and the Claude settings do not move.
- **Google AI Ultra plan** (`google-ai`) uses the interactive proxy sign-in above. When the proxy has no
  sign-in of its own and `CCP_CONFIG_DIR` is unset, it reuses an existing `agy` sign-in.
  `CCP_GOOGLE_AI_CLIENT_ID` and `CCP_GOOGLE_AI_CLIENT_SECRET`, or `googleAi.clientId` and
  `googleAi.clientSecret` in the proxy's `config.json`, choose the OAuth client the proxy signs in as. To see
  the sign-in state and the specific cause of a problem, run the proxy's own status command directly (from the
  state directory's `bin` when `MODEL_GATEWAY_STATE_DIR` is set, as above):

  ```sh
  "$HOME/.claude/model-gateway/bin/claude-code-proxy" google-ai auth status
  ```

  It reads the stored sign-in and sends no request to Google. Exit `0` shows that a sign-in for the OAuth
  client in use is stored, and nothing more: neither it nor the gateway's `ready` state (`authenticated` in
  `doctor`) proves that Google accepts the sign-in or that the plan serves a model. Exit `1` means no sign-in
  is stored: run `google-ai auth login`. Exit `2` means the stored sign-in cannot be used (issued to another
  OAuth client than the one in use, an older DPoP-bound sign-in, or a credential store that cannot be read) or
  a `googleAi` setting or one of the `CCP_GOOGLE_AI_*` variables (`CCP_GOOGLE_AI_BASE_URL` and
  `CCP_GOOGLE_AI_USER_AGENT` included) is invalid, and this command prints which. The gateway reports exit `2`
  as `config-invalid`, and `doctor` prints only a generic `NOT CONFIGURED (...)` reason that points back to
  this command. Fix the cause with the proxy: sign in again, or correct its configuration or variables. A
  status that cannot be started, does not answer within 15 seconds or exits with another code is
  `auth-unknown` (`status unavailable` in `doctor`), not a missing sign-in.
- **OpenCode Go** has no sign-in: it needs an API key from `CCP_OPENCODE_API_KEY`, `OPENCODE_API_KEY` or
  `opencode.apiKey` in the proxy's `config.json`.
- **Vertex AI** has no proxy sign-in: it needs Google credentials and a Google Cloud project, set in the
  environment or in the proxy's configuration.
- **A local llama-server** (`CCP_LLAMA_PORT`) needs only a server that answers.
- **LM Studio** needs its server to answer, and an API token (`CCP_LMSTUDIO_API_KEY`, `LM_API_TOKEN` or
  `lmstudio.apiKey`) only when that server requires one.

## Models and the HTTP listing

The model list is HTTP, not command output. The gateway reads the proxy's listing from its `/v1/models`
endpoint, and Claude Code discovers the gateway's rows from the gateway's own `GET /v1/models`. Superseded: the
Node documentation described the list as the output of `claude-code-proxy models`.

- `"$HOME/.claude/model-gateway/bin/model-gateway" models` prints the gateway's whole `/v1/models` document.
- Claude Code fetches that listing only when it has an API-key or token credential to send. An OAuth-only
  session without a separate discovery credential does not, so it relies on the picker cache the gateway writes:
  `cache/gateway-models.json` under the Claude config directory (`~/.claude/cache/gateway-models.json`, or
  under `CLAUDE_CONFIG_DIR` when that is set). Claude Code reads that cache at session start, so new rows show
  only after a full restart, and only rows whose id contains `claude` or `anthropic` are kept. A row without a
  description shows Claude Code's default description, "From gateway".
- The gateway re-reads the proxy listing about once a minute and, after a failed or empty read, retries in the
  background from 1 second doubling up to 30 seconds; a failed or empty read keeps the routes it already had. The
  retry is not a promise that the proxy is up. An eligible row appears after the serving proxy lists it and the
  gateway refreshes successfully.
- Only when no usable route table exists (including after a successful but empty or entirely filtered listing)
  does the gateway fall back to `models.json` in its state directory,
  which accepts only Codex `gpt-*` ids, and then to a built-in Codex list. `status` then says
  `fallback catalog (proxy unreachable)` or `models.json catalog (proxy unreachable)`, and the picker cache is
  kept unchanged (`discovery cache: kept; ...`).
- The Anthropic catalog is refreshed in the background when a request that carries Anthropic credentials passes
  through and the cached catalog is at least an hour old; there is no timer. A cached server row older than its
  family's pin (Claude Code's `additionalModelOptionsCache` in `.claude.json`) is advertised under the same id
  as `<name> (previous)`.
- `catalog` prints the Sidequest catalog (`catalog.json` in the state directory) and refreshes it when it is
  missing or older than five minutes; `catalog --refresh` always tries. When a refresh cannot write, it says why
  on stderr, and prints the stored catalog only if one exists (`--refresh` then exits 1). With no stored catalog
  it prints `model-gateway: no catalog available yet (...)`, no document, and exits 1. `catalog --json` prints
  one compact document.

## Pins

To inspect the pin sources and the newest catalog ids:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" pin
```

To set an override (Opus as the example):

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" pin --opus 'claude-opus-5-5[1m]'
```

Clearing: this removes a saved Fable override, so Fable follows the default again:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" pin --fable default
```

The Claude aliases Opus, Sonnet and Fable are pinned to concrete ids in wired settings. `pin --opus`,
`pin --sonnet` and `pin --fable` save an override in `pins.json` in the state directory. An override wins over
the detected and catalog defaults in the gateway's own pin selection; it is not a way to change pins the user set
in their own settings files, which the gateway's pin sync and `env --remove` preserve and name
(`preserved user pins in <file>`). `default` removes the override and follows the
detected or catalog default, which only moves forward, never back. A pin change cannot alter an open session:
restart every open Claude Code session in the affected projects.

## Context window

To inspect the effective windows and their sources:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" context-window
```

To set a Codex window and a direct compaction maximum (two separate settings):

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" context-window --codex 272000
```

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" context-window --codex-compact-at 242000
```

Clearing: this removes the Codex compaction maximum set above:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" context-window --codex-compact-at cap
```

- With no arguments it reports the effective window of each backend and where it comes from (`[default]`,
  `[saved]`, or, for Codex, `[CODEX_GATEWAY_CONTEXT_WINDOW]`; a lower native session cap is reported separately
  with its source).
- Saved values live in `context-window.json` in the state directory. `--claude`, `--codex` and `--grok` each
  take `full` or a whole token count: 100000 to 1000000 for Claude, 185000 to 1000000 for the others. Defaults
  are Claude `full`, Codex 272000 and Grok `full`; existing installations keep their current policy until
  configured.
- `--claude` with a number writes `autoCompactWindow` into each project-wired `.claude/settings.local.json`, so
  a changed Claude cap needs at least one project wired at project scope (otherwise nothing is saved). It never
  writes user settings and keeps an `autoCompactWindow` the user set. Claude compact-at is unsupported.
- Without a compact-at value, the cap minus 85000 is one candidate for the compaction trigger, not necessarily
  the one that wins: `CODEX_GATEWAY_COMPACT_TRIGGER` or the backend window minus 40000 can set it lower.
  `--codex-compact-at` and `--grok-compact-at` set a direct maximum before compaction (positive whole tokens),
  and `cap` removes it; the cap and the backend window minus 40000 still limit it.
- `--codex-compact-at 242000` leaves the 272000 cap unchanged. OpenAI bills input above 272k tokens at twice
  the rate, and the crossing turn and the compaction request can still exceed 272k; never promise that this
  keeps every request below that boundary.
- `CODEX_GATEWAY_CONTEXT_WINDOW` is superseded and applies only when no Codex value is saved.
- After a change, restart the gateway with `stop` and then `start` (a plugin reload does not update the running
  gateway, and `ensure` does not start a gateway that `stop` stopped), then restart open Claude Code sessions to
  pick up a Claude change.

## Supported providers

- **Codex**, through the ChatGPT subscription that `login` signs in. `gpt-6.2-astra-ultrafast` and
  `gpt-6.2-sol-ultrafast` have no measured row: like their base ids `gpt-6.2-astra` and `gpt-6.2-sol`, they
  default to the unmeasured `920,000` (`920k`) Codex window.
- **Grok**, through the gateway's own Grok backend, which uses the Grok CLI's sign-in, and through any Grok rows
  the proxy lists.
- **Providers the installed proxy lists**, for example Google AI Ultra plan (`google-ai`), Kimi, Cursor, Muse,
  OpenCode Go, Vertex AI, a local llama-server and LM Studio. Muse rows exist only if the installed proxy
  actually lists them.
- **Google AI Ultra plan** (provider `google-ai`; its rows carry this label in the picker) serves Gemini on the
  quota of the user's Google AI Ultra subscription; it is not Vertex AI and bills no Google Cloud project. It
  needs a claude-code-proxy dev build that has the `google-ai` provider. `setup` compares the numeric version
  (`x.y.z`) that the installed proxy reports with the one of the latest release it stages, and replaces the
  installed proxy when the two differ or the installed one reports none. If that release lacks the provider,
  the replacement removes these rows until a dev build with the provider is installed again; a dev build that
  reports the release's version number is kept. Sign-in is under "Sign-in versus restart".
  When the proxy lists them, five ids have measured window policies, each advertised with a `[1m]` picker
  alias (for example `claude-google-ai/gemini-4-carbon[1m]`) and guarded by the `synthetic-413` compaction
  sentry. `google-ai/gemini-4-hydrogen`, `google-ai/gemini-4-carbon` and
  `google-ai/gemini-pro-orchestrator-carbon` have a `1,048,576` backend window (`1,000,000` advertised);
  `google-ai/gemini-4-neon` and `google-ai/gemini-pro-orchestrator-neon` have a `512,000` backend and advertised
  window (the picker spelling still carries `[1m]`). The sentry's default trigger is 40,000 tokens below the
  backend window: when the usage measured on the previous turn exceeds the trigger, the gateway can refuse the
  next turn so that Claude Code compacts. `CODEX_GATEWAY_COMPACT_TRIGGER` or a ceiling learned from an earlier
  overflow refusal can set the trigger lower. No `context-window` flag covers these rows.
  - claude-code-proxy renamed this provider from `google-ai-plan` to `google-ai` in every spelling, with no
    alias: the model ids, the proxy commands, the `googleAi` section of the proxy's `config.json` and the
    `CCP_GOOGLE_AI_*` variables. The gateway knows only the new names. A `google-ai-plan/` row that an older
    proxy build still lists is forwarded like any unknown proxy row: unmeasured, without the `[1m]` alias, the
    plan label or a sentry.
  - The Sidequest catalog slug of the Neon orchestrator changed with its id and is now
    `google-ai-gemini-pro-orch-9b9435`; repoint a configuration that still names the old slug.
- **Vertex AI Gemini 4 `-fast` names (Priority PayGo)**: for Gemini 4 Argon, Carbon, Hydrogen and Neon the
  proxy also lists a `-fast` name, bare and with the `vertex/` prefix. When both spellings are listed, the
  picker shows only the bare one, such as `claude-gemini-4-carbon-fast[1m]`; the prefixed
  `claude-vertex/gemini-4-carbon-fast[1m]` is not shown but routes when typed. A `-fast` name has no separate
  window-policy row: it keeps its model's `1,048,576` backend window (`1,000,000` advertised) and shares the
  compaction sentry and guard state with its base model within the same spelling, so a session can switch
  between `claude-gemini-4-carbon[1m]` and its `-fast` name. The bare and `vertex/` spellings keep separate
  state. On every other Gemini id `-fast` is part of the id and this Priority PayGo convention does not apply:
  the gateway leaves the suffix intact.
  - The gateway forwards the `-fast` name unchanged; the proxy, not the gateway, asks Vertex AI for Priority
    PayGo. When Vertex AI has no priority capacity, it serves and bills the request at the standard tier, and
    neither the proxy nor the gateway tells the user.
  - Priority PayGo costs more than the standard tier, so do not pick a `-fast` row for routine work. Google
    documents it for the `global`, `us` and `eu` locations, and a project with Provisioned Throughput uses that
    first.
- **Anthropic** models pass through to api.anthropic.com.

Which rows exist depends on what the installed proxy's live `/v1/models` lists and on the gateway's routing
policy, not on a changelog. Do not promise a provider or row the proxy does not list yet.

Local llama-server and LM Studio rows have a compaction sentry only for a measured window `W ≥ 32768`, with the
default derived threshold `W − min(floor(W/3), 40000)`.

A provider's own check reports `ready`, `auth-missing`, `auth-unknown`, `config-invalid` or `backend-down`.
Those are provider-specific; a failure shared by every proxy provider comes first and is reported as one of
`binary-missing`, `proxy-down`, `shim-down` or `serving-version-mismatch`. `doctor` prints one `proxy …` line
per distinct listed non-Codex provider; Codex has its own auth line. That line is
`proxy <provider> auth: <description>` (or `proxy local server:` and `proxy lmstudio server:` for the two
local engines), where the description is `authenticated`, `API key present`, the local server's details,
`MISSING (...)`, `NOT CONFIGURED (...)`, `NOT RUNNING (...)` or `status unavailable`, and it can add
`proxy local window: MISMATCH (...)`. These checks read the environment of the process that runs them, so a hook
and the running proxy can disagree when a setting exists only in one shell.

## Diagnosis

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" status   # what is running
"$HOME/.claude/model-gateway/bin/model-gateway" doctor   # full health check
"$HOME/.claude/model-gateway/bin/model-gateway" ensure   # maintain owned wiring; start an enabled, wired, not stopped gateway
```

Starting and stopping are not diagnostics. `stop` stops the gateway on purpose, and it stays stopped (across
reboots, and for `ensure` and the readiness gate) until `start`:

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" start
```

```sh
"$HOME/.claude/model-gateway/bin/model-gateway" stop
```

- `status` and `doctor` print the gateway's state as
  `shim (model router) on :<port>: <state>`, where the state is `running-ours (serving <version>)`,
  `running-foreign (PID <pid>, <owner>)`, `starting (PID <pid>)` (with ` since <time>` when known) or
  `stopped`. `status` exits 0
  only when Codex readiness is ready. `status --json` only moves its ordinary log lines to stderr; it does not
  print a JSON status document.
- `ensure` does nothing when the plugin is explicitly disabled or the gateway was stopped on purpose (it says
  `model-gateway is intentionally stopped; run start to resume.`), and it starts nothing in an unwired project.
- `doctor` marks the winning source `[effective]` among the process environment, the project's two
  settings files and the user settings, and says when project-local wiring wins over user wiring. It reports
  `wired-but-unregistered project` with `ensure` as the fix. It compares the gateway's live model ids with the
  installed policy: `live shim model ids: PASS (match the installed policy)`, a `FAIL` that names missing and
  extra ids, or `live shim model ids: unavailable (...)` when the list could not be fetched. A `PASS` does not
  prove that every model the user wants is available.
- `doctor` also runs a `/model` check against Claude Code's own rows; `ensure` records it per Claude Code version
  in `picker-guard.json` in the state directory and repeats a recorded failure as a notice.
- Logs are in `logs/` in the state directory: `guardian.log` has recovery output, `lifecycle.jsonl` has the
  bounded process evidence `doctor` summarizes, and `request-routes.jsonl` has metadata-only route records (no
  request bodies, prompts, tools or auth). Route logging is on by default; `CODEX_GATEWAY_REQUEST_LOG=0` before
  the gateway starts turns it off and `CODEX_GATEWAY_REQUEST_LOG_PATH` moves it. `request-body/` in the state
  directory is the default location (`MODEL_GATEWAY_REQUEST_BODY_DIR` moves it) of per-session high-water
  records for sessions that qualify; they hold sizes, not bodies. `worker-births/` holds the supervisor's birth
  records of its workers: ownership evidence for orphan cleanup, never permission to stop a PID by its number.
- Never print or copy `control-token` from the state directory into a conversation, request or settings file.
- Ports: gateway 18764, proxy 18765, overridden by `CODEX_GATEWAY_PORT` and `CODEX_GATEWAY_PROXY_PORT`; the env
  block and the running processes must agree.
- `upstream-unavailable`: a final Codex request failed in the last 30 seconds.
  An attributed OpenAI 401, 403, or 429 rejection enters `upstream-blocked`. A 401 or 403 stays until `setup` or a completed successful Codex
  response clears it. A 429 block expires: `upstreamBlocked.expiresAt` comes from the 429's Retry-After,
  else claude-code-proxy's usage-limit reset header, else 60 seconds, and the `doctor` message names that
  time. It lifts by itself then, or sooner on a completed successful Codex response,
  and a later rejected request can latch it again.
- A token overflow is an HTTP 413 `request_too_large` whose normalized message can contain a comparison
  `(N tokens > M tokens)`, which Claude Code parses, before the gateway diagnostic suffix
  `[model-gateway: phase …, refused by …; request … bytes, … tokens from …, limit … tokens; recovery: …]`. The
  count can come from the upstream or from the previous turn's usage. Without a count, the suffix says
  `tokens UNVERIFIED` and both fields are null. A comparison, if present, uses a placeholder; an engine overflow
  with the sentry disabled omits the comparison. Read `error.overflow.tokens` and
  `error.overflow.tokens_from` (`upstream` or `previous_turn_usage`; both can be null) for the real source. The phase is
  `first_turn` (shrink the first prompt or use a larger-window model), `continuation` (compact and retry),
  `compaction` (the summary request itself is too big) or `UNVERIFIED`; `refused_by` is `gateway_sentry` or
  `upstream`.
- When the proxy answers a Gemini request with an HTTP 400 and the gateway has not yet sent the reply's status
  line, the gateway checks the error for a context-length overflow; Gemini's
  `The input token count (N) exceeds the maximum number of tokens allowed (M)` is one of the wordings it
  recognizes. A match is answered as the same HTTP 413 `request_too_large`; a 400 without a match is not
  converted to 413. For this wording Gemini's numbers are not used: the limit is the row's configured window
  (`1,000,000` for `google-ai/gemini-4-carbon`, `512,000` for `google-ai/gemini-4-neon`), and the count is the
  previous turn's usage for that session and model when the gateway has one, or null (always null with the
  sentry disabled).
- An upload above 64 MiB is a different 413: it is refused at once with an empty body, before any model sees it.
- Codex turn with no output: claude-code-proxy answers a Codex turn that completed with no text, tool
  call, or thinking as a 503 "Codex completed without producing output". The shim answers it as an empty `end_turn`
  instead, so the session ends the turn rather than retrying into the same empty answer; the shim log records each one.
- When route telemetry is configured, a compaction's trace outcome is one of `completed`, `empty_summary`,
  `incomplete`, `aborted`, `upstream_error` or `unknown_error`; `completed` is a finished compaction, not a
  failure, and `compaction_terminal_code` says whether a real `message_stop` arrived. Without telemetry there is
  no trace. Never infer summary content or repeat prompts, raw errors, headers or credentials from diagnostics.
- When a start or stop refuses to touch a listener because its owner could not be proven in time, the message
  names the ownership probe budget (2000 ms by default) and `CODEX_GATEWAY_PROBE_TIMEOUT_MS`, which overrides
  it. The listener is left untouched.
- `leftover gateway settings: aliases pinned to <ids>, no gateway routing` (or `aliases pinned to none` when
  only discovery settings are left) names a settings file with gateway-owned entries but no gateway URL;
  `ensure` repairs it.
- A model the user expects is missing from `/model` (GPT-6 Astra, for example): check the installed proxy
  version (`doctor` prints it) and the version the running proxy serves (`setup` prints
  `proxy on disk: ...   serving: ...` when the running proxy keeps the older one). Run `setup` to fetch the
  latest proxy. If it reports that the serving proxy is still the older one, follow its guidance: on an enabled,
  wired installation run `ensure`. Check that `models` lists the row before you fully
  restart Claude Code so the picker re-reads its rows; restarting Claude Code cannot fix an old serving proxy.
  Editing `models.json` cannot add a model the proxy does not serve.

## Custom subagents on a gateway model

The `Agent` tool's `model` parameter accepts only Claude Code's own aliases. To run one subagent on a gateway
model, give it a definition file `.claude/agents/<name>.md` whose frontmatter `model:` is the exact id the
gateway advertises, start a new session, and invoke it without a `model` argument so the frontmatter applies.
The routing of that id is the gateway's normal routing; a complete spawn through this path has not been verified.

## Moving from the Node plugin

A home that still holds the Node plugin `model-gateway@eigenwise-toolshed` must be migrated offline once. Run
the Go `doctor` and `migrate` commands through the `claude-code-model-gateway` executable that `go install`
built: the stable binary may be missing, or may be the previous one, until the migration has installed it. Migration needs the normal state directory: with
`MODEL_GATEWAY_STATE_DIR` set to another directory it refuses before writing anything.

1. Close every Claude Code session.
2. Run `claude-code-model-gateway doctor`. It reports, without changing anything, a Node-managed hosts block and
   every effective or shadowed `http://api.anthropic.com` definition, each with its own remedy; `migrate` repeats
   both checks before its first change and refuses while the hosts block is present. Remove the hosts block with
   the Node version's `remote-control disable --confirm` or by hand (the Go port never writes the hosts file).
   Replace a legacy URL with the Node CLI before migrating, or with `env` after the migration commits; a
   process definition is corrected in the shell. After correcting a URL, read each shadowed shared settings file
   again: a Node write may leave the legacy value in a project's `.claude/settings.json`, and then it must be
   corrected there by hand.
3. Set the old plugin to `false` in `enabledPlugins` in all three files: `~/.claude/settings.json` and the
   current project's `.claude/settings.local.json` and `.claude/settings.json` (disable it, do not uninstall
   it). Then stop the Node gateway with its own CLI.
4. Run the migration, choosing exactly one of the two end states. To start the Go gateway afterwards:

   ```sh
   claude-code-model-gateway migrate --start --sessions-closed
   ```

   Or, instead, to leave it stopped:

   ```sh
   claude-code-model-gateway migrate --keep-stopped --sessions-closed
   ```

   `--sessions-closed` is the operator's statement that no Claude Code session is open. It is required on macOS
   and whenever the process list cannot show every session; it never overrides a session that is visible. It
   prints `migration committed: <start|keep-stopped>` on success.

To undo it, run:

```sh
claude-code-model-gateway migrate --rollback --sessions-closed
```

Rollback stops only the Go gateway the migration started and restores unchanged migration outputs. A settings
file with unrelated edits and intact migrated hooks gets a selective restore (`migration preserved edits: <path>`).
A changed owned hook or a retargeted file is reported as a conflict (`migration conflict: <path>`), as is an
independently changed launcher or binary, and left untouched; the other safe restores continue, and rollback exits
1.
It never starts or signals a Node process; it prints the commands that remain, to re-enable the old plugin and,
if the Node gateway should serve, to start it with its own CLI.

## Removed or not supported

- **Remote Control compatibility** is not ported: no `remote-control` command (it is an unknown command), no
  hosts-file writes, no port 80 listener, no `/healthz` compatibility fields and no remote-control skill. Do
  not give Remote Control advice.
- **No `restart` command** exists. Use `stop` and then `start`.
- **No release archives, `self update`, bundled binary or network installer**: install with `go install` and
  `setup`.
- **Windows** is not supported in this release.
- **Shadow serving is not available in this version.** With `MODEL_GATEWAY_SHADOW=1`, only two commands are
  available on supported platforms: `shadow preflight` inspects proposed resources, and `shadow report` reads
  existing evidence. Shadow mode refuses `serve-shim`, `serve-worker`, `stop`, `status` and `doctor` before
  accessing gateway state. Do not use shadow mode for a live account check or a pre-cutover soak.
- `serve-shim`, `serve-worker`, `readiness-gate` and `hook` are internal commands for the gateway and the
  hooks; do not run them by hand.
