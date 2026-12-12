---
name: model-gateway
description: Set up, sign in, route and diagnose the local Model Gateway that puts Codex, Grok, Vertex AI, Gemini API, Google AI Ultra plan, Ollama Cloud and other claude-code-proxy models in the Claude Code model picker. Use for gateway setup, login, model routing, missing models or failures.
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

Once `setup` has installed it, run Go gateway commands through the stable binary at its
absolute path, quoted as one shell word:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" status
```

The readiness hooks in settings and the gateway's advice use the same absolute path, not `PATH`.

- On a fresh home, build `claude-model-gateway` from a local checkout and use that executable for the first `setup`.
- For direct provider commands, use the installed proxy's quoted path, not a bare `claude-code-proxy` from `PATH`
  (see [Sign-in versus restart](#sign-in-versus-restart)).

Go state and the proxy default to `~/.claude/claude-model-gateway`. `MODEL_GATEWAY_STATE_DIR` moves both, but
not the stable binary or Claude settings. Use a clean absolute path with no `..` after a symlink. Commands that
consume gateway state or publish files refuse a nonempty override that names `~/.claude/model-gateway` by
spelling or filesystem identity:
`model-gateway: MODEL_GATEWAY_STATE_DIR must not name the legacy model-gateway directory.`
`version`, raw completion generation and `migrate` do not consume state.

For a working Node installation, keep using the Node plugin and its own commands (see "Moving from the Node plugin").
Node state stays in `~/.claude/model-gateway`. Run operator commands directly with the stable Go binary
in `~/.claude/claude-model-gateway/bin`. To upgrade without changing recorded wiring, run `setup --preserve-wiring`
on the newly built binary instead of using `~/.claude/model-gateway/update.js`. An old Go binary or readiness
hook pointing to `~/.claude/model-gateway/bin/model-gateway` is not owned by the current installation. The
exact Node hook command is `node "<expanded home>/.claude/model-gateway/model-gateway.js" readiness-gate` with
type `command` and no `args` member.

## First-time setup

1. For a fresh Go installation, build at the root of a local checkout of `github.com/zchee/claude-model-gateway`.
   Set the build version to the plugin manifest's version (`0.57.0`); setup refuses a plain development build.

   ```sh
   go build -ldflags='-X github.com/zchee/claude-model-gateway/internal/cli/version.releaseVersion=0.57.0' -o ./claude-model-gateway . &&
     GATEWAY_BIN="$PWD/claude-model-gateway"
   ```

   After the build succeeds, change to the project to be wired in the same shell and run:

   ```sh
   "$GATEWAY_BIN" setup
   ```

   `setup` installs the stable binary, usually downloads the `claude-code-proxy` release into the state
   directory's `bin` directory, and starts the gateway. For a downloaded release it verifies the checksum;
   a missing or mismatching checksum stops setup before extraction.

   On macOS and Linux, `setup`, `login` and `ensure` also accept a symlink at `bin/claude-code-proxy`.
   The caller must own both the symlink and its final target. Only the final target's POSIX permission bits
   are checked: at least one execute bit, and neither group nor other write. ACL grants and permissions on
   directories above the target are not evaluated. The target must be a regular file outside the resolved
   gateway state directory. The outside-state check assumes the target's parent directories do not change
   during inspection; the gateway does not pin the target for a later launch.
   Setup leaves the observed symlink alone during proxy installation; it may still update the gateway's own
   files independently. For an accepted link, `setup` skips the release download and prints
   `model-gateway: proxy is a symlink to "<resolved absolute target>"; leaving it unchanged.`

   If ChatGPT sign-in is missing, setup prints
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
   upgrades a release-managed proxy. Update a linked executable separately.

2. If setup says sign-in is needed, have the user complete browser sign-in:

   ```sh
   "$HOME/.claude/claude-model-gateway/bin/model-gateway" login
   ```

   On a machine without a browser, use `"$HOME/.claude/claude-model-gateway/bin/model-gateway" login --device` instead.
   After successful sign-in, run setup again:

   ```sh
   "$HOME/.claude/claude-model-gateway/bin/model-gateway" setup
   ```

3. After the project is wired, the user must fully restart the Claude Code process for this project before
   selecting a model.

The plugin is `model-gateway` in the `claude-model-gateway` marketplace, so its id in `enabledPlugins` is
`model-gateway@claude-model-gateway`; an absent entry counts as enabled. The old
`model-gateway@eigenwise-toolshed` key does not set the Go plugin's enabled state. Installing or enabling the plugin
and reloading plugins makes this skill and the plugin's hook available. It does not reload settings or the model
picker cache: wiring and new model rows still need a full restart of Claude Code.

### What the plugin's own SessionStart hook does

The plugin's hook is a read-only installation eligibility check. The shell wrapper requires a clean absolute
`HOME` and a regular executable at the expected path. Otherwise it prints one JSON notice and exits 0:
`Model Gateway binary is missing. Build claude-model-gateway from a local checkout as the README section Installation and Quick Start shows, then run its setup command through the full path of the binary you built.`
If the home uses Node, keep using Node rather than following the fresh-install guidance. On an eligible Go
home the hook exits 0 with no output. It does not load the plugin manifest, write files, start or recover the
gateway, wire a project, discover models, or change an endpoint.

SessionStart admission errors go to stderr and exit 1. Common diagnostics:

- `model-gateway: legacy installation detected; keep using the Node plugin.`: Node evidence or a readable
  unfinished or rolled-back journal blocks admission. When followed by a `model-gateway: cause:` line, read it
  for the first finding. If it reports more causes, use `model-gateway doctor` to inspect the evidence it can read.
  If either registry path fails to resolve, doctor lists no registry causes. A registration can still block
  admission if its install path is missing. Keep using Node if installed and leave the files unchanged.
- `model-gateway: configuration anchor changed; retry after initialization finishes if the layout is unchanged.`
  The hook detected a change while checking the installation or an explicit state-directory override. This can
  happen when another command creates a gateway directory during first use. The hook does not retry on its own.
  If initialization was the only change, retry once it finishes; otherwise inspect the directory layout first.
- `model-gateway: cannot publish <path>.`: The hook could not verify the named path. This diagnostic does not
  mean the hook tried to write. Inspect unreadable files, unknown launcher contents, and unsafe permissions
  with `model-gateway doctor`.

`setup`, `ensure` and the mutating `env` operations also check for a legacy installation. A committed migration
journal does not override Node evidence. Go no longer creates `~/.claude/model-gateway/model-gateway.js`,
`~/.claude/model-gateway/update.js`, or `~/.claude/toolshed/registry/model-gateway.json`. `doctor` names retired
Go compatibility files. Nothing deletes them automatically. Switch callers to the stable Go binary first and
check that no settings file names a retired file before deleting it; unregistered projects cannot be checked
by `doctor`. The supported `catalog.json` remains in the effective Go state directory.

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
  switches the endpoint. It attempts permitted wiring repairs. A repair failure is reported on stderr but does
  not block an unwired prompt.
- **disabled**: the URL is the gateway's or the legacy one, and the first settings file that holds a boolean for
  `model-gateway@claude-model-gateway` in `enabledPlugins` sets it to `false`. The gate prints
  `Model Gateway recovery is explicitly disabled; re-enable model-gateway@claude-model-gateway in enabledPlugins or unwire with env --remove.`
  on stderr, exits 0, and repairs, dials and starts nothing.
- **legacy URL**: the effective URL is the retired `http://api.anthropic.com`. Go does not serve it, so the gate
  refuses, exit 2 for a prompt and 1 otherwise, with
  `Model Gateway cannot serve the legacy endpoint http://api.anthropic.com. Use an explicit env write to switch it, or env --remove to unwire.`
  An explicit disable takes precedence over this case.
- **Node installation detected**: Go refuses before checking gateway health, repairing wiring or recovering.
  A plain refusal prints `model-gateway: legacy installation detected; keep using the Node plugin.` on stderr,
  followed by `model-gateway: cause:` when the check identified a cause. If that line reports more causes, use
  `model-gateway doctor` to inspect them. A refusal combined with another failure keeps the ordinary readiness
  guidance. The gate exits 2 for a prompt or 1 otherwise. A committed migration journal does not override Node
  evidence. An explicit disable or the legacy URL can take the earlier policy branch instead.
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
"$HOME/.claude/claude-model-gateway/bin/model-gateway" env
```

An explicit write is not additive. In the file it targets it removes `ANTHROPIC_UNIX_SOCKET` by key and replaces
conflicting entries with the gateway's, the alias pins included. A user-scope write can first move gateway entries
from the current project's shared `.claude/settings.json` to its local `.claude/settings.local.json`.

To wire this project (the standard), write its `.claude/settings.local.json`, which keeps a machine-local
endpoint out of committed files:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" env --write-project
```

To wire a shared fallback for every project instead, write `~/.claude/settings.json`. A project's own settings
win over it. This lists recorded projects whose local URL overrides the user-scoped one, without changing them:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" env --write-user
```

Adding `--reconcile` is itself the confirmation, with no further prompt: it writes the user fallback and removes
only the gateway-owned entries from those listed projects, where personal settings survive the cleanup. Run it
only when the user has decided to do that:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" env --write-user --reconcile
```

To unwire, know the effect first: `env --remove` clears the gateway-owned routing, discovery, static env values
and alias pins from both project settings files, and preserves and names pins the user set; with
`--write-user` it does the same for the user fallback. Removing project wiring can expose user wiring; an
exported process URL already wins. Unwire every scope before uninstalling the plugin. For this project:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" env --remove
```

For the user fallback:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" env --remove --write-user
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

`login` is the ChatGPT sign-in for Codex; it runs the installed proxy's Codex sign-in. For other providers, the
examples below use the proxy `setup` installs in the default state directory. For a nonempty
`MODEL_GATEWAY_STATE_DIR` override that the gateway has accepted, use the installed `bin/claude-code-proxy`
under that admitted state directory instead. The stable gateway binary and Claude settings do not move.

- **Interactive proxy sign-in** uses `<provider> auth login` (for example `kimi`, `cursor`, `muse` or `grok`).
  For Kimi with the default state directory, run:

  ```sh
  "$HOME/.claude/claude-model-gateway/bin/claude-code-proxy" kimi auth login
  ```

Google's Antigravity terms forbid third-party access to this service, including through this proxy. Google
says it can suspend or terminate accounts for such access. The supported third-party route is the Gemini API.

- **Google AI Ultra plan** (`antigravity`): if the user chooses to sign in, have them run:

  ```sh
  "$HOME/.claude/claude-model-gateway/bin/claude-code-proxy" antigravity auth login
  ```

  It opens a browser for a loopback redirect; if the browser is on another machine, the user can paste the final
  redirect URL into the proxy.
  With no proxy sign-in and `CCP_CONFIG_DIR` unset, the proxy may reuse an existing `agy` sign-in. The proxy
  uses the Antigravity CLI OAuth client by default; `CCP_ANTIGRAVITY_CLIENT_ID` and
  `CCP_ANTIGRAVITY_CLIENT_SECRET`, or `antigravity.clientId` and `antigravity.clientSecret` in the proxy's
  `config.json`, select its OAuth client. The retired provider's sign-ins are neither read nor moved.
  - `"$HOME/.claude/claude-model-gateway/bin/claude-code-proxy" antigravity auth status` checks local sign-in and
    settings without contacting Google.
    Exit `0` means there is a stored sign-in for the OAuth client in use, not that Google accepts it or that
    the plan serves the model. Exit `1` means there is no sign-in. Exit `2` means the settings are invalid or
    the sign-in cannot be used (a different OAuth client, an older DPoP-bound sign-in, or unreadable storage).
    Check the `antigravity` settings or sign in again as appropriate. A daily limit or a model outside the
    plan can return 429 with `x-should-retry: false`; choose another model or provider rather than retrying.
- **Gemini API** (`gemini`): key precedence is `CCP_GEMINI_API_KEY`, `GEMINI_API_KEY`, then `gemini.apiKey` in
  the proxy's `config.json`. Set the environment where the gateway starts; the proxy inherits it.
  `GOOGLE_API_KEY`, `CCP_GOOGLE_AI_API_KEY` and `googleAi.apiKey` are ignored. A Cloud Code PA URL is invalid
  for Gemini API settings; it belongs to `antigravity`.
- **Ollama Cloud** (`ollama`): create a key at https://ollama.com/settings/keys. The provider is on by
  default and reads `CCP_OLLAMA_API_KEY`, then `OLLAMA_API_KEY` from the gateway's starting environment,
  then `ollama.apiKey` in the proxy's `config.json`. Whitespace-only values are unset. Disable it with
  `CCP_OLLAMA_ENABLED=0` or `ollama.enabled=false`. With no key or with the provider off, the proxy lists no
  Ollama rows and sends nothing to Ollama.
- **Gemini API and Ollama Cloud status**: restart the gateway (`stop`, then `start`) after key or configuration
  changes. The local status commands check only settings and key presence; they do not expose the key, contact
  the provider, or prove the key works:

  ```sh
  "$HOME/.claude/claude-model-gateway/bin/claude-code-proxy" gemini auth status
  ```

  ```sh
  "$HOME/.claude/claude-model-gateway/bin/claude-code-proxy" ollama auth status
  ```

  Exit `0` means a key is present and settings are valid. Exit `2` with the complete stdout line
  `API key configured: false` means the key is missing. Other exit `2` results mean invalid settings (or
  Ollama Cloud is off). Correct the corresponding `gemini` or `ollama` settings, including
  `CCP_OLLAMA_BASE_URL` or `CCP_OLLAMA_ENABLED` for Ollama.
  Neither provider has an interactive sign-in.
- **OpenCode Go** has no sign-in: it needs an API key from `CCP_OPENCODE_API_KEY`, `OPENCODE_API_KEY` or
  `opencode.apiKey` in the proxy's `config.json`.
- **Vertex AI** has no proxy sign-in: it needs Google Application Default Credentials
  (`gcloud auth application-default login` or `GOOGLE_APPLICATION_CREDENTIALS`) and a Google Cloud project
  (`vertex.project` in the proxy's `config.json`, or `CCP_VERTEX_PROJECT` or `GOOGLE_CLOUD_PROJECT` in the
  gateway's starting environment). The status command checks the settings and requests a Google token:

  ```sh
  "$HOME/.claude/claude-model-gateway/bin/claude-code-proxy" vertex auth status
  ```

  Exit `1` means no token was obtained; exit `2` means invalid settings, including a missing project. The
  gateway skips the status process when no project is set. A valid token and project do not prove model access
  or a supported location.
- **A local llama-server** (`CCP_LLAMA_PORT`) needs only a server that answers.
- **LM Studio** needs its server to answer, and an API token (`CCP_LMSTUDIO_API_KEY`, `LM_API_TOKEN` or
  `lmstudio.apiKey`) only when that server requires one.

## Models and the HTTP listing

The model list is HTTP, not command output. The gateway reads the proxy's listing from its `/v1/models`
endpoint, and Claude Code discovers the gateway's rows from the gateway's own `GET /v1/models`. Superseded: the
Node documentation described the list as the output of `claude-code-proxy models`.

- `"$HOME/.claude/claude-model-gateway/bin/model-gateway" models` prints the gateway's whole `/v1/models` document.
- Claude Code fetches that listing only when it has an API-key or token credential to send. An OAuth-only
  session without a separate discovery credential does not, so it relies on the picker cache the gateway writes:
  `cache/gateway-models.json` under the Claude config directory (`~/.claude/cache/gateway-models.json`, or
  under `CLAUDE_CONFIG_DIR` when that is set). Claude Code reads that cache at session start, so new rows show
  only after a full restart, and only rows whose id contains `claude` or `anthropic` are kept. A row without a
  description shows Claude Code's default description, "From gateway". The worker and a catalog refresh can
  keep an existing cache current even from an unwired directory, but only when its `baseUrl` exactly matches
  this gateway's configured URL; without that ownership, an unwired caller creates or replaces nothing.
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
"$HOME/.claude/claude-model-gateway/bin/model-gateway" pin
```

To set an override (Opus as the example):

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" pin --opus 'claude-opus-5-5[1m]'
```

Clearing: this removes a saved Fable override, so Fable follows the default again:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" pin --fable default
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
"$HOME/.claude/claude-model-gateway/bin/model-gateway" context-window
```

To set a Codex window and a direct compaction maximum (two separate settings):

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" context-window --codex 272000
```

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" context-window --codex-compact-at 242000
```

Clearing: this removes the Codex compaction maximum set above:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" context-window --codex-compact-at cap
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
  default to the unmeasured `920,000` (`920k`) Codex window. Unversioned `gpt-` ids such as
  `gpt-daybreak-blue-latest` also use the unmeasured default; service-tier suffixes share their base model's
  compaction state. The catalog labels this one `GPT Daybreak Blue Latest`. A `-fast` name does not promise
  faster responses.
  - `gpt-6.3-astra` and `gpt-6.3-astra-fast` also use the unmeasured default. The model has no `-ultrafast`
    name.
  - `gpt-6.3-astra-persistent` and `gpt-6.3-astra-fast-persistent` select persistent reasoning, where the model
    manages its own time on a long task instead of working to a fixed reasoning budget. They are the same model
    as `gpt-6.3-astra` and share its compaction state. The gateway passes the name on unchanged; the proxy
    turns it into the reasoning setting, which then wins over `/effort`. The picker shows these names only
    when the installed proxy lists them (`"$HOME/.claude/claude-model-gateway/bin/claude-code-proxy" models`).
    - The proxy tells the model the turn's deadline only when it can read the Codex CLI's model cache
      (`$CODEX_HOME/models_cache.json`, default `~/.codex/models_cache.json`); without the cache the model
      still runs, without a deadline. The proxy keeps each turn's start in memory, so the deadline counts
      again after the proxy restarts.
    - A long reasoning stretch can outlast the proxy's five-minute header timeout. If a persistent
      request fails with a header timeout, set `CCP_CODEX_HEADER_TIMEOUT_MS` where the gateway
      starts (the proxy inherits the gateway's environment) and restart the gateway with `stop` and then
      `start`. The gateway itself waits up to one hour without a byte from the proxy.
    - `CCP_CODEX_EFFORT=persistent`, set the same way, applies persistent reasoning to every Codex request
      whose model offers it; other models keep the effort the request asked for.
  - The proxy can list a model from the Codex CLI's local model cache even when the proxy's own ChatGPT
    account cannot use it. HTTP 400 `model_not_found` with `model_not_in_accessible_catalog` is a
    model-specific entitlement failure, not an authentication rejection. Do not retry, rewrite the request,
    or sign the user in. The user can choose another model or sign the proxy in with an account that has
    access; that changes the account and usage limits for **every** Codex row.
- **Grok**, through the gateway's own Grok backend, which uses the Grok CLI's sign-in, and through any Grok rows
  the proxy lists.
- **Other providers the installed proxy lists** include Kimi, Cursor, Muse, OpenCode Go, local llama-server
  and LM Studio. `setup` can replace a dev build installed as a regular file with a release that lacks the
  provider, removing its rows; it keeps one that reports the release's numeric version. An accepted symlink
  keeps your dev build under your control. An unchanged version is picked up only when the proxy next starts;
  `ensure` can hand off the old process when the version changes. A concurrent replacement just after start
  can make the serving-version marker describe the newer build. `start`, `recover`, the supervisor, `status`,
  `doctor` and `catalog` still follow the link without checking the target's owner or mode. Check the serving
  proxy's listing, not just the binary on disk.
- **Vertex AI** (`vertex`) lists Gemini models bare and as `vertex/<id>`; when both are present, the picker
  shows only the bare form. The namespaced form still routes. Partner and deployed models use their listed
  `vertex/<publisher>/<id>` or `vertex/endpoint/<name>` spelling. For example,
  `claude-vertex/anthropic/claude-opus-5-5[1m]` goes to Vertex AI, not to native Anthropic. Unknown spellings
  that are neither listed nor in gateway policy are not proxy routes. The registered Gemini rows have a
  1,048,576-token backend window, capped at 1,000,000 in the picker. Other measured Vertex models use their
  own windows; other listed rows are unmeasured 200k rows with no synthetic-413 sentry.
  - **Priority PayGo**: the proxy lists `-fast` for Gemini 4 Argon, Carbon, Hydrogen and Neon and
    Gemini 3.8 Flash Cyber. For Carbon, the picker displays `claude-gemini-4-carbon-fast[1m]` when both
    spellings are listed; `claude-vertex/gemini-4-carbon-fast[1m]` still routes when typed. The gateway
    forwards `-fast` unchanged and the proxy requests the priority tier.
    A tier uses its base model's `[1m]` picker alias convention, 1,048,576 backend window, 1,000,000 cap and
    compaction state within the same spelling; bare and `vertex/` rows keep separate state. On any other
    Gemini id, `-fast` is part of the full id, not a tier. Priority PayGo costs more than standard and a
    `-fast` name does not promise faster responses. Google documents the tier for `global`, `us` and `eu`,
    but the model's own location restrictions still apply. Provisioned Throughput is used first if present;
    without priority capacity a request can run at standard pricing without a notice.
  - **Gemini 3.8 Flash Cyber** (`claude-gemini-3.8-flash-cyber[1m]`) needs an allowlisted Google Cloud
    project and the `global` or `us` location. The proxy can list it even if the project has no access or
    the location is unsupported. A 404 saying the model is unavailable for the project or location is not
    a sign-in failure. Confirm access with Google; neither a retry nor a different spelling grants it.
    For an allowlisted project using a single-region default, use the `CCP_VERTEX_LOCATION_OVERRIDES`
    setting (for example `CCP_VERTEX_LOCATION_OVERRIDES=google/gemini-3.8-flash-cyber=global` in the proxy's
    starting environment). This selects a supported location, not a way around the allowlist. The model's
    1,048,576 window comes from Google's model page, not a live probe or the models.dev catalog.
- **Gemini API** (`gemini`) uses Google's Interactions API and bills paid usage to the API key's Google
  Cloud project. This is neither Vertex AI nor the Google AI Ultra plan. The proxy lists
  `gemini/gemini-4-carbon`, `gemini/gemini-4-hydrogen` and `gemini/gemini-4-neon`, not `gemini/gemini-4-argon`.
  All three have a 1,048,576-token backend window from models.dev, advertise 1,000,000 and carry `[1m]`.
  Before the first response step the proxy may retry a failed request up to three times and Google may bill
  each attempt. It never retries a 429, which can mean a Gemini API spend cap rather than a rate limit.
  The exact wording of an Interactions overflow has not been observed; do not assume it becomes a 413.
- **Google AI Ultra plan** (`antigravity`) uses Cloud Code PA and the user's subscription quota, not Google
  Cloud project billing. The listed `antigravity/gemini-4-hydrogen`, `antigravity/gemini-4-carbon` and
  `antigravity/gemini-pro-orchestrator-carbon` rows have a 1,048,576-token backend window and advertise
  1,000,000. `antigravity/gemini-4-neon` and `antigravity/gemini-pro-orchestrator-neon` use 512,000 for both
  because Google's Antigravity documentation gives the smaller 512K limit. All five carry `[1m]`, not a
  guarantee of the backend window. The Orchestrator rows send one request to the selected model.
- **Retired `google-ai/` prefix**: new proxies do not list these ids. An old serving proxy can still advertise
  them, in which case they are generic unmeasured rows and should disappear after the proxy is restarted on
  the newer binary. If a retired `claude-google-ai/*` id is no longer listed, no proxy route matches and it
  falls through to native Anthropic, which does not serve that id. Repoint settings, pins, Sidequest routes
  and slugs manually only after choosing project billing (`claude-gemini/*`, e.g. slug `gemini-gemini-4-carbon`)
  or the subscription quota (`claude-antigravity/*`). The Orchestrator rows are only on the plan. There is no
  alias or automatic pin rewrite that changes which account pays.
- **Ollama Cloud** (`ollama`) is listed dynamically from Ollama's model catalog. Keep the full `ollama/`
  namespace and tag, for example `claude-ollama/gemma4:31b` (Sidequest slug `ollama-gemma4-31b`). The bare
  name may route to another provider. These are unmeasured 200k rows without a `[1m]` alias or synthetic-413
  sentry. Do not assume the real model window is 200k or that its overflow produces a gateway 413.
- **Anthropic** models pass through to api.anthropic.com. Native Mythos 5.1 and 5.2 stay on this route;
  a cached native row is not a proxy route.

Vertex AI, Gemini API and Google AI Ultra plan policy rows use the synthetic-413 sentry, normally triggered
40,000 tokens below the backend window. These windows are not live probes. `context-window` has no provider
flag for Vertex AI, Gemini API, the Google AI Ultra plan or Ollama Cloud.

Which rows exist depends on what the installed proxy's live `/v1/models` lists and on the gateway's routing
policy, not on a changelog. Do not promise a provider or row the proxy does not list yet.

Local llama-server and LM Studio rows have a compaction sentry only for a measured window `W ≥ 32768`, with the
default derived threshold `W − min(floor(W/3), 40000)`.

A provider's own check reports `ready`, `auth-missing`, `auth-unknown`, `config-invalid` or `backend-down`.
A provider status command that cannot start, exceeds its 15-second deadline or output bound, or exits with an
unrecognized status is `auth-unknown`. A shared failure takes precedence and is reported as `binary-missing`,
`proxy-down`, `shim-down` or `serving-version-mismatch`. `doctor` prints one `proxy …` line
per distinct listed non-Codex provider; Codex has its own auth line. That line is
`proxy <provider> auth: <description>` (or `proxy local server:` and `proxy lmstudio server:` for the two
local engines), where the description is `authenticated`, `API key present`, the local server's details,
`MISSING (...)`, `NOT CONFIGURED (...)`, `NOT RUNNING (...)` or `status unavailable`, and it can add
`proxy local window: MISMATCH (...)`. These checks read the environment of the process that runs them, so a hook
and the running proxy can disagree when a setting exists only in one shell.

## Diagnosis

To see what is running:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" status
```

For a full health check:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" doctor
```

On a working Go installation without unresolved migration history, follow the remedy if one is shown. If you
intend to perform maintenance on such an installation, run `ensure`. It can publish files and repair owned
wiring. It starts the gateway only if that installation is eligible, enabled, wired, and not intentionally stopped.

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" ensure
```

Starting and stopping are not diagnostics. `stop` stops the gateway on purpose, and it stays stopped (across
reboots, and for `ensure` and the readiness gate) until `start`:

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" start
```

```sh
"$HOME/.claude/claude-model-gateway/bin/model-gateway" stop
```

- `status` and `doctor` print the gateway's state as
  `shim (model router) on :<port>: <state>`, where the state is `running-ours (serving <version>)`,
  `running-foreign (PID <pid>, <owner>)`, `starting (PID <pid>)` (with ` since <time>` when known) or
  `stopped`. `status` exits 0
  only when Codex readiness is ready. `status --json` only moves its ordinary log lines to stderr; it does not
  print a JSON status document.
- The supervisor judges the proxy's liveness by its `/healthz`, which does not consult provider catalogs.
  A slow Ollama Cloud or LM Studio listing can time out the worker's `/v1/models` readiness check and report
  `proxy-down` while leaving the last usable listing in place. It does not restart a healthy proxy. If health
  also stops answering, inspect `guardian.log` for the supervisor's bounded restart attempts. Disable an
  unused dynamic provider at the proxy if its catalog repeatedly delays listings.
- **`Switched to <model> because <row> is not available` after picking a `From gateway` row**: the session
  may still be showing a retired or dropped id. An unlisted retired id takes native Anthropic fallback, not
  an automatic provider or billing change. If `doctor` reports `stale`, follow any remedy only on a working Go
  installation without unresolved migration history.
  If it reports `stored baseUrl differs from expected`, the picker rows match the live listing; a refresh from a
  wired project does not rewrite the cache solely to change `baseUrl`. The refresh can write if its computed
  picker rows differ, including rows from the saved Anthropic catalog or previous server choices. If the cache
  `matches live list`, restart Claude Code and select the current row; the session reads the cache at startup.
- `ensure` skips maintenance when the plugin is explicitly disabled. An intentional stop prevents it from
  starting the gateway (it says `model-gateway is intentionally stopped; run start to resume.`), but it can
  create directories or refuse on Node evidence before it reaches the stop check. It can maintain wiring in
  an unwired project, but does not start a gateway there. An ownership refusal during proxy launch or
  replacement exits 1 even in quiet mode.
- `doctor` marks the winning source `[effective]` among the process environment, the project's two
  settings files and the user settings, and says when project-local wiring wins over user wiring. It reports
  `wired-but-unregistered project`, but omits the Go `ensure` remedy when it identifies a Node listener.
  It compares the gateway's live model ids with the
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
- When the proxy answers a Vertex AI Gemini or Google AI Ultra plan request with an HTTP 400 before the
  gateway has sent the response status, the gateway checks the error for a context-length overflow. It
  recognizes `The input token count (N) exceeds the maximum number of tokens allowed (M)` and answers with
  HTTP 413 `request_too_large`; an unrelated 400 is not converted. For this wording the limit comes from the
  configured window (`1,000,000` for `antigravity/gemini-4-carbon`, `512,000` for `antigravity/gemini-4-neon`),
  not the text. The count is previous-turn usage for that session and model, or null (always null with the
  sentry disabled). The Gemini API's Interactions overflow wording has not been verified.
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

Migration from the Node plugin is unavailable. Keep using the Node plugin and leave its gateway running. In
normal mode every valid `migrate` invocation refuses without reading or changing the installation:
`model-gateway: migration is unavailable; keep using the Node plugin.` With `MODEL_GATEWAY_SHADOW=1`, the
shadow guard instead prints `model-gateway: command unavailable in shadow mode.` before dispatching `migrate`.
Go does not transfer Node state, use the previous shared Go layout, or provide rollback. If `doctor` reports
unfinished, conflicting or unreadable history, leave the files unchanged and inspect the history.
Do not treat `ensure`, `setup`, `pin` or `stop` as remedies for that Node installation. The
[historical migration notes](../../../docs/port/model-gateway-go-port.md#open-points-of-the-migration-command)
are not operator instructions.

## Removed or not supported

- **Remote Control compatibility** is not ported: no `remote-control` command (it is an unknown command), no
  hosts-file writes, no port 80 listener, no `/healthz` compatibility fields and no remote-control skill. Do
  not give Remote Control advice.
- **No `restart` command** exists. Use `stop` and then `start`.
- **No release archives, `self update`, bundled binary or network installer**: build from a local checkout and
  run `setup` as described in "First-time setup".
- **Windows** is not supported in this release.
- **Shadow serving is not available in this version.** With `MODEL_GATEWAY_SHADOW=1`, only two commands are
  available on supported platforms: `shadow preflight` inspects proposed resources, and `shadow report` reads
  existing evidence. Shadow mode refuses `serve-shim`, `serve-worker`, `stop`, `status` and `doctor` before
  accessing gateway state. Do not use shadow mode for a live account check or a pre-cutover soak.
- `serve-shim`, `serve-worker`, `readiness-gate` and `hook` are internal commands for the gateway and the
  hooks; do not run them by hand.
