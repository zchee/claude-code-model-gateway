# gateway-switch

A Claude Code mod in `mods/gateway-switch` that switches a running session
between its prior endpoint (normally `api.anthropic.com`) and the local
[Model Gateway](../../README.md). It attempts to switch to the gateway once
Remote Control has registered, on `/gateway on`, or as a session starts
after `/gateway setup`. It restores the prior endpoint while the gateway
does not answer.

Remote Control refuses to start in a session whose `ANTHROPIC_BASE_URL`
points anywhere but `api.anthropic.com`, and Model Gateway works by setting
that variable in the project's settings. This mod sets it on the running
process instead, after Remote Control is up, so one session can have both.

It does not replace Model Gateway. It runs the Go binary at
`~/.claude/claude-model-gateway/bin/model-gateway`, built and installed from
this repository. The mod only decides when the session uses the gateway.

## Setup

1. Build and install Model Gateway using the repository's
   [Installation and Quick Start](../../README.md#installation-and-quick-start).
   Use `setup --preserve-wiring` in place of `setup` if the mod should
   manage wiring: plain `setup` writes the project's wiring, and a session
   that starts wired cannot start Remote Control.
2. Leave `ANTHROPIC_BASE_URL` out of the settings files the project reads.
   The mod sets it on the running session.
3. In Claude Code, with this repository's marketplace added, install the mod:

   ```text
   /plugin install gateway-switch@claude-model-gateway
   ```

4. Optionally, run `/gateway setup` once in the project so that every
   session started there attempts to switch to the gateway at once (see
   [On at every start](#on-at-every-start)).

## What it does

On `session.start` it registers `/gateway` and starts a check every two
seconds. A session whose `ANTHROPIC_BASE_URL` already points elsewhere is
left alone; one already pointed at the gateway counts as wired.

- **Remote Control detection.** After Remote Control registers an
  environment, Claude Code writes `bridge-pointer.json` into the project's
  folder under `~/.claude/projects` by default (the one that holds the session's
  transcript), naming the pid of the process that owns it. The `projects`
  directory follows `CLAUDE_CONFIG_DIR` when set. Every session
  also listens on a messaging socket named after its own pid
  (`CLAUDE_CODE_MESSAGING_SOCKET`, `.../cc-socks/<pid>.sock`). When the
  pointer names this process, the mod wires the gateway.
- **Wiring.** It runs `model-gateway ensure --quiet`, reads the env block
  `model-gateway env` prints (the base URL, the fixed switches and the
  Claude alias pins), checks `/healthz`, remembers the values the session
  had, and sets the block on the process with `ANTHROPIC_BASE_URL` last.
  Claude Code builds its API client for every request and reads the
  variable each time, so the next request goes to the gateway.
  If either command cannot start or fails to finish within its time limit,
  `/gateway on` and the switch at session start name the executable and
  say it "could not be run". That message and the one for a gateway that
  does not answer say requests stay on the endpoint the session already
  used (`api.anthropic.com` if none was set). Messages about that endpoint
  show only its scheme, host and port. If `ensure --quiet` exits non-zero
  and the env step reaches a health probe that gets no answer, the message
  ends with up to two of the last non-empty lines of captured stderr,
  trimmed and joined with `; `.
- **Teammates.** Since 2.1.301 Claude Code starts a tmux teammate with every
  variable a person's plugin wrote set back to the value it had before the
  write, so `/gateway on` in a lead never reaches the teammates it spawns:
  they inherit the prior endpoint (normally `api.anthropic.com`) and a
  teammate whose agent pins a gateway model falls back to the lead's model.
  The mod has each lead publish its mode and wired env block on each change
  and makes sure its current session id has an up-to-date record before it
  spawns a teammate. Records for previous ids stay current too, since
  `/clear` gives the process a new id. The files are stored in
  `$CLAUDE_CONFIG_DIR/gateway-switch/leads/<session id>.json`, where the
  config directory defaults to `~/.claude`.
  A tmux teammate identifies its lead from `--agent-id` and
  `--parent-session-id`. When the lead is on, the teammate attempts to wire
  at session start, using the lead's block without starting the gateway CLI
  if the block is present. The first model request waits at `turn.step` for
  that attempt, and uses the gateway if it answers and wiring succeeds
  within the hook's 10-second wait limit. Without a block, the teammate runs
  the gateway CLI, which can outlast the wait.
  Subsequent checks follow the lead's changes to on or off. There is no
  initial lead-driven wiring while the lead is waiting for Remote Control
  or has no record; an already wired teammate still checks its own route.
- **Health watchdog.** Two checks in a row that get no answer within three
  seconds restore the prior endpoint (normally `api.anthropic.com`). Two
  answering checks at the same address trigger a new wiring attempt, which
  reads fresh pins from the binary unless a lead supplies its block. An
  unwired session probes the current lead block's address, if any, otherwise
  the last address it learned from the binary or the default. While that
  address is unreachable, `ensure --quiet` runs at most every 30 seconds.
  Address discovery only retries when the first attempt to read the address
  could not run the binary, no lead block is available, and the periodic
  `ensure --quiet` completes. Those retries stop once an address is learned.
  A gateway that answers with `ok: false` stays wired, since only the proxy
  behind it is down and Claude models still pass through; a toast says so once.

## `/gateway`

| Argument | Effect |
| :- | :- |
| `on` | Wires the gateway now, without waiting for Remote Control |
| `off` | Restores the remembered values and stays off, through Remote Control and gateway recovery alike |
| `rc` | Opens Claude Code's own `/remote-control` dialog from a wired session (connect, or disconnect before switching accounts), then wires the gateway again |
| `setup` | Adds a SessionStart marker to the project's `.claude/settings.local.json` so the mod attempts to wire each session at startup; does not switch the current session |
| none, or `status` | Says whether the session is waiting, following its lead, on, suspended or off |

In a teammate, `on` and `off` also stop it from following its lead.

## On at every start

`/gateway setup` adds this group to `hooks.SessionStart` in the project's
`.claude/settings.local.json`, keeping everything else the file holds, and
does nothing when the group is already there:

```json
{
  "matcher": "startup|resume|fork",
  "hooks": [
    {
      "type": "command",
      "command": ": gateway-switch turns the gateway on as each session here starts"
    }
  ]
}
```

The group marks the project; the hook itself does nothing (`:` is the
shell's no-op) and sends Claude Code nothing. As each session starts, the
mod reads the project's `.claude/settings.local.json`, and when the group
is there it attempts to wire the gateway itself, including in `claude -p`
and the Agent SDK. It does not hold `session.start`; model requests wait
for the attempt as they do in a teammate.

The mod reads the file instead of watching the hook run. Claude Code can
seat its security default plugin (`cc-plugin-sec-default`) before the
plugins a person installs: on a Team or Enterprise plan, on a machine with
managed settings or a managed MCP server file, and by default on any plan
while it cannot yet tell that neither applies, until the process ends. That plugin passes every
`classic.*` hook of theirs over, `classic.SessionStart` included. Since 2.1.304 Claude Code says so in
the transcript (`its classic.SessionStart hook was skipped.
"cc-plugin-sec-default" runs first and sent the event on past it.`), the
line earlier versions of this mod, which watched the hook, caused.

- The mod reads the file once per process: a new session (`startup`), a
  resumed one (`claude --resume`) and a forked one. `/clear`, compaction
  and `/resume` inside a running session keep the process, and with it the
  mode the session already had; a session still waiting for Remote Control
  stays waiting through them.
- Earlier versions of `/gateway setup` wrote a hook that answered
  `{"hookSpecificOutput":{"hookEventName":"SessionStart","initialUserMessage":"/gateway on"}}`.
  The mod still reads that group as the same mark, and a lead whose
  project holds it says so in a toast at start. Run `/gateway setup` again
  to replace it: Claude Code puts that message before the prompt of a
  `claude -p` run, where `/gateway on` also wires a session whose
  `ANTHROPIC_BASE_URL` points at another endpoint, and without this mod it
  answers `Unknown command`. `setup` removes the old hook, and its group
  when nothing else is left in it.
- The mod reads the file even where Claude Code does not run the hook (all
  hooks disabled, or managed settings allowing only managed hooks): the
  group is a mark the mod reads, not a hook it waits for.
- `setup` rewrites the file as two-space JSON. A change Claude Code writes
  to the same file between its read and its write (an "always allow" from
  another session in the project) is lost.
- The session attempts to wire without waiting for Remote Control. If it
  succeeds, `/remote-control` does not work directly; use `/gateway rc`
  if the prior endpoint was first-party (see
  [below](#remote-control-in-a-wired-session)).
- A tmux teammate reads the same file, and keeps following its lead instead
  of turning on by itself. A session whose `ANTHROPIC_BASE_URL` already
  points at another endpoint is left alone, as it is without the group.
- The group takes effect from the next session; `/gateway on` switches the
  current one. To stop it, delete the group from the file.

## `/remote-control` in a wired session

Claude Code enables `/remote-control` only while `ANTHROPIC_BASE_URL`
points at `api.anthropic.com`, and it rebuilds the command list only when
plugins reload. A session wired after the list was built still offers the
command, and running it answers `Unknown command: /remote-control`; after
the next reload the command is gone. Remote Control itself stays connected
while the session is wired.

`/gateway rc` works around both when the prior endpoint is first-party. It
unwires the gateway, restoring that endpoint, then runs `/reload-plugins`
to rebuild the list and runs `/remote-control`. It attempts to wire the
gateway again when the dialog closes. The health watchdog holds still
meanwhile, and a `/gateway off` during the dialog keeps the session unwired.
If the restored endpoint is not first-party, or sign-in, organization
policy or a feature flag disables Remote Control, the rebuilt list may
still have no `/remote-control`; a toast says so.

## Limits

- Remote Control detection by `bridge-pointer.json` did not fire in a live
  2.1.292 session: Claude Code connected Remote Control without writing the
  file where the mod looks (it may keep the pointer in its v5 storage). Use
  `/gateway on` once Remote Control is up.
- A request already retrying when the gateway goes down may keep retrying
  against it; requests that start after the switch go to the prior endpoint
  (normally `api.anthropic.com`).
- `claude -p` and the Agent SDK never register Remote Control. Use
  `/gateway setup` in the project so those sessions attempt to wire at startup.
- Only tmux teammates follow their lead. An in-process teammate or a
  subagent runs in the lead's own process and is wired with it.
- The plugin API has no way to delete a file, so each lead's file stays in
  `gateway-switch/leads/` under the config directory after the session
  ends; each is a few hundred bytes.
- The `turn.step` hook passes every session's model responses through the
  mod's hooks worker, whether or not the session is a teammate, because a
  hook cannot be registered for teammates alone.
- Where an organization manages Claude Code's settings, Claude Code can hold
  a write to a variable the person could not set there (the plugin API
  gained this between 2.1.296 and 2.1.301). The mod then undoes the writes
  it made, says which hold stopped it, and turns itself off; `/gateway on`
  tries again. A session that started already pointed at the gateway
  clears only the base URL on `/gateway off`, and does not notice when
  that one write is held.
- The `/model` picker shows gateway rows from Model Gateway's discovery
  cache (`~/.claude/cache/gateway-models.json`), which Claude Code reads
  only while the base URL matches it; models the gateway added since the
  cache was written appear after a session that started wired.

## Tests

From the repository root, prepare the mod's tools with `make mod-tools`,
then run `make mod-check` to type-check, validate and test the mod. The tests
in `tests/` need no live session or network access: the environment, the
Go CLI, the health endpoint, the file system and the clock are mocked.
