# Switch one machine from the checkout-run Node gateway to Go

## 1. Decide whether this procedure applies

Before stopping Node, this procedure requires the documented layout, access, evidence and recovery checks to pass; during return it permits changes only to independently verified destinations and keeps consumers offline if identity, writer exclusion, or the intended result cannot be established.

**Keep `$HOME/.claude` as it is.** A verified build of this tree supports a real directory or one caller-owned symbolic link there to a trusted directory, including on another volume. Apply the read-only checks in §2 before stopping Node. If they fail, stay on Node; do not move `.claude`, retarget it or redirect config or state to force the switch.

This manual, exclusive switch is written for the owner's macOS (darwin/arm64); the hosted macOS job (`xcode-27`) is the platform check, not a rehearsal on the owner's installation. It assumes a working installation, not setup or sign-in. There is no pre-switch shadow trial. Do not invoke shadow serving; this procedure does not depend on the binary rejecting it. The real-account observations labeled **AFTER THE SWITCH** in the [daily acceptance matrix](daily-use.md#after-the-switch) belong immediately after the switch, with the way back ready. One hosted cycle on the shared Linux test bench, without the evidence observer, migrated and rolled back the pinned Node plugin and restarted Node in four fixture layouts, both starting and keeping Go stopped. It used a stand-in proxy, not the daily checkout revision, a real account or macOS. It did not rehearse emergency restoration.

## 2. Prepare while Node still works

| Condition | GO: how observed | NO-GO: stop action |
|---|---|---|
| Paths, observation and authorization | Real config directory or verified home-level link; verified shell and source; each required row below has an available observer | Leave Node running. Do not stage anything. |

Before the window list each daily selection, required response mode and consumer, its expected result, and its available evidence source. If a required route/account, host hook or mod sequence cannot be observed, do not start the switch; use a disposable rehearsal to establish that the observation is possible. During acceptance mark each required row PASS, FAIL or INCONCLUSIVE. Only all-PASS admits ordinary sessions. FAIL, INCONCLUSIVE or missing evidence for a required row means follow §7; do not relabel a required row optional after the result. Optional untested modes and the deliberately deferred updater remain explicitly unverified.

Fix this acceptance table before any mutation; expand one row per actual model/tier, mode and applicable project. Replace descriptions with the pre-window selections and expected values; leave each outcome blank until tested. Do not record account identifiers or raw hook data here.

| Required selection or consumer | Required response mode | Expected result | Evidence source | PASS / FAIL / INCONCLUSIVE |
|---|---|---|---|---|
| Native Anthropic; Codex including required tiers; Vertex Gemini; native and proxy Grok | Record streamed and/or buffered per selection | Expected route, exact model and completed response; authorized serving account/project where required | Single-request route delta, observed client response and independent sanitized provider evidence | — |
| Codex token count | Buffered count | Integer count from the expected route | HTTP result and fresh count-path record | — |
| Public endpoints, picker, client defaults and Sidequest | HTTP and interactive | Correct serving owner, rows, selections and effective pins | Public health/models and actual client displays | — |
| Session switch, launcher, readiness gate and project hooks | Interactive startup, resume, prompt and switch | Expected effective endpoint and observed dispatch/result in each applicable scope | Sanitized host/mod activity and same-generation health | — |
| Updater (static inspection only) | File inspection | Verified Go updater and its fixed arguments | Approved installed bytes; actual execution deferred and unverified | — |

A passing guard compares selected names and filesystem identities; it neither locks them nor authorizes the next operation. Maintain one private checkpoint sheet: pre-window archive/restore drill verified → old and new scope state recorded and other writers excluded → Node stopped and complete stopped-disabled archive verified → forward issued exactly once, identity captured → verified committed owner → operator accept OR one permitted return. Mark an attempt before issuing it. No failed, interrupted, or ambiguous mutating command is repeated from this sheet. The observer for the original migrator must be in place and proven in the rehearsal before Node stops; if identity cannot be captured, stay on Node. Run all fenced commands only in this one retained project shell. Separate project terminals are for the explicitly manual per-scope inventory, edits and test clients only; do not run guarded project commands from them.

1. [ ] Verified pre-window archive, comparison and private-copy return drill.
2. [ ] Recorded old/new scope states and excluded every other writer.
3. [ ] Confirmed Node stopped and verified the stopped-disabled archive and return drill.
4. [ ] Marked the forward attempt **before** issuing it once; observer captured process identity.
5. [ ] Confirmed the committed owner, independent of the migration result.
6. [ ] Recorded all-PASS acceptance or selected the one applicable return path.

Use a dedicated **persistent Bash** shell; save original launcher/timer/watchdog states before pausing. All shell blocks below run in this same shell. Never switch this terminal to a different project. Use separate controlled clients for project acceptance. Before stopping anything, observe and privately record Node's actual Haiku/defaults, pins, model IDs, endpoint, Sidequest choices and switch mod behavior. Confirm you have permission for ensure's maintenance and a real turn on each route. If you cannot exclude another writer, stay on Node.

Use the normal state, default config, no shadow, default hosts file and no split worker/health override. This runbook deliberately refuses alternate layouts rather than silently using the wrong installation. Use canonical physical paths. Predeclare the host's **actual installed Go plugin root**, not an assumed `$REPO/plugin`; see §3. Choose a new recovery directory directly under your home. An unchanged empty or placeholder value is an error.

Set the operator inputs; check each against the independently inventoried deployment and the approved full source revision.

```bash
export REPO='<absolute Go checkout>' REV='<approved full Git SHA>' NODE_CLI='<absolute active checkout>/plugins/model-gateway/bin/model-gateway.js' PROJECT='<absolute wired project>' SAVE="$HOME/<new recovery directory>" ROOT_GO='<absolute predeclared installed plugin root>' ROOT_ACTION='<verify or stage>' CODEX='<exact daily Codex picker ID>'
```

Derive normal paths and registry inputs from the actual process configuration; an unset external cache uses the normal registry. Preserve these values for the entire window.

```bash
export STATE="$HOME/.claude/model-gateway" CANDIDATE="$SAVE/model-gateway" CONFIG_REG="$HOME/.claude/plugins/installed_plugins.json" CACHE="${CLAUDE_CODE_PLUGIN_CACHE_DIR:-$HOME/.claude/plugins}/installed_plugins.json" PUBLIC="${CODEX_GATEWAY_PORT:-18764}" PROXY="${CODEX_GATEWAY_PROXY_PORT:-18765}" ROUTES="${CODEX_GATEWAY_REQUEST_LOG_PATH:-$HOME/.claude/model-gateway/logs/request-routes.jsonl}"
```

Fix the loopback endpoint and freeze the reviewed values in this shell; do not reuse the shell if the installation or environment changes.

```bash
export BASE="http://127.0.0.1:$PUBLIC" && readonly HOME REPO REV NODE_CLI PROJECT SAVE ROOT_GO ROOT_ACTION CODEX STATE CANDIDATE CONFIG_REG CACHE PUBLIC PROXY ROUTES BASE
```

Select the independently recorded physical project and leave this terminal there; require exact equality.

```bash
cd -P -- "$PROJECT" && [[ $(pwd -P) == "$PROJECT" ]]
```

Define the read-only guard. Keep `STATE` and the default registry/log inputs in their normal `$HOME/.claude` spelling, not the physical target spelling. On a linked layout the link, real home, target and existing gateway directory must belong to the caller. Every directory visited from `/` on either route (even one left by `..`) must belong to root or the caller and must not be group- or other-writable. The link's permission bits are not directory permissions. No second link is allowed on either route. In both layouts the home and existing gateway must belong to the caller. Verify the actual operator can open the home, configuration and gateway as read-only directories, search all required routes, and write/search every destination parent needed by the procedure, or its nearest existing parent for creation. Do not apply linked-only ancestor ownership rules to a plain layout. Confirm destination volumes are writable and no effective ACL or file flag denies the required operation; uncertain access is NO GO. The guard compares names and identities at checkpoints; it does not lock them. Configure the terminal to stop on failed checkpoints.

```bash
guard() {
  python3 -I - "${1:-check}" "$(umask)" <<'CHECK'
import json, os, pathlib, pwd, re, stat, sys
E=os.environ
P=pathlib.Path
fail=lambda why: sys.exit('NO GO: '+why)
def canonical(k, value, mapping=None):
    if not value or any(c in value for c in '<>\n\r') or not value.startswith('/') or os.path.normpath(value)!=value or value.startswith('//'): fail(k)
    p=P(value)
    if mapping and (p==mapping[0] or mapping[0] in p.parents): p=mapping[1]/p.relative_to(mapping[0])
    for q in (*reversed(p.parents),p):
        try: mode=q.lstat().st_mode
        except FileNotFoundError: continue
        if stat.S_ISLNK(mode): fail('linked component '+str(q))
    return p
h=canonical('HOME',E['HOME']); config=h/'.claude'; state=config/'model-gateway'
uid=os.geteuid(); entry=config.lstat(); linked=stat.S_ISLNK(entry.st_mode); trace=[]
def identity(p,s): return [str(p),s.st_dev,s.st_ino,stat.S_IFMT(s.st_mode)]
def directory(p,owners=None):
    s=p.lstat()
    if not stat.S_ISDIR(s.st_mode) or not s.st_nlink: fail('not a real directory: '+str(p))
    if owners is not None and (s.st_uid not in owners or s.st_mode & 0o022): fail('untrusted directory: '+str(p))
    if not os.access(p,os.X_OK): fail('unsearchable directory: '+str(p))
    return identity(p,s)
def opened(p,owners=None,private=False):
    before=directory(p,owners); fd=os.open(p,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        s=os.fstat(fd)
        if identity(p,s)!=before or not os.path.samestat(s,p.lstat()) or (private and stat.S_IMODE(s.st_mode)&0o777!=0o700): fail('unusable or changed protected directory: '+str(p))
    finally: os.close(fd)
def optional(p):
    try: return p.lstat()
    except FileNotFoundError: return None
def destination(p):
    for q in (*reversed(p.parents),p):
        if optional(q) is None: break
        directory(q)
    while optional(p) is None: p=p.parent
    if not os.access(p,os.W_OK|os.X_OK): fail('cannot write/search destination: '+str(p))
def private_dir(p):
    s=optional(p)
    if s is None: destination(p.parent); return
    if not stat.S_ISDIR(s.st_mode) or s.st_uid!=uid or s.st_mode & 0o077 or not os.access(p,os.R_OK|os.W_OK|os.X_OK): fail('unusable private directory: '+str(p))
target=config; raw=None
if linked:
    if entry.st_uid!=uid or not entry.st_nlink: fail('config link owner or identity')
    for q in (*reversed(h.parents),h): trace.append(directory(q,(uid,) if q==h else (0,uid)))
    raw=os.readlink(config); target=P('/') if raw.startswith('/') else h
    for part in raw.split('/'):
        if part in ('','.'): continue
        if part=='..':
            if not os.path.samestat((target/'..').stat(),target.parent.lstat()): fail('changed physical parent: '+str(target))
            target=target.parent
        else: target=target/part
        trace.append(directory(target,(0,uid)))
layout={'entry':identity(config,entry),'link':raw,'route':trace,'target':directory(target,(uid,) if linked else None)}
mapping=(config,target)
gateway=target/'model-gateway'; layout['gateway']=directory(gateway,(uid,) if linked else None)
layout['home']=directory(h); layout['homeRoute']=[directory(q) for q in reversed(h.parents)]
if sys.argv[1]=='mapping':
    if h.lstat().st_uid!=uid or gateway.lstat().st_uid!=uid or layout!=json.loads(E['CONFIG_LAYOUT']): fail('frozen mapping or trust changed')
    raise SystemExit(0)
project=canonical('PROJECT',E['PROJECT']); repo=canonical('REPO',E['REPO']); save=canonical('SAVE',E['SAVE'])
for k in ('NODE_CLI','ROOT_GO','STATE','CANDIDATE','CACHE','CONFIG_REG','ROUTES'): canonical(k,E[k],mapping)
if uid!=os.getuid() or os.getgid()!=os.getegid() or uid==0: fail('use the ordinary unprivileged operator account')
if h.lstat().st_uid!=uid or gateway.lstat().st_uid!=uid: fail('home or gateway owner')
for d in (h,target,gateway):
    if not os.access(d,os.R_OK|os.X_OK): fail('cannot read/search directory: '+str(d))
cache=target/'cache'; births=gateway/'worker-births'; logs=gateway/'logs'
if linked:
    for d in (gateway/'bin',logs,gateway/'migration',target/'toolshed',target/'toolshed/registry',cache):
        try:
            if d==logs: opened(d)
            else: directory(d,(uid,))
        except FileNotFoundError:
            if d==cache and int(sys.argv[2],8) & 0o022 != 0o022: fail('missing cache and permissive shell umask')
    private_dir(births)
    for leaf,access in ((births/'births.lock',os.R_OK|os.W_OK),(logs/'guardian.log',os.W_OK)):
        s=optional(leaf)
        if s is not None and (not stat.S_ISREG(s.st_mode) or not os.access(leaf,access)): fail('unusable birth lock or guardian log: '+str(leaf))
for leaf in (gateway/'catalog.json',cache/'gateway-models.json'):
    s=optional(leaf)
    if s is not None and (not stat.S_ISREG(s.st_mode) or s.st_uid!=uid or s.st_mode & 0o022): fail('unsafe refresh leaf: '+str(leaf))
for d in (gateway,cache): private_dir(d/'.model-gateway-staging')
hist=gateway/'migration'
for d in (gateway/'bin',hist,target/'toolshed',target/'toolshed/registry'):
    if optional(d) is None: destination(d.parent)
    else: opened(d,(uid,))
if optional(hist) is not None:
    for d in hist.iterdir():
        if not re.fullmatch(r'[0-9]{8}T[0-9]{6}\.[0-9]{9}Z',d.name): fail('unexpected migration history')
        opened(d,(uid,),True)
        for name in ('before','after','restore'): opened(d/name,(uid,))
plugin=canonical('ROOT_GO',E['ROOT_GO'],mapping)
if E['ROOT_ACTION']=='verify':
    opened(plugin.parent); opened(plugin)
elif E['ROOT_ACTION']=='stage': destination(plugin.parent)
else: fail('ROOT_ACTION')
for d in (h,save,target,gateway,gateway/'bin',logs,hist,target/'toolshed/registry',cache,project/'.claude',canonical('ROUTES',E['ROUTES'],mapping).parent): destination(d)
if E['ROOT_ACTION']=='stage':
    for k in ('CACHE','CONFIG_REG'): destination(canonical(k,E[k],mapping).parent)
if target==save or save in target.parents or any(q==save or save in q.parents or q in save.parents for q in (gateway,canonical('ROOT_GO',E['ROOT_GO'],mapping))): fail('overlapping physical recovery location')
if str(h)!=pwd.getpwuid(os.getuid()).pw_dir or os.getcwd()!=str(project) or not repo.is_dir() or not project.is_dir(): fail('home/project/repo')
if save.parent!=h or save==h/'.claude' or any(a==save or save in a.parents or a in save.parents for a in (repo,project,state,P(E['NODE_CLI']),P(E['ROOT_GO']))): fail('recovery location')
if save.exists() and (not save.is_dir() or save.stat().st_uid!=os.getuid() or stat.S_IMODE(save.stat().st_mode)!=0o700): fail('recovery directory permissions')
if E['STATE']!=str(state) or E['CANDIDATE']!=str(save/'model-gateway') or E['CONFIG_REG']!=str(h/'.claude/plugins/installed_plugins.json'): fail('normal paths')
if not P(E['NODE_CLI']).is_file() or not E['NODE_CLI'].endswith('/bin/model-gateway.js') or not re.fullmatch('[0-9a-f]{40}',E['REV']) or not re.fullmatch(r'[A-Za-z0-9._/+\[\]-]+',E['CODEX']): fail('checkout/revision/model')
for k, expected in [('CLAUDE_CONFIG_DIR',h/'.claude'),('MODEL_GATEWAY_STATE_DIR',state),('CODEX_GATEWAY_HOSTS_FILE',P('/etc/hosts')),('CLAUDE_PLUGIN_ROOT',P(E['ROOT_GO']))]:
    if E.get(k) and E[k]!=str(expected): fail(k)
if E.get('MODEL_GATEWAY_SHADOW') or E.get('CODEX_GATEWAY_WORKER_PORT') or E.get('MODEL_GATEWAY_CLAUDE_HOME') or E.get('CODEX_GATEWAY_REQUEST_LOG')=='0': fail('shadow, split port, Node registry override, or logging disabled')
for k in ('PUBLIC','PROXY'):
    raw=E[k]; actual=E.get({'PUBLIC':'CODEX_GATEWAY_PORT','PROXY':'CODEX_GATEWAY_PROXY_PORT'}[k]) or {'PUBLIC':'18764','PROXY':'18765'}[k]
    if raw!=actual or not re.fullmatch('[1-9][0-9]{0,4}',raw) or int(raw)>65535: fail(k)
if E['PUBLIC']==E['PROXY'] or E['BASE']!='http://127.0.0.1:'+E['PUBLIC']: fail('listener collision or endpoint')
if E['CACHE']!=str(P(E.get('CLAUDE_CODE_PLUGIN_CACHE_DIR') or h/'.claude/plugins')/'installed_plugins.json') or E['ROUTES']!=(E.get('CODEX_GATEWAY_REQUEST_LOG_PATH') or str(state/'logs/request-routes.jsonl')): fail('registry or route log')
for f in (h/'.claude/settings.json',project/'.claude/settings.json',project/'.claude/settings.local.json'):
    canonical('settings',str(f),mapping)
    if f.exists() and not f.is_file(): fail('nonregular settings')
    if f.exists() and sys.argv[1]=='check': print('settings identity:',f,f.stat().st_dev,f.stat().st_ino,f.stat().st_nlink)
if sys.argv[1]=='capture': print(json.dumps(layout))
elif sys.argv[1]!='check' or layout!=json.loads(E['CONFIG_LAYOUT']): fail('configuration mapping changed; do not adopt the new target')
CHECK
}
```

Classify each path by the actions actually selected. A missing required input is NO GO. For a missing directory the selected action may create, check write/search on its nearest existing physical parent; for a verify-only operand, do not demand creation rights. Choose `ROOT_ACTION=verify` for an installed root; choose `stage` only for the separately rehearsed installation. An inspection neither needs write permission on the enclosing directory nor authorizes restoration.

| Directory opened | Selected action and required check |
|---|---|
| Home, config, gateway | Verify the mapping and the actual read-only directory opens. Only the linked route gets the additional ancestor trust checks. |
| Gateway `bin`, `migration`; config `toolshed` and `toolshed/registry` | Migration/publication: for each existing directory on either layout require caller ownership, no group/other write, and a read-only no-follow directory open matching its name. For creation, require write/search on the nearest existing parent. |
| Existing journal and its `before`, `after`, `restore` directories | Require the same no-follow opens; journal permissions must be `0700`. Do not adopt an unknown preparation or substitute a missing journal input. |
| `logs`, `worker-births`, cache staging directories | Apply the separate linked launch, birth-store and private staging conditions below. Do not run setup or its proxy staging operation in this window. |
| Installed plugin root | In verify-only mode require read/search of the root and enclosing directory, not write. Only a selected installation needs creation rights. |

For linked state, require existing worker-births to be a real, caller-owned, owner-usable directory with no group/other permission; require an existing worker-births/births.lock to be a regular caller-readable/writable non-link. Require an existing logs/guardian.log to be a regular, caller-writable non-link. Perform these checks in the read-only guard without opening the lock or writing the log. Otherwise leave Node running.

Require each existing refresh leaf to be regular, caller-owned and not writable by group/others; check effective ACLs on the leaves as well as on their directories. Under each cache parent using private staging, an existing .model-gateway-staging must be a real caller-owned, owner-usable directory with no group/other permissions. If it is absent, verify the expected initializer can create it before a required refresh; do not create anything during this check. Otherwise leave Node running.

Freeze the guard's initial mapping in the retained shell; compare the printed physical directory, link text and device/inode pairs to the operator's inventory, and identify all settings aliases.

```bash
CONFIG_LAYOUT=$(guard capture) && export CONFIG_LAYOUT && readonly CONFIG_LAYOUT && guard && printf '%s\n' "$CONFIG_LAYOUT"
```

If a route is missing, linked twice, owned by someone else or writable by group/others, leave Node running and have the owner review the path separately. On a linked layout `$STATE/worker-births` must be absent or a real directory: a link (even to an owned directory) or any other file type stops setup, ensure or nested start before the sweep. Do not delete it or run a sweep as a workaround. Other unexpected descendant links, settings aliases or a changed mapping also stop the window. If already stopped, keep writers offline; never capture a replacement mapping to make the guard pass.

The product does not inspect ACLs. **Confirm before use:** inspect effective ACLs and access on both routes, including the physical route outside the home, and exclude anyone who could replace an entry. Setup and ensure write `$STATE/catalog.json` and `$HOME/.claude/cache/gateway-models.json` by pathname; neither output is protected by the pinned directories. Check the actual cache directory, not just its parent: the physical route may be searchable even if the home is private. The guard rejects a linked or writable cache directory on the linked layout. If absent, verify the creating process's umask excludes group and other write and no inherited ACL grants write; otherwise stay on Node until the owner provides a protected directory in separate maintenance. Check the approved inputs and creation conditions against the serving service and future hook environment, not just this shell. Before each subsequent forward inspection or manual edit beneath `.claude`, rerun the full guard in the retained shell. Return uses `guard mapping` and the action-specific gates in §§7–8, not full forward readiness. Keep normal lexical names in CLI arguments, product manifests and process records. Use the recorded physical mapping for the operator’s file inspections, comparisons, archives and restoration.

Confirm before use: POSIX access checks are not an actual directory open. Verify all three opens as the unprivileged operator; require exit zero and three matching identities.

```bash
guard && python3 -I - <<'OPENS'
import json, os
from pathlib import Path
layout=json.loads(os.environ['CONFIG_LAYOUT'])
for p in (Path(os.environ['HOME']),Path(layout['target'][0]),Path(layout['gateway'][0])):
    fd=os.open(p,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        st=os.fstat(fd)
        if not os.path.samestat(st,p.lstat()): raise SystemExit('directory changed: '+str(p))
        print(p,st.st_dev,st.st_ino)
    finally: os.close(fd)
OPENS
```

Confirm before use: inspect every existing physical route component (including ones left by `..`), destination parent, staging directory and leaf, including both refresh leaves and the home link itself; for a missing entry inspect the nearest existing parent. Substitute each inventoried path in turn. Require expected owners, modes and flags, no effective or inherited grant allowing another account to replace or modify a protected entry, and no ACL denial or file flag preventing any required action. An ACL listing alone does not resolve group membership, inheritance or every effective right; have the owner establish those or leave Node running.

```bash
/bin/ls -ldeO '<absolute inventoried path>'
```

Inspect each destination volume, including recovery and the physical config target; require writable media and volume. If the utility cannot identify that mount or writability is uncertain, do not switch.

```bash
/usr/sbin/diskutil info '<mount point of destination volume>'
```

Create the private recovery directory once; an existing name is a failure, not permission to reuse evidence.

```bash
guard && (umask 077 && mkdir -m 700 "$SAVE")
```

Verify the source pin and cleanliness; any output from status, a wrong revision, or a nonzero exit blocks the build.

```bash
( actual=$(git -C "$REPO" rev-parse HEAD) && changes=$(git -C "$REPO" status --porcelain --untracked-files=normal) && [[ $actual == "$REV" && -z $changes ]] )
```

Build outside the gateway with the plugin manifest's version; use the checkout's required Go toolchain and require successful exit. A plain development build can migrate but its updater cannot self-install.

```bash
guard && ( test ! -e "$CANDIDATE" && v=$(jq -er '.version | select(test("^[0-9]+\\.[0-9]+\\.[0-9]+$"))' "$REPO/plugin/.claude-plugin/plugin.json") && GOENV=off GOWORK=off go -C "$REPO" build -mod=readonly -buildvcs=true -ldflags="-X github.com/zchee/claude-code-model-gateway/internal/cli/version.releaseVersion=$v" -o "$CANDIDATE" . )
```

Inspect build provenance; require `vcs.revision` equal to `REV` and `vcs.modified=false`, not just a matching display version.

```bash
go version -m "$CANDIDATE"
```

Check the candidate's reported version against the manifest; retain the checksum for installed-image comparison.

```bash
"$CANDIDATE" version && shasum -a 256 "$CANDIDATE"
```

## 3. Capture a restorable baseline before changing enablement or stopping Node

| Condition | GO: how observed | NO-GO: stop action |
|---|---|---|
| Original state can be recovered | Inventory reviewed; unprivileged extraction and separate private-copy return drill pass | Do not issue a success receipt; do not stop Node. |

Close every Claude Code session, including IDE, background and remote sessions, and prevent automatic relaunch. Exclude installers, updaters and other homes administering the same target. On the linked layout the detached start verifies the executable and working directory but hands them to the child by pathname; later state opens use the normal home spelling. No writer may replace the link or rename or remount any directory on those routes during the window. Check your service manager/IDE for disabled timers and active jobs; a process-name check alone cannot establish exclusivity. Do not print process arguments or the environment. Have Bash, Python 3.9+, `jq`, `curl`, `lsof`, `ps`, `pgrep`, `tar` supporting NUL input, `cmp`, `less`, `git`, `claude`, `node`, `go` and `shasum` available. Use only private local evidence; do not upload settings, logs or archives.

Check for a remaining client process; a PID means stop, and a missing match does not replace the manual inventory.

```bash
( uid=$(id -u) || exit 1; if pgrep -u "$uid" -x claude; then printf 'Claude process still present\n' >&2; exit 1; else rc=$?; [[ $rc == 1 ]] || exit "$rc"; fi )
```

Inspect **both** plugin registries locally; require at least one existing regular `installPath/bin/model-gateway.js` for the legacy key. Compare all candidates with the independently known checkout entrypoint (service definition and owning Node process); the higher-ranked cache entry can be stale. Never edit registry ordering to fix this.

```bash
python3 -I - <<'REG'
import json, os, pathlib, stat
P=pathlib.Path
for name in dict.fromkeys(os.environ[k] for k in ('CACHE','CONFIG_REG')):
    f=P(name)
    try: mode=f.lstat().st_mode
    except FileNotFoundError:
        print(f,'absent'); continue
    if not stat.S_ISREG(mode): raise SystemExit('unsafe registry: '+name)
    plugins=json.loads(f.read_bytes())['plugins']
    if not isinstance(plugins,dict): raise SystemExit('invalid plugins')
    for key,entries in plugins.items():
        if not key.startswith('model-gateway@'): continue
        if not isinstance(entries,list): raise SystemExit('invalid entries')
        for row in entries:
            root=P(row['installPath'])
            if not root.is_absolute(): raise SystemExit('relative plugin root')
            cli=root/'bin/model-gateway.js'
            try: actual=cli.resolve(strict=True); regular=stat.S_ISREG(actual.stat().st_mode)
            except FileNotFoundError: actual=None; regular=False
            print(name,key,{k:row.get(k) for k in ('version','lastUpdated','scope','projectPath','installPath')},actual,regular)
REG
```

Read the checkout's plugin version and revision, not a version inferred from a registry or a `node --version` result; retain these and its cleanliness with the baseline.

```bash
test -f "$NODE_CLI" && jq -er .version "$(dirname "$NODE_CLI")/../.claude-plugin/plugin.json" && git -C "$(dirname "$NODE_CLI")" rev-parse HEAD && git -C "$(dirname "$NODE_CLI")" status --short
```

Check Node readiness from the actual checkout. Status is not proof of all process identities, ports or the serving proxy version. Use the independent role inventory below.

```bash
node "$NODE_CLI" status
```

List registered project paths; reconcile these with both plugin registries and every other project you will open. A confirmed stale entry stays absent; a temporarily unavailable volume blocks the switch until inspected or explicitly excluded from use.

```bash
python3 -I - <<'PROJECTS'
import os,json,pathlib,stat
f=pathlib.Path(os.environ['STATE'],'wired-projects.json')
try: mode=f.lstat().st_mode
except FileNotFoundError: print('no registered projects'); raise SystemExit(0)
if not stat.S_ISREG(mode): raise SystemExit('invalid wired registry')
a=json.loads(f.read_bytes())['projects']
if not isinstance(a,list) or any(not isinstance(x,str) or not os.path.isabs(x) for x in a): raise SystemExit('invalid project entries')
for x in a: print(x)
PROJECTS
```

Check for old hosts markers or an active mapping; no relevant mapping or marker may remain. The gateway never edits hosts. If a remedy is needed, make a separate backed-up Node maintenance change (hosts first, then all effective and shadowed legacy URLs, including the shell), verify Node again and take a fresh baseline. Do not remove legitimate unrelated hosts entries.

```bash
python3 -I - <<'HOSTS'
from pathlib import Path
import hashlib,stat
hosts=Path('/etc/hosts').resolve(strict=True); st=hosts.stat(); data=hosts.read_bytes()
print('Verify only; record outside archive:',hosts,hashlib.sha256(data).hexdigest(),st.st_uid,st.st_gid,oct(stat.S_IMODE(st.st_mode)))
bad=False
for n,line in enumerate(data.decode().splitlines(),1):
    cols=line.partition('#')[0].split(); marker=any(x in line for x in ('# >>> model-gateway RC compatibility >>>','# <<< model-gateway RC compatibility <<<'))
    if marker or (cols and any(x.removesuffix('.').lower()=='api.anthropic.com' for x in cols[1:])):
        print('inspect hosts line',n); bad=True
raise SystemExit(int(bad))
HOSTS
```

**Host compatibility and consumer roots.** Host command syntax below is from Claude Code **2.1.337**. Check `claude --version`; stop on a different major/minor version. For a different patch, confirm its installed help and the [host plugin reference](https://code.claude.com/docs/en/plugins-reference). Before stopping Node, attach the version-specific instructions and rehearse add/install/enable/disable and their inverse in a disposable host profile, without production hooks, implicit updates or registry mutations. If this cannot be verified, **do not switch**. A directory marketplace is not necessarily the loaded root: the host may materialize a versioned cache copy or link, and has a fallback to the marketplace source in some layouts. Inspect the resulting host install record and actual hook resolution. Do not guess a cache path from the manifest version.

**Confirm before use:** check this installed host's local command help, scope policy, resulting root, no implicit updates/dispatch, undo path and availability of sanitized hook/mod activity. Do this on a disposable profile before stopping Node; static source cannot attest to a site's host configuration. Stop if the evidence is unavailable. Check the host version; expect `2.1.x`:

```bash
( v=$(claude --version) && printf '%s\n' "$v" && [[ $v == 2.1.* ]] )
```

Inspect the installed host plugin command tree, including marketplace and scope operations; compare with the pinned procedure.

```bash
claude plugin --help
```

Predeclare the **actual effective installed plugin root** before migration. Require that root's source/revision/manifest matches and, for ordinary breadcrumb rollback, that it is identical to the root whose pathname migration writes. Otherwise postpone or explicitly plan/test that drift as an out-of-journal/manual return. In this procedure require `$ROOT_GO` to exist with matching bytes and root spelling **before forward**: if not already installed and disabled, stage via the approved host procedure only after the pre-window snapshot, with consumers excluded. Recheck it after every host operation. A forced manual publisher call is not host evidence.

Determine and record the Node stable JS launcher's **and** old ensure hook's resolved targets **before** closing the window: evaluate all `model-gateway@…` registry keys, existing scripts, numeric version then lastUpdated, actual legacy ensure fallback to loaded root if no candidate, plus what each existing wrapper does on no match. Compare each winner's physical path/revision/hash (or explicit absence) with what was approved. A stale unapproved target is a no-go even if Node itself was started from the right checkout.

**Inventory, before any change.** Before any client or ensure, retain wanted old proxy binaries, the picker cache, catalog/Anthropic cache, and an inventory of mutable serving markers and settings. Distinguish artifacts to restore from regenerable caches and never replay PID/serving records. Obtain consent to the sweep/repair or do not switch. Include all of the following, listing originally absent paths explicitly:

| Roles | Files and reason for return |
|---|---|
| Plugin source, scopes and settings | Both plugin registries, marketplace declarations/known-marketplaces registration, root manifests/hook files, `$HOME/.claude/settings.json` and shared/local settings of each current/registered/other applicable project. Record key absence/true/false for both plugins, policy/flag overrides, original timers and hooks; compare later edits, do not overwrite whole registries. |
| Node consumer files and binaries | `$STATE/model-gateway.js`, `update.js`, `bin/model-gateway`, `bin/claude-code-proxy`, every wanted `bin/claude-code-proxy.old-*`, `$HOME/.claude/toolshed/registry/model-gateway.json`; capture both launcher targets and verified proxy image/version. |
| Settings, caches and intent | `$STATE/{wired-projects,pins,detected-pins,context-window,intentionally-stopped,catalog,anthropic-models}.json`, `$HOME/.claude/cache/gateway-models.json`, actual configured Sidequest cache(s), other mutable markers and any underlying symlink targets. Inventory PID/birth/serving records separately as observations only. Mark regenerable caches individually. |
| Hosts (verify only); migration history | Hosts is verify-only in this operation. Record its physical path, digest, owner/group, mode and relevant findings outside the restoration archive. Do not restore it or run tar as root. Include restorable leaves and explicitly identified verify-only inputs; require unprivileged comparison of both, but do not restore verify-only members. Record migration root absence/names and identity of prior terminal histories separately. |

Using a private editor create **two independent** input lists when indicated: `$SAVE/pre-window.paths.json` now and `$SAVE/stopped-disabled.paths.json` only after Node stops. Each is a JSON array of absolute literal leaf paths, including absent paths. For descendants of the home config link, use the verified **physical target** plus the relative member name (including for absent leaves); do not resolve the final leaf. Use only one spelling per directory entry. Do not put the home config link itself in either list: each snapshot separately records its literal text, its device/inode and the physical directory and route identities in `config-layout.json`. That record is for comparison, never restoration. Do not include a directory, untrusted path, credential, live PID record, or unknown link alias. Inventory all physical regular targets separately from symlink leaves, all known hard links in the same archive, and reject unknown external aliases. Record any ACL/xattr/file flags separately; if recovery depends on metadata not preserved and verified below, do not open the window. For each private edit first run `guard` in this retained shell. Use only the private snapshot, never upload it.

Use `$SAVE/<phase>.policy.json` alongside each path list. Its `roles` object has exactly one entry per absolute member: `verify` (required inspection input, never restored), or `restore` (eligible only when every return check passes). Its `actions` object maps each selected return action to a nonempty object of physical member names and access (`inspect` or `write`); include every operand of a multi-path operation. Write and independently review the required inputs and planned per-operation destinations before staging or stopping Node; missing inputs or unclassifiable effects are NO GO. Preserve the stopped-disabled inventory independently, not by changing the pre-window record.

For each physical inventory member, including absent leaves, record the actual directory-entry spelling and the device/inode of each existing physical parent; record missing parents explicitly. Reject duplicate entries reached through alternate case, normalization, or mount spelling; count distinct directory entries, not path strings, when checking link counts. Before restoring or quarantining a leaf, rewalk without following links and compare the destination parent chain with that inventory; every parent must match the applicable baseline. Stop on an unexplained substitution or unavailable volume. Treat a hard-link group as one unit: equal bytes with different destination inodes are not a match. Rebuild on the destination filesystem and verify every member and link count before reopening Node.

Before stopping Node, account for directories the selected actions can create: staged host plugin and registry paths; gateway `bin`, `migration`, preparation/journal and image directories; missing settings parents and `toolshed/registry`; startup logs, birth store, caches and private staging. Accept this recovery limit or do not open the window. The product’s rollback code is unchanged. That does not authorize bypassing a runbook check: if any required saved-parent or operand check fails, do not issue rollback. A directory absent at the applicable baseline and present on return is not a verified parent for a manual edit, restore or quarantine. Do not adopt it, take a new baseline, or try the operation in another mode. Keep consumers offline and obtain independent diagnosis.

Define one snapshot action; it validates literal member names, writes a new, never-reused directory, builds a manifest and absence list, extracts only into a fresh private directory and checks presence, bytes, mode, link text and hard-link topology there. It never hashes an extracted symlink target.

```bash
snapshot() {
  local gate=mapping
  if [[ $# == 1 ]]; then gate=check; fi
  guard "$gate" && python3 -I - "$@" <<'SNAP'
import hashlib,json,os,stat,subprocess,sys,unicodedata
from pathlib import Path
os.umask(0o077); base=Path(os.environ['SAVE']); phase=sys.argv[1]
if phase not in ('pre-window','stopped-disabled'): raise SystemExit('invalid snapshot name')
dest=base/phase; action=sys.argv[2:] or ['capture']
capture=action==['capture']; parents_file=dest/'parents.json'
if not capture and (len(action)!=2 or action[0] not in ('inspect','parents','links','operands')): raise SystemExit('invalid snapshot operation')
parents={} if capture else json.loads(parents_file.read_bytes())
ps=json.loads((base/(phase+'.paths.json')).read_bytes()) if capture else list(parents)
policy=json.loads(((base/(phase+'.policy.json')) if capture else dest/'policy.json').read_bytes())
roles=policy['roles']
if set(roles)!=set(ps) or any(v not in ('verify','restore') for v in roles.values()): raise SystemExit('invalid member roles')
if Path.cwd()!=Path(os.environ['PROJECT']) or base.parent!=Path(os.environ['HOME']) or base.is_symlink() or base.stat().st_uid!=os.geteuid() or stat.S_IMODE(base.stat().st_mode)!=0o700: raise SystemExit('retained project/home/recovery root changed')
layout=json.loads(os.environ['CONFIG_LAYOUT']); config=Path(layout['entry'][0])
if phase=='stopped-disabled' and layout!=json.loads((base/'pre-window/config-layout.json').read_bytes()): raise SystemExit('baseline configuration changed')
if not isinstance(ps,list) or not ps or len(set(ps))!=len(ps): raise SystemExit('invalid inventory')
def metadata(p):
    try: st=p.lstat()
    except FileNotFoundError: return None
    if stat.S_ISLNK(st.st_mode): value=os.readlink(p); kind='link'
    elif stat.S_ISREG(st.st_mode):
        with p.open('rb') as f:
            h=hashlib.sha256()
            for chunk in iter(lambda:f.read(1<<20),b''): h.update(chunk)
        value=h.hexdigest(); kind='file'
    else: raise SystemExit('not a leaf: '+str(p))
    return [kind,stat.S_IMODE(st.st_mode),value,st.st_dev,st.st_ino,st.st_nlink,st.st_uid,st.st_gid]
def chain(p,write=False):
    rows=[]; nearest=None; suffix=[]
    for q in (*reversed(p.parents),p):
        try: s=q.lstat()
        except FileNotFoundError: s=None
        if q!=q.parent and s is not None and q.name not in os.listdir(q.parent): raise SystemExit('use exact on-disk spelling: '+str(q))
        if q==p: break
        if s is None:
            rows.append([str(q),None]); suffix.append(q.name); continue
        if not stat.S_ISDIR(s.st_mode): raise SystemExit('substituted parent: '+str(q))
        nearest=q; suffix=[]; rows.append([str(q),[s.st_dev,s.st_ino]])
    if not nearest or not os.access(nearest,(os.W_OK if write else os.R_OK)|os.X_OK): raise SystemExit('insufficient parent access: '+str(nearest))
    last=next(v for _,v in reversed(rows) if v is not None)
    spelling=(*suffix,p.name)
    if s is None: spelling=tuple(unicodedata.normalize('NFD',part).casefold() for part in spelling)
    return rows,(*last,*spelling)
if not capture:
    mode,name=action; manifest=json.loads((dest/'manifest.json').read_bytes())
    if (dest/'success').read_text()!=phase+' comparison and return drill passed\n' or layout!=json.loads((dest/'config-layout.json').read_bytes()): raise SystemExit('baseline not verified')
    if mode=='operands':
        rights=policy['actions'][name]
        if not isinstance(rights,dict) or not rights or not set(rights)<=set(roles) or not set(rights.values())<={'inspect','write'}: raise SystemExit('invalid action inventory')
        members=list(rights)
        if name in ('start-node','status-node') and metadata(Path(os.environ['NODE_CLI']))!=json.loads((dest/'node-cli.json').read_bytes()): raise SystemExit('checkout entrypoint changed')
        if name in ('stop-go','rollback') and metadata(Path(os.environ['CANDIDATE']))!=json.loads((dest/'candidate.json').read_bytes()): raise SystemExit('candidate image changed')
    else:
        if name not in roles: raise SystemExit('unknown operand')
        members=[name]; rights={name:'write' if mode=='parents' else 'inspect'}
    if mode=='links':
        v=manifest.get(name)
        if not v or v[0]!='file': raise SystemExit('not an inventoried regular file')
        members=sorted(n for n,w in manifest.items() if w[0]=='file' and w[3:5]==v[3:5]); rights=dict.fromkeys(members,'inspect')
    seen=set(); group=set()
    for n in members:
        write=rights[n]=='write'
        if write and roles[n]=='verify': raise SystemExit('verify-only input is not a return destination: '+n)
        p=Path(n); rows,key=chain(p,write); old=parents[n]
        if mode in ('inspect','operands') and not write and (not p.is_file() or p.is_symlink() or not os.access(p,os.R_OK)): raise SystemExit('inspection input absent or unsafe: '+n)
        if roles[n]=='verify' and mode in ('inspect','operands') and metadata(p)!=manifest.get(n): raise SystemExit('verified input changed: '+n)
        if len(rows)!=len(old) or key in seen: raise SystemExit('changed or duplicate directory entry: '+n)
        seen.add(key)
        for (q,live),(saved,prior) in zip(rows,old):
            if q!=saved or live!=prior: raise SystemExit('unverified destination parent: '+q)
        if action[0]=='links':
            w=metadata(p); v=manifest[n]
            if not w or w[:3]!=v[:3] or w[5:]!=v[5:] or w[5]!=len(members): raise SystemExit('restored group differs: '+n)
            group.add(tuple(w[3:5]))
    if action[0]=='links' and len(group)!=1: raise SystemExit('equal bytes are not a hard-link group')
    print('Verified',action[0],name); raise SystemExit(0)
files={}; absent=[]; seen=set()
for n in ps:
    p=Path(n)
    if p==config or (layout['link'] is not None and config in p.parents): raise SystemExit('use physical members, never archive the config link')
    if str(p)!=n or not p.is_absolute() or n.startswith('//') or '..' in p.parts or p.parent.resolve()!=p.parent or p==base or base in p.parents: raise SystemExit('unsafe inventory path')
    if p.resolve()==Path('/etc/hosts').resolve(strict=True) or (p.exists() and p.samefile('/etc/hosts')): raise SystemExit('hosts is verify-only')
    if os.environ['ROOT_ACTION']=='verify' and Path(os.environ['ROOT_GO']).resolve() in p.parents and roles[n]!='verify': raise SystemExit('installed verification input cannot authorize a write')
    parents[n],key=chain(p,roles[n]!='verify')
    if roles[n]=='verify' and not p.is_file(): raise SystemExit('missing required verification input: '+n)
    if key in seen: raise SystemExit('duplicate physical directory entry: '+n)
    seen.add(key)
    v=metadata(p)
    if v is not None and v[3:5]==layout['entry'][1:3]: raise SystemExit('config entry is verify-only: '+n)
    if v is None: absent.append(n)
    else: files[n]=v
for n,v in files.items():
    if v[0]=='file' and sum(w[3:5]==v[3:5] for w in files.values())!=v[5]: raise SystemExit('unknown hard link: '+n)
if not files: raise SystemExit('empty snapshot')
dest.mkdir(mode=0o700); archive=dest/'files.tar'; out=dest/'comparison'; out.mkdir(mode=0o700)
(dest/'policy.json').write_text(json.dumps(policy)+'\n')
(dest/'node-cli.json').write_text(json.dumps(metadata(Path(os.environ['NODE_CLI'])))+'\n')
(dest/'candidate.json').write_text(json.dumps(metadata(Path(os.environ['CANDIDATE'])))+'\n')
parents_file.write_text(json.dumps(parents)+'\n')
(dest/'config-layout.json').write_text(json.dumps(layout)+'\n')
(dest/'manifest.json').write_text(json.dumps(files)); (dest/'absent.json').write_text(json.dumps(absent))
subprocess.run(['tar','-cf',str(archive),'-C','/','--null','-T','-'],input=b''.join(os.fsencode(n[1:])+b'\0' for n in files),check=True)
subprocess.run(['tar','-xpf',str(archive),'-C',str(out)],check=True)
aliases={}; actual=set()
for n,v in files.items():
    p=out/n[1:]; w=metadata(p)
    if w is None or w[:3]!=v[:3] or w[5]!=v[5] or w[6:]!=v[6:]: raise SystemExit('metadata mismatch: '+n)
    key=tuple(v[3:5]); val=tuple(w[3:5]); aliases.setdefault(key,val)
    if aliases[key]!=val: raise SystemExit('broken hard-link group: '+n)
    actual.add(n)
if len(set(aliases.values()))!=len(aliases): raise SystemExit('unexpected hard link')
for n in absent:
    if metadata(out/n[1:]) is not None: raise SystemExit('unexpected file: '+n)
for root,dirs,names in os.walk(out,followlinks=False):
    for name in dirs+names:
        f=Path(root,name)
        if f.is_symlink() or not f.is_dir(): actual.remove('/'+str(f.relative_to(out)))
if actual: raise SystemExit('missing archive member')
print('Comparison passed. Perform the separate private-copy return drill for',phase,'now.',flush=True)
print('Only after it passes, enter the stage name; otherwise interrupt and stay stopped:',phase,flush=True)
with open('/dev/tty') as tty:
    if tty.readline().rstrip('\n')!=phase: raise SystemExit('return drill not confirmed; no receipt')
digest=subprocess.check_output(['shasum','-a','256',str(archive)])
with (dest/'checksum').open('xb') as ck: ck.write(digest)
with (dest/'receipt.pending').open('x') as ack: ack.write(phase+' comparison and return drill passed\n')
os.rename(dest/'receipt.pending',dest/'success')
SNAP
}
```

Capture the pre-window archive and rehearse the site-specific emergency steps **on this extracted copy**, before stopping Node. The first drill uses only the extracted private copy and its manifest and absence list, not live-return modes or an existing success receipt. The new private destination is intentionally not reusable after a failure. Verify manifest/absence and original user/group/permissions on your platform; keep the target bytes of even absolute/escaping links at the separately captured relative member, never access them through the extracted link. Simulate mixed old/new files, absence and conflict handling in a separate private copy. For a linked home, model the home link and target with two private directories on the corresponding volumes; point the drill link only at the private target. Restore leaves there and verify the drill link and target directory retain their identities. Never point the drill's home config link at the live target or rename a staged file across volumes. Prohibit all service/host/process actions during the dry run. **No clean dry run, no window.**

```bash
guard && snapshot pre-window
```

Run the candidate's doctor **while Node still serves**, before any final stop; read every diagnostic, not just its exit status.

```bash
guard && ("$CANDIDATE" doctor; rc=$?; printf 'doctor exit: %s\n' "$rc"; exit "$rc")
```

The hosted fixture expected **1**, even with neither compatibility finding, because the separate Go CLI compared against Node's serving version. A positively identified pre-migration Node with qualifying history may instead waive that comparison. Require the expected Node owner, versions and healthy required routes; no unreadable/unfinished history, conflicting listener, broken registry, hosts block, legacy URL in any scope or process, unavailable required account, or unexplained failure. A waiver, or status 0, is not approval. An offline doctor after stopping Node cannot establish its previous identity.

## 4. Exclude the old writer, stop Node, prove quiescence

| Condition | GO: how observed | NO-GO: stop action |
|---|---|---|
| Safe staging and exclusive window | Pre-window success receipt, scoped inventory and disposable undo rehearsal; other writers paused; migrator identity observer tested and armed | Do not stage or stop Node. If a change was already attempted, reconcile offline; never repeat it. |

**Before changing any plugin or stopping Node**, establish the history baseline. Require no `.preparing-*`, unexpected entry, or committed/incomplete/conflicted history; only previously independently verified, terminally rolled-back histories may remain. Matching already-committed forward can return success without a new migration; fresh forward can remove unaccounted preparations. If no reviewed provenance exists for an old journal, stay on Node.

Define a read-only journal inspector. It requires regular files, final newlines, ordered sequences and matching start intent/result; it emits every row for the new attempt, not a filtered tail. It is an additional check, not a replacement for full manifest/intent validation. Preserve the old names for comparison in this shell.

```bash
history_check() {
 guard mapping >/dev/null && python3 -I - "$1" "${OLD_HISTORY-}" <<'JOURNAL'
import json,os,pathlib,re,stat,sys
root=pathlib.Path(json.loads(os.environ['CONFIG_LAYOUT'])['gateway'][0],'migration'); mode=sys.argv[1]
try: st=root.lstat()
except FileNotFoundError: ent=[]
else:
    if not stat.S_ISDIR(st.st_mode) or st.st_uid!=os.geteuid() or st.st_mode & 0o022: raise SystemExit('unsafe migration history')
    ent=list(root.iterdir())
for p in ent:
    ds=p.lstat()
    if not re.fullmatch(r'[0-9]{8}T[0-9]{6}\.[0-9]{9}Z',p.name) or not stat.S_ISDIR(ds.st_mode) or ds.st_uid!=os.geteuid() or ds.st_mode & 0o777 != 0o700: raise SystemExit('unexplained or unsafe history entry')
names=sorted(p.name for p in ent); old=json.loads(sys.argv[2]) if mode=='after' else []; new=[n for n in names if n not in old]
if mode=='after' and (not set(old)<=set(names) or len(new)!=1 or new[0]!=names[-1]): raise SystemExit('not exactly one new latest journal')
for n in (new if mode=='after' else names):
    d=root/n
    for f in ('events.jsonl','manifest.json'):
        st=(d/f).lstat()
        if not stat.S_ISREG(st.st_mode) or st.st_uid!=os.geteuid() or stat.S_IMODE(st.st_mode)!=0o600: raise SystemExit('unsafe journal member')
    manifest=json.loads((d/'manifest.json').read_bytes()); raw=(d/'events.jsonl').read_bytes()
    if not raw.endswith(b'\n'): raise SystemExit('unterminated event')
    rows=[json.loads(x) for x in raw.splitlines()]; terminal='commit' if mode=='after' else 'rolled-back'
    if not rows or any(r['seq']!=i or r['action'] not in ('intent','done') or r['op']=='conflict' for i,r in enumerate(rows,1)) or (rows[-1]['action'],rows[-1]['op'])!=('done',terminal): raise SystemExit('invalid or nonterminal history')
    if mode=='after':
        for r in rows: print({k:r[k] for k in ('seq','action','op','item','generation')})
        start=[r for r in rows if r['op']=='start']; ops=[r['op'] for r in rows]
        if manifest['endState']!='start' or [r['action'] for r in start]!=['intent','done'] or not start[0]['generation'] or start[0]['generation']!=start[1]['generation'] or any(o in ('reverse','reverse-auto','stop','restore','rolled-back') for o in ops): raise SystemExit('not a clean forward')
if mode=='before': print(json.dumps(names))
JOURNAL
}
```

Retain the checked history list. Inspect the manifests of any prior rolled-back histories independently; unexplained history means no switch.

```bash
OLD_HISTORY=$(history_check before) && readonly OLD_HISTORY && printf 'Prior terminal histories: %s\n' "$OLD_HISTORY"
```

Use separate project terminals only for manual per-scope inspection, edits and test clients, never for the following fenced commands; settings precedence is user, project, local, then flags/policy. For this example the new Go installation is **user** scoped. Change no existing registration blindly. Exact host actions for an absent registration, one operation at a time (never enabling Go for live sessions before commit):

A scope declaration is not the full blast radius of its removal. `--keep-data` preserves the persistent data directory, not necessarily saved options or secrets. Removing the last marketplace declaration can uninstall other records, clean matching settings across scopes, and delete caches, options, secrets and data. Before staging, establish from the version-matched disposable rehearsal and the operator’s inventory that no pre-existing options, secrets, data, install records or other consumers would be removed; do not inspect secret values. If this cannot be established, do not add/install on this machine. On return perform only the separately rehearsed undo for window-created state; otherwise leave it disabled and reconcile offline rather than invoking uninstall/remove. Never run a cleanup command merely because its guard succeeds.

Register only the reviewed directory as a user marketplace, if originally absent; verify its recorded source is `$REPO` and no old registration was replaced.

```bash
guard && claude plugin marketplace add "$REPO" --scope user
```

Install only the pinned local plugin with all consumers suspended; installation may enable it. Check the actual registry path, version, contents and any settings changes before continuing.

```bash
guard && claude plugin install model-gateway@claude-code-model-gateway --scope user
```

Immediately after staging and **before the final Node stop**, verify every installed plugin member against the trusted tree for relative name, file kind, expected executable/readable mode and content, without following unexpected links. This pinned plugin has no tracked symlink; a linked member is a no-go, not a same-content match. Check again before migration and after actual host activation. `diff -qr` compares contents only and is supplementary. Verify installed `model-gateway.js`, `update.js`, stable binary and their parent directories are the expected regular files/directories with the approved bytes before invoking them; the shell guard does not check those leaves. Stop rather than executing an unexplained target.

Perform the rehearsed filesystem inspection **now**: recheck `guard`, then walk `$REPO/plugin` and the physical directory corresponding to `$ROOT_GO` without following links. If the installed root is below the home config link, use the recorded physical target plus its relative suffix; the installed root itself and every component of that suffix must be real directories. Compare the complete sets of relative names (directories included), and use the §3 inspector's `lstat` method on each member. Require directories on both sides where expected; require a regular file, matching reviewed permission bits and SHA-256 on every expected file. Inspect link text with `readlink` only to diagnose a rejection; never follow it to compare bytes. Reject missing, extra, unreadable or special entries. Record the result and root pathname in the checkpoint sheet. This no-link rule applies to installed plugin code, not to separately inventoried backup leaves.

Disable the staged Go plugin until commit; confirm no active session, implicit updater or writer is running. Do not use a matching label as proof of root identity.

```bash
guard && claude plugin disable model-gateway@claude-code-model-gateway --scope user
```

Keep the legacy installation in both registries. If it was enabled at user scope, verify the retained shell, then disable **only that scope**; require an explicit false in user settings. If it was already false do not re-enable it. Absent must be recorded as absent for subsequent restoration.

Disable legacy user enablement; confirm the user settings key is false and the registry still contains the installation.

```bash
guard && claude plugin disable model-gateway@eigenwise-toolshed --scope user
```

For the other scopes, set `enabledPlugins["model-gateway@eigenwise-toolshed"]` explicitly false at user scope and each applicable project/local scope (including other wired projects and any explicit enabling override). For invoking-project scopes without an installation entry, absent is permitted if not enabled. Do not run a Claude session to make these edits. Preserve topology; if your editor breaks a hard link or follows an unexpected link, stop. Keep the Go plugin disabled until commit. Record all subsequent changes separately in the stopped-disabled snapshot below.

Use status for readiness; match each role record and fresh OS process birth/executable to its listener; compare on-disk version/hash separately, and the live proxy's recorded image/version to its actual process. The guardian equals the journal generation on Go; worker and proxy can have their own generations. Record the fresh Node identities after restart; a Node executable name alone does not identify its JS checkout. Use the approved service definition, same checkout revision, filesystem executable identity and start token; do not display arguments or process environments. Inventory **all** actual worker ports, births and descendants (including those without a listener). If a platform cannot establish this without sensitive output, keep Node serving.

Define exact-PID and listener checks. Supply each PID/port as a validated decimal literal from the private role sheet. A complete, successful OS process table establishes absence independently of an exact query's no-match exit. Validate these tools first on a known live process and known occupied port and a known unused port with sufficient visibility. An inspector error, partial table, unexplained child or inaccessible owner always stops the procedure; never signal a PID based on this list.

```bash
processes() {
  python3 -I - "$@" <<'PROC'
import os,re,subprocess,sys
phase,filename=sys.argv[1:]; raw=open(filename).read().splitlines()
if not raw or any(not re.fullmatch('[1-9][0-9]*',v) for v in raw): raise SystemExit('missing/invalid exact PID inventory')
a=subprocess.run(['ps','-A','-o','pid=,ppid=,lstart=,comm='],capture_output=True,text=True,check=True)
if a.stderr: raise SystemExit('process inspector diagnostic')
rows=[r.split(None,2) for r in a.stdout.splitlines()]; ids={r[0] for r in rows}
if not rows or any(len(r)!=3 or not r[0].isdigit() or not r[1].isdigit() for r in rows) or str(os.getpid()) not in ids or '1' not in ids: raise SystemExit('partial process inventory')
for pid in raw:
    if pid in ids:
        subprocess.run(['ps','-p',pid,'-o','pid=,ppid=,lstart=,comm='],check=True)
        if phase=='gone': raise SystemExit('recorded PID still present: resolve reuse before proceeding')
    elif phase!='gone': raise SystemExit('missing recorded process')
if phase=='gone' and any(r[1] in raw for r in rows): raise SystemExit('unaccounted child')
PROC
}
```

Define a listener check using **one validated port at a time** from the private port list (public, proxy, every actual worker/custom port). It only accepts lsof's calibrated empty-match outcome with empty output and stderr; an underprivileged or uncalibrated inspector cannot prove absence.

```bash
listeners() {
 python3 -I - "$@" <<'PORTS'
import re,subprocess,sys
mode,filename=sys.argv[1:]; ports=open(filename).read().splitlines()
if not ports: raise SystemExit('missing ports')
for p in ports:
    if not re.fullmatch('[1-9][0-9]{0,4}',p) or int(p)>65535: raise SystemExit('invalid port')
    r=subprocess.run(['lsof','-nP','-iTCP:'+p,'-sTCP:LISTEN'],capture_output=True,text=True)
    if r.stderr or (mode=='gone' and (r.returncode!=1 or r.stdout)) or (mode!='gone' and (r.returncode!=0 or not r.stdout.strip())): raise SystemExit('unverified listener: '+p)
    print(p,r.stdout.strip() or 'no listener')
PORTS
}
```

Record exact live process identities privately from the existing records and the system process inspector (PID, executable, start time/token, role, port); keep the worker's actual ephemeral port. Record private lists `$SAVE/node.pids` and `$SAVE/node.ports`, one verified decimal PID or occupied port per line. Do not use undocumented/missing records as proof that a role is absent. Validate listener owners before stopping: only the expected Node and its proxy may occupy the configured ports.

```bash
processes live "$SAVE/node.pids" && listeners live "$SAVE/node.ports"
```

Stop Node using the verified checkout, not the shared launcher or a cached registry copy; require `stopped` and exit 0.

```bash
guard && node "$NODE_CLI" stop
```

Check exact recorded PIDs, including non-listening children; expect no rows. If a PID exists, distinguish reuse with recorded start identity, never signal it by number or by name.

```bash
processes gone "$SAVE/node.pids"
```

Check public and proxy listeners again; require no rows (normally lsof exit 1 for no match), **and** check the actual worker and all custom ports the same way in the system listener inspector. Permission/inspection errors are not proof of absence.

```bash
listeners gone "$SAVE/node.ports"
```

If aborting **before migrate**, close clients without editing settings and enter §7 through `guard mapping` and the applicable operand and saved-parent gates. Use only the verified pre-window snapshot. Do not invoke migration or rollback. Determine the actual Node state, marker, writer locks and scope changes before any undo or restart. If a verified receipt or an operand check is unavailable, stay offline.

Capture the disabled/stopped files, including the new marker and installed plugin changes, using the independently reviewed stopped-disabled path list. Do not repeat the running Node status or doctor. Require both stage names to have completed all checks and the successful private-copy return drill; checksum file existence is not completion. Publish each checksum/success receipt only after the member comparison and the separate private-copy return drill for that stage succeed; a failed stage never issues a receipt and is never reused.

```bash
guard && snapshot stopped-disabled
```

## 5. Migrate once and verify the serving owner independently

| Condition | GO: how observed | NO-GO: stop action |
|---|---|---|
| Authorized first forward | Both drill receipts checked, complete installed member comparison repeated, observer armed, no prior attempt on the sheet | Do not run migrate. Use pre-migration return or §8 if an attempt may have begun. |

Immediately before migration repeat §4’s complete member-by-member lstat/mode/digest check, including the physical parent chain and no links except the separately recorded home config link; a matching manifest alone is not sufficient. Inspect the candidate's clean revision and on-disk hash again just before switching.

Optionally compare tree contents as a supplementary check only; equal output is not permission to proceed.

```bash
guard && diff -qr "$REPO/plugin" "$ROOT_GO"
```

Recheck closed sessions, no competing install lock holder or auto-launch, no unfinished or unexplained history, free ports and the doctor findings above. Verify that the already-armed observer demonstrated on the disposable rehearsal will capture the exact migrator PID and birth automatically; do not rely on someone spotting a short-lived process after pressing Return. record installations/handlers and lock owners without argv. A quiet terminal or interrupted frontend is not proof that process exited. Keep the identity with the two private snapshots. `--sessions-closed` is an attestation, not a lock. There is no `migrate preflight`. Do not run setup first, start Go by hand or remove a lock file. If the CLI stalls, do not launch another one.

Migrate from the recorded project with the matching plugin root; require exit 0 and a **new** complete commit for this attempt. On a nonzero exit, interruption or uncertain outcome, go to §8, not another migration command.

```bash
guard && (for stage in pre-window stopped-disabled; do ticket="$SAVE/$stage/success"; [[ -f $ticket && ! -L $ticket ]] && cmp "$ticket" <(printf '%s comparison and return drill passed\n' "$stage") && printf 'Verified receipt: %s comparison and return drill passed\n' "$stage" || exit 1; done) && [[ -n ${OLD_HISTORY+x} && $(history_check before) == "$OLD_HISTORY" ]] && CLAUDE_PLUGIN_ROOT="$ROOT_GO" "$CANDIDATE" migrate --start --sessions-closed
```

Compare the installed binary to the staged binary; require identical bytes.

```bash
cmp "$CANDIDATE" "$STATE/bin/model-gateway"
```

Read the new history from disk: choose **this attempt's** directory by comparing with the saved inventory, not simply the newest-looking name. Check a start intent/result with the same generation and a terminal `done` for `commit`, with no reversal, conflict or torn record.

```bash
history_check after
```

Read only identity fields from current Go records; save the role/PID/generation/start-token/image/port inventory privately as well as decimal PID and port lists `$SAVE/go.pids` and `$SAVE/go.ports`. Populate and verify these against the independent OS process and exact listener checks, not just the JSON. Include worker births, custom ports and subsequent replacements before rollback. Missing or contradictory ownership is not a pass.

```bash
jq -c '{role,pid,generation,startToken,image,port,version}' "$STATE/guardian.pid.json" "$STATE/shim.pid.json" "$STATE/proxy.pid.json"
```

Sample the public HTTP health directly, independent of migration's earlier readiness sample; require `ok`, non-draining, Codex ready, candidate worker **and** supervisor versions, matching guardian PID and the journaled generation. Check public listener PID with lsof, executable identity with the local process inspector, and ownership with status. A matching version or PID alone is insufficient.

```bash
(set -o pipefail; curl --noproxy '*' --fail --silent --show-error --max-time 10 "$BASE/healthz" | jq -e 'select(.ok == true and .draining == false and .codexReadiness.ready == true) | {version,supervisorVersion,supervisorPid,supervisorGeneration}')
```

Read Go status for public holder/readiness only, and separately verify the worker/proxy records, executable birth and listeners. A foreign, unknown or legacy holder blocks acceptance.

```bash
"$CANDIDATE" status && processes live "$SAVE/go.pids" && listeners live "$SAVE/go.ports"
```

## 6. Accept the daily routes before admitting other sessions

| Condition | GO: how observed | NO-GO: stop action |
|---|---|---|
| Committed owner, trusted launchers and observable acceptance | Journal, independently identified process, verified installed bytes, and §2 evidence table | Keep ordinary clients closed; follow §7 on a failed or inconclusive required row. |

Before the host or switch can execute installed code, use the §3 filesystem inspection method from the root of each parent chain to `$STATE/model-gateway.js`, `$STATE/update.js` and `$STATE/bin/model-gateway`. Recheck the home mapping, then require real, trusted directories along the physical route from the recorded target to each leaf and regular readable files with approved modes (executable binary), and compare the launcher/updater digests to the independently approved Go publisher images and the binary to `$CANDIDATE`. If anything differs, do not activate or invoke a target. Repeat this check after publication and before each launcher/updater or stable binary invocation; a spelling check or recursive diff does not prove identity.

Keep other clients and automatic updates paused. Enable only the staged, verified Go installation. Recheck the effective host root in the installed registry and the first real host hook; decline if this would fetch different code. If you cannot identify the plugin or client endpoint, stop here.

Enable the staged user-scope Go plugin; require the original Node plugin to remain disabled everywhere and the host to resolve `$ROOT_GO`.

```bash
guard && claude plugin enable model-gateway@claude-code-model-gateway --scope user
```

Immediately after actual host activation repeat §4's full no-follow member inventory at the root actually resolved by the host, including kinds, modes, bytes and any missing/extra entry. Stop if that root differs from the approved pathname or payload. Before any further stable launcher or binary call repeat the parent/leaf check above.

Open one controlled wired session. Observe its real SessionStart dispatch of the Go plugin's shell hook from that installed root and its exit result (not a manually forced publication). Inspect both launchers and the private breadcrumb: `root` must equal `$ROOT_GO`, `version` the approved manifest, and `catalog.path` `$STATE/catalog.json`; a recorded future-schema breadcrumb is intentionally preserved unchanged. Require the stable binary target and unchanged old-writer exclusion.

List the public models; require nonempty IDs for the daily families. Recheck health/identity from §5; neither endpoint demonstrates entitlement.

```bash
(set -o pipefail; curl --noproxy '*' --fail --silent --show-error --max-time 15 "$BASE/v1/models" | jq -er '.data | if type=="array" and length>0 and all(.[];.id|type=="string" and length>0) then .[].id else error("missing model IDs") end')
```

Define the route observation once, before sending traffic. Confirm the worker actually uses the configured `ROUTES` and has logging enabled. The file must be an existing regular private log with a complete last line. Do not display historical records. Rotation, truncation, ambiguous rows or concurrent traffic invalidate the observation; do not blindly repeat an inference.

```bash
route_delta() {
 python3 -I - "$@" <<'DELTA'
import hashlib,json,os,stat,sys
args=sys.argv[1:]; path=os.environ['ROUTES']; fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
with os.fdopen(fd,'rb') as f:
    s=os.fstat(f.fileno()); end=s.st_size
    if not stat.S_ISREG(s.st_mode): raise SystemExit('not regular log')
    def boundary(n):
        f.seek(max(0,n-256)); b=f.read(min(n,256)); return hashlib.sha256(b).hexdigest()
    if args==['mark']:
        if end and (f.seek(end-1),f.read(1))[1]!=b'\n': raise SystemExit('partial record')
        print(s.st_dev,s.st_ino,end,boundary(end)); raise SystemExit
    dev,ino,pos,h=args[1].split(); pos=int(pos)
    if (s.st_dev,s.st_ino)!=(int(dev),int(ino)) or end<=pos or boundary(pos)!=h: raise SystemExit('rotated, truncated or no append')
    f.seek(pos); raw=f.read(end-pos); now=os.stat(path,follow_symlinks=False)
    if (now.st_dev,now.st_ino,now.st_size)!=(s.st_dev,s.st_ino,end) or not raw.endswith(b'\n'): raise SystemExit('log changed or incomplete')
    rows=[json.loads(line) for line in raw.splitlines()]
    for row in rows: print({k:row.get(k) for k in ('backend','model','path','via','effort')})
    if len(rows)!=1 or rows[0].get('path')!=args[2]: raise SystemExit('ambiguous or wrong request path')
DELTA
}
```

Immediately before **each** turn and again immediately before the count call, mark current file identity/length. Stop on any error; do not reuse a prior mark.

```bash
MARK=$(route_delta mark) && test -n "$MARK"
```

1. **Picker:** In the controlled wired client, open `/model` and the installed Sidequest picker. Check the actual displayed IDs, `[1m]` and tier spellings, effective client-owned Haiku selection and saved pins. A cached row, catalog label or selected alias is not evidence that a turn reached a provider.
2. **Real turns:** For each row below open `/model`, select the actual daily ID, then submit **“Reply only with OK; do not use tools.”** Wait for completion and correlate the new route record before proceeding. Use a throwaway conversation per selection. Require completed output **and** the expected effective model/backend; never infer the answering model from what it says about itself. Test each distinct selection you depend on, not just one representative of a provider.

| Order | Select | What passes |
|---|---|---|
| Native Anthropic | A native Claude ID, not a gateway alias pinned to Codex | Response completes; route backend `anthropic`, model is the native ID. |
| Codex | Daily GPT ID, the required tiered spelling, and Daybreak if used | Each completes via `codex` with its effective ID, tier preserved. A listed row followed by model-specific 400 fails that selection; no automatic login, retry, or lower-tier substitution. |
| Vertex Gemini | Actual daily Vertex Gemini selection, including a required fast spelling | Completes on the intended Vertex project/account and exact upstream tier, not Gemini API or Google AI subscription. Confirm the intended project/account with independent sanitized serving-side evidence. Configured project and logged model/backend are not serving identity: without that evidence mark Vertex **inconclusive**, not passed. |
| Grok | Base Grok, then its Fast row if used | Base completes through native Grok translation (`grok`, direct); Fast completes through the Grok proxy route with its own model. A base success does not cover Fast. |

Inspect only selected metadata after each turn, locally; a route record shows dispatch, not completion. Match the new entry to this single test and check for unexpected fallback or replay.

```bash
route_delta read "$MARK" /v1/messages
```

Count tokens through the public gateway using the selected Codex ID; require a successful response with a nonnegative integer `input_tokens` and matching new `/v1/messages/count_tokens` route, not a generation reply. Do not add real credentials to the command or paste raw output into a report.

Before any actual request, run the same `guard` and acquire a fresh mark. Check this count call against a new boundary; an old mark from the preceding messages turn is invalid.

```bash
guard && MARK=$(route_delta mark) && test -n "$MARK"
```

Submit the one count request and require a typed count; immediately inspect its delta in the next block.

```bash
guard && (set -o pipefail; jq -nc --arg model "$CODEX" '{model:$model,messages:[{role:"user",content:"hello"}]}' | curl --noproxy '*' --fail --silent --show-error --max-time 30 -H 'content-type: application/json' -H 'anthropic-version: 2023-06-01' --data-binary @- "$BASE/v1/messages/count_tokens" | jq -e '.input_tokens | select(type=="number" and .>=0 and floor==.)')
```

Read the fresh count observation; require the expected Codex backend, model, exact path, one completed HTTP result and no extra row. The audit contains no provider identity or completion status. A missing `via` is valid for direct proxy traffic; do not equate `via` with transport. For streaming coverage observe a real incremental `/v1/messages` response; to claim buffered coverage also obtain an independent nonstreaming client response with its own mark. Otherwise record that mode unverified.

```bash
route_delta read "$MARK" /v1/messages/count_tokens
```

Run the session switch's first command via the installed JS launcher; check the embedded JSON block for the normal loopback URL, discovery and expected pins. The whole output need not be JSON.

```bash
node "$STATE/model-gateway.js" env
```

Run its second command only after accepting the sweep/repair. After ensure reject bypassed, unwired, missing, failed, still-starting or replacement-generation outcomes even at status 0; compare each changed file to the inventory. It can delete wanted old proxy binaries, change the picker, repair settings or restart processes. Empty output can mean no notices; nonempty stdout must be one hook JSON document. Separately toggle the real session switch in the controlled client and observe sanitized dispatch of `env` → `ensure --quiet` → same-instance health, endpoint/pins, result and guardian generation. Three manual calls do not exercise the mod. If its sequence is not observable, mark unverified.

```bash
guard && node "$STATE/model-gateway.js" ensure --quiet
```

Exercise the prompt readiness gate from the wired project; expect silent exit 0 on the same healthy generation. A skipped unwired gate is not acceptance.

```bash
guard && (set -o pipefail; printf '%s' '{"hook_event_name":"UserPromptSubmit"}' | "$STATE/bin/model-gateway" readiness-gate)
```

**Updater:** During the rollback window inspect its installed dispatch, **do not execute it as a smoke test**. Require the stable Go binary and fixed `setup --preserve-wiring` arguments, not the Node registry selector. Running setup can fetch/replace the proxy or change the generation, both outside rollback's guarantee. Leave automated updates suspended. Actual updater execution on this machine remains unverified until a separately approved maintenance window with a fresh backup.

Inspect the installed updater's target and arguments; compare the full small launcher against the canonical Go publisher, not just a matching substring.

```bash
less "$STATE/update.js"
```

**Project hooks:** Record expected client-owned Haiku/defaults, pin values, effective endpoint, model IDs and switch/Sidequest behavior on Node before closing it. A successful turn is not evidence a hook ran: observe sanitized host dispatch/result per SessionStart startup/resume and UserPromptSubmit, exactly once in each applicable project, and static settings for expected non-dispatch separately. In a separate client, open a new session, submit the harmless prompt, exit, resume that conversation and submit again. Inspect the host's hook activity for the script, event/source, result and actual installed plugin root without copying session identifiers, input, environment or raw debug logs. A host SessionStart can also have `clear` and `compact` sources; an unfiltered plugin publisher differs from a project gate with a startup/resume matcher. Do not require a disabled/unwired project to run a wired hook or open an unavailable project. If the host cannot expose sanitized dispatch/result, mark the observation **unverified**. Check endpoint, unchanged generation and both publishers after each applicable project. Run doctor once more and examine launcher/hook residue even if exit 0.

Check the accepted Go instance for readiness, version mismatch, stale launcher and hook diagnostics; require no unexplained errors or residue.

```bash
"$CANDIDATE" doctor
```

No repository test proves these real-account turns, effective client/Haiku defaults, Sidequest UI, switch mod parsing/sequence, or hooks in **every** real registered project. Fixtures exercise the gateway-side contracts separately.

## 7. If acceptance fails: choose the way back

Close clients and pause consumers without writing configuration. Before any manual scope change, journal inspection through the home name, stop or restore, recheck the frozen mapping in the retained shell. If it differs or cannot be verified, do not edit either target, signal through these paths, recapture the mapping or launch either gateway. Keep consumers offline and obtain independent recovery help. A failed forward-only cache or staging check never authorizes forward progress or use of that destination, and does not prohibit independent recovery of other verified destinations.

Check the frozen mapping before the first action; stop on any failure.

```bash
guard mapping
```
The product’s rollback code is unchanged. That does not authorize bypassing a runbook check: if any required saved-parent or operand check fails, do not issue rollback. A directory absent at the applicable baseline and present on return is not a verified parent for a manual edit, restore or quarantine. Do not adopt it, take a new baseline, or try the operation in another mode. Keep consumers offline and obtain independent diagnosis.

For a **successful forward only**, apply this read-only comparison before any return-time scope edit that could affect a journaled file. Use only the independently identified, intact, terminally committed journal of this successful forward attempt. With all writers excluded, compare every inventoried journal destination to its expected post-migration state. The authority is `manifest.json` → `items[].after` (kind, permission mode and SHA-256), and for a regular after-image the verified `after/<decimal item id>` blob. Check the item’s path, resolved target, link/alias bindings and applicable hard-link relationships against the independently verified inventory; an absent expected image means the live entry must be absent. An unrecognized destination, unreadable or unverifiable evidence, changed binding, or mismatch is a stop, whatever its cause. Do not run rollback, overwrite the file or merge it by hand. Only if every comparison and the existing process/journal/parent gates pass may the operator issue rollback once; verify the resulting baseline groups strictly.

For an unjournaled settings or registration file, or an abort before migration, there is no migration after-image. Undo only an independently evidenced window-created scope change whose entire current input is the expected one. If later edits or an unexplained difference would need reconciliation, do not write; keep consumers offline. Apply this gate before any manual undo or host uninstall/remove that would write the file. A failed, interrupted or ambiguous attempt goes directly to §8; perform no scope edit.

Before each scoped file edit, restore or quarantine, choose the applicable saved phase and its exact physical member. Before a return operation that can change several destinations, check all affected parents while other writers remain excluded. Before each inspection, verify its physical member with `snapshot` in `inspect` mode. Before a host, process or journal action, use its reviewed `operands` map; preserve all identity, lock, journal, scope and quiescence requirements. Missing evidence means no action. Set `RETURN_PHASE` to `pre-window` for a pre-migration abort, otherwise to the independently selected verified baseline for that action. Preserve hard-link groups as units, not individual byte matches.

Verify the destination parents immediately before each action; replace both placeholders and require `Verified parents` for that member, otherwise make no change.

```bash
snapshot '<pre-window or stopped-disabled>' parents '<absolute physical inventory member>'
```

| Condition | GO: how observed | NO-GO: stop action |
|---|---|---|
| One permitted return identified | Scope-by-scope disable verified; original writer gone; intact commit for normal return, or rehearsed emergency preconditions | Keep consumers offline; no second migration or automatic cleanup. |

**Stop admitting traffic immediately** on wrong or unknown owner, version or generation; an unexplained duplicate/replay; a failed required route; broken launcher/hook; or settings conflict. Close test sessions. Inspect current scoped settings against the sheet and manually disable only Go enablements made for this window, verifying the effective result at each applicable scope before return. Never blanket-disable other scopes or uninstall either plugin as a substitute. Keep all consumers offline. Do not change login, run setup, force a kill or repeatedly restart in hopes of getting a pass.

A quiet terminal, lock pathname, missing listener or interrupted caller is not proof the first migrator has exited. Before any return-time stop or file restoration, independently establish that the exact migrator and all installers/handlers are gone, their locks are released, no new child can appear and writers remain excluded. If uncertain stay offline; never start rollback or restore alongside an in-flight command. Record the exact CLI birth/PID when launching from the terminal's job/process inspector; verify lock holders by open-file identity, not by deleting the lock path. If no reliable inventory was obtained, do not attempt a manual return.

**Normal rollback — only after an unambiguously completed forward commit.** Refresh the current PID/port inventory before issuing rollback. A replacement generation, unexplained writer or unresolved file change is a reason to stay offline and reconcile, not to stop a stranger. Run once from the same project/home with the retained candidate.

Use only the independently identified, intact, terminally committed journal of this successful forward attempt. With all writers excluded, compare every inventoried journal destination to its expected post-migration state. The authority is `manifest.json` → `items[].after` (kind, permission mode and SHA-256), and for a regular after-image the verified `after/<decimal item id>` blob. Check the item’s path, resolved target, link/alias bindings and applicable hard-link relationships against the independently verified inventory; an absent expected image means the live entry must be absent. An unrecognized destination, unreadable or unverifiable evidence, changed binding, or mismatch is a stop, whatever its cause. Do not run rollback, overwrite the file or merge it by hand. Only if every comparison and the existing process/journal/parent gates pass may the operator issue rollback once; verify the resulting baseline groups strictly.

Roll back the committed attempt; require clean completion and a terminal `rolled-back` result. Do not execute the printed blanket enable commands or cached Node CLI suggestion.

```bash
snapshot stopped-disabled operands rollback && history_check after && "$CANDIDATE" migrate --rollback --sessions-closed
```

Verify each recorded Go process actually exited; no rows expected. Resolve PID reuse from recorded executable/start identity. Also inspect births and any children without a listener. **If you cannot prove they are gone, do not start Node.**

```bash
processes gone "$SAVE/go.pids"
```

Check listener absence independently; require both defaults/configured ports and every recorded worker port vacant, including any replacement worker's port.

```bash
listeners gone "$SAVE/go.ports"
```

Recheck `guard mapping` and compare both snapshots' `config-layout.json` to the frozen mapping. On a linked layout require the same link inode and raw text, physical target path and directory identity, and gateway identity. Compare both launchers, breadcrumb, stable binary, proxy binary, user and **all** project hook/settings files, registries, known links/modes and absent paths with §3 using the physical manifest names; compare content, owner, mode and hard-link groups, not the original inode number of a replaced regular file. Rollback restores the stopped/disabled pre-migration state, **not** original enablement or running intent. For a settings or registration undo, require the whole input to match the independently evidenced window state before changing it. Compare the two baselines to distinguish intentional scope changes and the Node stop marker. Confirm the Node checkout and verified proxy still match; rollback does not undo an updater. A conflict, partial reversal or missing evidence stops the return offline for independent diagnosis; do not issue a second rollback.

**On clean normal rollback, skip emergency stop and file restoration; continue at Common return below.**

**Emergency only — NOT REHEARSED ON THE LIVE TREE.** A failed, interrupted or ambiguous forward goes directly to §8; do not follow the stop or restore commands below. For an independently established successful forward, do not use emergency stop or file restoration to bypass any failed comparison or other rollback gate. If the original caller, ownership, children, locks or files cannot be identified independently, keep consumers offline and obtain independent help.

Stop only the identified Go installation when the normal rollback cannot safely be used; require confirmed termination and repeat the exact PID and port checks above.

```bash
snapshot "$RETURN_PHASE" operands stop-go && "$CANDIDATE" stop
```

With clients and writers still closed, first recheck the baseline mapping as for normal rollback. A missing or replaced link, directory or volume is a stop condition; do not recreate `$HOME/.claude` as a directory or link, or write to a newly mounted target. Before any manual restoration of settings or registration data, apply the committed-journal comparison above if the file was journaled. For an unjournaled file or pre-migration abort, no migration after-image exists. Undo only an independently evidenced window-created scope change whose entire current input is the expected one. If later edits or an unexplained difference would need reconciliation, do not write; keep consumers offline. Compare each known physical leaf with its saved image and, if journaled, its verified before/after images. Leave a baseline match alone only after checking its whole hard-link group, including identity relationships and link count. Use the manifest's physical member under the extracted copy as the source. Stage restoration in the verified destination directory, on its own volume, before replacing the leaf; rebuild known hard links there, never to the recovery copy. Restore individually from `$SAVE/pre-window/comparison` or `$SAVE/stopped-disabled/comparison` according to the verified role only files known to have been changed by this attempt, preserving owner, mode, link destinations and hard-link groups; quarantine only known introduced files whose baseline recorded absence. Never apply an arbitrary manifest as a restore script, extract over the live home, recreate PIDs, copy runtime tokens, run the Node updater or use Node setup. Leave any failed journal or preparation untouched in place. If the recorded prior layout cannot be verified, stop offline for independent diagnosis.

**Common return (both paths).** Before undoing unjournaled settings or registrations (including through a host command), or returning before migration: Undo only an independently evidenced window-created scope change whose entire current input is the expected one. If later edits or an unexplained difference would need reconciliation, do not write; keep consumers offline. Do not reset whole registries or settings. Never use the extracted symlink as the source of the target bytes. For a Go plugin and marketplace added only by this window, and only after clean rollback or independently verified restoration, undo them separately from restoring `enabledPlugins`. If either existed originally, preserve it; do not uninstall to reset its scope. Never enable a scope originally false; remove a key originally absent rather than writing false.

### Rehearsed undo of window-created state

**Do not run either command unless the version-matched disposable rehearsal established its full blast radius and the inventory confirms only window-created state will be removed. Otherwise leave the plugin disabled and reconcile offline.**

A scope declaration is not the full blast radius of its removal. `--keep-data` preserves the persistent data directory, not necessarily saved options or secrets. Removing the last marketplace declaration can uninstall other records, clean matching settings across scopes, and delete caches, options, secrets and data. Before staging, establish from the version-matched disposable rehearsal and the operator’s inventory that no pre-existing options, secrets, data, install records or other consumers would be removed; do not inspect secret values. If this cannot be established, do not add/install on this machine. On return perform only the separately rehearsed undo for window-created state; otherwise leave it disabled and reconcile offline rather than invoking uninstall/remove. Never run a cleanup command merely because its guard succeeds.

Only for the rehearsed user uninstall: remove the window-created plugin registration and verify exactly the rehearsed change.

```bash
snapshot "$RETURN_PHASE" operands uninstall && claude plugin uninstall model-gateway@claude-code-model-gateway --scope user --keep-data
```

Only for the separately rehearsed marketplace undo: remove the window-created declaration and verify the full inventory, including all scopes, still matches the approved return state.

```bash
snapshot "$RETURN_PHASE" operands remove-marketplace && claude plugin marketplace remove claude-code-model-gateway --scope user
```

Verify every restored regular-file group's original digest, membership, shared device/inode, link count, owner, group and mode. A mismatch keeps consumers offline.

Before any originally enabled hook or Node start, check each restored regular-file group against the baseline selected for that group; require `Verified links`, including all members and the original link count.

```bash
snapshot '<pre-window or stopped-disabled>' links '<absolute physical group member>'
```

Before originally enabled Node hooks or the switch mod run again, resolve the restored stable launcher's **and old ensure hook's** actual targets; compare to a pre-window, explicitly approved path/revision (including absence), not merely byte equality of the trampolines. An unapproved stale cache winner blocks automatic consumers even if direct Node start and one turn work. Restore approved original enablements only and keep sessions closed until ownership is reconfirmed. Recheck all listeners and exact PIDs. If Node was serving before the window, start it manually; if it was intentionally stopped, leave it stopped instead.

Start the verified old checkout, never the shared launcher, registry-selected CLI or setup; require successful start.

```bash
snapshot "$RETURN_PHASE" operands start-node && node "$NODE_CLI" start
```

Verify Node readiness from the checkout. Record **fresh** Node role PIDs/ports from records and independent OS birth, executable, listener and proxy image/version evidence into `$SAVE/returned-node.pids` and `$SAVE/returned-node.ports`; compare to the approved checkout/source and pre-window proxy. Status alone does not identify the script behind a Node executable or the serving proxy version.

```bash
snapshot "$RETURN_PHASE" operands status-node && node "$NODE_CLI" status && processes live "$SAVE/returned-node.pids" && listeners live "$SAVE/returned-node.ports"
```

Confirm public models and a harmless real client turn with Node, then test startup and prompt hooks in each restored project and verify the original Node launchers/breadcrumb remain intact. Only then reopen ordinary sessions and restore the previous updater schedule.

## 8. Interrupted or failed migration: never re-run it

Close clients and pause consumers without writing configuration. Before any manual scope change, journal inspection through the home name, stop or restore, recheck the frozen mapping in the retained shell. If it differs or cannot be verified, do not edit either target, signal through these paths, recapture the mapping or launch either gateway. Keep consumers offline and obtain independent recovery help. A failed forward-only cache or staging check never authorizes forward progress or use of that destination, and does not prohibit independent recovery of other verified destinations.

Check the frozen mapping before inspecting disk or processes through gateway paths; stop on any failure.

```bash
guard mapping
```

After an interrupted migration, inspect only inventoried members with the baseline inspector. Do not open, archive, restore from or replay a migration or preparation directory that the baseline does not list; do not run migrate or rollback again; keep consumers offline and obtain independent diagnosis. A failed or ambiguous attempt has the same stop. Leave the new directory untouched in place: do not move it, read partial evidence from it, or continue to an emergency restore that depends on it. A lost CLI or vacant public port does not prove its descendants exited.

## 9. After a good switch

| Condition | GO: how observed | NO-GO: stop action |
|---|---|---|
| Admit ordinary sessions | Every required row in the fixed §2 acceptance table is PASS | Follow §7 for any FAIL, INCONCLUSIVE or missing required result. |

Before the window list each daily selection, required response mode and consumer, its expected result, and its available evidence source. If a required route/account, host hook or mod sequence cannot be observed, do not start the switch; use a disposable rehearsal to establish that the observation is possible. During acceptance mark each required row PASS, FAIL or INCONCLUSIVE. Only all-PASS admits ordinary sessions. FAIL, INCONCLUSIVE or missing evidence for a required row means follow §7; do not relabel a required row optional after the result. Optional untested modes and the deliberately deferred updater remain explicitly unverified.

Keep the private baseline, verified checkout/binary hashes, scope inventory and return instructions through at least the first full day **and** until the owner explicitly retires the Node fallback. Retain the active committed journal and its referenced backup files in place for the life of this migrated installation; it controls publisher eligibility, not just diagnostics. Protect settings copies as secrets. For the first day compare health, versions, guardian identities, route/model metadata, provider errors, worker restarts, lost requests and launcher ownership after a new session. Record only outcomes/versions and redacted diagnostics, never full logs, session identifiers or prompts. Resume unattended updates only after separately validating the updater and deciding how a changed proxy/generation will be recovered.

## 10. Known limits

- No pre-switch shadow serving, real-account fixture, or full macOS cycle establishes this machine's readiness.
- The home-level link is the only directory-link exception. ACLs, the two pathname-based refresh outputs, the status sampler's record updates and the orphan sweep's birth store are outside the protected install/migration writes. Linked starts reject a non-directory `worker-births`, but neither the child's pathname handoff nor a backup protects against retargeting. Keep the physical volume mounted and stable through return. Linked settings leaves and unknown hard-link aliases still need separate assessment; this procedure refuses them.
- A process fixture exercises a real `migrate --start --sessions-closed` on both the linked and plain layouts. It is not evidence of a fresh independent `status` after that start or of Node invoking `ensure --quiet` on the linked layout; confirm both before use in ordinary sessions.
- Two registries can select a stale CLI, other projects can still dispatch the old writer, and a missing project is not tested end to end.
- Start confirmation precedes commit; a fresh wrong-generation response or lost process can defeat a success inference.
- No-rerun avoids two replay-only defects, not automatic reversal, contention, child leaks or unresolved rollback findings.
- The install lock has no internal wait bound; a leftover filename is not proof that an installer is active.
- A plain development binary cannot pass updater self-install; migration does not restore a changed proxy, register plugins or restart Node.
- Picker spelling/catalog labels, unwired cache refresh, native Mythos discovery, Vertex window/tier details and slow-catalog recovery have distinct matrix gaps; successful inference does not close them.
- A listed model is not an entitlement; accepted tiers prove neither faster service nor the provider's reasoning budget.
- External switch/Sidequest behavior, effective defaults, account routing, multiproject hooks and real updater effects require separate observation; one fixture or one provider cannot stand in for the others.
