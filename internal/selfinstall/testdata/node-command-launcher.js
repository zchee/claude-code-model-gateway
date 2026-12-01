#!/usr/bin/env node
'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

function compareVersions(left, right) {
  const parts = (value) => String(value || '').split(/[^0-9]+/).map(Number);
  const a = parts(left);
  const b = parts(right);
  for (let index = 0; index < Math.max(a.length, b.length); index += 1) {
    const difference = (a[index] || 0) - (b[index] || 0);
    if (difference !== 0) return difference;
  }
  return 0;
}

function modelGatewayInstalls(registry) {
  return Object.entries(registry.plugins || {})
    .filter(([pluginId]) => pluginId.startsWith('model-gateway@'))
    .flatMap(([, installs]) => installs);
}

// Claude Code writes installed_plugins.json into CLAUDE_CODE_PLUGIN_CACHE_DIR
// when the host sets it, and into <config dir>/plugins otherwise. A migration
// leaves both files on disk with either one stale, so read every registry we
// can find and let the version comparison below pick the winner.
// MODEL_GATEWAY_CLAUDE_HOME is an explicit whole-home override and replaces
// that search when it is set.
function installedPluginRegistries() {
  const overriddenHome = process.env.MODEL_GATEWAY_CLAUDE_HOME;
  if (overriddenHome) return [path.join(overriddenHome, 'plugins', 'installed_plugins.json')];
  const directories = [];
  if (process.env.CLAUDE_CODE_PLUGIN_CACHE_DIR) directories.push(path.resolve(process.env.CLAUDE_CODE_PLUGIN_CACHE_DIR));
  const configDirectory = path.resolve(process.env.CLAUDE_CONFIG_DIR || path.join(os.homedir(), '.claude'));
  const legacyDirectory = path.join(configDirectory, 'plugins');
  if (!directories.includes(legacyDirectory)) directories.push(legacyDirectory);
  return directories.map((directory) => path.join(directory, 'installed_plugins.json'));
}

function currentModelGatewayCli() {
  try {
    const candidates = [];
    for (const file of installedPluginRegistries()) {
      let registry;
      try { registry = JSON.parse(fs.readFileSync(file, 'utf8')); } catch { continue; }
      candidates.push(...modelGatewayInstalls(registry)
        .filter((install) => install?.installPath)
        .map((install) => ({ ...install, script: path.join(install.installPath, 'bin', 'model-gateway.js') }))
        .filter((install) => fs.existsSync(install.script)));
    }
    candidates.sort((left, right) => compareVersions(right.version, left.version)
      || String(right.lastUpdated || '').localeCompare(String(left.lastUpdated || '')));
    return candidates[0]?.script;
  } catch {
    return null;
  }
}

const gate = process.argv[2] === 'readiness-gate';
let input;
if (gate) {
  input = fs.readFileSync(0, 'utf8');
  // Stdin the host cut short or left empty still gets a readiness check, from the inherited cwd.
  const payload = (() => { try { return JSON.parse(input); } catch { return {}; } })();
  // A deleted session cwd (a removed worktree) keeps the inherited cwd instead of blocking every prompt.
  if (typeof payload.cwd === 'string') try { process.chdir(payload.cwd); } catch {}
  const { recoveryPolicy, pluginDisabledNotice } = (() => {
    const module = { exports: {} };
    'use strict';

function recoverySettings() {
  const fs = require('node:fs');
  const path = require('node:path');
  const os = require('node:os');
  return [
    path.join(process.cwd(), '.claude', 'settings.local.json'),
    path.join(process.cwd(), '.claude', 'settings.json'),
    path.join(os.homedir(), '.claude', 'settings.json'),
  ].map((file) => {
    try { return JSON.parse(fs.readFileSync(file, 'utf8')); }
    catch { return {}; }
  });
}

function effectivePluginEnabled(settings = recoverySettings()) {
  const definition = settings.find((setting) => typeof setting.enabledPlugins?.['model-gateway@eigenwise-toolshed'] === 'boolean');
  return definition?.enabledPlugins['model-gateway@eigenwise-toolshed'];
}

function recoveryEndpoint(settings) {
  if (typeof process.env.ANTHROPIC_BASE_URL === 'string') return process.env.ANTHROPIC_BASE_URL;
  return settings.find((setting) => typeof setting.env?.ANTHROPIC_BASE_URL === 'string')?.env.ANTHROPIC_BASE_URL;
}

function recoveryPolicy() {
  const settings = recoverySettings();
  const endpoints = ['http://127.0.0.1:' + (process.env.CODEX_GATEWAY_PORT || 18764), 'http://api.anthropic.com'];
  if (!endpoints.includes(recoveryEndpoint(settings))) return 'unwired';
  return effectivePluginEnabled(settings) === false ? 'disabled' : 'recover';
}

function pluginDisabledNotice() {
  return 'Model Gateway recovery is explicitly disabled; re-enable model-gateway@eigenwise-toolshed in enabledPlugins or unwire with env --remove.';
}

module.exports = { effectivePluginEnabled, pluginDisabledNotice, recoveryPolicy };

    return module.exports;
  })();
  const policy = recoveryPolicy();
  if (policy === 'unwired') {
    const script = currentModelGatewayCli();
    // A project that doesn't route through the gateway is never held up by a failed wiring repair.
    try {
      if (script) require(path.join(path.dirname(script), '..', 'lib', 'settings-wiring.js')).repairProjectWiring();
    } catch (error) {
      console.error('model-gateway: wiring repair failed: ' + error.message);
    }
    process.exit(0);
  }
  if (policy === 'disabled') {
    console.error(pluginDisabledNotice());
    process.exit(0);
  }
}
const script = currentModelGatewayCli();
if (!script) {
  console.error('model-gateway: no installed Model Gateway CLI was found in Claude Code\'s plugin registry. Reinstall Model Gateway, then run the stable launcher with start or doctor. Unwire with env --remove before removing the plugin. Resubmit your prompt after recovery.');
  process.exit(gate ? 2 : 1);
}
const result = spawnSync(process.execPath, [script, ...process.argv.slice(2)], { stdio: gate ? ['pipe', 'inherit', 'inherit'] : 'inherit', input, windowsHide: true, ...(gate ? { timeout: 25000, killSignal: 'SIGKILL' } : {}) });
if (result.error) {
  console.error('model-gateway: recovery failed or exceeded its 25s deadline. Run this stable launcher with start, recover, doctor, or env --remove, then resubmit your prompt.');
  process.exit(gate ? 2 : 1);
}
process.exit(result.status == null ? 1 : result.status);
