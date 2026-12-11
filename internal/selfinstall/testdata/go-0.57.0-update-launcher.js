#!/usr/bin/env node
'use strict';
const { spawn } = require('node:child_process');
const { join } = require('node:path');
const file = join(__dirname, '..', 'claude-model-gateway', 'bin', 'model-gateway');
const args = ['setup', '--preserve-wiring'];
const child = spawn(file, args, { stdio: 'inherit', shell: false });
const handlers = new Map();
for (const signal of ['SIGHUP', 'SIGINT', 'SIGTERM', 'SIGQUIT']) {
  const forward = () => { child.kill(signal); };
  handlers.set(signal, forward);
  process.on(signal, forward);
}
function detach() {
  for (const [signal, forward] of handlers) process.removeListener(signal, forward);
}
child.once('error', () => {
  detach();
  process.stderr.write('model-gateway: could not run the stable binary; run claude-model-gateway setup.\n');
  process.exitCode = args[0] === 'readiness-gate' ? 2 : 1;
});
child.once('exit', (status, signal) => {
  detach();
  if (signal) process.kill(process.pid, signal);
  else process.exitCode = status;
});
