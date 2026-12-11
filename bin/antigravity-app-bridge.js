#!/usr/bin/env -S node --no-warnings --experimental-strip-types
import './register-ts.js';
const ignoreEpipe = error => {
  if (error?.code === 'EPIPE') return;
  throw error;
};
process.stdout.on('error', ignoreEpipe);
process.stderr.on('error', ignoreEpipe);
const { runAntigravityAppSidecarMain } = await import('../packages/plugins-agent-host/antigravity-app.ts');

try {
  await runAntigravityAppSidecarMain();
} catch (error) {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
}
