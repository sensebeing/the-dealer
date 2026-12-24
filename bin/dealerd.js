#!/usr/bin/env -S node --no-warnings --experimental-strip-types
import './register-ts.js';
const ignoreEpipe = error => {
  if (error?.code === 'EPIPE') return;
  throw error;
};
process.stdout.on('error', ignoreEpipe);
process.stderr.on('error', ignoreEpipe);
const { runDealerDaemon } = await import('../packages/cli/index.ts');

try {
  const runtime = await runDealerDaemon(process.argv.slice(2));
  process.stdout.write(`${JSON.stringify(runtime.status())}\n`);
  let stopping = false;
  const stop = async () => {
    if (stopping) {
      return;
    }
    stopping = true;
    try {
      await runtime.stop();
      // Residue from external plugins must not keep a stopping daemon alive.
      process.exit(0);
    } catch (error) {
      console.error(String(error));
      process.exit(1);
    }
  };
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
  // Only an explicit `dealer node down --force` escalates to SIGTERM. The default
  // shutdown path is `node down`'s graceful drain, never a signal from this process.
} catch (error) {
  console.error(String(error));
  process.exitCode = 1;
}
