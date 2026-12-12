import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  buildLaunchdPath,
  buildOnboardingPrompts,
  DEFAULT_LAUNCHD_LABEL,
  disableDealerService,
  enableDealerService,
  findManagedServiceForStateDir,
  inspectDealerService,
  liveDaemonOwner,
  parseLaunchAgentPlist,
  probeDealerSetup,
  renderLaunchAgentPlist,
  repairDealerService,
  resolveServiceLabel,
  runDealerCli,
  startManagedServiceIfPresent,
  stopDaemonIfRunning,
  writeDaemonFingerprint,
} from '../packages/cli/index.ts';
import type { DealerServiceLifecycleHooks } from '../packages/cli/index.ts';
import type { CommandRequest, CommandRunner } from '../packages/subprocess/index.ts';

const WORKTREE_ROOT = resolve(fileURLToPath(new URL('..', import.meta.url)));

function makeTempDir(prefix: string): string {
  return mkdtempSync(join(tmpdir(), prefix));
}

function isPidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

async function runCliJson(
  argv: string[],
  stateDir: string,
  env?: NodeJS.ProcessEnv,
): Promise<{ code: number; json: any; stderr: string }> {
  const out: string[] = [];
  const err: string[] = [];
  const code = await runDealerCli([...argv, '--json'], {
    stateDir,
    ...(env ? { env } : {}),
    stdout: line => out.push(line),
    stderr: line => err.push(line),
  });
  const text = out.join('\n').trim();
  return {
    code,
    json: text ? JSON.parse(text) : undefined,
    stderr: err.join('\n').trim(),
  };
}

async function waitUntil(
  predicate: () => Promise<boolean> | boolean,
  description: string,
  timeoutMs = 20_000,
  intervalMs = 200,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) {
      return;
    }
    await new Promise(resolve => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

function writeFakeLiveLock(stateDir: string, options: { pid?: number; instanceId?: string; supervised?: boolean } = {}): void {
  const pid = options.pid ?? process.pid;
  const instanceId = options.instanceId ?? 'inst-test-owner';
  mkdirSync(join(stateDir, 'runtime.lock'), { recursive: true });
  writeFileSync(
    join(stateDir, 'runtime.lock', 'owner.json'),
    JSON.stringify({ pid, instanceId, host: 'test-host' }),
  );
  if (options.supervised !== undefined) {
    writeDaemonFingerprint(stateDir, {
      pid,
      instanceId,
      fingerprint: 'fp-test',
      startedAt: new Date().toISOString(),
      supervised: options.supervised,
    });
  }
}

function createFakeLaunchctlRunner(state: {
  loaded?: boolean;
  disabled?: boolean;
  pid?: number | null;
  launchdState?: string;
  bootstrapFailuresRemaining?: number;
  failPrint?: boolean;
  failKickstart?: boolean;
  label?: string;
} = {}): { runner: CommandRunner; calls: CommandRequest[] } {
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    const [sub, ...rest] = request.args;
    const ok = (stdout = '') => ({
      stdout,
      stderr: '',
      exitCode: 0,
    });
    const fail = (exitCode: number, stderr: string) => ({
      stdout: '',
      stderr,
      exitCode,
    });

    if (sub === 'print') {
      if (state.failPrint) {
        return fail(1, 'Unexpected launchd IPC error');
      }
      if (!state.loaded) {
        return fail(113, `Could not find service "${rest[0]}"`);
      }
      const lines = [`${rest[0]} = {`, `\tstate = ${state.launchdState ?? 'running'}`];
      if (state.pid !== undefined && state.pid !== null) {
        lines.push(`\tpid = ${state.pid}`);
      }
      lines.push('}');
      return ok(lines.join('\n'));
    }
    if (sub === 'print-disabled') {
      const label = state.label ?? DEFAULT_LAUNCHD_LABEL;
      return ok(state.disabled ? `{\n\t"${label}" => disabled\n}` : `{\n\t"${label}" => enabled\n}`);
    }
    if (sub === 'enable') {
      state.disabled = false;
      return ok();
    }
    if (sub === 'disable') {
      state.disabled = true;
      return ok();
    }
    if (sub === 'bootout') {
      if (!state.loaded) {
        return fail(3, 'Boot-out failed: 3: No such process');
      }
      state.loaded = false;
      state.pid = null;
      return ok();
    }
    if (sub === 'bootstrap') {
      if ((state.bootstrapFailuresRemaining ?? 0) > 0) {
        state.bootstrapFailuresRemaining!--;
        return fail(5, 'Bootstrap failed: 5: Input/output error');
      }
      state.loaded = true;
      state.launchdState = 'running';
      state.pid = process.pid;
      return ok();
    }
    if (sub === 'kickstart') {
      if (state.failKickstart) {
        return fail(1, 'Kickstart failed: permission denied');
      }
      if (!state.loaded) {
        return fail(113, `Could not find service "${rest[0]}"`);
      }
      state.launchdState = 'running';
      state.pid = process.pid;
      return ok();
    }
    return fail(1, `Unhandled launchctl subcommand: ${sub}`);
  };
  return { runner, calls };
}

test('resolveServiceLabel isolates custom stateDirs and validates explicit labels', () => {
  const home = '/Users/example';
  assert.equal(resolveServiceLabel('/Users/example/.dealer', home), DEFAULT_LAUNCHD_LABEL);
  const customA = resolveServiceLabel('/tmp/dealer-custom-a', home);
  const customB = resolveServiceLabel('/tmp/dealer-custom-b', home);
  assert.match(customA, /^ai\.sensebeing\.the-dealer\.[0-9a-f]{12}$/);
  assert.notEqual(customA, customB);
  assert.equal(resolveServiceLabel('/tmp/dealer-custom-a', home, 'ai.sensebeing.custom_1'), 'ai.sensebeing.custom_1');
  assert.throws(() => resolveServiceLabel('/tmp/dealer-custom-a', home, 'bad label/with spaces'), /Invalid service label/);
});

test('nested nonexistent stateDir under symlinked ancestor keeps identical label before and after enable/disable', async t => {
  const root = makeTempDir('dealer-symlink-label-');
  const homeDir = join(root, 'home');
  const realBase = join(root, 'real-base');
  const linkBase = join(root, 'link-base');
  mkdirSync(homeDir, { recursive: true });
  mkdirSync(realBase, { recursive: true });
  symlinkSync(realBase, linkBase, 'dir');
  t.after(() => rmSync(root, { recursive: true, force: true }));

  const nestedStateDir = join(linkBase, 'missing-parent', 'missing-child', 'state');
  const labelBefore = resolveServiceLabel(nestedStateDir, homeDir);
  const fakeState = { loaded: false, disabled: false, pid: null as number | null, label: labelBefore };
  const { runner, calls } = createFakeLaunchctlRunner(fakeState);
  const hooks: DealerServiceLifecycleHooks = {
    stopDaemon: async dir => {
      rmSync(join(dir, 'runtime.lock'), { recursive: true, force: true });
      rmSync(join(dir, 'runtime-fingerprint.json'), { force: true });
      return { running: false, stopped: true };
    },
    waitForStopped: async () => true,
    waitForReady: async dir => {
      writeFakeLiveLock(dir, { pid: process.pid, supervised: true });
      return { running: true, supervised: true };
    },
  };

  const enabled = await enableDealerService({
    stateDir: nestedStateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, hooks);
  const labelAfter = resolveServiceLabel(nestedStateDir, homeDir);
  assert.equal(labelAfter, labelBefore);
  assert.equal(enabled.status.label, labelBefore);
  assert.equal(enabled.status.healthy, true);

  const disabled = await disableDealerService({
    stateDir: nestedStateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, hooks);
  assert.equal(disabled.status.label, labelBefore);
  assert.equal(disabled.disabled, true);
  assert.equal(disabled.stopped, true);
  assert.equal(existsSync(enabled.status.plistPath!), false);
  assert.ok(calls.some(c => c.args[0] === 'bootout' && c.args[1] === `gui/501/${labelBefore}`));
});

test('busy supervised enable, repair, and disable defer before bootout/disable without --force and succeed with --force', async t => {
  const root = makeTempDir('dealer-service-busy-');
  const homeDir = root;
  const stateDir = join(homeDir, '.dealer');
  mkdirSync(stateDir, { recursive: true });
  t.after(() => rmSync(root, { recursive: true, force: true }));

  const fakeState = { loaded: true, disabled: false, pid: process.pid as number | null };
  const { runner, calls } = createFakeLaunchctlRunner(fakeState);
  const plistPath = join(homeDir, 'Library', 'LaunchAgents', `${DEFAULT_LAUNCHD_LABEL}.plist`);
  mkdirSync(join(homeDir, 'Library', 'LaunchAgents'), { recursive: true });
  const driftedXml = renderLaunchAgentPlist({
    label: DEFAULT_LAUNCHD_LABEL,
    nodePath: process.execPath,
    dealerdPath: join(WORKTREE_ROOT, 'bin', 'dealerd.js'),
    stateDir,
    homeDir,
    logPath: join(stateDir, 'logs', 'dealerd.log'),
    pathEnv: buildLaunchdPath(process.env, homeDir, process.execPath),
  }).replace('<key>KeepAlive</key>\n\t<true/>', '<key>KeepAlive</key>\n\t<false/>');
  writeFileSync(plistPath, driftedXml, 'utf8');
  writeFakeLiveLock(stateDir, { pid: process.pid, supervised: true });

  const busyHooks: DealerServiceLifecycleHooks = {
    stopDaemon: async (_dir, opts) => {
      if (opts?.force) {
        rmSync(join(stateDir, 'runtime.lock'), { recursive: true, force: true });
        rmSync(join(stateDir, 'runtime-fingerprint.json'), { force: true });
        return { running: false, stopped: true };
      }
      return { running: true, stopped: false, deferred: true, supervised: true };
    },
    waitForStopped: async () => true,
    waitForReady: async dir => {
      writeFakeLiveLock(dir, { pid: process.pid, supervised: true });
      return { running: true, supervised: true };
    },
  };

  for (const [name, fn] of [
    ['enable', enableDealerService],
    ['repair', repairDealerService],
    ['disable', disableDealerService],
  ] as const) {
    const startIdx = calls.length;
    const res = await fn({
      stateDir,
      homeDir,
      checkoutDir: WORKTREE_ROOT,
      platform: 'darwin',
      uid: 501,
      commandRunner: runner,
    }, busyHooks);
    assert.equal(res.deferred, true, `${name} must defer while supervised daemon is busy`);
    assert.equal(res.changed, false, `${name} must not report changes when deferred`);
    if (name === 'disable') {
      assert.equal(res.disabled, false);
      assert.equal(res.stopped, false);
    }
    const invoked = calls.slice(startIdx).map(c => c.args[0]);
    assert.equal(invoked.includes('bootout'), false, `${name} must not bootout before graceful drain`);
    assert.equal(invoked.includes('disable'), false, `${name} must not disable before graceful drain`);
    assert.equal(existsSync(plistPath), true, `${name} must preserve plist when deferred`);
    assert.equal(readFileSync(plistPath, 'utf8'), driftedXml, `${name} must not overwrite plist when deferred`);
  }

  // With --force, disable proceeds past deferral and removes the LaunchAgent cleanly.
  const forcedDisable = await disableDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    force: true,
    commandRunner: runner,
  }, busyHooks);
  assert.equal(forcedDisable.disabled, true);
  assert.equal(forcedDisable.stopped, true);
  assert.equal(existsSync(plistPath), false);
});

test('supervised replacement (respawned:true) is drained before bootout and defers instead of unfenced SIGTERM', async t => {
  const root = makeTempDir('dealer-service-respawned-');
  const homeDir = root;
  const stateDir = join(homeDir, '.dealer');
  mkdirSync(join(homeDir, 'Library', 'LaunchAgents'), { recursive: true });
  mkdirSync(stateDir, { recursive: true });
  t.after(() => rmSync(root, { recursive: true, force: true }));

  const plistPath = join(homeDir, 'Library', 'LaunchAgents', `${DEFAULT_LAUNCHD_LABEL}.plist`);
  const validXml = renderLaunchAgentPlist({
    label: DEFAULT_LAUNCHD_LABEL,
    nodePath: process.execPath,
    dealerdPath: join(WORKTREE_ROOT, 'bin', 'dealerd.js'),
    stateDir,
    homeDir,
    logPath: join(stateDir, 'logs', 'dealerd.log'),
    pathEnv: buildLaunchdPath(process.env, homeDir, process.execPath),
  });
  writeFileSync(plistPath, validXml, 'utf8');
  writeFakeLiveLock(stateDir, { pid: process.pid, supervised: true });

  const fakeState = { loaded: true, disabled: false, pid: process.pid as number | null };
  const { runner, calls } = createFakeLaunchctlRunner(fakeState);

  // Case A: First drain sees stopped:true/running:true/respawned:true; second drain sees the live replacement is busy (deferred).
  let drainCalls = 0;
  const busyReplacementHooks: DealerServiceLifecycleHooks = {
    stopDaemon: async () => {
      drainCalls += 1;
      return drainCalls === 1
        ? { running: true, stopped: true, respawned: true, supervised: true }
        : { running: true, stopped: false, deferred: true, supervised: true };
    },
    waitForStopped: async () => true,
    waitForReady: async () => ({ running: true, supervised: true }),
  };
  const startA = calls.length;
  const deferredDisable = await disableDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, busyReplacementHooks);
  assert.equal(drainCalls, 2);
  assert.equal(deferredDisable.deferred, true);
  assert.equal(deferredDisable.disabled, false);
  assert.equal(calls.slice(startA).some(c => c.args[0] === 'bootout' || c.args[0] === 'disable'), false);
  assert.equal(existsSync(plistPath), true);

  // Case B: Persistent instant respawn (both drain attempts return respawned:true, running:true) defers without unfenced bootout.
  let respawnCalls = 0;
  const instantRespawnHooks: DealerServiceLifecycleHooks = {
    stopDaemon: async () => {
      respawnCalls += 1;
      return { running: true, stopped: true, respawned: true, supervised: true };
    },
    waitForStopped: async () => true,
    waitForReady: async () => ({ running: true, supervised: true }),
  };
  const startB = calls.length;
  const deferredRepair = await repairDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, instantRespawnHooks);
  assert.equal(respawnCalls, 2);
  assert.equal(deferredRepair.deferred, true);
  assert.equal(deferredRepair.changed, false);
  assert.equal(calls.slice(startB).some(c => c.args[0] === 'bootout'), false);

  // Case C: First drain sees respawned:true; second drain cleanly stops the replacement (running:false) -> disable succeeds.
  let cleanCalls = 0;
  const cleanReplacementHooks: DealerServiceLifecycleHooks = {
    stopDaemon: async dir => {
      cleanCalls += 1;
      if (cleanCalls === 1) {
        return { running: true, stopped: true, respawned: true, supervised: true };
      }
      rmSync(join(dir, 'runtime.lock'), { recursive: true, force: true });
      rmSync(join(dir, 'runtime-fingerprint.json'), { force: true });
      return { running: false, stopped: true, supervised: true };
    },
    waitForStopped: async () => true,
    waitForReady: async () => ({ running: true, supervised: true }),
  };
  const cleanDisable = await disableDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, cleanReplacementHooks);
  assert.equal(cleanCalls, 2);
  assert.equal(cleanDisable.disabled, true);
  assert.equal(cleanDisable.stopped, true);
  assert.equal(existsSync(plistPath), false);
});

test('unloadLoadedServiceSafely requests hold:true, catches a replacement appearing after running:false before bootout, and real node down --hold keeps quiesced daemon alive until SIGTERM', async t => {
  const root = makeTempDir('dealer-service-hold-');
  const homeDir = join(root, 'home');
  const stateDir = join(homeDir, '.dealer');
  const realStateDir = join(root, 'real-hold-daemon');
  mkdirSync(join(homeDir, 'Library', 'LaunchAgents'), { recursive: true });
  mkdirSync(stateDir, { recursive: true });
  mkdirSync(realStateDir, { recursive: true, mode: 0o700 });
  t.after(async () => {
    await stopDaemonIfRunning(realStateDir, { force: true }).catch(() => {});
    rmSync(root, { recursive: true, force: true });
  });

  // 1. Replacement appearing after running:false and before bootout is caught and deferred (never unfenced bootout).
  const plistPath = join(homeDir, 'Library', 'LaunchAgents', `${DEFAULT_LAUNCHD_LABEL}.plist`);
  writeFileSync(plistPath, renderLaunchAgentPlist({
    label: DEFAULT_LAUNCHD_LABEL,
    nodePath: process.execPath,
    dealerdPath: join(WORKTREE_ROOT, 'bin', 'dealerd.js'),
    stateDir,
    homeDir,
    logPath: join(stateDir, 'logs', 'dealerd.log'),
    pathEnv: buildLaunchdPath(process.env, homeDir, process.execPath),
  }), 'utf8');
  writeFakeLiveLock(stateDir, { pid: process.pid, supervised: true });

  const fakeState = { loaded: true, disabled: false, pid: process.pid as number | null };
  const { runner, calls } = createFakeLaunchctlRunner(fakeState);
  const holdFlags: Array<boolean | undefined> = [];
  const lateReplacementHooks: DealerServiceLifecycleHooks = {
    stopDaemon: async (dir, opts) => {
      holdFlags.push(opts?.hold);
      // Simulate an unfenced replacement claiming runtime.lock right as the drain reports running:false.
      writeFakeLiveLock(dir, { pid: process.pid, instanceId: `late-replacement-${holdFlags.length}`, supervised: true });
      return { running: false, stopped: true, supervised: true };
    },
    waitForStopped: async () => true,
    waitForReady: async () => ({ running: true, supervised: true }),
  };

  const startIdx = calls.length;
  const deferred = await disableDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, lateReplacementHooks);
  assert.equal(deferred.deferred, true);
  assert.equal(deferred.disabled, false);
  assert.ok(holdFlags.length >= 2 && holdFlags.every(flag => flag === true), 'loaded unload must request hold:true');
  assert.equal(calls.slice(startIdx).some(c => c.args[0] === 'bootout' || c.args[0] === 'disable'), false);
  assert.equal(existsSync(plistPath), true);

  // 2. Real daemon `node down --hold` quiesces (releases control.sock & runtime.lock) while staying alive until SIGTERM.
  const boot = await runCliJson(
    ['node', 'up', '--profile', 'headless-relay', '--member', 'hold-test', '--advertised-host', '127.0.0.1'],
    realStateDir,
  );
  assert.equal(boot.code, 0, boot.stderr);
  const owner = liveDaemonOwner(realStateDir);
  assert.ok(owner?.pid);

  const held = await stopDaemonIfRunning(realStateDir, { hold: true });
  assert.equal(held.stopped, true);
  assert.equal(held.running, false);
  assert.equal(held.held, true);
  assert.equal(held.pid, owner.pid);
  assert.equal(liveDaemonOwner(realStateDir), undefined, 'quiesced daemon must release runtime.lock');
  assert.equal(existsSync(join(realStateDir, 'control.sock')), false, 'quiesced daemon must close control.sock');
  assert.equal(isPidAlive(owner.pid), true, 'held daemon must stay alive until supervisor SIGTERM');

  process.kill(owner.pid, 'SIGTERM');
  await waitUntil(() => !isPidAlive(owner.pid), 'held daemon to exit cleanly on SIGTERM', 5_000, 50);
});

test('startManagedServiceIfPresent discovers custom labels, enforces custody boundaries, and never falls back silently', async t => {
  const root = makeTempDir('dealer-service-custody-');
  const homeDir = join(root, 'home');
  const stateDir = join(root, 'custom-state');
  mkdirSync(homeDir, { recursive: true });
  mkdirSync(stateDir, { recursive: true });
  t.after(() => rmSync(root, { recursive: true, force: true }));

  const customLabel = 'com.example.custom-dealer';
  const fakeState = { loaded: false, disabled: false, pid: null as number | null, label: customLabel, failPrint: false, failKickstart: false };
  const { runner } = createFakeLaunchctlRunner(fakeState);
  const hooks: DealerServiceLifecycleHooks = {
    stopDaemon: async () => ({ running: false, stopped: true }),
    waitForStopped: async () => true,
    waitForReady: async dir => {
      writeFakeLiveLock(dir, { pid: process.pid, supervised: true });
      return { running: true, supervised: true };
    },
  };

  // Unmanaged stateDir positively reports managed: false.
  const unmanaged = await startManagedServiceIfPresent(
    { stateDir, homeDir, checkoutDir: WORKTREE_ROOT, platform: 'darwin', uid: 501, commandRunner: runner },
    hooks,
  );
  assert.deepEqual(unmanaged, { managed: false });

  // Install with explicit custom --label.
  const enabled = await enableDealerService(
    { stateDir, homeDir, checkoutDir: WORKTREE_ROOT, label: customLabel, platform: 'darwin', uid: 501, commandRunner: runner },
    hooks,
  );
  assert.equal(enabled.status.label, customLabel);

  // Subsequent discovery & status WITHOUT --label still find the custom-labeled LaunchAgent.
  const discovered = await findManagedServiceForStateDir({
    stateDir,
    homeDir,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  });
  assert.equal(discovered.managed, true);
  assert.equal(discovered.label, customLabel);
  assert.equal(discovered.loaded, true);

  // Startup flags or mismatched checkoutDir are rejected while managed (never fall back to detached).
  await assert.rejects(
    () => startManagedServiceIfPresent(
      { stateDir, homeDir, label: 'com.example.unused-label', platform: 'darwin', uid: 501, commandRunner: runner },
      hooks,
    ),
    /conflicts with --label com\.example\.unused-label/,
  );
  await assert.rejects(
    () => enableDealerService(
      { stateDir, homeDir, checkoutDir: WORKTREE_ROOT, label: 'com.example.unused-label', platform: 'darwin', uid: 501, commandRunner: runner },
      hooks,
    ),
    /already claimed by another LaunchAgent plist/,
  );
  await assert.rejects(
    () => startManagedServiceIfPresent(
      { stateDir, homeDir, platform: 'darwin', uid: 501, commandRunner: runner },
      hooks,
      { hasStartupConfigFlags: true },
    ),
    new RegExp(customLabel),
  );
  await assert.rejects(
    () => startManagedServiceIfPresent(
      { stateDir, homeDir, platform: 'darwin', uid: 501, commandRunner: runner },
      hooks,
      { requestedCheckoutDir: join(root, 'other-checkout') },
    ),
    /conflicts with requested checkout/,
  );

  // Kickstart failure throws loudly (no silent detached fallback).
  fakeState.failKickstart = true;
  await assert.rejects(
    () => startManagedServiceIfPresent(
      { stateDir, homeDir, platform: 'darwin', uid: 501, commandRunner: runner },
      hooks,
    ),
    /Kickstart failed: permission denied/,
  );
  fakeState.failKickstart = false;

  // Readiness failure throws loudly (no silent detached fallback).
  await assert.rejects(
    () => startManagedServiceIfPresent(
      { stateDir, homeDir, platform: 'darwin', uid: 501, commandRunner: runner },
      { waitForReady: async () => undefined },
    ),
    /did not become ready as a supervised daemon/,
  );

  // Installed-but-unloaded plist fails closed (no silent detached fallback).
  fakeState.loaded = false;
  await assert.rejects(
    () => startManagedServiceIfPresent(
      { stateDir, homeDir, platform: 'darwin', uid: 501, commandRunner: runner },
      hooks,
    ),
    /not loaded in launchd/,
  );

  // Unexpected launchctl print IPC error throws loudly.
  fakeState.failPrint = true;
  await assert.rejects(
    () => startManagedServiceIfPresent(
      { stateDir, homeDir, platform: 'darwin', uid: 501, commandRunner: runner },
      hooks,
    ),
    /Unexpected launchd IPC error/,
  );
  fakeState.failPrint = false;

  // Filesystem errors reading LaunchAgents or a plist fail closed instead of fabricating managed:false.
  if (typeof process.getuid === 'function' && process.getuid() !== 0) {
    const customPlist = join(homeDir, 'Library', 'LaunchAgents', `${customLabel}.plist`);
    chmodSync(customPlist, 0o000);
    t.after(() => { try { chmodSync(customPlist, 0o644); } catch {} });
    await assert.rejects(
      () => findManagedServiceForStateDir({
        stateDir,
        homeDir,
        platform: 'darwin',
        uid: 501,
        commandRunner: runner,
      }),
      /Unable to read LaunchAgent plist/,
    );
    chmodSync(customPlist, 0o644);

    const launchAgentsDir = join(homeDir, 'Library', 'LaunchAgents');
    chmodSync(launchAgentsDir, 0o000);
    t.after(() => { try { chmodSync(launchAgentsDir, 0o755); } catch {} });
    await assert.rejects(
      () => findManagedServiceForStateDir({
        stateDir,
        homeDir,
        platform: 'darwin',
        uid: 501,
        commandRunner: runner,
      }),
      /Unable to inspect LaunchAgents directory/,
    );
    chmodSync(launchAgentsDir, 0o755);
  }
});

test('renderLaunchAgentPlist escapes XML, preserves keepalive invariants, and passes plutil on macOS', t => {
  const root = makeTempDir('dealer-plist-unit-');
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const xml = renderLaunchAgentPlist({
    label: 'ai.sensebeing.the-dealer.test',
    nodePath: '/opt/homebrew/bin/node',
    dealerdPath: '/Users/a&b/the-dealer/bin/dealerd.js',
    stateDir: join(root, 'state&1'),
    homeDir: root,
    logPath: join(root, 'state&1', 'logs', 'dealerd.log'),
    pathEnv: buildLaunchdPath({ PATH: '/custom/bin:/usr/bin' }, root, '/opt/homebrew/bin/node'),
    advertisedHost: '10.0.0.5',
  });
  const parsed = parseLaunchAgentPlist(xml);
  assert.ok(parsed);
  assert.equal(parsed.label, 'ai.sensebeing.the-dealer.test');
  assert.equal(parsed.runAtLoad, true);
  assert.equal(parsed.keepAlive, true);
  assert.equal(parsed.throttleInterval, 2);
  assert.equal(parsed.exitTimeOut, 20);
  assert.deepEqual(parsed.programArguments, [
    '/opt/homebrew/bin/node',
    '--no-warnings',
    '--experimental-strip-types',
    '/Users/a&b/the-dealer/bin/dealerd.js',
  ]);
  assert.equal(parsed.environmentVariables.DEALER_STATE_DIR, join(root, 'state&1'));
  assert.equal(parsed.environmentVariables.DEALER_SUPERVISED, '1');
  assert.equal(parsed.environmentVariables.DEALER_ADVERTISED_HOST, '10.0.0.5');
  assert.ok(parsed.environmentVariables.PATH.includes('/custom/bin'));
  assert.ok(parsed.environmentVariables.PATH.includes('/opt/homebrew/bin'));
  assert.ok(parsed.environmentVariables.PATH.includes('/Applications/Orca.app/Contents/Resources/bin'));

  if (process.platform === 'darwin') {
    const plistFile = join(root, 'test.plist');
    writeFileSync(plistFile, xml, 'utf8');
    execFileSync('plutil', ['-lint', plistFile], { stdio: 'pipe' });
  }
});

test('non-macOS platforms report unsupported clearly and fail closed on service mutations', async t => {
  const root = makeTempDir('dealer-service-linux-');
  const stateDir = join(root, '.dealer');
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const status = await inspectDealerService({
    stateDir,
    homeDir: root,
    checkoutDir: WORKTREE_ROOT,
    platform: 'linux',
  });
  assert.equal(status.supported, false);
  assert.equal(status.backend, 'unsupported');
  assert.equal(status.healthy, false);
  assert.deepEqual(status.issues.map(i => i.code), ['unsupported_platform']);

  const unusedHooks: DealerServiceLifecycleHooks = {
    stopDaemon: async () => ({ running: false, stopped: false }),
    waitForStopped: async () => true,
    waitForReady: async () => undefined,
  };
  await assert.rejects(
    () => enableDealerService({ stateDir, homeDir: root, checkoutDir: WORKTREE_ROOT, platform: 'linux' }, unusedHooks),
    /macOS launchd only/i,
  );
  await assert.rejects(
    () => disableDealerService({ stateDir, homeDir: root, checkoutDir: WORKTREE_ROOT, platform: 'linux' }, unusedHooks),
    /macOS launchd only/i,
  );
});

test('service enable, status, repair, and disable converge cleanly with mock launchctl and honor deferred drains', async t => {
  const root = makeTempDir('dealer-service-mock-');
  const homeDir = root;
  const stateDir = join(homeDir, '.dealer');
  mkdirSync(stateDir, { recursive: true });
  t.after(() => rmSync(root, { recursive: true, force: true }));

  const fakeState = {
    loaded: false,
    disabled: true,
    pid: null as number | null,
    bootstrapFailuresRemaining: 2,
  };
  const { runner, calls } = createFakeLaunchctlRunner(fakeState);

  // 1. Existing unsupervised daemon running: inspect flags plist_missing, job_disabled, unsupervised_daemon_running.
  writeFakeLiveLock(stateDir, { pid: process.pid, supervised: false });
  const before = await inspectDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  });
  assert.equal(before.healthy, false);
  assert.equal(before.running, true);
  assert.equal(before.supervised, false);
  assert.ok(before.issues.some(i => i.code === 'plist_missing'));
  assert.ok(before.issues.some(i => i.code === 'job_disabled'));
  assert.ok(before.issues.some(i => i.code === 'unsupervised_daemon_running'));

  // 2. If stopping the detached daemon defers without --force, enable must not touch launchd or write plist.
  const deferredHooks: DealerServiceLifecycleHooks = {
    stopDaemon: async () => ({ running: true, stopped: false, deferred: true }),
    waitForStopped: async () => false,
    waitForReady: async () => undefined,
  };
  const deferredResult = await enableDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, deferredHooks);
  assert.equal(deferredResult.changed, false);
  assert.equal(deferredResult.deferred, true);
  assert.equal(existsSync(join(homeDir, 'Library', 'LaunchAgents', `${DEFAULT_LAUNCHD_LABEL}.plist`)), false);
  assert.equal(calls.some(c => c.args[0] === 'bootstrap'), false);

  // 3. Normal enable stops detached daemon, clears disabled override, retries transient bootstrap error 5, and verifies supervised readiness.
  const hooks: DealerServiceLifecycleHooks = {
    stopDaemon: async dir => {
      rmSync(join(dir, 'runtime.lock'), { recursive: true, force: true });
      rmSync(join(dir, 'runtime-fingerprint.json'), { force: true });
      return { running: false, stopped: true };
    },
    waitForStopped: async () => true,
    waitForReady: async dir => {
      writeFakeLiveLock(dir, { pid: process.pid, supervised: true });
      return { running: true, supervised: true };
    },
  };
  const enabled = await enableDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, hooks);
  assert.equal(enabled.changed, true);
  assert.equal(enabled.status.healthy, true);
  assert.equal(enabled.status.supervised, true);
  assert.equal(enabled.status.enabled, true);
  assert.equal(enabled.status.loaded, true);
  assert.equal(calls.filter(c => c.args[0] === 'bootstrap').length, 3);

  // 4. Re-running enable when healthy and canonical is an idempotent no-op.
  const callsBeforeSecondEnable = calls.length;
  const secondEnable = await enableDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, hooks);
  assert.equal(secondEnable.changed, false);
  assert.equal(secondEnable.status.healthy, true);
  assert.equal(calls.slice(callsBeforeSecondEnable).some(c => c.args[0] === 'bootout' || c.args[0] === 'bootstrap'), false);

  // 5. Corrupt plist -> status detects drift -> repair fixes it and reports repairedIssues.
  const plistPath = join(homeDir, 'Library', 'LaunchAgents', `${DEFAULT_LAUNCHD_LABEL}.plist`);
  const brokenXml = readFileSync(plistPath, 'utf8').replace('<key>KeepAlive</key>\n\t<true/>', '<key>KeepAlive</key>\n\t<false/>');
  writeFileSync(plistPath, brokenXml, 'utf8');
  const drifted = await inspectDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  });
  assert.equal(drifted.healthy, false);
  assert.ok(drifted.issues.some(i => i.code === 'plist_drift'));

  const repaired = await repairDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, hooks);
  assert.equal(repaired.changed, true);
  assert.ok(repaired.repairedIssues?.includes('plist_drift'));
  assert.equal(repaired.status.healthy, true);
  assert.equal(repaired.status.plistDrifted, false);

  // 6. Disable unloads, disables override, stops daemon, and removes plist.
  const disabled = await disableDealerService({
    stateDir,
    homeDir,
    checkoutDir: WORKTREE_ROOT,
    platform: 'darwin',
    uid: 501,
    commandRunner: runner,
  }, hooks);
  assert.equal(disabled.changed, true);
  assert.equal(disabled.disabled, true);
  assert.equal(disabled.stopped, true);
  assert.equal(existsSync(plistPath), false);
  assert.equal(disabled.status.installed, false);
  assert.equal(disabled.status.loaded, false);
  assert.equal(disabled.status.running, false);

  // 7. Unexpected launchctl IPC failure surfaces loudly rather than falling back silently.
  const { runner: failingRunner } = createFakeLaunchctlRunner({ failPrint: true });
  await assert.rejects(
    () => inspectDealerService({
      stateDir,
      homeDir,
      checkoutDir: WORKTREE_ROOT,
      platform: 'darwin',
      uid: 501,
      commandRunner: failingRunner,
    }),
    /Unexpected launchd IPC error/,
  );
});

test('probeDealerSetup and buildOnboardingPrompts expose keepalive status and macOS launchd setup guidance', t => {
  const root = makeTempDir('dealer-setup-service-');
  const stateDir = join(root, '.dealer');
  mkdirSync(stateDir, { recursive: true });
  t.after(() => rmSync(root, { recursive: true, force: true }));

  const probed = probeDealerSetup({ stateDir, cwd: root, env: { HOME: root, PATH: '' } });
  assert.ok(probed.service);
  assert.equal(probed.service.installed, false);
  assert.equal(probed.service.supervised, false);
  assert.equal(probed.service.commands.enable, 'dealer service enable --json');
  assert.equal(probed.service.commands.status, 'dealer service status --json');
  assert.equal(probed.service.commands.disable, 'dealer service disable --json');
  assert.equal(probed.service.commands.repair, 'dealer service repair --json');

  const prompts = buildOnboardingPrompts({
    networkId: 'team-net',
    inviteUri: 'dealer-net://v1/test-invite',
    member: 'alice',
    peerMember: 'bob',
    nodeName: 'air',
  });
  for (const text of [prompts.crossMachinePrompt, prompts.teammatePrompt]) {
    assert.match(text, /dealer service enable --json/);
    assert.match(text, /dealer service status --json/);
    assert.match(text, /dealer service disable --json/);
    assert.match(text, /dealer service repair --json/);
  }
});

test(
  'macOS launchd E2E: backfill detached node, receive cross-node P2P without CLI, recover from SIGKILL, repair drift, disable without respawn, and avoid duplicate processes',
  { skip: process.platform !== 'darwin' || !homedir(), timeout: 120_000 },
  async t => {
    const root = makeTempDir('dealer-launchd-e2e-');
    const receiverStateDir = join(root, 'receiver');
    const senderStateDir = join(root, 'sender');
    mkdirSync(receiverStateDir, { recursive: true, mode: 0o700 });
    mkdirSync(senderStateDir, { recursive: true, mode: 0o700 });
    const homeDir = homedir();
    const label = resolveServiceLabel(receiverStateDir, homeDir);
    const uid = process.getuid!();
    const serviceTarget = `gui/${uid}/${label}`;
    const networkId = 'launchd-e2e-net';
    const passphrase = 'launchd-e2e-shared-secret-value';

    t.after(async () => {
      try {
        await runCliJson(
          ['service', 'disable', '--checkout-dir', WORKTREE_ROOT, '--force'],
          receiverStateDir,
        );
      } catch { /* best-effort cleanup */ }
      try {
        execFileSync('launchctl', ['enable', serviceTarget], { stdio: 'ignore' });
      } catch { /* remove temporary test label override */ }
      await stopDaemonIfRunning(receiverStateDir, { force: true }).catch(() => {});
      await stopDaemonIfRunning(senderStateDir, { force: true }).catch(() => {});
      rmSync(root, { recursive: true, force: true });
    });

    // 1. Start receiver as an existing UNSUPERVISED detached daemon and mount an encrypted P2P network.
    const up = await runCliJson(
      ['node', 'up', '--profile', 'personal-dev', '--member', 'receiver', '--name', 'receiver-mac', '--advertised-host', '127.0.0.1'],
      receiverStateDir,
    );
    assert.equal(up.code, 0, up.stderr);
    assert.equal(up.json.running, true);
    assert.equal(up.json.supervised, false);
    const detachedOwner = liveDaemonOwner(receiverStateDir);
    assert.ok(detachedOwner?.pid);

    const mountReceiver = await runCliJson(
      ['network', 'mount', networkId, '--passphrase', passphrase, '--gate', 'open'],
      receiverStateDir,
    );
    assert.equal(mountReceiver.code, 0, mountReceiver.stderr);

    const presetReceiver = await runCliJson(
      ['setup', 'apply-preset', '--host', 'codex', '--mode', 'inbox-only', '--set-default'],
      receiverStateDir,
    );
    assert.equal(presetReceiver.code, 0, presetReceiver.stderr);

    const statusBefore = await runCliJson(
      ['service', 'status', '--checkout-dir', WORKTREE_ROOT],
      receiverStateDir,
    );
    assert.equal(statusBefore.code, 0, statusBefore.stderr);
    assert.equal(statusBefore.json.installed, false);
    assert.equal(statusBefore.json.running, true);
    assert.equal(statusBefore.json.supervised, false);
    assert.equal(statusBefore.json.healthy, false);
    assert.ok(statusBefore.json.issues.some((i: { code: string }) => i.code === 'unsupervised_daemon_running'));

    const serviceEnv = { ...process.env, DEALER_DISABLE_AUTO_UPDATE: '1' };

    // 2. Backfill keepalive with `dealer service enable`: drains detached daemon, starts under launchd with supervised=true.
    const enabled = await runCliJson(
      ['service', 'enable', '--checkout-dir', WORKTREE_ROOT, '--advertised-host', '127.0.0.1'],
      receiverStateDir,
      serviceEnv,
    );
    assert.equal(enabled.code, 0, enabled.stderr);
    assert.equal(enabled.json.changed, true);
    assert.equal(enabled.json.status.healthy, true);
    assert.equal(enabled.json.status.installed, true);
    assert.equal(enabled.json.status.enabled, true);
    assert.equal(enabled.json.status.loaded, true);
    assert.equal(enabled.json.status.running, true);
    assert.equal(enabled.json.status.supervised, true);
    assert.equal(enabled.json.status.daemonPid, enabled.json.status.launchdPid);
    assert.notEqual(enabled.json.status.daemonPid, detachedOwner.pid);
    assert.equal(isPidAlive(detachedOwner.pid), false, 'detached predecessor must not linger');
    execFileSync('plutil', ['-lint', enabled.json.status.plistPath], { stdio: 'pipe' });

    const supervisedPid = enabled.json.status.daemonPid as number;

    // 3. Avoid duplicate processes: re-running `service enable` and `node up` keeps the exact same supervised PID.
    const secondEnable = await runCliJson(
      ['service', 'enable', '--checkout-dir', WORKTREE_ROOT, '--advertised-host', '127.0.0.1'],
      receiverStateDir,
      serviceEnv,
    );
    assert.equal(secondEnable.code, 0, secondEnable.stderr);
    assert.equal(secondEnable.json.changed, false);
    assert.equal(secondEnable.json.status.daemonPid, supervisedPid);

    const redundantUp = await runCliJson(['node', 'up'], receiverStateDir);
    assert.equal(redundantUp.code, 0, redundantUp.stderr);
    assert.equal(redundantUp.json.running, true);
    assert.equal(redundantUp.json.supervised, true);
    assert.equal(liveDaemonOwner(receiverStateDir)?.pid, supervisedPid);
    const receiverEndpoint = redundantUp.json.endpoint as string;
    assert.ok(receiverEndpoint);

    // 4. Cross-node P2P delivery to the launchd-supervised receiver with ZERO receiver CLI invocation.
    const senderUp = await runCliJson(
      ['node', 'up', '--profile', 'personal-dev', '--member', 'sender', '--name', 'sender-mac', '--advertised-host', '127.0.0.1'],
      senderStateDir,
    );
    assert.equal(senderUp.code, 0, senderUp.stderr);
    const senderMount = await runCliJson(
      ['network', 'mount', networkId, '--passphrase', passphrase, '--seed', receiverEndpoint, '--gate', 'open'],
      senderStateDir,
    );
    assert.equal(senderMount.code, 0, senderMount.stderr);

    await waitUntil(async () => {
      const peers = await runCliJson(['peers', 'list', '--network', networkId], senderStateDir);
      return peers.code === 0 && Array.isArray(peers.json) && peers.json.some((p: any) => p.identity?.member === 'receiver');
    }, 'sender to discover launchd-supervised receiver');

    const firstSend = await runCliJson(
      [
        'send',
        '--network', networkId,
        '--to', 'member:receiver',
        '--topic', 'keepalive.verify.v1',
        '--subject', 'Before crash',
        '--body', 'Delivered without manual CLI on receiver',
      ],
      senderStateDir,
    );
    assert.equal(firstSend.code, 0, firstSend.stderr);
    assert.equal(firstSend.json.receipts?.[0]?.stage, 'dispatched');

    // 5. Simulate unexpected crash (SIGKILL) and verify launchd automatically recovers with a new supervised PID.
    process.kill(supervisedPid, 'SIGKILL');
    await waitUntil(async () => {
      const current = liveDaemonOwner(receiverStateDir);
      if (!current || current.pid === supervisedPid) {
        return false;
      }
      const st = await runCliJson(['service', 'status', '--checkout-dir', WORKTREE_ROOT], receiverStateDir, serviceEnv);
      return st.code === 0 && st.json.healthy === true && st.json.supervised === true && st.json.daemonPid === current.pid;
    }, 'launchd to respawn dealerd after SIGKILL', 25_000, 300);

    const afterCrash = await runCliJson(['service', 'status', '--checkout-dir', WORKTREE_ROOT], receiverStateDir, serviceEnv);
    assert.equal(afterCrash.code, 0, afterCrash.stderr);
    assert.equal(afterCrash.json.healthy, true);
    assert.equal(afterCrash.json.supervised, true);
    assert.notEqual(afterCrash.json.daemonPid, supervisedPid);
    assert.equal(afterCrash.json.daemonPid, afterCrash.json.launchdPid);
    const recoveredPid = afterCrash.json.daemonPid as number;

    // Confirm receiver still receives cross-node P2P messages after crash recovery (wait for peer card refresh if port changed).
    const recoveredNode = await runCliJson(['node', 'status'], receiverStateDir);
    assert.equal(recoveredNode.code, 0, recoveredNode.stderr);
    assert.equal(recoveredNode.json.supervised, true);
    if (recoveredNode.json.endpoint !== receiverEndpoint) {
      await runCliJson(
        ['network', 'mount', networkId, '--passphrase', passphrase, '--seed', recoveredNode.json.endpoint, '--gate', 'open'],
        senderStateDir,
      );
    }
    await waitUntil(async () => {
      const sendAfterCrash = await runCliJson(
        [
          'send',
          '--network', networkId,
          '--to', 'member:receiver',
          '--topic', 'keepalive.verify.v1',
          '--subject', 'After crash',
          '--body', 'Delivered after SIGKILL recovery',
        ],
        senderStateDir,
      );
      return sendAfterCrash.code === 0 && sendAfterCrash.json.receipts?.[0]?.stage === 'dispatched';
    }, 'post-crash P2P delivery to launchd-respawned receiver', 20_000, 500);

    const inboxAfterRecovery = await runCliJson(['inbox', 'list', '--all'], receiverStateDir);
    assert.equal(inboxAfterRecovery.code, 0, inboxAfterRecovery.stderr);
    const subjects = (inboxAfterRecovery.json.items ?? []).map((item: any) => item.envelope?.subject);
    assert.ok(subjects.includes('Before crash'));
    assert.ok(subjects.includes('After crash'));

    // 6. Drift detection and `dealer service repair`.
    const plistPath = afterCrash.json.plistPath as string;
    const tampered = readFileSync(plistPath, 'utf8').replace('<key>KeepAlive</key>\n\t<true/>', '<key>KeepAlive</key>\n\t<false/>');
    writeFileSync(plistPath, tampered, 'utf8');
    const driftedStatus = await runCliJson(['service', 'status', '--checkout-dir', WORKTREE_ROOT], receiverStateDir, serviceEnv);
    assert.equal(driftedStatus.code, 0, driftedStatus.stderr);
    assert.equal(driftedStatus.json.healthy, false);
    assert.ok(driftedStatus.json.issues.some((i: { code: string }) => i.code === 'plist_drift'));

    const repaired = await runCliJson(
      ['service', 'repair', '--checkout-dir', WORKTREE_ROOT, '--advertised-host', '127.0.0.1'],
      receiverStateDir,
      serviceEnv,
    );
    assert.equal(repaired.code, 0, repaired.stderr);
    assert.equal(repaired.json.changed, true);
    assert.ok(repaired.json.repairedIssues.includes('plist_drift'));
    assert.equal(repaired.json.status.healthy, true);
    assert.equal(repaired.json.status.supervised, true);
    assert.equal(repaired.json.status.plistDrifted, false);
    assert.notEqual(repaired.json.status.daemonPid, recoveredPid);
    const repairedPid = repaired.json.status.daemonPid as number;

    // 7. Explicit disable stops persistently and launchd must NOT respawn it.
    const disabled = await runCliJson(
      ['service', 'disable', '--checkout-dir', WORKTREE_ROOT],
      receiverStateDir,
    );
    assert.equal(disabled.code, 0, disabled.stderr);
    assert.equal(disabled.json.disabled, true);
    assert.equal(disabled.json.stopped, true);
    assert.equal(disabled.json.status.installed, false);
    assert.equal(disabled.json.status.loaded, false);
    assert.equal(disabled.json.status.running, false);
    assert.equal(existsSync(plistPath), false);
    assert.equal(isPidAlive(repairedPid), false);

    // Wait longer than ThrottleInterval (2s) to prove launchd does not respawn after disable.
    await new Promise(resolve => setTimeout(resolve, 3_500));
    const afterWaitService = await runCliJson(['service', 'status', '--checkout-dir', WORKTREE_ROOT], receiverStateDir);
    assert.equal(afterWaitService.code, 0, afterWaitService.stderr);
    assert.equal(afterWaitService.json.installed, false);
    assert.equal(afterWaitService.json.loaded, false);
    assert.equal(afterWaitService.json.running, false);
    assert.equal(afterWaitService.json.supervised, false);

    const offlineNode = await runCliJson(['node', 'status'], receiverStateDir);
    assert.equal(offlineNode.code, 0, offlineNode.stderr);
    assert.equal(offlineNode.json.running, false);
    assert.equal(offlineNode.json.supervised, false);
  },
);
