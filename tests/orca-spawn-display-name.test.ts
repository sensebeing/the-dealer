import test from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  MailboxStore,
  WakeupRedriveService,
  createOrcaSpawnExecutorPlugin,
  createOrcaTerminalWakeupDriver,
  readOrcaDriverConfig,
  runCommand,
  setOrcaWorkspaceComment,
  setOrcaWorkspaceMetadata,
} from '../packages/index.ts';
import type { CommandRequest, CommandRunner, ExecutionContext, MessageEnvelope } from '../packages/index.ts';

function tempDir(t: TestContext): string {
  const root = mkdtempSync(join(tmpdir(), 'dealer-spawn-display-name-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return root;
}

function makeEnvelope(id: string, payload: Record<string, unknown> = {}, patch: Partial<MessageEnvelope> = {}): MessageEnvelope {
  return {
    id,
    networkId: 'team',
    traceId: id,
    from: { nodeId: 'ed25519:' + 'a'.repeat(64), member: 'sender', nodeName: 'laptop' },
    routing: { mode: 'unicast' },
    kind: 'claim.feedback.v1',
    priority: 'normal',
    subject: `Feedback ${id}`,
    body: 'Investigate feedback issue',
    payload,
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: '',
    ...patch,
  };
}

function flagValue(args: readonly string[], flag: string): string | undefined {
  const idx = args.indexOf(flag);
  return idx >= 0 ? args[idx + 1] : undefined;
}

test('setOrcaWorkspaceMetadata combines --display-name and --comment, normalizes safely via shell:false, and skips empty calls', async t => {
  const root = tempDir(t);
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    return { stdout: JSON.stringify({ ok: true }) };
  };

  // Empty/whitespace metadata must not spawn any subprocess.
  await setOrcaWorkspaceMetadata(runner, 'orca', root, { displayName: '  \n\t  ', comment: '   ' });
  assert.equal(calls.length, 0);

  // Combines displayName + comment in a single worktree set call, normalizing displayName to <= 80 chars single line.
  const longMultiline = `  [prod]\n\t${'A'.repeat(100)}  `;
  await setOrcaWorkspaceMetadata(
    runner,
    'orca',
    root,
    { displayName: longMultiline, comment: 'line1\nline2' },
    { worktreeId: 'wt-meta-1' },
  );
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0].args.slice(0, 4), ['worktree', 'set', '--worktree', 'id:wt-meta-1']);
  const displayNameArg = flagValue(calls[0].args, '--display-name');
  assert.ok(displayNameArg);
  assert.equal(displayNameArg.includes('\n'), false);
  assert.equal(displayNameArg.length, 80);
  assert.equal(displayNameArg, `[prod] ${'A'.repeat(73)}`);
  assert.equal(flagValue(calls[0].args, '--comment'), 'line1 line2');
  assert.equal(calls[0].args.at(-1), '--json');

  // setOrcaWorkspaceComment remains a thin wrapper passing --comment only.
  await setOrcaWorkspaceComment(runner, 'orca', root, 'only comment', { worktreeId: 'wt-meta-1' });
  assert.equal(calls.length, 2);
  assert.equal(calls[1].args.includes('--display-name'), false);
  assert.equal(flagValue(calls[1].args, '--comment'), 'only comment');

  // Real subprocess verification: shell metacharacters are passed verbatim via shell: false.
  const marker = join(root, 'injected-marker');
  const argvDump = join(root, 'argv.json');
  const fakeOrca = join(root, 'fake-orca');
  writeFileSync(
    fakeOrca,
    `#!${process.execPath}
const fs = require('node:fs');
fs.writeFileSync(${JSON.stringify(argvDump)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({ ok: true }));
`,
    { mode: 0o755 },
  );
  const hostileName = `[prod] $(touch ${marker}) \`id\` 'quoted'\nnext line`;
  await setOrcaWorkspaceMetadata(runCommand, fakeOrca, root, { displayName: hostileName }, { worktreeId: 'wt-shell' });
  assert.equal(existsSync(marker), false, 'shell metacharacters must never execute');
  const recordedArgv = JSON.parse((await import('node:fs')).readFileSync(argvDump, 'utf8')) as string[];
  assert.equal(
    flagValue(recordedArgv, '--display-name'),
    `[prod] $(touch ${marker}) \`id\` 'quoted' next line`.slice(0, 80).trim(),
  );

  // readOrcaDriverConfig validates workspaceDisplayName as an optional string.
  assert.equal(readOrcaDriverConfig({ driverConfig: { workspaceDisplayName: '[prod] ok' } }).workspaceDisplayName, '[prod] ok');
  assert.throws(
    () => readOrcaDriverConfig({ driverConfig: { workspaceDisplayName: 123 } }),
    /Invalid Orca driver configuration: workspaceDisplayName/,
  );
});

test('interactive orca-spawn locks --display-name once before first wakeup, clears driverConfig, and never overwrites later renames', async t => {
  const root = tempDir(t);
  const spawnPath = join(root, 'spawned-wt');
  mkdirSync(spawnPath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.json'));
  t.after(() => store.close());

  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    const op = `${request.args[0]} ${request.args[1]}`;
    if (op === 'worktree create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: 'wt-fb-1' } } }) };
    }
    if (op === 'agent launch') {
      return { stdout: JSON.stringify({ ok: true, result: { outcome: { kind: 'terminal', handle: 'term-fb-1' } } }) };
    }
    if (op === 'worktree ps') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { worktrees: [{ path: spawnPath, worktreeId: 'wt-fb-1', unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }] },
        }),
      };
    }
    if (op === 'terminal list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { terminals: [{ handle: 'term-fb-1', connected: true, writable: true, preview: '> ', agentIdentity: 'antigravity' }] },
        }),
      };
    }
    return { stdout: JSON.stringify({ ok: true }) };
  };

  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner: runner,
    store,
    cwd: root,
    noParent: true,
    interactive: true,
  });
  const env = makeEnvelope('fb-1', {
    workspaceDisplayName: '[prod] 突然出了记录已完成的绿点',
    workspaceComment: 'Claim feedback fb-1',
  });
  const receipt = await executor.execute([env], { networkId: 'team', localNodeId: 'receiver' } as ExecutionContext, {});
  assert.equal(receipt.woke, true);

  const setIndex = calls.findIndex(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  const sendIndex = calls.findIndex(c => c.args[0] === 'terminal' && c.args[1] === 'send');
  assert.ok(setIndex >= 0, 'worktree set must be called');
  assert.ok(sendIndex > setIndex, 'worktree set must run before first terminal send wakeup pointer');

  const initialSets = calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  assert.equal(initialSets.length, 1);
  assert.equal(flagValue(initialSets[0].args, '--worktree'), 'id:wt-fb-1');
  assert.equal(flagValue(initialSets[0].args, '--display-name'), '[prod] 突然出了记录已完成的绿点');
  assert.equal(flagValue(initialSets[0].args, '--comment'), 'Claim feedback fb-1');

  const target = store.getWakeTarget('task:fb-1')!;
  assert.equal(target.driverConfig?.workspaceDisplayName, undefined, 'workspaceDisplayName must be cleared after first apply');
  assert.equal(target.driverConfig?.workspaceComment, 'Claim feedback fb-1');

  // Acknowledge the first wave and deliver a second message to the same task:fb-1 mailbox.
  const leased = store.check({ mailboxId: 'task:fb-1' });
  assert.ok(leased.deliveryId);
  store.ack(leased.deliveryId, 'task:fb-1');

  calls.length = 0;
  const followUp = makeEnvelope('fb-1-followup');
  store.enqueue([followUp], { mailboxId: 'task:fb-1' });
  const redrive = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: runner, enableReadinessSubscription: false })],
  });
  t.after(() => redrive.stop());
  const second = await redrive.flushMailbox('task:fb-1', { force: true });
  assert.equal(second.woke, true);

  const followUpSets = calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  assert.equal(followUpSets.length, 1);
  assert.equal(followUpSets[0].args.includes('--display-name'), false, 'second wakeup must never re-send --display-name');
  assert.equal(flagValue(followUpSets[0].args, '--comment'), 'Claim feedback fb-1');
});

test('transient initial worktree set failure retains workspaceDisplayName and retries once on WakeupRedriveService redrive', async t => {
  const root = tempDir(t);
  const spawnPath = join(root, 'spawned-retry');
  mkdirSync(spawnPath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.json'));
  t.after(() => store.close());

  const calls: CommandRequest[] = [];
  let launchReady = false;
  let failNextWorktreeSet = true;
  const runner: CommandRunner = async request => {
    calls.push(request);
    const op = `${request.args[0]} ${request.args[1]}`;
    if (op === 'worktree create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: 'wt-retry-1' } } }) };
    }
    if (op === 'worktree set') {
      if (failNextWorktreeSet) {
        failNextWorktreeSet = false;
        throw new Error('transient worktree set failure');
      }
      return { stdout: JSON.stringify({ ok: true }) };
    }
    if (op === 'agent launch') {
      if (!launchReady) {
        return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: { code: 'runtime_error', message: 'not ready' } }) };
      }
      return { stdout: JSON.stringify({ ok: true, result: { outcome: { kind: 'terminal', handle: 'term-retry-1' } } }) };
    }
    if (op === 'worktree ps') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { worktrees: [{ path: spawnPath, worktreeId: 'wt-retry-1', unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }] },
        }),
      };
    }
    if (op === 'terminal list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            terminals: launchReady
              ? [{ handle: 'term-retry-1', connected: true, writable: true, preview: '> ', agentIdentity: 'antigravity' }]
              : [],
          },
        }),
      };
    }
    return { stdout: JSON.stringify({ ok: true }) };
  };

  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner: runner,
    store,
    cwd: root,
    noParent: true,
    interactive: true,
  });
  const env = makeEnvelope('fb-retry', {
    workspaceDisplayName: '[dev] 排查下这个回复中提到的错误',
    workspaceComment: 'Retry feedback comment',
  });
  const receipt = await executor.execute([env], { networkId: 'team', localNodeId: 'receiver' } as ExecutionContext, {});
  assert.equal(receipt.woke, false);
  assert.equal(
    store.getWakeTarget('task:fb-retry')?.driverConfig?.workspaceDisplayName,
    '[dev] 排查下这个回复中提到的错误',
    'transient worktree set failure must retain workspaceDisplayName in durable driverConfig',
  );

  // Reload from disk and redrive via WakeupRedriveService.
  const reloaded = new MailboxStore(store.path);
  t.after(() => reloaded.close());
  launchReady = true;
  calls.length = 0;
  const redrive = new WakeupRedriveService({
    store: reloaded,
    flushIntervalMs: 100_000,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: runner, enableReadinessSubscription: false })],
  });
  t.after(() => redrive.stop());
  const firstRedrive = await redrive.flushMailbox('task:fb-retry', { force: true });
  assert.equal(firstRedrive.woke, true);

  const retrySets = calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  assert.equal(retrySets.length, 1);
  assert.equal(flagValue(retrySets[0].args, '--display-name'), '[dev] 排查下这个回复中提到的错误');
  assert.equal(flagValue(retrySets[0].args, '--comment'), 'Retry feedback comment');
  assert.equal(
    reloaded.getWakeTarget('task:fb-retry')?.driverConfig?.workspaceDisplayName,
    undefined,
    'redrive must clear workspaceDisplayName atomically after applying it once',
  );

  // Follow-up wakeup must not re-send --display-name.
  const leased = reloaded.check({ mailboxId: 'task:fb-retry' });
  assert.ok(leased.deliveryId);
  reloaded.ack(leased.deliveryId, 'task:fb-retry');
  reloaded.enqueue([makeEnvelope('fb-retry-2')], { mailboxId: 'task:fb-retry' });
  calls.length = 0;
  const secondRedrive = await redrive.flushMailbox('task:fb-retry', { force: true });
  assert.equal(secondRedrive.woke, true);
  const laterSets = calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  assert.equal(laterSets.length, 1);
  assert.equal(laterSets[0].args.includes('--display-name'), false);
  assert.equal(flagValue(laterSets[0].args, '--comment'), 'Retry feedback comment');
});

test('non-interactive orca-spawn applies normalized workspaceDisplayName before terminal create and survives metadata errors', async t => {
  const root = tempDir(t);
  const spawnPath = join(root, 'non-interactive-wt');
  mkdirSync(spawnPath, { recursive: true });

  const calls: CommandRequest[] = [];
  let failSet = false;
  const runner: CommandRunner = async request => {
    calls.push(request);
    const op = `${request.args[0]} ${request.args[1]}`;
    if (op === 'worktree create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: 'wt-ni-1' } } }) };
    }
    if (op === 'worktree set') {
      if (failSet) throw new Error('metadata unavailable');
      return { stdout: JSON.stringify({ ok: true }) };
    }
    if (op === 'terminal create') {
      return { stdout: JSON.stringify({ ok: true, result: { terminal: { handle: 'term-ni-1' } } }) };
    }
    return { stdout: JSON.stringify({ ok: true }) };
  };

  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner: runner,
    cwd: root,
    noParent: true,
    interactive: false,
  });
  const env = makeEnvelope('ni-1', {
    workspaceDisplayName: `  [prod]\nLine2 ${'x'.repeat(100)}  `,
    workspaceComment: 'Non-interactive note',
  });
  const receipt = await executor.execute([env], { networkId: 'team', localNodeId: 'receiver' } as ExecutionContext, {});
  assert.equal(receipt.warning, undefined);
  assert.deepEqual(
    calls.map(c => `${c.args[0]} ${c.args[1]}`),
    ['worktree create', 'worktree set', 'terminal create'],
  );
  const displayNameArg = flagValue(calls[1].args, '--display-name');
  assert.ok(displayNameArg);
  assert.equal(displayNameArg.includes('\n'), false);
  assert.equal(displayNameArg.length, 80);
  assert.equal(flagValue(calls[1].args, '--comment'), 'Non-interactive note');

  // Best-effort: metadata failure does not abort non-interactive terminal creation.
  calls.length = 0;
  failSet = true;
  const degraded = await executor.execute(
    [makeEnvelope('ni-2', { workspaceDisplayName: '[prod] Best effort' })],
    { networkId: 'team', localNodeId: 'receiver' } as ExecutionContext,
    {},
  );
  assert.match(String(degraded.warning), /metadata unavailable/);
  assert.deepEqual(
    calls.map(c => `${c.args[0]} ${c.args[1]}`),
    ['worktree create', 'worktree set', 'terminal create'],
  );
});
