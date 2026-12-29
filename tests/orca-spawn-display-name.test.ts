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
    if (op === 'orchestration send') {
      return { stdout: JSON.stringify({ ok: true, result: { messageId: `msg-${calls.length}` } }) };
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
  const sendIndex = calls.findIndex(c => c.args[0] === 'orchestration' && c.args[1] === 'send');
  assert.ok(setIndex >= 0, 'worktree set must be called');
  assert.ok(sendIndex > setIndex, 'worktree set must run before first orchestration send wakeup pointer');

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
    if (op === 'orchestration send') {
      return { stdout: JSON.stringify({ ok: true, result: { messageId: `msg-${calls.length}` } }) };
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

  const retrySetIndex = calls.findIndex(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  const retrySendIndex = calls.findIndex(c => c.args[0] === 'orchestration' && c.args[1] === 'send');
  assert.ok(retrySetIndex >= 0, 'recovery redrive must call worktree set');
  assert.ok(retrySendIndex > retrySetIndex, 'recovery redrive must apply --display-name before orchestration send');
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

test('chat surface orca-spawn recovery applies pending --display-name before agent send and clears it', async t => {
  const root = tempDir(t);
  const spawnPath = join(root, 'spawned-chat-retry');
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
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: 'wt-chat-1' } } }) };
    }
    if (op === 'worktree set') {
      if (failNextWorktreeSet) {
        failNextWorktreeSet = false;
        throw new Error('transient chat worktree set failure');
      }
      return { stdout: JSON.stringify({ ok: true }) };
    }
    if (op === 'agent launch') {
      if (!launchReady) {
        return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: { code: 'runtime_error', message: 'chat not ready' } }) };
      }
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            outcome: {
              kind: 'structured',
              sessionId: 'sess-chat-1',
              handle: 'structured-agent-session-sess-chat-1',
            },
          },
        }),
      };
    }
    if (op === 'worktree ps') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            worktrees: [{ path: spawnPath, worktreeId: 'wt-chat-1', unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }],
          },
        }),
      };
    }
    if (op === 'terminal list') {
      return { stdout: JSON.stringify({ ok: true, result: { truncated: false, terminals: [] } }) };
    }
    if (op === 'agent list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            agents: launchReady
              ? [{
                  orcaSessionId: 'sess-chat-1',
                  kind: 'chat',
                  agent: 'antigravity',
                  state: 'done',
                  worktreeId: 'wt-chat-1',
                  paneKey: 'structured-agent-session-sess-chat-1:leaf',
                }]
              : [],
          },
        }),
      };
    }
    if (op === 'agent show') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            orcaSessionId: 'sess-chat-1',
            kind: 'chat',
            places: [{
              orcaSessionId: 'sess-chat-1',
              kind: 'chat',
              agent: 'antigravity',
              state: 'done',
              worktreeId: 'wt-chat-1',
              paneKey: 'structured-agent-session-sess-chat-1:leaf',
            }],
          },
        }),
      };
    }
    if (op === 'agent send') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            status: 'accepted',
            receipt: { v: 1, kind: 'chat', orcaSessionId: 'sess-chat-1', requestId: 'req-chat-1', delivery: 'admitted_submitted' },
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
    surface: 'chat',
  });
  const env = makeEnvelope('fb-chat-retry', {
    workspaceDisplayName: '[prod] Chat 恢复前命名',
    workspaceComment: 'Chat feedback comment',
  });
  const receipt = await executor.execute([env], { networkId: 'team', localNodeId: 'receiver' } as ExecutionContext, {});
  assert.equal(receipt.woke, false);
  assert.equal(store.getWakeTarget('task:fb-chat-retry')?.driverConfig?.workspaceDisplayName, '[prod] Chat 恢复前命名');

  launchReady = true;
  calls.length = 0;
  const redrive = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: runner, enableReadinessSubscription: false })],
  });
  t.after(() => redrive.stop());
  const recovered = await redrive.flushMailbox('task:fb-chat-retry', { force: true });
  assert.equal(recovered.woke, true);

  const setIndex = calls.findIndex(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  const sendIndex = calls.findIndex(c => c.args[0] === 'agent' && c.args[1] === 'send');
  assert.ok(setIndex >= 0, 'chat recovery must call worktree set');
  assert.ok(sendIndex > setIndex, 'chat recovery must apply --display-name before agent send');
  const setCalls = calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  assert.equal(setCalls.length, 1);
  assert.equal(flagValue(setCalls[0].args, '--display-name'), '[prod] Chat 恢复前命名');
  assert.equal(flagValue(setCalls[0].args, '--comment'), 'Chat feedback comment');
  assert.equal(store.getWakeTarget('task:fb-chat-retry')?.driverConfig?.workspaceDisplayName, undefined);

  const leased = store.check({ mailboxId: 'task:fb-chat-retry' });
  assert.ok(leased.deliveryId);
  store.ack(leased.deliveryId, 'task:fb-chat-retry');
  store.enqueue([makeEnvelope('fb-chat-retry-2')], { mailboxId: 'task:fb-chat-retry' });
  calls.length = 0;
  const followUp = await redrive.flushMailbox('task:fb-chat-retry', { force: true });
  assert.equal(followUp.woke, true);
  const laterSets = calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set');
  assert.equal(laterSets.length, 1);
  assert.equal(laterSets[0].args.includes('--display-name'), false);
  assert.equal(flagValue(laterSets[0].args, '--comment'), 'Chat feedback comment');
});

test('initial metadata failure followed by successful launch and delivery retires workspaceDisplayName so later wakes preserve renames', async t => {
  for (const surface of ['terminal', 'chat'] as const) {
    const root = tempDir(t);
    const spawnPath = join(root, `spawned-${surface}-fail-meta`);
    mkdirSync(spawnPath, { recursive: true });
    const store = new MailboxStore(join(root, 'mailbox.json'));
    t.after(() => store.close());

    const calls: CommandRequest[] = [];
    let failFirstWorktreeSet = true;
    const runner: CommandRunner = async request => {
      calls.push(request);
      const op = `${request.args[0]} ${request.args[1]}`;
      if (op === 'worktree create') {
        return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: `wt-${surface}` } } }) };
      }
      if (op === 'worktree set') {
        if (failFirstWorktreeSet) {
          failFirstWorktreeSet = false;
          throw new Error('metadata temporarily unavailable');
        }
        return { stdout: JSON.stringify({ ok: true }) };
      }
      if (op === 'agent launch') {
        return surface === 'chat'
          ? {
              stdout: JSON.stringify({
                ok: true,
                result: { outcome: { kind: 'structured', sessionId: 'sess-ok', handle: 'structured-agent-session-sess-ok' } },
              }),
            }
          : { stdout: JSON.stringify({ ok: true, result: { outcome: { kind: 'terminal', handle: 'term-ok' } } }) };
      }
      if (op === 'worktree ps') {
        return {
          stdout: JSON.stringify({
            ok: true,
            result: {
              truncated: false,
              worktrees: [{ path: spawnPath, worktreeId: `wt-${surface}`, unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }],
            },
          }),
        };
      }
      if (op === 'terminal list') {
        return {
          stdout: JSON.stringify({
            ok: true,
            result: {
              truncated: false,
              terminals: surface === 'terminal'
                ? [{ handle: 'term-ok', connected: true, writable: true, preview: '> ', agentIdentity: 'antigravity' }]
                : [],
            },
          }),
        };
      }
      if (op === 'agent list') {
        return {
          stdout: JSON.stringify({
            ok: true,
            result: {
              truncated: false,
              agents: [{
                orcaSessionId: 'sess-ok',
                kind: 'chat',
                agent: 'antigravity',
                state: 'done',
                worktreeId: `wt-${surface}`,
                paneKey: 'structured-agent-session-sess-ok:leaf',
              }],
            },
          }),
        };
      }
      if (op === 'agent show') {
        return {
          stdout: JSON.stringify({
            ok: true,
            result: {
              orcaSessionId: 'sess-ok',
              kind: 'chat',
              places: [{
                orcaSessionId: 'sess-ok',
                kind: 'chat',
                agent: 'antigravity',
                state: 'done',
                worktreeId: `wt-${surface}`,
                paneKey: 'structured-agent-session-sess-ok:leaf',
              }],
            },
          }),
        };
      }
      if (op === 'agent send') {
        return {
          stdout: JSON.stringify({
            ok: true,
            result: {
              status: 'accepted',
              receipt: { v: 1, kind: 'chat', orcaSessionId: 'sess-ok', requestId: 'req-ok', delivery: 'admitted_submitted' },
            },
          }),
        };
      }
      if (op === 'orchestration send') {
        return { stdout: JSON.stringify({ ok: true, result: { messageId: `msg-${calls.length}` } }) };
      }
      return { stdout: JSON.stringify({ ok: true }) };
    };

    const executor = createOrcaSpawnExecutorPlugin({
      commandRunner: runner,
      store,
      cwd: root,
      noParent: true,
      interactive: true,
      surface,
    });
    const mailboxId = `task:fb-meta-fail-${surface}`;
    const env = makeEnvelope(`fb-meta-fail-${surface}`, {
      workspaceDisplayName: '[prod] 初始名字',
      workspaceComment: 'Keep comment',
    });
    const receipt = await executor.execute([env], { networkId: 'team', localNodeId: 'receiver' } as ExecutionContext, {});
    assert.equal(receipt.woke, true, `${surface}: pointer delivery still succeeds when metadata fails`);
    assert.match(String(receipt.warning), /metadata temporarily unavailable/);
    assert.equal(
      store.getWakeTarget(mailboxId)?.driverConfig?.workspaceDisplayName,
      undefined,
      `${surface}: delivered initial pointer must retire workspaceDisplayName so later wakes cannot overwrite user/agent renames`,
    );

    const leased = store.check({ mailboxId });
    assert.ok(leased.deliveryId);
    store.ack(leased.deliveryId, mailboxId);
    store.enqueue([makeEnvelope(`fb-meta-fail-${surface}-2`)], { mailboxId });
    calls.length = 0;
    const redrive = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: runner, enableReadinessSubscription: false })],
    });
    t.after(() => redrive.stop());
    const second = await redrive.flushMailbox(mailboxId, { force: true });
    assert.equal(second.woke, true);
    const laterSets = calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set');
    assert.equal(laterSets.length, 1);
    assert.equal(laterSets[0].args.includes('--display-name'), false, `${surface}: later wake must never overwrite manual/agent rename`);
    assert.equal(flagValue(laterSets[0].args, '--comment'), 'Keep comment');
  }
});

test('consumer-confirmed delivery followed by send error retires pending workspaceDisplayName on both initial spawn and redrive', async t => {
  for (const mode of ['initial-spawn', 'redrive'] as const) {
    const root = tempDir(t);
    const spawnPath = join(root, `spawned-${mode}-consumer-confirm`);
    mkdirSync(spawnPath, { recursive: true });
    const store = new MailboxStore(join(root, 'mailbox.json'));
    t.after(() => store.close());

    const mailboxId = `task:fb-confirm-${mode}`;
    const calls: CommandRequest[] = [];
    let launchReady = mode === 'initial-spawn';
    let failWorktreeSet = true;
    let simulateConsumerConfirmOnSend = true;

    const runner: CommandRunner = async request => {
      calls.push(request);
      const op = `${request.args[0]} ${request.args[1]}`;
      if (op === 'worktree create') {
        return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: `wt-${mode}` } } }) };
      }
      if (op === 'worktree set') {
        if (failWorktreeSet) throw new Error('metadata unavailable during initial wake');
        return { stdout: JSON.stringify({ ok: true }) };
      }
      if (op === 'agent launch') {
        if (!launchReady) {
          return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: { code: 'runtime_error', message: 'not ready yet' } }) };
        }
        return { stdout: JSON.stringify({ ok: true, result: { outcome: { kind: 'terminal', handle: 'term-confirm' } } }) };
      }
      if (op === 'worktree ps') {
        return {
          stdout: JSON.stringify({
            ok: true,
            result: { worktrees: [{ path: spawnPath, worktreeId: `wt-${mode}`, unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }] },
          }),
        };
      }
      if (op === 'terminal list') {
        return {
          stdout: JSON.stringify({
            ok: true,
            result: {
              terminals: launchReady
                ? [{ handle: 'term-confirm', connected: true, writable: true, preview: '> ', agentIdentity: 'antigravity' }]
                : [],
            },
          }),
        };
      }
      if (op === 'orchestration send' && simulateConsumerConfirmOnSend) {
        simulateConsumerConfirmOnSend = false;
        // Agent receives the pointer and checks/acks the mailbox before the send CLI command errors.
        const leased = store.check({ mailboxId });
        assert.ok(leased.deliveryId);
        store.ack(leased.deliveryId, mailboxId);
        throw new Error('orchestration send dropped after agent received pointer');
      }
      if (op === 'orchestration send') {
        return { stdout: JSON.stringify({ ok: true, result: { messageId: `msg-${calls.length}` } }) };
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
    const receipt = await executor.execute(
      [makeEnvelope(`fb-confirm-${mode}`, { workspaceDisplayName: '[prod] 原初始名', workspaceComment: 'Followup comment' })],
      { networkId: 'team', localNodeId: 'receiver' } as ExecutionContext,
      {},
    );

    const redrive = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: runner, enableReadinessSubscription: false })],
    });
    t.after(() => redrive.stop());

    if (mode === 'initial-spawn') {
      assert.equal(receipt.woke, true, 'consumer confirmation counts initial delivery as sent');
    } else {
      assert.equal(receipt.woke, false);
      assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.workspaceDisplayName, '[prod] 原初始名');
      launchReady = true;
      await redrive.flushMailbox(mailboxId, { force: true });
    }

    assert.equal(
      store.getWakeTarget(mailboxId)?.driverConfig?.workspaceDisplayName,
      undefined,
      `${mode}: consumer-confirmed delivery must retire workspaceDisplayName even when send throws`,
    );

    // Later wake (with metadata CLI healthy again) must NOT re-apply the original display name.
    failWorktreeSet = false;
    calls.length = 0;
    store.enqueue([makeEnvelope(`fb-confirm-${mode}-2`)], { mailboxId });
    const next = await redrive.flushMailbox(mailboxId, { force: true });
    assert.equal(next.woke, true);
    const laterSets = calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set');
    assert.equal(laterSets.length, 1);
    assert.equal(laterSets[0].args.includes('--display-name'), false, `${mode}: subsequent wake must preserve later rename`);
    assert.equal(flagValue(laterSets[0].args, '--comment'), 'Followup comment');
  }
});
