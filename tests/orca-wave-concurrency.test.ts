import test from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  DEFAULT_TOPIC_BINDING_KEY,
  DealerNodeRuntime,
  MailboxStore,
  WakeupRedriveService,
  buildAgentBindingPreset,
  createOrcaExecutorPlugin,
  createOrcaWakeupDrivers,
  createOrcaWaveExecutorPlugin,
  runDealerCli,
  validateConfig,
  validateTopicBindings,
} from '../packages/index.ts';
import type {
  CommandRequest,
  CommandRunner,
  ExecutionContext,
  MessageEnvelope,
  WakeupDriver,
} from '../packages/index.ts';

function directory(t: TestContext): string {
  const root = mkdtempSync(join(tmpdir(), 'dealer-orca-wave-concurrency-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return root;
}

function makeEnvelope(id: string, patch: Partial<MessageEnvelope> = {}): MessageEnvelope {
  return {
    id,
    networkId: 'team',
    traceId: id,
    from: { nodeId: `ed25519:${'a'.repeat(64)}`, member: 'alice', nodeName: 'laptop' },
    routing: { mode: 'unicast' },
    kind: 'collab.request.v4',
    priority: 'normal',
    subject: `Subject ${id}`,
    body: `Body ${id}`,
    payload: {},
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: '',
    ...patch,
  };
}

function makeContext(): ExecutionContext {
  return {
    networkId: 'team',
    fromNodeId: `ed25519:${'a'.repeat(64)}`,
    signal: new AbortController().signal,
  };
}

async function runCliJson(args: string[], options: { runtime?: DealerNodeRuntime; stateDir?: string }) {
  const stdout: string[] = [];
  const stderr: string[] = [];
  const code = await runDealerCli([...args, '--json'], {
    ...options,
    stdout: line => stdout.push(line),
    stderr: line => stderr.push(line),
  });
  return { code, stdout: stdout.join('\n'), stderr: stderr.join('\n') };
}

interface FakeOrcaState {
  workspacePath: string;
  worktreeId: string;
  terminals: Map<string, { handle: string; tabId: string; leafId: string; agent: string; busy: boolean; childWorktreeBusy?: boolean }>;
  nextTermIndex: number;
  calls: { args: string[] }[];
  launchedHandles: string[];
  sentPointers: { handle: string; text: string }[];
  worktreeCreateCount: number;
}

function createFakeOrcaRunner(state: FakeOrcaState): CommandRunner {
  return async (request: CommandRequest) => {
    const args = [...request.args];
    state.calls.push({ args });
    const ok = (result: unknown) => ({ stdout: JSON.stringify({ ok: true, result }), stderr: '', exitCode: 0 });

    if (args[0] === 'worktree' && args[1] === 'create') {
      state.worktreeCreateCount += 1;
      return ok({ path: `${state.workspacePath}-unexpected-wt` });
    }

    if (args[0] === 'worktree' && args[1] === 'list') {
      const worktrees: any[] = [{ id: state.worktreeId, path: state.workspacePath }];
      for (const term of state.terminals.values()) {
        if (term.childWorktreeBusy) {
          worktrees.push({
            id: `wt-child-${term.handle}`,
            path: `${state.workspacePath}/child-${term.handle}`,
            lineage: { createdByTerminalHandle: term.handle },
          });
        }
      }
      return ok({ worktrees });
    }

    if (args[0] === 'worktree' && args[1] === 'ps') {
      const worktrees: any[] = [];
      const childWorktreeIds: string[] = [];
      for (const term of state.terminals.values()) {
        if (term.childWorktreeBusy) {
          const childId = `wt-child-${term.handle}`;
          childWorktreeIds.push(childId);
          worktrees.push({
            path: `${state.workspacePath}/child-${term.handle}`,
            worktreeId: childId,
            childWorktreeIds: [],
            liveTerminalCount: 1,
            unverifiableTerminalCount: 0,
            agents: [{ state: 'working', paneKey: `child-${term.handle}:root` }],
          });
        }
      }
      worktrees.unshift({
        path: state.workspacePath,
        worktreeId: state.worktreeId,
        childWorktreeIds,
        liveTerminalCount: state.terminals.size,
        unverifiableTerminalCount: 0,
        agents: [...state.terminals.values()].map(term => ({
          state: term.busy ? 'working' : 'done',
          paneKey: `${term.tabId}:${term.leafId}`,
        })),
      });
      return ok({ truncated: false, worktrees });
    }

    if (args[0] === 'terminal' && args[1] === 'list') {
      const wtIdx = args.indexOf('--worktree');
      const selector = wtIdx >= 0 ? args[wtIdx + 1] : '';
      for (const term of state.terminals.values()) {
        if (term.childWorktreeBusy && selector.includes(`wt-child-${term.handle}`)) {
          return ok({
            truncated: false,
            terminals: [{
              handle: `child-term-${term.handle}`,
              tabId: `child-${term.handle}`,
              leafId: 'root',
              connected: true,
              writable: true,
              agentIdentity: term.agent,
              preview: 'Working...',
            }],
          });
        }
      }
      return ok({
        truncated: false,
        terminals: [...state.terminals.values()].map(term => ({
          handle: term.handle,
          tabId: term.tabId,
          leafId: term.leafId,
          connected: true,
          writable: true,
          agentIdentity: term.agent,
          preview: term.busy ? 'Working...' : '› ',
        })),
      });
    }

    if (args[0] === 'terminal' && args[1] === 'wait') {
      const handle = args[args.indexOf('--terminal') + 1];
      const term = state.terminals.get(handle);
      return { stdout: JSON.stringify({ ok: Boolean(term && !term.busy) }), stderr: '', exitCode: 0 };
    }

    if (args[0] === 'terminal' && args[1] === 'read') {
      const handle = args[args.indexOf('--terminal') + 1];
      const term = state.terminals.get(handle);
      return ok({
        handle,
        connected: true,
        writable: true,
        text: term?.busy ? 'Working...' : '› ',
      });
    }

    if (args[0] === 'agent' && args[1] === 'launch') {
      const handle = `term-${state.nextTermIndex++}`;
      const agentIdx = args.indexOf('--agent');
      const agent = agentIdx >= 0 ? args[agentIdx + 1] : 'codex';
      state.terminals.set(handle, { handle, tabId: handle, leafId: 'root', agent, busy: false });
      state.launchedHandles.push(handle);
      return ok({ outcome: { kind: 'terminal', handle } });
    }

    if (args[0] === 'terminal' && args[1] === 'send') {
      const handle = args[args.indexOf('--terminal') + 1];
      const text = args[args.indexOf('--text') + 1] ?? '';
      const term = state.terminals.get(handle);
      state.sentPointers.push({ handle, text });
      return ok({
        send: {
          accepted: true,
          prompt: {
            provider: term?.agent ?? 'codex',
            observation: 'supported',
            stages: ['input_accepted', 'turn_started'],
            requestId: `req-${state.sentPointers.length}`,
          },
        },
      });
    }

    if (args[0] === 'worktree' && args[1] === 'comment') {
      return ok({ updated: true });
    }

    if (args[0] === 'terminal' && args[1] === 'close') {
      const handle = args[args.indexOf('--terminal') + 1];
      state.terminals.delete(handle);
      return ok({ closed: true });
    }

    throw new Error(`Unexpected orca command: ${args.join(' ')}`);
  };
}

test('1. config and preset validation enforces maxConcurrency bounds, mode, pinning, stream shape, and executor capability', async t => {
  const root = directory(t);
  const stateDir = join(root, 'state');

  // Accepts 1..16 on orca (wave) and orca-wave
  for (const maxConcurrency of [1, 2, 4, 16]) {
    validateTopicBindings(
      { [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'orca', mode: 'wave', mailboxId: 'stream:inbox', workspacePath: '/tmp/ws', maxConcurrency } },
      ['orca'],
    );
    validateTopicBindings(
      { alerts: { executor: 'orca-wave', workspacePath: '/tmp/ws', maxConcurrency } },
      ['orca-wave'],
    );
    validateTopicBindings(
      { 'alerts:ops': { executor: 'orca', mode: 'wave', workspacePath: '/tmp/ws', maxConcurrency } },
      ['orca'],
    );
  }

  // Rejects invalid numeric bounds & non-integers
  for (const bad of [0, -1, 17, 1.5, Number.NaN, '4' as unknown as number]) {
    assert.throws(
      () => validateTopicBindings(
        { alerts: { executor: 'orca', mode: 'wave', workspacePath: '/tmp/ws', maxConcurrency: bad } },
        ['orca'],
      ),
      /Invalid topic binding: alerts/,
      `should reject maxConcurrency=${String(bad)}`,
    );
  }

  // Rejects non-wave modes (fixed, spawn, inbox-only)
  for (const mode of ['fixed', 'spawn', 'inbox-only'] as const) {
    assert.throws(
      () => validateTopicBindings(
        { alerts: { executor: 'orca', mode, mailboxId: 'stream:alerts', workspacePath: '/tmp/ws', maxConcurrency: 2 } },
        ['orca'],
      ),
      /Invalid topic binding: alerts/,
      `should reject mode=${mode}`,
    );
  }

  // Rejects single-conversation pinning fields (terminalHandle, runId, sessionId)
  for (const pin of [
    { terminalHandle: 'term-1' },
    { runId: 'run-1' },
    { sessionId: 'sess-1' },
  ]) {
    assert.throws(
      () => validateTopicBindings(
        { alerts: { executor: 'orca', mode: 'wave', workspacePath: '/tmp/ws', maxConcurrency: 2, ...pin } },
        ['orca'],
      ),
      /Invalid topic binding: alerts/,
      `should reject pin ${JSON.stringify(pin)}`,
    );
  }

  // Rejects already-slotted or non-stream mailboxId / streamKey / compound topic stream
  for (const [key, binding] of [
    ['alerts', { executor: 'orca', mode: 'wave', mailboxId: 'stream:alerts:2', workspacePath: '/tmp/ws', maxConcurrency: 2 }],
    ['alerts', { executor: 'orca', mode: 'wave', mailboxId: 'worktree:wt-1', workspacePath: '/tmp/ws', maxConcurrency: 2 }],
    ['alerts', { executor: 'orca', mode: 'wave', mailboxId: 'default', workspacePath: '/tmp/ws', maxConcurrency: 2 }],
    ['alerts', { executor: 'orca', mode: 'wave', streamKey: 'alerts:2', workspacePath: '/tmp/ws', maxConcurrency: 2 }],
    ['alerts:tools-alert:2', { executor: 'orca', mode: 'wave', workspacePath: '/tmp/ws', maxConcurrency: 2 }],
  ] as const) {
    assert.throws(
      () => validateTopicBindings({ [key]: { ...binding } }, ['orca']),
      new RegExp(`Invalid topic binding: ${key}`),
      `should reject slotted/non-stream ${key}`,
    );
  }

  // Rejects non-Orca / unsupported executors (fail-closed via descriptor.acceptsMaxConcurrency)
  for (const [executor, extra] of [
    ['orca-spawn', {}],
    ['codex', { mode: 'wave', workspacePath: '/tmp/ws' }],
    ['codex-cli', { mode: 'wave', workspacePath: '/tmp/ws' }],
    ['inbox', { mode: 'inbox-only', mailboxId: 'stream:inbox' }],
    ['custom-plugin', { mode: 'wave', mailboxId: 'stream:inbox' }],
  ] as const) {
    assert.throws(
      () => validateTopicBindings(
        { alerts: { executor, ...extra, maxConcurrency: 2 } },
        [executor],
      ),
      /Invalid topic binding: alerts/,
      `should reject executor=${executor}`,
    );
  }

  // buildAgentBindingPreset + CLI --max-concurrency
  const preset = buildAgentBindingPreset({
    host: 'orca',
    mode: 'wave',
    workspacePath: join(root, 'inbox-ws'),
    maxConcurrency: 4,
  });
  assert.equal(preset.topic, DEFAULT_TOPIC_BINDING_KEY);
  assert.equal(preset.binding.executor, 'orca');
  assert.equal(preset.binding.mode, 'wave');
  assert.equal(preset.binding.mailboxId, 'stream:inbox');
  assert.equal(preset.binding.maxConcurrency, 4);

  assert.throws(
    () => buildAgentBindingPreset({ host: 'orca', mode: 'fixed', workspacePath: join(root, 'ws'), maxConcurrency: 4 }),
    /Invalid topic binding/,
  );
  assert.throws(
    () => buildAgentBindingPreset({ host: 'codex', mode: 'wave', workspacePath: join(root, 'ws'), maxConcurrency: 4 }),
    /Invalid topic binding/,
  );

  const cliOk = await runCliJson(
    ['setup', 'binding-preset', '--host', 'orca', '--mode', 'wave', '--workspace-path', join(root, 'ws'), '--max-concurrency', '4'],
    { stateDir },
  );
  assert.equal(cliOk.code, 0, cliOk.stderr);
  assert.equal(JSON.parse(cliOk.stdout).binding.maxConcurrency, 4);

  for (const badArgs of [
    ['setup', 'binding-preset', '--host', 'orca', '--mode', 'wave', '--max-concurrency', '0'],
    ['setup', 'binding-preset', '--host', 'orca', '--mode', 'wave', '--max-concurrency', '17'],
    ['setup', 'binding-preset', '--host', 'orca', '--mode', 'wave', '--max-concurrency', '1.5'],
    ['setup', 'binding-preset', '--host', 'orca', '--mode', 'fixed', '--max-concurrency', '2'],
    ['setup', 'binding-preset', '--host', 'codex', '--mode', 'wave', '--max-concurrency', '2'],
  ]) {
    const res = await runCliJson(badArgs, { stateDir });
    assert.notEqual(res.code, 0, `expected failure for ${badArgs.join(' ')}`);
  }

  // apply-preset persists maxConcurrency
  const runtime = new DealerNodeRuntime({
    stateDir: join(root, 'apply-state'),
    member: 'ben',
    name: 'mini',
    transport: { discoveryDir: join(root, 'discovery') },
  });
  await runtime.start();
  t.after(() => runtime.stop());
  const applied = await runCliJson(
    ['setup', 'apply-preset', '--host', 'orca', '--mode', 'wave', '--workspace-path', join(root, 'ws'), '--max-concurrency', '3'],
    { runtime },
  );
  assert.equal(applied.code, 0, applied.stderr);
  assert.equal(JSON.parse(applied.stdout).binding.maxConcurrency, 3);
  assert.equal(runtime.config.topicBindings?.[DEFAULT_TOPIC_BINDING_KEY]?.maxConcurrency, 3);
});

test('2. busy-slot spillover routes new threads to stream:inbox:2 (active lease and busy Orca terminal/child worktree) with fresh tab in same workspace', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.sqlite'));
  const orcaState: FakeOrcaState = {
    workspacePath,
    worktreeId: 'wt-inbox',
    terminals: new Map([
      ['term-1', { handle: 'term-1', tabId: 'term-1', leafId: 'root', agent: 'codex', busy: false }],
    ]),
    nextTermIndex: 2,
    calls: [],
    launchedHandles: [],
    sentPointers: [],
    worktreeCreateCount: 0,
  };
  const runner = createFakeOrcaRunner(orcaState);
  const wakeup = new WakeupRedriveService({
    store,
    drivers: createOrcaWakeupDrivers({ commandRunner: runner, freshTabIdleTimeoutMs: 500, readScreen: false }),
    flushIntervalMs: 60_000,
    canInheritSlotTarget: (mailboxId, baseMailboxId) =>
      baseMailboxId === 'stream:inbox' && (mailboxId === 'stream:inbox:2' || mailboxId === 'stream:inbox:3'),
  });
  t.after(async () => {
    await wakeup.stop();
    store.close();
  });

  const binding = {
    executor: 'orca',
    mode: 'wave' as const,
    mailboxId: 'stream:inbox',
    workspacePath,
    worktreeId: 'wt-inbox',
    agent: 'codex',
    rotateAfterWaves: 1,
    maxConcurrency: 3,
  };
  const executor = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: runner,
    resolveTopicBinding: () => binding,
  });

  // Case 2a: Slot 1 holds an active unacknowledged lease
  store.enqueue([makeEnvelope('msg-1', { semantic: { type: 'message', threadId: 'thread-1' } })], {
    mailboxId: 'stream:inbox',
    wakeTarget: {
      driver: 'orca-terminal',
      rotateAfterWaves: 1,
      coalesceMs: 0,
      driverConfig: { workspacePath, worktreeId: 'wt-inbox', agent: 'codex', terminalHandle: 'term-1', paneKey: 'term-1:root' },
    },
  });
  // Clear pendingWake and hold an active lease on stream:inbox
  const leased1 = store.check({ mailboxId: 'stream:inbox' });
  assert.ok(leased1.deliveryId);
  store.upsertWakeTarget('stream:inbox', { pendingWake: false });

  orcaState.calls.length = 0;
  const receipt2 = await executor.execute(
    [makeEnvelope('msg-2', { semantic: { type: 'message', threadId: 'thread-2' } })],
    makeContext(),
    {},
  );
  assert.equal(receipt2.mailboxId, 'stream:inbox:2');
  assert.equal(receipt2.woke, true, `receipt2 reason: ${receipt2.reason}`);
  assert.equal(orcaState.worktreeCreateCount, 0, 'must open a tab in the same standing workspace, never a new worktree');
  assert.deepEqual(orcaState.launchedHandles, ['term-2']);
  assert.equal(orcaState.sentPointers.at(-1)?.handle, 'term-2');
  assert.match(orcaState.sentPointers.at(-1)!.text, /stream:inbox:2/);
  // Verify slot 1 was skipped via SQLite obligations without probing term-1 via terminal wait/read
  assert.equal(
    orcaState.calls.some(c => c.args[0] === 'terminal' && c.args.includes('term-1')),
    false,
    'must short-circuit busy SQLite slot 1 without invoking Orca subprocess for term-1',
  );

  // Case 2b: Ack slot 1 (no SQLite lease), but term-1 has a busy child worktree in Orca!
  // Also lease slot 2 so slot 3 is the next free slot.
  store.ack(leased1.deliveryId);
  const leased2 = store.check({ mailboxId: 'stream:inbox:2' });
  assert.ok(leased2.deliveryId);
  orcaState.terminals.get('term-1')!.childWorktreeBusy = true;

  const receipt3 = await executor.execute(
    [makeEnvelope('msg-3', { semantic: { type: 'message', threadId: 'thread-3' } })],
    makeContext(),
    {},
  );
  assert.equal(receipt3.mailboxId, 'stream:inbox:3');
  assert.equal(receipt3.woke, true);
  assert.equal(orcaState.worktreeCreateCount, 0);
  assert.deepEqual(orcaState.launchedHandles, ['term-2', 'term-3']);
  assert.equal(orcaState.sentPointers.at(-1)?.handle, 'term-3');
  assert.match(orcaState.sentPointers.at(-1)!.text, /stream:inbox:3/);
});

test('3. concurrent arrival race assigns distinct slots in same batch and across concurrent execute() calls', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.sqlite'));

  let activeFlushResolvers: (() => void)[] = [];
  const driver: WakeupDriver = {
    name: 'orca-terminal',
    async probeSlot() {
      // Simulate async Orca probe latency to expose race windows if unserialized
      await new Promise(resolve => setTimeout(resolve, 25));
      return { busy: false, ready: true };
    },
    async deliver({ mailboxId, preview }) {
      // Hold flush open briefly so concurrent execute() must NOT wait for slot 1 flush to select slot 2
      await new Promise<void>(resolve => {
        activeFlushResolvers.push(resolve);
        setTimeout(resolve, 40);
      });
      store.completeWakeDelivery(mailboxId, preview.items.at(-1)!.sequence);
      return { kind: 'delivered', pointer: `pointer:${mailboxId}` };
    },
  };
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [driver],
    flushIntervalMs: 60_000,
  });
  t.after(async () => {
    for (const resolve of activeFlushResolvers) resolve();
    await wakeup.stop();
    store.close();
  });

  const binding = {
    executor: 'orca-wave',
    mode: 'wave' as const,
    mailboxId: 'stream:inbox',
    workspacePath,
    maxConcurrency: 4,
  };
  const executor = createOrcaWaveExecutorPlugin({
    store,
    wakeup,
    resolveTopicBinding: () => binding,
  });

  // 3a. Two distinct new threads in the SAME batch
  const batchReceipt = await executor.execute(
    [
      makeEnvelope('batch-1', { semantic: { type: 'message', threadId: 't-batch-1' } }),
      makeEnvelope('batch-2', { semantic: { type: 'message', threadId: 't-batch-2' } }),
    ],
    makeContext(),
    {},
  );
  assert.deepEqual(batchReceipt.envelopeMailboxes, {
    'batch-1': 'stream:inbox',
    'batch-2': 'stream:inbox:2',
  });

  // 3b. Two distinct new threads arriving via CONCURRENT execute() calls
  const [conc1, conc2] = await Promise.all([
    executor.execute([makeEnvelope('conc-1', { semantic: { type: 'message', threadId: 't-conc-1' } })], makeContext(), {}),
    executor.execute([makeEnvelope('conc-2', { semantic: { type: 'message', threadId: 't-conc-2' } })], makeContext(), {}),
  ]);
  const assigned = [conc1.mailboxId, conc2.mailboxId].sort();
  assert.deepEqual(assigned, ['stream:inbox:3', 'stream:inbox:4']);
});

test('4. thread affinity, control frames, and explicit target/payload mailboxes never split or spill over', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.sqlite'));
  t.after(() => store.close());

  const binding = {
    executor: 'orca',
    mode: 'wave' as const,
    mailboxId: 'stream:inbox',
    workspacePath,
    maxConcurrency: 4,
  };
  const executor = createOrcaExecutorPlugin({
    store,
    resolveTopicBinding: () => binding,
  });

  // Land thread-1 on slot 1 (unpinned, active lease -> slot 1 is busy)
  const r1 = await executor.execute(
    [makeEnvelope('t1-m1', { semantic: { type: 'message', threadId: 'thread-1' } })],
    makeContext(),
    {},
  );
  assert.equal(r1.mailboxId, 'stream:inbox');
  const lease1 = store.check({ mailboxId: 'stream:inbox' });
  assert.ok(lease1.deliveryId);

  // Follow-up on thread-1 while slot 1 is busy and BEFORE tab pinning MUST stay in stream:inbox
  const r1Follow = await executor.execute(
    [makeEnvelope('t1-m2', { semantic: { type: 'message', threadId: 'thread-1' } })],
    makeContext(),
    {},
  );
  assert.equal(r1Follow.mailboxId, 'stream:inbox');

  // New thread-2 spills over to stream:inbox:2
  const r2 = await executor.execute(
    [makeEnvelope('t2-m1', { semantic: { type: 'message', threadId: 'thread-2' } })],
    makeContext(),
    {},
  );
  assert.equal(r2.mailboxId, 'stream:inbox:2');
  const lease2 = store.check({ mailboxId: 'stream:inbox:2' });
  assert.ok(lease2.deliveryId);

  // Control frames (reply, question, settle) on thread-2 MUST stay on stream:inbox:2 even while busy
  for (const type of ['reply', 'question', 'settle'] as const) {
    const ctrl = await executor.execute(
      [makeEnvelope(`t2-${type}`, {
        semantic: {
          type,
          threadId: 'thread-2',
          replyToId: 't2-m1',
          ...(type === 'settle' ? { outcome: 'succeeded' as const } : {}),
        },
      })],
      makeContext(),
      {},
    );
    assert.equal(ctrl.mailboxId, 'stream:inbox:2', `control frame ${type} must stay on stream:inbox:2`);
  }

  // Explicit semantic.targetMailbox and explicit payload.mailbox MUST stay on stream:inbox even while busy
  const explicitTarget = await executor.execute(
    [makeEnvelope('explicit-target', { semantic: { type: 'message', threadId: 'thread-explicit-1', targetMailbox: 'stream:inbox' } })],
    makeContext(),
    {},
  );
  assert.equal(explicitTarget.mailboxId, 'stream:inbox');

  const explicitPayload = await executor.execute(
    [makeEnvelope('explicit-payload', { semantic: { type: 'message', threadId: 'thread-explicit-2' }, payload: { mailbox: 'stream:inbox' } })],
    makeContext(),
    {},
  );
  assert.equal(explicitPayload.mailboxId, 'stream:inbox');

  // Question anchored solely by an existing default-only thread under a wildcard '*' pooled binding
  // must be classified as control (default mailbox, never spilled into concurrency slots)
  store.recordOutboundEnvelope(
    makeEnvelope('default-only-seed', { semantic: { type: 'message', threadId: 'thread-default-only' } }),
    [`ed25519:${'b'.repeat(64)}`],
    'default',
  );
  const wildcardExecutor = createOrcaExecutorPlugin({
    store,
    resolveTopicBinding: () => ({ ...binding, fallback: true }),
  });
  const defaultAnchored = await wildcardExecutor.execute(
    [makeEnvelope('default-only-q', {
      kind: 'collab.question.v1',
      semantic: { type: 'question', threadId: 'thread-default-only' },
    })],
    makeContext(),
    {},
  );
  assert.equal(defaultAnchored.mailboxId, 'default');
  assert.equal(store.list({ mailboxId: 'stream:inbox:3' }).totalCount, 0);
});

test('5. bounded overflow backpressure skips fenced slots, chooses least-loaded non-fenced slot, and falls back to base when all fenced', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.sqlite'));
  t.after(() => store.close());

  const binding = {
    executor: 'orca-wave',
    mode: 'wave' as const,
    mailboxId: 'stream:inbox',
    workspacePath,
    maxConcurrency: 3,
  };
  const executor = createOrcaWaveExecutorPlugin({
    store,
    resolveTopicBinding: () => binding,
  });

  // Slot 1: 2 queued items (not fenced)
  store.enqueue([
    makeEnvelope('s1-a', { semantic: { type: 'message', threadId: 't-s1-a' } }),
    makeEnvelope('s1-b', { semantic: { type: 'message', threadId: 't-s1-b' } }),
  ], { mailboxId: 'stream:inbox' });

  // Slot 2: 0 items, FENCED (deliveryInDoubt: true)
  store.parkWakeDelivery('stream:inbox:2', 'previous send uncertain');

  // Slot 3: 1 leased item (not fenced)
  store.enqueue([
    makeEnvelope('s3-a', { semantic: { type: 'message', threadId: 't-s3-a' } }),
  ], { mailboxId: 'stream:inbox:3' });
  store.check({ mailboxId: 'stream:inbox:3' });

  // Overflow #1: skips fenced slot 2, picks slot 3 (backlog 1 < slot 1 backlog 2)
  const overflow1 = await executor.execute(
    [makeEnvelope('ov-1', { semantic: { type: 'message', threadId: 't-ov-1' } })],
    makeContext(),
    {},
  );
  assert.equal(overflow1.mailboxId, 'stream:inbox:3');

  // Overflow #2: slot 1 (backlog 2) and slot 3 (backlog 2) tie -> picks lowest slot index (stream:inbox)
  const overflow2 = await executor.execute(
    [makeEnvelope('ov-2', { semantic: { type: 'message', threadId: 't-ov-2' } })],
    makeContext(),
    {},
  );
  assert.equal(overflow2.mailboxId, 'stream:inbox');

  // All fenced -> falls back to baseMailboxId (stream:inbox) so mail is always durably stored
  store.parkWakeDelivery('stream:inbox', 'slot 1 uncertain');
  store.parkWakeDelivery('stream:inbox:3', 'slot 3 uncertain');
  const allFenced = await executor.execute(
    [makeEnvelope('ov-fenced', { semantic: { type: 'message', threadId: 't-ov-fenced' } })],
    makeContext(),
    {},
  );
  assert.equal(allFenced.mailboxId, 'stream:inbox');
});

test('6. composition root supports wildcard "*" pooled slot inheritance, refreshTopicBindings sync, and Lark notification on stream:inbox:2', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox-ws');
  mkdirSync(workspacePath, { recursive: true });
  const orcaState: FakeOrcaState = {
    workspacePath,
    worktreeId: 'wt-inbox',
    terminals: new Map([
      ['term-1', { handle: 'term-1', tabId: 'term-1', leafId: 'root', agent: 'codex', busy: true }],
    ]),
    nextTermIndex: 2,
    calls: [],
    launchedHandles: [],
    sentPointers: [],
    worktreeCreateCount: 0,
  };
  const larkSent: string[] = [];
  const orcaRunner = createFakeOrcaRunner(orcaState);
  const combinedRunner: CommandRunner = async request => {
    if (request.command.includes('lark-cli')) {
      if (request.args.includes('auth')) {
        return { stdout: JSON.stringify({ ok: true, identities: { user: { openId: 'ou_test' }, bot: { available: true } } }), stderr: '', exitCode: 0 };
      }
      const mdIdx = request.args.indexOf('--markdown');
      if (mdIdx >= 0) larkSent.push(request.args[mdIdx + 1]);
      return { stdout: JSON.stringify({ ok: true, data: { message_id: `om_${larkSent.length}` } }), stderr: '', exitCode: 0 };
    }
    return orcaRunner(request);
  };

  const runtime = new DealerNodeRuntime({
    stateDir: join(root, 'state'),
    member: 'ben',
    name: 'mini',
    commandRunner: combinedRunner,
    transport: { discoveryDir: join(root, 'discovery') },
    patch: {
      larkNotify: { enabled: true, command: 'lark-cli', target: { userId: 'ou_test' }, as: 'bot' },
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: {
          executor: 'orca',
          mode: 'wave',
          mailboxId: 'stream:inbox',
          workspacePath,
          worktreeId: 'wt-inbox',
          agent: 'codex',
          rotateAfterWaves: 1,
          maxConcurrency: 4,
          notifyLark: true,
        },
        'explicit.slot3': {
          executor: 'inbox',
          mode: 'inbox-only',
          mailboxId: 'stream:inbox:3',
        },
      },
    },
  });
  await runtime.start();
  t.after(() => runtime.stop());

  // 6a. Inheritance check before slot 2 is initialized
  const inherits = (runtime as unknown as { slotInheritsBaseWakeTarget(m: string, b: string): boolean })
    .slotInheritsBaseWakeTarget.bind(runtime);
  assert.equal(inherits('stream:inbox:2', 'stream:inbox'), true);
  assert.equal(inherits('stream:inbox:4', 'stream:inbox'), true);
  assert.equal(inherits('stream:inbox:1', 'stream:inbox'), false, 'slot 1 is base stream, not :1');
  assert.equal(inherits('stream:inbox:5', 'stream:inbox'), false, 'beyond maxConcurrency');
  assert.equal(inherits('stream:inbox:3', 'stream:inbox'), false, 'explicit override suppresses inheritance');

  // probeSlot('stream:inbox:2') works before slot 2 has any wakeTarget row in SQLite
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox:2'), undefined);
  const probe2 = await runtime.probeSlot('stream:inbox:2');
  assert.deepEqual(probe2, { busy: false, ready: true });

  // Bind slot 1 to busy term-1 so inbound mail spills to stream:inbox:2
  runtime.mailbox.upsertWakeTarget('stream:inbox', {
    driver: 'orca-terminal',
    rotateAfterWaves: 1,
    driverConfig: {
      workspacePath,
      worktreeId: 'wt-inbox',
      agent: 'codex',
      terminalHandle: 'term-1',
      paneKey: 'term-1:root',
    },
  });

  // Unrelated custom slot :1 and out-of-range slot :5 (with different driver/workspace) should not be touched by refreshTopicBindings
  runtime.mailbox.upsertWakeTarget('stream:inbox:1', {
    driver: 'orca-terminal',
    driverConfig: { workspacePath: '/custom/slot-1' },
  });
  runtime.mailbox.upsertWakeTarget('stream:inbox:5', {
    driver: 'passive',
    driverConfig: { workspacePath: '/custom/slot-5' },
  });

  // Emit inbound message matching '*' -> spills to stream:inbox:2 -> wakes fresh tab AND notifies Lark!
  const emitted = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.request.v4',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Parallel task',
    body: 'Run in parallel tab',
    payload: {},
  });
  assert.equal(emitted.receipts[0].executionReceipt?.mailboxId, 'stream:inbox:2', JSON.stringify(emitted.receipts[0]));
  assert.equal(orcaState.launchedHandles[0], 'term-2');

  // Verify Lark notification was delivered for stream:inbox:2
  await runtime.larkNotifier?.flush();
  assert.ok(
    larkSent.some(md => md.includes('stream:inbox:2') && md.includes('Parallel task')),
    `expected Lark notification for stream:inbox:2, got: ${JSON.stringify(larkSent)}`,
  );

  // With slot 1 busy and slot 2 holding an active wave, next message must skip explicitly-bound
  // stream:inbox:3 and land in stream:inbox:4 without creating any Orca wakeTarget on stream:inbox:3.
  const emitted2 = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.request.v4',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Parallel task 2',
    body: 'Skip explicit slot 3 and land in slot 4',
    payload: {},
  });
  assert.equal(emitted2.receipts[0].executionReceipt?.mailboxId, 'stream:inbox:4', JSON.stringify(emitted2.receipts[0]));
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox:3'), undefined, 'must never hijack explicitly-bound stream:inbox:3');
  assert.equal(orcaState.launchedHandles[1], 'term-3');

  // 6b. refreshTopicBindings propagates updated config to existing stream:inbox:2, leaves :1 and explicit :3 untouched
  runtime.config.topicBindings![DEFAULT_TOPIC_BINDING_KEY] = {
    ...runtime.config.topicBindings![DEFAULT_TOPIC_BINDING_KEY],
    wakeupPrefix: '[POOL-UPDATED]',
    rotateAfterWaves: 2,
  };
  (runtime as unknown as { refreshTopicBindings(): void }).refreshTopicBindings();
  const updatedSlot2 = runtime.mailbox.getWakeTarget('stream:inbox:2');
  assert.equal(updatedSlot2?.wakeupPrefix, '[POOL-UPDATED]');
  assert.equal(updatedSlot2?.rotateAfterWaves, 2);
  assert.equal(updatedSlot2?.driverConfig?.terminalHandle, 'term-2', 'refresh preserves slot 2 terminal handle');
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox:1')?.driverConfig?.workspacePath, '/custom/slot-1');
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox:3'), undefined);
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox:5')?.driver, 'passive', 'out-of-range slot 5 driver must be preserved');
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox:5')?.driverConfig?.workspacePath, '/custom/slot-5', 'out-of-range slot 5 workspace must be preserved');
});

test('7. zero regression: default serial bindings stay single-slot and upstream pre-slotted streams preserve their explicit slot', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.sqlite'));
  t.after(() => store.close());

  // 7a. Default (maxConcurrency omitted) and explicit maxConcurrency: 1 remain strictly serial
  for (const maxConcurrency of [undefined, 1] as const) {
    const baseMailbox = maxConcurrency === undefined ? 'stream:serial-default' : 'stream:serial-one';
    const executor = createOrcaExecutorPlugin({
      store,
      resolveTopicBinding: () => ({
        executor: 'orca',
        mode: 'wave',
        mailboxId: baseMailbox,
        workspacePath,
        ...(maxConcurrency !== undefined ? { maxConcurrency } : {}),
      }),
    });
    const first = await executor.execute(
      [makeEnvelope(`ser-${String(maxConcurrency)}-1`, { semantic: { type: 'message', threadId: `t-ser-${String(maxConcurrency)}-1` } })],
      makeContext(),
      {},
    );
    assert.equal(first.mailboxId, baseMailbox);
    store.check({ mailboxId: baseMailbox }); // hold active lease

    const second = await executor.execute(
      [makeEnvelope(`ser-${String(maxConcurrency)}-2`, { semantic: { type: 'message', threadId: `t-ser-${String(maxConcurrency)}-2` } })],
      makeContext(),
      {},
    );
    assert.equal(second.mailboxId, baseMailbox, 'serial binding must queue in base slot without spilling');
  }

  // 7b. Upstream pre-slotted stream (stream:tools-alert:2) stays untouched even when base has maxConcurrency: 4
  const preSlottedExecutor = createOrcaWaveExecutorPlugin({
    store,
    resolveTopicBinding: (_kind, streamKey) => ({
      executor: 'orca-wave',
      mode: 'wave',
      streamKey: streamKey ?? 'tools-alert',
      workspacePath,
      maxConcurrency: 4,
    }),
  });
  store.enqueue([makeEnvelope('pre-busy', { semantic: { type: 'message', threadId: 't-pre-busy' } })], {
    mailboxId: 'stream:tools-alert:2',
  });
  store.check({ mailboxId: 'stream:tools-alert:2' });

  const preSlotted = await preSlottedExecutor.execute(
    [makeEnvelope('pre-2', { kind: 'alerts', payload: { streamKey: 'tools-alert:2' }, semantic: { type: 'message', threadId: 't-pre-2' } })],
    makeContext(),
    {},
  );
  assert.equal(preSlotted.mailboxId, 'stream:tools-alert:2');

  // 7c. Upstream pre-slotted payload.streamKey AND compound kind under wildcard "*" and explicit mailboxId bindings never re-slot
  for (const [label, mailboxId, fallback] of [
    ['wildcard', 'stream:inbox-pre', true],
    ['explicit-mailbox', 'stream:ops-pre', false],
  ] as const) {
    const boundExecutor = createOrcaExecutorPlugin({
      store,
      resolveTopicBinding: () => ({
        executor: 'orca',
        mode: 'wave',
        mailboxId,
        workspacePath,
        maxConcurrency: 4,
        ...(fallback ? { fallback: true } : {}),
      }),
    });
    // Mark base slot busy with an active lease
    store.enqueue([makeEnvelope(`busy-${label}`, { semantic: { type: 'message', threadId: `t-busy-${label}` } })], { mailboxId });
    store.check({ mailboxId });

    const viaPayload = await boundExecutor.execute(
      [makeEnvelope(`pre-payload-${label}`, {
        kind: 'alerts',
        payload: { streamKey: 'tools-alert:2' },
        semantic: { type: 'message', threadId: `t-pre-payload-${label}` },
      })],
      makeContext(),
      {},
    );
    assert.equal(viaPayload.mailboxId, mailboxId, `${label}: payload.streamKey numbered stream must preserve base routing without re-slotting`);

    const viaCompound = await boundExecutor.execute(
      [makeEnvelope(`pre-compound-${label}`, {
        kind: 'alerts:tools-alert:2',
        payload: {},
        semantic: { type: 'message', threadId: `t-pre-compound-${label}` },
      })],
      makeContext(),
      {},
    );
    assert.equal(viaCompound.mailboxId, mailboxId, `${label}: compound kind numbered stream must preserve base routing without re-slotting`);
  }
});

test('8. effective target validation rejects pinned executorConfig combinations and disables pooling across options, config, and payload fallbacks', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.sqlite'));
  t.after(() => store.close());

  const baseConfig = {
    profile: 'orca-dev',
    member: 'ben',
    name: 'mini',
    skills: [],
    gateMode: 'open' as const,
    networks: [],
    defaultExecutor: 'orca',
    policies: ['dedup-cas'],
    executors: ['orca', 'orca-wave', 'inbox'],
    executorConfig: {},
    projects: [],
    userPlugins: [],
    routes: [],
    sources: [],
    wave: {},
  };

  // validateConfig rejects maxConcurrency > 1 when executorConfig supplies runId, terminalHandle, or non-wave mode
  for (const [label, topicBinding, executorConfig] of [
    [
      'executorConfig.orca.runId',
      { executor: 'orca', mode: 'wave' as const, mailboxId: 'stream:inbox', workspacePath, maxConcurrency: 2 },
      { orca: { runId: 'run-1' } },
    ],
    [
      'executorConfig.orca.terminalHandle',
      { executor: 'orca', mode: 'wave' as const, mailboxId: 'stream:inbox', workspacePath, maxConcurrency: 2 },
      { orca: { terminalHandle: 'term-1' } },
    ],
    [
      'executorConfig.orca.mode=fixed',
      { executor: 'orca', mailboxId: 'stream:inbox', workspacePath, maxConcurrency: 2 },
      { orca: { mode: 'fixed' } },
    ],
  ] as const) {
    assert.throws(
      () => validateConfig({
        ...baseConfig,
        topicBindings: { [DEFAULT_TOPIC_BINDING_KEY]: { ...topicBinding } },
        executorConfig: structuredClone(executorConfig),
      }),
      /Invalid topic binding: \*/,
      `validateConfig should reject ${label}`,
    );
  }

  // Direct execution with effective runId/terminalHandle/missing-cwd via options, runtimeConfig, or payload fallback never pools
  for (const [label, opts, runtimeCfg, bindingOverride, payload] of [
    ['options.runId', { runId: 'run-opt' }, {}, { workspacePath }, {}],
    ['runtimeConfig.runId', {}, { runId: 'run-cfg' }, { workspacePath }, {}],
    ['options.terminalHandle', { terminalHandle: 'term-opt' }, {}, { workspacePath }, {}],
    ['runtimeConfig.terminalHandle', {}, { terminalHandle: 'term-cfg' }, { workspacePath }, {}],
    ['missing workspacePath/cwd', {}, {}, {}, {}],
    ['payload fallback runId', {}, {}, {}, { workspacePath, runId: 'run-payload' }],
    ['payload fallback terminalHandle', {}, {}, {}, { workspacePath, terminalHandle: 'term-payload' }],
  ] as const) {
    const mailboxId = `stream:eff-${label.replace(/[^a-z0-9]+/gi, '-').toLowerCase()}`;
    store.enqueue([makeEnvelope(`busy-${mailboxId}`, { semantic: { type: 'message', threadId: `t-busy-${mailboxId}` } })], { mailboxId });
    store.check({ mailboxId });

    const executor = createOrcaWaveExecutorPlugin({
      store,
      ...opts,
      resolveTopicBinding: () => ({
        executor: 'orca-wave',
        mode: 'wave',
        mailboxId,
        maxConcurrency: 3,
        ...bindingOverride,
      }),
    });
    const receipt = await executor.execute(
      [makeEnvelope(`msg-${mailboxId}`, { payload: { ...payload }, semantic: { type: 'message', threadId: `t-new-${mailboxId}` } })],
      makeContext(),
      runtimeCfg,
    );
    assert.equal(receipt.mailboxId, mailboxId, `${label}: must not pool into numbered slots`);
  }

  // Rejected live applyAgentPreset (existing executorConfig.orca.runId + maxConcurrency > 1) must leave live config, disk config, and durable wake targets unchanged
  const stateDir = join(root, 'live-preset-state');
  const runtime = new DealerNodeRuntime({
    stateDir,
    member: 'ben',
    name: 'mini',
    transport: { discoveryDir: join(root, 'live-preset-disc') },
    patch: {
      executorConfig: { orca: { runId: 'run-pinned' } },
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: {
          executor: 'orca',
          mode: 'wave',
          mailboxId: 'stream:inbox',
          workspacePath,
        },
      },
    },
  });
  await runtime.start();
  t.after(() => runtime.stop());

  const configBefore = structuredClone(runtime.config);
  const diskBefore = readFileSync(join(stateDir, 'config.json'), 'utf8');
  const targetsBefore = structuredClone(runtime.mailbox.listWakeTargets());

  await assert.rejects(
    () => runtime.applyAgentPreset({
      host: 'orca',
      mode: 'wave',
      workspacePath: join(root, 'different-ws'),
      maxConcurrency: 2,
    }),
    /Invalid topic binding: \*/,
  );

  assert.deepEqual(runtime.config, configBefore, 'rejected applyAgentPreset must not mutate live config');
  assert.equal(readFileSync(join(stateDir, 'config.json'), 'utf8'), diskBefore, 'rejected applyAgentPreset must not alter persisted config.json');
  assert.deepEqual(runtime.mailbox.listWakeTargets(), targetsBefore, 'rejected applyAgentPreset must not alter durable wake targets');
  assert.doesNotThrow(() => runtime.persist(), 'subsequent persist() must continue succeeding');
});

test('9. pooled route preparation failure rejects before any earlier group in the batch commits', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'mailbox.sqlite'));
  t.after(() => store.close());

  const executor = createOrcaExecutorPlugin({
    store,
    resolveTopicBinding: kind => {
      if (kind === 'valid.first') {
        return {
          executor: 'orca',
          mode: 'wave',
          mailboxId: 'stream:first',
          workspacePath,
          worktreeId: 'wt-valid',
          agent: 'codex',
        };
      }
      return {
        executor: 'orca',
        mode: 'wave',
        mailboxId: 'stream:pooled-bad',
        workspacePath,
        maxConcurrency: 3,
      };
    },
  });

  // 9a. Unsupported executor-level agent on later pooled route
  await assert.rejects(
    () => executor.execute(
      [
        makeEnvelope('prep-first', { kind: 'valid.first', semantic: { type: 'message', threadId: 't-prep-1' } }),
        makeEnvelope('prep-pooled-bad', { kind: 'pooled.second', semantic: { type: 'message', threadId: 't-prep-2' } }),
      ],
      makeContext(),
      { agent: 'unsupported-agent' as unknown as 'codex' },
    ),
    (error: unknown) => {
      assert.equal((error as { beforeExternalEffect?: boolean })?.beforeExternalEffect, true);
      return true;
    },
  );
  assert.equal(store.list({ mailboxId: 'stream:first' }).items.length, 0);
  assert.equal(store.list({ mailboxId: 'stream:pooled-bad' }).items.length, 0);

  // 9b. Malformed executor-level worktreeId inherited by later pooled route (overridden by valid string on first regular route)
  await assert.rejects(
    () => executor.execute(
      [
        makeEnvelope('prep-first-wt', { kind: 'valid.first', semantic: { type: 'message', threadId: 't-prep-wt-1' } }),
        makeEnvelope('prep-pooled-wt', { kind: 'pooled.second', semantic: { type: 'message', threadId: 't-prep-wt-2' } }),
      ],
      makeContext(),
      { worktreeId: 42 as unknown as string },
    ),
    (error: unknown) => {
      assert.equal((error as { beforeExternalEffect?: boolean })?.beforeExternalEffect, true);
      return true;
    },
  );
  assert.equal(store.list({ mailboxId: 'stream:first' }).items.length, 0);
  assert.equal(store.list({ mailboxId: 'stream:pooled-bad' }).items.length, 0);

  // 9c. Workspace rebinding on a pooled slot preserves undefined deletion markers (clears obsolete terminalHandle, paneKey, sessionId)
  const wsOld = join(root, 'ws-old');
  const wsNew = join(root, 'ws-new');
  mkdirSync(wsOld, { recursive: true });
  mkdirSync(wsNew, { recursive: true });
  store.upsertWakeTarget('stream:rebind-pool', {
    driver: 'orca-terminal',
    driverConfig: {
      workspacePath: wsOld,
      terminalHandle: 'term-old',
      paneKey: 'term-old:root',
      sessionId: 'sess-old',
    },
  });
  const rebindExecutor = createOrcaExecutorPlugin({
    store,
    resolveTopicBinding: () => ({
      executor: 'orca',
      mode: 'wave',
      mailboxId: 'stream:rebind-pool',
      workspacePath: wsNew,
      agent: 'codex',
      maxConcurrency: 3,
    }),
  });
  const rebound = await rebindExecutor.execute(
    [makeEnvelope('rebind-msg', { semantic: { type: 'message', threadId: 't-rebind' } })],
    makeContext(),
    {},
  );
  assert.equal(rebound.mailboxId, 'stream:rebind-pool');
  const reboundTarget = store.getWakeTarget('stream:rebind-pool');
  assert.equal(reboundTarget?.driverConfig?.workspacePath, wsNew);
  assert.equal(reboundTarget?.driverConfig?.terminalHandle, undefined, 'workspace rebind must clear obsolete terminalHandle');
  assert.equal(reboundTarget?.driverConfig?.paneKey, undefined, 'workspace rebind must clear obsolete paneKey');
  assert.equal(reboundTarget?.driverConfig?.sessionId, undefined, 'workspace rebind must clear obsolete sessionId');
});

test('10. concurrent fresh untargeted collab.question.v1 threads spill across "*" maxConcurrency wave slots while anchored follow-up questions stay pinned', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox-ws');
  mkdirSync(workspacePath, { recursive: true });
  const orcaState: FakeOrcaState = {
    workspacePath,
    worktreeId: 'wt-inbox',
    terminals: new Map(),
    nextTermIndex: 1,
    calls: [],
    launchedHandles: [],
    sentPointers: [],
    worktreeCreateCount: 0,
  };
  const runner = createFakeOrcaRunner(orcaState);

  const runtime = new DealerNodeRuntime({
    stateDir: join(root, 'state'),
    member: 'ben',
    name: 'mini',
    commandRunner: runner,
    transport: { discoveryDir: join(root, 'discovery') },
    patch: {
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: {
          executor: 'orca',
          mode: 'wave',
          mailboxId: 'stream:inbox',
          workspacePath,
          worktreeId: 'wt-inbox',
          agent: 'codex',
          rotateAfterWaves: 1,
          coalesceMs: 60_000,
          maxConcurrency: 3,
        },
      },
    },
  });
  await runtime.start();
  t.after(() => runtime.stop());

  // 10a. First fresh untargeted collab.question.v1 routes via '*' to stream:inbox and wakes immediately (bypassing 60s coalesceMs)
  const q1 = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Fresh question 1',
    body: 'First brand-new untargeted dealer ask',
    payload: {},
    semantic: { type: 'question' },
  });
  assert.equal(q1.receipts[0].executionReceipt?.executor, 'orca');
  assert.equal(q1.receipts[0].executionReceipt?.mailboxId, 'stream:inbox');
  assert.equal(q1.receipts[0].executionReceipt?.woke, true, 'fresh question must wake immediately despite coalesceMs');
  assert.equal(orcaState.worktreeCreateCount, 0);
  assert.deepEqual(orcaState.launchedHandles, ['term-1']);

  // Hold active lease on stream:inbox so slot 1 is busy
  const lease1 = runtime.mailbox.check({ mailboxId: 'stream:inbox' });
  assert.ok(lease1.deliveryId);

  // 10b. Second fresh untargeted collab.question.v1 spills over to stream:inbox:2 in a parallel fresh tab
  const q2 = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Fresh question 2',
    body: 'Second brand-new untargeted dealer ask',
    payload: {},
    semantic: { type: 'question' },
  });
  assert.equal(q2.receipts[0].executionReceipt?.executor, 'orca');
  assert.equal(q2.receipts[0].executionReceipt?.mailboxId, 'stream:inbox:2');
  assert.equal(q2.receipts[0].executionReceipt?.woke, true);
  assert.equal(orcaState.worktreeCreateCount, 0);
  assert.deepEqual(orcaState.launchedHandles, ['term-1', 'term-2']);

  // Hold active lease on stream:inbox:2 so slots 1 and 2 are busy while slot 3 is idle
  const lease2 = runtime.mailbox.check({ mailboxId: 'stream:inbox:2' });
  assert.ok(lease2.deliveryId);
  // With rotateAfterWaves: 1, delivering q2 into term-2 pins its thread to terminal:term-2
  assert.equal(runtime.mailbox.resolveThreadLocalMailbox(q2.messageId, 'local'), 'terminal:term-2');

  // 10c. Anchored follow-up questions on thread 2 (with replyToId, or via existing local thread alone)
  // stay pinned to q2's owning tab (terminal:term-2) via inbox executor and never spill to idle stream:inbox:3
  const q2FollowReplyTo = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    replyToId: q2.messageId,
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Follow-up question with replyToId',
    body: 'Must stay pinned to owning slot tab',
    payload: {},
    semantic: { type: 'question', threadId: q2.messageId },
  });
  assert.equal(q2FollowReplyTo.receipts[0].executionReceipt?.executor, 'inbox');
  assert.equal(q2FollowReplyTo.receipts[0].executionReceipt?.mailboxId, 'terminal:term-2');

  const q2FollowThread = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Follow-up question via existing thread',
    body: 'Must stay pinned to owning slot tab without replyToId',
    payload: {},
    semantic: { type: 'question', threadId: q2.messageId },
  });
  assert.equal(q2FollowThread.receipts[0].executionReceipt?.executor, 'inbox');
  assert.equal(q2FollowThread.receipts[0].executionReceipt?.mailboxId, 'terminal:term-2');
  assert.equal(runtime.mailbox.list({ mailboxId: 'stream:inbox:3' }).totalCount, 0);
  assert.deepEqual(orcaState.launchedHandles, ['term-1', 'term-2']);

  // 10d. Third fresh untargeted collab.question.v1 spills to idle stream:inbox:3
  const q3 = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Fresh question 3',
    body: 'Third brand-new untargeted dealer ask',
    payload: {},
    semantic: { type: 'question' },
  });
  assert.equal(q3.receipts[0].executionReceipt?.executor, 'orca');
  assert.equal(q3.receipts[0].executionReceipt?.mailboxId, 'stream:inbox:3');
  assert.equal(orcaState.worktreeCreateCount, 0);
  assert.deepEqual(orcaState.launchedHandles, ['term-1', 'term-2', 'term-3']);
});
