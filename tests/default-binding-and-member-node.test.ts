import test from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  AmbiguousDefaultMemberNodeError,
  DEFAULT_TOPIC_BINDING_KEY,
  DealerNodeRuntime,
  Kernel,
  MEMBER_DEFAULT_NODE_ELSEWHERE,
  buildAgentBindingPreset,
  createGatePlugin,
  createNodePlugin,
  createRouterPlugin,
  createTeamRegistryRouterPlugin,
  createTransportPlugin,
  generateNodeKeyPair,
  isAmbiguousDefaultMemberNodeError,
  probeDealerSetup,
  runDealerCli,
  signEnvelope,
  signNodeCard,
  validateConfig,
  validateTopicBindings,
  verifyReceipt,
} from '../packages/index.ts';
import type {
  CommandRunner,
  MessageEnvelope,
  NodeCard,
  P2PTransportService,
  PeerDirectoryService,
  RuntimeConfig,
} from '../packages/index.ts';

function directory(t: TestContext): string {
  const root = mkdtempSync(join(tmpdir(), 'dealer-default-binding-member-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return root;
}

async function until(check: () => boolean, message = 'condition timed out', timeoutMs = 6_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (check()) return;
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  assert.fail(message);
}

async function cli(args: string[], options: { runtime?: DealerNodeRuntime; stateDir?: string }): Promise<any> {
  const stdout: string[] = [];
  const stderr: string[] = [];
  const code = await runDealerCli([...args, '--json'], {
    ...options,
    stdout: line => stdout.push(line),
    stderr: line => stderr.push(line),
  });
  assert.equal(code, 0, stderr.join('\n'));
  return JSON.parse(stdout.join('\n'));
}

function makeSignedCard(
  member: string,
  nodeName: string,
  patch: Partial<Omit<NodeCard, 'signature'>> = {},
  keys = generateNodeKeyPair(),
): NodeCard {
  const { defaultForMember, ...rest } = patch;
  return signNodeCard(
    {
      nodeId: keys.nodeId,
      networkId: 'team',
      revision: 1,
      identity: { member, nodeName },
      admissionMode: 'open',
      ...(defaultForMember === true ? { defaultForMember: true } : {}),
      capabilities: { summary: nodeName, skills: [] },
      runtimeState: { load: 'idle', activeTasks: 0, availableAgents: [] },
      updatedAt: '2026-12-01T00:00:00.000Z',
      ...rest,
    },
    keys.privateKeyPem,
  );
}

test('topicBindings["*"] catches unbound topics while preserving 4-level specificity across project and runtime layers', async t => {
  const root = directory(t);
  const projectRoot = join(root, 'repo');
  mkdirSync(join(projectRoot, '.dealer'), { recursive: true });
  writeFileSync(
    join(projectRoot, '.dealer', 'project.json'),
    JSON.stringify({
      schema: 'the-dealer-project/v1',
      projectId: 'demo',
      defaultNetworkId: 'local',
    }),
  );
  const userPatchPath = join(root, 'demo.patch.json');
  writeFileSync(
    userPatchPath,
    JSON.stringify({
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'inbox', mode: 'inbox-only', mailboxId: 'stream:project-fallback' },
        'wave.alert.v1:ops-alert': { executor: 'inbox', mode: 'inbox-only', mailboxId: 'stream:ops-base' },
      },
    }),
  );

  const runtime = new DealerNodeRuntime({
    stateDir: join(root, 'state'),
    member: 'ben',
    name: 'mini',
    transport: { discoveryDir: join(root, 'discovery') },
    patch: {
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'inbox', mode: 'inbox-only', mailboxId: 'stream:inbox' },
        'collab.request.v4': { executor: 'inbox', mode: 'inbox-only', mailboxId: 'stream:collab' },
        'wave.alert.v1:ops-alert:2': { executor: 'inbox', mode: 'inbox-only', mailboxId: 'stream:ops-slot-2' },
      },
    },
  });
  await runtime.start();
  t.after(() => runtime.stop());
  await runtime.linkProject(projectRoot, userPatchPath);

  // Level 1: exact compound key (runtime) beats project level 2 and fallback
  const r1 = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'wave.alert.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'slot 2',
    body: 'slot 2',
    payload: { streamKey: 'ops-alert:2' },
  });
  assert.equal(r1.receipts[0].executionReceipt?.mailboxId, 'stream:ops-slot-2');

  // Level 2: base stream compound key beats level 3 and fallback
  const r2 = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'wave.alert.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'slot 1',
    body: 'slot 1',
    payload: { streamKey: 'ops-alert:1' },
  });
  assert.equal(r2.receipts[0].executionReceipt?.mailboxId, 'stream:ops-base');

  // Level 3: dedicated topic in runtime config beats project patch fallback '*'
  const r3 = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.request.v4',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'collab',
    body: 'collab',
    payload: {},
  });
  assert.equal(r3.receipts[0].executionReceipt?.mailboxId, 'stream:collab');

  // Level 4: unbound topics hit '*' (project patch precedes runtime config at the same level)
  for (const kind of ['task', 'setup.ping', 'unknown.topic.v1']) {
    const r = await runtime.emitter.emit({
      networkId: 'local',
      kind,
      routing: { mode: 'unicast', targets: ['member:ben'] },
      subject: kind,
      body: kind,
      payload: {},
    });
    assert.equal(r.receipts[0].executionReceipt?.mailboxId, 'stream:project-fallback', kind);
  }

  // After unlinking project, runtime's own '*' catches unbound topics including collab when unbound
  await runtime.unlinkProject('demo');
  const r4 = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'setup.ping',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'ping',
    body: 'ping',
    payload: {},
  });
  assert.equal(r4.receipts[0].executionReceipt?.mailboxId, 'stream:inbox');
});

test('topicBindings["*"] catches unbound collab.request.v4, never hijacks control frames or session/explicit mailboxes, and never leaks into outbound replyMailbox', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox-ws');
  mkdirSync(workspacePath, { recursive: true });
  const orcaCalls: string[][] = [];
  const commandRunner: CommandRunner = async request => {
    orcaCalls.push([request.command, ...request.args]);
    if (request.args[0] === 'terminal' && request.args[1] === 'list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            terminals: [{ handle: 'term-inbox', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' }],
          },
        }),
      };
    }
    return { stdout: JSON.stringify({ ok: true, result: { handle: 'term-inbox' } }) };
  };

  const runtime = new DealerNodeRuntime({
    stateDir: join(root, 'state'),
    member: 'ben',
    name: 'mini',
    transport: { discoveryDir: join(root, 'discovery') },
    commandRunner,
    patch: {
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: {
          executor: 'orca',
          mode: 'fixed',
          mailboxId: 'stream:inbox',
          workspacePath,
        },
      },
    },
  });
  await runtime.start();
  t.after(() => runtime.stop());

  // refreshTopicBindings synced wake target for stream:inbox from '*'
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox')?.driverConfig?.workspacePath, workspacePath);

  // Session control frames (settle, reply, and anchored question with targetMailbox or replyToId)
  // on an unbound topic go straight to inbox -> default, never stream:inbox
  for (const [label, kind, semantic, replyToId] of [
    ['settle', 'claim.feedback.v1', { type: 'settle' as const, threadId: 'fb-thread-1', outcome: 'succeeded' as const }, undefined],
    ['reply', 'claim.feedback.v1', { type: 'reply' as const, threadId: 'fb-thread-2', targetMailbox: 'default' }, undefined],
    ['question with explicit default targetMailbox', 'collab.question.v1', { type: 'question' as const, threadId: 'q-default-target', targetMailbox: 'default' }, undefined],
    ['question with replyToId', 'collab.question.v1', { type: 'question' as const, threadId: 'q-reply-to-1' }, 'msg-prev-1'],
  ] as const) {
    assert.equal(runtime.resolveExecutorName({ kind, semantic, replyToId }), 'inbox', label);
    const emitted = await runtime.emitter.emit({
      networkId: 'local',
      kind,
      replyToId,
      routing: { mode: 'unicast', targets: ['member:ben'] },
      subject: kind,
      body: 'control frame',
      payload: {},
      semantic,
    });
    assert.equal(emitted.receipts[0].executionReceipt?.executor, 'inbox', label);
    assert.equal(emitted.receipts[0].executionReceipt?.mailboxId, 'default', label);
  }
  assert.equal(runtime.mailbox.list({ mailboxId: 'stream:inbox' }).totalCount, 0);

  // Explicit targetMailbox bypasses '*'
  const explicit = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'explicit target',
    body: 'direct to worktree',
    payload: {},
    semantic: { type: 'message', targetMailbox: 'worktree:sailfish-2' },
  });
  assert.equal(explicit.receipts[0].executionReceipt?.mailboxId, 'worktree:sailfish-2');

  // Existing thread sessionMailbox bypasses '*'
  const followUp = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'follow-up',
    body: 'continue sailfish-2',
    payload: {},
    semantic: { type: 'message', threadId: explicit.messageId },
  });
  assert.equal(followUp.receipts[0].executionReceipt?.mailboxId, 'worktree:sailfish-2');

  // Question anchored to an existing local thread stays a session control frame (forces inbox, never hijacked by '*')
  assert.equal(
    runtime.resolveExecutorName({
      networkId: 'local',
      kind: 'collab.question.v1',
      payload: { executor: 'orca' },
      semantic: { type: 'question', threadId: explicit.messageId },
    }),
    'inbox',
  );
  const threadQuestion = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'thread question',
    body: 'question on existing sailfish-2 thread',
    payload: { executor: 'orca' },
    semantic: { type: 'question', threadId: explicit.messageId },
  });
  assert.equal(threadQuestion.receipts[0].executionReceipt?.executor, 'inbox');
  assert.equal(threadQuestion.receipts[0].executionReceipt?.mailboxId, 'worktree:sailfish-2');

  // Outbound emitter/prepare does NOT stamp replyMailbox='stream:inbox' from '*'
  const prepared = await runtime.kernel.ctx.waterfall('emitter/prepare', {
    id: 'out-1',
    networkId: 'local',
    traceId: 'trace-1',
    from: { nodeId: runtime.transport.localNodeId, member: 'ben', nodeName: 'mini' },
    routing: { mode: 'unicast', targets: ['member:other'] },
    kind: 'claim.feedback.v1',
    priority: 'normal',
    subject: 'claim',
    body: 'claim',
    payload: {},
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: 'sig',
  });
  assert.equal(prepared.semantic?.replyMailbox, undefined);

  // Fresh untargeted collab.question.v1 routes via '*' (orca -> stream:inbox),
  // while subsequent follow-up questions on that thread stay pinned via inbox without re-routing
  assert.equal(
    runtime.resolveExecutorName({
      networkId: 'local',
      kind: 'collab.question.v1',
      semantic: { type: 'question', threadId: 'brand-new-question-thread' },
    }),
    'orca',
  );
  const freshQuestion = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Fresh untargeted ask',
    body: 'Should route via * to stream:inbox',
    payload: {},
    semantic: { type: 'question' },
  });
  assert.equal(freshQuestion.receipts[0].executionReceipt?.executor, 'orca');
  assert.equal(freshQuestion.receipts[0].executionReceipt?.mailboxId, 'stream:inbox');

  assert.equal(
    runtime.resolveExecutorName({
      networkId: 'local',
      kind: 'collab.question.v1',
      replyToId: freshQuestion.messageId,
      payload: { executor: 'orca' },
      semantic: { type: 'question', threadId: freshQuestion.messageId },
    }),
    'inbox',
  );
  const followUpQuestion = await runtime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    replyToId: freshQuestion.messageId,
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Follow-up ask',
    body: 'Pinned to existing stream:inbox thread',
    payload: { executor: 'orca' },
    semantic: { type: 'question', threadId: freshQuestion.messageId },
  });
  assert.equal(followUpQuestion.receipts[0].executionReceipt?.executor, 'inbox');
  assert.equal(followUpQuestion.receipts[0].executionReceipt?.mailboxId, 'stream:inbox');

  // Unbound collab.request.v4 and task DO land in stream:inbox via '*'
  for (const kind of ['collab.request.v4', 'task', 'setup.ping']) {
    const res = await runtime.emitter.emit({
      networkId: 'local',
      kind,
      routing: { mode: 'unicast', targets: ['member:ben'] },
      subject: kind,
      body: 'new inbound message',
      payload: {},
    });
    assert.equal(res.receipts[0].executionReceipt?.mailboxId, 'stream:inbox', kind);
  }
  assert.equal(runtime.mailbox.list({ mailboxId: 'stream:inbox' }).totalCount, 5);
});

test('question anchored solely by an existing default-only thread stays in inbox/default under "*" wave and spawn bindings while preserving uncommitted/self exclusions', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox-ws');
  mkdirSync(workspacePath, { recursive: true });

  // Case A: active '*' wave binding with maxConcurrency > 1
  const waveOrcaCalls: string[][] = [];
  const waveRuntime = new DealerNodeRuntime({
    stateDir: join(root, 'wave-state'),
    member: 'ben',
    name: 'mini',
    transport: { discoveryDir: join(root, 'wave-disc') },
    commandRunner: async request => {
      waveOrcaCalls.push([request.command, ...request.args]);
      return { stdout: JSON.stringify({ ok: true, result: {} }) };
    },
    patch: {
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: {
          executor: 'orca',
          mode: 'wave',
          mailboxId: 'stream:inbox',
          workspacePath,
          maxConcurrency: 3,
        },
      },
    },
  });
  await waveRuntime.start();
  t.after(() => waveRuntime.stop());

  // Seed committed default-only inbound and outbound threads
  const defaultInboundSeed = await waveRuntime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Seed default inbound thread',
    body: 'explicit default target',
    payload: {},
    semantic: { type: 'question', threadId: 'default-only-inbound', targetMailbox: 'default' },
  });
  assert.equal(defaultInboundSeed.receipts[0].executionReceipt?.executor, 'inbox');
  assert.equal(defaultInboundSeed.receipts[0].executionReceipt?.mailboxId, 'default');
  assert.deepEqual(waveRuntime.mailbox.resolveLocalThread('default-only-inbound', 'local'), {
    hasLocalThread: true,
  });
  assert.deepEqual(
    waveRuntime.mailbox.resolveLocalThread('default-only-inbound', 'local', {
      excludeInboundMessageId: defaultInboundSeed.messageId,
    }),
    // Outbound leg from local self-emit is also in default; verify pure inbound self-exclusion via synthetic record below
    { hasLocalThread: true },
  );

  // Record a pure committed inbound leg in default (no outbound leg) to verify self-exclusion and anchoring
  const pureInboundEnv: MessageEnvelope = {
    id: 'pure-default-in-1',
    networkId: 'local',
    traceId: 'trace-pure-1',
    from: { nodeId: 'ed25519:remote-peer', member: 'alice', nodeName: 'laptop' },
    routing: { mode: 'unicast', targets: ['member:ben'] },
    kind: 'task',
    priority: 'normal',
    subject: 'pure inbound default thread',
    body: 'hello',
    payload: {},
    semantic: { type: 'message', threadId: 'pure-default-thread' },
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: 'sig',
  };
  waveRuntime.mailbox.recordInboundEnvelope(pureInboundEnv, 'default', { committed: true });
  assert.deepEqual(waveRuntime.mailbox.resolveLocalThread('pure-default-thread', 'local'), {
    hasLocalThread: true,
  });
  assert.deepEqual(
    waveRuntime.mailbox.resolveLocalThread('pure-default-thread', 'local', {
      excludeInboundMessageId: pureInboundEnv.id,
    }),
    { hasLocalThread: false },
    'excluding the sole inbound leg must report no existing local thread',
  );

  // Record a pure outbound leg in default (no inbound leg)
  const pureOutboundEnv: MessageEnvelope = {
    ...pureInboundEnv,
    id: 'pure-default-out-1',
    from: { nodeId: waveRuntime.transport.localNodeId, member: 'ben', nodeName: 'mini' },
    semantic: { type: 'message', threadId: 'pure-default-outbound-thread', replyMailbox: 'default' },
  };
  waveRuntime.mailbox.recordOutboundEnvelope(pureOutboundEnv, ['ed25519:remote-peer'], 'default');
  assert.deepEqual(waveRuntime.mailbox.resolveLocalThread('pure-default-outbound-thread', 'local'), {
    hasLocalThread: true,
  });

  // Questions anchored solely by threadId on default-only threads (no replyToId, no targetMailbox)
  // MUST select inbox, land in default, never spill into stream:inbox, and launch zero Orca commands
  waveOrcaCalls.length = 0;
  for (const threadId of ['pure-default-thread', 'pure-default-outbound-thread']) {
    assert.equal(
      waveRuntime.resolveExecutorName({
        networkId: 'local',
        kind: 'collab.question.v1',
        payload: { executor: 'orca' },
        semantic: { type: 'question', threadId },
      }),
      'inbox',
      threadId,
    );
    const res = await waveRuntime.emitter.emit({
      networkId: 'local',
      kind: 'collab.question.v1',
      routing: { mode: 'unicast', targets: ['member:ben'] },
      subject: `Follow-up on ${threadId}`,
      body: 'Anchored solely by default-only threadId',
      payload: { executor: 'orca' },
      semantic: { type: 'question', threadId },
    });
    assert.equal(res.receipts[0].executionReceipt?.executor, 'inbox', threadId);
    assert.equal(res.receipts[0].executionReceipt?.mailboxId, 'default', threadId);
  }
  assert.equal(waveRuntime.mailbox.list({ mailboxId: 'stream:inbox' }).totalCount, 0);
  assert.equal(waveOrcaCalls.length, 0, 'default-only thread question must never invoke Orca');

  // Uncommitted inbound record (mailboxCommitted: false) must NOT anchor a fresh question
  const uncommittedEnv: MessageEnvelope = {
    ...pureInboundEnv,
    id: 'uncommitted-in-1',
    semantic: { type: 'message', threadId: 'uncommitted-default-thread' },
  };
  waveRuntime.mailbox.recordInboundEnvelope(uncommittedEnv, 'default', { committed: false });
  assert.deepEqual(waveRuntime.mailbox.resolveLocalThread('uncommitted-default-thread', 'local'), {
    hasLocalThread: false,
  });
  assert.equal(
    waveRuntime.resolveExecutorName({
      networkId: 'local',
      kind: 'collab.question.v1',
      semantic: { type: 'question', threadId: 'uncommitted-default-thread' },
    }),
    'orca',
  );
  const uncommittedQuestion = await waveRuntime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Fresh question on uncommitted threadId',
    body: 'Must route through * to stream:inbox',
    payload: {},
    semantic: { type: 'question', threadId: 'uncommitted-default-thread' },
  });
  assert.equal(uncommittedQuestion.receipts[0].executionReceipt?.executor, 'orca');
  assert.equal(uncommittedQuestion.receipts[0].executionReceipt?.mailboxId, 'stream:inbox');

  // Case B: active '*' spawn binding -> default-only thread question must stay in inbox/default and never spawn
  const spawnOrcaCalls: string[][] = [];
  const spawnRuntime = new DealerNodeRuntime({
    stateDir: join(root, 'spawn-state'),
    member: 'ben',
    name: 'mini-spawn',
    transport: { discoveryDir: join(root, 'spawn-disc') },
    commandRunner: async request => {
      spawnOrcaCalls.push([request.command, ...request.args]);
      return { stdout: JSON.stringify({ ok: true, result: {} }) };
    },
    patch: {
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: {
          executor: 'orca',
          mode: 'spawn',
          noParent: true,
          workspacePath,
        },
      },
    },
  });
  await spawnRuntime.start();
  t.after(() => spawnRuntime.stop());

  spawnRuntime.mailbox.recordOutboundEnvelope(
    {
      ...pureOutboundEnv,
      id: 'spawn-default-out-1',
      from: { nodeId: spawnRuntime.transport.localNodeId, member: 'ben', nodeName: 'mini-spawn' },
      semantic: { type: 'message', threadId: 'spawn-default-thread', replyMailbox: 'default' },
    },
    ['ed25519:remote-peer'],
    'default',
  );
  assert.equal(
    spawnRuntime.resolveExecutorName({
      networkId: 'local',
      kind: 'collab.question.v1',
      semantic: { type: 'question', threadId: 'spawn-default-thread' },
    }),
    'inbox',
  );
  const spawnAnchored = await spawnRuntime.emitter.emit({
    networkId: 'local',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'Anchored question under * spawn',
    body: 'Must stay in inbox/default without spawning',
    payload: {},
    semantic: { type: 'question', threadId: 'spawn-default-thread' },
  });
  assert.equal(spawnAnchored.receipts[0].executionReceipt?.executor, 'inbox');
  assert.equal(spawnAnchored.receipts[0].executionReceipt?.mailboxId, 'default');
  assert.equal(spawnOrcaCalls.length, 0, 'default-only thread question must never spawn a worktree or terminal');
});

test('validateTopicBindings enforces wildcard key syntax and explicit mailbox/streamKey for non-spawn "*"', () => {
  // Reject partial wildcards
  for (const badKey of ['foo:*', '*:bar', '*:*', 'foo*', '*bar', 'a.*.b']) {
    assert.throws(
      () => validateTopicBindings({ [badKey]: { executor: 'inbox', mode: 'inbox-only', mailboxId: 'stream:inbox' } }, ['inbox']),
      /Invalid topic binding/,
      badKey,
    );
  }

  // Reject non-spawn '*' without explicit mailboxId or streamKey
  for (const [executors, binding] of [
    [['orca'], { executor: 'orca', mode: 'fixed', workspacePath: '/tmp/ws' }],
    [['orca'], { executor: 'orca', mode: 'wave', workspacePath: '/tmp/ws' }],
    [['orca-wave'], { executor: 'orca-wave', workspacePath: '/tmp/ws' }],
    [['codex'], { executor: 'codex', mode: 'fixed', workspacePath: '/tmp/ws' }],
    [['codex'], { executor: 'codex', mode: 'wave', workspacePath: '/tmp/ws' }],
    [['inbox'], { executor: 'inbox', mode: 'inbox-only' }],
    [['inbox'], { executor: 'inbox' }],
  ] as const) {
    assert.throws(
      () => validateTopicBindings({ [DEFAULT_TOPIC_BINDING_KEY]: { ...binding } }, [...executors]),
      /Invalid topic binding/,
      JSON.stringify(binding),
    );
  }

  // Accept '*' with explicit mailboxId or streamKey, and spawn mode without them
  assert.doesNotThrow(() =>
    validateTopicBindings({ [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'orca', mode: 'fixed', mailboxId: 'stream:inbox', workspacePath: '/tmp/ws' } }, ['orca']),
  );
  assert.doesNotThrow(() =>
    validateTopicBindings({ [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'orca-wave', streamKey: 'inbox', workspacePath: '/tmp/ws' } }, ['orca-wave']),
  );
  assert.doesNotThrow(() =>
    validateTopicBindings({ [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'inbox', mode: 'inbox-only', mailboxId: 'stream:inbox' } }, ['inbox']),
  );
  assert.doesNotThrow(() =>
    validateTopicBindings({ [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'orca', mode: 'spawn', projectId: 'demo' } }, ['orca']),
  );
  assert.doesNotThrow(() =>
    validateTopicBindings({ [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'codex', mode: 'spawn', workspacePath: '/tmp/ws' } }, ['codex']),
  );
  assert.doesNotThrow(() =>
    validateTopicBindings({ [DEFAULT_TOPIC_BINDING_KEY]: { executor: 'orca-spawn' } }, ['orca-spawn']),
  );
});

test('topicBindings["*"] never rewrites streamKey to numbered slots, never claims unrelated numbered slots, and respects Lark notify rules', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'inbox-ws');
  mkdirSync(workspacePath, { recursive: true });
  const runtime = new DealerNodeRuntime({
    stateDir: join(root, 'state'),
    member: 'ben',
    name: 'mini',
    transport: { discoveryDir: join(root, 'discovery') },
    patch: {
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: {
          executor: 'orca-wave',
          streamKey: 'inbox',
          workspacePath,
          rotateAfterWaves: 5,
        },
      },
    },
  });
  await runtime.start();
  t.after(() => runtime.stop());

  // Existing unrelated numbered slot wake target must not be overwritten by '*'
  runtime.mailbox.upsertWakeTarget('stream:inbox:1', {
    driver: 'orca-terminal',
    driverConfig: { workspacePath: '/custom/slot-1' },
  });

  // resolveTopicBinding does NOT rewrite '*' streamKey from 'inbox' to 'inbox:2' and marks fallback=true
  const resolved = runtime.resolveTopicBinding('wave.alert.v1', 'inbox:2');
  assert.equal(resolved?.binding.streamKey, 'inbox');
  assert.equal(resolved?.fallback, true);

  // CLI dealer send preserves fallback flag when computing boundTopicMailbox (no stream:inbox:2 drift)
  const cliSent = await cli(
    [
      'send',
      '--network', 'local',
      '--topic', 'wave.alert.v1',
      '--to', 'member:ben',
      '--body', JSON.stringify({ streamKey: 'inbox:2' }),
      '--workspace-path', workspacePath,
    ],
    { runtime },
  );
  assert.equal(cliSent.replyMailbox, 'stream:inbox');
  assert.equal(cliSent.receipts[0].executionReceipt?.mailboxId, 'stream:inbox');

  // Inbound message with payload streamKey='inbox:2' or 'ops:1' still lands in 'stream:inbox'
  for (const streamKey of ['inbox:2', 'ops:1']) {
    const res = await runtime.emitter.emit({
      networkId: 'local',
      kind: 'wave.alert.v1',
      routing: { mode: 'unicast', targets: ['member:ben'] },
      subject: streamKey,
      body: streamKey,
      payload: { streamKey },
    });
    assert.equal(res.receipts[0].executionReceipt?.mailboxId, 'stream:inbox', streamKey);
  }

  // refreshTopicBindings keeps stream:inbox synced and leaves stream:inbox:1 untouched
  await runtime.applyAgentPreset({
    host: 'orca',
    mode: 'wave',
    topic: 'dedicated.v1',
    workspacePath: join(root, 'dedicated-ws'),
  });
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox')?.driverConfig?.workspacePath, workspacePath);
  assert.equal(runtime.mailbox.getWakeTarget('stream:inbox:1')?.driverConfig?.workspacePath, '/custom/slot-1');
  assert.equal(runtime.resolveTopicBinding('dedicated.v1')?.fallback, false);

  // slotInheritsBaseWakeTarget returns false when only '*' owns base stream
  assert.equal(
    (runtime as unknown as { slotInheritsBaseWakeTarget(m: string, b: string): boolean })
      .slotInheritsBaseWakeTarget('stream:inbox:1', 'stream:inbox'),
    false,
  );

  // resolveTopicLarkNotify: compound numbered slot does not inherit via '*', while explicit notifyLark is honored
  const resolveLark = (runtime as unknown as {
    resolveTopicLarkNotify(kind: string, streamKey?: string): { bound: boolean; notifyLark: boolean };
  }).resolveTopicLarkNotify.bind(runtime);
  assert.deepEqual(resolveLark('wave.alert.v1', 'inbox:1'), { bound: true, notifyLark: false });
  runtime.config.topicBindings![DEFAULT_TOPIC_BINDING_KEY] = {
    executor: 'inbox',
    mode: 'inbox-only',
    mailboxId: 'stream:inbox',
    notifyLark: true,
  };
  assert.deepEqual(resolveLark('wave.alert.v1', 'inbox:1'), { bound: true, notifyLark: true });
  runtime.config.topicBindings![DEFAULT_TOPIC_BINDING_KEY] = {
    executor: 'inbox',
    mode: 'inbox-only',
    mailboxId: 'stream:inbox',
    notifyLark: false,
  };
  assert.deepEqual(resolveLark('task'), { bound: true, notifyLark: false });
});

test('setup binding-preset, apply-preset and probe default to "*" -> stream:inbox while preserving explicit --topic', async t => {
  const root = directory(t);
  const stateDir = join(root, 'state');
  mkdirSync(join(root, '.dealer'), { recursive: true });
  writeFileSync(
    join(root, '.dealer', 'project.json'),
    JSON.stringify({ schema: 'the-dealer-project/v1', projectId: 'demo', defaultNetworkId: 'team' }),
  );
  const probed = probeDealerSetup({ cwd: root, stateDir, env: { PATH: '' } });
  assert.equal(probed.onboarding?.defaultTopic, DEFAULT_TOPIC_BINDING_KEY);

  const fixedPreset = buildAgentBindingPreset({ host: 'orca', mode: 'fixed', workspacePath: root });
  assert.equal(fixedPreset.topic, DEFAULT_TOPIC_BINDING_KEY);
  assert.equal(fixedPreset.binding.mailboxId, 'stream:inbox');

  const spawnPreset = buildAgentBindingPreset({ host: 'codex', mode: 'spawn', workspacePath: root });
  assert.equal(spawnPreset.topic, DEFAULT_TOPIC_BINDING_KEY);
  assert.equal(spawnPreset.binding.mailboxId, undefined);

  const explicitPreset = buildAgentBindingPreset({
    host: 'codex',
    mode: 'fixed',
    topic: 'collab.request.v4',
    workspacePath: root,
  });
  assert.equal(explicitPreset.topic, 'collab.request.v4');
  assert.equal(explicitPreset.binding.mailboxId, 'stream:collab.request.v4');

  const cliPreview = await cli(['setup', 'binding-preset', '--host', 'codex', '--mode', 'inbox-only'], { stateDir });
  assert.equal(cliPreview.topic, '*');
  assert.equal(cliPreview.binding.mailboxId, 'stream:inbox');

  const cliApplied = await cli(['setup', 'apply-preset', '--host', 'codex', '--mode', 'inbox-only'], { stateDir });
  assert.equal(cliApplied.applied, '*');
  assert.equal(cliApplied.binding.mailboxId, 'stream:inbox');
  const saved = JSON.parse(readFileSync(join(stateDir, 'config.json'), 'utf8')) as RuntimeConfig;
  assert.equal(saved.topicBindings?.['*']?.mailboxId, 'stream:inbox');

  const cliExplicit = await cli(
    ['setup', 'binding-preset', '--host', 'codex', '--mode', 'fixed', '--topic', 'collab.request.v4'],
    { stateDir },
  );
  assert.equal(cliExplicit.topic, 'collab.request.v4');
  assert.equal(cliExplicit.binding.mailboxId, 'stream:collab.request.v4');
});

test('member default node routes online, queues offline without fallback, avoids Air selfCard hijack, honors explicit node/reply, and isolates networks', async t => {
  const root = directory(t);
  const discoveryDir = join(root, 'discovery');
  const makeRuntime = (stateName: string, member: string, name: string) =>
    new DealerNodeRuntime({
      stateDir: join(root, stateName),
      member,
      name,
      profile: 'headless-relay',
      patch: { defaultExecutor: 'inbox' },
      transport: { discoveryDir, announceIntervalMs: 60 },
    });

  const mini = makeRuntime('mini', 'ben', 'ben-mac-mini');
  const air = makeRuntime('air', 'ben', 'ben-personal-air');
  const colleague = makeRuntime('colleague', 'diz', 'diz-mbp');

  await mini.start();
  await air.start();
  await colleague.start();
  t.after(async () => {
    await colleague.stop().catch(() => {});
    await air.stop().catch(() => {});
    await mini.stop().catch(() => {});
  });

  // Mount net-a (Mini is default) and net-b (no default)
  await mini.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a', defaultForMember: true });
  await air.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a' });
  await colleague.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a' });

  await mini.mountNetwork({ networkId: 'net-b', passphrase: 'secret-b' });
  await air.mountNetwork({ networkId: 'net-b', passphrase: 'secret-b' });
  await colleague.mountNetwork({ networkId: 'net-b', passphrase: 'secret-b' });

  await until(
    () =>
      colleague.node.listPeers({ networkId: 'net-a', member: 'ben' }).length === 2 &&
      colleague.node.listPeers({ networkId: 'net-b', member: 'ben' }).length === 2 &&
      air.node.listPeers({ networkId: 'net-a', member: 'ben' }).length === 1 &&
      mini.node.listPeers({ networkId: 'net-a', member: 'diz' }).length === 1,
    'all peers discovered across net-a and net-b',
  );

  // 1. SelfCard carries defaultForMember ONLY on net-a for mini, omitted elsewhere
  assert.equal(mini.node.getSelfCard('net-a').defaultForMember, true);
  assert.equal(Object.hasOwn(mini.node.getSelfCard('net-b'), 'defaultForMember'), false);
  assert.equal(Object.hasOwn(air.node.getSelfCard('net-a'), 'defaultForMember'), false);

  // 2. Both Mini and Air online on net-a: colleague's member:ben resolves ONLY to Mini
  assert.deepEqual(
    colleague.node.resolveTarget('member:ben', 'net-a').map(c => c.nodeId),
    [mini.transport.localNodeId],
  );
  const send1 = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'collab.request.v4',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'to default mini',
    body: 'hello mini',
    payload: {},
  });
  assert.equal(send1.receipts.length, 1);
  assert.equal(send1.receipts[0].fromNodeId, mini.transport.localNodeId);
  assert.equal(mini.mailbox.list().totalCount, 1);
  assert.equal(air.mailbox.list().totalCount, 0);

  // 3. From Air (non-default local node), member:ben on net-a resolves to remote Mini (no selfCard hijack)
  assert.deepEqual(
    air.node.resolveTarget('member:ben', 'net-a').map(c => c.nodeId),
    [mini.transport.localNodeId],
  );
  const fromAir = await air.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'air to mini',
    body: 'routed to default',
    payload: {},
  });
  assert.equal(fromAir.receipts[0].fromNodeId, mini.transport.localNodeId);
  assert.equal(mini.mailbox.list().totalCount, 2);
  assert.equal(air.mailbox.list().totalCount, 0);

  // 4. Explicit ben@ben-personal-air and ed25519:<air> override default and deliver to Air
  const explicitName = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['ben@ben-personal-air'] },
    subject: 'explicit air',
    body: 'for air',
    payload: {},
  });
  assert.equal(explicitName.receipts[0].fromNodeId, air.transport.localNodeId);
  const explicitId = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: [air.transport.localNodeId] },
    subject: 'explicit air nodeId',
    body: 'for air by nodeId',
    payload: {},
  });
  assert.equal(explicitId.receipts[0].fromNodeId, air.transport.localNodeId);
  assert.equal(air.mailbox.list().totalCount, 2);

  // 5. Existing thread initiated by Air: colleague's dealer reply goes back to Air, not Mini
  const airThread = await air.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:diz'] },
    subject: 'from air thread',
    body: 'please reply to air',
    payload: {},
    semantic: { type: 'message', replyMailbox: 'worktree:air-wt' },
  });
  assert.equal(airThread.receipts[0].fromNodeId, colleague.transport.localNodeId);
  const replied = await cli(['reply', airThread.messageId, '--body', 'back to air'], { runtime: colleague });
  assert.equal(replied.targetNodeId, air.transport.localNodeId);
  assert.equal(replied.targetMailbox, 'worktree:air-wt');
  assert.equal(air.mailbox.list({ mailboxId: 'worktree:air-wt' }).totalCount, 1);

  // 6. Cross-network isolation: on net-b (no default), Air resolves member:ben to itself
  assert.deepEqual(
    air.node.resolveTarget('member:ben', 'net-b').map(c => c.nodeId),
    [air.transport.localNodeId],
  );

  // 7. Default node (Mini) goes OFFLINE while Air stays ONLINE -> member:ben STILL resolves ONLY Mini and queues in Outbox
  const miniNodeId = mini.transport.localNodeId;
  const airCountBefore = air.mailbox.list().totalCount;
  await mini.stop();
  t.mock.method(colleague.transport, 'isPeerReachable', (networkId: string, nodeId: string) =>
    networkId === 'net-a' && nodeId === air.transport.localNodeId,
  );
  assert.deepEqual(
    colleague.node.resolveTarget('member:ben', 'net-a').map(c => c.nodeId),
    [miniNodeId],
  );
  const offlineSend = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'queued for mini',
    body: 'do not fallback to air',
    payload: {},
  });
  assert.equal(offlineSend.receipts[0].stage, 'queued');
  assert.equal(offlineSend.receipts[0].executionReceipt?.executor, 'outbox');
  assert.equal(offlineSend.receipts[0].executionReceipt?.targetNodeId, miniNodeId);
  assert.equal(air.mailbox.list().totalCount, airCountBefore, 'Air must never receive mail meant for offline default Mini');
  const queued = colleague.listOutbox({ networkId: 'net-a', status: 'queued' });
  assert.deepEqual(queued[0].pendingNodeIds, [miniNodeId]);
});

test('multiple defaultForMember nodes for the same member throw AmbiguousDefaultMemberNodeError and malformed cards are rejected', async t => {
  const root = directory(t);
  const localKeys = generateNodeKeyPair();
  const kernel = new Kernel([
    { plugin: createTransportPlugin({ localNodeId: localKeys.nodeId, discoveryDir: root }) },
    { plugin: createNodePlugin({ keyPair: localKeys, member: 'diz', nodeName: 'diz-mbp', exchangeIntervalMs: 5_000 }) },
  ]);
  await kernel.start();
  t.after(() => kernel.stop());

  const transport = kernel.ctx.services.transport as P2PTransportService;
  const node = kernel.ctx.services.node as PeerDirectoryService;
  await transport.mountNetwork({ networkId: 'team', passphrase: 'secret' });
  await transport.mountNetwork({ networkId: 'other', passphrase: 'secret-2' });

  const mini = makeSignedCard('ben', 'ben-mac-mini', { networkId: 'team', defaultForMember: true });
  const air = makeSignedCard('ben', 'ben-personal-air', { networkId: 'team', defaultForMember: true });
  const otherDefault = makeSignedCard('ben', 'ben-other', { networkId: 'other', defaultForMember: true });
  const oliverOnline = makeSignedCard('oliver', 'mac-1', { networkId: 'team' });
  const oliverOffline = makeSignedCard('oliver', 'mac-2', { networkId: 'team' });

  for (const peerCard of [mini, air, otherDefault, oliverOnline, oliverOffline]) {
    kernel.ctx.emit('transport/inbound', {
      networkId: peerCard.networkId,
      senderNodeId: peerCard.nodeId,
      mode: 'broadcast',
      subTopic: 'peer.card',
      payload: { type: 'peer.card', card: peerCard },
    });
  }

  // Malformed non-boolean defaultForMember must be rejected by acceptCard
  const malformedKeys = generateNodeKeyPair();
  const malformed = signNodeCard(
    {
      nodeId: malformedKeys.nodeId,
      networkId: 'team',
      revision: 1,
      identity: { member: 'eve', nodeName: 'bad' },
      admissionMode: 'open',
      defaultForMember: 'yes' as unknown as boolean,
      capabilities: { summary: '', skills: [] },
      runtimeState: { load: 'idle', activeTasks: 0, availableAgents: [] },
      updatedAt: '2026-12-01T00:00:00.000Z',
    },
    malformedKeys.privateKeyPem,
  );
  kernel.ctx.emit('transport/inbound', {
    networkId: 'team',
    senderNodeId: malformed.nodeId,
    mode: 'broadcast',
    subTopic: 'peer.card',
    payload: { type: 'peer.card', card: malformed },
  });
  assert.equal(node.listPeers({ networkId: 'team', member: 'eve' }).length, 0);

  // Conflict on team throws AmbiguousDefaultMemberNodeError naming both conflicting nodes
  assert.throws(
    () => node.resolveTarget('member:ben', 'team'),
    (error: unknown) => {
      assert.ok(error instanceof AmbiguousDefaultMemberNodeError);
      assert.ok(isAmbiguousDefaultMemberNodeError(error));
      assert.equal(error.member, 'ben');
      assert.equal(error.networkId, 'team');
      assert.equal(error.nodes.length, 2);
      assert.match(error.message, /ben@ben-mac-mini/);
      assert.match(error.message, /ben@ben-personal-air/);
      return true;
    },
  );

  // Explicit node selector still works even during default conflict
  assert.deepEqual(node.resolveTarget('ben@ben-personal-air', 'team'), [air]);

  // Different network ('other') is unaffected by conflict on 'team'
  assert.deepEqual(node.resolveTarget('member:ben', 'other'), [otherDefault]);

  // Empty member selectors must never match unrelated peers or defaults (scoped or unscoped)
  assert.deepEqual(node.resolveTarget('member:'), []);
  assert.deepEqual(node.resolveTarget('member:', 'team'), []);
  assert.deepEqual(node.resolveTarget('team/member:'), []);
  assert.deepEqual(node.resolveTarget('member:   ', 'team'), []);
  assert.deepEqual(node.listPeers({ networkId: 'team', member: '' }), []);

  // Node-owned getNetworkDefaultForMember classifies declarations and conflicts directly
  await node.updateNetworkDefaultForMember('team', true);
  const remoteDizDefault = makeSignedCard('diz', 'diz-studio', { networkId: 'team', defaultForMember: true });
  kernel.ctx.emit('transport/inbound', {
    networkId: 'team',
    senderNodeId: remoteDizDefault.nodeId,
    mode: 'broadcast',
    subTopic: 'peer.card',
    payload: { type: 'peer.card', card: remoteDizDefault },
  });
  const nodeDefaultStatus = node.getNetworkDefaultForMember('team');
  assert.equal(nodeDefaultStatus.defaultForMember, true);
  assert.equal(nodeDefaultStatus.conflict, true);
  assert.deepEqual(
    nodeDefaultStatus.defaultNodes.map(entry => [entry.nodeName, entry.self]),
    [
      ['diz-mbp', true],
      ['diz-studio', false],
    ],
  );

  // Member without defaultForMember retains reachability preference
  t.mock.method(transport, 'isPeerReachable', (networkId: string, nodeId: string) =>
    networkId === 'team' && nodeId === oliverOnline.nodeId,
  );
  assert.deepEqual(node.resolveTarget('member:oliver', 'team'), [oliverOnline]);
});

test('TeamRegistryRouterPlugin obeys defaultForMember, refuses silent fallback to non-default node, and propagates conflicts', async t => {
  const root = directory(t);
  const localKeys = generateNodeKeyPair();
  const kernel = new Kernel([
    { plugin: createTransportPlugin({ localNodeId: localKeys.nodeId, discoveryDir: root }) },
    { plugin: createNodePlugin({ keyPair: localKeys, member: 'diz', nodeName: 'diz-mbp', exchangeIntervalMs: 5_000 }) },
    { plugin: createRouterPlugin() },
    {
      plugin: createTeamRegistryRouterPlugin({
        networkId: 'team',
        registry: {
          team: [{ name: 'ben', modules: ['backend'] }, { name: 'oliver', modules: ['frontend'] }],
          areas: { backend: { owner: 'ben' }, frontend: { owner: 'oliver' } },
          review_policies: {},
          modules: { backend: { services: ['api'] }, frontend: { services: ['web'] } },
        },
      }),
    },
  ]);
  await kernel.start();
  t.after(() => kernel.stop());

  const transport = kernel.ctx.services.transport as P2PTransportService;
  await transport.mountNetwork({ networkId: 'team', passphrase: 'secret' });

  const miniKeys = generateNodeKeyPair();
  const airKeys = generateNodeKeyPair();
  const deliverCard = (card: NodeCard) =>
    kernel.ctx.emit('transport/inbound', {
      networkId: card.networkId,
      senderNodeId: card.nodeId,
      mode: 'broadcast',
      subTopic: 'peer.card',
      payload: { type: 'peer.card', card },
    });

  const miniOpen = makeSignedCard('ben', 'ben-mac-mini', { revision: 1, defaultForMember: true, admissionMode: 'open' }, miniKeys);
  const airOpen = makeSignedCard('ben', 'ben-personal-air', { revision: 1, admissionMode: 'open' }, airKeys);
  deliverCard(miniOpen);
  deliverCard(airOpen);

  const makeAutoEnvelope = (area: string) => ({
    id: `env-${area}`,
    networkId: 'team',
    traceId: `trace-${area}`,
    from: { nodeId: localKeys.nodeId, member: 'diz', nodeName: 'diz-mbp' },
    routing: { mode: 'auto' as const },
    kind: 'task',
    priority: 'normal' as const,
    subject: area,
    body: area,
    payload: { area },
    attachments: [],
    createdAt: '2026-12-01T00:00:00.000Z',
    signature: 'sig',
  });

  let fallbackJudgeCalls = 0;
  const fallbackJudge = kernel.ctx.services.router.registerJudge({
    name: 'fallback-judge',
    priority: 10,
    async decide(_envelope, candidates) {
      fallbackJudgeCalls += 1;
      const air = candidates.find(card => card.nodeId === airOpen.nodeId);
      if (!air) return null;
      return {
        mode: 'unicast',
        targetNodeIds: [air.nodeId],
        matchedBy: 'fallback-judge',
        reason: 'Lower-priority fallback',
      };
    },
  });
  t.after(() => fallbackJudge.dispose());

  // 1. Default Mini is eligible -> judge selects ONLY Mini (not Air)
  const decision = await kernel.ctx.services.router.route(makeAutoEnvelope('backend'));
  assert.equal(decision.mode, 'unicast');
  assert.deepEqual(decision.targetNodeIds, [miniOpen.nodeId]);
  assert.equal(fallbackJudgeCalls, 0);

  // 2. Default Mini becomes closed (ineligible) while Air stays open+idle -> NEVER silently falls back to Air or lower-priority judges
  const miniClosed = makeSignedCard('ben', 'ben-mac-mini', { revision: 2, defaultForMember: true, admissionMode: 'closed' }, miniKeys);
  deliverCard(miniClosed);
  await assert.rejects(
    () => kernel.ctx.services.router.route(makeAutoEnvelope('backend')),
    /No route matched envelope.*default node unavailable/,
  );
  assert.equal(fallbackJudgeCalls, 0, 'lower-priority judge must not retarget an unavailable member default');

  // 2b. An unmatched registry area still falls through cleanly to lower-priority judges
  const unmatchedDecision = await kernel.ctx.services.router.route(makeAutoEnvelope('unregistered-area'));
  assert.equal(fallbackJudgeCalls, 1);
  assert.deepEqual(unmatchedDecision.targetNodeIds, [airOpen.nodeId]);

  // 3. Both Mini and Air claim defaultForMember -> judge propagates AmbiguousDefaultMemberNodeError
  const airDefault = makeSignedCard('ben', 'ben-personal-air', { revision: 2, defaultForMember: true, admissionMode: 'open' }, airKeys);
  deliverCard(airDefault);
  await assert.rejects(
    () => kernel.ctx.services.router.route(makeAutoEnvelope('backend')),
    (error: unknown) => error instanceof AmbiguousDefaultMemberNodeError,
  );
  assert.equal(fallbackJudgeCalls, 1);
});

test('CLI network mount --default-for-member and network default on/off persist, preserve across remount/project link, broadcast, and surface in status/help', async t => {
  const root = directory(t);
  const discoveryDir = join(root, 'discovery');
  const stateDir = join(root, 'mini-state');

  // Help mentions network default and --default-for-member
  const help = await cli(['--help'], { stateDir });
  assert.match(help.commands.network, /default/);
  assert.match(help.commands.network, /--default-for-member/);

  const mini = new DealerNodeRuntime({
    stateDir,
    member: 'ben',
    name: 'ben-mac-mini',
    profile: 'headless-relay',
    transport: { discoveryDir, announceIntervalMs: 60 },
  });
  const watcher = new DealerNodeRuntime({
    stateDir: join(root, 'watcher-state'),
    member: 'diz',
    name: 'diz-mbp',
    profile: 'headless-relay',
    transport: { discoveryDir, announceIntervalMs: 60 },
  });
  await mini.start();
  await watcher.start();
  t.after(async () => {
    await watcher.stop().catch(() => {});
    await mini.stop().catch(() => {});
  });

  // Mount with --default-for-member
  const mounted = await cli(
    ['network', 'mount', 'team', '--passphrase', 'shared-secret', '--default-for-member'],
    { runtime: mini },
  );
  assert.deepEqual(mounted, { mounted: 'team', defaultForMember: true });
  await watcher.mountNetwork({ networkId: 'team', passphrase: 'shared-secret' });

  // Visible in network list, node status, node card, and network default read-only query
  const netList = await cli(['network', 'list'], { runtime: mini });
  assert.equal(netList[0].defaultForMember, true);
  const status = await cli(['node', 'status'], { runtime: mini });
  assert.deepEqual(status.defaultForMemberNetworks, ['team']);
  const queryOn = await cli(['network', 'default', 'team'], { runtime: mini });
  assert.equal(queryOn.defaultForMember, true);
  assert.equal(queryOn.conflict, false);
  assert.equal(queryOn.defaultNodes.length, 1);
  assert.equal(queryOn.defaultNodes[0].self, true);

  // Watcher receives signed NodeCard with defaultForMember: true
  await until(
    () => watcher.node.listPeers({ networkId: 'team', member: 'ben' })[0]?.defaultForMember === true,
    'watcher observes defaultForMember: true',
  );

  // Remounting without explicit defaultForMember (e.g. seed update) preserves defaultForMember: true
  await mini.mountNetwork({ networkId: 'team', passphrase: 'shared-secret', bootstrapPeers: ['127.0.0.1:45879'] });
  assert.equal(mini.config.networks.find(n => n.networkId === 'team')?.defaultForMember, true);
  assert.equal(mini.node.getSelfCard('team').defaultForMember, true);

  // Toggle off via CLI: removes key from config.json, re-signs without key, broadcasts to watcher
  const toggledOff = await cli(['network', 'default', 'team', 'off'], { runtime: mini });
  assert.equal(toggledOff.defaultForMember, false);
  assert.equal(toggledOff.defaultNodes.length, 0);
  const savedAfterOff = JSON.parse(readFileSync(join(stateDir, 'config.json'), 'utf8')) as RuntimeConfig;
  assert.equal(Object.hasOwn(savedAfterOff.networks[0], 'defaultForMember'), false);
  assert.equal(Object.hasOwn(mini.node.getSelfCard('team'), 'defaultForMember'), false);
  await until(
    () => {
      const peer = watcher.node.listPeers({ networkId: 'team', member: 'ben' })[0];
      return peer !== undefined && peer.defaultForMember === undefined;
    },
    'watcher observes defaultForMember cleared',
  );

  // Failed remount after toggling off must NOT resurrect stale defaultForMember from transport's prior mount config
  const realMountNetwork = mini.transport.mountNetwork.bind(mini.transport);
  let failNextMount = true;
  const mountMock = t.mock.method(mini.transport, 'mountNetwork', async (cfg: Parameters<typeof realMountNetwork>[0]) => {
    if (failNextMount) {
      failNextMount = false;
      throw new Error('simulated remount failure');
    }
    return realMountNetwork(cfg);
  });
  await assert.rejects(
    () => mini.mountNetwork({ networkId: 'team', passphrase: 'shared-secret', bootstrapPeers: ['127.0.0.1:45881'] }),
    /simulated remount failure/,
  );
  assert.equal(Object.hasOwn(mini.config.networks.find(n => n.networkId === 'team')!, 'defaultForMember'), false);
  assert.equal(Object.hasOwn(mini.node.getSelfCard('team'), 'defaultForMember'), false);
  assert.equal(mini.getNetworkDefaultForMember('team').defaultForMember, false);

  // Linking a project that adds seeds after toggle-off does NOT resurrect stale defaultForMember
  const projectRoot = join(root, 'repo');
  mkdirSync(join(projectRoot, '.dealer'), { recursive: true });
  writeFileSync(
    join(projectRoot, '.dealer', 'project.json'),
    JSON.stringify({
      schema: 'the-dealer-project/v1',
      projectId: 'seed-test',
      defaultNetworkId: 'team',
      onboarding: { passphrase: 'shared-secret', bootstrapPeers: ['127.0.0.1:45880'] },
    }),
  );
  await mini.linkProject(projectRoot);
  assert.equal(Object.hasOwn(mini.config.networks.find(n => n.networkId === 'team')!, 'defaultForMember'), false);
  assert.equal(Object.hasOwn(mini.node.getSelfCard('team'), 'defaultForMember'), false);

  // Toggle back on via CLI, verify failed remount preserves enabled state, and verify persistence across restart
  const toggledOn = await cli(['network', 'default', 'team', 'on'], { runtime: mini });
  assert.equal(toggledOn.defaultForMember, true);
  failNextMount = true;
  await assert.rejects(
    () => mini.mountNetwork({ networkId: 'team', passphrase: 'shared-secret', bootstrapPeers: ['127.0.0.1:45882'] }),
    /simulated remount failure/,
  );
  mountMock.mock.restore();
  assert.equal(mini.config.networks.find(n => n.networkId === 'team')?.defaultForMember, true);
  assert.equal(mini.node.getSelfCard('team').defaultForMember, true);
  assert.equal(mini.getNetworkDefaultForMember('team').defaultForMember, true);
  await mini.stop();

  // Offline node status also surfaces defaultForMemberNetworks
  const offlineStatus = await cli(['node', 'status'], { stateDir });
  assert.deepEqual(offlineStatus.defaultForMemberNetworks, ['team']);

  const restarted = new DealerNodeRuntime({
    stateDir,
    transport: { discoveryDir, announceIntervalMs: 60 },
  });
  await restarted.start();
  t.after(() => restarted.stop());
  assert.equal(restarted.node.getSelfCard('team').defaultForMember, true);

  // validateConfig rejects non-boolean defaultForMember
  assert.throws(
    () =>
      validateConfig({
        ...restarted.config,
        networks: [{ networkId: 'team', passphrase: 'secret', defaultForMember: 'yes' as unknown as boolean }],
      }),
    /defaultForMember must be a boolean/,
  );
});

test('receiver-side default-member guard rejects legacy member multicast across gate modes, rules, trusted senders, multi-recipient sends, and offline defaults', async t => {
  const root = directory(t);
  const discoveryDir = join(root, 'discovery');
  const airWorkspace = join(root, 'air-ws');
  mkdirSync(airWorkspace, { recursive: true });
  const airCommands: string[][] = [];
  const airRunner: CommandRunner = async request => {
    airCommands.push([request.command, ...request.args]);
    return { stdout: JSON.stringify({ ok: true, result: { handle: 'term-air' } }) };
  };

  const mini = new DealerNodeRuntime({
    stateDir: join(root, 'mini'),
    member: 'ben',
    name: 'ben-mac-mini',
    profile: 'headless-relay',
    patch: { defaultExecutor: 'inbox' },
    transport: { discoveryDir, announceIntervalMs: 60 },
  });
  const air = new DealerNodeRuntime({
    stateDir: join(root, 'air'),
    member: 'ben',
    name: 'ben-personal-air',
    profile: 'personal-dev',
    commandRunner: airRunner,
    patch: {
      defaultExecutor: 'inbox',
      topicBindings: {
        [DEFAULT_TOPIC_BINDING_KEY]: {
          executor: 'orca',
          mode: 'fixed',
          mailboxId: 'stream:inbox',
          workspacePath: airWorkspace,
        },
      },
      larkNotify: {
        enabled: true,
        target: { chatId: 'copilot' },
      },
    },
    transport: { discoveryDir, announceIntervalMs: 60 },
  });
  const homyang = new DealerNodeRuntime({
    stateDir: join(root, 'homyang'),
    member: 'homyang',
    name: 'homyang-mbp',
    profile: 'headless-relay',
    patch: { defaultExecutor: 'inbox' },
    transport: { discoveryDir, announceIntervalMs: 60 },
  });
  const colleague = new DealerNodeRuntime({
    stateDir: join(root, 'colleague'),
    member: 'diz',
    name: 'diz-mbp',
    profile: 'headless-relay',
    patch: { defaultExecutor: 'inbox' },
    transport: { discoveryDir, announceIntervalMs: 60 },
  });

  await mini.start();
  await air.start();
  await homyang.start();
  await colleague.start();
  t.after(async () => {
    await colleague.stop().catch(() => {});
    await homyang.stop().catch(() => {});
    await air.stop().catch(() => {});
    await mini.stop().catch(() => {});
  });

  await mini.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a', defaultForMember: true });
  await air.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a' });
  await homyang.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a' });
  await colleague.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a' });

  await until(
    () =>
      air.node.listPeers({ networkId: 'net-a', member: 'ben' })[0]?.defaultForMember === true &&
      colleague.node.listPeers({ networkId: 'net-a', member: 'ben' }).length === 2 &&
      colleague.node.listPeers({ networkId: 'net-a', member: 'homyang' }).length === 1,
    'all peers discovered with mini defaultForMember=true',
  );

  const miniNodeId = mini.transport.localNodeId;
  const airNodeId = air.transport.localNodeId;
  const homyangNodeId = homyang.transport.localNodeId;

  const sentEvents: { messageId: string; targetNodeIds: readonly string[] }[] = [];
  const offSent = colleague.kernel.ctx.on('emitter/sent', event => {
    sentEvents.push({ messageId: event.envelope.id, targetNodeIds: [...event.targetNodeIds] });
  });
  t.after(() => offSent.dispose());

  // Simulate an older sender that ignores defaultForMember and multicasts member:ben to all ben nodes
  let forcedTargets: readonly string[] = [miniNodeId, airNodeId];
  const colleagueRouter = colleague.kernel.ctx.services.router;
  const realRoute = colleagueRouter.route.bind(colleagueRouter);
  t.mock.method(colleagueRouter, 'route', async (envelope: MessageEnvelope) => {
    if (envelope.routing.targets?.includes('member:ben')) {
      return {
        mode: forcedTargets.length > 1 ? ('multicast' as const) : ('unicast' as const),
        targetNodeIds: forcedTargets,
        matchedBy: 'legacy-member-multicast',
        reason: 'simulated pre-defaultForMember sender',
      };
    }
    return realRoute(envelope);
  });

  const scenarios: {
    label: string;
    setup: () => Promise<void>;
  }[] = [
    {
      label: 'open',
      setup: async () => {
        await air.gate.setNetworkMode('net-a', 'open');
      },
    },
    {
      label: 'approval_required',
      setup: async () => {
        await air.gate.setNetworkMode('net-a', 'approval_required');
      },
    },
    {
      label: 'dnd',
      setup: async () => {
        await air.gate.setNetworkMode('net-a', 'dnd');
      },
    },
    {
      label: 'high-priority allow rule + trustedSender',
      setup: async () => {
        await air.gate.setNetworkMode('net-a', 'approval_required');
        air.gate.trustSender({ networkId: 'net-a', kind: 'member', value: 'diz' });
        const reg = air.gate.registerRule({
          name: 'alter-collaboration-request-gate',
          priority: 1000,
          async evaluate() {
            return { status: 'allow' };
          },
        });
        t.after(() => reg.dispose());
      },
    },
  ];

  let expectedMiniCount = 0;
  let expectedAirRejections = 0;
  for (const scenario of scenarios) {
    await scenario.setup();
    const result = await colleague.emitter.emit({
      networkId: 'net-a',
      kind: 'collab.request.v4',
      routing: { mode: 'unicast', targets: ['member:ben'] },
      subject: `legacy multicast (${scenario.label})`,
      body: 'should only land on mini',
      payload: {},
    });
    expectedMiniCount += 1;
    expectedAirRejections += 1;

    const miniReceipt = result.receipts.find(r => r.fromNodeId === miniNodeId);
    const airReceipt = result.receipts.find(r => r.fromNodeId === airNodeId);
    assert.ok(miniReceipt, `${scenario.label}: missing mini receipt`);
    assert.ok(airReceipt, `${scenario.label}: missing air receipt`);
    assert.equal(miniReceipt.stage, 'dispatched', scenario.label);
    assert.equal(airReceipt.stage, 'rejected', scenario.label);
    assert.equal(verifyReceipt(airReceipt), true, scenario.label);
    assert.equal(airReceipt.executionReceipt?.handoff, 'unattempted', scenario.label);
    assert.match(airReceipt.detail ?? '', /ben@ben-mac-mini/, scenario.label);
    assert.ok(airReceipt.detail?.includes(miniNodeId), scenario.label);

    await air.larkNotifier!.flush();
    assert.equal(mini.mailbox.list().totalCount, expectedMiniCount, scenario.label);
    assert.equal(air.mailbox.list().totalCount, 0, scenario.label);
    assert.equal(air.mailbox.list({ mailboxId: 'stream:inbox' }).totalCount, 0, scenario.label);
    assert.equal(Boolean(air.mailbox.getWakeTarget('stream:inbox')?.pendingWake), false, scenario.label);
    assert.equal(air.gate.listPendingApprovals().length, 0, scenario.label);
    assert.equal(air.gate.listDndQueue().length, 0, scenario.label);
    assert.equal(air.gate.listRejections().length, expectedAirRejections, scenario.label);
    assert.equal(airCommands.length, 0, `${scenario.label}: zero Orca/Lark side effects on non-default Air`);

    const lastSent = sentEvents.at(-1);
    assert.equal(lastSent?.messageId, result.messageId, scenario.label);
    assert.deepEqual(lastSent?.targetNodeIds, [miniNodeId], `${scenario.label}: emitter/sent excludes rejected Air`);
    const replyTarget = colleague.mailbox.resolveReplyTarget(result.messageId, 'net-a');
    assert.equal(replyTarget?.peerNodeId, miniNodeId, `${scenario.label}: reverse thread points only to Mini`);
  }

  // Multi-recipient ['member:ben', 'member:homyang']: Mini & Homyang accept, Air rejects
  await air.gate.setNetworkMode('net-a', 'open');
  forcedTargets = [miniNodeId, airNodeId, homyangNodeId];
  const multi = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'collab.request.v4',
    routing: { mode: 'multicast', targets: ['member:ben', 'member:homyang'] },
    subject: 'multi recipient',
    body: 'to ben and homyang',
    payload: {},
  });
  assert.equal(multi.receipts.find(r => r.fromNodeId === miniNodeId)?.stage, 'dispatched');
  assert.equal(multi.receipts.find(r => r.fromNodeId === homyangNodeId)?.stage, 'dispatched');
  assert.equal(multi.receipts.find(r => r.fromNodeId === airNodeId)?.stage, 'rejected');
  assert.equal(multi.receipts.find(r => r.fromNodeId === airNodeId)?.executionReceipt?.handoff, 'unattempted');
  assert.equal(mini.mailbox.list().totalCount, expectedMiniCount + 1);
  assert.equal(homyang.mailbox.list().totalCount, 1);
  assert.equal(air.mailbox.list().totalCount, 0);

  // Offline/unreachable default node: Air STILL rejects unconditionally as long as Mini's active default card is known
  await mini.stop();
  t.mock.method(air.transport, 'isPeerReachable', () => false);
  forcedTargets = [airNodeId];
  const offlineDefault = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'collab.request.v4',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'mini offline',
    body: 'still rejected by air',
    payload: {},
  });
  assert.equal(offlineDefault.receipts.length, 1);
  assert.equal(offlineDefault.receipts[0].fromNodeId, airNodeId);
  assert.equal(offlineDefault.receipts[0].stage, 'rejected');
  assert.equal(offlineDefault.receipts[0].executionReceipt?.handoff, 'unattempted');
  assert.match(offlineDefault.receipts[0].detail ?? '', /ben@ben-mac-mini/);
  assert.ok(offlineDefault.receipts[0].detail?.includes(miniNodeId));
  await air.larkNotifier!.flush();
  assert.equal(air.mailbox.list().totalCount, 0);
  assert.equal(airCommands.length, 0);
});

test('receiver-side default-member guard honors closed mode, conflict/no-default states, standalone gate, and all exemption boundaries', async t => {
  const root = directory(t);
  const discoveryDir = join(root, 'discovery');

  const mini = new DealerNodeRuntime({
    stateDir: join(root, 'mini'),
    member: 'ben',
    name: 'ben-mac-mini',
    profile: 'headless-relay',
    patch: { defaultExecutor: 'inbox' },
    transport: { discoveryDir, announceIntervalMs: 60 },
  });
  const air = new DealerNodeRuntime({
    stateDir: join(root, 'air'),
    member: 'ben',
    name: 'ben-personal-air',
    profile: 'headless-relay',
    patch: { defaultExecutor: 'inbox', skills: ['ios-triage'] },
    transport: { discoveryDir, announceIntervalMs: 60 },
  });
  const colleague = new DealerNodeRuntime({
    stateDir: join(root, 'colleague'),
    member: 'diz',
    name: 'diz-mbp',
    profile: 'headless-relay',
    patch: { defaultExecutor: 'inbox' },
    transport: { discoveryDir, announceIntervalMs: 60 },
  });

  await mini.start();
  await air.start();
  await colleague.start();
  t.after(async () => {
    await colleague.stop().catch(() => {});
    await air.stop().catch(() => {});
    await mini.stop().catch(() => {});
  });

  // Mount net-a initially WITHOUT defaultForMember so we can verify drainDnd preservation
  await mini.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a' });
  await air.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a' });
  await colleague.mountNetwork({ networkId: 'net-a', passphrase: 'secret-a' });

  await until(
    () =>
      air.node.listPeers({ networkId: 'net-a', member: 'ben' }).length === 1 &&
      colleague.node.listPeers({ networkId: 'net-a', member: 'ben' }).length === 2,
    'initial peers discovered without defaultForMember',
  );

  const airNodeId = air.transport.localNodeId;
  const miniNodeId = mini.transport.localNodeId;

  const makeInbound = (
    overrides: Partial<Omit<MessageEnvelope, 'signature'>> & {
      routing?: MessageEnvelope['routing'];
    } = {},
  ): MessageEnvelope =>
    signEnvelope(
      {
        id: `env-${Math.random().toString(36).slice(2, 10)}`,
        networkId: 'net-a',
        traceId: 'trace-guard',
        from: { nodeId: colleague.transport.localNodeId, member: 'diz', nodeName: 'diz-mbp' },
        routing: { mode: 'unicast', targets: ['member:ben'] },
        kind: 'collab.request.v4',
        priority: 'normal',
        subject: 'guard test',
        body: 'body',
        payload: {},
        attachments: [],
        createdAt: new Date().toISOString(),
        ...overrides,
      },
      colleague.node.privateKeyPem,
    );

  // 1. No-default state: member:ben is allowed on Air
  assert.equal(air.node.resolveRemoteDefaultMemberForInbound(makeInbound()), undefined);
  assert.deepEqual(await air.gate.evaluate(makeInbound()), { status: 'allow' });

  // 2. Historical DND item admitted before Mini became default survives drainDnd after Mini becomes default
  await air.gate.setNetworkMode('net-a', 'dnd');
  const dndEnvelope = makeInbound({ subject: 'queued before mini default' });
  const dndVerdict = await air.gate.evaluate(dndEnvelope);
  assert.equal(dndVerdict.status, 'queued_dnd');
  assert.equal(air.gate.listDndQueue().length, 1);

  // Now Mini enables defaultForMember: true and Air observes it
  await mini.setNetworkDefaultForMember('net-a', true);
  await until(
    () => air.node.listPeers({ networkId: 'net-a', member: 'ben' })[0]?.defaultForMember === true,
    'air observes mini defaultForMember=true',
  );

  // Switch Air back to open -> drainDnd must dispatch the retained DND entry, not drop it
  await air.gate.setNetworkMode('net-a', 'open');
  assert.equal(air.gate.listDndQueue().length, 0);
  assert.equal(air.mailbox.list().totalCount, 1);
  assert.equal(air.mailbox.list().items[0].envelope.id, dndEnvelope.id);

  // 3. closed mode returns gate_closed without leaking remote default node name/ID, and preserves custom rules over closed
  await air.gate.setNetworkMode('net-a', 'closed');
  const closedVerdict = await air.gate.evaluate(makeInbound());
  assert.equal(closedVerdict.status, 'reject');
  if (closedVerdict.status === 'reject') {
    assert.equal(closedVerdict.code, 'gate_closed');
    assert.doesNotMatch(closedVerdict.reason, /ben-mac-mini/);
    assert.equal(closedVerdict.reason.includes(miniNodeId), false);
  }
  const closedOverride = air.gate.registerRule({
    name: 'override-closed',
    priority: 500,
    async evaluate() {
      return { status: 'allow' };
    },
  });
  assert.deepEqual(await air.gate.evaluate(makeInbound()), { status: 'allow' });
  closedOverride.dispose();
  await air.gate.setNetworkMode('net-a', 'open');

  // 4. All explicit selector, skill, broadcast, semantic control, targetMailbox, and replyToId exemptions
  const allowedCases: [string, MessageEnvelope][] = [
    ['explicit ed25519', makeInbound({ routing: { mode: 'unicast', targets: [airNodeId] } })],
    ['explicit member@nodeName', makeInbound({ routing: { mode: 'unicast', targets: ['ben@ben-personal-air'] } })],
    ['scoped net-a/member@nodeName', makeInbound({ routing: { mode: 'unicast', targets: ['net-a/ben@ben-personal-air'] } })],
    ['mixed member + explicit ed25519', makeInbound({ routing: { mode: 'multicast', targets: ['member:ben', airNodeId] } })],
    ['owned skill', makeInbound({ routing: { mode: 'unicast', targets: ['skill:ios-triage'] } })],
    ['mixed member + owned skill', makeInbound({ routing: { mode: 'multicast', targets: ['member:ben', 'skill:ios-triage'] } })],
    ['broadcast mode', makeInbound({ routing: { mode: 'broadcast', targets: ['member:ben'], topic: 'team.all' } })],
    ['semantic reply', makeInbound({ semantic: { type: 'reply', threadId: 't-reply' } })],
    ['anchored question via replyToId', makeInbound({ replyToId: 'msg-q-prev', semantic: { type: 'question', threadId: 't-question-reply' } })],
    ['anchored question via targetMailbox', makeInbound({ semantic: { type: 'question', threadId: 't-question-mbox', targetMailbox: 'worktree:air-1' } })],
    ['anchored question via default targetMailbox', makeInbound({ semantic: { type: 'question', threadId: 't-question-default', targetMailbox: 'default' } })],
    ['semantic settle', makeInbound({ semantic: { type: 'settle', threadId: 't-settle', outcome: 'succeeded' } })],
    ['explicit targetMailbox', makeInbound({ semantic: { type: 'message', threadId: 't-mbox', targetMailbox: 'worktree:air-1' } })],
    ['explicit replyToId', makeInbound({ replyToId: 'msg-prev-1' })],
  ];
  for (const [label, envelope] of allowedCases) {
    assert.deepEqual(await air.gate.evaluate(envelope), { status: 'allow' }, `${label} must be allowed`);
  }

  // Fresh untargeted question targeting member:ben (no replyToId, no targetMailbox, no local thread)
  // MUST be rejected with MEMBER_DEFAULT_NODE_ELSEWHERE symmetrically with fresh messages
  const freshQuestionVerdict = await air.gate.evaluate(
    makeInbound({
      kind: 'collab.question.v1',
      semantic: { type: 'question', threadId: 't-fresh-question' },
    }),
  );
  assert.equal(freshQuestionVerdict.status, 'reject', 'fresh untargeted question must be rejected');
  if (freshQuestionVerdict.status === 'reject') {
    assert.equal(freshQuestionVerdict.code, MEMBER_DEFAULT_NODE_ELSEWHERE);
  }

  // Mixed ['member:ben', 'skill:unowned'] and scoped ['net-a/member:ben'] MUST still be rejected
  for (const [label, targets] of [
    ['member + unowned skill', ['member:ben', 'skill:unowned']],
    ['scoped net-a/member:ben', ['net-a/member:ben']],
  ] as const) {
    const rejected = await air.gate.evaluate(
      makeInbound({ routing: { mode: 'multicast', targets: [...targets] } }),
    );
    assert.equal(rejected.status, 'reject', label);
    if (rejected.status === 'reject') {
      assert.equal(rejected.code, MEMBER_DEFAULT_NODE_ELSEWHERE, label);
    }
  }
  // Wrong-network scoped selector, local/unmounted network, and self-sent envelopes are not rejected
  assert.equal(
    air.node.resolveRemoteDefaultMemberForInbound(
      makeInbound({ routing: { mode: 'unicast', targets: ['other-net/member:ben'] } }),
    ),
    undefined,
  );
  assert.equal(
    air.node.resolveRemoteDefaultMemberForInbound(makeInbound({ networkId: 'local' })),
    undefined,
  );
  assert.equal(
    air.node.resolveRemoteDefaultMemberForInbound(makeInbound({ networkId: 'unmounted-net' })),
    undefined,
  );
  assert.equal(
    air.node.resolveRemoteDefaultMemberForInbound(
      makeInbound({ from: { nodeId: airNodeId, member: 'ben', nodeName: 'ben-personal-air' } }),
    ),
    undefined,
  );

  // 5. hasLocalThread exemption: both default mailbox thread and named session mailbox thread initiated by Air
  const airDefaultThread = await air.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:diz'] },
    subject: 'thread from air default',
    body: 'hello diz',
    payload: {},
  });
  const airNamedThread = await air.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:diz'] },
    subject: 'thread from air named mailbox',
    body: 'hello diz from worktree',
    payload: {},
    semantic: { type: 'message', replyMailbox: 'worktree:air-wt' },
  });
  assert.equal(air.mailbox.hasLocalThread(airDefaultThread.messageId, 'net-a'), true);
  assert.equal(air.mailbox.hasLocalThread(airNamedThread.messageId, 'net-a'), true);
  assert.equal(air.mailbox.hasLocalThread(airDefaultThread.messageId, 'other-net'), false);
  assert.equal(air.mailbox.hasLocalThread('unknown-thread', 'net-a'), false);
  // Inbound message excluding itself or recorded uncommitted (mailboxCommitted: false) does not satisfy hasLocalThread
  assert.equal(air.mailbox.hasLocalThread(dndEnvelope.id, 'net-a'), true);
  assert.equal(
    air.mailbox.hasLocalThread(dndEnvelope.id, 'net-a', { excludeInboundMessageId: dndEnvelope.id }),
    false,
  );
  const uncommittedEnv = makeInbound({ semantic: { type: 'message', threadId: 't-uncommitted' } });
  air.mailbox.recordInboundEnvelope(uncommittedEnv, 'default', { committed: false });
  assert.equal(air.mailbox.hasLocalThread('t-uncommitted', 'net-a'), false);

  // Follow-up from colleague targeting member:ben on Air's default or named thread must pass guard and land on Air
  const colleagueRouter = colleague.kernel.ctx.services.router;
  const realRoute = colleagueRouter.route.bind(colleagueRouter);
  t.mock.method(colleagueRouter, 'route', async (envelope: MessageEnvelope) => {
    if (envelope.routing.targets?.includes('member:ben')) {
      return {
        mode: 'unicast' as const,
        targetNodeIds: [airNodeId],
        matchedBy: 'legacy-member-followup',
        reason: 'simulate follow-up targeting member:ben to Air',
      };
    }
    return realRoute(envelope);
  });

  const followDefault = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'follow-up on default thread',
    body: 'back to air default',
    payload: {},
    semantic: { type: 'message', threadId: airDefaultThread.messageId },
  });
  assert.equal(followDefault.receipts[0].stage, 'dispatched');
  assert.equal(followDefault.receipts[0].fromNodeId, airNodeId);

  const followNamed = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'task',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'follow-up on named thread',
    body: 'back to air worktree',
    payload: {},
    semantic: { type: 'message', threadId: airNamedThread.messageId },
  });
  assert.equal(followNamed.receipts[0].stage, 'dispatched');
  assert.equal(followNamed.receipts[0].fromNodeId, airNodeId);
  assert.equal(followNamed.receipts[0].executionReceipt?.mailboxId, 'worktree:air-wt');

  // Question anchored solely by hasLocalThread (no replyToId, no targetMailbox) also passes guard and stays in worktree:air-wt
  const followQuestionLocalThread = await colleague.emitter.emit({
    networkId: 'net-a',
    kind: 'collab.question.v1',
    routing: { mode: 'unicast', targets: ['member:ben'] },
    subject: 'question on existing named thread',
    body: 'follow-up question anchored by hasLocalThread',
    payload: {},
    semantic: { type: 'question', threadId: airNamedThread.messageId },
  });
  assert.equal(followQuestionLocalThread.receipts[0].stage, 'dispatched');
  assert.equal(followQuestionLocalThread.receipts[0].fromNodeId, airNodeId);
  assert.equal(followQuestionLocalThread.receipts[0].executionReceipt?.mailboxId, 'worktree:air-wt');

  // 6. Conflict state (both Mini and a second remote default, or Air + Mini both default) disables guard
  const extraKeys = generateNodeKeyPair();
  const extraDefaultCard = makeSignedCard(
    'ben',
    'ben-studio',
    { networkId: 'net-a', defaultForMember: true },
    extraKeys,
  );
  air.kernel.ctx.emit('transport/inbound', {
    networkId: 'net-a',
    senderNodeId: extraDefaultCard.nodeId,
    mode: 'broadcast',
    subTopic: 'peer.card',
    payload: { type: 'peer.card', card: extraDefaultCard },
  });
  assert.equal(air.node.resolveRemoteDefaultMemberForInbound(makeInbound()), undefined);
  assert.deepEqual(await air.gate.evaluate(makeInbound()), { status: 'allow' });

  // 7. Standalone createGatePlugin without node service allows without throwing
  const standaloneKernel = new Kernel([{ plugin: createGatePlugin({ mode: 'open' }) }]);
  await standaloneKernel.start();
  t.after(() => standaloneKernel.stop());
  assert.deepEqual(await standaloneKernel.ctx.services.gate.evaluate(makeInbound()), { status: 'allow' });
});
