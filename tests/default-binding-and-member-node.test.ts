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
  buildAgentBindingPreset,
  createNodePlugin,
  createRouterPlugin,
  createTeamRegistryRouterPlugin,
  createTransportPlugin,
  generateNodeKeyPair,
  isAmbiguousDefaultMemberNodeError,
  probeDealerSetup,
  runDealerCli,
  signNodeCard,
  validateConfig,
  validateTopicBindings,
} from '../packages/index.ts';
import type {
  CommandRunner,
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

  // Control frames (reply, question, settle) on an unbound topic go straight to inbox -> default, never stream:inbox
  for (const [kind, semantic] of [
    ['claim.feedback.v1', { type: 'settle' as const, threadId: 'fb-thread-1', outcome: 'succeeded' as const }],
    ['claim.feedback.v1', { type: 'reply' as const, threadId: 'fb-thread-2', targetMailbox: 'default' }],
    ['collab.question.v1', { type: 'question' as const, threadId: 'q-thread-1' }],
  ] as const) {
    assert.equal(runtime.resolveExecutorName({ kind, semantic }), 'inbox');
    const emitted = await runtime.emitter.emit({
      networkId: 'local',
      kind,
      routing: { mode: 'unicast', targets: ['member:ben'] },
      subject: kind,
      body: 'control frame',
      payload: {},
      semantic,
    });
    assert.equal(emitted.receipts[0].executionReceipt?.executor, 'inbox');
    assert.equal(emitted.receipts[0].executionReceipt?.mailboxId, 'default');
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
  assert.equal(runtime.mailbox.list({ mailboxId: 'stream:inbox' }).totalCount, 3);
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
