import { createTestWakeupDrivers } from './helpers/wakeup-drivers.ts';
import { createFakeCodexAppServer } from './helpers/fake-codex-app-server.ts';
import test from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync, statSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  DealerNodeRuntime, MailboxStore, LarkMailboxNotifier, WakeupRedriveService, createLarkMirrorPlugin,
  signEnvelope, generateNodeKeyPair, verifyEnvelope, runDealerCli,
  ensureOrcaWorkspace, checkOrcaWorkspaceIdle, resolveOrSpawnOrcaWorkspaceTerminal, defaultAntigravityLaunchCommand,
  validateTopicBindings, validateLarkNotify, initProjectScaffold, resolveAgentHostSessionLink,
  deliverAgentHostWakeTarget, runCommand,
} from '../packages/index.ts';
import type { MessageEnvelope, CommandRequest, CommandRunner } from '../packages/index.ts';
import { openStateLedgers } from '../packages/cli/ledgers.ts';
import { readLarkConsumedSequence } from '../packages/plugins-lark-notifier/index.ts';
import { readAgentHostDriverConfig } from '../packages/plugins-agent-host/index.ts';

function directory(t: TestContext): string {
  const path = mkdtempSync(join(tmpdir(), 'dealer-requests-'));
  t.after(() => rmSync(path, { recursive: true, force: true }));
  return path;
}
const key = generateNodeKeyPair();
function envelope(id: string, patch: Partial<MessageEnvelope> = {}): MessageEnvelope {
  return signEnvelope({
    id, traceId: id, networkId: 'local', from: { nodeId: key.nodeId, member: 'alice', nodeName: 'laptop' },
    routing: { mode: 'unicast' }, kind: 'request', priority: 'normal', subject: id, body: 'Details',
    payload: {}, attachments: [], createdAt: new Date().toISOString(), ...patch,
  }, key.privateKeyPem);
}
async function cli(runtime: DealerNodeRuntime, ...args: string[]) {
  const out: string[] = [];
  const err: string[] = [];
  assert.equal(await runDealerCli([...args, '--json'], { runtime, stdout: line => out.push(line), stderr: line => err.push(line) }), 0, err.join('\n'));
  return JSON.parse(out.join('\n'));
}
function argument(call: CommandRequest, flag: string): string {
  return call.args[call.args.indexOf(flag) + 1];
}

test('thread envelopes survive settlement and reload; summaries and sequence scans clone history', t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const first = envelope('root');
  const reply = envelope('reply', { semantic: { type: 'reply', threadId: 'root' } });
  const settled = envelope('settled', { semantic: { type: 'settle', threadId: 'root', outcome: 'succeeded' } });
  store.recordOutboundEnvelope(reply, [key.nodeId]);
  store.enqueue([first, reply, settled]);
  const reloaded = new MailboxStore(store.path);
  const records = reloaded.listThreadRecords('root');
  assert.deepEqual(records.filter(record => record.messageId === reply.id).map(record => record.direction).sort(), ['inbound', 'outbound']);
  for (const record of records) {
    assert.ok(verifyEnvelope(record.envelope!));
    assert.equal(record.envelope!.id, record.messageId);
    assert.equal(record.state, 'settled');
  }
  const summary = reloaded.listThreads({ kind: 'request', state: 'settled', limit: 1 })[0];
  assert.equal(summary.rootMessageId, 'root');
  assert.equal(summary.hopCount, 4);
  summary.rootEnvelope!.body = 'mutated';
  assert.equal(reloaded.listThreads()[0].rootEnvelope!.body, 'Details');
  const items = reloaded.listItemsAfterSequence(0);
  assert.deepEqual(items.map(item => item.sequence), [1, 2]);
  assert.throws(() => reloaded.listThreads({ state: 'bad' as 'open' }));
  assert.throws(() => reloaded.listItemsAfterSequence(-2));
  const legacyPath = join(root, 'legacy-mailbox.json');
  writeFileSync(legacyPath, JSON.stringify({
    schema: 'the-dealer-mailbox/v2', sequence: 3, items: reloaded.listItemsAfterSequence(-1),
    threads: Object.fromEntries(records.map(record => [
      `${record.direction}:${record.messageId}`, { ...record, envelope: undefined },
    ])),
  }));
  const migrated = new MailboxStore(legacyPath);
  t.after(() => { store.close(); reloaded.close(); migrated.close(); });
  assert.equal(migrated.listThreads()[0].rootEnvelope, undefined);
});

test('topic binding routes signed messages and control frames consistently with CLI threads', async t => {
  const root = directory(t);
  const runtime = await new DealerNodeRuntime({ stateDir: root, member: 'alice', profile: 'personal-dev',
    patch: { gateMode: 'open', topicBindings: { request: { executor: 'orca-wave', streamKey: 'requests', workspacePath: '/fixed', terminalHandle: 'term_fixed', coalesceMs: 60000 } } },
    wakeupIdleCheck: async () => ({ idle: false }),
  }).start();
  t.after(() => runtime.stop());
  assert.equal(runtime.mailbox.getWakeTarget('stream:requests')?.driverConfig?.workspacePath, '/fixed');
  assert.equal(runtime.resolveExecutorName({ kind: 'request', semantic: { targetMailbox: 'stream:requests' } }), 'orca-wave');
  await cli(runtime, 'send', '--network', 'local', '--to', `member:alice`, '--topic', 'request', '--body', 'first', '--thread', 'thread-main', '--target-mailbox', 'stream:requests');
  for (const type of ['question', 'reply', 'settle'] as const) {
    await runtime.emitter.emit({ networkId: 'local', routing: { mode: 'unicast', targets: ['member:alice'] }, kind: 'request', subject: type, body: type, payload: {},
      semantic: { type, threadId: 'thread-main', targetMailbox: 'default', ...(type === 'settle' ? { outcome: 'succeeded' as const } : {}) } });
  }
  const items = runtime.mailbox.listItemsAfterSequence(-1);
  assert.equal(items.length, 4);
  for (const item of items) {
    assert.equal(item.mailboxId, 'stream:requests');
    assert.ok(verifyEnvelope(item.signedEnvelope!));
    assert.deepEqual(item.envelope.payload.localAttachments, []);
    assert.equal(item.envelope.semantic?.replyMailbox, 'stream:requests');
    assert.equal(item.envelope.payload.executor, undefined);
  }
  const shown = await cli(runtime, 'thread', 'show', 'thread-main');
  assert.equal(shown.records.length, 8);
  assert.ok(shown.records.every((record: any) => record.envelope && record.localMailbox === 'stream:requests'));
  const listed = await cli(runtime, 'thread', 'list', '--topic', 'request', '--state', 'settled', '--limit', '1');
  assert.equal(listed[0].threadId, 'thread-main');
  await runtime.emitter.emit({ networkId: 'local', routing: { mode: 'unicast', targets: ['member:alice'] }, kind: 'request', subject: 'explicit', body: 'explicit', payload: {}, semantic: { type: 'reply', targetMailbox: 'chosen', replyMailbox: 'caller' } });
  const explicit = runtime.mailbox.listItemsAfterSequence(3)[0];
  assert.equal(explicit.mailboxId, 'chosen');
  assert.equal(explicit.envelope.semantic?.replyMailbox, 'caller');
});

test('linked bindings override defaults, validate conflicts and refresh on unlink', async t => {
  const root = directory(t);
  const runtime = await new DealerNodeRuntime({ stateDir: join(root, 'state'), profile: 'personal-dev', patch: { topicBindings: { request: { executor: 'inbox' } } } }).start();
  t.after(() => runtime.stop());
  const project = join(root, 'project');
  initProjectScaffold(project, { projectId: 'example', defaultNetworkId: 'local' });
  const patch = join(root, 'patch.json');
  writeFileSync(patch, JSON.stringify({ topicBindings: { request: { executor: 'orca-wave', streamKey: 'linked', workspacePath: '/fixed', autoCreateWorkspace: true } } }));
  await runtime.linkProject(project, patch);
  assert.equal(runtime.resolveExecutorName({ kind: 'request' }), 'orca-wave');
  assert.equal(runtime.mailbox.getWakeTarget('stream:linked')?.driverConfig?.repoRoot, project);
  const updated = JSON.parse(readFileSync(patch, 'utf8'));
  updated.topicBindings.request.coalesceMs = 5000;
  writeFileSync(patch, JSON.stringify(updated));
  await runtime.linkProject(project, patch);
  assert.equal(runtime.mailbox.getWakeTarget('stream:linked')?.coalesceMs, 5000);
  delete updated.topicBindings.request.coalesceMs;
  writeFileSync(patch, JSON.stringify(updated));
  await runtime.linkProject(project, patch);
  assert.equal(runtime.mailbox.getWakeTarget('stream:linked')?.coalesceMs, 0);
  const other = join(root, 'other');
  initProjectScaffold(other, { projectId: 'other', defaultNetworkId: 'local' });
  await assert.rejects(runtime.linkProject(other, patch), /Conflicting topicBindings/);
  await runtime.unlinkProject('example');
  assert.equal(runtime.resolveExecutorName({ kind: 'request' }), 'inbox');
  assert.throws(() => validateTopicBindings({ request: { executor: 'unknown' } }, ['inbox']));
  assert.throws(() => validateTopicBindings({ request: { executor: 'inbox', autoCreateWorkspace: 'yes' } }, ['inbox']));
  assert.throws(() => validateLarkNotify({ enabled: true, target: { chatId: 'a', userId: 'b' } }));
  assert.throws(() => validateLarkNotify({ enabled: true, includeKinds: [3] }));
  for (const option of ['notifyGateApprovals', 'mirrorOutboundThreads', 'notifyWakeFences']) {
    assert.throws(() => validateLarkNotify({ enabled: true, [option]: 'yes' }));
    assert.doesNotThrow(() => validateLarkNotify({ enabled: true, [option]: false }));
  }
  assert.throws(() => validateLarkNotify({ enabled: true, wakeFenceGraceMs: -1 }));
  assert.throws(() => validateLarkNotify({ enabled: true, wakeFenceGraceMs: 1.5 }));
  assert.throws(() => validateLarkNotify({ enabled: true, wakeFenceGraceMs: '100' }));
  assert.doesNotThrow(() => validateLarkNotify({ enabled: true, wakeFenceGraceMs: 0 }));
  assert.doesNotThrow(() => validateLarkNotify({ enabled: true, wakeFenceGraceMs: 60_000 }));
});

test('fixed workspaces bootstrap once and orphaned terminals neither block nor win resolution', async t => {
  const root = directory(t);
  const path = join(root, 'fixed');
  const calls: CommandRequest[] = [];
  let created = false;
  let orphanConnected = false;
  let orphanPreview = "";
  let orphanIdentity: string | undefined;
  let onlyOrphan = false;
  let agentCount = 1;
  const runner: CommandRunner = async call => {
    calls.push(call);
    if (call.args[0] === 'worktree' && call.args[1] === 'list') return { stdout: JSON.stringify({ ok: true, result: { worktrees: created ? [{ path }] : [] } }) };
    if (call.args[0] === 'worktree' && call.args[1] === 'create') {
      created = true;
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path } } }) };
    }
    if (call.args[1] === 'ps') return { stdout: JSON.stringify({ ok: true, result: { worktrees: [{ path, worktreeId: 'fixed', agents: Array.from({ length: agentCount }, () => ({ state: 'done' })), unverifiableTerminalCount: 0 }] } }) };
    if (call.args[0] === 'terminal' && call.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { handle: 'spawned' } }) };
    }
    const terminals = [{ handle: 'orphan', orphaned: true, connected: orphanConnected, writable: orphanConnected, preview: orphanPreview, ...(orphanIdentity ? { agentIdentity: orphanIdentity } : {}), lastOutputAt: 100 }];
    if (!onlyOrphan) terminals.push({ handle: 'live', connected: true, writable: true, agentIdentity: 'antigravity', preview: '>', lastOutputAt: 1 });
    return { stdout: JSON.stringify({ ok: true, result: { terminals } }) };
  };
  const settings = join(root, 'settings.json');
  assert.deepEqual(await ensureOrcaWorkspace(runner, 'orca', { workspacePath: path, repoRoot: root, agySettingsPath: settings }), { workspacePath: path, created: true });
  assert.ok(calls[1].args.includes('--no-parent'));
  assert.deepEqual(JSON.parse(readFileSync(settings, 'utf8')).trustedWorkspaces, [path]);
  assert.equal((await ensureOrcaWorkspace(runner, 'orca', { workspacePath: path })).created, false);
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', path)).idle, true);
  assert.deepEqual(await resolveOrSpawnOrcaWorkspaceTerminal(runner, 'orca', path), { handle: 'live', spawned: false });
  agentCount = 2;
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', path)).idle, false);
  orphanConnected = true;
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', path)).idle, true);
  orphanPreview = '> draft text';
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', path)).idle, true, 'draft text never blocks lifecycle quiescence');
  orphanPreview = '';
  assert.deepEqual(await resolveOrSpawnOrcaWorkspaceTerminal(runner, 'orca', path), { handle: 'live', spawned: false });
  onlyOrphan = true;
  orphanIdentity = 'antigravity';
  assert.deepEqual(await resolveOrSpawnOrcaWorkspaceTerminal(runner, 'orca', path), { handle: 'orphan', spawned: false });
  orphanIdentity = undefined;
  assert.deepEqual(await resolveOrSpawnOrcaWorkspaceTerminal(runner, 'orca', path), { handle: 'spawned', spawned: true });
  const missing: CommandRunner = async () => ({ stdout: JSON.stringify({ ok: true, result: { worktrees: [] } }) });
  await assert.rejects(ensureOrcaWorkspace(missing, 'orca', { workspacePath: path }), /repoRoot/);
});

test('mock Orca runner never mutates default Antigravity settings during workspace ensure', async t => {
  const root = directory(t);
  const path = join(root, 'mock-workspace');
  const settings = join(homedir(), '.gemini/antigravity-cli/settings.json');
  const before = existsSync(settings) ? readFileSync(settings) : undefined;
  const runner: CommandRunner = async call => {
    if (call.args[0] === 'worktree' && call.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path } } }) };
    }
    return { stdout: JSON.stringify({ ok: true, result: { worktrees: [] } }) };
  };
  assert.deepEqual(await ensureOrcaWorkspace(runner, 'orca', { workspacePath: path, repoRoot: root }), { workspacePath: path, created: true });
  if (before) assert.deepEqual(readFileSync(settings), before);
});

test('default Antigravity launcher invokes native agy and never the retired Magpie wrapper', () => {
  // Antigravity accounts are owned by Orca's native account pool and `agy-switch`; the retired
  // Magpie wrapper remains installed for Claude Code and Codex routing but must never wrap `agy`.
  // Failure means Dealer re-coupled Antigravity launches to an external wrapper binary instead of
  // launching native `agy` directly.
  assert.equal(defaultAntigravityLaunchCommand(), 'agy --dangerously-skip-permissions');
});

test('spawned terminals with custom command launch and deliver a prefixed pointer via queued orchestration send', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  let spawned = false;
  let sendReady = false;
  const customCmd = 'agy --model custom';
  const runner: CommandRunner = async call => {
    calls.push(call);
    if (call.args[1] === 'list') return { stdout: JSON.stringify({ ok: true, result: { terminals: spawned ? [{ handle: 'new', connected: true, writable: true }] : [] } }) };
    if (call.args[0] === 'terminal' && call.args[1] === 'create') {
      assert.deepEqual(call.args, ['terminal', 'create', '--worktree', `path:${call.cwd}`, '--command', customCmd, '--json']);
      spawned = true;
      return { stdout: JSON.stringify({ ok: true, result: { handle: 'new' } }) };
    }
    if (call.args[0] === 'orchestration' && call.args[1] === 'send') {
      if (!sendReady) {
        return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: { code: 'terminal_not_found', data: { effectsApplied: false } } }) };
      }
      return { stdout: JSON.stringify({ ok: true, result: { messageId: 'msg-custom-1' } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 60000,
    drivers: createTestWakeupDrivers({
      commandRunner: runner,
      idleCheck: async () => ({ idle: true }),
    }),
  });
  t.after(() => service.stop());
  store.enqueue([envelope('spawn')], {
    mailboxId: 'stream:fixed',
    wakeTarget: {
      driver: 'orca-terminal',
      wakeupPrefix: 'Read guide\nthen handle',
      driverConfig: { workspacePath: '/fixed', interactiveCommand: customCmd },
    },
  });
  const first = await service.flushMailbox('stream:fixed');
  assert.equal(first.woke, false);
  assert.match(first.reason!, /terminal_not_found/);
  assert.notEqual(store.getWakeTarget('stream:fixed')?.deliveryInDoubt, true);
  sendReady = true;
  await service.flushMailbox('stream:fixed', { force: true });
  const sends = calls.filter(call => call.args[0] === 'orchestration' && call.args[1] === 'send');
  const send = sends.at(-1)!;
  assert.match(argument(send, '--body'), /^Read guide then handle You have/);
  assert.equal(argument(send, '--body').includes('\n'), false);
});

test('Lark auth, personalized markdown, root threading, deleted root fallback and restart cursor', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  let deleted = false;
  const runner: CommandRunner = async call => {
    calls.push(call);
    if (call.args.includes('status')) return { stdout: JSON.stringify({ identities: { user: { openId: 'user' }, bot: { available: true } } }) };
    if (deleted && call.args.includes('+messages-reply')) {
      deleted = false;
      throw new Error('root message deleted');
    }
    return { stdout: JSON.stringify({ data: { message_id: `msg-${calls.length}` } }), stderr: '[lark-cli] [WARN] warning' };
  };
  const options = { store, stateDir: root, config: { enabled: true, profile: 'work' }, localNodeId: 'local', localMember: 'bob', commandRunner: runner };
  const notifier = new LarkMailboxNotifier(options);
  notifier.start();
  store.enqueue([envelope('root', { payload: { notification: { markdown: 'fallback', recipientMarkdown: { bob: 'Personal message' } } } })]);
  await notifier.flush();
  const send = calls.find(call => call.args.includes('+messages-send'))!;
  assert.equal(argument(send, '--markdown'), 'Personal message');
  assert.equal(argument(send, '--as'), 'bot');
  assert.equal(argument(send, '--user-id'), 'user');
  assert.equal(argument(send, '--idempotency-key').length, 44);
  store.enqueue([envelope('reply', { semantic: { type: 'reply', threadId: 'root' } })]);
  await notifier.flush();
  assert.ok(calls.at(-1)!.args.includes('--reply-in-thread'));
  assert.equal(argument(calls.at(-1)!, '--markdown'), '**[reply] alice**\n\nDetails');
  deleted = true;
  store.enqueue([envelope('next', { semantic: { type: 'question', threadId: 'root' } })]);
  await notifier.flush();
  assert.ok(calls.at(-1)!.args.includes('+messages-send'));
  assert.match(argument(calls.at(-1)!, '--idempotency-key'), /^dlr-r-/);
  assert.equal(argument(calls.at(-1)!, '--markdown'), '**[request] next**\n- Type: `question`\n- From: `alice` (`laptop`)\n- Mailbox: `default` | Priority: `normal`\n- Thread: `root`\n\nDetails');
  await notifier.stop();
  const before = calls.length;
  const restarted = new LarkMailboxNotifier(options);
  restarted.start();
  await restarted.flush();
  assert.equal(calls.length, before);
  await restarted.stop();
  assert.equal(statSync(join(root, 'lark-notify.json')).mode & 0o777, 0o600);
});

test('Lark filtering advances cursor and failed delivery fences later items until retry', async t => {
  const root = directory(t);
  const config = { enabled: true, target: { chatId: 'chat' }, excludeKinds: ['excluded'], retryBaseMs: 60000,
    statePath: join(root, 'mirror-cursor.json') };
  const { mailbox: store } = openStateLedgers(root, undefined, () => config);
  const calls: CommandRequest[] = [];
  let fail = true;
  let errors = 0;
  const runner: CommandRunner = async call => {
    calls.push(call);
    if (fail) throw new Error('network unavailable');
    return { stdout: '{"message_id":"delivered"}' };
  };
  store.enqueue([envelope('excluded', { kind: 'excluded' }), envelope('first'), envelope('second')]);
  const options = { store, stateDir: root, localNodeId: 'local', localMember: 'bob', commandRunner: runner,
    config, onError: () => { errors++; } };
  const notifier = new LarkMailboxNotifier(options);
  notifier.start();
  await notifier.flush();
  assert.equal(errors, 1);
  assert.equal(calls.length, 1);
  assert.equal(JSON.parse(readFileSync(config.statePath, 'utf8')).cursorSequence, 0);
  const idempotency = argument(calls[0], '--idempotency-key');
  await notifier.stop();
  const { mailbox: offline } = openStateLedgers(root, undefined, () => config);
  offline.enqueue(Array.from({ length: 201 }, (_, index) => envelope('later-' + index, { kind: 'excluded' })));
  const lease = offline.check();
  offline.ack(lease.deliveryId!);
  assert.ok(offline.list({ includeAcked: true }).items.some(item => item.id === 'first'));

  fail = false;
  const restarted = new LarkMailboxNotifier({ ...options, store: offline });
  restarted.start();
  await restarted.flush();
  assert.equal(argument(calls[1], '--idempotency-key'), idempotency);
  assert.equal(calls.length, 3);
  assert.equal(JSON.parse(readFileSync(config.statePath, 'utf8')).cursorSequence, 203);
  offline.enqueue([envelope('next-batch', { kind: 'excluded' })]);
  await restarted.flush();
  offline.ack(offline.check().deliveryId!);
  assert.equal(offline.list({ includeAcked: true }).ackedCount, 200);
  await restarted.stop();
});

test('runtime notifier follows linked topic bindings and broadcast preserves explicit thread ids', async t => {
  const root = directory(t);
  const calls: CommandRequest[] = [];
  const runtime = await new DealerNodeRuntime({ stateDir: join(root, 'state'), member: 'alice', profile: 'personal-dev',
    commandRunner: async call => {
      calls.push(call);
      return { stdout: '{"message_id":"notified"}' };
    },
    patch: { gateMode: 'open', larkNotify: { enabled: true, target: { userId: 'bob' } } }, wakeupIdleCheck: async () => ({ idle: false }),
  }).start();
  t.after(() => runtime.stop());
  const project = join(root, 'project');
  initProjectScaffold(project, { projectId: 'p', defaultNetworkId: 'local' });
  const patch = join(root, 'binding.json');
  writeFileSync(patch, JSON.stringify({ topicBindings: { request: { executor: 'orca-wave', streamKey: 'personal', runId: 'run_personal' } } }));
  await runtime.linkProject(project, patch);
  assert.equal(runtime.mailbox.getWakeTarget('stream:personal')?.driver, 'orca-run');
  await cli(runtime, 'send', '--to', 'member:alice', '--network', 'local', '--topic', 'request', '--body', 'broadcast', '--thread', 'broadcast-thread');
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 1);
  assert.match(argument(calls[0], '--markdown'), /broadcast-thread/);
  await runtime.transport.mountNetwork({ networkId: 'local', passphrase: 'test-secret' });
  await cli(runtime, 'broadcast', '--network', 'local', '--topic', 'request', '--body', 'broadcast', '--thread', 'actual-broadcast');
  assert.equal(runtime.mailbox.listThreadRecords('actual-broadcast')[0].envelope?.semantic?.threadId, 'actual-broadcast');
  await runtime.unlinkProject('p');
  runtime.mailbox.enqueue([envelope('after-unlink')], { mailboxId: 'stream:personal' });
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 1);
  const notifier = runtime.larkNotifier!;
  assert.equal(runtime.kernel.getService('larkNotifier'), notifier);
  await runtime.kernel.applyPatch([{ name: 'lark-mirror', enabled: false }]);
  assert.equal(runtime.larkNotifier, undefined);
  runtime.mailbox.enqueue([envelope('after-plugin-stop')]);
  await notifier.flush();
  assert.equal(calls.length, 1, 'kernel unload stops the mailbox subscription');
});

test('control frames cannot override inbox using an explicit spawn executor', async t => {
  const root = directory(t);
  const runtime = await new DealerNodeRuntime({ stateDir: root, member: 'alice', profile: 'personal-dev',
    patch: { gateMode: 'open', topicBindings: { request: { executor: 'orca-wave', streamKey: 'fixed' } } }, wakeupIdleCheck: async () => ({ idle: false }),
    commandRunner: async () => { throw new Error('No external execution allowed'); },
  }).start();
  t.after(() => runtime.stop());
  await runtime.emitter.emit({ networkId: 'local', routing: { mode: 'unicast', targets: ['member:alice'] }, kind: 'request', subject: 'Question', body: 'Help',
    payload: { executor: 'orca-spawn' }, semantic: { type: 'question', targetMailbox: 'default' } });
  assert.equal(runtime.mailbox.listItemsAfterSequence(-1)[0].mailboxId, 'stream:fixed');
  const item = runtime.mailbox.listItemsAfterSequence(-1)[0];
  assert.ok(verifyEnvelope(item.signedEnvelope!));
  assert.deepEqual(item.envelope.payload.localAttachments, []);
});

test('native bootstrap stores canonical path, launches natively without --prompt, and delivers directly via queued orchestration send', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const path = join(root, 'canonical');
  const calls: CommandRequest[] = [];
  let spawned = false;
  let ready = false;
  const runner: CommandRunner = async call => {
    calls.push(call);
    if (call.args[0] === 'worktree' && call.args[1] === 'list') return { stdout: JSON.stringify({ ok: true, result: { worktrees: [] } }) };
    if (call.args[0] === 'worktree' && call.args[1] === 'create') return { stdout: JSON.stringify({ ok: true, result: { path } }) };
    if (call.args[1] === 'ps') return { stdout: JSON.stringify({ ok: true, result: { worktrees: [{ path, worktreeId: 'fixed', agents: [], unverifiableTerminalCount: 0 }] } }) };
    if (call.args[1] === 'list') return { stdout: JSON.stringify({ ok: true, result: { terminals: spawned ? [{ handle: 'term', connected: true, writable: true }] : [] } }) };
    if (call.args[0] === 'agent' && call.args[1] === 'launch') {
      spawned = true;
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            outcome: { kind: 'terminal', handle: 'term' },
          },
        }),
      };
    }
    if (call.args[0] === 'orchestration' && call.args[1] === 'send') {
      if (!ready) {
        return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: { code: 'not_ready', data: { effectsApplied: false } } }) };
      }
      return { stdout: JSON.stringify({ ok: true, result: { messageId: 'msg-newborn' } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({ store, flushIntervalMs: 60000, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  store.enqueue([envelope('newborn')], {
    wakeTarget: {
      driver: 'orca-terminal',
      driverConfig: { workspacePath: join(root, 'desired'), repoRoot: root, autoCreateWorkspace: true },
    },
  });
  const first = await service.flushMailbox('default');
  assert.equal(first.woke, false);
  assert.equal(store.getWakeTarget('default')?.driverConfig?.workspacePath, path);
  assert.equal(store.getWakeTarget('default')?.driverConfig?.terminalHandle, 'term');
  assert.notEqual(store.getWakeTarget('default')?.deliveryInDoubt, true);
  const launch = calls.find(call => call.args[0] === 'agent' && call.args[1] === 'launch')!;
  assert.ok(launch);
  assert.equal(argument(launch, '--agent'), 'antigravity');
  assert.equal(argument(launch, '--surface'), 'terminal');
  assert.equal(launch.args.includes('--prompt'), false);
  assert.equal(calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'create'), false);
  assert.equal(calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'wait'), false);

  ready = true;
  const second = await service.flushMailbox('default', { force: true });
  assert.equal(second.woke, true, second.reason);
  assert.equal(calls.filter(call => call.args[0] === 'agent' && call.args[1] === 'launch').length, 1);
  const sends = calls.filter(call => call.args[0] === 'orchestration' && call.args[1] === 'send');
  assert.equal(sends.length, 2);
  assert.equal(argument(sends[1], '--from'), 'dealer');
  assert.equal(argument(sends[1], '--to'), 'term');
  assert.equal(argument(sends[1], '--delivery'), 'queue');
  assert.match(argument(sends[1], '--body'), /You have 1 Dealer message\(s\) in default/);
});

test('Lark filtering honors explicit empty mailboxes, kinds, self and notification overrides', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  store.enqueue([envelope('self'), envelope('skip-kind', { kind: 'other' })]);
  store.enqueue([envelope('private')], { mailboxId: 'private' });
  store.enqueue([envelope('allowed', { from: { nodeId: 'peer', member: 'peer', nodeName: 'other' }, payload: { notification: { markdown: 'Shared override' } } })], { mailboxId: 'bound' });
  const calls: CommandRequest[] = [];
  const notifier = new LarkMailboxNotifier({ store, stateDir: root, defaultBoundMailboxes: ['bound'], localNodeId: key.nodeId, localMember: 'bob',
    config: { enabled: true, skipSelfMessages: true, includeKinds: ['request'], excludeMailboxes: ['private'] }, commandRunner: async call => {
      calls.push(call);
      return { stdout: call.args.includes('status') ? '{"identities":{"user":{"openId":"user"},"bot":{"available":false}}}' : '{"result":{"message_id":"root"}}' };
    },
  });
  notifier.start();
  await notifier.flush();
  assert.equal(calls.length, 2);
  assert.equal(argument(calls[1], '--as'), 'user');
  assert.equal(argument(calls[1], '--markdown'), 'Shared override');
  await notifier.stop();
  const none = new LarkMailboxNotifier({ store, stateDir: join(root, 'none'), localNodeId: 'local', localMember: 'bob', config: { enabled: true, mailboxes: [] },
    commandRunner: async () => { throw new Error('Must be filtered'); },
  });
  none.start();
  await none.flush();
  await none.stop();
  assert.equal(JSON.parse(readFileSync(join(root, 'none/lark-notify.json'), 'utf8')).cursorSequence, 3);
});

test('Lark retry timer preserves idempotency and stops without advancing a failed cursor', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  store.enqueue([envelope('retry')]);
  const keys: string[] = [];
  let resolveDelivered!: () => void;
  const delivered = new Promise<void>(resolve => { resolveDelivered = resolve; });
  const notifier = new LarkMailboxNotifier({ store, stateDir: root, localNodeId: 'local', localMember: 'bob', config: { enabled: true, target: { chatId: 'chat' }, retryBaseMs: 5 },
    commandRunner: async call => {
      keys.push(argument(call, '--idempotency-key'));
      if (keys.length === 1) throw new Error('network unavailable');
      resolveDelivered();
      return { stdout: '{"data":{"messageId":"retry-ok"}}' };
    },
  });
  t.after(() => notifier.stop());
  notifier.start();
  let timer: ReturnType<typeof setTimeout>;
  await Promise.race([delivered, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('Retry never arrived')), 2000); })]);
  clearTimeout(timer!);
  await notifier.flush();
  assert.equal(keys.length, 2);
  assert.equal(keys[0], keys[1]);
  assert.equal(JSON.parse(readFileSync(join(root, 'lark-notify.json'), 'utf8')).cursorSequence, 0);
});

for (const type of ['question', 'reply', 'settle'] as const) {
  test(`Lark ${type} without a prior local root retains full thread context`, async t => {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    store.enqueue([envelope(`first-${type}`, { semantic: {
      type, threadId: 'outbound-thread', ...(type === 'settle' ? { outcome: 'succeeded' as const } : {}),
    } })]);
    const calls: CommandRequest[] = [];
    const notifier = new LarkMailboxNotifier({
      store, stateDir: root, localNodeId: 'local', localMember: 'bob',
      config: { enabled: true, target: { chatId: 'chat' } },
      commandRunner: async call => {
        calls.push(call);
        return { stdout: '{"message_id":"new-root"}' };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    await notifier.flush();
    assert.equal(calls.length, 1);
    assert.ok(calls[0].args.includes('+messages-send'));
    assert.equal(argument(calls[0], '--markdown'),
      `**[request] first-${type}**\n- Type: \`${type}\`\n- From: \`alice\` (\`laptop\`)\n- Mailbox: \`default\` | Priority: \`normal\`\n- Thread: \`outbound-thread\`\n\nDetails`);
  });
}

test('bare-shell bootstrap defers wakeup pointer until the next tick and then delivers via queued orchestration send', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  let detected = false;
  const runner: CommandRunner = async call => {
    calls.push(call);
    if (call.args[1] === 'ps') return { stdout: JSON.stringify({ ok: true, result: { worktrees: [{
      path: root, worktreeId: 'fixed', agents: detected ? [{ state: 'done' }] : [], unverifiableTerminalCount: 0,
    }] } }) };
    if (call.args[1] === 'list') return { stdout: JSON.stringify({ ok: true, result: { terminals: [{
      handle: 'shell-1', connected: true, writable: true, preview: detected ? '>' : 'user@mac %',
      ...(detected ? { agentIdentity: 'antigravity' } : {}),
    }] } }) };
    if (call.args[0] === 'orchestration' && call.args[1] === 'send') {
      return { stdout: JSON.stringify({ ok: true, result: { messageId: 'msg-shell-1' } }) };
    }
    assert.equal(call.args[1], 'send');
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({ store, flushIntervalMs: 60000, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  store.enqueue([envelope('shell-bootstrap')], { wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath: root } } });
  const first = await service.flushMailbox('default');
  assert.equal(first.woke, false);
  assert.match(first.reason!, /Terminal spawned; waiting for agent startup before wakeup/);
  const termSends = calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'send');
  assert.equal(termSends.length, 1);
  assert.equal(argument(termSends[0], '--terminal'), 'shell-1');
  assert.equal(argument(termSends[0], '--text'), defaultAntigravityLaunchCommand());
  assert.equal(store.getWakeTarget('default')?.pendingWake, true);
  detected = true;
  const second = await service.flushMailbox('default', { force: true });
  assert.equal(second.woke, true);
  const orchSends = calls.filter(call => call.args[0] === 'orchestration' && call.args[1] === 'send');
  assert.equal(orchSends.length, 1);
  assert.equal(argument(orchSends[0], '--to'), 'shell-1');
  assert.match(argument(orchSends[0], '--body'), /^You have 1 Dealer message/);
});

test('temporary workspace bootstrap does not modify default Antigravity settings', async t => {
  const root = directory(t);
  const path = join(root, 'not-created-by-mock');
  const settings = join(homedir(), '.gemini/antigravity-cli/settings.json');
  const before = existsSync(settings) ? readFileSync(settings) : undefined;
  const runner: CommandRunner = async call => ({ stdout: JSON.stringify({ ok: true, result:
    call.args[1] === 'list' ? { worktrees: [] } : { path },
  }) });
  assert.equal((await ensureOrcaWorkspace(runner, 'orca', { workspacePath: path, repoRoot: root })).created, true);
  const after = existsSync(settings) ? readFileSync(settings) : undefined;
  assert.deepEqual(after, before);
});

test('lark-mirror turns gate knocks into roots and approval delivery into thread replies', async t => {
  const root = directory(t);
  const calls: CommandRequest[] = [];
  const runtime = await new DealerNodeRuntime({ stateDir: root, member: 'bob', profile: 'personal-dev',
    patch: { gateMode: 'approval_required', topicBindings: { request: { executor: 'inbox' } }, larkNotify: { enabled: true, target: { chatId: 'copilot' } } },
    commandRunner: async call => {
      calls.push(call);
      return { stdout: JSON.stringify({ message_id: `lark-${calls.length}` }) };
    },
  }).start();
  t.after(() => runtime.stop());
  const request = envelope('knock', { semantic: { type: 'message', threadId: 'approval-thread' } });
  const verdict = await runtime.gate.evaluate(request);
  assert.equal(verdict.status, 'pending_approval');
  if (verdict.status !== 'pending_approval') throw new Error('Expected pending approval');
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 1);
  assert.match(argument(calls[0], '--markdown'), /\[gate · pending_approval\]/);
  assert.ok(argument(calls[0], '--markdown').includes(`dealer gate approve ${verdict.approvalId} --trust-sender --json`));
  await runtime.gate.evaluate(request);
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 1, 'repeated gate evaluation emits no duplicate knock');
  await runtime.gate.approve(verdict.approvalId);
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 2);
  assert.equal(argument(calls[1], '--message-id'), 'lark-1');
  assert.ok(calls[1].args.includes('--reply-in-thread'));
  const state = JSON.parse(readFileSync(join(root, 'lark-notify.json'), 'utf8'));
  assert.ok(state.deliveredItems[`approval:${verdict.approvalId}`]);
  assert.equal(state.threadRoots['approval-thread'].messageId, 'lark-1');
});

test('lark-mirror mirrors outbound thread events and deduplicates local loopback arrivals', async t => {
  const root = directory(t);
  const calls: CommandRequest[] = [];
  const runtime = await new DealerNodeRuntime({ stateDir: root, member: 'bob', profile: 'personal-dev',
    patch: { gateMode: 'open', larkNotify: { enabled: true, target: { chatId: 'copilot' } } },
    commandRunner: async call => {
      calls.push(call);
      return { stdout: JSON.stringify({ message_id: `lark-${calls.length}` }) };
    },
  }).start();
  t.after(() => runtime.stop());
  runtime.mailbox.enqueue([envelope('remote-root')]);
  await runtime.larkNotifier!.flush();
  for (const type of ['reply', 'question', 'settle'] as const) {
    const outgoing = envelope(`out-${type}`, { from: { nodeId: runtime.transport.localNodeId, member: 'bob', nodeName: 'desktop' },
      semantic: { type, threadId: 'remote-root', ...(type === 'settle' ? { outcome: 'succeeded' as const } : {}) } });
    runtime.kernel.ctx.emit('emitter/sent', { envelope: outgoing, targetNodeIds: [key.nodeId], receipts: [] });
    await runtime.larkNotifier!.flush();
    assert.equal(argument(calls.at(-1)!, '--message-id'), 'lark-1');
    assert.equal(argument(calls.at(-1)!, '--markdown'), `**[${type} · outbound] bob**\n\nDetails`);
    runtime.kernel.ctx.emit('emitter/sent', { envelope: outgoing, targetNodeIds: [key.nodeId], receipts: [] });
    await runtime.larkNotifier!.flush();
  }
  assert.equal(calls.length, 4);
  await runtime.emitter.emit({ networkId: 'local', routing: { mode: 'unicast', targets: ['member:bob'] }, kind: 'request',
    subject: 'loopback', body: 'local reply', payload: {}, semantic: { type: 'reply', threadId: 'remote-root' } });
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 5, 'local mailbox delivery is mirrored exactly once');
  assert.equal(argument(calls[4], '--markdown'), '**[reply] bob**\n\nlocal reply');
  const unrooted = envelope('unrooted', { from: { nodeId: runtime.transport.localNodeId, member: 'bob', nodeName: 'desktop' } });
  runtime.kernel.ctx.emit('emitter/sent', { envelope: unrooted, targetNodeIds: [key.nodeId], receipts: [] });
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 5, 'outbound messages never create unsolicited roots');
});

test('smart Lark defaults omit compound and project background bindings but permit explicit opt-in', async t => {
  const root = directory(t);
  const calls: CommandRequest[] = [];
  const runtime = await new DealerNodeRuntime({ stateDir: join(root, 'state'), member: 'bob', profile: 'personal-dev',
    patch: { gateMode: 'open', larkNotify: { enabled: true, target: { chatId: 'copilot' } } },
    commandRunner: async call => { calls.push(call); return { stdout: '{"message_id":"root"}' }; },
  }).start();
  t.after(() => runtime.stop());
  const project = join(root, 'project');
  const manifest = initProjectScaffold(project, { projectId: 'background', defaultNetworkId: 'local' });
  writeFileSync(join(project, '.dealer/project.json'), JSON.stringify({ ...manifest, topics: {
    wave: { description: 'Background wave', defaultExecutor: 'orca-wave' },
    spawn: { description: 'Background spawn', defaultExecutor: 'orca-spawn' },
    pty: { description: 'Background PTY', defaultExecutor: 'agent-pty' },
    inbox: { description: 'Inbox', defaultExecutor: 'inbox' },
  } }));
  const patch = join(root, 'binding.json');
  const bindings = Object.fromEntries(['wave:stream', 'wave', 'spawn', 'pty', 'inbox', 'request'].map(kind =>
    [kind, { executor: 'inbox', mailboxId: `bound-${kind.replace(':', '-')}` }]));
  writeFileSync(patch, JSON.stringify({ topicBindings: bindings }));
  await runtime.linkProject(project, patch);
  for (const kind of Object.keys(bindings)) runtime.mailbox.enqueue([envelope(`default-${kind}`, { kind })], { mailboxId: bindings[kind].mailboxId });
  runtime.mailbox.enqueue([envelope('dynamic-background', { kind: 'wave' })], { mailboxId: 'worktree:background' });
  runtime.mailbox.enqueue([envelope('background-in-default', { kind: 'wave' })]);
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 2, 'only inbox and top-level request defaults notify');
  writeFileSync(patch, JSON.stringify({ topicBindings: Object.fromEntries(Object.entries(bindings).map(([kind, binding]) =>
    [kind, { ...binding, notifyLark: kind !== 'request' }])) }));
  await runtime.linkProject(project, patch);
  for (const kind of Object.keys(bindings)) runtime.mailbox.enqueue([envelope(`explicit-${kind}`, { kind })], { mailboxId: bindings[kind].mailboxId });
  runtime.mailbox.enqueue([envelope('dynamic-opted-in', { kind: 'wave' })], { mailboxId: 'worktree:background' });
  await runtime.larkNotifier!.flush();
  assert.equal(calls.length, 8, 'explicit true opts static and dynamic background mailboxes in; false opts request out');
});

test('Lark mirrors enabled bound topics and outbound thread replies in dynamic mailboxes', async t => {
  const calls: CommandRequest[] = [];
  const worktree = 'worktree:requests';
  const terminal = 'terminal:term_00000000-0000-4000-8000-000000000001';
  const runtime = await new DealerNodeRuntime({ stateDir: directory(t), member: 'bob', profile: 'personal-dev',
    patch: {
      gateMode: 'open',
      defaultExecutor: 'inbox',
      topicBindings: {
        'collab.request.v4': { executor: 'inbox', mailboxId: 'collaboration', notifyLark: true },
        'quiet': { executor: 'inbox', notifyLark: false },
        'wave:alerts': { executor: 'inbox', mailboxId: 'alerts' },
      },
      larkNotify: { enabled: true, target: { chatId: 'copilot' }, excludeMailboxes: ['default', 'worktree:excluded'] },
    },
    commandRunner: async call => {
      if (call.command === 'orca') return { stdout: '{"ok":true,"result":{"worktrees":[]}}' };
      calls.push(call);
      return { stdout: JSON.stringify({ message_id: `lark-${calls.length}` }) };
    },
    wakeupIdleCheck: async () => ({ idle: false }),
  }).start();
  t.after(() => runtime.stop());
  const dispatcher = runtime.kernel.ctx.services.dispatcher;
  const subjects: string[] = [];
  for (const [name, mailboxId] of [['worktree', worktree], ['terminal', terminal]]) {
    const threadId = `outbound-${name}`;
    await cli(runtime, 'send', '--network', 'local', '--to', 'member:bob', '--topic', 'request', '--body', 'first', '--thread', threadId, '--reply-mailbox', mailboxId);
    assert.equal(runtime.mailbox.resolveThreadLocalMailbox(threadId, 'local'), mailboxId);
    const reply = envelope(`unbound-${name}`, { semantic: { type: 'reply', threadId } });
    assert.equal((await dispatcher.dispatch(reply)).stage, 'dispatched');
    subjects.push(`**[request] ${reply.subject}**`);
    for (const [kind, mirror] of [['collab.request.v4', true], ['quiet', false], ['wave:alerts', false]] as const) {
      const id = `${kind}-${name}`;
      const message = envelope(id, { kind, semantic: { type: 'reply', threadId: id, targetMailbox: mailboxId } });
      assert.equal((await dispatcher.dispatch(message)).stage, 'dispatched');
      if (mirror) subjects.push(`**[${kind}] ${message.subject}**`);
    }
    const items = runtime.mailbox.listItemsAfterSequence(-1).filter(item => item.mailboxId === mailboxId);
    assert.deepEqual(items.map(item => item.id), [reply.id, `collab.request.v4-${name}`, `quiet-${name}`, `wave:alerts-${name}`]);
  }
  for (const [id, patch, mailboxId] of [
    ['excluded', { kind: 'collab.request.v4' }, 'worktree:excluded'],
    ['quiet-in-static', { kind: 'quiet' }, 'collaboration'],
    ['different-network', { networkId: 'other', semantic: { type: 'reply', threadId: 'outbound-worktree' } }, worktree],
  ] as const) {
    runtime.mailbox.enqueue([envelope(id, patch)], { mailboxId });
  }
  await runtime.larkNotifier!.flush();
  assert.deepEqual(calls.map(call => argument(call, '--markdown').split('\n')[0]), subjects);
});

test('inbox delivery and default-mode Lark filtering agree on the topic binding', async t => {
  const calls: CommandRequest[] = [];
  const runtime = await new DealerNodeRuntime({ stateDir: directory(t), member: 'bob', profile: 'personal-dev',
    patch: {
      gateMode: 'open',
      defaultExecutor: 'inbox',
      topicBindings: {
        review: { executor: 'inbox', notifyLark: false },
        'review:ignored': { executor: 'inbox', mailboxId: 'review-sink', notifyLark: false },
        'review:enabled': { executor: 'inbox', mailboxId: 'review-mirror', notifyLark: true },
      },
      larkNotify: { enabled: true, target: { chatId: 'copilot' } },
    },
    commandRunner: async call => { calls.push(call); return { stdout: '{"message_id":"root"}' }; },
  }).start();
  t.after(() => runtime.stop());
  const dispatcher = runtime.kernel.ctx.services.dispatcher;
  for (const message of [
    envelope('top-level', { kind: 'review', payload: { streamKey: '   ' } }),
    envelope('conflicting-stream', { kind: 'review:ignored', payload: { streamKey: 'enabled' } }),
    envelope('trimmed-stream', { kind: 'review', payload: { streamKey: ' enabled ' } }),
  ]) {
    assert.equal((await dispatcher.dispatch(message)).stage, 'dispatched');
  }
  await runtime.larkNotifier!.flush();
  assert.deepEqual(runtime.mailbox.listItemsAfterSequence(-1).map(item => item.mailboxId), ['default', 'review-sink', 'review-mirror']);
  assert.deepEqual(calls.map(call => argument(call, '--markdown').split('\n')[0]), ['**[review] trimmed-stream**']);
});

test('Orca wave stream addresses and Lark filtering use the same compound topic precedence', async t => {
  const calls: CommandRequest[] = [];
  const binding = { executor: 'orca-wave', workspacePath: '/reports', terminalHandle: 'term_reports', coalesceMs: 60_000 };
  const runtime = await new DealerNodeRuntime({ stateDir: directory(t), member: 'bob', profile: 'personal-dev',
    patch: {
      gateMode: 'open',
      topicBindings: { reports: { ...binding, streamKey: 'report' }, 'reports:quiet': binding },
      larkNotify: { enabled: true, target: { chatId: 'copilot' } },
    },
    commandRunner: async call => { calls.push(call); return { stdout: '{"message_id":"root"}' }; },
    wakeupIdleCheck: async () => ({ idle: false }),
  }).start();
  t.after(() => runtime.stop());
  const dispatcher = runtime.kernel.ctx.services.dispatcher;
  for (const [kind, mailboxId] of [['reports:quiet', 'stream:quiet'], ['reports', 'stream:report:2']]) {
    const message = envelope(kind, { kind, payload: { streamKey: ' report:2 ' } });
    const outgoing = await runtime.kernel.ctx.waterfall('emitter/prepare', message);
    assert.equal(outgoing.semantic?.replyMailbox, mailboxId);
    assert.equal((await dispatcher.dispatch(message)).stage, 'dispatched');
    assert.equal(runtime.mailbox.listItemsAfterSequence(-1).at(-1)?.mailboxId, mailboxId);
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)?.driverConfig?.workspacePath, '/reports');
  }
  await runtime.larkNotifier!.flush();
  assert.deepEqual(calls.map(call => argument(call, '--markdown').split('\n')[0]), ['**[reports] reports**']);
});

test('an unthreaded arrival in a private mailbox stays silent during Lark catch-up', async t => {
  const sending = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const calls: CommandRequest[] = [];
  const runtime = await new DealerNodeRuntime({ stateDir: directory(t), member: 'bob', profile: 'personal-dev',
    patch: { gateMode: 'open', defaultExecutor: 'inbox', larkNotify: { enabled: true, target: { chatId: 'copilot' } } },
    commandRunner: async call => {
      calls.push(call);
      sending.resolve();
      await release.promise;
      return { stdout: '{"message_id":"root"}' };
    },
  }).start();
  t.after(() => runtime.stop());
  try {
    runtime.mailbox.enqueue([envelope('public')]);
    await sending.promise;
    const message = envelope('private', { payload: { mailbox: 'private' } });
    const receipt = await runtime.kernel.ctx.services.dispatcher.dispatch(message);
    assert.equal(receipt.stage, 'dispatched');
    assert.equal(runtime.mailbox.listItemsAfterSequence(-1).at(-1)?.mailboxId, 'private');
  } finally {
    release.resolve();
  }
  await runtime.larkNotifier!.flush();
  assert.deepEqual(calls.map(call => argument(call, '--markdown').split('\n')[0]), ['**[request] public**']);
});

test('explicit Lark mailbox lists bypass default policy and honor exclusions', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  store.enqueue([envelope('default')]);
  store.enqueue([envelope('included')], { mailboxId: 'worktree:included' });
  store.enqueue([envelope('excluded')], { mailboxId: 'terminal:term_excluded' });
  for (const mailboxes of [[], ['worktree:included', 'terminal:term_excluded']]) {
    const calls: CommandRequest[] = [];
    let defaultChecks = 0;
    const notifier = new LarkMailboxNotifier({
      store, stateDir: join(root, String(mailboxes.length)), localNodeId: 'local', localMember: 'bob',
      config: { enabled: true, target: { chatId: 'copilot' }, mailboxes, excludeMailboxes: ['terminal:term_excluded'] },
      acceptsDefaultItem: () => { defaultChecks += 1; return false; },
      commandRunner: async call => { calls.push(call); return { stdout: '{"message_id":"root"}' }; },
    });
    notifier.start();
    await notifier.flush();
    await notifier.stop();
    assert.equal(defaultChecks, 0);
    assert.deepEqual(calls.map(call => argument(call, '--markdown').split('\n')[0]), mailboxes.length ? ['**[request] included**'] : []);
  }
});

test('lark-mirror seeds existing approvals and retries failed persistence with the same idempotency key', async t => {
  const root = directory(t);
  const runtime = await new DealerNodeRuntime({ stateDir: join(root, 'node'), member: 'bob', profile: 'personal-dev',
    patch: { gateMode: 'approval_required' },
  }).start();
  t.after(() => runtime.stop());
  const verdict = await runtime.gate.evaluate(envelope('seeded-knock'));
  assert.equal(verdict.status, 'pending_approval');
  if (verdict.status !== 'pending_approval') throw new Error('Expected approval');
  const blocked = join(root, 'blocked');
  writeFileSync(blocked, 'prevent atomic state write');
  const calls: CommandRequest[] = [];
  let resolveRetry!: () => void;
  const retried = new Promise<void>(resolve => { resolveRetry = resolve; });
  const options = { store: runtime.mailbox, stateDir: blocked, localNodeId: runtime.transport.localNodeId, localMember: 'bob',
    config: { enabled: true, target: { chatId: 'copilot' }, retryBaseMs: 5 },
    commandRunner: async (call: CommandRequest) => {
      calls.push(call);
      if (calls.length === 2) resolveRetry();
      return { stdout: '{"message_id":"seeded-root"}' };
    },
    onError: () => rmSync(blocked),
  };
  const notifier = new LarkMailboxNotifier(options);
  await runtime.kernel.use(createLarkMirrorPlugin({ ...options, notifier }));
  let timer: ReturnType<typeof setTimeout>;
  try {
    await Promise.race([retried, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('Approval retry never arrived')), 2000);
    })]);
  } finally {
    clearTimeout(timer!);
  }
  await notifier.flush();
  assert.equal(calls.length, 2);
  assert.equal(argument(calls[0], '--idempotency-key'), argument(calls[1], '--idempotency-key'));
  const state = JSON.parse(readFileSync(join(blocked, 'lark-notify.json'), 'utf8'));
  assert.equal(state.schema, 'the-dealer-lark-notify/v1');
  assert.ok(state.deliveredItems[`approval:${verdict.approvalId}`]);
  await runtime.stop();
  notifier.notifyApproval({ id: 'after-stop', envelope: envelope('after-stop'), reason: 'test', createdAt: new Date().toISOString() });
  await notifier.flush();
  assert.equal(calls.length, 2, 'Kernel shutdown stops notifier delivery');
});

test('Lark mirror flags and envelope filters suppress gate and outbound events independently of mailbox selection', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  const options = { store, stateDir: root, localNodeId: 'local', localMember: 'bob',
    config: { enabled: true, target: { chatId: 'copilot' }, mailboxes: [], includeKinds: ['request'], excludeKinds: ['blocked'], skipSelfMessages: true },
    commandRunner: async (call: CommandRequest) => { calls.push(call); return { stdout: '{"message_id":"root"}' }; },
  };
  const notifier = new LarkMailboxNotifier(options);
  t.after(() => notifier.stop());
  notifier.start();
  for (const [id, message] of [
    ['self', envelope('self', { from: { nodeId: 'local', member: 'bob', nodeName: 'local' } })],
    ['excluded', envelope('excluded', { kind: 'blocked' })],
    ['not-included', envelope('not-included', { kind: 'other' })],
    ['allowed', envelope('allowed')],
  ] as const) notifier.notifyApproval({ id, envelope: message, reason: 'test', createdAt: new Date().toISOString() });
  await notifier.flush();
  assert.equal(calls.length, 1, 'mailboxes: [] does not suppress allowed gate knocks');
  const outgoing = envelope('outgoing', { from: { nodeId: 'local', member: 'bob', nodeName: 'local' }, semantic: { type: 'reply', threadId: 'allowed' } });
  notifier.notifyOutbound(outgoing);
  notifier.notifyOutbound(envelope('remote', { semantic: { type: 'reply', threadId: 'allowed' } }));
  notifier.notifyOutbound({ ...outgoing, id: 'excluded-out', kind: 'blocked' });
  await notifier.flush();
  assert.equal(calls.length, 2, 'outbound local thread replies ignore skipSelfMessages but honor origin and kinds');
  await notifier.stop();
  const disabled = new LarkMailboxNotifier({ ...options, config: { ...options.config, notifyGateApprovals: false, mirrorOutboundThreads: false } });
  t.after(() => disabled.stop());
  disabled.start();
  disabled.notifyApproval({ id: 'disabled', envelope: envelope('disabled'), reason: 'test', createdAt: new Date().toISOString() });
  disabled.notifyOutbound({ ...outgoing, id: 'disabled-out' });
  await disabled.flush();
  assert.equal(calls.length, 2);
});

test('runtime inbound reverse routes use task mailboxes for spawn topic bindings', async t => {
  // Outbound binding resolution remains default, while authenticated inbound routing must
  // record the task mailbox actually created by either spawn executor.
  const root = directory(t);
  const runtime = await new DealerNodeRuntime({
    stateDir: join(root, 'node'), member: 'alice', profile: 'personal-dev',
    patch: {
      gateMode: 'open',
      topicBindings: {
        'spawn-orca': { executor: 'orca-spawn', noParent: true, workspacePath: root },
        'spawn-agent': { executor: 'antigravity', mode: 'spawn' },
      },
      executorConfig: { 'orca-spawn': { interactive: true } },
    },
    wakeupIdleCheck: async () => ({ idle: false }),
    commandRunner: async request => {
      if (request.args[0] === 'worktree' && request.args[1] === 'create') {
        return { stdout: JSON.stringify({ ok: true, result: { path: join(root, 'child') } }) };
      }
      if (request.args[0] === 'terminal' && request.args[1] === 'create') {
        return { stdout: JSON.stringify({ ok: true, result: { handle: 'task-terminal' } }) };
      }
      return { stdout: '{"ok":true}' };
    },
  }).start();
  t.after(() => runtime.stop());
  for (const kind of ['spawn-orca', 'spawn-agent']) {
    await cli(runtime, 'send', '--network', 'local', '--to', 'member:alice', '--topic', kind, '--body', 'Handle this task', '--thread', kind);
    const records = runtime.mailbox.listThreadRecords(kind);
    const inbound = records.find(record => record.direction === 'inbound')!;
    assert.ok(inbound, kind);
    assert.equal(inbound.envelope!.payload.executor, undefined);
    assert.equal(inbound.localMailbox, `task:${inbound.messageId}`);
    assert.equal(runtime.mailbox.list({ mailboxId: inbound.localMailbox }).queuedCount, 1);
  }
});


test('runtime replaces and disables the Lark mirror through kernel lifecycle', async t => {
  const root = directory(t);
  const calls: CommandRequest[] = [];
  const runtime = await new DealerNodeRuntime({
    stateDir: root, profile: 'headless-relay',
    commandRunner: async call => {
      calls.push(call);
      return { stdout: '{"message_id":"notified"}' };
    },
    patch: { larkNotify: { enabled: true, target: { userId: 'before' }, mailboxes: ['default'] } },
  }).start();
  t.after(() => runtime.stop());
  const previous = runtime.larkNotifier!;
  runtime.config.larkNotify = { ...runtime.config.larkNotify!, target: { userId: 'after' } };
  await runtime.applyAgentPreset({ host: 'codex', mode: 'inbox-only', topic: 'live', notifyLark: true });
  const replacement = runtime.larkNotifier!;
  assert.notEqual(replacement, previous);
  assert.equal(runtime.kernel.getService('larkNotifier'), replacement);
  runtime.mailbox.enqueue([envelope('after-reconfigure')]);
  await replacement.flush();
  await previous.flush();
  assert.equal(calls.length, 1, 'only the replacement subscribes to mailbox events');
  assert.equal(argument(calls[0], '--user-id'), 'after');
  runtime.config.larkNotify.enabled = false;
  await runtime['activateLarkNotifier']();
  assert.equal(runtime.larkNotifier, undefined);
  runtime.mailbox.enqueue([envelope('after-disable')]);
  await replacement.flush();
  assert.equal(calls.length, 1, 'disabled notifier has no active subscription');
});

test('Lark session links: inline ready, pending onWakeTarget follow-up, rotation isolation, legacy v1 state, and rebind cleanup', async t => {
  const root = directory(t);

  // 1. Inline session link on existing Codex session (both default markdown and custom recipientMarkdown/markdown)
  //    AND wake-commit-before-Lark ordering produces zero redundant reply.
  {
    const dir = join(root, 'inline');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    store.upsertWakeTarget('stream:codex-live', {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'codex', conversationMode: 'fixed', sessionId: 'thread-ready-1', sessionStartedAt: Date.now() },
    });
    const calls: CommandRequest[] = [];
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      defaultBoundMailboxes: ['stream:codex-live'],
      config: { enabled: true, target: { chatId: 'chat-1' } },
      resolveSessionLink: mailboxId => resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
        hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
      }),
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `msg-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();

    store.enqueue([
      envelope('inline-default'),
      envelope('inline-custom', {
        payload: { notification: { markdown: 'Fallback override', recipientMarkdown: { bob: 'Custom for Bob' } } },
      }),
    ], { mailboxId: 'stream:codex-live' });
    await notifier.flush();

    assert.equal(calls.length, 2);
    assert.ok(argument(calls[0], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/thread-ready-1`'));
    assert.equal(
      argument(calls[1], '--markdown'),
      'Custom for Bob\n\n- ChatGPT App: `codex://threads/thread-ready-1`',
    );
    const persisted = JSON.parse(readFileSync(join(dir, 'lark-notify.json'), 'utf8'));
    assert.equal(persisted.threadRoots['inline-default'].awaitingSessionLink, undefined);
    assert.equal(persisted.threadRoots['inline-default'].lastSessionUrl, 'codex://threads/thread-ready-1');
  }

  // 2. Wave 1 pending -> Lark renders first without link, then completeWakeDelivery commits sessionId
  //    and emits onWakeTarget -> posts ONE idempotent in-thread reply.
  //    Then rotation pending -> suppresses retiring link, commits thread-2 -> replies ONLY to new awaiting thread,
  //    NEVER spamming unrelated historical threadRoots on the same mailbox.
  {
    const dir = join(root, 'pending-and-rotation');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    const calls: CommandRequest[] = [];
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      defaultBoundMailboxes: ['stream:rot'],
      config: { enabled: true, target: { chatId: 'chat-2' } },
      resolveSessionLink: mailboxId => resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
        hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
      }),
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `rot-msg-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();

    // Wave 1 arrives before sessionId exists.
    store.enqueue([envelope('thread-a')], {
      mailboxId: 'stream:rot',
      wakeTarget: {
        driver: 'agent-host',
        rotateAfterWaves: 1,
        driverConfig: { hostAgent: 'codex', conversationMode: 'wave' },
      },
    });
    await notifier.flush();
    assert.equal(calls.length, 1);
    assert.ok(!argument(calls[0], '--markdown').includes('codex://threads/'), 'pending root must not include link');

    // Wake commits thread-1 via tryBeginWakeDelivery + completeWakeDelivery -> emits onWakeTarget.
    const rev1 = store.getWakeTarget('stream:rot')!.bindingRevision;
    const fence1 = store.tryBeginWakeDelivery('stream:rot', rev1);
    assert.equal(fence1.kind, 'fenced');
    store.completeWakeDelivery('stream:rot', 0, {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'codex', conversationMode: 'fixed', sessionId: 'thread-1', sessionStartedAt: Date.now() },
    }, undefined, rev1, fence1.deliveryToken);
    await notifier.flush();

    assert.equal(calls.length, 2);
    assert.ok(calls[1].args.includes('--reply-in-thread'));
    assert.equal(argument(calls[1], '--message-id'), 'rot-msg-1');
    assert.equal(argument(calls[1], '--markdown'), '**[ChatGPT App]** Session ready: `codex://threads/thread-1`');

    // Ack wave 1 -> completedWaves === 1 === rotateAfterWaves -> rotation is now due!
    const lease1 = store.check({ mailboxId: 'stream:rot' });
    store.ack(lease1.deliveryId!, 'stream:rot');

    // Thread B arrives while rotation is due -> MUST suppress retiring thread-1 link!
    store.enqueue([envelope('thread-b')], { mailboxId: 'stream:rot' });
    await notifier.flush();
    assert.equal(calls.length, 3);
    assert.ok(!argument(calls[2], '--markdown').includes('thread-1'), 'retiring session link must be suppressed');

    // Wake rotates to thread-2: fence deliveryInDoubt first and acquire the lease mid-turn
    // (simulating the rotating Codex agent calling `dealer inbox check` before completeWakeDelivery).
    // Lark draining on that onWakeTarget event MUST stay pending and NEVER leak retiring thread-1!
    const rev2 = store.getWakeTarget('stream:rot')!.bindingRevision;
    const fence2 = store.tryBeginWakeDelivery('stream:rot', rev2, { requireNoOutstandingLease: true });
    assert.equal(fence2.kind, 'fenced');
    const lease2 = store.check({ mailboxId: 'stream:rot' });
    assert.ok(lease2.deliveryId, 'mid-turn lease is acquired before completeWakeDelivery');
    await notifier.flush();
    assert.equal(calls.length, 3, 'mid-rotation lease acquisition must not leak retiring thread-1');

    // Now completeWakeDelivery commits thread-2 -> MUST reply ONLY to thread-b (rot-msg-3), NOT thread-a (rot-msg-1)!
    store.completeWakeDelivery('stream:rot', 1, {
      driver: 'agent-host',
      completedWaves: 0,
      driverConfig: { hostAgent: 'codex', conversationMode: 'fixed', sessionId: 'thread-2', sessionStartedAt: Date.now() },
    }, undefined, rev2, fence2.deliveryToken);
    await notifier.flush();

    assert.equal(calls.length, 4);
    assert.ok(calls[3].args.includes('--reply-in-thread'));
    assert.equal(argument(calls[3], '--message-id'), 'rot-msg-3', 'only awaiting thread-b receives rotated session link');
    assert.equal(argument(calls[3], '--markdown'), '**[ChatGPT App]** Session ready: `codex://threads/thread-2`');

    // Restarting notifier must be 100% idempotent (zero duplicate replies).
    await notifier.stop();
    const restarted = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      defaultBoundMailboxes: ['stream:rot'],
      config: { enabled: true, target: { chatId: 'chat-2' } },
      resolveSessionLink: mailboxId => resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
        hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
      }),
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `rot-msg-${calls.length}` } }) };
      },
    });
    t.after(() => restarted.stop());
    restarted.start();
    await restarted.flush();
    assert.equal(calls.length, 4, 'restart must not re-send delivered session links');
  }

  // 3. Backward-compatible loading of legacy v1 lark-notify.json without optional fields,
  //    AND clearing awaitingSessionLink if host is rebound to a non-link host.
  {
    const dir = join(root, 'legacy-and-rebind');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    writeFileSync(join(dir, 'lark-notify.json'), JSON.stringify({
      schema: 'the-dealer-lark-notify/v1',
      cursorSequence: -1,
      deliveredItems: {},
      threadRoots: {
        'legacy-thread': {
          messageId: 'legacy-msg-1',
          targetKey: JSON.stringify(['', '', '--chat-id', 'chat-3']),
          updatedAt: new Date().toISOString(),
        },
      },
    }));

    let linkState: ReturnType<typeof resolveAgentHostSessionLink> = { state: 'pending' };
    const calls: CommandRequest[] = [];
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      defaultBoundMailboxes: ['stream:rebind'],
      config: { enabled: true, target: { chatId: 'chat-3' } },
      resolveSessionLink: () => linkState,
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `rebind-msg-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    store.enqueue([envelope('rebind-thread')], {
      mailboxId: 'stream:rebind',
      wakeTarget: {
        driver: 'agent-host',
        driverConfig: { hostAgent: 'codex', conversationMode: 'wave' },
      },
    });
    await notifier.flush();
    assert.equal(calls.length, 1);
    const beforeRebind = JSON.parse(readFileSync(join(dir, 'lark-notify.json'), 'utf8'));
    assert.equal(beforeRebind.threadRoots['rebind-thread'].awaitingSessionLink, true);
    assert.equal(beforeRebind.threadRoots['legacy-thread'].messageId, 'legacy-msg-1');

    // Rebind mailbox to a non-link host -> resolveSessionLink returns undefined -> awaitingSessionLink is cleared without sending.
    linkState = undefined;
    store.upsertWakeTarget('stream:rebind', {
      driver: 'agent-host',
      pendingWake: true,
      driverConfig: { hostAgent: 'claude-code', conversationMode: 'wave' },
    });
    await notifier.flush();
    assert.equal(calls.length, 1, 'rebind to non-link host sends no reply');
    const afterRebind = JSON.parse(readFileSync(join(dir, 'lark-notify.json'), 'utf8'));
    assert.equal(afterRebind.threadRoots['rebind-thread'].awaitingSessionLink, undefined);
  }

  // 4. End-to-end DealerNodeRuntime wiring: activateLarkNotifier resolves Codex session deep links automatically.
  {
    const dir = join(root, 'runtime-e2e');
    const turnGate = Promise.withResolvers<void>();
    const turnStarted = Promise.withResolvers<void>();
    const fakeCodex = createFakeCodexAppServer({
      nextThreadId: () => 'runtime-codex-thread-9',
      onTurnStart: async () => {
        turnStarted.resolve();
        await turnGate.promise;
      },
    });
    const larkCalls: CommandRequest[] = [];
    const runtime = await new DealerNodeRuntime({
      stateDir: dir,
      member: 'bob',
      profile: 'codex-dev',
      transport: { discoveryDir: join(root, 'runtime-e2e-discovery') },
      stdioSpawner: fakeCodex.spawner,
      commandRunner: async call => {
        larkCalls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `rt-lark-${larkCalls.length}` } }) };
      },
      patch: {
        gateMode: 'open',
        topicBindings: {
          'collab.request.v4': { executor: 'codex', mode: 'wave', workspacePath: root, notifyLark: true },
        },
        larkNotify: { enabled: true, target: { chatId: 'rt-chat' } },
      },
    }).start();
    t.after(async () => {
      turnGate.resolve();
      await runtime.stop();
    });

    await runtime.emitter.emit({
      networkId: 'local',
      routing: { mode: 'unicast', targets: ['member:bob'] },
      kind: 'collab.request.v4',
      subject: 'Runtime E2E Task',
      body: 'Please handle this',
      payload: {},
    });

    // Wait for Lark root to send while Codex turn is still running (sessionId not committed yet).
    await turnStarted.promise;
    await runtime.larkNotifier!.flush();
    assert.equal(larkCalls.length, 1);
    assert.ok(!argument(larkCalls[0], '--markdown').includes('codex://threads/'));

    // Release Codex turn -> completeWakeDelivery commits runtime-codex-thread-9 -> onWakeTarget triggers single reply!
    turnGate.resolve();
    await runtime.wakeups.waitUntilIdle();
    await runtime.larkNotifier!.flush();
    assert.equal(larkCalls.length, 2);
    assert.ok(larkCalls[1].args.includes('--reply-in-thread'));
    assert.equal(argument(larkCalls[1], '--message-id'), 'rt-lark-1');
    assert.equal(
      argument(larkCalls[1], '--markdown'),
      '**[ChatGPT App]** Session ready: `codex://threads/runtime-codex-thread-9`',
    );
    assert.equal(fakeCodex.sessions[0].threadParams?.threadSource, 'user');
    assert.equal(fakeCodex.sessions[0].threadName, 'Dealer · collab.request.v4');
  }

  // 5. rotateAfterWaves: 1 with mid-turn ack BEFORE turn/completed still publishes Wave 1's session
  //    to Wave 1's Lark thread (and Wave 2's rotated session only to Wave 2's thread).
  {
    const dir = join(root, 'mid-turn-ack');
    const gates = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
    const started = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
    let runtimeRef!: DealerNodeRuntime;
    const fakeCodex = createFakeCodexAppServer({
      nextThreadId: count => `mid-ack-thread-${count}`,
      onTurnStart: async (_params, ctx) => {
        const idx = ctx.session.index - 1;
        // Simulate Codex agent checking and acking the lease BEFORE turn/completed!
        const lease = runtimeRef.mailbox.check({ mailboxId: 'stream:mid-ack' });
        assert.ok(lease.deliveryId);
        runtimeRef.mailbox.ack(lease.deliveryId!, 'stream:mid-ack');
        started[idx].resolve();
        await gates[idx].promise;
      },
    });
    const larkCalls: CommandRequest[] = [];
    const runtime = await new DealerNodeRuntime({
      stateDir: dir,
      member: 'bob',
      profile: 'codex-dev',
      transport: { discoveryDir: join(root, 'mid-turn-ack-discovery') },
      stdioSpawner: fakeCodex.spawner,
      commandRunner: async call => {
        larkCalls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `mid-lark-${larkCalls.length}` } }) };
      },
      patch: {
        gateMode: 'open',
        topicBindings: {
          'collab.request.v4': {
            executor: 'codex',
            mode: 'wave',
            streamKey: 'mid-ack',
            rotateAfterWaves: 1,
            workspacePath: root,
            notifyLark: true,
          },
        },
        larkNotify: { enabled: true, target: { chatId: 'mid-chat' } },
      },
    }).start();
    runtimeRef = runtime;
    t.after(async () => {
      for (const gate of gates) gate.resolve();
      await runtime.stop();
    });

    // Wave 1: agent acks mid-turn -> completedWaves becomes 1 BEFORE completeWakeDelivery.
    await runtime.emitter.emit({
      networkId: 'local',
      routing: { mode: 'unicast', targets: ['member:bob'] },
      kind: 'collab.request.v4',
      subject: 'Mid-ack Wave 1',
      body: 'Ack early in turn 1',
      payload: {},
    });
    await started[0].promise;
    await runtime.larkNotifier!.flush();
    assert.equal(larkCalls.length, 1);
    assert.ok(!argument(larkCalls[0], '--markdown').includes('codex://threads/'));
    assert.equal(runtime.mailbox.getWakeTarget('stream:mid-ack')?.completedWaves, 1);

    gates[0].resolve();
    await runtime.wakeups.waitUntilIdle();
    await runtime.larkNotifier!.flush();
    assert.equal(larkCalls.length, 2, 'committed Wave 1 session must be delivered even when completedWaves === rotateAfterWaves');
    assert.equal(argument(larkCalls[1], '--message-id'), 'mid-lark-1');
    assert.equal(
      argument(larkCalls[1], '--markdown'),
      '**[ChatGPT App]** Session ready: `codex://threads/mid-ack-thread-1`',
    );

    // Wave 2: rotates to mid-ack-thread-2 and acks mid-turn -> replies ONLY to Wave 2's root.
    await runtime.emitter.emit({
      networkId: 'local',
      routing: { mode: 'unicast', targets: ['member:bob'] },
      kind: 'collab.request.v4',
      subject: 'Mid-ack Wave 2',
      body: 'Ack early in turn 2',
      payload: {},
    });
    await started[1].promise;
    await runtime.larkNotifier!.flush();
    assert.equal(larkCalls.length, 3);
    assert.ok(!argument(larkCalls[2], '--markdown').includes('mid-ack-thread-1'));

    gates[1].resolve();
    await runtime.wakeups.waitUntilIdle();
    await runtime.larkNotifier!.flush();
    assert.equal(larkCalls.length, 4);
    assert.equal(argument(larkCalls[3], '--message-id'), 'mid-lark-3');
    assert.equal(
      argument(larkCalls[3], '--markdown'),
      '**[ChatGPT App]** Session ready: `codex://threads/mid-ack-thread-2`',
    );
  }

  // 6. Delayed Lark notification across rotation attaches each item's own committed session (S1 vs S2).
  {
    const dir = join(root, 'delayed-across-rotation');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    const fakeCodex = createFakeCodexAppServer({
      nextThreadId: count => `delayed-s${count}`,
    });

    // Wave 1 commits delayed-s1 and acks.
    store.enqueue([envelope('delayed-w1')], {
      mailboxId: 'stream:delayed',
      wakeTarget: {
        driver: 'agent-host',
        rotateAfterWaves: 1,
        driverConfig: { hostAgent: 'codex', conversationMode: 'wave', workspacePath: root },
      },
    });
    await deliverAgentHostWakeTarget(store, runCommand, 'stream:delayed', { stdioSpawner: fakeCodex.spawner });
    store.ack(store.check({ mailboxId: 'stream:delayed' }).deliveryId!, 'stream:delayed');

    // Wave 2 rotates and commits delayed-s2 BEFORE Lark ever starts draining!
    store.enqueue([envelope('delayed-w2')], { mailboxId: 'stream:delayed' });
    await deliverAgentHostWakeTarget(store, runCommand, 'stream:delayed', { stdioSpawner: fakeCodex.spawner });

    const calls: CommandRequest[] = [];
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      defaultBoundMailboxes: ['stream:delayed'],
      config: { enabled: true, target: { chatId: 'delayed-chat' } },
      resolveSessionLink: (mailboxId, itemSequence) => resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
        hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
        itemSequence,
      }),
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `del-lark-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    await notifier.flush();

    assert.equal(calls.length, 2);
    assert.ok(
      argument(calls[0], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/delayed-s1`'),
      'Wave 1 item must keep its committed S1 session after S2 rotation',
    );
    assert.ok(
      argument(calls[1], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/delayed-s2`'),
      'Wave 2 item must get its committed S2 session',
    );
  }

  // 7. Spawn with an explicit pre-launch sessionId must NOT publish the configured hint before launch,
  //    and must publish the actual fresh threadId returned by Codex thread/start once committed.
  {
    const dir = join(root, 'spawn-explicit-session');
    const turnStarted = Promise.withResolvers<void>();
    const turnGate = Promise.withResolvers<void>();
    const fakeCodex = createFakeCodexAppServer({
      nextThreadId: () => 'actual-spawn-thread-77',
      onTurnStart: async () => {
        turnStarted.resolve();
        await turnGate.promise;
      },
    });
    const larkCalls: CommandRequest[] = [];
    const runtime = await new DealerNodeRuntime({
      stateDir: dir,
      member: 'bob',
      profile: 'codex-dev',
      transport: { discoveryDir: join(root, 'spawn-explicit-discovery') },
      stdioSpawner: fakeCodex.spawner,
      commandRunner: async call => {
        larkCalls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `spawn-lark-${larkCalls.length}` } }) };
      },
      patch: {
        gateMode: 'open',
        topicBindings: {
          'collab.request.v4': {
            executor: 'codex',
            mode: 'spawn',
            sessionId: 'preconfigured-hint',
            workspacePath: root,
            notifyLark: true,
          },
        },
        larkNotify: { enabled: true, target: { chatId: 'spawn-chat' } },
      },
    }).start();
    t.after(async () => {
      turnGate.resolve();
      await runtime.stop();
    });

    await runtime.emitter.emit({
      networkId: 'local',
      routing: { mode: 'unicast', targets: ['member:bob'] },
      kind: 'collab.request.v4',
      subject: 'Spawn With Configured Hint',
      body: 'Should ignore preconfigured hint for link',
      payload: {},
    });
    await turnStarted.promise;
    await runtime.larkNotifier!.flush();
    assert.equal(larkCalls.length, 1);
    assert.ok(
      !argument(larkCalls[0], '--markdown').includes('preconfigured-hint'),
      'spawn must not leak pre-launch configured sessionId',
    );

    turnGate.resolve();
    await runtime.wakeups.waitUntilIdle();
    await runtime.larkNotifier!.flush();
    assert.equal(larkCalls.length, 2);
    assert.equal(argument(larkCalls[1], '--message-id'), 'spawn-lark-1');
    assert.equal(
      argument(larkCalls[1], '--markdown'),
      '**[ChatGPT App]** Session ready: `codex://threads/actual-spawn-thread-77`',
    );
  }

  // 8. Enqueue B between launch preview and inbox check, ack combined A+B lease before turn/completed,
  //    while unconsumed C arrives after inbox check: A and B both get S1, C rotates and gets S2.
  {
    const dir = join(root, 'post-preview-claim');
    const gates = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
    const started = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
    let runtimeRef!: DealerNodeRuntime;
    const fakeCodex = createFakeCodexAppServer({
      nextThreadId: count => `post-preview-s${count}`,
      onTurnStart: async (_params, ctx) => {
        const idx = ctx.session.index - 1;
        if (idx === 0) {
          // Enqueue B AFTER launch preview (which only saw A), BEFORE agent calls inbox check.
          runtimeRef.mailbox.enqueue([envelope('item-b', { kind: 'collab.request.v4' })], { mailboxId: 'stream:post-preview' });
          const lease = runtimeRef.mailbox.check({ mailboxId: 'stream:post-preview' });
          assert.equal(lease.items.length, 2, 'combined lease must include both A and post-preview B');
          runtimeRef.mailbox.ack(lease.deliveryId!, 'stream:post-preview');
          // Enqueue unconsumed C AFTER inbox check; C stays queued for Wave 2.
          runtimeRef.mailbox.enqueue([envelope('item-c', { kind: 'collab.request.v4' })], { mailboxId: 'stream:post-preview' });
        } else {
          const lease = runtimeRef.mailbox.check({ mailboxId: 'stream:post-preview' });
          assert.deepEqual(lease.items.map(item => item.id), ['item-c']);
          runtimeRef.mailbox.ack(lease.deliveryId!, 'stream:post-preview');
        }
        started[idx].resolve();
        await gates[idx].promise;
      },
    });
    const larkCalls: CommandRequest[] = [];
    const runtime = await new DealerNodeRuntime({
      stateDir: dir,
      member: 'bob',
      profile: 'codex-dev',
      transport: { discoveryDir: join(root, 'post-preview-discovery') },
      stdioSpawner: fakeCodex.spawner,
      commandRunner: async call => {
        larkCalls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `pp-lark-${larkCalls.length}` } }) };
      },
      patch: {
        gateMode: 'open',
        topicBindings: {
          'collab.request.v4': {
            executor: 'codex',
            mode: 'wave',
            streamKey: 'post-preview',
            rotateAfterWaves: 1,
            workspacePath: root,
            notifyLark: true,
          },
        },
        larkNotify: { enabled: true, target: { chatId: 'pp-chat' } },
      },
    }).start();
    runtimeRef = runtime;
    t.after(async () => {
      for (const gate of gates) gate.resolve();
      await runtime.stop();
    });

    await runtime.emitter.emit({
      networkId: 'local',
      routing: { mode: 'unicast', targets: ['member:bob'] },
      kind: 'collab.request.v4',
      subject: 'Item A',
      body: 'Launched wave 1',
      payload: {},
    });
    await started[0].promise;
    await runtime.larkNotifier!.flush();
    // Roots for A, B, and C all sent while pending (no session links leaked yet).
    assert.equal(larkCalls.length, 3);
    assert.ok(larkCalls.every(call => !argument(call, '--markdown').includes('codex://threads/')));

    // Finish Wave 1: A and B were consumed by S1, C stays queued for S2.
    gates[0].resolve();
    await started[1].promise;
    await runtime.larkNotifier!.flush();
    const s1Replies = larkCalls.filter(
      call => call.args.includes('--reply-in-thread') && argument(call, '--markdown').includes('post-preview-s1'),
    );
    assert.deepEqual(
      s1Replies.map(call => argument(call, '--message-id')).sort(),
      ['pp-lark-1', 'pp-lark-2'],
      'both A and post-preview-claimed B must receive S1 while unconsumed C waits for S2',
    );

    // Finish Wave 2: C receives S2.
    gates[1].resolve();
    await runtime.wakeups.waitUntilIdle();
    await runtime.larkNotifier!.flush();
    const s2Replies = larkCalls.filter(
      call => call.args.includes('--reply-in-thread') && argument(call, '--markdown').includes('post-preview-s2'),
    );
    assert.deepEqual(
      s2Replies.map(call => argument(call, '--message-id')),
      ['pp-lark-3'],
      'unconsumed C must receive rotated session S2',
    );
  }

  // 9. Catch-up spanning >64 rotations (70 waves) while Lark is offline retains every committed
  //    session association coordinated with mailbox retention and readLarkConsumedSequence.
  {
    const dir = join(root, 'catchup-70-rotations');
    const larkConfig = { enabled: true, target: { chatId: 'catchup-chat' } };
    const { mailbox: store } = openStateLedgers(dir, undefined, () => larkConfig);
    t.after(() => store.close());
    const fakeCodex = createFakeCodexAppServer({
      nextThreadId: count => `catchup-s${count}`,
    });
    const totalWaves = 70;
    for (let wave = 1; wave <= totalWaves; wave += 1) {
      store.enqueue([envelope(`wave-${wave}`)], {
        mailboxId: 'stream:many-rot',
        ...(wave === 1
          ? {
              wakeTarget: {
                driver: 'agent-host',
                rotateAfterWaves: 1,
                driverConfig: { hostAgent: 'codex', conversationMode: 'wave', workspacePath: root },
              },
            }
          : {}),
      });
      await deliverAgentHostWakeTarget(store, runCommand, 'stream:many-rot', { stdioSpawner: fakeCodex.spawner });
      store.ack(store.check({ mailboxId: 'stream:many-rot' }).deliveryId!, 'stream:many-rot');
    }

    const calls: CommandRequest[] = [];
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      defaultBoundMailboxes: ['stream:many-rot'],
      config: larkConfig,
      resolveSessionLink: (mailboxId, itemSequence) => resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
        hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
        itemSequence,
      }),
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `cu-lark-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    await notifier.flush();

    assert.equal(calls.length, totalWaves);
    assert.ok(
      argument(calls[0], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/catchup-s1`'),
      'first wave (>64 rotations ago) must retain its exact S1 link during catch-up',
    );
    assert.ok(
      argument(calls[64], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/catchup-s65`'),
      '65th wave must retain its exact S65 link',
    );
    assert.ok(
      argument(calls[69], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/catchup-s70`'),
      '70th wave must retain its exact S70 link',
    );
  }

  // 10. Unexpected active-writer rotation after Lark optimistically inlined S1:
  //     - Historical item consumed by S1 keeps its committed S1 root with ZERO spurious reply;
  //     - New item whose root optimistically inlined S1 gets ONE idempotent thread reply pointing to S2
  //       after completeWakeDelivery commits S2, survives restart without duplicate sends or writes;
  //     - Delayed Lark consumption after a subsequent active-writer rotation to S3 directly inlines S3.
  {
    const dir = join(root, 'active-writer-lark-correction');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    const occupied = new Set<string>();
    const fakeCodex = createFakeCodexAppServer({
      activeWriterThreadIds: occupied,
      nextThreadId: count => `aw-s${count + 1}`,
    });

    // Seed existing fixed Codex session S1 and deliver/ack historical item #1 on S1.
    store.enqueue([envelope('aw-hist-1')], {
      mailboxId: 'stream:aw-lark',
      wakeTarget: {
        driver: 'agent-host',
        driverConfig: {
          hostAgent: 'codex',
          conversationMode: 'fixed',
          sessionId: 'aw-s1',
          configuredSessionId: 'aw-s1',
          sessionStartedAt: 1_000,
          workspacePath: root,
        },
      },
    });
    await deliverAgentHostWakeTarget(store, runCommand, 'stream:aw-lark', { stdioSpawner: fakeCodex.spawner });
    store.ack(store.check({ mailboxId: 'stream:aw-lark' }).deliveryId!, 'stream:aw-lark');

    const calls: CommandRequest[] = [];
    const makeNotifier = () =>
      new LarkMailboxNotifier({
        store,
        stateDir: dir,
        localNodeId: 'local',
        localMember: 'bob',
        defaultBoundMailboxes: ['stream:aw-lark'],
        config: { enabled: true, target: { chatId: 'aw-chat' } },
        resolveSessionLink: (mailboxId, itemSequence) =>
          resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
            hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
            itemSequence,
          }),
        commandRunner: async call => {
          calls.push(call);
          return { stdout: JSON.stringify({ data: { message_id: `aw-lark-${calls.length}` } }) };
        },
      });

    const notifier = makeNotifier();
    t.after(() => notifier.stop());
    notifier.start();
    await notifier.flush();

    // Historical item #1 inlined S1 (committed).
    assert.equal(calls.length, 1);
    assert.ok(argument(calls[0], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/aw-s1`'));

    // New item #2 arrives BEFORE wakeup runs -> Lark optimistically inlines S1.
    store.enqueue([envelope('aw-new-2')], { mailboxId: 'stream:aw-lark' });
    await notifier.flush();
    assert.equal(calls.length, 2);
    assert.ok(argument(calls[1], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/aw-s1`'));

    // Now S1 is occupied by Codex Desktop; wakeup rotates to aw-s2 and commits deliveredSessions.
    occupied.add('aw-s1');
    const wake2 = await deliverAgentHostWakeTarget(store, runCommand, 'stream:aw-lark', {
      stdioSpawner: fakeCodex.spawner,
    });
    assert.equal(wake2.rotated, true);
    await notifier.flush();

    // Lark automatically sends ONE thread reply to aw-new-2's root (aw-lark-2) pointing to aw-s2,
    // and ZERO replies to historical aw-hist-1 (aw-lark-1).
    assert.equal(calls.length, 3);
    assert.equal(argument(calls[2], '--message-id'), 'aw-lark-2');
    assert.ok(calls[2].args.includes('--reply-in-thread'));
    assert.equal(
      argument(calls[2], '--markdown'),
      '**[ChatGPT App]** Session ready: `codex://threads/aw-s2`',
    );
    assert.equal(
      calls.some(call => call.args.includes('--reply-in-thread') && argument(call, '--message-id') === 'aw-lark-1'),
      false,
      'historical item consumed by S1 must never receive an S2 correction',
    );

    // Zero redundant persist / send on subsequent wakeTarget event or full notifier restart.
    const statePath = join(dir, 'lark-notify.json');
    const stateBeforeRestart = readFileSync(statePath, 'utf8');
    const mtimeBeforeRestart = statSync(statePath).mtimeMs;
    await notifier.stop();

    const restarted = makeNotifier();
    t.after(() => restarted.stop());
    restarted.start();
    await restarted.flush();
    assert.equal(calls.length, 3, 'restart must be idempotent with zero duplicate replies');
    assert.equal(readFileSync(statePath, 'utf8'), stateBeforeRestart);
    assert.equal(statSync(statePath).mtimeMs, mtimeBeforeRestart, 'steady-state drain must not rewrite lark-notify.json');

    // Delayed consumption: stop notifier, ack item #2, enqueue item #3 while aw-s2 is occupied so
    // wakeup rotates to aw-s3 BEFORE Lark drains; when Lark starts it directly inlines aw-s3.
    await restarted.stop();
    store.ack(store.check({ mailboxId: 'stream:aw-lark' }).deliveryId!, 'stream:aw-lark');
    occupied.add('aw-s2');
    store.enqueue([envelope('aw-delayed-3')], { mailboxId: 'stream:aw-lark' });
    const wake3 = await deliverAgentHostWakeTarget(store, runCommand, 'stream:aw-lark', {
      stdioSpawner: fakeCodex.spawner,
    });
    assert.equal(wake3.rotated, true);

    const delayedNotifier = makeNotifier();
    t.after(() => delayedNotifier.stop());
    delayedNotifier.start();
    await delayedNotifier.flush();
    assert.equal(calls.length, 4, 'delayed consumption must inline aw-s3 directly with zero follow-up reply');
    assert.ok(argument(calls[3], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/aw-s3`'));
    assert.equal(calls[3].args.includes('--reply-in-thread'), false);
  }

  // 11. Optimistic S1 confirmed as committed S1 (normal resume without rotation) clears
  //     awaitingSessionLink on disk with zero follow-up reply.
  {
    const dir = join(root, 'optimistic-s1-confirmed');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    const fakeCodex = createFakeCodexAppServer();
    store.enqueue([envelope('confirm-1')], {
      mailboxId: 'stream:confirm-s1',
      wakeTarget: {
        driver: 'agent-host',
        driverConfig: {
          hostAgent: 'codex',
          conversationMode: 'fixed',
          sessionId: 'confirm-s1',
          sessionStartedAt: 1_000,
          workspacePath: root,
        },
      },
    });

    const calls: CommandRequest[] = [];
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      defaultBoundMailboxes: ['stream:confirm-s1'],
      config: { enabled: true, target: { chatId: 'confirm-chat' } },
      resolveSessionLink: (mailboxId, itemSequence) =>
        resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
          hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
          itemSequence,
        }),
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `confirm-lark-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    await notifier.flush();

    assert.equal(calls.length, 1);
    assert.ok(argument(calls[0], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/confirm-s1`'));
    const statePath = join(dir, 'lark-notify.json');
    const beforeCommit = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.equal(beforeCommit.threadRoots['confirm-1'].awaitingSessionLink, true);
    assert.equal(beforeCommit.threadRoots['confirm-1'].lastSessionUrl, 'codex://threads/confirm-s1');

    // Normal thread/resume commits confirm-s1 -> notifier clears awaitingSessionLink without sending a duplicate reply.
    await deliverAgentHostWakeTarget(store, runCommand, 'stream:confirm-s1', { stdioSpawner: fakeCodex.spawner });
    await notifier.flush();
    assert.equal(calls.length, 1, 'confirmed matching S1 must not send any follow-up reply');
    const afterCommit = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.equal(afterCommit.threadRoots['confirm-1'].awaitingSessionLink, undefined);
    assert.equal(afterCommit.threadRoots['confirm-1'].lastSessionUrl, 'codex://threads/confirm-s1');
  }

  // 12. Watermark-protected reconciliation across failed correction, >200-ack compaction,
  //     subsequent rotation to S3, and notifier restart (using openStateLedgers + readLarkConsumedSequence).
  {
    const dir = join(root, 'active-writer-compaction-retention');
    const larkConfig = { enabled: true, target: { chatId: 'cmp-chat' }, retryBaseMs: 60_000 };
    const { mailbox: store } = openStateLedgers(dir, undefined, () => larkConfig);
    t.after(() => store.close());
    const occupied = new Set<string>();
    const fakeCodex = createFakeCodexAppServer({
      activeWriterThreadIds: occupied,
      nextThreadId: count => `cmp-s${count + 1}`,
    });

    // Item #1 arrives into fixed Codex stream with existing cmp-s1.
    store.enqueue([envelope('cmp-item-1')], {
      mailboxId: 'stream:compact-aw',
      wakeTarget: {
        driver: 'agent-host',
        driverConfig: {
          hostAgent: 'codex',
          conversationMode: 'fixed',
          sessionId: 'cmp-s1',
          configuredSessionId: 'cmp-s1',
          sessionStartedAt: 1_000,
          workspacePath: root,
        },
      },
    });

    const calls: CommandRequest[] = [];
    let failReply = false;
    const makeNotifier = () =>
      new LarkMailboxNotifier({
        store,
        stateDir: dir,
        localNodeId: 'local',
        localMember: 'bob',
        defaultBoundMailboxes: ['stream:compact-aw'],
        config: larkConfig,
        onError: () => {},
        resolveSessionLink: (mailboxId, itemSequence) =>
          resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
            hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
            itemSequence,
          }),
        commandRunner: async call => {
          calls.push(call);
          if (failReply && call.args.includes('--reply-in-thread')) {
            throw new Error('simulated transient Lark reply failure');
          }
          return { stdout: JSON.stringify({ data: { message_id: `cmp-lark-${calls.length}` } }) };
        },
      });

    const notifier1 = makeNotifier();
    t.after(() => notifier1.stop());
    notifier1.start();
    await notifier1.flush();

    // Optimistic S1 inlined and marked awaitingSessionLink so retention watermark holds at sequence - 1.
    assert.equal(calls.length, 1);
    assert.ok(argument(calls[0], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/cmp-s1`'));
    assert.equal(readLarkConsumedSequence(dir, larkConfig), -1);

    // S1 is occupied; active-writer fallback rotates to cmp-s2, but Lark correction reply fails!
    occupied.add('cmp-s1');
    failReply = true;
    const wake2 = await deliverAgentHostWakeTarget(store, runCommand, 'stream:compact-aw', {
      stdioSpawner: fakeCodex.spawner,
    });
    assert.equal(wake2.rotated, true);
    await notifier1.flush();
    assert.equal(calls.length, 2, 'failed correction attempt must have been tried');
    assert.ok(calls[1].args.includes('--reply-in-thread'));
    const statePath = join(dir, 'lark-notify.json');
    const stateAfterFail = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.equal(stateAfterFail.threadRoots['cmp-item-1'].awaitingSessionLink, true);
    assert.equal(stateAfterFail.threadRoots['cmp-item-1'].lastSessionUrl, 'codex://threads/cmp-s1');
    await notifier1.stop();

    // Ack item #1 and advance >200 acked filtered items (triggering cursorSequence catch-up and trimAckedItems).
    store.ack(store.check({ mailboxId: 'stream:compact-aw' }).deliveryId!, 'stream:compact-aw');
    const filteredBatch = Array.from({ length: 210 }, (_, idx) => envelope(`filtered-${idx + 1}`));
    store.enqueue(filteredBatch, { mailboxId: 'stream:filtered-other' });
    const filteredLease = store.check({ mailboxId: 'stream:filtered-other' });
    assert.equal(filteredLease.items.length, 210);
    store.ack(filteredLease.deliveryId!, 'stream:filtered-other');

    // Run notifier briefly while reply still fails: filtered items advance cursorSequence past 210,
    // yet readLarkConsumedSequence MUST remain held at -1 because cmp-item-1 is still awaitingSessionLink.
    const notifier2 = makeNotifier();
    t.after(() => notifier2.stop());
    notifier2.start();
    await notifier2.flush();
    await notifier2.stop();
    const stateAfterFiltered = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.ok(stateAfterFiltered.cursorSequence >= 210, 'cursorSequence advanced past filtered arrivals');
    assert.equal(readLarkConsumedSequence(dir, larkConfig), -1, 'awaiting root must pin retention watermark');

    // Trigger another compaction check + subsequent active-writer rotation to cmp-s3.
    occupied.add('cmp-s2');
    store.enqueue([envelope('cmp-item-2')], { mailboxId: 'stream:compact-aw' });
    const wake3 = await deliverAgentHostWakeTarget(store, runCommand, 'stream:compact-aw', {
      stdioSpawner: fakeCodex.spawner,
    });
    assert.equal(wake3.rotated, true);
    store.ack(store.check({ mailboxId: 'stream:compact-aw' }).deliveryId!, 'stream:compact-aw');

    // Verify cmp-s2 association for sequence 0 was NOT pruned across >200 acks + cmp-s3 rotation.
    const deliveredAfterS3 = readAgentHostDriverConfig(store.getWakeTarget('stream:compact-aw')!).deliveredSessions;
    assert.ok(
      deliveredAfterS3?.some(entry => entry.fromSequence === 0 && entry.throughSequence === 0 && entry.sessionId === 'cmp-s2'),
      'committed cmp-s2 association must be retained until Lark confirms reconciliation',
    );

    // Restart notifier with Lark healthy -> delivers cmp-item-2 (inlining cmp-s3) AND reconciles cmp-item-1 with cmp-s2 once.
    failReply = false;
    const callsBeforeRecovery = calls.length;
    const notifier3 = makeNotifier();
    t.after(() => notifier3.stop());
    notifier3.start();
    await notifier3.flush();
    await notifier3.stop();

    const recoveryCalls = calls.slice(callsBeforeRecovery);
    const s2Replies = recoveryCalls.filter(
      call => call.args.includes('--reply-in-thread') && argument(call, '--message-id') === 'cmp-lark-1',
    );
    assert.equal(s2Replies.length, 1);
    assert.equal(
      argument(s2Replies[0], '--markdown'),
      '**[ChatGPT App]** Session ready: `codex://threads/cmp-s2`',
    );
    const item2Roots = recoveryCalls.filter(
      call => !call.args.includes('--reply-in-thread') && argument(call, '--markdown').includes('cmp-item-2'),
    );
    assert.equal(item2Roots.length, 1);
    assert.ok(argument(item2Roots[0], '--markdown').endsWith('\n\n- ChatGPT App: `codex://threads/cmp-s3`'));

    const stateAfterRecovery = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.equal(stateAfterRecovery.threadRoots['cmp-item-1'].awaitingSessionLink, undefined);
    assert.equal(stateAfterRecovery.threadRoots['cmp-item-1'].lastSessionUrl, 'codex://threads/cmp-s2');
    assert.ok(
      (readLarkConsumedSequence(dir, larkConfig) ?? -1) >= 211,
      'retention watermark must advance once reconciliation completes',
    );

    // Final restart sends zero duplicate replies.
    const callsAfterRecovery = calls.length;
    const notifier4 = makeNotifier();
    t.after(() => notifier4.stop());
    notifier4.start();
    await notifier4.flush();
    assert.equal(calls.length, callsAfterRecovery, 'post-reconciliation restart must send zero duplicate replies');
  }

  // 13. persist() never evicts awaitingSessionLink roots under the 1,024 history cap (>1,024 pending roots),
  //     caps settled roots at 1,024, preserves retention watermark across rotation/compaction, and delivers
  //     the idempotent S2 correction to the oldest awaiting root after notifier restart.
  {
    const dir = join(root, 'prune-preserves-awaiting-roots');
    const larkConfig = { enabled: true, target: { chatId: 'prune-chat' } };
    const { mailbox: store } = openStateLedgers(dir, undefined, () => larkConfig);
    t.after(() => store.close());
    const occupied = new Set<string>();
    const fakeCodex = createFakeCodexAppServer({
      activeWriterThreadIds: occupied,
      nextThreadId: count => `prune-s${count + 1}`,
    });

    // Seed oldest awaiting item (sequence 0) in fixed Codex stream with existing prune-s1.
    store.enqueue([envelope('oldest-pending')], {
      mailboxId: 'stream:prune-aw',
      wakeTarget: {
        driver: 'agent-host',
        driverConfig: {
          hostAgent: 'codex',
          conversationMode: 'fixed',
          sessionId: 'prune-s1',
          configuredSessionId: 'prune-s1',
          sessionStartedAt: 1_000,
          workspacePath: root,
        },
      },
    });
    store.upsertWakeTarget('stream:other-pending', {
      driver: 'agent-host',
      driverConfig: {
        hostAgent: 'codex',
        conversationMode: 'fixed',
        sessionId: 'other-s1',
        sessionStartedAt: 1_000,
        workspacePath: root,
      },
    });

    const targetKey = JSON.stringify(['', '', '--chat-id', 'prune-chat']);
    const seededRoots: Record<string, Record<string, unknown>> = {
      'oldest-pending': {
        messageId: 'oldest-root-msg',
        targetKey,
        updatedAt: '2026-01-01T00:00:00.000Z',
        mailboxId: 'stream:prune-aw',
        itemSequence: 0,
        awaitingSessionLink: true,
        lastSessionUrl: 'codex://threads/prune-s1',
      },
    };
    // 1,030 additional newer awaiting roots (> 1,024 total awaiting roots).
    for (let i = 1; i <= 1030; i += 1) {
      seededRoots[`awaiting-${i}`] = {
        messageId: `awaiting-msg-${i}`,
        targetKey,
        updatedAt: new Date(Date.UTC(2026, 0, 2, 0, 0, i)).toISOString(),
        mailboxId: 'stream:other-pending',
        itemSequence: 10_000 + i,
        awaitingSessionLink: true,
        lastSessionUrl: 'codex://threads/other-s1',
      };
    }
    // 1,035 settled roots (newest 1,024 should survive; oldest 11 should be pruned).
    for (let i = 1; i <= 1035; i += 1) {
      seededRoots[`settled-${i}`] = {
        messageId: `settled-msg-${i}`,
        targetKey,
        updatedAt: new Date(Date.UTC(2026, 0, 3, 0, 0, i)).toISOString(),
        mailboxId: 'stream:settled-history',
        itemSequence: 20_000 + i,
        lastSessionUrl: 'codex://threads/settled-s1',
      };
    }
    const statePath = join(dir, 'lark-notify.json');
    writeFileSync(
      statePath,
      `${JSON.stringify(
        {
          schema: 'the-dealer-lark-notify/v1',
          cursorSequence: 0,
          deliveredItems: {
            'stream:prune-aw:oldest-pending': {
              larkMessageId: 'oldest-root-msg',
              deliveredAt: '2026-01-01T00:00:00.000Z',
            },
          },
          threadRoots: seededRoots,
        },
        null,
        2,
      )}\n`,
    );

    const calls: CommandRequest[] = [];
    const makeNotifier = () =>
      new LarkMailboxNotifier({
        store,
        stateDir: dir,
        localNodeId: 'local',
        localMember: 'bob',
        defaultBoundMailboxes: ['stream:prune-aw'],
        config: larkConfig,
        resolveSessionLink: (mailboxId, itemSequence) =>
          resolveAgentHostSessionLink(store.getWakeTarget(mailboxId), {
            hasOutstandingLease: Boolean(store.check({ mailboxId, peek: true }).deliveryId),
            itemSequence,
          }),
        commandRunner: async call => {
          calls.push(call);
          return { stdout: JSON.stringify({ data: { message_id: `prune-lark-${calls.length}` } }) };
        },
      });

    // Enqueue a new arrival to trigger persist() while >1,024 awaiting roots and >1,024 settled roots exist.
    store.enqueue([envelope('trigger-arrival')], { mailboxId: 'stream:prune-aw' });
    const notifier1 = makeNotifier();
    t.after(() => notifier1.stop());
    notifier1.start();
    await notifier1.flush();
    await notifier1.stop();

    const afterPersist = JSON.parse(readFileSync(statePath, 'utf8'));
    const allPersistedRoots = Object.entries(afterPersist.threadRoots) as [string, { awaitingSessionLink?: boolean }][];
    const awaitingRoots = allPersistedRoots.filter(([, root]) => root.awaitingSessionLink === true);
    const settledRoots = allPersistedRoots.filter(([, root]) => root.awaitingSessionLink !== true);
    assert.equal(awaitingRoots.length, 1032, 'every awaitingSessionLink root must survive persist() unconditionally');
    assert.equal(settledRoots.length, 1024, 'settled threadRoots must remain capped at 1,024');
    assert.equal(afterPersist.threadRoots['oldest-pending']?.awaitingSessionLink, true);
    assert.equal(afterPersist.threadRoots['settled-1'], undefined, 'oldest settled roots beyond 1,024 must be pruned');
    assert.ok(afterPersist.threadRoots['settled-1035'], 'newest settled roots must be retained');
    assert.equal(readLarkConsumedSequence(dir, larkConfig), -1, 'surviving oldest awaiting root must protect retention watermark');

    // Rotate prune-s1 -> prune-s2 on active-writer lock, ack + compact >200 filtered items, then rotate prune-s2 -> prune-s3.
    occupied.add('prune-s1');
    const wake2 = await deliverAgentHostWakeTarget(store, runCommand, 'stream:prune-aw', {
      stdioSpawner: fakeCodex.spawner,
    });
    assert.equal(wake2.rotated, true);
    store.ack(store.check({ mailboxId: 'stream:prune-aw' }).deliveryId!, 'stream:prune-aw');

    const filteredBatch = Array.from({ length: 210 }, (_, idx) => envelope(`prune-filtered-${idx + 1}`));
    store.enqueue(filteredBatch, { mailboxId: 'stream:prune-filtered' });
    store.ack(store.check({ mailboxId: 'stream:prune-filtered' }).deliveryId!, 'stream:prune-filtered');

    occupied.add('prune-s2');
    store.enqueue([envelope('after-s3')], { mailboxId: 'stream:prune-aw' });
    const wake3 = await deliverAgentHostWakeTarget(store, runCommand, 'stream:prune-aw', {
      stdioSpawner: fakeCodex.spawner,
    });
    assert.equal(wake3.rotated, true);
    store.ack(store.check({ mailboxId: 'stream:prune-aw' }).deliveryId!, 'stream:prune-aw');

    // Restart notifier -> oldest awaiting root receives its single idempotent S2 correction and clears awaitingSessionLink.
    const callsBeforeRestart = calls.length;
    const notifier2 = makeNotifier();
    t.after(() => notifier2.stop());
    notifier2.start();
    await notifier2.flush();
    await notifier2.stop();

    const postRestartCalls = calls.slice(callsBeforeRestart);
    const oldestCorrection = postRestartCalls.filter(
      call => call.args.includes('--reply-in-thread') && argument(call, '--message-id') === 'oldest-root-msg',
    );
    assert.equal(oldestCorrection.length, 1);
    assert.equal(
      argument(oldestCorrection[0], '--markdown'),
      '**[ChatGPT App]** Session ready: `codex://threads/prune-s2`',
    );
    const afterReconcile = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.equal(afterReconcile.threadRoots['oldest-pending'].awaitingSessionLink, undefined);
    assert.equal(afterReconcile.threadRoots['oldest-pending'].lastSessionUrl, 'codex://threads/prune-s2');
    const settledAfterReconcile = Object.values(afterReconcile.threadRoots as Record<string, { awaitingSessionLink?: boolean }>)
      .filter(root => root.awaitingSessionLink !== true);
    assert.equal(settledAfterReconcile.length, 1024, 'settled roots remain capped at 1,024 after awaiting roots settle');

    // Second restart sends zero duplicate replies.
    const callsBeforeFinalRestart = calls.length;
    const notifier3 = makeNotifier();
    t.after(() => notifier3.stop());
    notifier3.start();
    await notifier3.flush();
    assert.equal(calls.length, callsBeforeFinalRestart);
  }
});

test('Lark wake-fence alerting honors grace window, in-flight suppression, filters, restart dedup, pruning, and unfence replies', async t => {
  const root = directory(t);

  // 1. Transient wake fence clearing within wakeFenceGraceMs produces zero Lark messages and no state rewrite.
  {
    const dir = join(root, 'transient-grace');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    const calls: CommandRequest[] = [];
    let nowMs = 10_000;
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      now: () => nowMs,
      acceptsDefaultItem: () => false,
      config: { enabled: true, target: { chatId: 'ops-chat' }, wakeFenceGraceMs: 60_000 },
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `wf-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    await notifier.flush();
    assert.equal(existsSync(join(dir, 'lark-notify.json')), false, 'idle drain must not write state');

    store.enqueue([envelope('transient-wave', { subject: 'Transient alert' })], {
      mailboxId: 'stream:tools-alert-prod',
      wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath: '/ws/alert', terminalHandle: 'term_1' } },
    });
    const preview = store.check({ mailboxId: 'stream:tools-alert-prod', peek: true });
    const fenced = store.beginWakeDelivery('stream:tools-alert-prod', undefined, { deliveredSequence: preview.items[0].sequence });
    store.parkWakeDelivery('stream:tools-alert-prod', 'Orca prompt turn not observed', fenced?.pendingDelivery?.deliveryToken);
    await notifier.flush();
    assert.equal(calls.length, 0, 'must stay silent during grace window');

    // Consumer confirms inside grace window (at +30s) -> fence auto-clears with zero Lark messages.
    nowMs += 30_000;
    store.check({ mailboxId: 'stream:tools-alert-prod' });
    await notifier.flush();
    nowMs += 60_000;
    notifier.notifyWakeTargetChange();
    await notifier.flush();
    assert.equal(calls.length, 0, 'auto-unfenced transient wake fence must send 0 Lark messages');
  }

  // 2. Full lifecycle: in-flight suppression -> grace expiry -> actionable alert (even when acceptsDefaultItem=false)
  //    -> restart dedup + steady-state mtime -> in-thread unfence reply + activeWakeFences cleanup -> recurring fence.
  {
    const dir = join(root, 'full-lifecycle');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    const calls: CommandRequest[] = [];
    let nowMs = 100_000;
    let inFlight = true;
    const makeNotifier = () =>
      new LarkMailboxNotifier({
        store,
        stateDir: dir,
        localNodeId: 'local',
        localMember: 'bob',
        now: () => nowMs,
        isWakeInFlight: id => id === 'stream:tools-alert-prod' && inFlight,
        acceptsDefaultItem: () => false,
        config: { enabled: true, target: { chatId: 'ops-chat' }, wakeFenceGraceMs: 60_000 },
        commandRunner: async call => {
          calls.push(call);
          return { stdout: JSON.stringify({ data: { message_id: `wf-msg-${calls.length}` } }) };
        },
      });

    store.enqueue([
      envelope('wave-1', { subject: 'Oldest alert wave' }),
      envelope('wave-2', { subject: 'Newer alert wave' }),
    ], {
      mailboxId: 'stream:tools-alert-prod',
      wakeTarget: {
        driver: 'orca-terminal',
        driverConfig: { workspacePath: '/ws/tools-alert-prod', terminalHandle: 'term_9befb3ea' },
      },
    });
    store.parkWakeDelivery('stream:tools-alert-prod', 'Orca prompt turn not observed');

    const notifier = makeNotifier();
    t.after(() => notifier.stop());
    notifier.start();
    await notifier.flush();
    // While in-flight, even advancing clock past graceMs must not alert.
    nowMs += 120_000;
    notifier.notifyWakeTargetChange();
    await notifier.flush();
    assert.equal(calls.length, 0, 'in-flight wake must suppress wake-fence alert');

    // In-flight clears -> grace clock starts at current nowMs (220_000).
    inFlight = false;
    notifier.notifyWakeTargetChange();
    await notifier.flush();
    assert.equal(calls.length, 0, 'first observation after in-flight clears must wait grace window');

    // Advance past graceMs -> actionable alert fires even though acceptsDefaultItem returned false.
    nowMs += 60_000;
    notifier.notifyWakeTargetChange();
    await notifier.flush();
    assert.equal(calls.length, 1);
    assert.equal(calls[0].args.includes('--reply-in-thread'), false);
    const alertMarkdown = argument(calls[0], '--markdown');
    assert.ok(alertMarkdown.includes('**[wake · fenced] stream:tools-alert-prod**'), alertMarkdown);
    assert.ok(alertMarkdown.includes('`orca-terminal`'), alertMarkdown);
    assert.ok(alertMarkdown.includes('/ws/tools-alert-prod'), alertMarkdown);
    assert.ok(alertMarkdown.includes('term_9befb3ea'), alertMarkdown);
    assert.ok(alertMarkdown.includes('Queued: `2`'), alertMarkdown);
    assert.ok(alertMarkdown.includes('Oldest alert wave'), alertMarkdown);
    assert.ok(alertMarkdown.includes('Orca prompt turn not observed'), alertMarkdown);
    assert.ok(alertMarkdown.includes('dealer queue status --mailbox stream:tools-alert-prod --json'), alertMarkdown);
    assert.ok(alertMarkdown.includes('dealer queue unfence --mailbox stream:tools-alert-prod --json'), alertMarkdown);

    const statePath = join(dir, 'lark-notify.json');
    const persisted = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.ok(persisted.activeWakeFences?.['stream:tools-alert-prod']);
    const firstThreadId = persisted.activeWakeFences['stream:tools-alert-prod'].threadId;
    const mtimeBeforeRestart = statSync(statePath).mtimeMs;

    // Restart with same fence -> zero duplicates and steady-state drain does not rewrite lark-notify.json.
    await notifier.stop();
    const restarted = makeNotifier();
    t.after(() => restarted.stop());
    restarted.start();
    await restarted.flush();
    assert.equal(calls.length, 1, 'restarted notifier must deduplicate already-notified fence');
    assert.equal(statSync(statePath).mtimeMs, mtimeBeforeRestart, 'steady-state drain must not rewrite lark-notify.json');

    // Clear wake fence -> replies in-thread with [wake · unfenced] and deletes empty activeWakeFences.
    store.clearWakeFence({ mailboxId: 'stream:tools-alert-prod' });
    await restarted.flush();
    assert.equal(calls.length, 2);
    assert.ok(calls[1].args.includes('--reply-in-thread'));
    assert.equal(argument(calls[1], '--message-id'), 'wf-msg-1');
    assert.ok(argument(calls[1], '--markdown').includes('**[wake · unfenced] stream:tools-alert-prod**'));
    const afterUnfence = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.equal(Object.hasOwn(afterUnfence, 'activeWakeFences'), false, 'empty activeWakeFences must be omitted');

    // Recurring fence with identical (bindingRevision, attemptCount, lastWakeError) re-notifies cleanly in a new thread.
    nowMs += 5_000;
    store.parkWakeDelivery('stream:tools-alert-prod', 'Orca prompt turn not observed');
    await restarted.flush();
    assert.equal(calls.length, 2);
    nowMs += 60_000;
    restarted.notifyWakeTargetChange();
    await restarted.flush();
    assert.equal(calls.length, 3, 'recurring fence after unfence must notify again');
    assert.equal(calls[2].args.includes('--reply-in-thread'), false);
    const afterRecur = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.notEqual(afterRecur.activeWakeFences['stream:tools-alert-prod'].threadId, firstThreadId);
    await restarted.stop();
  }

  // 3. Filter flags: notifyWakeFences=false, excludeMailboxes, explicit mailboxes, and readState validation.
  {
    const dir = join(root, 'filters');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    store.parkWakeDelivery('stream:a', 'err-a');
    store.parkWakeDelivery('stream:b', 'err-b');

    const disabledCalls: CommandRequest[] = [];
    const disabled = new LarkMailboxNotifier({
      store,
      stateDir: join(dir, 'disabled'),
      localNodeId: 'local',
      localMember: 'bob',
      config: { enabled: true, target: { chatId: 'c' }, notifyWakeFences: false, wakeFenceGraceMs: 0 },
      commandRunner: async call => { disabledCalls.push(call); return { stdout: '{"message_id":"x"}' }; },
    });
    t.after(() => disabled.stop());
    disabled.start();
    await disabled.flush();
    assert.equal(disabledCalls.length, 0);

    const excludedCalls: CommandRequest[] = [];
    const excluded = new LarkMailboxNotifier({
      store,
      stateDir: join(dir, 'excluded'),
      localNodeId: 'local',
      localMember: 'bob',
      config: { enabled: true, target: { chatId: 'c' }, excludeMailboxes: ['stream:a'], wakeFenceGraceMs: 0 },
      commandRunner: async call => { excludedCalls.push(call); return { stdout: '{"message_id":"y"}' }; },
    });
    t.after(() => excluded.stop());
    excluded.start();
    await excluded.flush();
    assert.equal(excludedCalls.length, 1);
    assert.ok(argument(excludedCalls[0], '--markdown').includes('stream:b'));

    const badStatePath = join(dir, 'bad-state.json');
    writeFileSync(badStatePath, JSON.stringify({
      schema: 'the-dealer-lark-notify/v1',
      cursorSequence: -1,
      deliveredItems: {},
      threadRoots: {},
      activeWakeFences: { 'stream:a': { fenceKey: '', threadId: 't', notifiedAt: '2026-01-01T00:00:00.000Z' } },
    }));
    assert.throws(() => new LarkMailboxNotifier({
      store, stateDir: dir, localNodeId: 'local', localMember: 'bob',
      config: { enabled: true, target: { chatId: 'c' }, statePath: badStatePath },
    }), /Invalid Lark notifier state/);
  }

  // 4. persist() preserves activeWakeFences threadRoots across the 1,024 settled cap so later unfence replies in-thread.
  {
    const dir = join(root, 'prune-fence-roots');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    store.parkWakeDelivery('stream:long-fence', 'stuck');
    const targetKey = JSON.stringify(['', '', '--chat-id', 'prune-fence-chat']);
    const fenceThreadId = 'wake-fence:stream:long-fence:1000';
    const seededRoots: Record<string, Record<string, unknown>> = {
      [fenceThreadId]: {
        messageId: 'fence-root-msg',
        targetKey,
        updatedAt: '2026-01-01T00:00:00.000Z',
      },
    };
    for (let i = 1; i <= 1030; i += 1) {
      seededRoots[`settled-${i}`] = {
        messageId: `settled-msg-${i}`,
        targetKey,
        updatedAt: new Date(Date.UTC(2026, 0, 2, 0, 0, i)).toISOString(),
      };
    }
    const fenceKey = createHash('sha256').update(JSON.stringify([0, 1, 'stuck'])).digest('hex').slice(0, 16);
    const statePath = join(dir, 'lark-notify.json');
    writeFileSync(statePath, JSON.stringify({
      schema: 'the-dealer-lark-notify/v1',
      cursorSequence: -1,
      deliveredItems: {},
      threadRoots: seededRoots,
      activeWakeFences: {
        'stream:long-fence': { fenceKey, threadId: fenceThreadId, notifiedAt: '2026-01-01T00:00:00.000Z' },
      },
    }));

    const calls: CommandRequest[] = [];
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      config: { enabled: true, target: { chatId: 'prune-fence-chat' }, wakeFenceGraceMs: 0 },
      commandRunner: async call => {
        calls.push(call);
        return { stdout: JSON.stringify({ data: { message_id: `prune-fence-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    // Trigger persist() with a normal message while 1,030 settled roots exist.
    store.enqueue([envelope('normal-trigger')]);
    await notifier.flush();
    const afterPrune = JSON.parse(readFileSync(statePath, 'utf8'));
    assert.equal(afterPrune.threadRoots[fenceThreadId]?.messageId, 'fence-root-msg', 'active wake-fence root must survive pruning');
    assert.equal(afterPrune.threadRoots['settled-1'], undefined);

    // Unfencing later still replies in-thread to fence-root-msg.
    store.clearWakeFence({ mailboxId: 'stream:long-fence' });
    await notifier.flush();
    const unfenceCall = calls.at(-1)!;
    assert.ok(unfenceCall.args.includes('--reply-in-thread'));
    assert.equal(argument(unfenceCall, '--message-id'), 'fence-root-msg');
    assert.ok(argument(unfenceCall, '--markdown').includes('**[wake · unfenced] stream:long-fence**'));
  }

  // 5. Real timer firing after short grace window and stop() timer cancellation.
  {
    const dir = join(root, 'real-timer');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    const calls: CommandRequest[] = [];
    let notified!: () => void;
    const waitNotified = new Promise<void>(resolve => { notified = resolve; });
    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      config: { enabled: true, target: { chatId: 'timer-chat' }, wakeFenceGraceMs: 30 },
      commandRunner: async call => {
        calls.push(call);
        notified();
        return { stdout: '{"message_id":"timer-msg"}' };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    store.parkWakeDelivery('stream:timer-test', 'delayed failure');
    await notifier.flush();
    assert.equal(calls.length, 0);
    let timeoutHandle: ReturnType<typeof setTimeout>;
    await Promise.race([
      waitNotified,
      new Promise<never>((_, reject) => {
        timeoutHandle = setTimeout(() => reject(new Error('Wake-fence grace timer never fired')), 2_000);
      }),
    ]);
    clearTimeout(timeoutHandle!);
    await notifier.flush();
    assert.equal(calls.length, 1);
    await notifier.stop();

    // Verify stop() cancels pending wakeFenceTimer so no send fires afterward.
    const stopCalls: CommandRequest[] = [];
    const stopper = new LarkMailboxNotifier({
      store,
      stateDir: join(dir, 'stop-cancel'),
      localNodeId: 'local',
      localMember: 'bob',
      config: { enabled: true, target: { chatId: 'timer-chat' }, wakeFenceGraceMs: 40 },
      commandRunner: async call => { stopCalls.push(call); return { stdout: '{"message_id":"should-not-send"}' }; },
    });
    stopper.start();
    await stopper.flush();
    await stopper.stop();
    await new Promise(resolve => setTimeout(resolve, 70));
    assert.equal(stopCalls.length, 0, 'stop() must cancel pending wake-fence grace timer');
  }

  // 6. Accepted wake-fence send followed by response loss / restart reuses the exact persisted idempotency key.
  {
    const dir = join(root, 'restart-idempotency');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    store.parkWakeDelivery('stream:idempotent-fence', 'send timed out');
    let nowMs = 500_000;
    const keys: string[] = [];
    let loseResponse = true;
    const makeNotifier = () =>
      new LarkMailboxNotifier({
        store,
        stateDir: dir,
        localNodeId: 'local',
        localMember: 'bob',
        now: () => nowMs,
        onError: () => {},
        config: { enabled: true, target: { chatId: 'idem-chat' }, wakeFenceGraceMs: 60_000, retryBaseMs: 60_000 },
        commandRunner: async call => {
          keys.push(argument(call, '--idempotency-key'));
          if (loseResponse) throw new Error('socket hang up after Lark accepted send');
          return { stdout: JSON.stringify({ data: { message_id: 'idem-msg-1' } }) };
        },
      });

    const first = makeNotifier();
    t.after(() => first.stop());
    first.start();
    await first.flush();
    assert.equal(keys.length, 0);
    nowMs += 60_000;
    first.notifyWakeTargetChange();
    await first.flush();
    assert.equal(keys.length, 1, 'initial send attempt must cross external boundary once grace elapses');
    const reservedState = JSON.parse(readFileSync(join(dir, 'lark-notify.json'), 'utf8'));
    assert.equal(reservedState.activeWakeFences['stream:idempotent-fence'].delivered, false);
    await first.stop();

    // Restart later with a completely different clock value -> MUST reuse the exact persisted idempotency key.
    nowMs += 300_000;
    loseResponse = false;
    const restarted = makeNotifier();
    t.after(() => restarted.stop());
    restarted.start();
    await restarted.flush();
    assert.equal(keys.length, 2);
    assert.equal(keys[1], keys[0], 'restarted notifier must reuse the persisted idempotency key after response loss');
    const committedState = JSON.parse(readFileSync(join(dir, 'lark-notify.json'), 'utf8'));
    assert.equal(committedState.activeWakeFences['stream:idempotent-fence'].delivered, undefined);
    await restarted.stop();
  }

  // 7. Clear-and-refence with identical (bindingRevision, attemptCount, lastWakeError) while another Lark send
  //    is in flight preserves BOTH the promised [wake · unfenced] reply and the recurring [wake · fenced] alert.
  {
    const dir = join(root, 'clear-and-refence-during-send');
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    store.parkWakeDelivery('stream:flap', 'Orca prompt turn not observed');
    const nowMs = 900_000;
    const calls: CommandRequest[] = [];
    let releaseBlocker: (() => void) | undefined;
    let blockerEntered!: () => void;
    const waitBlockerEntered = new Promise<void>(resolve => { blockerEntered = resolve; });

    const notifier = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      now: () => nowMs,
      config: { enabled: true, target: { chatId: 'flap-chat' }, wakeFenceGraceMs: 0 },
      commandRunner: async call => {
        calls.push(call);
        if (argument(call, '--markdown').includes('blocker-mail')) {
          blockerEntered();
          await new Promise<void>(resolve => { releaseBlocker = resolve; });
        }
        return { stdout: JSON.stringify({ data: { message_id: `flap-msg-${calls.length}` } }) };
      },
    });
    t.after(() => notifier.stop());
    notifier.start();
    await notifier.flush();
    assert.equal(calls.length, 1);
    assert.ok(argument(calls[0], '--markdown').includes('**[wake · fenced] stream:flap**'));

    // Start an unrelated Lark send and hold it in flight.
    store.enqueue([envelope('blocker-mail', { subject: 'blocker-mail' })]);
    await waitBlockerEntered;

    // While that send is awaited, clear the fence and immediately re-fence with the exact same error & binding.
    store.clearWakeFence({ mailboxId: 'stream:flap' });
    store.parkWakeDelivery('stream:flap', 'Orca prompt turn not observed');

    releaseBlocker!();
    await notifier.flush();

    // Expect: [0] initial fenced alert, [1] blocker-mail, [2] in-thread unfence reply to [0], [3] new fenced root!
    assert.equal(calls.length, 4, `expected 4 Lark calls, got ${calls.length}`);
    assert.ok(calls[2].args.includes('--reply-in-thread'));
    assert.equal(argument(calls[2], '--message-id'), 'flap-msg-1');
    assert.ok(argument(calls[2], '--markdown').includes('**[wake · unfenced] stream:flap**'));
    assert.equal(calls[3].args.includes('--reply-in-thread'), false);
    assert.ok(argument(calls[3], '--markdown').includes('**[wake · fenced] stream:flap**'));
    assert.notEqual(
      argument(calls[3], '--idempotency-key'),
      argument(calls[0], '--idempotency-key'),
      'recurring episode even at identical timestamp must use a distinct idempotency key',
    );
  }

  // 8. Replacing the notifier with excludeMailboxes or mailboxes:[] suppresses recovery unfence replies
  //    for previously persisted activeWakeFences while cleaning up the stale state entry.
  for (const replacementFilter of [
    { label: 'excludeMailboxes', patch: { excludeMailboxes: ['stream:later-excluded'] } },
    { label: 'empty-mailboxes', patch: { mailboxes: [] as string[] } },
  ]) {
    const dir = join(root, `filtered-unfence-${replacementFilter.label}`);
    const store = new MailboxStore(join(dir, 'mailbox.json'));
    t.after(() => store.close());
    store.parkWakeDelivery('stream:later-excluded', 'stuck');
    const calls1: CommandRequest[] = [];
    const notifier1 = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      config: { enabled: true, target: { chatId: 'filter-chat' }, wakeFenceGraceMs: 0 },
      commandRunner: async call => {
        calls1.push(call);
        return { stdout: '{"data":{"message_id":"orig-fence-root"}}' };
      },
    });
    notifier1.start();
    await notifier1.flush();
    assert.equal(calls1.length, 1);
    await notifier1.stop();

    const calls2: CommandRequest[] = [];
    const notifier2 = new LarkMailboxNotifier({
      store,
      stateDir: dir,
      localNodeId: 'local',
      localMember: 'bob',
      config: { enabled: true, target: { chatId: 'filter-chat' }, ...replacementFilter.patch, wakeFenceGraceMs: 0 },
      commandRunner: async call => {
        calls2.push(call);
        return { stdout: '{"data":{"message_id":"must-not-send"}}' };
      },
    });
    t.after(() => notifier2.stop());
    notifier2.start();
    await notifier2.flush();
    store.clearWakeFence({ mailboxId: 'stream:later-excluded' });
    await notifier2.flush();
    assert.equal(calls2.length, 0, `${replacementFilter.label} must suppress unfence reply after notifier replacement`);
    const cleaned = JSON.parse(readFileSync(join(dir, 'lark-notify.json'), 'utf8'));
    assert.equal(Object.hasOwn(cleaned, 'activeWakeFences'), false, 'filtered cleared fence entry must be cleaned up');
  }
});

test('DealerNodeRuntime notifies Lark on wake-fence transitions after both flushMailbox and claim release', async t => {
  const root = directory(t);
  const larkCalls: CommandRequest[] = [];
  let onLarkCall: (() => void) | undefined;
  let failSend = true;
  const waitNextLarkCall = () => {
    let timer: ReturnType<typeof setTimeout>;
    return Promise.race([
      new Promise<void>(resolve => { onLarkCall = () => { clearTimeout(timer); resolve(); }; }),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error('Expected Lark wake-fence notification never arrived')), 5_000);
      }),
    ]);
  };

  const runtime = await new DealerNodeRuntime({
    stateDir: join(root, 'state'),
    member: 'alice',
    profile: 'personal-dev',
    wakeupIdleCheck: async () => ({ idle: true }),
    commandRunner: async call => {
      if (call.command === 'lark-cli') {
        larkCalls.push(call);
        onLarkCall?.();
        onLarkCall = undefined;
        return { stdout: JSON.stringify({ data: { message_id: `rt-lark-${larkCalls.length}` } }) };
      }
      if (call.args[0] === 'orchestration' && call.args[1] === 'send') {
        if (failSend) throw new Error('Orca orchestration send timed out');
        return { stdout: JSON.stringify({ ok: true, result: { messageId: 'msg-rt-ok' } }) };
      }
      return { stdout: '{"ok":true}' };
    },
    patch: {
      gateMode: 'open',
      larkNotify: { enabled: true, command: 'lark-cli', target: { chatId: 'rt-chat' }, wakeFenceGraceMs: 0 },
    },
  }).start();
  t.after(() => runtime.stop());

  // Path A: flushMailbox parks a wake fence while inFlight is held; onTransition('fenced') after
  // inFlight.delete(id) triggers LarkMailboxNotifier immediately.
  const firstAlert = waitNextLarkCall();
  runtime.mailbox.enqueue([envelope('rt-flush-wave', { subject: 'Alert wave via flush' })], {
    mailboxId: 'stream:rt-flush',
    wakeTarget: {
      driver: 'orca-terminal',
      driverConfig: { workspacePath: '/ws/rt-flush', terminalHandle: 'term_flush' },
    },
  });
  await runtime.wakeups.flushMailbox('stream:rt-flush', { force: true });
  await firstAlert;
  await runtime.larkNotifier!.flush();
  assert.equal(larkCalls.length, 1);
  assert.ok(argument(larkCalls[0], '--markdown').includes('**[wake · fenced] stream:rt-flush**'));
  assert.ok(argument(larkCalls[0], '--markdown').includes('Orca orchestration send timed out'));

  failSend = false;
  const unfenceReply = waitNextLarkCall();
  runtime.mailbox.clearWakeFence({ mailboxId: 'stream:rt-flush' });
  await unfenceReply;
  await runtime.wakeups.waitUntilIdle();
  await runtime.larkNotifier!.flush();
  assert.equal(larkCalls.length, 2);
  assert.ok(larkCalls[1].args.includes('--reply-in-thread'));
  assert.equal(argument(larkCalls[1], '--message-id'), 'rt-lark-1');
  assert.ok(argument(larkCalls[1], '--markdown').includes('**[wake · unfenced] stream:rt-flush**'));

  // Path B: orca-spawn claim() suppresses during beginWakeDelivery/parkWakeDelivery, then
  // claim.dispose() emits onTransition('fenced') and immediately wakes LarkMailboxNotifier.
  runtime.mailbox.upsertWakeTarget('task:rt-claim', {
    driver: 'orca-terminal',
    driverConfig: { workspacePath: '/ws/rt-claim', terminalHandle: 'term_claim' },
  });
  const claim = runtime.wakeups.claim('task:rt-claim');
  const fenced = runtime.mailbox.beginWakeDelivery('task:rt-claim');
  runtime.mailbox.parkWakeDelivery('task:rt-claim', 'Spawn send timed out', fenced?.pendingDelivery?.deliveryToken);
  await runtime.larkNotifier!.flush();
  assert.equal(larkCalls.length, 2, 'active claim must suppress wake-fence notification');

  const claimAlert = waitNextLarkCall();
  claim.dispose();
  await claimAlert;
  await runtime.larkNotifier!.flush();
  assert.equal(larkCalls.length, 3);
  assert.ok(argument(larkCalls[2], '--markdown').includes('**[wake · fenced] task:rt-claim**'));
  assert.ok(argument(larkCalls[2], '--markdown').includes('Spawn send timed out'));
});
