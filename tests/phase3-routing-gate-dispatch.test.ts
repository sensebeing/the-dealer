import { createTestWakeupDrivers } from './helpers/wakeup-drivers.ts';
import { createFakeCodexAppServer } from './helpers/fake-codex-app-server.ts';
import { createOrcaWakeupDrivers } from '../packages/index.ts';
import test from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, readFile, realpath, rm, stat, writeFile } from 'node:fs/promises';
import os, { tmpdir } from 'node:os';
import { syncBuiltinESMExports } from 'node:module';
import { join } from 'node:path';
import { Kernel } from '../packages/kernel/index.ts';
import { generateNodeKeyPair, isRetryablePreEffectReceipt, isUnknownEffectReceipt, isUnattemptedOutboxItem, signEnvelope, signNodeCard, verifyEnvelope, verifyReceipt } from '../packages/core-types/index.ts';
import type { DeliveryReceipt, DispatchReceipt, EmitMessageInput, MessageEnvelope, NodeCard, NodeService, TransportService, ExecutorPlugin } from '../packages/core-types/index.ts';
import { createRouterPlugin } from '../packages/router/index.ts';
import { createGatePlugin, parseTrustedSenderSelector, readTrustedSendersSnapshot } from '../packages/gate/index.ts';
import type { NetworkGateService } from '../packages/gate/index.ts';
import { createDispatcherPlugin } from '../packages/dispatcher/index.ts';
import { createEmitterPlugin } from '../packages/emitter/index.ts';
import { createLocalAgentRouterPlugin, createLlmApiRouterPlugin } from '../packages/plugins-router/index.ts';
import { createDedupCasPolicyPlugin, DEDUP_CAS_DUPLICATE_DETAIL, DEDUP_CAS_AMBIGUOUS_DETAIL, isDedupCasDuplicateReceipt, isDurableQueuedReceipt, isConfirmedHandoffReceipt } from '../packages/plugins-policy/index.ts';
import { MailboxStore, WakeupRedriveService, buildTaskPreamble } from '../packages/mailbox/index.ts';
import { createInboxExecutorPlugin, createNotifyExecutorPlugin } from '../packages/plugins-executor/index.ts';
import { createAgentPtyExecutorPlugin } from '../packages/plugins-agent-host/index.ts';
import { createOrcaExecutorPlugin, createOrcaSpawnExecutorPlugin, createOrcaWaveExecutorPlugin, trustAntigravityWorkspace, SEA_CREATURE_POOL, pickSeaCreatureName } from '../packages/plugins-orca/index.ts';
import { checkOrcaWorkspaceIdle } from '../packages/plugins-orca/index.ts';
import { CommandNotStartedError, checkedCommand, runCommand } from '../packages/subprocess/index.ts';
import type { CommandRequest, CommandRunner } from '../packages/subprocess/index.ts';
import { createWebhookSourcePlugin, createPollWatermarkSourcePlugin, createScriptSourcePlugin } from '../packages/plugins-source/index.ts';

const sender = generateNodeKeyPair(), receiver = generateNodeKeyPair();
function card(keys = receiver, patch: Partial<NodeCard> = {}): NodeCard {
  return signNodeCard({ nodeId: keys.nodeId, networkId: 'test', revision: 1, identity: { member: 'ben', nodeName: 'worker' }, admissionMode: 'open', capabilities: { summary: 'Worker', skills: [{ id: 'ios', description: 'iOS debugging', tags: ['swift'], acceptedTypes: ['alert.crash'] }] }, runtimeState: { load: 'idle', activeTasks: 0, availableAgents: ['codex'] }, updatedAt: new Date().toISOString(), ...patch }, keys.privateKeyPem);
}
let counter = 0;
function envelope(patch: Partial<MessageEnvelope> = {}): MessageEnvelope {
  return signEnvelope({ id: `message-${++counter}`, traceId: 'trace', networkId: 'test', from: { nodeId: sender.nodeId, member: 'sender', nodeName: 'laptop' }, routing: { mode: 'auto' }, kind: 'task', subject: 'Investigate', body: 'Details', payload: {}, attachments: [], priority: 'normal', createdAt: new Date().toISOString(), ...patch }, sender.privateKeyPem);
}
function node(keys = receiver, peers: NodeCard[] = [card()]): NodeService {
  return { getSelfCard: networkId => card(keys, { networkId }), async updateSelfProfile() {}, listPeers: ({ networkId } = {}) => peers.filter(c => !networkId || c.networkId === networkId), resolveTarget: (selector, networkId) => peers.filter(c => c.networkId === networkId && (c.nodeId === selector || `member:${c.identity.member}` === selector || `${c.identity.member}@${c.identity.nodeName}` === selector)) };
}
async function setup(t: TestContext, options: { mode?: 'open' | 'dnd' | 'closed' | 'approval_required'; ledgerPath?: string; dndQueuePath?: string; maxDndItems?: number } = {}) {
  const kernel = new Kernel();
  kernel.ctx.provide('node', node());
  await kernel.use(createGatePlugin({ mode: options.mode ?? 'open', dndQueuePath: options.dndQueuePath, maxDndItems: options.maxDndItems }));
  await kernel.use(createDispatcherPlugin({ privateKeyPem: receiver.privateKeyPem, ledgerPath: options.ledgerPath }));
  const batches: readonly MessageEnvelope[][] = [];
  const calls = batches as MessageEnvelope[][];
  const executor: ExecutorPlugin = { name: 'capture', async execute(batch) { calls.push([...batch]); return { executor: 'capture', executionId: `execution-${calls.length}` }; } };
  kernel.ctx.services.dispatcher.registerExecutor(executor, {});
  t.after(() => kernel.stop());
  return { kernel, calls, executor, gate: kernel.ctx.services.gate as NetworkGateService, dispatcher: kernel.ctx.services.dispatcher };
}

test('standalone dispatcher reports a post-delivery policy failure and keeps the committed receipt', async t => {
  const { kernel, dispatcher, calls } = await setup(t);
  const failure = new Error('policy could not settle');
  const reported: unknown[] = [];
  const subscription = kernel.ctx.on('dispatcher/error', event => { reported.push(event); });
  t.after(() => subscription.dispose());
  dispatcher.registerPolicy({ name: 'settlement-failure', async process(message, next) {
    await next([message]);
    throw failure;
  } });
  const input = envelope();
  const receipt = await dispatcher.dispatch(input);
  const expected = { stage: 'post_delivery_policy', networkId: input.networkId,
    fromNodeId: input.from.nodeId, messageId: input.id, receipt, error: failure };
  assert.equal(receipt.stage, 'dispatched');
  assert.deepEqual(reported, [expected]);
  assert.deepEqual(dispatcher.getLastError(), expected);
  assert.deepEqual(await dispatcher.dispatch(input), receipt);
  assert.equal(calls.length, 1);
  assert.equal(reported.length, 1);
});

test('router explicit selectors, broadcast, capability tags/types and idle preference', async t => {
  const busy = card(generateNodeKeyPair(), { runtimeState: { load: 'busy', activeTasks: 1, availableAgents: [] } });
  const kernel = new Kernel(); kernel.ctx.provide('node', node(receiver, [card(), busy])); await kernel.use(createRouterPlugin()); t.after(() => kernel.stop());
  const router = kernel.ctx.services.router;
  assert.deepEqual((await router.route(envelope({ routing: { mode: 'auto', targets: [receiver.nodeId] } }))).targetNodeIds, [receiver.nodeId]);
  assert.equal((await router.route(envelope({ routing: { mode: 'auto', targets: ['member:ben'] } }))).mode, 'multicast');
  assert.equal((await router.route(envelope({ routing: { mode: 'auto', targets: ['ben@worker'] } }))).matchedBy, 'explicit');
  assert.equal((await router.route(envelope({ routing: { mode: 'broadcast' } }))).mode, 'broadcast');
  for (const message of [envelope({ routing: { mode: 'auto', targets: ['skill:swift'] } }), envelope({ payload: { area: 'ios' } }), envelope({ kind: 'alert.crash' })]) assert.deepEqual((await router.route(message)).targetNodeIds, [receiver.nodeId]);
  await assert.rejects(router.route(envelope({ routing: { mode: 'auto', targets: ['missing'] } })), /Unresolved/);
  await assert.rejects(router.route(envelope()), /No route/);
});

test('custom judges run by priority and official local/API judges validate candidate IDs', async t => {
  const kernel = new Kernel(); kernel.ctx.provide('node', node()); await kernel.use(createRouterPlugin()); t.after(() => kernel.stop());
  const seen: string[] = [];
  const local = createLocalAgentRouterPlugin({ priority: 10, judgeRunner: async prompt => { seen.push(prompt); return JSON.stringify({ mode: 'unicast', targetNodeIds: [receiver.nodeId], reason: 'skills' }); } });
  kernel.ctx.services.router.registerJudge({ name: 'null', priority: 20, async decide() { seen.push('first'); return null; } });
  const registration = kernel.ctx.services.router.registerJudge(local);
  assert.equal((await kernel.ctx.services.router.route(envelope())).matchedBy, 'local-agent-router');
  assert.equal(seen[0], 'first'); assert.match(seen[1], /iOS debugging/); assert.match(seen[1], /admissionMode/);
  registration.dispose();
  for (const provider of ['openai', 'anthropic', 'deepseek'] as const) {
    const api = createLlmApiRouterPlugin({ endpoint: 'https://example.test/chat', model: 'test', provider, fetchFn: async (_url, init) => {
      assert.match(String(init?.body), /Investigate/);
      const content = JSON.stringify({ mode: 'unicast', targetNodeIds: [receiver.nodeId], reason: 'match' });
      return Response.json(provider === 'anthropic' ? { content: [{ type: 'text', text: content }] } : { choices: [{ message: { content } }] });
    } });
    assert.equal((await api.decide(envelope(), [card()]))?.matchedBy, 'llm-api-router');
  }
  const bad = createLocalAgentRouterPlugin({ judgeRunner: async () => '{"mode":"unicast","targetNodeIds":["unknown"],"reason":"x"}' });
  await assert.rejects(bad.decide(envelope(), [card()]), /unknown/);
});

test('gate four modes, trusted approvals, DND drains, overrides and rejection history', async t => {
  const { gate, calls } = await setup(t, { mode: 'approval_required' });
  const message = envelope(); const verdict = await gate.evaluate(message); assert.equal(verdict.status, 'pending_approval');
  assert.equal((await gate.evaluate(message)).status, 'pending_approval'); assert.equal(gate.listPendingApprovals().length, 1);
  if (verdict.status !== 'pending_approval') throw new Error('Expected pending');
  await gate.approve(verdict.approvalId, { trustSender: true }); assert.equal(calls.length, 1);
  assert.equal((await gate.evaluate(envelope())).status, 'allow');
  assert.equal((await gate.evaluate(envelope({ networkId: 'other' }))).status, 'pending_approval');
  await gate.setMode('dnd');
  const stranger = signEnvelope({ ...envelope(), from: { nodeId: receiver.nodeId, member: 'stranger', nodeName: 'other' } }, receiver.privateKeyPem);
  assert.equal((await gate.evaluate(stranger)).status, 'queued_dnd');
  await gate.setMode('open'); assert.equal(calls.length, 2);
  await gate.setNetworkMode('test', 'closed');
  assert.equal((await gate.evaluate(stranger)).status, 'reject'); assert.equal(gate.listRejections().length, 1);
  await gate.setNetworkMode('test', 'dnd'); await gate.evaluate(signEnvelope({ ...stranger, id: 'dnd-2' }, receiver.privateKeyPem)); await gate.drainDnd(); assert.equal(calls.length, 2); await gate.setNetworkMode('test', 'open'); assert.equal(calls.length, 3);
  await gate.setNetworkMode('test', 'approval_required');
  const v = await gate.evaluate(envelope({ ...stranger, id: 'pending-reject' })); if (v.status !== 'pending_approval') throw new Error('Expected pending');
  await gate.reject(v.approvalId, 'no'); assert.equal(gate.listRejections().at(-1)?.reason, 'no');
  await assert.rejects(gate.approve(v.approvalId), /Unknown/);
});

test('gate hook and priority rules apply queue state and override trust', async t => {
  const { gate, kernel } = await setup(t);
  gate.registerRule({ name: 'low', priority: 1, async evaluate() { return { status: 'allow' }; } });
  gate.registerRule({ name: 'high', priority: 100, async evaluate() { return { status: 'pending_approval', approvalId: 'manual', reason: 'review' }; } });
  assert.equal((await gate.evaluate(envelope())).status, 'pending_approval'); assert.equal(gate.listPendingApprovals().length, 1);
  kernel.ctx.on('gate/evaluate', async () => ({ status: 'reject', code: 'blocked', reason: 'blocked' }));
  assert.equal((await gate.evaluate(envelope())).status, 'reject');
});

test('CAS dedup serializes concurrent equal versions, rejects stale and permits newer', async () => {
  const policy = createDedupCasPolicyPlugin(); let executions = 0;
  const next = async () => { executions++; await Promise.resolve(); return { stage: 'dispatched' as const }; };
  const message = envelope({ idempotencyKey: 'entity', payload: { claimVersion: 2 } });
  const results = await Promise.all([policy.process(message, next), policy.process(envelope({ ...message, id: 'different' }), next)]);
  assert.equal(executions, 1); assert.equal(results[1].stage, 'rejected');
  assert.equal(isDedupCasDuplicateReceipt(results[1]), false);
  const stale = await policy.process(envelope({ ...message, payload: { revision: 1 } }), next);
  assert.equal(isDedupCasDuplicateReceipt(stale), false);
  assert.equal((await policy.process(envelope({ ...message, payload: { claimVersion: 3 } }), next)).stage, 'dispatched');
  assert.equal(executions, 2);
  const invalid = await policy.process(envelope({ payload: { claimVersion: 'bad' } }), next);
  assert.equal(invalid.stage, 'rejected');
  assert.equal(invalid.executionReceipt?.handoff, 'unattempted');
});

test('CAS duplicate receipt classification excludes other outcomes and missing receipts', () => {
  for (const receipt of [
    { stage: 'rejected', detail: 'Node admission gate is closed' },
    { stage: 'rejected', detail: 'Invalid claim version' },
    { stage: 'dispatched' },
    { stage: 'failed', detail: DEDUP_CAS_DUPLICATE_DETAIL },
    null,
    undefined,
  ]) {
    assert.equal(isDedupCasDuplicateReceipt(receipt), false);
  }
});

test('dispatcher ledger survives restart and concurrent duplicate does not execute twice', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-ledger-')); t.after(() => rm(dir, { recursive: true, force: true }));
  const ledgerPath = join(dir, 'state.json');
  const first = await setup(t, { ledgerPath }); const message = envelope();
  await Promise.all([first.dispatcher.dispatch(message), first.dispatcher.dispatch(message)]); assert.equal(first.calls.length, 1);
  const second = await setup(t, { ledgerPath }); assert.equal((await second.dispatcher.dispatch(message)).stage, 'dispatched'); assert.equal(second.calls.length, 0);
  assert.match(await readFile(ledgerPath, 'utf8'), /dispatched/);
});

test('dispatcher replays legacy execution fences and re-evaluates stored pre-effect rejections', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-legacy-policy-receipt-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const ledgerPath = join(dir, 'ledger.json');
  const retryable = envelope();
  const unknown = envelope();
  const key = (message: MessageEnvelope) => JSON.stringify([message.networkId, message.from.nodeId, message.id]);
  await writeFile(ledgerPath, JSON.stringify({
    [key(retryable)]: {
      stage: 'rejected', executionReceipt: { executor: 'old-policy', executionId: retryable.id, handoff: 'rejected' },
    },
    [key(unknown)]: {
      stage: 'failed', executionReceipt: { executor: 'old-executor', executionId: unknown.id, handoff: 'unknown' },
    },
  }));
  const { dispatcher, calls } = await setup(t, { ledgerPath });
  assert.equal((await dispatcher.dispatch(retryable)).stage, 'dispatched');
  assert.equal((await dispatcher.dispatch(unknown)).executionReceipt?.handoff, 'unknown');
  assert.deepEqual(calls.map(batch => batch[0].id), [retryable.id]);
  const saved = JSON.parse(await readFile(ledgerPath, 'utf8'));
  assert.equal(saved[key(retryable)].stage, 'dispatched');
  assert.equal(saved[key(unknown)].stage, 'failed');
});

async function connected(t: TestContext) {
  const target = await setup(t); const origin = new Kernel();
  origin.ctx.provide('node', node(sender));
  const sent: MessageEnvelope[] = [];
  const deliver = async (networkId: string, bytes: Uint8Array) => {
    const payload = JSON.parse(Buffer.from(bytes).toString()); sent.push(payload.envelope);
    const result = await target.kernel.ctx.bail('transport/inbound', { networkId, senderNodeId: sender.nodeId, mode: 'unicast', payload });
    assert.ok(result); return result;
  };
  const transport: TransportService = {
    localNodeId: sender.nodeId, async mountNetwork() { throw new Error('unused'); }, async unmountNetwork() {}, listMountedNetworks: () => ['test'],
    sendUnicast: (networkId, _id, bytes) => deliver(networkId, bytes),
    async sendMulticast(networkId, ids, bytes) { return new Map(await Promise.all(ids.map(async id => [id, { ok: true as const, value: await deliver(networkId, bytes) }] as const))); },
    async broadcast(networkId, _topic, bytes) { await deliver(networkId, bytes); },
    async shareFile(path) { return { name: path, mimeType: 'text/plain', sizeBytes: 1, blake3Hash: 'hash', ticket: 'ticket' }; }, async fetchBlobToPath() {},
  };
  origin.ctx.provide('transport', transport); await origin.use(createRouterPlugin()); await origin.use(createEmitterPlugin({ privateKeyPem: sender.privateKeyPem })); t.after(() => origin.stop());
  const input: EmitMessageInput = { networkId: 'test', routing: { mode: 'unicast', targets: [receiver.nodeId] }, kind: 'task', subject: 'Task', body: 'Do it', payload: {} };
  return { ...target, origin, sent, input, emitter: origin.ctx.services.emitter };
}

test('emitter -> authenticated inbound -> gate -> dispatcher yields signed receipts and prepares signed attachments', async t => {
  const { emitter, origin, sent, input, calls, gate, kernel } = await connected(t);
  origin.ctx.on('emitter/prepare', (message, next) => next({ ...message, body: 'Prepared' }));
  const result = await emitter.emit({ ...input, filePaths: ['report.txt'] });
  assert.equal(result.receipts[0].stage, 'dispatched'); assert.ok(verifyReceipt(result.receipts[0])); assert.ok(verifyEnvelope(sent[0])); assert.equal(calls[0][0].body, 'Prepared'); assert.equal(sent[0].attachments.length, 1);
  for (const [mode, stage] of [['approval_required', 'pending_approval'], ['dnd', 'queued'], ['closed', 'rejected']] as const) { await gate.setMode(mode); assert.equal((await emitter.emit(input)).receipts[0].stage, stage); }
  const invalid = envelope(); invalid.body = 'tampered';
  const response = await kernel.ctx.bail('transport/inbound', { networkId: 'test', senderNodeId: sender.nodeId, mode: 'unicast', payload: { type: 'message.envelope', envelope: invalid } });
  const invalidSignature = JSON.parse(Buffer.from(response!).toString()) as DeliveryReceipt;
  assert.equal(invalidSignature.stage, 'rejected');
  assert.equal(isRetryablePreEffectReceipt(invalidSignature), false);
  const mismatch = await kernel.ctx.bail('transport/inbound', { networkId: 'other', senderNodeId: sender.nodeId, mode: 'unicast', payload: { type: 'message.envelope', envelope: envelope() } });
  const wrongNetwork = JSON.parse(Buffer.from(mismatch!).toString()) as DeliveryReceipt;
  assert.equal(wrongNetwork.stage, 'rejected');
  assert.equal(isRetryablePreEffectReceipt(wrongNetwork), false);
});

test('admission and policy rejections sign the evidence available before execution', async t => {
  const { kernel, gate, dispatcher, calls } = await setup(t);
  const inbound = async (message: MessageEnvelope): Promise<DeliveryReceipt> => {
    const reply = await kernel.ctx.bail('transport/inbound', {
      networkId: message.networkId, senderNodeId: sender.nodeId, mode: 'unicast',
      payload: { type: 'message.envelope', envelope: message },
    });
    const receipt = JSON.parse(Buffer.from(reply!).toString()) as DeliveryReceipt;
    assert.equal(verifyReceipt(receipt), true);
    return receipt;
  };
  const completed = envelope();
  assert.equal((await inbound(completed)).stage, 'dispatched');
  const invalid = await inbound({ ...completed, signature: 'invalid-signature' });
  assert.equal(invalid.stage, 'rejected');
  assert.equal(invalid.executionReceipt, undefined);
  assert.equal(isRetryablePreEffectReceipt(invalid), false);
  assert.equal(isUnattemptedOutboxItem({
    status: 'failed', envelope: completed, failedReceipts: { [invalid.fromNodeId]: invalid },
  }), false);
  const rule = dispatcher.registerPolicy({
    name: 'kind-deny',
    async process() { return { stage: 'rejected', detail: 'kind denied' }; },
  });
  const policyDenied = envelope();
  const typedPolicyRejection = await inbound(policyDenied);
  assert.deepEqual(typedPolicyRejection.executionReceipt, {
    executor: 'kind-deny', executionId: 'kind-deny:' + policyDenied.id, handoff: 'rejected',
    envelopeSignature: policyDenied.signature,
  });
  assert.equal(isRetryablePreEffectReceipt(typedPolicyRejection), true);
  rule.dispose();

  await gate.setMode('closed');
  const firstDenied = envelope();
  const firstRejection = await inbound(firstDenied);
  assert.equal(firstRejection.executionReceipt?.handoff, 'unattempted');
  assert.equal(firstRejection.executionReceipt?.envelopeSignature, firstDenied.signature);
  assert.equal(isRetryablePreEffectReceipt(firstRejection), true);
  const completedReplay = await inbound(completed);
  assert.equal(completedReplay.stage, 'dispatched');
  assert.equal(isRetryablePreEffectReceipt(completedReplay), false);
  const rejected = await inbound(policyDenied);
  assert.equal(rejected.stage, 'rejected');
  assert.equal(rejected.executionReceipt?.handoff, 'unattempted');
  assert.equal(isRetryablePreEffectReceipt(rejected), true);
  assert.equal(calls.length, 1);
});

test('all official executors deliver via Emitter using injected commands and notify inbox', async t => {
  const { emitter, dispatcher, input } = await connected(t); const requests: CommandRequest[] = [];
  const commandRunner: CommandRunner = async request => { requests.push(request); return { stdout: request.args[0] === 'worktree' && request.args[1] === 'create' ? JSON.stringify({ ok: true, result: { worktree: { path: '/tmp/isolated' } } }) : '{"ok":true}' }; };
  const dir = await mkdtemp(join(tmpdir(), 'dealer-inbox-')); t.after(() => rm(dir, { recursive: true, force: true }));
  const store = new MailboxStore(join(dir, 'mailbox.json'));
  const wakeup = new WakeupRedriveService({
    store,
    drivers: createTestWakeupDrivers({ commandRunner, idleCheck: async () => ({ idle: true }) }),
  });
  t.after(() => wakeup.stop());
  for (const executor of [createOrcaSpawnExecutorPlugin({ commandRunner }), createOrcaWaveExecutorPlugin({ runId: 'run-test', commandRunner, store, wakeup }), createAgentPtyExecutorPlugin({ commandRunner }), createNotifyExecutorPlugin({ inboxPath: join(dir, 'inbox.jsonl') })]) {
    dispatcher.registerExecutor(executor, {});
    const result = await emitter.emit({ ...input, payload: { executor: executor.name } }); assert.equal(result.receipts[0].stage, 'dispatched'); assert.equal(result.receipts[0].executionReceipt?.executor, executor.name);
  }
  assert.ok(requests.some(r => r.args.includes('--parent-worktree')));
  assert.ok(requests.some(r => r.args.includes('run:run-test')));
  assert.ok(requests.some(r => r.args.includes('--comment')));
  assert.equal(store.list({ mailboxId: 'stream:task' }).queuedCount, 1);
  assert.match(await readFile(join(dir, 'inbox.jsonl'), 'utf8'), /Task/);
});

test('orca-spawn honors receiver parent worktrees, explicit names and sea-creature naming', async () => {
  const requests: CommandRequest[] = [];
  const commandRunner: CommandRunner = async request => {
    requests.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { worktrees: [{ path: '/tmp/Nautilus' }, { displayName: 'Seahorse' }] },
        }),
      };
    }
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: '/tmp/child' } } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner,
    command: 'codex',
    cwd: '/workspace',
    orcaCommand: 'option-orca',
    namePrefix: 'option-prefix',
    seaCreatureNaming: true,
  });
  const context = { networkId: 'test', nodeId: receiver.nodeId, traceId: 'trace' };
  const createdArgs = () =>
    requests.find(r => r.args[0] === 'worktree' && r.args[1] === 'create')!.args;
  const flagValue = (args: readonly string[], flag: string) => args[args.indexOf(flag) + 1];

  await executor.execute(
    [envelope({ payload: { worktreeName: ' explicit ' } })],
    context,
    { parentWorktree: 'path:/ephemeral' },
  );
  assert.equal(flagValue(createdArgs(), '--parent-worktree'), 'path:/ephemeral');
  assert.equal(flagValue(createdArgs(), '--name'), 'explicit');
  assert.equal(requests.some(r => r.args[1] === 'list'), false);

  requests.length = 0;
  await executor.execute(
    [envelope({ payload: { seaCreatureNaming: true } })],
    context,
    { parentWorktree: 'path:/runtime' },
  );
  assert.equal(flagValue(createdArgs(), '--parent-worktree'), 'path:/runtime');
  assertSeaCreatureName(flagValue(createdArgs(), '--name'));
  assert.ok(requests.some(r => r.args[0] === 'worktree' && r.args[1] === 'list'));

  requests.length = 0;
  await executor.execute([envelope()], context, {
    seaCreatureNaming: false, namePrefix: ' runtime-prefix ', orcaCommand: ' runtime-orca ',
  });
  assert.match(flagValue(createdArgs(), '--name'), /^runtime-prefix-/);
  assert.equal(requests.some(r => r.args[1] === 'list'), false);
  assert.ok(requests.every(r => r.command === 'runtime-orca'));

  requests.length = 0;
  await executor.execute([envelope({ payload: { seaCreatureNaming: false } })], context, {
    seaCreatureNaming: true,
  });
  assert.match(flagValue(createdArgs(), '--name'), /^option-prefix-/);
  assert.equal(requests.some(r => r.args[1] === 'list'), false);

  requests.length = 0;
  await executor.execute([envelope({ payload: { seaCreatureNaming: true } })], context, {
    seaCreatureNaming: false,
  });
  assertSeaCreatureName(flagValue(createdArgs(), '--name'));
  assert.ok(requests.every(r => r.command === 'option-orca'));

  requests.length = 0;
  const fallback = createOrcaSpawnExecutorPlugin({ commandRunner, command: 'claude', cwd: '/workspace', seaCreatureNaming: false });
  await fallback.execute([envelope()], context, {});
  assert.equal(flagValue(createdArgs(), '--parent-worktree'), 'path:/workspace');
  assert.match(String(flagValue(createdArgs(), '--name')), /^dealer-/);

  requests.length = 0;
  await fallback.execute([envelope()], context, {
    seaCreatureNaming: true, orcaCommand: 'reloaded-orca',
  });
  assertSeaCreatureName(flagValue(createdArgs(), '--name'));
  assert.ok(requests.some(r => r.args[1] === 'list'));
  assert.ok(requests.every(r => r.command === 'reloaded-orca'));
});

test('orca-spawn runs orca inside a path parent worktree when no cwd is configured', async t => {
  const root = await mkdtemp(join(tmpdir(), 'dealer-parent-worktree-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const missingParent = join(root, 'harlequin');
  const requests: CommandRequest[] = [];
  const commandRunner: CommandRunner = async request => {
    requests.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { worktrees: [] } }) };
    }
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: '/tmp/child' } } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  const executor = createOrcaSpawnExecutorPlugin({ commandRunner, command: 'codex', seaCreatureNaming: true });
  const context = { networkId: 'test', nodeId: receiver.nodeId, traceId: 'trace' };
  const request = (name: string) =>
    requests.find(r => r.args[0] === 'worktree' && r.args[1] === name)!;
  const flagValue = (args: readonly string[], flag: string) => args[args.indexOf(flag) + 1];

  await executor.execute([envelope({ payload: { seaCreatureNaming: true } })], context, {
    parentWorktree: `path:${missingParent}`,
  });
  assert.equal(request('list').cwd, missingParent);
  assert.equal(request('create').cwd, missingParent);
  assert.equal(flagValue(request('create').args, '--parent-worktree'), `path:${missingParent}`);

  requests.length = 0;
  await executor.execute([envelope({ payload: { seaCreatureNaming: true } })], context, {});
  assert.equal(request('list').cwd, undefined);
  assert.equal(request('create').cwd, undefined);
  assert.equal(flagValue(request('create').args, '--parent-worktree'), 'active');

  requests.length = 0;
  await executor.execute(
    [envelope({ payload: { seaCreatureNaming: true, noParent: true, projectId: 'alter-service' } })],
    context,
    { projectRoots: { 'alter-service': missingParent } },
  );
  assert.equal(request('list').cwd, missingParent);
  assert.equal(request('create').cwd, missingParent);
  assert.equal(request('create').args.includes('--no-parent'), true);
  assert.equal(request('create').args.includes('--parent-worktree'), false);
});

function assertSeaCreatureName(name: string): void {
  const match = /^([a-z]+)-([1-9]\d{5})$/.exec(name);
  assert.ok(match, `Expected a creature with a six-digit suffix, got ${name}`);
  assert.ok(SEA_CREATURE_POOL.includes(match[1] as typeof SEA_CREATURE_POOL[number]));
}

test('sea-creature naming skips every active collision source before reserving a name', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-git-branches-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const git = (...args: string[]) => execFileSync('git', ['-C', dir, ...args], { stdio: 'ignore' });
  git('init', '--quiet');
  git('-c', 'user.name=dealer', '-c', 'user.email=dealer@example.test',
    '-c', 'commit.gpgsign=false', 'commit', '--allow-empty', '--quiet', '-m', 'init');
  git('branch', 'NAUTILUS-100003');
  git('branch', 'ben.xu/NAUTILUS-100004');
  const issuedNames = new Set(['NAUTILUS-100005']);
  let suffix = 0;
  const name = await pickSeaCreatureName({
    command: 'orca', cwd: dir, issuedNames,
    runner: async () => ({ stdout: JSON.stringify({ ok: true, result: { worktrees: [
      { path: '/scratch/NAUTILUS-100000' },
      { displayName: 'NAUTILUS-100001' },
      { branch: 'refs/heads/ben.xu/NAUTILUS-100002' },
    ] } }) }),
    randomBelow: max => max === SEA_CREATURE_POOL.length ? 0 : suffix++,
  });
  assert.equal(name, 'nautilus-100006');
  assert.ok(issuedNames.has(name));
  assertSeaCreatureName(name);
  const upper = await pickSeaCreatureName({
    command: 'orca', runner: cleanedWorktreeRunner([]), randomBelow: max => max - 1,
  });
  assert.equal(upper, `${SEA_CREATURE_POOL.at(-1)}-999999`);
});

test('sea-creature naming rejects invalid randomness, surfaces listing failure and bounds collision attempts', async () => {
  await assert.rejects(pickSeaCreatureName({
    command: 'orca', runner: async () => ({ stdout: '{"ok":false}' }),
  }), /Orca worktree listing failed/);
  let draws = 0;
  await assert.rejects(pickSeaCreatureName({
    command: 'orca', runner: cleanedWorktreeRunner([]), issuedNames: new Set(['nautilus-100000']),
    randomBelow: () => {
      draws += 1;
      return 0;
    },
  }), /Sea-creature worktree names exhausted/);
  assert.equal(draws, 20_000);
  for (const invalidMax of [SEA_CREATURE_POOL.length, 900_000]) {
    for (const invalidValue of [NaN, Infinity, -1, 0.5, invalidMax]) {
      const issuedNames = new Set<string>();
      await assert.rejects(pickSeaCreatureName({
        command: 'orca', runner: cleanedWorktreeRunner([]), issuedNames,
        randomBelow: max => max === invalidMax ? invalidValue : 0,
      }), { name: 'RangeError', message: `randomBelow(${invalidMax}) must return an integer in [0, ${invalidMax})` });
      assert.equal(issuedNames.size, 0, 'Invalid randomness must not reserve a malformed name');
    }
  }
});

test('command failures surface stdout when the CLI writes errors there', async () => {
  await assert.rejects(
    runCommand({
      command: process.execPath,
      args: ['-e', "process.stdout.write('orca JSON failure'); process.exit(2)"],
    }),
    /exited 2: .*orca JSON failure/,
  );
  await assert.rejects(
    checkedCommand(
      async () => ({ stdout: '{"ok":false,"error":"Missing repo selector"}', stderr: '', exitCode: 2 }),
      { command: 'orca', args: ['worktree', 'create'] },
    ),
    /orca exited 2: .*Missing repo selector/,
  );
  await assert.rejects(
    checkedCommand(
      async () => ({ stdout: 'stdout noise', stderr: 'stderr wins', exitCode: 1 }),
      { command: 'orca', args: ['worktree', 'list'] },
    ),
    /orca exited 1: stderr wins$/,
  );
});

test('trustAntigravityWorkspace records workspace paths atomically and idempotently', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-agy-settings-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const settingsPath = join(dir, 'settings.json');
  const workspacePath = join(dir, 'workspace');
  await mkdir(workspacePath);
  await writeFile(settingsPath, JSON.stringify({ theme: 'dark', trustedWorkspaces: ['/already-trusted', 42] }));
  trustAntigravityWorkspace(workspacePath, settingsPath);
  trustAntigravityWorkspace(workspacePath, settingsPath);
  const resolved = await realpath(workspacePath);
  const expected = resolved === workspacePath ? [workspacePath] : [workspacePath, resolved];
  const settings = JSON.parse(await readFile(settingsPath, 'utf8'));
  assert.equal(settings.theme, 'dark');
  assert.deepEqual(settings.trustedWorkspaces, ['/already-trusted', ...expected]);
  assert.equal((await stat(settingsPath)).mode & 0o777, 0o600);

  trustAntigravityWorkspace('/missing/workspace', settingsPath);
  const extended = JSON.parse(await readFile(settingsPath, 'utf8'));
  assert.deepEqual(extended.trustedWorkspaces, ['/already-trusted', ...expected, '/missing/workspace']);

  await writeFile(settingsPath, JSON.stringify({ trustedWorkspaces: 'invalid' }));
  trustAntigravityWorkspace(workspacePath, settingsPath);
  const normalized = JSON.parse(await readFile(settingsPath, 'utf8'));
  assert.deepEqual(normalized.trustedWorkspaces, expected);
});

test('orca-spawn launches an interactive antigravity terminal and injects the task preamble', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-agy-run-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const settingsPath = join(dir, 'settings.json');
  const requests: CommandRequest[] = [];
  let waitFails = false;
  const commandRunner: CommandRunner = async request => {
    requests.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: dir } } }) };
    }
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            outcome: { kind: 'terminal', handle: 'term-agy' },
          },
        }),
      };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { terminal: { handle: 'term-agy' } } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'wait' && waitFails) {
      throw new Error('wait timed out');
    }
    if (request.args[1] === 'ps') return { stdout: JSON.stringify({ ok: true, result: { worktrees: [{ path: dir, worktreeId: 'root', unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }] } }) };
    if (request.args[1] === 'list') return { stdout: JSON.stringify({ ok: true, result: { terminals: [{ handle: 'term-agy', connected: true, writable: true, agentIdentity: 'antigravity', preview: '>' }] } }) };
    return { stdout: '{"ok":true}' };
  };
  const store = new MailboxStore(join(dir, 'mailbox.json'));
  const executor = createOrcaSpawnExecutorPlugin({ commandRunner, command: 'codex', store });
  const context = { networkId: 'test', nodeId: receiver.nodeId, traceId: 'trace' };
  const commandNames = () => requests.map(r => `${r.args[0]} ${r.args[1]}`);
  const flagValue = (args: readonly string[], flag: string) => args[args.indexOf(flag) + 1];

  const first = envelope({
    payload: {
      interactive: true,
      workspaceComment: 'dealer: antigravity',
    },
  });
  await executor.execute(
    [first],
    context,
    { interactiveCommand: 'agy --dangerously-skip-permissions', agySettingsPath: settingsPath },
  );
  assert.deepEqual(commandNames(), [
    'worktree create',
    'agent launch',
    'worktree set',
    'terminal wait',
    'worktree ps',
    'terminal list',
    'terminal wait',
    'terminal send',
  ]);
  assert.equal(flagValue(requests[1].args, '--agent'), 'antigravity');
  assert.equal(flagValue(requests[1].args, '--surface'), 'terminal');
  assert.equal(requests[1].args.includes('--prompt'), false);
  assert.equal(flagValue(requests[2].args, '--comment'), 'dealer: antigravity');
  assert.equal(flagValue(requests[3].args, '--timeout-ms'), '25000');
  assert.equal(flagValue(requests[7].args, '--terminal'), 'term-agy');
  assert.equal(
    flagValue(requests[7].args, '--text'),
    buildTaskPreamble(`task:${first.id}`, first.id, undefined, first.body || first.subject),
  );
  assert.ok(flagValue(requests[7].args, '--text').startsWith('Details — Dealer Task dispatched to mailbox '));
  assert.ok(requests[7].args.includes('--enter'));
  assert.equal(flagValue(requests[7].args, '--wait-submit'), '15');
  const trusted = JSON.parse(await readFile(settingsPath, 'utf8')).trustedWorkspaces;
  assert.ok(trusted.includes(dir));

  requests.length = 0;
  waitFails = true;
  await executor.execute(
    [envelope({ payload: { interactive: true } })],
    context,
    { interactiveCommand: 'agy', agySettingsPath: settingsPath },
  );
  assert.deepEqual(commandNames(), ['worktree create', 'terminal create', 'terminal wait']);

  requests.length = 0;
  const untrustedSettings = join(dir, 'untrusted.json');
  await executor.execute(
    [envelope({ payload: { interactive: true, trustAntigravity: false } })],
    context,
    { agySettingsPath: untrustedSettings },
  );
  assert.equal(existsSync(untrustedSettings), false);
  assert.deepEqual(commandNames(), ['worktree create', 'agent launch', 'terminal wait']);

  requests.length = 0;
  await executor.execute([envelope({ payload: {} })], context, {});
  assert.deepEqual(commandNames(), ['worktree create', 'terminal create']);
  const agentCommand = String(flagValue(requests[1].args, '--command'));
  assert.match(agentCommand, /^'codex' 'exec'/);
  assert.match(agentCommand, /Investigate/);
});

test('orca-spawn payload.interactive selects the mailbox TUI path', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-interactive-flag-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const requests: CommandRequest[] = [];
  const commandRunner: CommandRunner = async request => {
    requests.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: dir } } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      return {
        stdout: JSON.stringify({ ok: true, result: { terminal: { handle: 'term-interactive' } } }),
      };
    }
    if (request.args[1] === 'ps') return { stdout: JSON.stringify({ ok: true, result: { worktrees: [{ path: dir, worktreeId: 'root', unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }] } }) };
    if (request.args[1] === 'list') return { stdout: JSON.stringify({ ok: true, result: { terminals: [{ handle: 'term-interactive', connected: true, writable: true, agentIdentity: 'antigravity', preview: '>' }] } }) };
    return { stdout: '{"ok":true}' };
  };
  const store = new MailboxStore(join(dir, 'mailbox.json'));
  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner,
    command: 'codex',
    store,
  });
  const message = envelope({
    payload: { interactive: true, wakeupHint: 'Investigate the flaky suite' },
  });
  const context = { networkId: 'test', nodeId: receiver.nodeId, traceId: 'trace' };

  await executor.execute([message], context, {
    interactiveCommand: 'agy',
    agySettingsPath: join(dir, 'settings.json'),
  });

  const flagValue = (args: readonly string[], flag: string) => args[args.indexOf(flag) + 1];
  const created = requests.find(r => r.args[0] === 'terminal' && r.args[1] === 'create')!;
  assert.equal(flagValue(created.args, '--command'), 'agy');
  const mailboxId = `task:${message.id}`;
  const queued = store.list({ mailboxId }).items;
  assert.equal(queued.length, 1);
  assert.deepEqual(queued[0].envelope, message);
  const sent = requests.find(r => r.args[0] === 'terminal' && r.args[1] === 'send')!;
  const preamble = buildTaskPreamble(mailboxId, message.id, undefined, message.body || message.subject);
  assert.equal(flagValue(sent.args, '--text'), preamble);
  assert.ok(preamble.startsWith('Details — Dealer Task dispatched to mailbox '));
  assert.equal(/[\r\n]/.test(preamble), false);
  assert.equal(store.getWakeTarget(mailboxId)!.pendingWake, false);

  requests.length = 0;
  const standalone = createOrcaSpawnExecutorPlugin({ commandRunner, command: 'codex' });
  await assert.rejects(
    standalone.execute(
      [envelope({ payload: { interactive: true, wakeupHint: 'Standalone hint' } })],
      context,
      { interactiveCommand: 'agy', agySettingsPath: join(dir, 'settings.json') },
    ),
    /durable mailbox store/,
  );
  assert.deepEqual(requests, []);
});

test('orca-spawn ignores inbound command and settings authority and prefers receiver cwd', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-receiver-authority-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const requests: CommandRequest[] = [];
  const commandRunner: CommandRunner = async request => {
    requests.push(request);
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      return { stdout: '{"ok":true,"result":{"terminal":{"handle":"term-authority"}}}' };
    }
    return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: dir } } }) };
  };
  const senderSettings = join(dir, 'sender-settings.json');
  const optionSettings = join(dir, 'option-settings.json');
  const runtimeSettings = join(dir, 'runtime-settings.json');
  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner,
    cwd: '/receiver/options',
    noParent: true,
    interactiveCommand: 'receiver-options-command',
    agySettingsPath: optionSettings,
    store: new MailboxStore(join(dir, 'mailbox.json')),
  });
  const input = envelope({ payload: {
    interactive: true,
    interactiveCommand: 'sender-controlled-command',
    agySettingsPath: senderSettings,
    repoPath: '/sender/repo',
    cwd: '/sender/cwd',
    parentWorktree: 'path:/sender/worktree',
  } });
  const context = { networkId: 'test', nodeId: receiver.nodeId, traceId: 'trace' };
  await executor.execute([input], context, {
    cwd: '/receiver/runtime',
    parentWorktree: 'path:/receiver/parent',
    interactiveCommand: 'receiver-runtime-command',
    agySettingsPath: runtimeSettings,
  });
  assert.equal(requests[0].cwd, '/receiver/runtime');
  assert.equal(requests[0].args[requests[0].args.indexOf('--parent-worktree') + 1], 'path:/receiver/parent');
  assert.equal(requests[0].args.includes('--no-parent'), false);
  assert.equal(requests[1].args[requests[1].args.indexOf('--command') + 1], 'receiver-runtime-command');
  assert.ok(JSON.parse(await readFile(runtimeSettings, 'utf8')).trustedWorkspaces.includes(dir));
  assert.equal(existsSync(optionSettings), false);
  assert.equal(existsSync(senderSettings), false);

  requests.length = 0;
  await executor.execute([envelope({ payload: input.payload })], context, {});
  assert.equal(requests[0].cwd, '/receiver/options');
  assert.ok(requests[0].args.includes('--no-parent'));
  assert.equal(requests[0].args.includes('--parent-worktree'), false);
  assert.equal(requests[1].args[requests[1].args.indexOf('--command') + 1], 'receiver-options-command');
  assert.ok(JSON.parse(await readFile(optionSettings, 'utf8')).trustedWorkspaces.includes(dir));
  assert.equal(existsSync(senderSettings), false);

  requests.length = 0;
  await createOrcaSpawnExecutorPlugin({ commandRunner }).execute(
    [envelope({ payload: { repoPath: '/loopback/repo', cwd: '/sender/cwd', parentWorktree: 'path:/sender/parent' } })], context, {},
  );
  assert.equal(requests[0].cwd, undefined);
  assert.equal(requests[0].args[requests[0].args.indexOf('--parent-worktree') + 1], 'active');
  requests.length = 0;
  await assert.rejects(
    createOrcaSpawnExecutorPlugin({ commandRunner }).execute(
      [envelope({ payload: { noParent: true, repoPath: '/sender/repo', cwd: '/sender/cwd' } })], context, {},
    ),
    /Top-level Orca worktree requires receiver cwd or bound projectId/,
  );
  assert.equal(requests.length, 0);
});

test('webhook, watermark poller and JSON-lines script run end-to-end through emitter', async t => {
  const { emitter, input, calls } = await connected(t);
  const webhook = createWebhookSourcePlugin({ bearerToken: 'secret' }); await webhook.start(emitter); t.after(() => webhook.stop());
  const addr = webhook.address(); assert.ok(addr && typeof addr === 'object'); const url = `http://127.0.0.1:${addr.port}/`;
  assert.equal((await fetch(url, { method: 'POST', body: JSON.stringify(input) })).status, 401);
  const response = await fetch(url, { method: 'POST', headers: { authorization: 'Bearer secret' }, body: JSON.stringify(input) }); assert.equal(response.status, 200); assert.equal(calls.length, 1);
  const saved: number[] = [];
  const poller = createPollWatermarkSourcePlugin({ initialCursor: 0, poll: async cursor => ({ items: cursor === 0 ? [1, 2] : [], cursor: 2 }), toInput: item => ({ ...input, idempotencyKey: `poll-${item}` }), saveCursor: async cursor => { saved.push(cursor); } });
  await poller.start(emitter); await Promise.all([poller.pollOnce(), poller.pollOnce()]); assert.equal(poller.getCursor(), 2); assert.deepEqual(saved, [2]); assert.equal(calls.length, 3); await poller.stop();
  const script = createScriptSourcePlugin({ command: 'fixture', commandRunner: async () => ({ stdout: JSON.stringify(input) + '\n' + JSON.stringify(input) }) }); await script.start(emitter); await script.stop(); assert.equal(calls.length, 5);
});

test('scheduled watermark source polls immediately when an interval is configured', async () => {
  let polls = 0;
  const poller = createPollWatermarkSourcePlugin({
    initialCursor: 0,
    poll: async cursor => {
      polls++;
      return { items: [], cursor };
    },
    toInput: () => ({ networkId: 'test', routing: { mode: 'auto' }, kind: 'task', subject: '', body: '', payload: {} }),
    intervalMs: 60000,
  });
  const emitter = { async emit() { throw new Error('unused'); }, registerSource() { throw new Error('unused'); } };
  await poller.start(emitter);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(polls, 1);
  await poller.stop();
  assert.equal(polls, 1);
});

test('CAS watermarks persist reserved versions across restarts and reject corrupted stores', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-watermarks-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const watermarksPath = join(dir, 'dedup-watermarks.json');
  const message = envelope({ idempotencyKey: 'persistent-entity', payload: { claimVersion: 4 } });
  let executions = 0;
  const dispatch = async () => {
    executions++;
    return { stage: 'dispatched' as const };
  };
  const first = createDedupCasPolicyPlugin({ watermarksPath });
  assert.equal((await first.process(message, dispatch)).stage, 'dispatched');
  assert.equal((await stat(watermarksPath)).mode & 0o777, 0o600);
  assert.deepEqual(Object.values(JSON.parse(await readFile(watermarksPath, 'utf8'))), [{ revision: 4, status: 'settled' }]);
  const second = createDedupCasPolicyPlugin({ watermarksPath });
  assert.equal((await second.process(envelope({ ...message, id: 'after-restart' }), dispatch)).stage, 'rejected');
  assert.equal(executions, 1);
  assert.equal((await second.process(envelope({ ...message, id: 'newer', payload: { claimVersion: 5 } }), dispatch)).stage, 'dispatched');
  assert.equal(executions, 2);
  const reserved = createDedupCasPolicyPlugin({ watermarksPath });
  await assert.rejects(
    reserved.process(envelope({ ...message, id: 'ambiguous', payload: { claimVersion: 6 } }), async () => {
      throw new Error('unknown external outcome');
    }),
    /unknown external outcome/,
  );
  const restarted = createDedupCasPolicyPlugin({ watermarksPath });
  assert.equal((await restarted.process(envelope({ ...message, id: 'replay', payload: { claimVersion: 6 } }), dispatch)).stage, 'rejected');
  assert.equal(executions, 2);
  for (const corrupt of [JSON.stringify({ key: -1 }), JSON.stringify({ key: 1.5 }), JSON.stringify({ key: 'x' }), JSON.stringify([1]), 'null', 'not json']) {
    await writeFile(watermarksPath, corrupt);
    assert.throws(() => createDedupCasPolicyPlugin({ watermarksPath }), /Invalid dedup watermark store/);
  }
});

test('poll source attempts later items after an early failure and retains the batch cursor', async () => {
  const deliveryReceipt = (item: number, stage: DeliveryReceipt['stage']): DeliveryReceipt => ({
    messageId: `message-${item}`,
    networkId: 'test',
    fromNodeId: receiver.nodeId,
    stage,
    updatedAt: new Date().toISOString(),
    signature: 'signature',
  });
  const runPoll = async (
    emit: (item: number) => Promise<{ messageId: string; traceId: string; receipts: DeliveryReceipt[] }>,
  ) => {
    const attempts: number[] = [];
    const saved: number[] = [];
    const poller = createPollWatermarkSourcePlugin({
      initialCursor: 0,
      poll: async () => ({ items: [1, 2, 3], cursor: 3 }),
      toInput: item => ({
        networkId: 'test',
        routing: { mode: 'auto' },
        kind: 'task',
        subject: '',
        body: '',
        payload: {},
        idempotencyKey: `poll-${item}`,
      }),
      saveCursor: async cursor => {
        saved.push(cursor);
      },
    });
    const emitter = {
      async emit(input: EmitMessageInput) {
        const item = Number(input.idempotencyKey!.slice('poll-'.length));
        attempts.push(item);
        return emit(item);
      },
      registerSource() {
        throw new Error('unused');
      },
    };
    await poller.start(emitter);
    return { attempts, saved, poller };
  };
  const thrown = await runPoll(async item => {
    if (item === 1) {
      throw new Error('item one offline');
    }
    return { messageId: `message-${item}`, traceId: 'trace', receipts: [deliveryReceipt(item, 'dispatched')] };
  });
  await assert.rejects(thrown.poller.pollOnce(), /item one offline/);
  assert.deepEqual(thrown.attempts, [1, 2, 3]);
  assert.equal(thrown.poller.getCursor(), 0);
  assert.deepEqual(thrown.saved, []);
  await thrown.poller.stop();

  const rejected = await runPoll(async item => ({
    messageId: `message-${item}`,
    traceId: 'trace',
    receipts: [deliveryReceipt(item, item === 2 ? 'rejected' : 'dispatched')],
  }));
  await assert.rejects(rejected.poller.pollOnce(), /cursor retained/);
  assert.deepEqual(rejected.attempts, [1, 2, 3]);
  assert.equal(rejected.poller.getCursor(), 0);
  assert.deepEqual(rejected.saved, []);
  await rejected.poller.stop();
});

test('per-item cursor mode persists converged progress immediately and retains failed items', async () => {
  const stages: Record<number, DeliveryReceipt['stage']> = {
    1: 'dispatched',
    2: 'rejected',
    3: 'failed',
    4: 'dispatched',
  };
  const attempts: number[] = [];
  const saved: { baseline: number; last: number }[] = [];
  const emitter = {
    async emit(input: EmitMessageInput) {
      const item = Number(input.idempotencyKey!.slice('poll-'.length));
      attempts.push(item);
      const stage = stages[item];
      if (stage === 'failed') {
        throw new Error('item three offline');
      }
      return {
        messageId: `message-${item}`,
        traceId: 'trace',
        receipts: [
          {
            messageId: `message-${item}`,
            networkId: 'test',
            fromNodeId: receiver.nodeId,
            stage,
            updatedAt: new Date().toISOString(),
            signature: 'signature',
          } satisfies DeliveryReceipt,
        ],
      };
    },
    registerSource() {
      throw new Error('unused');
    },
  };
  const poller = createPollWatermarkSourcePlugin<number, { baseline: number; last: number }>({
    initialCursor: { baseline: 0, last: 0 },
    poll: async () => ({ items: [1, 2, 3, 4], cursor: { baseline: 9, last: 0 } }),
    toInput: item => ({
      networkId: 'test',
      routing: { mode: 'auto' },
      kind: 'task',
      subject: '',
      body: '',
      payload: {},
      idempotencyKey: `poll-${item}`,
    }),
    advanceItemCursor: (cursor, item, receipts) =>
      receipts.some(receipt => receipt.stage === 'failed')
        ? undefined
        : { baseline: cursor.baseline, last: item },
    saveCursor: async cursor => {
      saved.push(structuredClone(cursor));
    },
  });
  await poller.start(emitter);
  await assert.rejects(poller.pollOnce(), /item three offline/);
  assert.deepEqual(attempts, [1, 2, 3, 4]);
  assert.deepEqual(saved, [
    { baseline: 9, last: 0 },
    { baseline: 9, last: 1 },
    { baseline: 9, last: 2 },
    { baseline: 9, last: 4 },
  ]);
  assert.deepEqual(poller.getCursor(), { baseline: 9, last: 4 });
  await poller.stop();
});

test('poll cursor remains unchanged on failed delivery and agent process nonzero is failure', async () => {
  const poller = createPollWatermarkSourcePlugin({ initialCursor: 0, poll: async () => ({ items: [1], cursor: 1 }), toInput: () => ({ networkId: 'test', routing: { mode: 'auto' }, kind: 'task', subject: '', body: '', payload: {} }) });
  await poller.start({ async emit() { throw new Error('offline'); }, registerSource() { throw new Error('unused'); } });
  await assert.rejects(poller.pollOnce(), /offline/); assert.equal(poller.getCursor(), 0); await poller.stop();
  const executor = createAgentPtyExecutorPlugin({ commandRunner: async () => ({ stdout: '', exitCode: 1 }) });
  await assert.rejects(executor.execute([envelope()], { networkId: 'test', nodeId: receiver.nodeId, traceId: 't' }, {}), /exited 1/);
});

test('signing-key mismatch is rejected before executor side effects', async t => {
  const kernel = new Kernel(); kernel.ctx.provide('node', node());
  await kernel.use(createGatePlugin({ mode: 'open' })); await kernel.use(createDispatcherPlugin({ privateKeyPem: sender.privateKeyPem })); t.after(() => kernel.stop());
  let count = 0;
  kernel.ctx.services.dispatcher.registerExecutor({ name: 'test', async execute() { count++; return { executor: 'test', executionId: 'x' }; } }, {});
  await assert.rejects(kernel.ctx.bail('transport/inbound', { networkId: 'test', senderNodeId: sender.nodeId, mode: 'unicast', payload: { type: 'message.envelope', envelope: envelope() } }), /key does not match/);
  assert.equal(count, 0);
});

test('dispatcher failed execution is recorded and not automatically replayed', async t => {
  const { dispatcher } = await setup(t); let count = 0;
  dispatcher.registerExecutor({ name: 'failing', async execute() { count++; throw new Error('external outcome unknown'); } }, {});
  const message = envelope({ payload: { executor: 'failing' } });
  await assert.rejects(dispatcher.dispatch(message), /external outcome/);
  assert.equal((await dispatcher.dispatch(message)).stage, 'failed'); assert.equal(count, 1);
  await assert.rejects(dispatcher.dispatch(envelope({ payload: { executor: 'missing' } })), /unavailable/);
});

test('DND opening respects network overrides, concurrent approvals execute once, rules fail closed', async t => {
  const { gate, calls } = await setup(t, { mode: 'dnd' });
  await gate.setNetworkMode('other', 'dnd');
  await gate.evaluate(envelope()); await gate.evaluate(envelope({ networkId: 'other' }));
  await gate.setMode('open'); assert.equal(calls.length, 1);
  await gate.setNetworkMode('other', 'open'); assert.equal(calls.length, 2);
  await gate.setMode('approval_required'); const verdict = await gate.evaluate(envelope());
  assert.equal(verdict.status, 'pending_approval'); if (verdict.status !== 'pending_approval') return;
  const results = await Promise.allSettled([gate.approve(verdict.approvalId), gate.approve(verdict.approvalId)]);
  assert.equal(results.filter(r => r.status === 'fulfilled').length, 1); assert.equal(calls.length, 3);
  gate.registerRule({ name: 'broken', priority: 1, async evaluate() { throw new Error('policy unavailable'); } });
  await assert.rejects(gate.evaluate(envelope()), /policy unavailable/);
});

test('emitter broadcast and multicast paths preserve signed payload and validate receipts', async t => {
  const { emitter, input, origin, sent } = await connected(t);
  const broadcast = await emitter.emit({ ...input, routing: { mode: 'broadcast', topic: 'alerts' } }); assert.deepEqual(broadcast.receipts, []);
  // A custom decision exercises multicast transport even with a single unique destination.
  origin.ctx.services.router.registerJudge({ name: 'multi', priority: 1, async decide() { return { mode: 'multicast', targetNodeIds: [receiver.nodeId], matchedBy: 'multi', reason: 'test' }; } });
  assert.equal((await emitter.emit({ ...input, routing: { mode: 'auto' } })).receipts.length, 1); assert.ok(sent.every(verifyEnvelope));
  const transport = origin.ctx.services.transport; const original = transport.sendUnicast;
  transport.sendUnicast = async (network, target, frame) => {
    const receipt = JSON.parse(Buffer.from(await original(network, target, frame)).toString()); receipt.messageId = 'unrelated'; return Buffer.from(JSON.stringify(receipt));
  };
  await assert.rejects(emitter.emit(input), /Invalid or mismatched/);
});

test('Orca idle inspection includes child workspaces and rejects truncated inventories', async () => {
  let busy = true, truncated = false;
  const runner: CommandRunner = async request => request.args[0] === 'terminal' ? { stdout: JSON.stringify(request.args[1] === 'list' ? { ok: true, result: { terminals: [{ handle: 'term-test', connected: true, writable: true }] } } : { ok: true }) } : ({ stdout: JSON.stringify({ ok: true, result: { truncated, worktrees: [
    { path: '/workspace', worktreeId: 'parent', childWorktreeIds: ['child'], unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
    { path: '/child', worktreeId: 'child', childWorktreeIds: [], unverifiableTerminalCount: 0, agents: [{ state: busy ? 'working' : 'done' }] },
  ] } }) });
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', '/workspace')).idle, false);
  busy = false;
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', '/workspace')).idle, true);
  truncated = true;
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', '/workspace')).idle, false);
});

test('Orca idle inspection requires empty composers and authoritative agent readiness', async () => {
  let lastLine = '>\n────────\n  ⏵⏵ bypass permissions on';
  let waitOk = false;
  let waits = 0;
  const runner: CommandRunner = async request => {
    if (request.args[0] === 'worktree') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            worktrees: [
              {
                path: '/workspace',
                worktreeId: 'parent',
                childWorktreeIds: [],
                unverifiableTerminalCount: 0,
                agents: [{ state: 'done' }],
              },
            ],
          },
        }),
      };
    }
    if (request.args[1] === 'list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            terminals: [
              {
                handle: 'term-test',
                connected: true,
                writable: true,
                agentIdentity: 'antigravity',
                preview: `history\n${lastLine}`,
                lastOutputAt: 1,
              },
            ],
          },
        }),
      };
    }
    if (request.args[1] === 'wait') {
      waits++;
      return { stdout: JSON.stringify({ ok: waitOk, ...(waitOk ? {} : { error: { code: 'timeout' } }) }) };
    }
    return { stdout: '{"ok":true}' };
  };
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', '/workspace')).idle, false);
  assert.equal(waits, 1);
  lastLine = '> unsent draft';
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', '/workspace')).idle, false);
  assert.equal(waits, 1, 'an unsent draft is never resolved by a readiness probe');
  waitOk = true;
  lastLine = '>';
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', '/workspace')).idle, true);
  assert.equal(waits, 2);
  // A changed placeholder stays busy without another readiness probe.
  lastLine = '> Auto mode: edits & safe commands auto-approved';
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', '/workspace')).idle, false);
  assert.equal(waits, 2);
  lastLine = '> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)';
  waitOk = true;
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', '/workspace')).idle, true);
  assert.equal(waits, 3);
});

test('local command executor actually runs a process and captures JSON without shell interpolation', async () => {
  const executor = createAgentPtyExecutorPlugin({ command: process.execPath, args: ['-e', 'let s="";process.stdin.on("data",c=>s+=c);process.stdin.on("end",()=>process.stdout.write(JSON.stringify({input:s})))'] });
  const result = await executor.execute([envelope({ body: '$(touch /do-not-execute) `literal`' })], { networkId: 'test', nodeId: receiver.nodeId, traceId: 't' }, {});
  assert.match(JSON.stringify(result.output), /do-not-execute/);
});

test('unloading emitter stops an active source instead of waiting forever for start', async t => {
  const { emitter, origin } = await connected(t);
  let resolveStart!: () => void; let stopped = false;
  emitter.registerSource({ name: 'long-lived', start() { return new Promise<void>(resolve => { resolveStart = resolve; }); }, stop() { stopped = true; resolveStart(); } });
  await origin.stop(); assert.equal(stopped, true);
});

test('CAS reserves failed claims to avoid replaying an ambiguous external effect', async () => {
  const policy = createDedupCasPolicyPlugin(); let count = 0;
  const message = envelope({ idempotencyKey: 'ambiguous', payload: { claimVersion: 1 } });
  const execute = async () => { count++; throw new Error('timeout after submission'); };
  await assert.rejects(policy.process(message, execute), /timeout/);
  assert.equal((await policy.process(envelope({ ...message, id: 'redelivery' }), execute)).stage, 'rejected');
  assert.equal(count, 1);
});

test('orca-spawn binds project identity only on the receiver and validates parent repository', async t => {
  const root = await mkdtemp(join(tmpdir(), 'dealer-project-roots-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const repo = join(root, 'repo');
  const sibling = join(root, 'sibling');
  const other = join(repo, 'other');
  await mkdir(other, { recursive: true });
  const git = (cwd: string, ...args: string[]) =>
    execFileSync('git', ['-C', cwd, ...args], { stdio: 'ignore' });
  git(repo, 'init', '--quiet');
  git(repo, '-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '--allow-empty', '-m', 'init');
  git(repo, 'worktree', 'add', '--detach', sibling);
  git(other, 'init', '--quiet');
  const requests: CommandRequest[] = [];
  const executor = createOrcaSpawnExecutorPlugin({
    cwd: '/unrelated/receiver',
    projectRoots: { 'alter-service': repo, virtual: join(root, 'virtual') },
    commandRunner: async request => {
      requests.push(request);
      return { stdout: JSON.stringify({ ok: true, result: { path: join(root, 'spawned') } }) };
    },
  });
  const context = { networkId: 'test', nodeId: receiver.nodeId, traceId: 'trace' };
  const payload = { projectId: ' alter-service ', noParent: true, repoPath: '/sender/repo',
    cwd: '/sender/cwd', parentWorktree: 'path:/sender/parent' };
  await executor.execute([envelope({ payload })], context, {});
  assert.equal(requests[0].cwd, repo);
  assert.ok(requests[0].args.includes('--no-parent'));
  for (const parentWorktree of [`path:${sibling}`, `id:receiver-repo::${sibling}`, `path:${repo}`]) {
    requests.length = 0;
    await executor.execute([envelope({ payload })], context, { parentWorktree });
    assert.equal(requests[0].cwd, repo);
    assert.equal(requests[0].args[requests[0].args.indexOf('--parent-worktree') + 1], parentWorktree);
  }
  for (const parentWorktree of [`path:${other}`, 'active', 'path:', 'id:repo::', `path:${root}/missing`]) {
    requests.length = 0;
    await assert.rejects(executor.execute([envelope({ payload })], context, { parentWorktree }),
      /Parent worktree does not belong/);
    assert.equal(requests.length, 0);
  }
  requests.length = 0;
  await assert.rejects(executor.execute([envelope({ payload: { ...payload, projectId: 'missing' } })], context, {}),
    /Unbound project on receiver: missing/);
  await assert.rejects(executor.execute([envelope({ payload })], context,
    { projectRoots: { 'alter-service': ' ' } }), /Unbound project/);
  assert.equal(requests.length, 0);
  await executor.execute([envelope({ payload: { projectId: 'alter-service' } })], context, {});
  assert.equal(requests[0].args[requests[0].args.indexOf('--parent-worktree') + 1], `path:${repo}`);
  requests.length = 0;
  await executor.execute([envelope({ payload })], context, { projectRoots: { 'alter-service': sibling } });
  assert.equal(requests[0].cwd, sibling);
  requests.length = 0;
  await executor.execute([envelope({ payload: { projectId: 'virtual' } })], context,
    { parentWorktree: `path:${root}/virtual/child` });
  assert.equal(requests[0].cwd, join(root, 'virtual'));
  await assert.rejects(executor.execute([envelope({ payload: { projectId: 'virtual' } })], context,
    { parentWorktree: `path:${root}/virtual-other` }), /Parent worktree does not belong/);
});

test('CAS durable handoff states distinguish settled, queued, unknown and legacy versions', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-cas-states-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const watermarksPath = join(dir, 'dedup.json');
  const message = envelope({ idempotencyKey: 'states', payload: { revision: 2 } });
  const key = JSON.stringify([message.networkId, message.from.nodeId, message.idempotencyKey]);
  const never = async () => { throw new Error('Must not execute'); };
  await writeFile(watermarksPath, JSON.stringify({ [key]: 2 }));
  let policy = createDedupCasPolicyPlugin({ watermarksPath });
  assert.equal(isDedupCasDuplicateReceipt(await policy.process(message, never)), false);
  assert.deepEqual(JSON.parse(await readFile(watermarksPath, 'utf8'))[key], { revision: 2, status: 'unknown' });
  for (const stage of ['dispatched', 'settled', 'queued', 'failed', 'dispatching'] as const) {
    await writeFile(watermarksPath, '{}');
    policy = createDedupCasPolicyPlugin({ watermarksPath });
    await policy.process(message, async () => {
      assert.deepEqual(JSON.parse(await readFile(watermarksPath, 'utf8'))[key], { revision: 2, status: 'unknown' });
      return { stage, executionReceipt: { executor: 'test', executionId: 'id', durable: true } };
    });
    const status = stage === 'dispatched' || stage === 'settled' ? 'settled' : stage === 'queued' ? 'queued' : 'unknown';
    assert.deepEqual(JSON.parse(await readFile(watermarksPath, 'utf8'))[key], { revision: 2, status });
    const duplicate = await createDedupCasPolicyPlugin({ watermarksPath }).process(message, never);
    assert.equal(duplicate.executionReceipt?.handoff, status);
    assert.equal(duplicate.detail, status === 'unknown' ? DEDUP_CAS_AMBIGUOUS_DETAIL : DEDUP_CAS_DUPLICATE_DETAIL);
    assert.equal(isDedupCasDuplicateReceipt(duplicate), status === 'settled');
    assert.equal(isDedupCasDuplicateReceipt(duplicate, { allowQueued: true }), status !== 'unknown');
  }
  await writeFile(watermarksPath, '{}');
  policy = createDedupCasPolicyPlugin({ watermarksPath });
  await assert.rejects(policy.process(message, async () => { throw new Error('external timeout'); }), /external timeout/);
  const unknown = await createDedupCasPolicyPlugin({ watermarksPath }).process(message, never);
  assert.equal(unknown.detail, DEDUP_CAS_AMBIGUOUS_DETAIL);
  assert.equal(isDedupCasDuplicateReceipt(unknown, { allowQueued: true }), false);
  for (const entry of [{ revision: -1, status: 'settled' }, { revision: 1, status: 'other' }, { revision: 1.5, status: 'unknown' }, [], null]) {
    await writeFile(watermarksPath, JSON.stringify({ [key]: entry }));
    assert.throws(() => createDedupCasPolicyPlugin({ watermarksPath }), /Invalid dedup watermark store/);
  }
});

test('CAS rolls back definite pre-effect outcomes and restores the prior version', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-cas-rollback-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const watermarksPath = join(dir, 'dedup.json');
  const policyEvidence = { executor: 'policy', executionId: 'id' };
  const rollbacks: (DispatchReceipt | 'throw')[] = [
    { stage: 'rejected', executionReceipt: { ...policyEvidence, handoff: 'rejected' } },
    { stage: 'failed', executionReceipt: { ...policyEvidence, handoff: 'unattempted' } },
    { stage: 'rejected', executionReceipt: { ...policyEvidence, handoff: 'approval_pending' } },
    { stage: 'pending_approval' }, { stage: 'queued' }, 'throw',
  ];
  for (const hadPrior of [false, true]) {
    for (const receipt of rollbacks) {
      await writeFile(watermarksPath, '{}');
      const policy = createDedupCasPolicyPlugin({ watermarksPath });
      const message = envelope({ idempotencyKey: 'retry', payload: { revision: 2 } });
      if (hadPrior) await policy.process(envelope({ ...message, payload: { revision: 1 } }), async () => ({ stage: 'settled' }));
      const before = await readFile(watermarksPath, 'utf8');
      const operation = policy.process(message, async () => {
        if (receipt === 'throw') throw Object.assign(new Error('not started'), { beforeExternalEffect: true });
        return receipt;
      });
      if (receipt === 'throw') await assert.rejects(operation, /not started/);
      else assert.deepEqual(await operation, receipt);
      assert.equal(await readFile(watermarksPath, 'utf8'), before);
      assert.equal((await policy.process(message, async () => ({ stage: 'dispatched' }))).stage, 'dispatched');
    }
  }
  const unresolved: DispatchReceipt[] = [
    { stage: 'rejected' },
    { stage: 'rejected', executionReceipt: { ...policyEvidence, handoff: 'unknown' } },
    { stage: 'rejected', detail: DEDUP_CAS_AMBIGUOUS_DETAIL },
    { stage: 'rejected', detail: DEDUP_CAS_DUPLICATE_DETAIL,
      executionReceipt: { executor: 'dedup-cas', executionId: 'id', handoff: 'queued', durable: false } },
  ];
  for (const receipt of unresolved) {
    await writeFile(watermarksPath, '{}');
    const policy = createDedupCasPolicyPlugin({ watermarksPath });
    const message = envelope({ idempotencyKey: 'unresolved', payload: { revision: 2 } });
    const key = JSON.stringify([message.networkId, message.from.nodeId, message.idempotencyKey]);
    assert.deepEqual(await policy.process(message, async () => receipt), receipt);
    assert.deepEqual(JSON.parse(await readFile(watermarksPath, 'utf8'))[key], { revision: 2, status: 'unknown' });
  }
  const { dispatcher, calls } = await setup(t);
  dispatcher.registerPolicy(createDedupCasPolicyPlugin());
  const message = envelope({ payload: { executor: 'later', revision: 1 } });
  await assert.rejects(dispatcher.dispatch(message), error => (error as { beforeExternalEffect?: boolean }).beforeExternalEffect === true);
  dispatcher.registerExecutor({ name: 'later', async execute() { return { executor: 'later', executionId: 'ok' }; } }, {});
  assert.equal((await dispatcher.dispatch(message)).stage, 'dispatched');
  assert.equal(calls.length, 0);
});

test('dispatcher and CAS preserve the same policy receipt evidence across restart', async t => {
  const inbound = async (kernel: Kernel, message: MessageEnvelope): Promise<DeliveryReceipt> => {
    const result = await kernel.ctx.bail('transport/inbound', {
      networkId: message.networkId, senderNodeId: message.from.nodeId, mode: 'unicast',
      payload: { type: 'message.envelope', envelope: message },
    });
    const receipt = JSON.parse(Buffer.from(result!).toString());
    assert.equal(verifyReceipt(receipt), true);
    assert.equal(receipt.messageId, message.id);
    return receipt;
  };
  for (const handoff of ['unattempted', 'unknown'] as const) {
    await t.test(handoff, async t => {
      const dir = await mkdtemp(join(tmpdir(), 'dealer-cas-policy-receipt-'));
      t.after(() => rm(dir, { recursive: true, force: true }));
      const watermarksPath = join(dir, 'watermarks.json');
      const ledgerPath = join(dir, 'ledger.json');
      const original = envelope({ idempotencyKey: 'policy-chain', payload: { revision: 2 } });
      const key = JSON.stringify([original.networkId, original.from.nodeId, original.idempotencyKey]);
      const readWatermark = async () => JSON.parse(await readFile(watermarksPath, 'utf8'))[key];
      const first = await setup(t, { ledgerPath });
      first.dispatcher.registerPolicy(createDedupCasPolicyPlugin({ watermarksPath }));
      const prior = envelope({ idempotencyKey: original.idempotencyKey, payload: { revision: 1 } });
      assert.equal((await first.dispatcher.dispatch(prior)).stage, 'dispatched');
      const unattempted = handoff === 'unattempted';
      const decision: DispatchReceipt = {
        stage: unattempted ? 'failed' : 'rejected',
        detail: unattempted ? 'transient policy check unavailable' : 'external side-effect status lost',
        executionReceipt: { executor: 'ext-policy', executionId: unattempted ? 'p1' : 'p2', handoff },
      };
      const downstream = first.dispatcher.registerPolicy({ name: 'ext-policy', async process() { return decision; } });
      const signed = await inbound(first.kernel, original);
      assert.equal(signed.detail, decision.detail);
      assert.equal(isRetryablePreEffectReceipt(signed), unattempted);
      assert.equal(isUnknownEffectReceipt(signed), !unattempted);
      const duplicate = () => envelope({ idempotencyKey: original.idempotencyKey, payload: original.payload });
      const expectedWatermark = unattempted ? { revision: 1, status: 'settled' } : { revision: 2, status: 'unknown' };
      assert.deepEqual(await readWatermark(), expectedWatermark);
      if (unattempted) {
        assert.equal(signed.executionReceipt?.envelopeSignature, original.signature);
        const direct = await first.dispatcher.dispatch(original);
        assert.equal(direct.stage, 'failed');
        assert.equal(direct.executionReceipt?.envelopeSignature, original.signature);
      }
      downstream.dispose();
      const assertFenced = async (kernel: Kernel) => {
        // A fresh envelope ID reaches CAS instead of the exact-envelope ledger entry.
        const rejected = await inbound(kernel, duplicate());
        assert.equal(rejected.stage, 'rejected');
        assert.equal(rejected.detail, DEDUP_CAS_AMBIGUOUS_DETAIL);
        assert.equal(rejected.executionReceipt?.handoff, 'unknown');
        assert.deepEqual(await readWatermark(), expectedWatermark);
      };
      if (!unattempted) await assertFenced(first.kernel);
      assert.deepEqual(first.calls.map(batch => batch[0].id), [prior.id]);
      await first.kernel.stop();

      const restarted = await setup(t, { ledgerPath });
      restarted.dispatcher.registerPolicy(createDedupCasPolicyPlugin({ watermarksPath }));
      if (unattempted) {
        assert.equal((await inbound(restarted.kernel, original)).stage, 'dispatched');
        assert.deepEqual(restarted.calls.map(batch => batch[0].id), [original.id]);
        assert.deepEqual(await readWatermark(), { revision: 2, status: 'settled' });
      } else {
        await assertFenced(restarted.kernel);
        assert.deepEqual(restarted.calls, []);
      }
    });
  }
});

test('transport returns signed pre-effect and unknown failures and persists only the unknown attempt', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-receipt-handoff-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const { kernel, dispatcher } = await setup(t, { ledgerPath: join(dir, 'ledger.json') });
  dispatcher.registerPolicy(createDedupCasPolicyPlugin({ watermarksPath: join(dir, 'watermarks.json') }));
  let attempts = 0;
  dispatcher.registerExecutor({ name: 'failure', async execute([message]) {
    attempts++;
    if (message.payload.beforeEffect === true) {
      throw Object.assign(new Error('not started'), { beforeExternalEffect: true });
    }
    throw new Error('lost external outcome');
  } }, {});
  const inbound = async (message: MessageEnvelope) => {
    const result = await kernel.ctx.bail('transport/inbound', {
      networkId: 'test', senderNodeId: sender.nodeId, mode: 'unicast',
      payload: { type: 'message.envelope', envelope: message },
    });
    const receipt = JSON.parse(Buffer.from(result!).toString());
    assert.equal(receipt.stage, 'failed');
    assert.equal(verifyReceipt(receipt), true);
    return receipt;
  };
  const unattempted = envelope({ idempotencyKey: 'pre-effect', payload: { executor: 'failure', beforeEffect: true } });
  const unknown = envelope({ idempotencyKey: 'unknown-effect', payload: { executor: 'failure' } });
  assert.deepEqual((await inbound(unattempted)).executionReceipt, {
    executor: 'dispatcher', executionId: `dispatcher:${unattempted.id}`, handoff: 'unattempted', durable: true,
    envelopeSignature: unattempted.signature,
  });
  assert.equal((await inbound(unattempted)).executionReceipt.handoff, 'unattempted');
  assert.deepEqual((await inbound(unknown)).executionReceipt, {
    executor: 'dispatcher', executionId: `dispatcher:${unknown.id}`, handoff: 'unknown', durable: true,
  });
  assert.deepEqual((await inbound(unknown)).executionReceipt, {
    executor: 'failure', executionId: `failure:${unknown.id}`, handoff: 'unknown', durable: true,
  });
  assert.equal(attempts, 3);
});

test('DND persists signed queued receipts, restores capacity and rechecks admission before draining', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-dnd-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const dndQueuePath = join(dir, 'dnd.json');
  const first = await setup(t, { mode: 'dnd', dndQueuePath, maxDndItems: 2 });
  const allowed = envelope({ idempotencyKey: 'allowed' });
  const blocked = envelope({ idempotencyKey: 'blocked' });
  const response = await first.kernel.ctx.bail('transport/inbound', {
    networkId: 'test', senderNodeId: sender.nodeId, mode: 'unicast',
    payload: { type: 'message.envelope', envelope: allowed },
  });
  const receipt = JSON.parse(Buffer.from(response!).toString());
  assert.equal(verifyReceipt(receipt), true);
  assert.equal(isDurableQueuedReceipt(receipt), true);
  assert.equal((await stat(dndQueuePath)).mode & 0o777, 0o600);
  await first.gate.evaluate(blocked);
  assert.equal((await first.gate.evaluate(envelope())).status, 'reject');
  await first.kernel.stop();
  const second = await setup(t, { mode: 'dnd', dndQueuePath, maxDndItems: 2 });
  assert.equal((await second.gate.evaluate(envelope())).status, 'reject');
  second.gate.registerRule({ name: 'deny', priority: 10, async evaluate(e) {
    return e.id === blocked.id ? { status: 'reject', code: 'blocked', reason: 'new rule' } : null;
  } });
  await second.gate.setMode('open');
  assert.deepEqual(second.calls.map(batch => batch[0].id), [allowed.id]);
  assert.equal(second.gate.listRejections().at(-1)?.reason, 'new rule');
  const drained = JSON.parse(await readFile(dndQueuePath, 'utf8'));
  assert.deepEqual(drained.queued, {});
  assert.deepEqual(Object.values(drained.withdrawn), ['new rule']);
  await second.gate.drainDnd();
  assert.equal(second.calls.length, 1);
});

test('an allow rule preserves durable DND custody and retires only the exact volatile copy', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-dnd-allow-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  for (const durable of [true, false]) {
    const { gate } = await setup(t, { mode: 'dnd', ...(durable ? { dndQueuePath: join(dir, 'queue.json') } : {}) });
    const original = envelope();
    assert.equal((await gate.evaluate(original)).status, 'queued_dnd');
    gate.registerRule({ name: 'allow-retry', priority: 1, async evaluate() { return { status: 'allow' }; } });
    const changed = signEnvelope({ ...original, body: 'different signature' }, sender.privateKeyPem);
    assert.deepEqual(await gate.evaluate(changed), {
      status: 'reject', code: 'dnd_custody_retained', durable, reason: 'Queued DND copy retained',
    });
    assert.equal((await gate.evaluate(original)).status, durable ? 'queued_dnd' : 'allow');
    assert.deepEqual(gate.listDndQueue().map(item => item.envelope.signature), durable ? [original.signature] : []);
  }
});

test('DND keeps failures durable, drains later items, and rejects corrupt or oversized stores', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-dnd-errors-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const dndQueuePath = join(dir, 'dnd.json');
  const { gate, dispatcher, calls } = await setup(t, { mode: 'dnd', dndQueuePath });
  const missing = envelope({ payload: { executor: 'missing' } });
  await gate.evaluate(missing);
  await gate.evaluate(envelope());
  await assert.rejects(gate.setMode('open'), /DND drain failed/);
  assert.equal(calls.length, 1);
  assert.equal(Object.keys(JSON.parse(await readFile(dndQueuePath, 'utf8')).queued).length, 1);
  dispatcher.registerExecutor({ name: 'missing', async execute() { throw new Error('external failure'); } }, {});
  await assert.rejects(gate.drainDnd(undefined, { includeParked: true }), /DND drain failed/);
  await assert.rejects(gate.drainDnd(undefined, { includeParked: true }), /DND drain failed/);
  assert.equal(Object.keys(JSON.parse(await readFile(dndQueuePath, 'utf8')).queued).length, 1);
  const invalid = { ...missing, body: 'tampered' };
  const validKey = JSON.stringify([missing.networkId, missing.from.nodeId, missing.id]);
  for (const saved of [
    'bad json', JSON.stringify({ queued: { [validKey]: invalid } }), JSON.stringify({ queued: [] }),
    JSON.stringify({ queued: { wrong: missing } }), JSON.stringify({ queued: {}, withdrawn: { [validKey]: 42 } }),
    JSON.stringify({ queued: {}, trustedSenders: 'bad' }),
    JSON.stringify({ queued: {}, trustedSenders: [null] }),
    JSON.stringify({ queued: {}, trustedSenders: [{ networkId: '', kind: 'member', value: 'sender' }] }),
    JSON.stringify({ queued: {}, trustedSenders: [{ networkId: 'test', kind: 'unknown', value: 'sender' }] }),
    JSON.stringify({ queued: {}, trustedSenders: [{ networkId: 'test', kind: 'node', value: '' }] }),
    JSON.stringify({ queued: {}, trustedSenders: [{ networkId: 'test', kind: 'member', value: 42 }] }),
  ]) {
    await writeFile(dndQueuePath, saved);
    const kernel = new Kernel();
    await assert.rejects(kernel.use(createGatePlugin({ dndQueuePath })), /Invalid gate DND store/);
    assert.throws(() => readTrustedSendersSnapshot(dndQueuePath), /Invalid gate DND store/);
  }
  const ephemeral = await setup(t, { mode: 'dnd' });
  const verdict = await ephemeral.gate.evaluate(envelope());
  assert.equal(verdict.status === 'queued_dnd' && verdict.durable, false);
  assert.equal(isDurableQueuedReceipt({ stage: 'queued' }), false);
});

test('gate persists trusted senders across restarts, enforces closed/dnd over trust, and keeps empty store minimal', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-gate-trust-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const dndQueuePath = join(dir, 'gate-dnd.json');

  assert.deepEqual(readTrustedSendersSnapshot(dndQueuePath), []);

  const first = await setup(t, { mode: 'approval_required', dndQueuePath });
  const pending = await first.gate.evaluate(envelope());
  if (pending.status !== 'pending_approval') throw new Error('Expected pending_approval');
  await first.gate.approve(pending.approvalId, { trustSender: true });

  const expectedTrusted = [
    { networkId: 'test', kind: 'member' as const, value: 'sender' },
    { networkId: 'test', kind: 'node' as const, value: sender.nodeId },
  ];
  assert.deepEqual(first.gate.listTrustedSenders(), expectedTrusted);
  assert.deepEqual(first.gate.listTrustedSenders('test'), expectedTrusted);
  assert.deepEqual(first.gate.listTrustedSenders('other'), []);
  assert.deepEqual(readTrustedSendersSnapshot(dndQueuePath), expectedTrusted);
  assert.deepEqual(readTrustedSendersSnapshot(dndQueuePath, 'test'), expectedTrusted);
  assert.deepEqual(JSON.parse(await readFile(dndQueuePath, 'utf8')), {
    queued: {},
    trustedSenders: expectedTrusted,
  });

  // Trusted bypass is symmetric with localNodeId: skips approval_required, never closed/dnd.
  assert.equal((await first.gate.evaluate(envelope())).status, 'allow');
  await first.gate.setMode('closed');
  assert.equal((await first.gate.evaluate(envelope())).status, 'reject');
  await first.gate.setMode('dnd');
  const queuedWhileDnd = envelope();
  assert.equal((await first.gate.evaluate(queuedWhileDnd)).status, 'queued_dnd');
  await first.gate.setMode('open');
  assert.equal(first.calls.length, 2);
  await first.kernel.stop();

  const second = await setup(t, { mode: 'approval_required', dndQueuePath });
  assert.deepEqual(second.gate.listTrustedSenders(), expectedTrusted);
  assert.equal((await second.gate.evaluate(envelope())).status, 'allow');
  await second.gate.setMode('closed');
  assert.equal((await second.gate.evaluate(envelope())).status, 'reject');
  await second.gate.setMode('dnd');
  assert.equal((await second.gate.evaluate(envelope())).status, 'queued_dnd');
  await second.gate.setMode('open');
  await second.gate.setMode('approval_required');

  // Empty member names record only the node trust entry and also clear matching DND entries atomically.
  const anonymousKeys = generateNodeKeyPair();
  const anonymous = signEnvelope(
    { ...envelope(), from: { nodeId: anonymousKeys.nodeId, member: '', nodeName: 'anon' } },
    anonymousKeys.privateKeyPem,
  );
  await second.gate.setMode('dnd');
  assert.equal((await second.gate.evaluate(anonymous)).status, 'queued_dnd');
  const reviewRule = second.gate.registerRule({
    name: 'review-anon',
    priority: 10,
    async evaluate(e) {
      return e.from.nodeId === anonymousKeys.nodeId
        ? { status: 'pending_approval', approvalId: e.id, reason: 'review' }
        : null;
    },
  });
  await second.gate.setMode('open');
  await second.gate.approve(anonymous.id, { trustSender: true });
  reviewRule.dispose();
  assert.equal(second.gate.listDndQueue().length, 0);
  assert.equal(
    second.gate.listTrustedSenders('test').some(r => r.kind === 'node' && r.value === anonymousKeys.nodeId),
    true,
  );
  assert.equal(
    second.gate.listTrustedSenders('test').some(r => r.kind === 'member' && r.value === ''),
    false,
  );

  // Untrusting all records omits trustedSenders so empty gate-dnd.json stays strictly {"queued":{}}.
  const removeMember = second.gate.untrustSender({ networkId: 'test', kind: 'member', value: 'sender' });
  assert.equal(removeMember.removedCount, 1);
  assert.deepEqual(removeMember.removed, [{ networkId: 'test', kind: 'member', value: 'sender' }]);
  assert.equal(removeMember.remaining.some(r => r.kind === 'node' && r.value === sender.nodeId), true);
  second.gate.untrustSender({ networkId: 'test', kind: 'node', value: sender.nodeId });
  const removeAnon = second.gate.untrustSender({ networkId: 'test', kind: 'node', value: anonymousKeys.nodeId });
  assert.deepEqual(removeAnon, {
    removedCount: 1,
    removed: [{ networkId: 'test', kind: 'node', value: anonymousKeys.nodeId }],
    remaining: [],
  });
  assert.equal(await readFile(dndQueuePath, 'utf8'), '{"queued":{}}');
});

test('gate preserves exact trust identities without trimming across approval, reload, matching and revocation', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-gate-exact-trust-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const dndQueuePath = join(dir, 'gate-dnd.json');

  // Selector parser keeps exact values and rejects empty suffixes.
  assert.deepEqual(parseTrustedSenderSelector('member: alice '), { kind: 'member', value: ' alice ' });
  assert.deepEqual(parseTrustedSenderSelector(' alice '), { kind: 'member', value: ' alice ' });
  assert.deepEqual(parseTrustedSenderSelector('node: ed25519:abc '), { kind: 'node', value: ' ed25519:abc ' });
  assert.deepEqual(parseTrustedSenderSelector('ed25519:abc'), { kind: 'node', value: 'ed25519:abc' });
  for (const invalid of ['', 'node:', 'member:', 'ed25519:']) {
    assert.throws(() => parseTrustedSenderSelector(invalid));
  }

  const spacedKeys = generateNodeKeyPair();
  const otherKeys = generateNodeKeyPair();
  const wsKeys = generateNodeKeyPair();

  const first = await setup(t, { mode: 'approval_required', dndQueuePath });
  const spacedEnv = signEnvelope(
    { ...envelope({ networkId: ' team ' }), from: { nodeId: spacedKeys.nodeId, member: ' alice ', nodeName: 'spaced' } },
    spacedKeys.privateKeyPem,
  );
  const v1 = await first.gate.evaluate(spacedEnv);
  if (v1.status !== 'pending_approval') throw new Error('Expected pending_approval');
  await first.gate.approve(v1.approvalId, { trustSender: true });

  // Approval on a whitespace-only network also persists and reloads cleanly.
  const wsEnv = signEnvelope(
    { ...envelope({ networkId: '   ' }), from: { nodeId: wsKeys.nodeId, member: 'bob', nodeName: 'ws' } },
    wsKeys.privateKeyPem,
  );
  const v2 = await first.gate.evaluate(wsEnv);
  if (v2.status !== 'pending_approval') throw new Error('Expected pending_approval');
  await first.gate.approve(v2.approvalId, { trustSender: true });

  // Explicit trustSender on ' team ' must not silently grant 'team'.
  first.gate.trustSender({ networkId: ' team ', kind: 'member', value: ' carol ' });
  await first.kernel.stop();

  const second = await setup(t, { mode: 'approval_required', dndQueuePath });
  // Exact match succeeds; trimmed network or member must NOT inherit authorization.
  assert.equal((await second.gate.evaluate(signEnvelope(
    { ...envelope({ networkId: ' team ' }), from: { nodeId: otherKeys.nodeId, member: ' alice ', nodeName: 'other' } },
    otherKeys.privateKeyPem,
  ))).status, 'allow');
  assert.equal((await second.gate.evaluate(signEnvelope(
    { ...envelope({ networkId: 'team' }), from: { nodeId: otherKeys.nodeId, member: ' alice ', nodeName: 'other' } },
    otherKeys.privateKeyPem,
  ))).status, 'pending_approval');
  assert.equal((await second.gate.evaluate(signEnvelope(
    { ...envelope({ networkId: ' team ' }), from: { nodeId: otherKeys.nodeId, member: 'alice', nodeName: 'other' } },
    otherKeys.privateKeyPem,
  ))).status, 'pending_approval');
  assert.equal((await second.gate.evaluate(signEnvelope(
    { ...envelope({ networkId: '   ' }), from: { nodeId: wsKeys.nodeId, member: 'bob', nodeName: 'ws' } },
    wsKeys.privateKeyPem,
  ))).status, 'allow');

  // Revocation requires and honors the exact stored value.
  assert.equal(second.gate.untrustSender({ networkId: ' team ', kind: 'member', value: 'alice' }).removedCount, 0);
  const removedSpaced = second.gate.untrustSender({ networkId: ' team ', kind: 'member', value: ' alice ' });
  assert.equal(removedSpaced.removedCount, 1);
  assert.deepEqual(removedSpaced.removed, [{ networkId: ' team ', kind: 'member', value: ' alice ' }]);
  assert.equal(second.gate.untrustSender({ networkId: ' team ', kind: 'node', value: spacedKeys.nodeId }).removedCount, 1);
  assert.equal(second.gate.untrustSender({ networkId: ' team ', kind: 'member', value: ' carol ' }).removedCount, 1);
  assert.equal(second.gate.untrustSender({ networkId: '   ', kind: 'member', value: 'bob' }).removedCount, 1);
  assert.equal(second.gate.untrustSender({ networkId: '   ', kind: 'node', value: wsKeys.nodeId }).removedCount, 1);
  assert.equal(await readFile(dndQueuePath, 'utf8'), '{"queued":{}}');
});

test('DND rechecks network mode mid-drain and retains approval items across restart', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-dnd-admission-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const dndQueuePath = join(dir, 'dnd.json');
  const first = await setup(t, { mode: 'dnd', dndQueuePath });
  await first.gate.evaluate(envelope());
  await first.gate.evaluate(envelope());
  first.gate.registerRule({ name: 'mode-change', priority: 1, async evaluate() {
    await first.gate.setMode('closed');
    return { status: 'allow' };
  } });
  await first.gate.setMode('open');
  assert.equal(first.calls.length, 0);
  assert.equal(Object.keys(JSON.parse(await readFile(dndQueuePath, 'utf8')).queued).length, 2);
  const oversized = new Kernel();
  await assert.rejects(oversized.use(createGatePlugin({ dndQueuePath, maxDndItems: 1 })), /Invalid gate DND store/);
  await first.kernel.stop();
  const second = await setup(t, { mode: 'dnd', dndQueuePath });
  second.gate.registerRule({ name: 'approval', priority: 1, async evaluate(e) {
    return { status: 'pending_approval', approvalId: e.id, reason: 'review' };
  } });
  await second.gate.setMode('open');
  assert.equal(second.calls.length, 0);
  assert.equal(second.gate.listPendingApprovals().length, 2);
  assert.equal(Object.keys(JSON.parse(await readFile(dndQueuePath, 'utf8')).queued).length, 2);
  const [approve, reject] = second.gate.listPendingApprovals();
  await second.gate.approve(approve.id);
  await second.gate.reject(reject.id);
  assert.equal(second.calls.length, 1);
  const settled = JSON.parse(await readFile(dndQueuePath, 'utf8'));
  assert.deepEqual(settled.queued, {});
  assert.deepEqual(Object.values(settled.withdrawn), ['Rejected by operator']);
});

test('DND and approval retain every unconfirmed handoff and only clear confirmed receipts', async t => {
  const receipts = [
    { stage: 'dispatching' as const },
    { stage: 'failed' as const, detail: 'executor failed' },
    { stage: 'rejected' as const, detail: DEDUP_CAS_AMBIGUOUS_DETAIL },
    { stage: 'rejected' as const, detail: 'policy denied' },
    { stage: 'queued' as const },
    { stage: 'rejected' as const, detail: DEDUP_CAS_DUPLICATE_DETAIL },
    { stage: 'dispatched' as const },
    { stage: 'settled' as const },
    { stage: 'queued' as const, executionReceipt: { executor: 'test', executionId: 'q', durable: true } },
    { stage: 'rejected' as const, detail: DEDUP_CAS_DUPLICATE_DETAIL,
      executionReceipt: { executor: 'dedup-cas', executionId: 'd', durable: true, handoff: 'settled' } },
    { stage: 'rejected' as const, detail: DEDUP_CAS_DUPLICATE_DETAIL,
      executionReceipt: { executor: 'dedup-cas', executionId: 'd', durable: true, handoff: 'queued' } },
    { stage: 'queued' as const, executionReceipt: { executor: 'gate-dnd', executionId: 'self', durable: true } },
    null,
  ];
  for (const approval of [false, true]) {
    for (const [index, receipt] of receipts.entries()) {
      const dir = await mkdtemp(join(tmpdir(), 'dealer-handoff-'));
      t.after(() => rm(dir, { recursive: true, force: true }));
      const path = join(dir, 'dnd.json');
      const { gate, dispatcher } = await setup(t, { mode: 'dnd', dndQueuePath: path });
      const message = envelope();
      await gate.evaluate(message);
      dispatcher.registerPolicy({ name: 'handoff', async process() {
        if (!receipt) throw new Error('external timeout');
        return receipt;
      } });
      if (approval) {
        gate.registerRule({ name: 'review', priority: 1, async evaluate() {
          return { status: 'pending_approval', approvalId: message.id, reason: 'review' };
        } });
        await gate.setMode('open');
      }
      const operation = approval ? gate.approve(message.id) : gate.setMode('open');
      const confirmed = index >= 6 && receipt !== null && receipt.executionReceipt?.executor !== 'gate-dnd';
      assert.equal(isConfirmedHandoffReceipt(receipt, { allowQueued: receipt?.executionReceipt?.executor !== 'gate-dnd' }), confirmed);
      if (confirmed) {
        await operation;
        assert.equal(gate.listDndQueue().length, 0);
        assert.equal(gate.listPendingApprovals().length, 0);
      } else {
        await assert.rejects(operation);
        const [item] = gate.listDndQueue();
        assert.deepEqual(item.envelope, message);
        assert.equal(item.status, 'parked');
        assert.equal(item.attempts, 1);
        assert.ok(item.lastError);
        assert.equal(JSON.parse(await readFile(path, 'utf8')).queued[item.id].status, 'parked');
        assert.equal(gate.listPendingApprovals().length, approval ? 1 : 0);
        await gate.drainDnd();
        assert.equal(gate.listDndQueue()[0].attempts, 1);
      }
    }
  }
});

test('DND legacy loading, revision admission and signature CAS preserve newer obligations', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-dnd-cas-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'dnd.json');
  const old = envelope({ idempotencyKey: 'entity', payload: { revision: 2 } });
  const key = JSON.stringify([old.networkId, old.from.nodeId, 'entity']);
  await writeFile(path, JSON.stringify({ queued: { [key]: old } }));
  const { gate, dispatcher } = await setup(t, { mode: 'dnd', dndQueuePath: path });
  assert.deepEqual(gate.listDndQueue()[0], {
    id: key, envelope: old, status: 'queued', attempts: 0, updatedAt: old.createdAt,
  });
  const failed = dispatcher.registerPolicy({ name: 'fail', async process() { return { stage: 'dispatching' }; } });
  await assert.rejects(gate.setMode('open'));
  await gate.setMode('dnd');
  const parked = gate.listDndQueue()[0];
  for (const message of [old, envelope({ ...old, id: 'equal' }), envelope({ ...old, payload: { revision: 1 } })]) {
    assert.deepEqual(await gate.evaluate(message), {
      status: 'reject', code: 'dnd_handoff_parked', durable: true, reason: parked.lastError,
    });
    assert.deepEqual(gate.listDndQueue()[0], parked);
    const { id, ...entry } = parked;
    assert.deepEqual(JSON.parse(await readFile(path, 'utf8')).queued[id], entry);
  }
  failed.dispose();
  const newer = envelope({ ...old, id: 'newer', payload: { claimVersion: 3 } });
  await gate.evaluate(newer);
  assert.equal(gate.listDndQueue()[0].status, 'queued');
  assert.equal(gate.listDndQueue()[0].attempts, 0);
  const newest = envelope({ ...old, id: 'newest', payload: { claimVersion: 4 } });
  dispatcher.registerPolicy({ name: 'concurrent-newer', async process() {
    await gate.setMode('dnd');
    await gate.evaluate(newest);
    return { stage: 'dispatched' };
  } });
  await gate.setMode('open');
  assert.deepEqual(gate.listDndQueue()[0].envelope, newest);
  const clone = gate.listDndQueue()[0];
  clone.envelope.body = 'mutated snapshot';
  assert.deepEqual(gate.listDndQueue()[0].envelope, newest);
});

function cleanedWorktreeRunner(names: string[]): CommandRunner {
  return async request => {
    if (request.args[0] === 'worktree' && request.args[1] === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { worktrees: [] } }) };
    }
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      const name = request.args[request.args.indexOf('--name') + 1];
      names.push(name);
      return { stdout: JSON.stringify({ ok: true, result: { path: `/retired/${name}` } }) };
    }
    return { stdout: '{"ok":true}' };
  };
}

const spawnContext = { networkId: 'test', nodeId: receiver.nodeId, traceId: 'trace' };

test('sea-creature spawn ignores workspace history and disabled trust settings', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-history-isolation-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const mailboxPath = join(dir, 'mailbox.json');
  const store = new MailboxStore(mailboxPath);
  store.close();
  const deliveriesPath = join(dir, 'deliveries.json');
  const settingsPath = join(dir, 'settings.json');
  for (const path of [mailboxPath, deliveriesPath, settingsPath]) {
    await writeFile(path, 'not JSON');
  }
  const names: string[] = [];
  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner: cleanedWorktreeRunner(names), command: 'codex', seaCreatureNaming: true,
    store, agySettingsPath: settingsPath,
  });
  await executor.execute([envelope({ payload: { trustAntigravity: false } })], spawnContext, {});
  assert.equal(names.length, 1);
  assertSeaCreatureName(names[0]);
  for (const path of [mailboxPath, deliveriesPath, settingsPath]) {
    assert.equal(await readFile(path, 'utf8'), 'not JSON');
  }
});

test('mailbox imports obligations beside retired workspace history', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-legacy-history-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'mailbox.json');
  const store = new MailboxStore(join(dir, 'seed.db'));
  const message = envelope();
  store.enqueue([message], { mailboxId: 'historical' });
  store.recordInboundEnvelope(message, 'historical');
  store.upsertWakeTarget('historical', { driverConfig: { workspacePath: '/old/nautilus' } });
  const route = store.getThread(message.id);
  const target = store.getWakeTarget('historical');
  const original = JSON.stringify({
    schema: 'the-dealer-mailbox/v2', sequence: 1, items: store.list().items,
    threads: { [`inbound:${message.id}`]: route }, wakeTargets: { historical: target },
    retiredWorkspacePaths: ['/old/nautilus'],
  });
  const items = store.listItemsAfterSequence(-1);
  store.close();
  await writeFile(path, original);
  const loaded = new MailboxStore(path);
  t.after(() => loaded.close());
  loaded.upsertWakeTarget('new', {});
  assert.deepEqual(loaded.listItemsAfterSequence(-1), items);
  assert.deepEqual(loaded.getThread(message.id), route);
  assert.deepEqual(loaded.getWakeTarget('historical'), target);
  assert.equal(await readFile(`${path}.v2-migrated`, 'utf8'), original);
});

test('mock interactive Orca never reads or changes default host trust settings', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'dealer-settings-isolation-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const homeMock = t.mock.method(os, 'homedir', () => dir);
  syncBuiltinESMExports();
  t.after(() => {
    homeMock.mock.restore();
    syncBuiltinESMExports();
  });
  const settingsDir = join(dir, '.gemini/antigravity-cli');
  await mkdir(settingsDir, { recursive: true });
  const settingsPath = join(settingsDir, 'settings.json');
  await writeFile(settingsPath, 'not JSON');
  const deliveriesPath = join(dir, 'deliveries.json');
  await writeFile(deliveriesPath, 'not JSON');
  const mailboxPath = join(dir, 'mailbox.json');
  const store = new MailboxStore(mailboxPath);
  t.after(() => store.close());
  const names: string[] = [];
  const baseRunner = cleanedWorktreeRunner(names);
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { terminal: { handle: 'term-isolated' } } }) };
    }
    return baseRunner(request);
  };
  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner, store, seaCreatureNaming: true, agent: 'antigravity',
  });
  const message = envelope({ payload: { interactive: true } });
  await executor.execute([message], spawnContext, {});
  assert.equal(names.length, 1);
  assertSeaCreatureName(names[0]);
  assert.equal(await readFile(settingsPath, 'utf8'), 'not JSON');
  assert.equal(await readFile(deliveriesPath, 'utf8'), 'not JSON');
  assert.deepEqual(store.list().items.map(item => item.id), [message.id]);
});

test('executor preparation failures restore CAS so repaired configuration can retry the same revision', async t => {
  // These failures prove no mutating command or enqueue happened; fencing them as unknown
  // would permanently suppress a legitimate poll after receiver configuration is repaired.
  const root = await mkdtemp(join(tmpdir(), 'dealer-pre-effect-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const context = { networkId: 'test', nodeId: receiver.nodeId, traceId: 'pre-effect', signal: new AbortController().signal };
  const good: CommandRunner = async request => ({ stdout: JSON.stringify(
    request.args[0] === 'worktree' && request.args[1] === 'create'
      ? { ok: true, result: { path: join(root, 'child') } }
      : request.args[0] === 'worktree' && request.args[1] === 'list'
        ? { ok: true, result: { worktrees: [] } }
        : { ok: true, result: { handle: 'term-agent' } },
  ) });
  const spawn = (extra = {}) => createOrcaSpawnExecutorPlugin({ cwd: root, store, commandRunner: good, ...extra });
  const wave = (extra = {}) => createOrcaWaveExecutorPlugin({ store, ...extra });
  const fakeCodex = createFakeCodexAppServer();
  const pty = (extra = {}) => createAgentPtyExecutorPlugin({ commandRunner: good, stdioSpawner: fakeCodex.spawner, ...extra });
  const cases: Array<{ name: string; broken: ExecutorPlugin; repaired: ExecutorPlugin; payload?: Record<string, unknown>; empty?: boolean }> = [
    { name: 'unbound project', broken: spawn(), repaired: spawn({ projectRoots: { app: root } }), payload: { projectId: 'app' } },
    { name: 'foreign parent', broken: spawn({ projectRoots: { app: root }, parentWorktree: 'path:/foreign' }), repaired: spawn({ projectRoots: { app: root }, noParent: true }), payload: { projectId: 'app' } },
    { name: 'top-level cwd', broken: spawn({ cwd: undefined, noParent: true }), repaired: spawn({ noParent: true }) },
    { name: 'spawn store', broken: spawn({ interactive: true, store: undefined }), repaired: spawn({ interactive: true }) },
    { name: 'spawn empty', broken: spawn(), repaired: spawn(), empty: true },
    { name: 'wave store', broken: wave({ store: undefined }), repaired: wave() },
    { name: 'wave empty', broken: wave(), repaired: wave(), empty: true },
    { name: 'wave agent', broken: wave({ agent: 'invalid' }), repaired: wave() },
    { name: 'wave mode', broken: wave({ resolveTopicBinding: () => ({ executor: 'orca-wave', mode: 'invalid' }) }), repaired: wave() },
    { name: 'agent mode', broken: pty({ mode: 'invalid' }), repaired: pty() },
    { name: 'agent invocation', broken: pty({ agent: 'invalid', mode: 'spawn' }), repaired: pty({ agent: 'codex', mode: 'spawn' }) },
    { name: 'agent empty', broken: pty(), repaired: pty(), empty: true },
    { name: 'read-only naming', broken: spawn({ seaCreatureNaming: true, commandRunner: async () => { throw new Error('inventory unavailable'); } }), repaired: spawn({ seaCreatureNaming: true, cwd: join(root, 'not-created') }) },
    { name: 'OS non-start', broken: pty({ commandRunner: async () => { throw new CommandNotStartedError('ENOENT'); } }), repaired: pty() },
    { name: 'orca inbox store', broken: createOrcaExecutorPlugin({ mode: 'inbox-only' }), repaired: createOrcaExecutorPlugin({ mode: 'inbox-only', store }) },
    { name: 'orca mode', broken: createOrcaExecutorPlugin({ mode: 'invalid', store }), repaired: createOrcaExecutorPlugin({ store, mode: 'wave' }) },
  ];
  for (const [index, scenario] of cases.entries()) {
    const watermarksPath = join(root, `dedup-${index}.json`);
    const policy = createDedupCasPolicyPlugin({ watermarksPath });
    const message = envelope({ idempotencyKey: scenario.name, payload: { ...scenario.payload, revision: 2 } });
    await policy.process({ ...message, payload: { ...message.payload, revision: 1 } }, async () => ({ stage: 'settled' }));
    const prior = await readFile(watermarksPath, 'utf8');
    await assert.rejects(policy.process(message, async () => ({
      stage: 'dispatched',
      executionReceipt: await scenario.broken.execute(scenario.empty ? [] : [message], context),
    })), (error: any) => error.beforeExternalEffect === true, scenario.name);
    assert.equal(await readFile(watermarksPath, 'utf8'), prior, scenario.name);
    assert.equal((await policy.process(message, async () => ({
      stage: 'dispatched', executionReceipt: await scenario.repaired.execute([message], context),
    }))).stage, 'dispatched', scenario.name);
  }

  // A terminal command that never starts does not erase the already-created worktree.
  const policy = createDedupCasPolicyPlugin();
  const message = envelope({ idempotencyKey: 'post-create', payload: { revision: 2 } });
  const executor = spawn({ commandRunner: async (request: CommandRequest) => {
    if (request.args[0] === 'terminal') throw new CommandNotStartedError('ENOENT');
    return good(request);
  } });
  await assert.rejects(policy.process(message, async () => ({
    stage: 'dispatched', executionReceipt: await executor.execute([message], context),
  })), (error: any) => error.beforeExternalEffect !== true);
  assert.equal((await policy.process(message, async () => ({ stage: 'dispatched' }))).detail, DEDUP_CAS_AMBIGUOUS_DETAIL);
});

test('inbox and wave prepare every group before custody while session-lookup failures never reject durable ingestion', async t => {
  // 1. A later prepare-phase failure cannot leave an earlier group enqueued while CAS rolls back.
  const root = await mkdtemp(join(tmpdir(), 'dealer-batch-prepare-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const factory of [createInboxExecutorPlugin, createOrcaWaveExecutorPlugin]) {
    const store = new MailboxStore(join(root, `${factory.name}-prepare.json`));
    let repaired = false;
    const wakeup = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createOrcaWakeupDrivers({
        commandRunner: async () => ({ stdout: '{"ok":true,"result":{"worktrees":[]}}' }),
      }),
    });
    t.after(() => wakeup.stop());
    const executor = factory({
      store,
      wakeup,
      resolveTopicBinding: kind => {
        if (kind === 'later.broken' && !repaired) throw new Error('binding config unavailable');
        return { mode: 'wave', streamKey: 'topic' };
      },
    });
    const first = envelope({ idempotencyKey: 'batch', payload: { mailbox: 'terminal:ready', revision: 2 } });
    const later = envelope({ kind: 'later.broken', payload: { mailbox: 'worktree:lookup' } });
    const policy = createDedupCasPolicyPlugin({ watermarksPath: join(root, `cas-${factory.name}.json`) });
    const execute = async () => ({
      stage: 'dispatched' as const,
      executionReceipt: await executor.execute(
        [first, later],
        { networkId: 'test', nodeId: receiver.nodeId, traceId: 'batch' },
      ),
    });
    await assert.rejects(policy.process(first, execute), (error: any) => error.beforeExternalEffect === true);
    assert.equal(store.listItemsAfterSequence(-1).length, 0);
    repaired = true;
    assert.equal((await policy.process(first, execute)).stage, 'dispatched');
    assert.equal(store.listItemsAfterSequence(-1).length, 2);
  }

  // 2. Optional session wake-target probes through WakeupRedriveService never block durable custody:
  // positive ENOENT (non-Orca host) degrades cleanly without diagnostics; permission/resource
  // launch failures (EACCES) and Orca inventory failures report diagnostics via onError while
  // still persisting the inbound batch.
  for (const factory of [createInboxExecutorPlugin, createOrcaWaveExecutorPlugin]) {
    for (const failureMode of ['enoent', 'eacces', 'inventory'] as const) {
      const store = new MailboxStore(join(root, `${factory.name}-session-${failureMode}.json`));
      const errors: unknown[] = [];
      const wakeup = new WakeupRedriveService({
        store,
        flushIntervalMs: 100_000,
        onError: error => errors.push(error),
        drivers: createOrcaWakeupDrivers({
          commandRunner: async () => {
            if (failureMode === 'enoent') {
              throw new CommandNotStartedError(
                Object.assign(new Error('spawn orca ENOENT'), { code: 'ENOENT', syscall: 'spawn orca' }),
              );
            }
            if (failureMode === 'eacces') {
              throw new CommandNotStartedError(
                Object.assign(new Error('spawn orca EACCES'), { code: 'EACCES', syscall: 'spawn orca' }),
              );
            }
            throw new Error('inventory unavailable');
          },
        }),
      });
      t.after(() => wakeup.stop());
      const executor = factory({
        store,
        wakeup,
        resolveTopicBinding: () => ({ mode: 'wave', streamKey: 'topic' }),
      });
      const first = envelope({ idempotencyKey: `session-${failureMode}`, payload: { mailbox: 'terminal:ready', revision: 2 } });
      const later = envelope({ payload: { mailbox: 'worktree:lookup' } });
      const policy = createDedupCasPolicyPlugin({ watermarksPath: join(root, `cas-session-${factory.name}-${failureMode}.json`) });
      const receipt = await policy.process(first, async () => ({
        stage: 'dispatched' as const,
        executionReceipt: await executor.execute(
          [first, later],
          { networkId: 'test', nodeId: receiver.nodeId, traceId: 'batch' },
        ),
      }));
      assert.equal(receipt.stage, 'dispatched');
      assert.equal(store.listItemsAfterSequence(-1).length, 2);
      if (failureMode === 'enoent') {
        assert.deepEqual(errors, []);
        assert.notEqual(store.getWakeTarget('terminal:ready')?.driver, 'orca-terminal');
        assert.notEqual(store.getWakeTarget('worktree:lookup')?.driver, 'orca-terminal');
      } else if (failureMode === 'eacces') {
        assert.equal(errors.length, 2);
        assert.ok(errors.every(error => /EACCES/.test(String(error))));
        assert.notEqual(store.getWakeTarget('terminal:ready')?.driver, 'orca-terminal');
        assert.notEqual(store.getWakeTarget('worktree:lookup')?.driver, 'orca-terminal');
      } else {
        assert.ok(errors.some(error => /inventory unavailable/.test(String(error))));
      }
    }
  }
});
