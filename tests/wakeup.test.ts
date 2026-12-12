import { createTestWakeupDrivers } from './helpers/wakeup-drivers.ts';
import { createFakeCodexAppServer } from './helpers/fake-codex-app-server.ts';
import { pinOrcaTerminalSessionMailbox, reconcileCallerOrcaWakeTarget } from '../packages/plugins-orca/index.ts';
import { Kernel } from '../packages/kernel/index.ts';
import { createDispatcherPlugin } from '../packages/dispatcher/index.ts';
import { createDedupCasPolicyPlugin, DEDUP_CAS_DUPLICATE_DETAIL } from '../packages/plugins-policy/index.ts';
import type { NodeService } from '../packages/core-types/index.ts';
import { buildOrcaAgentLaunchCommand, canUseNativeOrcaAgentLaunch, classifyOrcaAgentActivity, launchNativeOrcaAgentTerminal, spawnOrcaWorkspaceTerminal, OrcaTerminalLaunchRejectedError, OrcaTerminalSendRefusedError, checkOrcaWorkspaceIdle, defaultAgentLaunchCommand, findOrcaWorktreeByName, hasOrcaComposerPrompt, isAntigravityModePlaceholder, isCodexComposerPlaceholder, isCodexFooterLine, isOrcaComposerEmpty, probeOrcaTerminalIdle, sendOrcaTerminalText } from '../packages/plugins-orca/index.ts';
import { CommandNotStartedError, runCommand } from '../packages/subprocess/index.ts';
import test from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { inspectOrcaWorkspaceTerminal } from '../packages/plugins-orca/workspace.ts';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  DealerNodeRuntime,
  MailboxStore,
  WakeupRedriveService,
  createOrcaSpawnExecutorPlugin,
  runDealerCli,
  verifyEnvelope,
  settleWakeDeliveryFailure,
  launchFencedOrcaWorkspaceTerminal,
  createOrcaWaveExecutorPlugin,
  createOrcaWakeupDrivers,
  maxPreviewSequence,
  resolveConfiguredOrcaWakeTargetPatch, resolveCallerOrcaWakeTargetPatch,
  resolveBoundMailboxId,
  deliverSpawnedOrcaTerminalWakeup, deliverAgentHostWakeTarget,
} from '../packages/index.ts';
import type {
  CommandRequest,
  CommandRunner,
  ExecutionContext,
  MessageEnvelope,
  WakeupTransitionEvent,
  WakeupDriver,
} from '../packages/index.ts';

function directory(t: TestContext): string {
  const root = mkdtempSync(join(tmpdir(), 'dealer-wakeup-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return root;
}

let counter = 0;
function alert(id: string, patch: Partial<MessageEnvelope> = {}): MessageEnvelope {
  counter += 1;
  return {
    id,
    networkId: 'team',
    traceId: id,
    from: { nodeId: 'ed25519:' + 'a'.repeat(64), member: 'sender', nodeName: 'laptop' },
    routing: { mode: 'unicast' },
    kind: 'alerts',
    priority: 'normal',
    subject: `Alert ${counter}`,
    body: 'alert body',
    payload: {},
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: '',
    ...patch,
  };
}

test('wake transitions log changing defer reasons, recovery and fences once per edge', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  store.parkWakeDelivery('already-fenced', 'previous outcome unknown');
  const events: WakeupTransitionEvent[] = [];
  let now = Date.now();
  let action = 'busy';
  const service = new WakeupRedriveService({
    store, now: () => now, flushIntervalMs: 100_000, onTransition: event => events.push(event),
    drivers: [{
      name: 'test',
      async deliver({ target, mailboxId, preview }) {
        if (action === 'gone') return { kind: 'disarm', reason: action };
        if (action === 'unknown') {
          store.beginWakeDelivery(mailboxId, target.bindingRevision);
          store.parkWakeDelivery(mailboxId, 'receipt missing');
          return { kind: 'noop', reason: 'receipt missing' };
        }
        if (action !== 'ready') return { kind: 'defer', reason: action };
        store.completeWakeDelivery(mailboxId, preview.items.at(-1)!.sequence);
        return { kind: 'delivered', pointer: 'pointer' };
      },
    }],
  });
  t.after(async () => { await service.stop(); store.close(); });
  const force = { force: true };
  await service.flushMailbox('already-fenced', force);
  assert.deepEqual(events, [], 'reloading an existing fence does not create a new transition');
  store.enqueue([alert('log-edge')], { wakeTarget: { driver: 'test', coalesceMs: 60_000 } });
  await service.flushMailbox('default', force);
  now += 100;
  await service.flushMailbox('default', force);
  now += 100;
  action = 'draft';
  await service.flushMailbox('default', force);
  now += 100;
  action = 'ready';
  await service.flushMailbox('default', force);
  assert.deepEqual(events.map(({ state }) => state), ['deferred', 'deferred', 'delivered']);
  assert.equal(events[0].reason, 'busy');
  assert.equal(events[1].reason, 'draft');
  assert.equal(events[2].attemptCount, 3);
  assert.equal(events[2].waitMs, 300);

  store.enqueue([alert('log-fence')]);
  action = 'unknown';
  await service.flushMailbox('default', force);
  await service.flushMailbox('default', force);
  store.upsertWakeTarget('default', { deliveryInDoubt: undefined, attemptCount: 0, lastWakeError: undefined });
  store.enqueue([alert('log-disarm')]);
  action = 'gone';
  await service.flushMailbox('default', force);
  await service.flushMailbox('default', force);
  assert.deepEqual(events.slice(3).map(({ state }) => state), ['fenced', 'unfenced', 'disarmed']);
  assert.equal(events[3].reason, 'receipt missing');
  assert.equal(events[5].reason, 'gone');
});

function textOf(call: CommandRequest): string {
  return String(call.args[call.args.indexOf('--text') + 1]);
}

function bodyOf(call: CommandRequest): string {
  return String(call.args[call.args.indexOf('--body') + 1]);
}

function terminalSends(calls: readonly CommandRequest[]): CommandRequest[] {
  return calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'send');
}

function sendsTo(calls: readonly CommandRequest[], handle: string): CommandRequest[] {
  return terminalSends(calls).filter(
    call => String(call.args[call.args.indexOf('--terminal') + 1]) === handle,
  );
}

function agentLaunches(calls: readonly CommandRequest[]): CommandRequest[] {
  return calls.filter(call => call.args[0] === 'agent' && call.args[1] === 'launch');
}

interface FakeTerminalRow {
  handle: string;
  connected: boolean;
  writable: boolean;
  agentIdentity?: string;
  preview?: string;
  tabId?: string;
  leafId?: string;
  recordedPaneKey?: string;
}

interface FakeOrcaAgent {
  state: string;
  stateStartedAt?: number;
  updatedAt?: number;
  programStatus?: { state?: string; kind?: string; observedAt?: number };
  paneKey?: string;
  parentPaneKey?: string | null;
  address?: string;
  hasLivePty?: boolean;
}

interface FakeOrcaChild {
  path: string;
  worktreeId: string;
  childWorktreeIds?: string[];
  unverifiableTerminalCount: number;
  agents?: FakeOrcaAgent[];
  terminals?: FakeTerminalRow[];
  terminalsTruncated?: boolean;
  lineage?: { createdByTerminalHandle?: string };
}

/** Minimal Orca inventory: one fixed workspace whose `terminal create` adds a live tab. */
function fakeOrcaWorkspace(workspacePath: string, initial: FakeTerminalRow[] = [], wrapperAgent = 'antigravity') {
  const state = {
    calls: [] as CommandRequest[],
    terminals: [...initial],
    waitOk: true,
    created: 0,
    agents: undefined as FakeOrcaAgent[] | undefined,
    unverifiableTerminalCount: 0,
    terminalVerdict: undefined as string | undefined,
    liveTerminalCount: undefined as number | undefined,
    children: [] as FakeOrcaChild[],
    childWorktreeIds: undefined as string[] | undefined,
  };
  const runner: CommandRunner = async request => {
    state.calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            worktrees: [{
              path: workspacePath,
              worktreeId: `repo::${workspacePath}`,
              childWorktreeIds: state.childWorktreeIds ?? state.children.map(child => child.worktreeId),
              unverifiableTerminalCount: state.unverifiableTerminalCount,
              terminalVerdict: state.terminalVerdict,
              liveTerminalCount: state.liveTerminalCount,
              agents: state.agents ?? state.terminals.filter(t => t.connected).map(t => ({ state: 'done', ...(t.tabId && t.leafId ? { paneKey: `${t.tabId}:${t.leafId}` } : {}) })),
            }, ...state.children.map(({ path, worktreeId, childWorktreeIds, unverifiableTerminalCount, agents }) =>
              ({ path, worktreeId, childWorktreeIds, unverifiableTerminalCount, agents }))],
          },
        }),
      };
    }
    if (request.args[0] === 'worktree' && request.args[1] === 'list') {
      const worktrees = state.children.map(({ worktreeId, lineage }) => ({ id: worktreeId, lineage }));
      return { stdout: JSON.stringify({ ok: true, result: { worktrees } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'list') {
      const child = state.children.find(item =>
        request.args.includes(`id:${item.worktreeId}`) || request.args.includes(`path:${item.path}`),
      );
      return { stdout: JSON.stringify({ ok: true, result: {
        terminals: child ? child.terminals ?? [] : state.terminals, truncated: child?.terminalsTruncated,
      } }) };
    }
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      assert.equal(request.args.includes('--prompt'), false, 'native agent launch must never pass --prompt');
      state.created += 1;
      const handle = `term-new-${state.created}`;
      const agentIdx = request.args.indexOf('--agent');
      const agentIdentity = agentIdx >= 0 ? String(request.args[agentIdx + 1]) : wrapperAgent;
      state.agents?.push({ state: 'done', paneKey: `${handle}:root` });
      state.terminals.push({ handle, connected: true, writable: true, agentIdentity, preview: '> ', tabId: handle, leafId: 'root' });
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            outcome: { kind: 'terminal', handle },
          },
        }),
      };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      state.created += 1;
      const handle = `term-new-${state.created}`;
      const executable = request.args[request.args.indexOf('--command') + 1]?.split(' ')[0];
      const agentIdentity = executable === 'agy' ? 'antigravity'
        : executable === 'claude' || executable === 'codex' ? executable : wrapperAgent;
      state.agents?.push({ state: 'done', paneKey: `${handle}:root` });
      state.terminals.push({ handle, connected: true, writable: true, agentIdentity, preview: '> ', tabId: handle, leafId: 'root' });
      return { stdout: JSON.stringify({ ok: true, result: { terminal: { handle } } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'close') {
      const index = request.args.indexOf('--terminal');
      const handle = index >= 0 ? request.args[index + 1] : undefined;
      if (handle) state.terminals = state.terminals.filter(terminal => terminal.handle !== handle);
      return { stdout: '{"ok":true}' };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'wait') {
      return { stdout: JSON.stringify({ ok: state.waitOk }) };
    }
    return { stdout: '{"ok":true}' };
  };
  return { runner, state };
}

const probeMailbox = 'stream:alert-wave:1';
const probeTerminal = {
  handle: 'term-wave',
  connected: true,
  writable: true,
  agentIdentity: 'antigravity',
  tabId: 'wave',
  leafId: 'root',
  preview: '',
};

function slotProbeFixture(t: TestContext, options: { wave?: boolean; paneKey?: string } = {}) {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const orca = fakeOrcaWorkspace(root, [{ ...probeTerminal }]);
  if (options.wave) {
    store.enqueue([alert('wave')], { mailboxId: probeMailbox });
    store.check({ mailboxId: probeMailbox });
  }
  store.upsertWakeTarget(probeMailbox, {
    driver: 'orca-terminal',
    rotateAfterWaves: 1,
    driverConfig: { workspacePath: root, terminalHandle: probeTerminal.handle, paneKey: options.paneKey },
  });
  return { root, store, ...orca, ...startSlotProbeService(t, store, orca.runner) };
}

function startSlotProbeService(
  t: TestContext,
  store: MailboxStore,
  commandRunner: CommandRunner,
  options: { canInheritSlotTarget?: (mailboxId: string, baseMailboxId: string) => boolean } = {},
) {
  const errors: unknown[] = [];
  const service = new WakeupRedriveService({
    store, drivers: createTestWakeupDrivers({ commandRunner }),
    flushIntervalMs: 100_000, onError: error => errors.push(error),
    ...(options.canInheritSlotTarget ? { canInheritSlotTarget: options.canInheritSlotTarget } : {}),
  });
  t.after(() => service.stop());
  return { service, errors };
}

test('slot probe uses agent state, the composer draft and TUI-idle for a leased wave', async t => {
  const { service, state, errors } = slotProbeFixture(t, { wave: true, paneKey: 'wave:root' });
  state.agents = [{ state: 'working', paneKey: 'wave:root' }];
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  state.agents[0].state = 'done';
  state.terminals[0].preview = '> approval draft';
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  state.terminals[0].preview = '';
  state.waitOk = false;
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  state.waitOk = true;
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: false, ready: false, reason: 'quiescent_leased_wave',
  });
  assert.deepEqual(errors, []);
});

const busyProgramStatuses = [
  { status: { state: 'blocked', kind: 'question' }, expectedReason: 'Agent blocked (programStatus=blocked:question)' },
  { status: { state: 'blocked', kind: 'permission' }, expectedReason: 'Agent blocked (programStatus=blocked:permission)' },
  { status: { state: 'blocked', kind: 'auth' }, expectedReason: 'Agent blocked (programStatus=blocked:auth)' },
  { status: { state: 'working' }, expectedReason: 'Agent busy (programStatus=working)' },
  { status: { state: 'unknown' }, expectedReason: 'Agent busy (programStatus=unknown)' },
];

test('Orca program status gates slot probes, same-tab delivery and rotation', async t => {
  for (const { status: programStatus, expectedReason } of busyProgramStatuses) {
    await t.test(programStatus.kind ?? programStatus.state, async t => {
      const { service, state, store } = slotProbeFixture(t, { paneKey: 'wave:root' });
      state.agents = [{ state: 'done', paneKey: 'wave:root', programStatus }];
      assert.deepEqual(await service.probeSlot(probeMailbox), { busy: true, ready: false, reason: expectedReason });

      store.enqueue([alert('blocked-slot')], { mailboxId: probeMailbox });
      const sameTab = await service.flushMailbox(probeMailbox, { force: true });
      assert.equal(sameTab.woke, false);
      assert.equal(sameTab.reason, expectedReason);

      store.upsertWakeTarget(probeMailbox, { completedWaves: 1 });
      const rotation = await service.flushMailbox(probeMailbox, { force: true });
      assert.equal(rotation.woke, false);
      assert.equal(rotation.reason, expectedReason);
      assert.equal(state.created, 0);
      assert.equal(state.calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'close'), false);
      assert.equal(terminalSends(state.calls).length, 0);
    });
  }

  for (const programState of ['idle', 'done', 'error']) {
    await t.test(programState, async t => {
      const { service, state, store } = slotProbeFixture(t, { paneKey: 'wave:root' });
      state.agents = [{ state: 'done', paneKey: 'wave:root', programStatus: { state: programState } }];
      assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
      store.enqueue([alert('quiescent-slot')], { mailboxId: probeMailbox });
      const delivery = await service.flushMailbox(probeMailbox, { force: true });
      assert.equal(delivery.woke, true, delivery.reason);
      assert.equal(state.created, 0);
      assert.equal(sendsTo(state.calls, probeTerminal.handle).length, 1);
    });
  }
});

test('a descendant waiting on Orca AskQuestion blocks delivery to its parent', async t => {
  const { root, service, state, store } = slotProbeFixture(t, { paneKey: 'wave:root' });
  const childAgent: FakeOrcaAgent = {
    state: 'done', parentPaneKey: 'wave:root', programStatus: { state: 'blocked', kind: 'question' },
  };
  state.children = [{
    path: join(root, 'child'), worktreeId: 'child', unverifiableTerminalCount: 0,
    agents: [childAgent], terminals: [{ ...probeTerminal, handle: 'term-child', tabId: 'child' }],
  }];
  store.enqueue([alert('parent-wake')], { mailboxId: probeMailbox });
  const blocked = await service.flushMailbox(probeMailbox, { force: true });
  assert.equal(blocked.woke, false);
  assert.equal(blocked.reason, 'Child worktree child: Agent blocked (programStatus=blocked:question)');
  assert.equal(terminalSends(state.calls).length, 0);

  childAgent.programStatus = { state: 'idle' };
  const delivery = await service.flushMailbox(probeMailbox, { force: true });
  assert.equal(delivery.woke, true, delivery.reason);
  assert.equal(sendsTo(state.calls, probeTerminal.handle).length, 1);
});

test('done historical child worktrees allow slot readiness, rotation and leased-wave quiescence', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
  const { runner, state } = fakeOrcaWorkspace(root, [{ ...probeTerminal }, sibling]);
  const restoredTerminal = {
    handle: 'term-restored-child', connected: true, writable: true, agentIdentity: 'claude', preview: '────\n❯\n────',
  };
  const draftTerminal = {
    handle: 'term-draft-child', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> draft',
  };
  const restoredChild: FakeOrcaChild = {
    path: join(root, 'restored-child'), worktreeId: 'restored-child', unverifiableTerminalCount: 0,
    agents: [{ state: 'done', parentPaneKey: null }], terminals: [restoredTerminal],
    lineage: { createdByTerminalHandle: 'term-retired-8-waves-ago' },
    childWorktreeIds: ['draft-child'],
  };
  state.childWorktreeIds = [restoredChild.worktreeId];
  state.children = [restoredChild, {
    path: join(root, 'draft-child'), worktreeId: 'draft-child', unverifiableTerminalCount: 0,
    agents: [{ state: 'done', parentPaneKey: null }], terminals: [draftTerminal],
    lineage: { createdByTerminalHandle: restoredTerminal.handle },
  }];
  const commandRunner: CommandRunner = async request => {
    const output = await runner(request);
    if (request.args[0] === 'terminal' && request.args[1] === 'wait' && request.args.includes(restoredTerminal.handle)) {
      return { stdout: '{"ok":false,"error":{"code":"timeout","message":"timeout"}}', exitCode: 1 };
    }
    return output;
  };
  const waitedHandles = () => state.calls
    .filter(call => call.args[0] === 'terminal' && call.args[1] === 'wait')
    .map(call => call.args[call.args.indexOf('--terminal') + 1]);
  const { service, errors } = startSlotProbeService(t, store, commandRunner);
  store.upsertWakeTarget(probeMailbox, {
    driver: 'orca-terminal', rotateAfterWaves: 1,
    driverConfig: { workspacePath: root, terminalHandle: probeTerminal.handle, paneKey: 'wave:root' },
  });

  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  assert.deepEqual(waitedHandles(), [probeTerminal.handle]);

  state.calls.length = 0;
  store.upsertWakeTarget(probeMailbox, { completedWaves: 1 });
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  assert.deepEqual(waitedHandles(), []);
  store.enqueue([alert('next-wave')], { mailboxId: probeMailbox });
  const wake = await service.flushMailbox(probeMailbox, { force: true });
  assert.equal(wake.woke, true, wake.reason);
  assert.equal(wake.rotated, true);
  assert.deepEqual(waitedHandles(), ['term-new-1', 'term-new-1']);
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);

  const lease = store.check({ mailboxId: probeMailbox });
  assert.ok(lease.deliveryId);
  assert.equal(store.inspectSlotObligations(probeMailbox).hasPendingWave, true);
  state.calls.length = 0;
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: false, ready: false, reason: 'quiescent_leased_wave',
  });
  restoredChild.agents = [{ state: 'working', parentPaneKey: null }];
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  assert.deepEqual(new Set(waitedHandles()), new Set(['term-new-1']));
  assert.deepEqual(errors, []);
});

test('slot probe follows a closed terminal’s pane to its active child worktree', async t => {
  const { root, service, state, errors } = slotProbeFixture(t, { wave: true, paneKey: 'wave:root' });
  state.terminals = [];
  state.children = [{
    path: join(root, 'child'), worktreeId: 'child', unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: 'wave:root' }],
  }];
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  state.children[0].agents = [];
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: false, ready: false, reason: 'terminal_gone',
  });
  assert.deepEqual(errors, []);
});

test('a vanished pane still gates workspace and Orca run readiness on its own work', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling', preview: '> human draft' };
  const { runner, state } = fakeOrcaWorkspace(root, [sibling]);
  const paneKey = 'vanished:root';
  const terminalHandle = 'term-vanished';
  const ownChild: FakeOrcaChild = {
    path: join(root, 'own-child'), worktreeId: 'own-child', unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: paneKey }],
    terminals: [{ ...probeTerminal, handle: 'term-child' }],
    lineage: { createdByTerminalHandle: terminalHandle },
  };
  state.children = [ownChild, {
    path: join(root, 'sibling-child'), worktreeId: 'sibling-child', unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: 'sibling:root' }],
  }];
  state.agents = [{ state: 'working', paneKey: 'sibling:root' }];
  store.upsertWakeTarget(probeMailbox, {
    driver: 'orca-run', driverConfig: { workspacePath: root, paneKey, terminalHandle, runId: 'run-test' },
  });
  const { service, errors } = startSlotProbeService(t, store, request =>
    request.args[0] === 'orchestration' && request.args[1] === 'worker-list'
      ? Promise.resolve({ stdout: '{"ok":true,"result":{"workers":[]}}' })
      : runner(request),
  );
  const workspaceIdle = () => checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, {
    targetPaneKey: paneKey, targetTerminalHandle: terminalHandle,
  });
  const assertBusy = async () => {
    assert.equal((await workspaceIdle()).idle, false);
    assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  };

  await assertBusy();
  ownChild.agents = [{ state: 'working', parentPaneKey: null }];
  await assertBusy();
  ownChild.agents = [{ state: 'done', parentPaneKey: null }];
  state.agents.push({ state: 'working', paneKey });
  await assertBusy();
  state.agents.pop();
  state.agents.push({ state: 'working' });
  await assertBusy();
  state.agents[1].state = 'done';
  assert.equal((await workspaceIdle()).idle, true);
  const slot = await service.probeSlot(probeMailbox);
  assert.equal(slot.busy, false, slot.reason);
  assert.equal(slot.ready, true, slot.reason);
  assert.deepEqual(errors, []);
});

test('slot probe leaves an active sibling child alone when the leased terminal is gone without a pane', async t => {
  const { root, store, service, state } = slotProbeFixture(t, { wave: true });
  const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
  state.terminals = [sibling];
  state.children = [{
    path: join(root, 'sibling-child'), worktreeId: 'sibling-child', unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: 'sibling:root' }],
  }];
  store.upsertWakeTarget('stream:alert-wave:2', {
    driver: 'orca-terminal', driverConfig: { workspacePath: root, terminalHandle: sibling.handle },
  });
  state.agents = [{ state: 'working', paneKey: 'sibling:root' }];
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: false, ready: false, reason: 'terminal_gone',
  });
  assert.equal(state.calls.some(call =>
    call.args.includes(`id:${state.children[0].worktreeId}`) || call.args.includes(`path:${state.children[0].path}`),
  ), false);
  state.agents = [{ state: 'working', paneKey: 'unmatched:root' }];
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  state.agents = [{ state: 'working' }];
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  state.agents = [];
  state.children[0].agents = [{ state: 'working' }];
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
});

function worktreeListCalls(calls: readonly CommandRequest[]): number {
  return calls.filter(call => call.args[0] === 'worktree' && call.args[1] === 'list').length;
}

for (const mode of ['retiring', 'bound'] as const) {
  test(`an unmatched explicit parent pane blocks a vanished ${mode} terminal despite sibling lineage`, async t => {
    const root = directory(t);
    const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
    const { runner, state } = fakeOrcaWorkspace(root, [sibling]);
    const child: FakeOrcaChild = {
      path: join(root, 'child'), worktreeId: 'child', unverifiableTerminalCount: 0,
      agents: [{ state: 'working', parentPaneKey: '%vanished-retiring-pane' }],
      lineage: { createdByTerminalHandle: sibling.handle },
    };
    state.children = [child];
    const options = mode === 'retiring'
      ? { targetTerminalHandle: null, retiringTerminalHandle: probeTerminal.handle }
      : { targetTerminalHandle: probeTerminal.handle, excludedHandles: new Set([sibling.handle]) };
    const idle = async () => (await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, options)).idle;

    assert.equal(await idle(), false);
    child.agents!.push({ state: 'working', parentPaneKey: null });
    assert.equal(await idle(), false, 'missing pane records cannot override an unmatched explicit parent');
    child.agents = [{ state: 'working', parentPaneKey: ' sibling:root ' }];
    assert.equal(await idle(), true, 'a known sibling pane positively attributes the child');
    assert.equal(worktreeListCalls(state.calls), 0);
  });
}

test('sibling exclusion requires positive attribution throughout the subtree', async t => {
  const root = directory(t);
  const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
  const { runner, state } = fakeOrcaWorkspace(root, [probeTerminal, sibling]);
  const child: FakeOrcaChild = {
    path: join(root, 'child'), worktreeId: 'child', childWorktreeIds: ['grandchild'],
    unverifiableTerminalCount: 0, agents: [], lineage: { createdByTerminalHandle: sibling.handle },
  };
  const grandchild: FakeOrcaChild = {
    path: join(child.path, 'grandchild'), worktreeId: 'grandchild', unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: ' wave:root ' }],
    lineage: { createdByTerminalHandle: sibling.handle },
  };
  state.childWorktreeIds = [child.worktreeId];
  state.children = [child, grandchild];
  const idle = async () => (await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, {
    targetTerminalHandle: probeTerminal.handle,
  })).idle;

  assert.equal(await idle(), false, 'a grandchild with the target parent pane stays in scope');
  child.agents = [{ state: 'working', parentPaneKey: 'sibling:root' }];
  assert.equal(await idle(), false, 'an explicit sibling parent cannot hide its descendant');
  child.agents = [];
  grandchild.agents = [{ state: 'working', parentPaneKey: null }];
  grandchild.lineage = { createdByTerminalHandle: probeTerminal.handle };
  assert.equal(await idle(), false, 'a grandchild created by the target terminal stays in scope');

  grandchild.lineage.createdByTerminalHandle = sibling.handle;
  state.calls.length = 0;
  assert.equal(await idle(), true);
  assert.equal(worktreeListCalls(state.calls), 1, 'both levels use the same lineage inventory');

  grandchild.unverifiableTerminalCount = 1;
  assert.equal(await idle(), false, 'an unverifiable grandchild stays in scope');
  grandchild.unverifiableTerminalCount = 0;
  grandchild.childWorktreeIds = [child.worktreeId];
  assert.equal(await idle(), false, 'a cycle cannot establish sibling ownership');
  state.children.pop();
  assert.equal(await idle(), false, 'a missing grandchild cannot establish sibling ownership');
});

test('sibling attribution follows a descendant creator terminal during slot probes and rotation', async t => {
  for (const byPane of [false, true]) {
    const { root, store, service, state, runner } = slotProbeFixture(t, { paneKey: 'wave:root' });
    const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
    const childTerminal = { ...probeTerminal, handle: 'term-c1', tabId: 'c1' };
    state.terminals.push(sibling);
    const child: FakeOrcaChild = {
      path: join(root, 'c1'), worktreeId: 'c1', childWorktreeIds: ['c2'], unverifiableTerminalCount: 0,
      agents: byPane ? [{ state: 'working', parentPaneKey: 'sibling:root' }] : [],
      terminals: [childTerminal],
      ...(byPane ? {} : { lineage: { createdByTerminalHandle: sibling.handle } }),
    };
    const grandchild: FakeOrcaChild = {
      path: join(child.path, 'c2'), worktreeId: 'c2', unverifiableTerminalCount: 0,
      agents: [{ state: 'working', parentPaneKey: null }], lineage: { createdByTerminalHandle: childTerminal.handle },
    };
    state.childWorktreeIds = [child.worktreeId];
    state.children = [child, grandchild];

    if (!byPane) {
      child.lineage!.createdByTerminalHandle = probeTerminal.handle;
      assert.equal((await service.probeSlot(probeMailbox)).busy, true, 'an owned creator cannot pass through its terminals');
      child.lineage!.createdByTerminalHandle = sibling.handle;
    }
    grandchild.agents![0].parentPaneKey = 'wave:root';
    assert.equal((await service.probeSlot(probeMailbox)).busy, true, 'explicit ownership wins over transitive lineage');
    grandchild.agents![0].parentPaneKey = null;
    child.terminals = [];
    assert.equal((await service.probeSlot(probeMailbox)).busy, true, 'the creator terminal must be in the inventory');
    child.terminals = [childTerminal];
    child.terminalsTruncated = true;
    const failed = await service.probeSlot(probeMailbox);
    assert.equal(failed.busy, true);
    assert.match(failed.reason!, /Incomplete Orca terminal inventory/);
    await assert.rejects(checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, {
      targetTerminalHandle: probeTerminal.handle, throwOnProbeError: true,
    }), /Incomplete Orca terminal inventory/);
    child.terminalsTruncated = false;

    const duplicate: FakeOrcaChild = {
      path: join(root, 'c-duplicate'), worktreeId: 'c-duplicate', unverifiableTerminalCount: 0,
      agents: [], terminals: [childTerminal], lineage: { createdByTerminalHandle: sibling.handle },
    };
    state.children.push(duplicate);
    state.childWorktreeIds.push(duplicate.worktreeId);
    assert.equal((await service.probeSlot(probeMailbox)).busy, true, 'an ambiguous creator terminal cannot prove sibling ownership');
    state.children.pop();
    state.childWorktreeIds.pop();

    state.calls.length = 0;
    assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
    assert.equal(worktreeListCalls(state.calls), 1);
    assert.equal(state.calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'list' &&
      (call.args.includes(`id:${child.worktreeId}`) || call.args.includes(`path:${child.path}`))).length, 1);

    store.upsertWakeTarget('stream:alert-wave:2', {
      driver: 'orca-terminal', rotateAfterWaves: 1, driverConfig: { workspacePath: root, terminalHandle: sibling.handle },
    });
    store.upsertWakeTarget(probeMailbox, { completedWaves: 1 });
    store.enqueue([alert('next-wave')], { mailboxId: probeMailbox });
    const wake = await service.flushMailbox(probeMailbox, { force: true });
    assert.equal(wake.woke, true, wake.reason);
    assert.equal(wake.rotated, true);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(store.getWakeTarget(probeMailbox)?.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(sendsTo(state.calls, sibling.handle).length, 0);
  }
});

test('slot probes bound creator proof for vanished handles and cycles', { timeout: 5_000 }, async t => {
  const { root, service, state } = slotProbeFixture(t, { paneKey: 'wave:root' });
  state.terminals.push({ ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' });
  const busyChild = (worktreeId: string, creator: string): FakeOrcaChild => ({
    path: join(root, worktreeId), worktreeId, unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: null }],
    terminals: [{ ...probeTerminal, handle: `term-${worktreeId}` }],
    lineage: { createdByTerminalHandle: creator },
  });
  const vanished = Array.from({ length: 12 }, (_, index) => busyChild(`c-${index}`, `term-vanished-${index}`));
  const cycle = [busyChild('c-cycle-a', 'term-c-cycle-b'), busyChild('c-cycle-b', 'term-c-cycle-a')];
  state.children = [...vanished, ...cycle];

  // The probe stops at the first unprovable subtree. Exercise both forms of dead end.
  for (const first of [vanished[0], cycle[0]]) {
    state.childWorktreeIds = [first.worktreeId,
      ...state.children.filter(child => child !== first).map(child => child.worktreeId)];
    state.calls.length = 0;
    assert.deepEqual(await service.probeSlot(probeMailbox), {
      busy: true, ready: false, reason: `Child worktree ${first.worktreeId}: Agent busy (state=working)`,
    });
    assert.equal(worktreeListCalls(state.calls), 1);
    const terminalLists = state.calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'list');
    for (const child of state.children) {
      assert.equal(terminalLists.filter(call =>
        call.args.includes(`id:${child.worktreeId}`) || call.args.includes(`path:${child.path}`),
      ).length, 1, child.worktreeId);
    }
  }
});

test('durable lineage lets an idle slot rotate and wake while sibling follow-ups are working', async t => {
  const { root, store, service, state } = slotProbeFixture(t);
  const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
  state.terminals.push(sibling);
  state.agents = [{ state: 'done', paneKey: 'wave:root' }, { state: 'working', paneKey: 'sibling:root' }];
  state.children = ['follow-up-a', 'follow-up-b'].map(worktreeId => ({
    path: join(root, worktreeId), worktreeId, unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: null }],
    lineage: { createdByTerminalHandle: ` ${sibling.handle} ` },
  }));

  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  assert.equal(worktreeListCalls(state.calls), 1, 'one lookup covers both children');
  store.upsertWakeTarget('stream:alert-wave:2', {
    driver: 'orca-terminal', rotateAfterWaves: 1, driverConfig: { workspacePath: root, terminalHandle: sibling.handle },
  });
  store.upsertWakeTarget(probeMailbox, { completedWaves: 1 });

  state.children[0].agents!.push({ state: 'done', parentPaneKey: 'wave:root' });
  assert.equal((await service.probeSlot(probeMailbox)).busy, true, 'an explicit parent pane keeps the child in scope');
  state.children[0].agents!.pop();
  state.children[0].unverifiableTerminalCount = 1;
  assert.equal((await service.probeSlot(probeMailbox)).busy, true, 'unverifiable child terminals keep the child in scope');
  state.children[0].unverifiableTerminalCount = 0;

  const siblingAgents = state.children[0].agents;
  state.children[0].agents = undefined;
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'Child worktree follow-up-a has incomplete agent inventory',
  });
  state.children[0].agents = siblingAgents;

  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  state.terminals.pop();
  state.children[0].unverifiableTerminalCount = 1;
  assert.equal((await service.probeSlot(probeMailbox)).busy, true, 'a sibling claim cannot exclude an unverifiable child with one live tab');
  state.children[0].unverifiableTerminalCount = 0;
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true }, 'a sibling claim survives a missing terminal');
  state.terminals.push(sibling);
  state.children[0].agents = undefined;
  store.enqueue([alert('next-wave')], { mailboxId: probeMailbox });
  const blockedWake = await service.flushMailbox(probeMailbox, { force: true });
  assert.equal(blockedWake.woke, false);
  assert.equal(state.created, 0);
  assert.deepEqual(state.terminals.map(terminal => terminal.handle), [probeTerminal.handle, sibling.handle]);
  state.children[0].agents = siblingAgents;
  state.calls.length = 0;
  const wake = await service.flushMailbox(probeMailbox, { force: true });
  assert.equal(wake.woke, true, wake.reason);
  assert.equal(wake.rotated, true);
  assert.equal(worktreeListCalls(state.calls), 3, 'rotation, retirement, and fresh-tab delivery each prove readiness');
  assert.deepEqual(state.terminals.map(terminal => terminal.handle), [sibling.handle, 'term-new-1']);
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
  assert.equal(sendsTo(state.calls, sibling.handle).length, 0);
});

test('durable lineage keeps a slot busy on its own follow-up after the root terminal closes', async t => {
  const { root, store, service, state } = slotProbeFixture(t, { wave: true });
  const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
  state.terminals.push(sibling);
  state.children = [{
    path: join(root, 'follow-up'), worktreeId: 'follow-up', unverifiableTerminalCount: 0,
    agents: [{ state: 'working' }], lineage: { createdByTerminalHandle: probeTerminal.handle },
  }];
  const busy = { busy: true, ready: false, reason: 'Child worktree follow-up: Agent busy (state=working)' };
  assert.deepEqual(await service.probeSlot(probeMailbox), busy);
  state.terminals = [sibling];
  assert.deepEqual(await service.probeSlot(probeMailbox), busy);

  store.ack(store.check({ mailboxId: probeMailbox }).deliveryId!, probeMailbox);
  store.upsertWakeTarget(probeMailbox, { completedWaves: 1 });
  store.enqueue([alert('next-wave')], { mailboxId: probeMailbox });
  for (const terminals of [[probeTerminal, sibling], [sibling]]) {
    state.terminals = terminals;
    const wake = await service.flushMailbox(probeMailbox, { force: true });
    assert.equal(wake.woke, false);
    assert.equal(wake.reason, busy.reason);
  }
  assert.equal(state.created, 0);
  assert.equal(state.calls.some(call => call.args[1] === 'close'), false);
  assert.equal(terminalSends(state.calls).length, 0);
});

test('slot probes consult invalid lineage inventory only for a busy subtree with a possible sibling owner', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(root, [probeTerminal]);
  const child: FakeOrcaChild = {
    path: join(root, 'child'), worktreeId: 'child', unverifiableTerminalCount: 0, agents: [],
    terminals: [{ ...probeTerminal, handle: 'term-child' }],
  };
  state.children = [child];
  const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
  let lineageResponse: unknown;
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] !== 'worktree' || request.args[1] !== 'list') return runner(request);
    state.calls.push(request);
    return { stdout: JSON.stringify(lineageResponse) };
  };
  const { service, errors } = startSlotProbeService(t, store, commandRunner);
  const options = { targetTerminalHandle: probeTerminal.handle };
  store.upsertWakeTarget(probeMailbox, {
    driver: 'orca-terminal', driverConfig: { workspacePath: root, terminalHandle: probeTerminal.handle },
  });
  for (const response of [
    { ok: false }, { ok: true, result: { truncated: true, worktrees: [] } }, { ok: true, result: {} },
  ]) {
    lineageResponse = response;
    state.calls.length = 0;
    for (const terminals of [[probeTerminal], [probeTerminal, sibling]]) {
      state.terminals = terminals;
      child.agents = [];
      assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
    }
    state.terminals = [probeTerminal];
    child.agents = [{ state: 'working' }];
    assert.equal((await service.probeSlot(probeMailbox)).busy, true);
    assert.equal(worktreeListCalls(state.calls), 0);

    state.terminals.push(sibling);
    const failed = await service.probeSlot(probeMailbox);
    assert.equal(failed.busy, true);
    assert.equal(failed.ready, false);
    assert.match(failed.reason!, /Orca worktree list/);
    assert.equal(String(errors.at(-1)), failed.reason);
    assert.equal((await checkOrcaWorkspaceIdle(commandRunner, 'orca', root, undefined, options)).idle, false);
    assert.equal(worktreeListCalls(state.calls), 2);
  }
  assert.equal(errors.length, 3);
});

for (const change of ['draft', 'descendant activity', 'draft during final idle wait'] as const) {
  test(`a cached slot probe cannot authorize delivery after new ${change}`, async t => {
    t.mock.timers.enable({ apis: ['Date'], now: 10_000 });
    const root = directory(t);
    const command = join(root, 'fake-orca');
    const fixture = join(root, 'inventory.json');
    const sends = join(root, 'sends.log');
    const childPath = join(root, 'child');
    const lastWait = join(root, 'last-wait');
    writeFileSync(command, [
      `#!${process.execPath}`,
      'const { readFileSync, appendFileSync, existsSync } = require("node:fs");',
      'const command = process.argv.slice(2, 4).join(" ");',
      `const { worktrees, terminals } = JSON.parse(readFileSync(${JSON.stringify(fixture)}, "utf8"));`,
      `const lastWait = ${JSON.stringify(lastWait)};`,
      `if (${change === 'draft during final idle wait'} && existsSync(lastWait)) {
        if (command === 'terminal wait') appendFileSync(lastWait, 'wait');
        if (command === 'terminal show' && readFileSync(lastWait, 'utf8') === 'waitwait') terminals[0].preview = '> late draft';
      }`,
      `const child = process.argv.includes("id:child") || process.argv.includes(${JSON.stringify('path:' + childPath)});`,
      'const result = command === "worktree ps" ? { worktrees } : command === "terminal list" ? { terminals: child ? [] : terminals } : { terminal: terminals[0] };',
      `if (command === "terminal send") appendFileSync(${JSON.stringify(sends)}, "send\\n");`,
      'process.stdout.write(JSON.stringify({ ok: true, result }));',
      '',
    ].join('\n'), { mode: 0o755 });
    const setInventory = (changed: boolean) => writeFileSync(fixture, JSON.stringify({
      worktrees: [
        { path: root, worktreeId: 'root', childWorktreeIds: ['child'], agents: [], unverifiableTerminalCount: 0 },
        { path: childPath, worktreeId: 'child', agents: changed && change === 'descendant activity'
          ? [{ state: 'working', parentPaneKey: 'wave:root' }] : [], unverifiableTerminalCount: 0 },
      ],
      terminals: [{ ...probeTerminal, preview: changed && change === 'draft' ? '> approval draft' : '' }],
    }));
    setInventory(false);
    writeFileSync(sends, '');
    const store = new MailboxStore(join(root, 'mailbox.json'));
    store.upsertWakeTarget(probeMailbox, {
      driver: 'orca-terminal', coalesceMs: 0,
      driverConfig: { orcaCommand: command, workspacePath: root, terminalHandle: probeTerminal.handle },
    });
    const { service } = startSlotProbeService(t, store, runCommand);
    assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
    setInventory(true);
    writeFileSync(lastWait, '');
    store.enqueue([alert('pending')], { mailboxId: probeMailbox });
    assert.equal((await service.flushMailbox(probeMailbox, { force: true })).woke, false);
    assert.equal(readFileSync(sends, 'utf8'), '');
  });
}

test('the real Orca command runner only requires lineage inventory when it can exclude busy work', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 10_000 });
  const root = directory(t);
  const fakeOrca = join(root, 'fake-orca');
  const fixture = join(root, 'inventory.json');
  const calls = join(root, 'lineage.log');
  const childPath = join(root, 'child');
  const sibling = { ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' };
  writeFileSync(fakeOrca, [
    `#!${process.execPath}`,
    'const { readFileSync, appendFileSync } = require("node:fs");',
    'const command = process.argv.slice(2, 4).join(" ");',
    `const { agents, terminals, lineage } = JSON.parse(readFileSync(${JSON.stringify(fixture)}, "utf8"));`,
    `const childPath = ${JSON.stringify(childPath)};`,
    'const idle = { agents: [], unverifiableTerminalCount: 0 };',
    `const worktrees = [
      { ...idle, path: ${JSON.stringify(root)}, worktreeId: 'root', childWorktreeIds: ['child'] },
      { ...idle, path: childPath, worktreeId: 'child', agents },
    ];`,
    'const child = process.argv.includes("id:child") || process.argv.includes("path:" + childPath);',
    'const result = command === "worktree ps" ? { worktrees } : command === "terminal list" ? { terminals: child ? [] : terminals } : {};',
    `if (command === "worktree list") appendFileSync(${JSON.stringify(calls)}, "list\\n");`,
    'process.stdout.write(JSON.stringify(command === "worktree list" ? lineage : { ok: true, result }));',
    '',
  ].join('\n'), { mode: 0o755 });
  const setInventory = (value: unknown) => {
    writeFileSync(fixture, JSON.stringify(value));
    t.mock.timers.tick(1_500);
  };
  const check = (throwOnProbeError = true) => checkOrcaWorkspaceIdle(runCommand, fakeOrca, root, undefined, {
    targetTerminalHandle: probeTerminal.handle, throwOnProbeError,
  });
  for (const lineage of [
    { ok: false }, { ok: true, result: { truncated: true, worktrees: [] } }, { ok: true, result: {} },
  ]) {
    writeFileSync(calls, '');
    for (const terminals of [[probeTerminal], [probeTerminal, sibling]]) {
      setInventory({ agents: [], terminals, lineage });
      assert.equal((await check()).idle, true);
    }
    const agents = [{ state: 'working' }];
    setInventory({ agents, terminals: [probeTerminal], lineage });
    assert.equal((await check()).idle, false);
    assert.equal(readFileSync(calls, 'utf8'), '');

    setInventory({ agents, terminals: [probeTerminal, sibling], lineage });
    assert.equal((await check(false)).idle, false);
    await assert.rejects(check(), /Orca worktree list/);
    assert.equal(readFileSync(calls, 'utf8'), 'list\nlist\n');
  }
});

test('slot idle checks skip lineage inventory when there are no children or panes already attribute them', async t => {
  const { root, runner, service, state } = slotProbeFixture(t);
  state.terminals.push({ ...probeTerminal, handle: 'term-sibling', tabId: 'sibling' });
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  state.children = [{
    path: join(root, 'sibling-child'), worktreeId: 'sibling-child', unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: 'sibling:root' }],
  }];
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  assert.equal(state.calls.some(call =>
    call.args.includes(`id:${state.children[0].worktreeId}`) || call.args.includes(`path:${state.children[0].path}`),
  ), false);
  state.children[0].agents = [{ state: 'working', parentPaneKey: 'wave:root' }];
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  state.children[0].agents = [{ state: 'working', parentPaneKey: null }];
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', root)).idle, false);
  assert.equal(worktreeListCalls(state.calls), 0);
});

test('a leased slot stays busy when its bound terminal is present but unusable', async t => {
  const { service, state } = slotProbeFixture(t, { wave: true });
  state.terminals[0].writable = false;
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'Terminal is disconnected or not writable',
  });
  state.terminals[0].writable = true;
  state.terminals[0].connected = false;
  assert.equal((await service.probeSlot(probeMailbox)).busy, true);
  state.terminals = [];
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: false, ready: false, reason: 'terminal_gone',
  });
});

test('an outbound question holds its slot across terminal unwritability and disappearance', async t => {
  const { store, service, state } = slotProbeFixture(t, { wave: true });
  const sessionMailbox = `terminal:${probeTerminal.handle}`;
  store.recordOutboundEnvelope(alert('question', {
    semantic: { type: 'question', threadId: 'question', replyMailbox: sessionMailbox },
  }), ['remote'], sessionMailbox);
  const waiting = {
    busy: true, ready: false, reason: 'outbound_thread_open',
  };
  assert.deepEqual(await service.probeSlot(probeMailbox), waiting);
  state.terminals[0].writable = false;
  assert.deepEqual(await service.probeSlot(probeMailbox), waiting);
  state.terminals = [];
  assert.deepEqual(await service.probeSlot(probeMailbox), waiting);
  store.ack(store.check({ mailboxId: probeMailbox }).deliveryId!, probeMailbox);
  assert.deepEqual(await service.probeSlot(probeMailbox), waiting);
  assert.deepEqual(state.calls, []);

  store.recordInboundEnvelope(alert('answer', {
    replyToId: 'question', semantic: { type: 'reply', threadId: 'question' },
  }), sessionMailbox, { committed: false });
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
});

test('a settled or pruned outbound question releases its slot after the terminal is gone', async t => {
  const { store, service, state } = slotProbeFixture(t);
  const sessionMailbox = `terminal:${probeTerminal.handle}`;
  state.terminals = [];
  const ask = (id: string) => store.recordOutboundEnvelope(alert(id, {
    semantic: { type: 'question', threadId: id, replyMailbox: sessionMailbox },
  }), ['remote'], sessionMailbox);
  ask('question-to-settle');
  assert.equal((await service.probeSlot(probeMailbox)).reason, 'outbound_thread_open');
  store.recordInboundEnvelope(alert('settlement', {
    semantic: { type: 'settle', threadId: 'question-to-settle', outcome: 'succeeded' },
  }), sessionMailbox, { committed: false });
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });

  ask('question-to-prune');
  assert.equal((await service.probeSlot(probeMailbox)).reason, 'outbound_thread_open');
  assert.ok(store.pruneOutboundThreadRecord('question-to-prune'));
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
});

test('fixed workspace, direct terminal and Orca run slots stay busy on unanswered post-ack questions', async t => {
  const { root, store, service } = slotProbeFixture(t);
  const cases = [
    {
      mailboxId: 'stream:fixed',
      driver: 'orca-terminal',
      driverConfig: { workspacePath: root, terminalHandle: probeTerminal.handle },
    },
    {
      mailboxId: 'terminal:term-direct',
      driver: 'orca-terminal',
      driverConfig: { terminalHandle: 'term-direct' },
    },
    { mailboxId: 'stream:run', driver: 'orca-run', driverConfig: { runId: 'run-worker' } },
  ];
  // The fixed stream owns this terminal for the case below.
  store.upsertWakeTarget(probeMailbox, { driverConfig: { terminalHandle: undefined } });
  for (const { mailboxId, driver, driverConfig } of cases) {
    store.enqueue([alert(`wave-${mailboxId}`)], { mailboxId });
    const lease = store.check({ mailboxId });
    store.upsertWakeTarget(mailboxId, { driver, driverConfig });
    const questionId = `question-${mailboxId}`;
    store.recordOutboundEnvelope(alert(questionId, {
      semantic: { type: 'question', threadId: questionId, replyMailbox: mailboxId },
    }), ['remote'], mailboxId);
    store.ack(lease.deliveryId!, mailboxId);
    assert.deepEqual(await service.probeSlot(mailboxId), {
      busy: true, ready: false, reason: 'outbound_thread_open',
    }, mailboxId);
  }
});

test('an Orca run is busy with a leased wave and an outbound question even without a workspace', async t => {
  const { store, service, state } = slotProbeFixture(t, { wave: true });
  store.upsertWakeTarget(probeMailbox, {
    driver: 'orca-run', rotateAfterWaves: undefined, driverConfig: { runId: 'run-worker' },
  });
  store.recordOutboundEnvelope(alert('run-question', {
    semantic: { type: 'question', threadId: 'run-question', replyMailbox: probeMailbox },
  }), ['remote'], probeMailbox);
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'outbound_thread_open',
  });
  assert.deepEqual(state.calls, []);
});

test('Orca run readiness requires inactive workers and an observed idle coordinator', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const runId = 'run-probe';
  let workers = [{ state: 'ready', outcome: 'in_progress' }];
  let activeWorkerOnNextPage = true;
  let coordinatorHandle: string | undefined = probeTerminal.handle;
  let waitOk = true;
  const { service, errors } = startSlotProbeService(t, store, async request => {
    const [surface, action] = request.args;
    if (surface === 'orchestration' && action === 'worker-list') {
      const base = ['orchestration', 'worker-list', '--run', runId];
      if (activeWorkerOnNextPage && !request.args.includes('--cursor')) {
        assert.deepEqual(request.args, [...base, '--json']);
        return { stdout: '{"ok":true,"result":{"workers":[{"state":"succeeded"}],"nextCursor":"next"}}' };
      }
      assert.deepEqual(request.args, [...base, ...(activeWorkerOnNextPage ? ['--cursor', 'next'] : []), '--json']);
      return { stdout: JSON.stringify({ ok: true, result: { workers } }) };
    }
    if (surface === 'orchestration' && action === 'run-show') {
      assert.deepEqual(request.args, ['orchestration', 'run-show', '--id', runId, '--full', '--json']);
      return { stdout: JSON.stringify({ ok: true, result: { run: { coordinator_handle: coordinatorHandle } } }) };
    }
    assert.equal(surface, 'terminal');
    assert.ok(request.args.includes(probeTerminal.handle));
    if (action === 'show') return { stdout: JSON.stringify({ ok: true, result: { terminal: probeTerminal } }) };
    assert.equal(action, 'wait');
    return { stdout: JSON.stringify({ ok: waitOk }) };
  });
  store.upsertWakeTarget(probeMailbox, { driver: 'orca-run' });
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'orca-run target requires runId',
  });
  store.upsertWakeTarget(probeMailbox, { driverConfig: { runId } });
  const claim = service.claim(probeMailbox);
  store.enqueue([alert('run-wave')], { mailboxId: probeMailbox });
  const lease = store.check({ mailboxId: probeMailbox });
  store.completeWakeDelivery(probeMailbox, lease.items[0].sequence);
  claim.dispose();
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'Orca run has active workers',
  });
  store.ack(lease.deliveryId!, probeMailbox);
  assert.equal((await service.probeSlot(probeMailbox)).reason, 'Orca run has active workers');

  workers = [{ state: 'succeeded', outcome: 'succeeded' }];
  activeWorkerOnNextPage = false;
  waitOk = false;
  assert.match((await service.probeSlot(probeMailbox)).reason!, /Terminal is busy/);
  coordinatorHandle = undefined;
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'Orca run coordinator activity is unobservable',
  });
  coordinatorHandle = probeTerminal.handle;
  waitOk = true;
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  assert.deepEqual(errors, []);
});

test('an empty auto-create slot checks workspace provisioning without creating it', async t => {
  const repoRoot = directory(t);
  const workspacePath = join(repoRoot, 'missing-workspace');
  const store = new MailboxStore(join(repoRoot, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  const { service, errors } = startSlotProbeService(t, store, async request => {
    calls.push(request);
    assert.equal(request.args[0], 'worktree');
    assert.ok(['ps', 'list'].includes(request.args[1]));
    return { stdout: '{"ok":true,"result":{"worktrees":[]}}' };
  });
  store.upsertWakeTarget(probeMailbox, {
    driver: 'orca-terminal', driverConfig: { workspacePath, autoCreateWorkspace: true, repoRoot },
  });
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  assert.deepEqual(calls.map(call => call.args[1]), ['ps', 'list']);
  assert.equal(calls[1].cwd, repoRoot);
  assert.equal(existsSync(workspacePath), false);
  assert.deepEqual(errors, []);

  store.upsertWakeTarget(probeMailbox, { driverConfig: { repoRoot: undefined } });
  const failed = await service.probeSlot(probeMailbox);
  assert.equal(failed.busy, true);
  assert.equal(failed.ready, false);
  assert.match(failed.reason!, /requires a receiver-local repoRoot/);
  assert.equal(errors.length, 1);
});

test('a linked standing workspace defaults to provisioning only when the probe proves it missing', async t => {
  const root = directory(t);
  const projectRoot = join(root, 'project');
  mkdirSync(join(projectRoot, '.dealer'), { recursive: true });
  writeFileSync(join(projectRoot, '.dealer/project.json'), JSON.stringify({
    schema: 'the-dealer-project/v1', projectId: 'prod', defaultNetworkId: 'local',
  }));
  const workspacePath = join(projectRoot, 'worktrees', 'tools-alert');
  const calls: CommandRequest[] = [];
  let provisioned = false;
  let terminalCount = 0;
  const handles: string[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    const [surface, action] = request.args;
    if (surface === 'worktree' && action === 'ps') {
      return { stdout: JSON.stringify({ ok: true, result: { truncated: false, worktrees: provisioned
        ? [{
            path: workspacePath, worktreeId: 'tools-alert', unverifiableTerminalCount: 0,
            agents: handles.map(handle => ({ state: 'done', paneKey: `${handle}:root` })),
          }]
        : [] } }) };
    }
    if (surface === 'worktree' && action === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { worktrees: provisioned ? [{ path: workspacePath }] : [] } }) };
    }
    if (surface === 'worktree' && action === 'create') {
      assert.deepEqual(request.args.slice(0, 5), ['worktree', 'create', '--no-parent', '--name', 'tools-alert']);
      assert.equal(request.args.at(-1), '--json');
      assert.equal(request.cwd, projectRoot);
      provisioned = true;
      return { stdout: JSON.stringify({ ok: true, result: { path: workspacePath } }) };
    }
    if (surface === 'terminal' && action === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { terminals: handles.map(handle => ({
        handle, connected: true, writable: true, tabId: handle, leafId: 'root',
        agentIdentity: 'antigravity', preview: '> ',
      })) } }) };
    }
    if (surface === 'agent' && action === 'launch') {
      assert.equal(request.args.includes('--prompt'), false);
      terminalCount += 1;
      const handle = `term-${terminalCount}`;
      handles.push(handle);
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            outcome: { kind: 'terminal', handle },
          },
        }),
      };
    }
    if (surface === 'terminal' && action === 'create') {
      terminalCount += 1;
      const handle = `term-${terminalCount}`;
      handles.push(handle);
      return { stdout: JSON.stringify({ ok: true, result: { handle } }) };
    }
    if (surface === 'terminal' && action === 'close') {
      const handle = request.args[request.args.indexOf('--terminal') + 1];
      const index = handles.indexOf(handle);
      if (index >= 0) handles.splice(index, 1);
      return { stdout: '{"ok":true}' };
    }
    return { stdout: '{"ok":true}' };
  };
  const runtime = await makeNode(t, root, 'prodalert', {
    commandRunner: runner,
    patch: {
      executors: ['inbox', 'orca-wave'],
      projects: [{ projectId: 'prod', rootPath: projectRoot }],
      topicBindings: {
        'wave.alert.v1': { executor: 'orca-wave', streamKey: 'tools-alert', workspacePath, projectId: 'prod' },
      },
      wave: { flushIntervalMs: 100_000 },
    },
  });
  const mailboxId = 'stream:tools-alert';
  const bound = runtime.mailbox.getWakeTarget(mailboxId)!;
  assert.equal(bound.driverConfig?.workspacePath, workspacePath);
  assert.equal(bound.driverConfig?.repoRoot, projectRoot);
  assert.equal(bound.driverConfig?.autoCreateWorkspace, true);
  assert.equal(bound.rotateAfterWaves, 1);

  // The probe confirms provisioning is possible without creating anything.
  assert.deepEqual(await runtime.probeSlot(mailboxId), { busy: false, ready: true });
  assert.equal(existsSync(workspacePath), false);
  assert.equal(calls.some(call => call.args[0] === 'worktree' && call.args[1] === 'create'), false);

  const emit = (id: string) => runtime.emitter.emit({
    networkId: 'local',
    routing: { mode: 'unicast', targets: ['member:prodalert'] },
    kind: 'wave.alert.v1',
    subject: `Alert ${id}`,
    body: 'Alert details',
    payload: { streamKey: 'tools-alert' },
  });
  assert.equal((await emit('linked-first')).receipts[0].stage, 'dispatched');
  assert.equal(provisioned, true);
  assert.equal(terminalCount, 1);
  const delivered = runtime.mailbox.getWakeTarget(mailboxId)!;
  assert.equal(delivered.driverConfig?.workspacePath, workspacePath);
  assert.equal(delivered.driverConfig?.terminalHandle, 'term-1');
  assert.equal(delivered.pendingWake, false);
  assert.equal(agentLaunches(calls).length, 1);
  const pointers = sendsTo(calls, 'term-1').filter(call =>
    textOf(call).includes(`dealer inbox check --mailbox ${mailboxId} --json`));
  assert.equal(pointers.length, 1);

  // A healthy workspace never pays for another `worktree list` inventory.
  const listCalls = () => calls.filter(call => call.args[0] === 'worktree' && call.args[1] === 'list').length;
  const createCalls = () => calls.filter(call => call.args[0] === 'worktree' && call.args[1] === 'create').length;
  const listsBefore = listCalls();
  assert.equal(listsBefore, 2, 'only the missing-workspace probe and lazy provisioning list the inventory');
  assert.equal((await emit('linked-second')).receipts[0].stage, 'dispatched');
  assert.equal(listCalls(), listsBefore);
  assert.equal(createCalls(), 1);
});

test('an explicit autoCreateWorkspace false never provisions a missing standing workspace', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'missing-workspace');
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return { stdout: '{"ok":true,"result":{"truncated":false,"worktrees":[]}}' };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  const binding = { executor: 'orca-wave', streamKey: 'tools-alert', workspacePath, repoRoot: root, autoCreateWorkspace: false };
  await createOrcaWaveExecutorPlugin({ store, wakeup: service, commandRunner: runner, resolveTopicBinding: () => binding })
    .execute([alert('explicit-false', { kind: 'wave.alert.v1', payload: { streamKey: 'tools-alert' } })],
      { networkId: 'team', nodeId: 'receiver', traceId: 'explicit-false' }, {});
  const target = store.getWakeTarget('stream:tools-alert')!;
  assert.equal(target.driverConfig?.workspacePath, workspacePath);
  assert.equal(target.driverConfig?.repoRoot, root);
  assert.equal(target.driverConfig?.autoCreateWorkspace, false);
  assert.equal(target.pendingWake, false);
  assert.equal(calls.some(call => call.args[0] === 'worktree' && call.args[1] === 'list'), false);
  assert.equal(calls.some(call => call.args[0] === 'worktree' && call.args[1] === 'create'), false);
});

test('a sender payload workspace can never inherit provisioning without a receiver repo root', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'sender-impostor');
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return { stdout: '{"ok":true,"result":{"truncated":false,"worktrees":[]}}' };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  await createOrcaWaveExecutorPlugin({ store, wakeup: service, commandRunner: runner, resolveTopicBinding: () => undefined })
    .execute([alert('untrusted-workspace', {
      kind: 'wave.alert.v1', payload: { streamKey: 'tools-alert', workspacePath },
    })], { networkId: 'team', nodeId: 'receiver', traceId: 'untrusted-workspace' }, {});
  const target = store.getWakeTarget('stream:tools-alert')!;
  assert.equal(target.driverConfig?.workspacePath, workspacePath);
  assert.equal(target.driverConfig?.repoRoot, undefined);
  assert.equal(target.driverConfig?.autoCreateWorkspace, undefined);
  assert.equal(target.pendingWake, false);
  assert.equal(calls.some(call => call.args[0] === 'worktree' && call.args[1] === 'list'), false);
  assert.equal(calls.some(call => call.args[0] === 'worktree' && call.args[1] === 'create'), false);
  assert.equal(store.list({ mailboxId: 'stream:tools-alert' }).queuedCount, 1);
});

test('a slot probe inherits its base workspace only through an explicit authoritative decision', async t => {
  const repoRoot = directory(t);
  const workspacePath = join(repoRoot, 'missing-workspace');
  const store = new MailboxStore(join(repoRoot, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    assert.equal(request.args[0], 'worktree');
    assert.ok(['ps', 'list'].includes(request.args[1]));
    return { stdout: '{"ok":true,"result":{"worktrees":[]}}' };
  };
  store.upsertWakeTarget('stream:tools-alert', {
    driver: 'orca-terminal',
    driverConfig: { workspacePath, repoRoot, autoCreateWorkspace: false },
  });
  const persisted = structuredClone(store.listWakeTargets());

  // A missing wake target alone is never evidence: without the composition root's decision the
  // slot stays unbound and is independently ready.
  const unconfigured = startSlotProbeService(t, store, runner);
  assert.deepEqual(await unconfigured.service.probeSlot('stream:tools-alert:2'), { busy: false, ready: true });
  assert.equal(calls.length, 0);
  assert.equal(store.getWakeTarget('stream:tools-alert:2'), undefined);
  assert.deepEqual(store.listWakeTargets(), persisted);
  assert.deepEqual(unconfigured.errors, []);

  // The injected decision projects the base workspace read-only, without persisting anything.
  const { service, errors } = startSlotProbeService(t, store, runner, {
    canInheritSlotTarget: (mailboxId, baseMailboxId) =>
      mailboxId === 'stream:tools-alert:2' && baseMailboxId === 'stream:tools-alert',
  });
  assert.deepEqual(await service.probeSlot('stream:tools-alert:2'), {
    busy: true, ready: false, reason: 'Workspace not found',
  });
  assert.deepEqual(calls.map(call => call.args[1]), ['ps']);
  assert.equal(store.getWakeTarget('stream:tools-alert:2'), undefined);
  assert.deepEqual(store.listWakeTargets(), persisted);

  store.upsertWakeTarget('stream:tools-alert', { driverConfig: { autoCreateWorkspace: true } });
  calls.length = 0;
  assert.deepEqual(await service.probeSlot('stream:tools-alert:2'), { busy: false, ready: true });
  assert.deepEqual(calls.map(call => call.args[1]), ['ps', 'list']);
  assert.equal(calls[1].cwd, repoRoot);
  assert.equal(store.getWakeTarget('stream:tools-alert:2'), undefined);
  assert.deepEqual(errors, []);
});

test('a runtime slot probe inherits its base workspace only when the authoritative topic binding says so', async t => {
  const root = directory(t);
  const projectRoot = join(root, 'project');
  mkdirSync(join(projectRoot, '.dealer'), { recursive: true });
  writeFileSync(join(projectRoot, '.dealer/project.json'), JSON.stringify({
    schema: 'the-dealer-project/v1', projectId: 'prod', defaultNetworkId: 'local',
  }));
  const fixedWorkspace = join(root, 'missing-fixed');
  const managedWorkspace = join(projectRoot, 'worktrees', 'managed-alert');
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return { stdout: '{"ok":true,"result":{"truncated":false,"worktrees":[]}}' };
    }
    if (request.args[0] === 'worktree' && request.args[1] === 'list') {
      return { stdout: '{"ok":true,"result":{"worktrees":[]}}' };
    }
    return { stdout: '{"ok":true}' };
  };
  const runtime = await makeNode(t, root, 'slotalert', {
    commandRunner: runner,
    patch: {
      executors: ['inbox', 'orca-wave'],
      projects: [{ projectId: 'prod', rootPath: projectRoot }],
      topicBindings: {
        'wave.alert.v1:tools-alert': {
          executor: 'orca-wave', streamKey: 'tools-alert', workspacePath: fixedWorkspace, autoCreateWorkspace: false,
        },
        'wave.alert.v2:tools-alert-b': {
          executor: 'orca-wave', streamKey: 'tools-alert-b', workspacePath: managedWorkspace, projectId: 'prod',
        },
      },
      wave: { flushIntervalMs: 100_000 },
    },
  });
  assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert')?.driverConfig?.autoCreateWorkspace, false);
  assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert-b')?.driverConfig?.autoCreateWorkspace, true);

  calls.length = 0;
  assert.deepEqual(await runtime.probeSlot('stream:tools-alert:2'), {
    busy: true, ready: false, reason: 'Workspace not found',
  });
  assert.equal(calls.some(call => call.args[0] === 'worktree' && call.args[1] === 'list'), false);
  assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert:2'), undefined);
  assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert')?.driverConfig?.workspacePath, fixedWorkspace);

  calls.length = 0;
  assert.deepEqual(await runtime.probeSlot('stream:tools-alert-b:2'), { busy: false, ready: true });
  const inventories = calls.filter(call => call.args[0] === 'worktree' && call.args[1] === 'list');
  assert.equal(inventories.length, 1);
  assert.equal(inventories[0].cwd, projectRoot);
  assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert-b:2'), undefined);
  assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert-b')?.driverConfig?.workspacePath, managedWorkspace);
});

for (const [name, slotBinding] of [
  ['inbox', { executor: 'inbox' }],
  ['orca-spawn', { executor: 'orca-spawn', projectId: 'prod' }],
] as const) {
  test(`an explicit ${name} slot binding never inherits the base Orca workspace`, async t => {
    const root = directory(t);
    const projectRoot = join(root, 'project');
    mkdirSync(join(projectRoot, '.dealer'), { recursive: true });
    writeFileSync(join(projectRoot, '.dealer/project.json'), JSON.stringify({
      schema: 'the-dealer-project/v1', projectId: 'prod', defaultNetworkId: 'local',
    }));
    const calls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      calls.push(request);
      if (request.args[0] === 'worktree') {
        return { stdout: '{"ok":true,"result":{"truncated":false,"worktrees":[]}}' };
      }
      return { stdout: '{"ok":true}' };
    };
    const runtime = await makeNode(t, root, `slot-${name}`, {
      commandRunner: runner,
      patch: {
        executors: ['inbox', 'orca-wave', 'orca-spawn'],
        projects: [{ projectId: 'prod', rootPath: projectRoot }],
        topicBindings: {
          'wave.alert.v1:tools-alert': {
            executor: 'orca-wave', streamKey: 'tools-alert',
            workspacePath: join(root, 'missing-base'), autoCreateWorkspace: false,
          },
          'wave.alert.v1:tools-alert:2': slotBinding,
        },
        wave: { flushIntervalMs: 100_000 },
      },
    });
    assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert')?.driverConfig?.autoCreateWorkspace, false);
    calls.length = 0;
    assert.deepEqual(await runtime.probeSlot('stream:tools-alert:2'), { busy: false, ready: true });
    assert.equal(calls.length, 0);
    assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert:2'), undefined);
  });
}

test('a missing slot target without an authoritative topic binding never inherits by name', async t => {
  const root = directory(t);
  const runtime = await makeNode(t, root, 'unbound-slot', {
    commandRunner: async request => {
      throw new Error(`Unexpected external command: ${request.args.join(' ')}`);
    },
  });
  runtime.mailbox.upsertWakeTarget('stream:tools-alert', {
    driver: 'orca-terminal',
    driverConfig: { workspacePath: join(root, 'missing-workspace') },
  });
  assert.deepEqual(await runtime.probeSlot('stream:tools-alert:2'), { busy: false, ready: true });
  assert.equal(runtime.mailbox.getWakeTarget('stream:tools-alert:2'), undefined);
});

test('terminal wait timeouts are busy observations and server failures retain their diagnostics', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const terminalMailbox = `terminal:${probeTerminal.handle}`;
  store.upsertWakeTarget(terminalMailbox, {
    driver: 'orca-terminal', driverConfig: { terminalHandle: probeTerminal.handle },
  });
  let waitResult: Awaited<ReturnType<CommandRunner>> = {
    stdout: '{"ok":false,"error":{"code":"timeout","message":"timeout"}}', exitCode: 1,
  };
  let rejectWait = false;
  const { service, errors } = startSlotProbeService(t, store, async request => {
    if (request.args[1] === 'show') {
      return { stdout: JSON.stringify({ ok: true, result: { terminal: probeTerminal } }) };
    }
    assert.equal(request.args[1], 'wait');
    if (rejectWait) throw Object.assign(new Error(waitResult.stderr || waitResult.stdout), waitResult);
    return waitResult;
  });
  for (const rejectsOnExit of [false, true]) {
    rejectWait = rejectsOnExit;
    const timeout = await service.probeSlot(terminalMailbox);
    assert.equal(timeout.busy, true);
    assert.equal(timeout.ready, false);
    assert.match(timeout.reason!, /Terminal is busy/);
    assert.deepEqual(errors, []);
  }

  const failures = [
    { result: { stdout: '{"ok":false,"error":{"code":"runtime_unavailable","message":"Orca daemon unreachable"}}', exitCode: 1 }, diagnostic: 'Orca daemon unreachable' },
    { result: { stdout: '', stderr: 'connection refused', exitCode: 1 }, diagnostic: 'connection refused' },
  ];
  rejectWait = false;
  for (const { result, diagnostic } of failures) {
    waitResult = result;
    const failed = await service.probeSlot(terminalMailbox);
    assert.equal(failed.busy, true);
    assert.equal(failed.ready, false);
    assert.ok(failed.reason?.includes(diagnostic), failed.reason);
    assert.ok(String(errors.at(-1)).includes(diagnostic));
  }
  assert.equal(errors.length, failures.length);
});

test('an empty rotating slot is ready when its retired terminal is idle or gone', async t => {
  const { store, service, state, errors } = slotProbeFixture(t);
  const retired = { ...probeTerminal, handle: 'term-retired', tabId: 'retired' };
  state.terminals.push(retired);
  state.agents = [{ state: 'working', paneKey: 'retired:root' }];
  store.upsertWakeTarget(probeMailbox, {
    completedWaves: 1, driverConfig: { retiredTerminalHandle: retired.handle },
  });
  assert.equal((await service.probeSlot(probeMailbox)).ready, false);
  state.agents[0].state = 'done';
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  state.terminals.pop();
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
  assert.equal(store.getWakeTarget(probeMailbox)?.driverConfig?.retiredTerminalHandle, retired.handle);
  assert.deepEqual(errors, []);
});

test('slot probe answers from the ledger without invoking Orca when there is no host work to inspect', async t => {
  const { store, service, state } = slotProbeFixture(t, { wave: true });
  assert.deepEqual(await service.probeSlot('stream:alert-wave:2'), { busy: false, ready: true });
  const claim = service.claim(probeMailbox);
  assert.equal(service.isWakeInFlight(probeMailbox), true);
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'wakeup_in_flight',
  });
  // A fence written while an in-process claim is active still reports wakeup_in_flight (not fenced).
  store.beginWakeDelivery(probeMailbox);
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'wakeup_in_flight',
  });
  claim.dispose();
  assert.equal(service.isWakeInFlight(probeMailbox), false);
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, fenced: true, reason: 'wake_fenced',
  });
  const [wave] = store.check({ mailboxId: probeMailbox }).items;
  store.completeWakeDelivery(probeMailbox, wave.sequence);
  store.upsertWakeTarget(probeMailbox, { pendingWake: true, earliestWakeAt: Date.now() + 60_000 });
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'wakeup_pending',
  });
  store.upsertWakeTarget(probeMailbox, { pendingWake: false, earliestWakeAt: 0 });
  const replyMailbox = `terminal:${probeTerminal.handle}`;
  store.enqueue([alert('session-reply')], { mailboxId: replyMailbox });
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'session_reply_pending',
  });
  store.ack(store.check({ mailboxId: replyMailbox }).deliveryId!, replyMailbox);
  // A live claim or in-flight wake on the pinned session mailbox must report wakeup_in_flight
  // on the owning rotating stream rather than prematurely reporting session_wake_fenced.
  const sessionClaim = service.claim(replyMailbox);
  store.beginWakeDelivery(replyMailbox);
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, reason: 'wakeup_in_flight',
  });
  sessionClaim.dispose();
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true, ready: false, fenced: true, reason: 'session_wake_fenced',
  });
  store.clearWakeFence({ mailboxId: replyMailbox });
  const targetMailbox = 'stream:prod-release';
  const release = alert('release', {
    kind: 'release.prod.v1', semantic: { type: 'message', threadId: 'release', replyMailbox, targetMailbox },
  });
  store.recordOutboundEnvelope(release, [release.from.nodeId], replyMailbox);
  store.enqueue([release], { mailboxId: targetMailbox });
  assert.equal((await service.probeSlot(probeMailbox)).reason, 'local_outbound_pending');
  assert.deepEqual(state.calls, []);
});

test('slot probe is busy after wave acknowledgement until queued and leased downstream mail is acknowledged', async t => {
  for (const replyMailbox of [`terminal:${probeTerminal.handle}`, probeMailbox]) {
    await t.test(replyMailbox, async t => {
      const { store, service, state } = slotProbeFixture(t, { wave: true });
      const targetMailbox = 'stream:prod-release';
      const release = alert('release', {
        kind: 'release.prod.v1', semantic: { type: 'message', threadId: 'release', replyMailbox, targetMailbox },
      });
      store.recordOutboundEnvelope(release, [release.from.nodeId], replyMailbox);
      store.enqueue([release], { mailboxId: targetMailbox });
      store.ack(store.check({ mailboxId: probeMailbox }).deliveryId!, probeMailbox);

      const busy = { busy: true, ready: false, reason: 'local_outbound_pending' };
      assert.deepEqual(await service.probeSlot(probeMailbox), busy);
      const downstreamLease = store.check({ mailboxId: targetMailbox });
      assert.deepEqual(await service.probeSlot(probeMailbox), busy);
      assert.deepEqual(state.calls, []);
      store.ack(downstreamLease.deliveryId!, targetMailbox);
      assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
    });
  }
});

test('slot probe stays busy on a settled thread while another downstream message is queued or leased', async t => {
  const { store, service, state } = slotProbeFixture(t, { wave: true });
  const replyMailbox = `terminal:${probeTerminal.handle}`;
  const targetMailbox = 'stream:prod-release';
  const release = alert('release', {
    kind: 'release.prod.v1', semantic: { type: 'message', threadId: 'release', replyMailbox, targetMailbox },
  });
  store.recordOutboundEnvelope(release, [release.from.nodeId], replyMailbox);
  store.enqueue([alert('follow-up', {
    semantic: { type: 'message', threadId: release.id, targetMailbox },
  })], { mailboxId: targetMailbox });
  store.recordInboundEnvelope(alert('settlement', {
    semantic: { type: 'settle', threadId: release.id, outcome: 'succeeded' },
  }), replyMailbox, { committed: false });

  const busy = { busy: true, ready: false, reason: 'local_outbound_pending' };
  assert.deepEqual(await service.probeSlot(probeMailbox), busy);
  const downstreamLease = store.check({ mailboxId: targetMailbox });
  assert.deepEqual(await service.probeSlot(probeMailbox), busy);
  store.ack(store.check({ mailboxId: probeMailbox }).deliveryId!, probeMailbox);
  assert.deepEqual(await service.probeSlot(probeMailbox), busy);
  assert.deepEqual(state.calls, []);
  store.ack(downstreamLease.deliveryId!, targetMailbox);
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });
});

test('slot probe reports failed Orca reads and fails closed', async t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const reports: unknown[] = [];
  let response: Awaited<ReturnType<CommandRunner>> = { stdout: '', stderr: 'Orca unavailable', exitCode: 1 };
  const service = new WakeupRedriveService({
    store,
    drivers: createTestWakeupDrivers({ commandRunner: async () => response }),
    onError: error => reports.push(error),
  });
  t.after(() => service.stop());

  store.upsertWakeTarget(probeMailbox, { driver: 'orca-run', driverConfig: { workspacePath } });
  const failed = await service.probeSlot(probeMailbox);
  assert.equal(failed.busy, true);
  assert.equal(failed.ready, false);
  assert.match(failed.reason!, /Orca unavailable/);

  response = { stdout: '{"ok":true,"result":{"truncated":true,"worktrees":[]}}' };
  assert.match((await service.probeSlot(probeMailbox)).reason!, /Incomplete workspace inventory/);

  store.upsertWakeTarget(probeMailbox, {
    driver: 'orca-terminal', driverConfig: { terminalHandle: probeTerminal.handle },
  });
  response = { stdout: 'not JSON' };
  const unreadable = await service.probeSlot(probeMailbox);
  assert.equal(unreadable.busy, true);
  assert.equal(unreadable.ready, false);
  assert.equal(reports.length, 3);
  assert.ok(reports[2] instanceof SyntaxError);
});

async function cli(runtime: DealerNodeRuntime, ...args: string[]) {
  const out: string[] = [];
  const err: string[] = [];
  const code = await runDealerCli([...args, '--json'], {
    runtime,
    stdout: line => out.push(line),
    stderr: line => err.push(line),
  });
  assert.equal(code, 0, err.join('\n') || out.join('\n'));
  return JSON.parse(out.join('\n'));
}

async function until(check: () => boolean, message: string): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!check()) {
    assert.ok(Date.now() < deadline, `Timed out: ${message}`);
    await new Promise(resolve => setTimeout(resolve, 25));
  }
}

async function makeNode(
  t: TestContext,
  root: string,
  member: string,
  options: {
    patch?: Record<string, unknown>;
    commandRunner?: CommandRunner;
  } = {},
) {
  const runtime = await new DealerNodeRuntime({
    stateDir: join(root, member),
    member,
    name: member,
    profile: 'headless-relay',
    transport: { discoveryDir: join(root, 'mesh') },
    commandRunner:
      options.commandRunner ??
      (async () => {
        throw new Error('Unexpected external command');
      }),
    patch: { defaultExecutor: 'inbox', ...(options.patch ?? {}) },
  }).start();
  t.after(() => runtime.stop());
  return runtime;
}

test('daemon restart preserves busy waves and delivers exactly one single-line pointer', async t => {
  const root = directory(t);
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    return { stdout: '{"ok":true}' };
  };
  let idle = false;
  const stateDir = join(root, 'state');
  const workspacePath = join(root, 'workspace');
  const make = () =>
    new DealerNodeRuntime({
      stateDir,
      member: 'worker',
      name: 'worker',
      profile: 'dedicated-worker',
      transport: { discoveryDir: join(root, 'mesh') },
      commandRunner: runner,
      wakeupIdleCheck: async () => ({ idle }),
      patch: {
        defaultExecutor: 'orca-wave',
        executorConfig: {
          'orca-wave': { runId: 'run-alerts', workspacePath },
        },
        wave: { flushIntervalMs: 100_000 },
      },
    });
  const first = await make().start();
  const emit = () =>
    first.emitter.emit({
      networkId: 'local',
      routing: { mode: 'unicast', targets: ['member:worker'] },
      kind: 'alerts',
      subject: 'Busy alert',
      body: 'details',
      payload: {
        executor: 'orca-wave',
        streamKey: 'alerts',
        runId: 'run-alerts',
        workspacePath,
      },
    });
  assert.equal((await emit()).receipts[0].stage, 'dispatched');
  assert.equal((await emit()).receipts[0].stage, 'dispatched');
  assert.equal(calls.length, 0, 'a busy workspace must never receive text');
  assert.equal(first.mailbox.list({ mailboxId: 'stream:alerts' }).queuedCount, 2);
  assert.equal(first.mailbox.getWakeTarget('stream:alerts')!.pendingWake, true);
  await first.stop();

  calls.length = 0;
  idle = true;
  const second = await make().start();
  t.after(() => second.stop());
  await second.flushWakeups();
  const orchestration = calls.filter(call => call.args[0] === 'orchestration');
  assert.equal(orchestration.length, 1);
  assert.equal(
    orchestration[0].args[orchestration[0].args.indexOf('--subject') + 1],
    'Dealer wakeup (stream:alerts)',
  );
  const pointer = bodyOf(orchestration[0]);
  assert.match(pointer, /^You have 2 Dealer message\(s\) in stream:alerts/);
  assert.equal(/[\r\n]/.test(pointer), false);
  assert.equal(second.mailbox.getWakeTarget('stream:alerts')!.pendingWake, false);

  const lease = second.mailbox.check({ mailboxId: 'stream:alerts' });
  assert.match(lease.deliveryId!, /^dlv_[0-9a-f]{12}$/);
  assert.equal(lease.items.length, 2);
  assert.equal(new Set(lease.items.map(item => item.leaseId)).size, 1);
});

test('unacked recovery pointer suppresses rotation, and the acknowledged wave opens a fresh session tab', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'workspace');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-alerts', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  const enqueue = (ids: readonly string[]) =>
    store.enqueue(ids.map(id => alert(id)), {
      mailboxId: 'stream:alerts',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { terminalHandle: 'term-alerts', workspacePath, workspaceComment: 'Dealer: alerts' },
      },
    });

  enqueue(['a', 'b']);
  const delivered = await service.flushMailbox('stream:alerts');
  const firstSends = sendsTo(state.calls, 'term-alerts');
  assert.equal(firstSends.length, 1, JSON.stringify(delivered));
  assert.match(textOf(firstSends[0]), /^You have 2 Dealer message\(s\) in stream:alerts/);
  assert.equal(terminalSends(state.calls).some(call => textOf(call) === '/new'), false);

  const lease = store.check({ mailboxId: 'stream:alerts' });
  enqueue(['c']);
  await service.flushMailbox('stream:alerts');
  const dual = sendsTo(state.calls, 'term-alerts').at(-1)!;
  assert.match(
    textOf(dual),
    new RegExp(`^Unacknowledged Dealer batch ${lease.deliveryId} \\+ 1 newer message\\(s\\) in stream:alerts \\[`),
  );
  assert.equal(terminalSends(state.calls).some(call => textOf(call) === '/new'), false);
  assert.equal(state.created, 0, 'an unacknowledged batch never rotates');

  store.ack(lease.deliveryId!);
  await service.flushMailbox('stream:alerts');
  assert.equal(state.created, 1, 'the acknowledged wave opens exactly one new session tab');
  const launched = agentLaunches(state.calls)[0]!;
  assert.ok(launched);
  assert.equal(launched.args[launched.args.indexOf('--agent') + 1], 'antigravity');
  assert.equal(launched.args[launched.args.indexOf('--worktree') + 1], `path:${workspacePath}`);
  assert.equal(launched.args[launched.args.indexOf('--surface') + 1], 'terminal');
  assert.equal(launched.args.includes('--prompt'), false);
  assert.equal(state.calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'create'), false);
  const freshSends = sendsTo(state.calls, 'term-new-1');
  assert.equal(freshSends.length, 1);
  assert.match(textOf(freshSends[0]), /^You have 1 Dealer message\(s\) in stream:alerts/);
  assert.equal(/[\r\n]/.test(textOf(freshSends[0])), false);
  assert.equal(store.getWakeTarget('stream:alerts')!.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(store.getWakeTarget('stream:alerts')!.completedWaves, 0);
  // The retained tab keeps its history: it is never reset, cleared or written to again.
  assert.equal(sendsTo(state.calls, 'term-alerts').length, 2);
  assert.equal(terminalSends(state.calls).some(call => textOf(call) === '/new'), false);
  assert.equal(terminalSends(state.calls).some(call => textOf(call) === '\x15'), false);
});

test('rotation with custom command persists the new session tab before tui-idle and the next tick reuses it', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'fixed');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-rotate', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('rotate-now')], {
    mailboxId: 'stream:rotate',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-rotate', interactiveCommand: 'agy --model custom' },
    },
  });

  state.waitOk = false;
  const first = await service.flushMailbox('stream:rotate');
  assert.equal(first.woke, false);
  assert.equal(first.rotated, true);
  assert.equal(first.reason, 'Terminal is busy');
  assert.equal(state.created, 1);
  assert.equal(store.getWakeTarget('stream:rotate')!.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(store.getWakeTarget('stream:rotate')!.completedWaves, 0);
  assert.equal(store.getWakeTarget('stream:rotate')!.pendingWake, true);
  assert.equal(terminalSends(state.calls).length, 0, 'no pointer is written before the TUI is idle');

  state.waitOk = true;
  const second = await service.flushMailbox('stream:rotate', { force: true });
  assert.equal(second.woke, true);
  assert.equal(second.rotated, false);
  assert.equal(state.created, 1, 'the persisted tab is reused instead of creating another');
  const pointer = terminalSends(state.calls).at(-1)!;
  assert.equal(pointer.args[pointer.args.indexOf('--terminal') + 1], 'term-new-1');
  assert.match(textOf(pointer), /^You have 1 Dealer message\(s\) in stream:rotate/);
  assert.equal(store.getWakeTarget('stream:rotate')!.pendingWake, false);
  assert.equal(store.getWakeTarget('stream:rotate')!.completedWaves, 0);
  assert.equal(terminalSends(state.calls).some(call => textOf(call) === '/new'), false);
  // One slot keeps at most one live terminal: the retired tab is closed after the launch commits.
  const close = state.calls.find(call => call.args[0] === 'terminal' && call.args[1] === 'close')!;
  assert.deepEqual(close.args, ['terminal', 'close', '--terminal', 'term-rotate', '--json']);
  assert.equal(close.args.includes('--tab'), false, 'the whole retired tab is closed, not reused');
  assert.deepEqual(state.terminals.map(terminal => terminal.handle), ['term-new-1']);
});

test('rotation waits for the retiring slot agent before it opens the replacement tab', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'slot-busy');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-slot', tabId: 'slot-1', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-other', tabId: 'slot-2', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> human draft' },
  ]);
  state.agents = [{ state: 'working', paneKey: 'slot-1:root' }, { state: 'done', paneKey: 'slot-2:root' }];
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('busy-slot')], {
    mailboxId: 'stream:slot-busy',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-slot', paneKey: 'slot-1:root' },
    },
  });

  const deferred = await service.flushMailbox('stream:slot-busy');
  assert.equal(deferred.woke, false);
  assert.equal(deferred.reason, 'Agent busy (state=working)');
  assert.equal(state.created, 0, 'a busy slot never opens a second live terminal');
  assert.equal(state.calls.some(call => call.args[1] === 'close'), false, 'the busy tab is not retired');
  assert.equal(terminalSends(state.calls).length, 0);

  state.agents = [{ state: 'done', paneKey: 'slot-1:root' }, { state: 'done', paneKey: 'slot-2:root' }];
  const rotated = await service.flushMailbox('stream:slot-busy', { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(state.created, 1);
  const close = state.calls.find(call => call.args[0] === 'terminal' && call.args[1] === 'close')!;
  assert.deepEqual(close.args, ['terminal', 'close', '--terminal', 'term-slot', '--json']);
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-slot'), false);
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-other'), true, 'other slots keep their tabs');
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.equal(sendsTo(state.calls, 'term-other').length, 0, 'a human tab is never hijacked');
});

test('rotation waits for a child worktree owned by the retiring slot pane', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'slot-child');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-slot', tabId: 'slot-1', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const child = {
    worktreeId: 'child-slot',
    path: join(workspacePath, 'child'),
    unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: 'slot-1:root' }] as FakeOrcaAgent[],
    terminals: [{ handle: 'term-child', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' }],
  };
  state.children = [child];
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('child-busy')], {
    mailboxId: 'stream:slot-child',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-slot', paneKey: 'slot-1:root' },
    },
  });

  const deferred = await service.flushMailbox('stream:slot-child');
  assert.equal(deferred.woke, false);
  assert.equal(deferred.reason, 'Child worktree child: Agent busy (state=working)');
  assert.equal(state.created, 0, 'a working child worktree keeps the slot on its one terminal');
  assert.equal(state.calls.some(call => call.args[1] === 'close'), false, 'the busy slot is not retired');

  child.agents = [{ state: 'done', parentPaneKey: 'slot-1:root' }];
  const rotated = await service.flushMailbox('stream:slot-child', { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(state.created, 1);
  const close = state.calls.find(call => call.args[0] === 'terminal' && call.args[1] === 'close')!;
  assert.deepEqual(close.args, ['terminal', 'close', '--terminal', 'term-slot', '--json']);
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-slot'), false);
  assert.equal(agentLaunches(state.calls).length, 1);
});

test('a failed retiring-terminal close stays durable, surfaces a warning, and retries on the next wakeup', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'close-fail');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  let closeOk = false;
  const errors: unknown[] = [];
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'close' && !closeOk) {
      state.calls.push(request);
      // A transient CLI failure (not a deterministic refusal): the tab is still listed.
      return { stdout: '', exitCode: 1 };
    }
    return runner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    onError: error => errors.push(error),
    drivers: createTestWakeupDrivers({ commandRunner }),
  });
  t.after(() => service.stop());
  const enqueue = (id: string) =>
    store.enqueue([alert(id)], {
      mailboxId: 'stream:close-fail',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        completedWaves: 1,
        driverConfig: { workspacePath, terminalHandle: 'term-old' },
      },
    });

  enqueue('close-fails');
  const rotated = await service.flushMailbox('stream:close-fail');
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.match(String(rotated.warning), /Retired terminal close failed \(term-old\): Orca terminal close failed/);
  assert.equal(errors.length, 1, 'the failed close is reported, never swallowed');
  assert.equal(
    store.getWakeTarget('stream:close-fail')!.driverConfig?.retiredTerminalHandle,
    'term-old',
    'an unconfirmed close stays durable for retry',
  );
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-old'), true);
  assert.equal(agentLaunches(state.calls).length, 1);

  closeOk = true;
  enqueue('close-retries');
  const retried = await service.flushMailbox('stream:close-fail', { force: true });
  assert.equal(retried.woke, true, retried.reason);
  assert.equal(retried.warning, undefined);
  assert.equal(store.getWakeTarget('stream:close-fail')!.driverConfig?.retiredTerminalHandle, undefined);
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-old'), false, 'the retry closes the retired tab');
  assert.equal(errors.length, 1, 'a successful retry reports nothing new');
});

test('rotation fails closed when the retiring terminal cannot be attributed to one pane', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'unattributed');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-slot', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-other', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  state.agents = [{ state: 'working' }, { state: 'done' }];
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('unattributed')], {
    mailboxId: 'stream:unattributed',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-slot' },
    },
  });

  const deferred = await service.flushMailbox('stream:unattributed');
  assert.equal(deferred.woke, false);
  assert.equal(deferred.reason, 'Agent busy (state=working)');
  assert.equal(state.created, 0, 'a busy unattributed slot never gains a second live terminal');
  assert.equal(state.calls.some(call => call.args[1] === 'close'), false);

  state.agents = [{ state: 'done' }, { state: 'done' }];
  const rotated = await service.flushMailbox('stream:unattributed', { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(state.created, 1);
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-slot'), false);
});

test('a terminal awaiting retirement close is excluded from sibling selection', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'reserve');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-retiring', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  // A previous rotation's close failed, so the tab is still reserved while its owner retries.
  store.upsertWakeTarget('stream:retiring-owner', {
    driver: 'orca-terminal',
    rotateAfterWaves: 1,
    driverConfig: { workspacePath, terminalHandle: 'term-current', retiredTerminalHandle: 'term-retiring' },
  });
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('sibling')], {
    mailboxId: 'stream:sibling',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-retiring' },
    },
  });

  const sibling = await service.flushMailbox('stream:sibling', { force: true });
  assert.equal(sibling.woke, true, sibling.reason);
  assert.equal(state.created, 1, 'the sibling opens its own tab instead of the retiring one');
  assert.equal(store.getWakeTarget('stream:sibling')!.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(sendsTo(state.calls, 'term-retiring').length, 0, 'an awaiting-retirement tab is never selected');
  assert.equal(
    store.getWakeTarget('stream:retiring-owner')!.driverConfig?.retiredTerminalHandle,
    'term-retiring',
    'the reservation belongs to its owner until the close is confirmed',
  );
});

test('retirement rechecks activity after launch and on later attempts', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const fake = fakeOrcaWorkspace(root, [{ ...probeTerminal }]);
  const retiringAgent: FakeOrcaAgent = { state: 'done', paneKey: 'wave:root' };
  fake.state.agents = [retiringAgent];
  const { service } = startSlotProbeService(t, store, async request => {
    const result = await fake.runner(request);
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      retiringAgent.programStatus = { state: 'blocked', kind: 'question' };
    }
    return result;
  });
  store.upsertWakeTarget(probeMailbox, {
    driver: 'orca-terminal', rotateAfterWaves: 1, completedWaves: 1,
    driverConfig: { workspacePath: root, terminalHandle: probeTerminal.handle, paneKey: 'wave:root' },
  });
  store.enqueue([alert('next-wave')], { mailboxId: probeMailbox });
  const rotated = await service.flushMailbox(probeMailbox, { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(store.getWakeTarget(probeMailbox)?.driverConfig?.retiredTerminalHandle, probeTerminal.handle);
  assert.equal(fake.state.calls.some(call => call.args[1] === 'close'), false);

  for (const { status: programStatus } of busyProgramStatuses) {
    retiringAgent.programStatus = programStatus;
    store.enqueue([alert(`retirement-${programStatus.kind ?? programStatus.state}`)], { mailboxId: probeMailbox });
    assert.equal((await service.flushMailbox(probeMailbox, { force: true })).woke, true);
    assert.equal(fake.state.calls.some(call => call.args[1] === 'close'), false, JSON.stringify(programStatus));
  }

  retiringAgent.state = 'working';
  retiringAgent.programStatus = { state: 'idle' };
  store.enqueue([alert('another-item')], { mailboxId: probeMailbox });
  assert.equal((await service.flushMailbox(probeMailbox, { force: true })).woke, true);
  assert.equal(fake.state.calls.some(call => call.args[1] === 'close'), false);

  retiringAgent.state = 'done';
  store.enqueue([alert('after-retired-finished')], { mailboxId: probeMailbox });
  assert.equal((await service.flushMailbox(probeMailbox, { force: true })).woke, true);
  assert.equal(fake.state.calls.filter(call => call.args[1] === 'close').length, 1);
  assert.equal(store.getWakeTarget(probeMailbox)?.driverConfig?.retiredTerminalHandle, undefined);
});

test('a retired terminal claimed by another mailbox before the close boundary is left alone', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'claim-race');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      // A sibling binds the retiring tab after the idle proof but before the close boundary.
      store.upsertWakeTarget('stream:sibling-claim', {
        driver: 'orca-terminal',
        driverConfig: { workspacePath, terminalHandle: 'term-old' },
      });
    }
    return runner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('claim-race')], {
    mailboxId: 'stream:claim-race',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-old' },
    },
  });

  const rotated = await service.flushMailbox('stream:claim-race');
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(
    state.calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'close'),
    false,
    'a tab another mailbox now actively owns is never closed',
  );
  assert.equal(store.getWakeTarget('stream:claim-race')!.driverConfig?.retiredTerminalHandle, undefined);
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-old'), true, 'the claimed tab stays live');
  assert.equal(agentLaunches(state.calls).length, 1);
});

test('an unconfirmed retiring-terminal close defers the next rotation instead of overwriting it', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'retry-before-rotate');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-1', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  let closeOk = false;
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'close' && !closeOk) {
      state.calls.push(request);
      // A transient CLI failure (not a deterministic refusal): the tab is still listed.
      return { stdout: '', exitCode: 1 };
    }
    return runner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner }),
  });
  t.after(() => service.stop());
  const mailboxId = 'stream:retry-before-rotate';
  const ack = () => {
    const lease = store.check({ mailboxId });
    store.ack(lease.deliveryId!);
  };

  store.enqueue([alert('wave-one')], {
    mailboxId,
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-1' },
    },
  });
  const first = await service.flushMailbox(mailboxId);
  assert.equal(first.woke, true, first.reason);
  assert.equal(first.rotated, true);
  assert.equal(state.created, 1);
  assert.match(String(first.warning), /Retired terminal close failed \(term-1\)/);
  assert.equal(store.getWakeTarget(mailboxId)!.driverConfig?.retiredTerminalHandle, 'term-1');

  ack();
  store.enqueue([alert('wave-two')], { mailboxId });
  const deferred = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(deferred.woke, false);
  assert.match(String(deferred.reason), /Retired terminal close failed \(term-1\)/);
  assert.equal(deferred.rotated, undefined);
  assert.equal(state.created, 1, 'the next rotation waits for the earlier retired tab to close');
  assert.equal(
    store.getWakeTarget(mailboxId)!.driverConfig?.retiredTerminalHandle,
    'term-1',
    'a pending retirement is never overwritten by the next rotation',
  );
  assert.equal(store.getWakeTarget(mailboxId)!.driverConfig?.terminalHandle, 'term-new-1');

  closeOk = true;
  const rotated = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(state.created, 2, 'the deferred rotation finally opens its replacement');
  const closeCalls = state.calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'close');
  assert.deepEqual(
    closeCalls.map(call => call.args[call.args.indexOf('--terminal') + 1]),
    ['term-1', 'term-1', 'term-1', 'term-new-1'],
    'the retry fails twice, then closes term-1 before the launch and term-new-1 after it',
  );
  assert.equal(store.getWakeTarget(mailboxId)!.driverConfig?.terminalHandle, 'term-new-2');
  assert.equal(store.getWakeTarget(mailboxId)!.driverConfig?.retiredTerminalHandle, undefined);
  assert.deepEqual(state.terminals.map(terminal => terminal.handle), ['term-new-2']);
  assert.equal(agentLaunches(state.calls).length, 2);
});

test('a missing retiring terminal still waits for its busy child worktree before rotating', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'slot-gone');
  // The retiring tab is already absent and has no recorded pane, so no pane owns its children.
  const { runner, state } = fakeOrcaWorkspace(workspacePath);
  const child = {
    worktreeId: 'child-gone',
    path: join(workspacePath, 'child'),
    unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: 'slot-gone:root' }] as FakeOrcaAgent[],
    terminals: [{ handle: 'term-child', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' }],
  };
  state.children = [child];
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('missing-retiring')], {
    mailboxId: 'stream:missing-retiring',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-gone' },
    },
  });

  const deferred = await service.flushMailbox('stream:missing-retiring');
  assert.equal(deferred.woke, false);
  assert.equal(deferred.reason, 'Child worktree child: Agent busy (state=working)');
  assert.equal(state.created, 0, 'an unattributed child worktree fails closed instead of being guessed idle');

  child.agents = [{ state: 'done', parentPaneKey: 'slot-gone:root' }];
  const rotated = await service.flushMailbox('stream:missing-retiring', { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(state.created, 1);
  assert.equal(agentLaunches(state.calls).length, 1);
});

test('a pending retirement is still closed after the slot is reconfigured to a fixed tab', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'retire-fixed');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-1', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  let closeOk = false;
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'close' && !closeOk) {
      state.calls.push(request);
      return { stdout: '', exitCode: 1 };
    }
    return runner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner }),
  });
  t.after(() => service.stop());
  const mailboxId = 'stream:retire-fixed';
  const ack = () => {
    const lease = store.check({ mailboxId });
    store.ack(lease.deliveryId!);
  };

  store.enqueue([alert('wave-one')], {
    mailboxId,
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-1' },
    },
  });
  const first = await service.flushMailbox(mailboxId);
  assert.equal(first.woke, true, first.reason);
  assert.equal(first.rotated, true);
  assert.match(String(first.warning), /Retired terminal close failed \(term-1\)/);
  assert.equal(store.getWakeTarget(mailboxId)!.driverConfig?.retiredTerminalHandle, 'term-1');

  // The slot is reconfigured as a fixed tab: rotation is off, but the durable retirement remains
  // its own obligation and must not be replaced by the fixed binding.
  store.upsertWakeTarget(mailboxId, { rotateAfterWaves: undefined });
  assert.equal(store.getWakeTarget(mailboxId)!.rotateAfterWaves, undefined);
  ack();
  closeOk = true;
  store.enqueue([alert('wave-two')], { mailboxId });
  const reconciled = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(reconciled.woke, true, reconciled.reason);
  assert.equal(reconciled.warning, undefined);
  assert.equal(state.created, 1, 'a fixed slot opens no replacement tab');
  assert.equal(
    state.terminals.some(terminal => terminal.handle === 'term-1'),
    false,
    'the pending retirement is reconciled even without rotateAfterWaves',
  );
  assert.equal(store.getWakeTarget(mailboxId)!.driverConfig?.retiredTerminalHandle, undefined);
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 2);
});

test('a retired terminal already absent from the inventory settles without a warning or defer', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'retire-absent');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-live', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'close') {
      state.calls.push(request);
      // Orca cannot close a tab that is already gone; the inventory below confirms it.
      return { stdout: '{"ok":false,"error":{"code":"terminal_not_found"}}', exitCode: 1 };
    }
    return runner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('absent')], {
    mailboxId: 'stream:absent',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { workspacePath, terminalHandle: 'term-live', retiredTerminalHandle: 'term-gone' },
    },
  });

  const delivered = await service.flushMailbox('stream:absent');
  assert.equal(delivered.woke, true, delivered.reason);
  assert.equal(delivered.warning, undefined, 'an already-absent tab settles the retirement silently');
  assert.equal(
    store.getWakeTarget('stream:absent')!.driverConfig?.retiredTerminalHandle,
    undefined,
    'the retirement is satisfied by the absence proof',
  );
  assert.equal(sendsTo(state.calls, 'term-live').length, 1);
});

test('a deterministic close refusal parks the wake target instead of retrying forever', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'retire-pinned');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-live', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'close') {
      state.calls.push(request);
      // `runCommand` rejects on a non-zero exit and attaches the captured JSON output.
      throw Object.assign(new Error('exit 1'), {
        exitCode: 1,
        stdout: '{"ok":false,"error":{"code":"terminal_tab_pinned","message":"Tab is pinned"}}',
        stderr: '',
      });
    }
    return runner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('pinned')], {
    mailboxId: 'stream:pinned',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { workspacePath, terminalHandle: 'term-live', retiredTerminalHandle: 'term-old' },
    },
  });

  const result = await service.flushMailbox('stream:pinned');
  assert.equal(result.woke, false);
  assert.match(String(result.reason), /Orca refused to close terminal term-old \(terminal_tab_pinned\)/);
  const parked = store.getWakeTarget('stream:pinned')!;
  assert.equal(parked.deliveryInDoubt, true, 'an unresolvable refusal is parked, never retried forever');
  assert.equal(parked.pendingWake, false);
  assert.match(String(parked.lastWakeError), /terminal_tab_pinned/);
  assert.equal(sendsTo(state.calls, 'term-live').length, 0, 'a parked target never writes a pointer');
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-old'), true);
});

test('a truncated terminal inventory never proves the retired tab absent', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'retire-truncated');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-live', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  let closeAttempted = false;
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'close') {
      state.calls.push(request);
      closeAttempted = true;
      // A transient failure, so absence has to be verified from the inventory.
      return { stdout: '', exitCode: 1 };
    }
    if (closeAttempted && request.args[0] === 'terminal' && request.args[1] === 'list') {
      state.calls.push(request);
      // A truncated page cannot show whether the retired handle still exists.
      return { stdout: JSON.stringify({ ok: true, result: { truncated: true, terminals: [] } }) };
    }
    return runner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('truncated')], {
    mailboxId: 'stream:truncated',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { workspacePath, terminalHandle: 'term-live', retiredTerminalHandle: 'term-old' },
    },
  });

  const delivered = await service.flushMailbox('stream:truncated');
  assert.equal(delivered.woke, false, delivered.reason);
  assert.match(String(delivered.reason), /Incomplete Orca terminal inventory/);
  assert.equal(closeAttempted, true);
  assert.equal(
    store.getWakeTarget('stream:truncated')!.driverConfig?.retiredTerminalHandle,
    'term-old',
    'a truncated inventory never clears the durable retirement',
  );
  assert.equal(sendsTo(state.calls, 'term-live').length, 0);
});

test('rotation fails closed on a working agent that has no pane key', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'slot-unattributed-agent');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-slot', tabId: 'slot-1', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-other', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  // Two live terminals and a persisted retiring pane: an agent without a paneKey still cannot be
  // proven to belong to a sibling, so it must keep the rotation deferred while it works.
  state.agents = [{ state: 'working' }];
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('unattributed-agent')], {
    mailboxId: 'stream:unattributed-agent',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-slot', paneKey: 'slot-1:root' },
    },
  });

  const deferred = await service.flushMailbox('stream:unattributed-agent');
  assert.equal(deferred.woke, false);
  assert.equal(deferred.reason, 'Agent busy (state=working)');
  assert.equal(state.created, 0, 'an unattributable working agent keeps the slot on one terminal');
  assert.equal(state.calls.some(call => call.args[1] === 'close'), false);

  state.agents = [{ state: 'done', paneKey: 'slot-1:root' }];
  const rotated = await service.flushMailbox('stream:unattributed-agent', { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(state.created, 1);
  assert.equal(state.terminals.some(terminal => terminal.handle === 'term-slot'), false);
  assert.equal(agentLaunches(state.calls).length, 1);
});

for (const retainedComposer of [
  '> unsent draft',
  '• ,1（主推）：继续检查剩余任务\n> 继续检查剩余任务',
]) {
test(`the per-wave default opens a session tab and never hijacks a retained composer ${JSON.stringify(retainedComposer)}`, async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'wave');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-human', connected: true, writable: true, agentIdentity: 'antigravity', preview: retainedComposer },
  ]);
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  const enqueue = (ids: readonly string[]) =>
    store.enqueue(ids.map(id => alert(id)), {
      mailboxId: 'stream:wave',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { workspacePath },
      },
    });

  enqueue(['a']);
  const first = await service.flushMailbox('stream:wave');
  assert.equal(first.woke, true, first.reason);
  assert.equal(state.created, 1);
  assert.equal(sendsTo(state.calls, 'term-human').length, 0, 'a human tab is never hijacked');
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.equal(terminalSends(state.calls).some(call => textOf(call) === '\x15'), false, 'a fresh tab needs no composer clear');
  assert.equal(store.getWakeTarget('stream:wave')!.driverConfig?.terminalHandle, 'term-new-1');

  // Messages merged before the acknowledgement keep using this wave's own tab.
  enqueue(['b']);
  await service.flushMailbox('stream:wave', { force: true });
  assert.equal(state.created, 1, 'the merged message does not open another tab');
  const merged = sendsTo(state.calls, 'term-new-1').at(-1)!;
  assert.match(textOf(merged), /^You have 2 Dealer message\(s\) in stream:wave/);

  // A tab the user closed mid-wave is replaced instead of falling back to their other tabs.
  state.terminals = state.terminals.filter(terminal => terminal.handle !== 'term-new-1');
  enqueue(['c']);
  await service.flushMailbox('stream:wave', { force: true });
  assert.equal(state.created, 2);
  assert.equal(sendsTo(state.calls, 'term-human').length, 0);
  assert.equal(store.getWakeTarget('stream:wave')!.driverConfig?.terminalHandle, 'term-new-2');
  assert.equal(agentLaunches(state.calls).length, 2);
  assert.equal(terminalSends(state.calls).some(call => textOf(call) === '/new'), false);
});
}

test('slotted alerts inherit a base topic binding and route to independent mailboxes', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'alerts');
  const binding = { executor: 'orca-wave', streamKey: 'tools-alert', workspacePath, rotateAfterWaves: 4 };
  const { runner } = fakeOrcaWorkspace(workspacePath);
  const runtime = await makeNode(t, root, 'alerts', {
    commandRunner: runner,
    patch: { executors: ['inbox', 'orca-wave'], topicBindings: { 'wave.alert.v1:tools-alert': binding } },
  });
  const topic = 'wave.alert.v1';
  for (const streamKey of ['tools-alert', 'tools-alert:2', 'tools-alert:3']) {
    const mailboxId = `stream:${streamKey}`;
    assert.equal(resolveBoundMailboxId(`${topic}:${streamKey}`, binding), mailboxId);
    assert.deepEqual(runtime.resolveTopicBinding(`${topic}:${streamKey}`)?.binding, { ...binding, streamKey });
    const receipt = await runtime.emitter.emit({
      networkId: 'local',
      routing: { mode: 'unicast', targets: ['member:alerts'] },
      kind: topic,
      subject: streamKey,
      body: 'Alert details',
      payload: { streamKey },
    });
    assert.equal(receipt.receipts[0].stage, 'dispatched');
    assert.equal(runtime.mailbox.list({ mailboxId }).queuedCount, 1);
    const target = runtime.mailbox.getWakeTarget(mailboxId);
    assert.equal(target?.driverConfig?.workspacePath, workspacePath);
    assert.equal(target?.rotateAfterWaves, 4);
  }

  const updatedWorkspace = join(root, 'updated-alerts');
  const explicitWorkspace = join(root, 'explicit-slot');
  runtime.config.topicBindings = {
    [`${topic}:tools-alert:3`]: { ...binding, streamKey: 'tools-alert:3', workspacePath: explicitWorkspace, rotateAfterWaves: 9 },
    [`${topic}:tools-alert`]: { ...binding, workspacePath: updatedWorkspace, rotateAfterWaves: 6 },
  };
  await runtime.applyAgentPreset({ host: 'codex', mode: 'inbox-only', topic: 'reconfiguration.trigger' });

  const inherited = runtime.mailbox.getWakeTarget('stream:tools-alert:2');
  assert.equal(inherited?.driverConfig?.workspacePath, updatedWorkspace);
  assert.equal(inherited?.rotateAfterWaves, 6);
  assert.equal(runtime.mailbox.list({ mailboxId: 'stream:tools-alert:2' }).queuedCount, 1);
  const explicitSlot = runtime.mailbox.getWakeTarget('stream:tools-alert:3');
  assert.equal(explicitSlot?.driverConfig?.workspacePath, explicitWorkspace);
  assert.equal(explicitSlot?.rotateAfterWaves, 9);
});

test('concurrent alert slot wakeups open independent tabs in one workspace', async t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(workspacePath);
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  const mailboxes = ['stream:tools-alert', 'stream:tools-alert:2', 'stream:tools-alert:3'];
  for (const [index, mailboxId] of mailboxes.entries()) {
    store.enqueue([alert(`slot-${index}`)], {
      mailboxId,
      wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath } },
    });
  }
  const results = await Promise.all(mailboxes.map(mailboxId => service.flushMailbox(mailboxId, { force: true })));
  const handles = mailboxes.map(mailboxId => store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle as string);
  assert.equal(state.created, 3);
  assert.equal(new Set(handles).size, 3);
  const launches = agentLaunches(state.calls);
  assert.equal(launches.length, 3);
  for (const [index, result] of results.entries()) {
    assert.equal(result.woke, true, result.reason);
    const sends = sendsTo(state.calls, handles[index]);
    assert.equal(sends.length, 1);
    assert.ok(textOf(sends[0]).includes(`dealer inbox check --mailbox ${mailboxes[index]} --json`));
  }
});

test('a base alert already selecting a tab cannot take a newly started slot tab', async t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(workspacePath);
  const selecting = Promise.withResolvers<void>();
  const releaseSelection = Promise.withResolvers<void>();
  let inventories = 0;
  const commandRunner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'list' && ++inventories === 2) {
      selecting.resolve();
      await releaseSelection.promise;
    }
    return runner(request);
  };
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner }) });
  t.after(() => service.stop());
  const base = 'stream:tools-alert';
  const slot = 'stream:tools-alert:2';
  const enqueue = (mailboxId: string) => store.enqueue([alert(mailboxId)], {
    mailboxId, wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath } },
  });

  enqueue(base);
  const baseWake = service.flushMailbox(base, { force: true });
  await Promise.race([selecting.promise, baseWake]);
  try {
    enqueue(slot);
    const slotWake = await service.flushMailbox(slot, { force: true });
    assert.equal(slotWake.woke, true, slotWake.reason);
  } finally {
    releaseSelection.resolve();
  }
  await baseWake;
  if (store.getWakeTarget(base)?.pendingWake) {
    const retry = await service.flushMailbox(base, { force: true });
    assert.equal(retry.woke, true, retry.reason);
  }
  assert.equal(store.getWakeTarget(slot)?.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(store.getWakeTarget(base)?.driverConfig?.terminalHandle, 'term-new-2');
  assert.equal(agentLaunches(state.calls).length, 2);
});

test('alert slot idle checks follow the selected tab and its attributed children', async t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-1', tabId: 'slot-1', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-2', tabId: 'slot-2', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  state.agents = [{ state: 'working', paneKey: 'slot-1:root' }, { state: 'done', paneKey: 'slot-2:root' }];
  const child: (typeof state.children)[number] = { worktreeId: 'child', path: join(workspacePath, 'child'), unverifiableTerminalCount: 0 };
  state.children = [child];
  store.upsertWakeTarget('stream:tools-alert', { driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'term-1' } });
  const mailboxId = 'stream:tools-alert:2';
  store.upsertWakeTarget(mailboxId, { driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'term-2' } });
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());

  for (const [index, scenario] of [
    { agents: [], idle: true },
    { agents: [], unverifiableTerminalCount: 1, idle: false },
    { agents: [{ state: 'working', parentPaneKey: 'slot-1:root' }], idle: true },
    { agents: [{ state: 'working', parentPaneKey: 'slot-2:root' }], idle: false },
    { agents: [{ state: 'working' }], idle: false },
    { agents: undefined, idle: false },
  ].entries()) {
    child.agents = scenario.agents;
    child.unverifiableTerminalCount = scenario.unverifiableTerminalCount ?? 0;
    store.enqueue([alert(`child-${index}`)], { mailboxId });
    const result = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(result.woke, scenario.idle, result.reason);
  }
  assert.equal(sendsTo(state.calls, 'term-2').length, 2);
  assert.equal(sendsTo(state.calls, 'term-1').length, 0);
});

test('a target tab requires complete inventory and checks claimed terminals in its child worktree', async t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-1', tabId: 'slot-1', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-2', tabId: 'slot-2', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const terminal = { handle: 'term-child', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> unsent draft' };
  const childPath = join(workspacePath, 'child');
  state.children = [{
    worktreeId: 'child', path: childPath, unverifiableTerminalCount: 0, terminals: [terminal],
    agents: [{ state: 'done', parentPaneKey: 'slot-2:root' }],
  }];
  store.upsertWakeTarget('task:child', {
    driver: 'orca-terminal', driverConfig: { workspacePath: childPath, terminalHandle: terminal.handle },
  });
  let childMissing = true;
  const commandRunner: CommandRunner = async request => {
    const output = await runner(request);
    if (!childMissing || request.args[0] !== 'worktree' || request.args[1] !== 'ps') return output;
    const inventory = JSON.parse(output.stdout);
    inventory.result.worktrees.length = 1;
    return { stdout: JSON.stringify(inventory) };
  };
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner }) });
  t.after(() => service.stop());
  const mailboxId = 'stream:tools-alert:2';
  store.enqueue([alert('child-ready')], {
    mailboxId, wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'term-2' } },
  });
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, false, 'missing child inventory blocks');
  childMissing = false;
  terminal.connected = false;
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, false, 'a claimed child terminal still counts toward connected coverage');
  assert.equal(sendsTo(state.calls, 'term-2').length, 0);
  terminal.connected = true;
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
  assert.equal(terminalSends(state.calls).length, 1);
  assert.equal(sendsTo(state.calls, 'term-2').length, 1);

  store.enqueue([alert('child-draft')], { mailboxId: 'task:child' });
  assert.equal((await service.flushMailbox('task:child', { force: true })).woke, false, 'the draft blocks the child mailbox wakeup');
  assert.equal(sendsTo(state.calls, 'term-child').length, 0);
  terminal.preview = '';
  assert.equal((await service.flushMailbox('task:child', { force: true })).woke, true);
  assert.equal(sendsTo(state.calls, 'term-child').length, 1);
});

test('a stale alert slot binding never writes into a sibling slot tab', async t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-1', tabId: 'slot-1', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const driverConfig = { workspacePath, terminalHandle: 'term-1', paneKey: 'slot-1:root' };
  store.upsertWakeTarget('stream:tools-alert', { driver: 'orca-terminal', driverConfig });
  const mailboxId = 'stream:tools-alert:2';
  store.enqueue([alert('stale-slot')], { mailboxId, wakeTarget: { driver: 'orca-terminal', driverConfig } });
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());

  const result = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(result.woke, true, result.reason);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(sendsTo(state.calls, 'term-1').length, 0);
  assert.equal(agentLaunches(state.calls).length, 1);
});

test('a fixed workspace rebind skips claimed tabs and waits for the available tab’s child', async t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'other-stream', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> unsent draft' },
    { handle: 'available', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const child: FakeOrcaChild = {
    path: join(workspacePath, 'follow-up'), worktreeId: 'follow-up', unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: null }],
    terminals: [{ ...probeTerminal, handle: 'term-child' }],
    lineage: { createdByTerminalHandle: 'available' },
  };
  state.children = [child];
  store.upsertWakeTarget('stream:other', { driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'other-stream' } });
  const mailboxId = 'stream:tools-alert';
  store.enqueue([alert('closed-fixed')], {
    mailboxId, wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'closed' } },
  });
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());

  const deferred = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(deferred.woke, false);
  assert.equal(deferred.reason, 'Child worktree follow-up: Agent busy (state=working)');
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, 'closed');
  assert.equal(terminalSends(state.calls).length, 0);

  child.agents = [{ state: 'done', parentPaneKey: null }];
  const result = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(result.woke, true, result.reason);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, 'available');
  assert.equal(sendsTo(state.calls, 'other-stream').length, 0);
  assert.equal(sendsTo(state.calls, 'available').length, 1);
  assert.equal(state.created, 0);
});

test('a fixed workspace resolves only compatible terminals for its configured agent', async t => {
  const workspacePath = directory(t);
  for (const terminalHandle of [undefined, 'closed', 'codex-tab']) {
    const store = new MailboxStore(join(workspacePath, `mailbox-${terminalHandle}.json`));
    const pinned = terminalHandle === 'codex-tab';
    const { runner, state } = fakeOrcaWorkspace(workspacePath, [
      { handle: 'codex-tab', connected: true, writable: true, agentIdentity: 'codex', preview: pinned ? '> ' : '> draft' },
    ]);
    const mailboxId = 'stream:claude-fixed';
    store.enqueue([alert('claude-fixed')], { mailboxId, wakeTarget: {
      driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle, agent: 'claude' },
    } });
    const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
    t.after(() => service.stop());
    const result = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(result.woke, !pinned, result.reason);
    assert.equal(sendsTo(state.calls, 'codex-tab').length, 0);
    assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, pinned);
    if (pinned) {
      assert.equal(result.reason, 'Target agent is not ready in terminal');
      assert.equal(state.created, 0);
    } else {
      assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, 'term-new-1');
      assert.equal(state.terminals[1].agentIdentity, 'claude');
      assert.equal(agentLaunches(state.calls).length, 1);
    }
  }
});

test('concurrent alert slots cannot both reclaim the same recorded pane', async t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'restored-tab', tabId: 'restored', leafId: 'root', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const mailboxes = ['stream:tools-alert:2', 'stream:tools-alert:3'];
  for (const mailboxId of mailboxes) {
    store.enqueue([alert(mailboxId)], {
      mailboxId, wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath, paneKey: 'restored:root' } },
    });
  }
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());

  const results = await Promise.all(mailboxes.map(mailboxId => service.flushMailbox(mailboxId, { force: true })));
  for (const result of results.filter(result => !result.woke)) {
    const retry = await service.flushMailbox(result.mailboxId, { force: true });
    assert.equal(retry.woke, true, retry.reason);
  }
  const handles = mailboxes.map(mailboxId => store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle).sort();
  assert.deepEqual(handles, ['restored-tab', 'term-new-1']);
  assert.equal(sendsTo(state.calls, 'restored-tab').length, 1);
  assert.equal(agentLaunches(state.calls).length, 1);
});

test('an explicit inbox check cannot rebind a slot to a sibling slot terminal', t => {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  store.upsertWakeTarget('stream:tools-alert', {
    driver: 'orca-terminal',
    driverConfig: { workspacePath, terminalHandle: 'term-1' },
  });
  const mailboxId = 'stream:tools-alert:2';
  const slot2 = store.upsertWakeTarget(mailboxId, {
    driver: 'orca-terminal',
    driverConfig: { workspacePath, terminalHandle: 'term-2', paneKey: 'slot-2:root' },
  });
  assert.equal(reconcileCallerOrcaWakeTarget(store, mailboxId, {
    mailboxId: 'stream:tools-alert', workspacePath, terminalHandle: 'term-1', paneKey: 'slot-2:root',
  }, { requireBoundOwner: true }), undefined);
  assert.deepEqual(store.getWakeTarget(mailboxId), slot2);
});

test('an explicit rotateAfterWaves above one reuses the bound tab until the threshold', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'alerts');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-alerts', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  const enqueue = (id: string) =>
    store.enqueue([alert(id)], {
      mailboxId: 'stream:alerts',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 2,
        driverConfig: { terminalHandle: 'term-alerts', workspacePath },
      },
    });
  const ack = () => {
    const lease = store.check({ mailboxId: 'stream:alerts' });
    store.ack(lease.deliveryId!);
  };

  enqueue('one');
  await service.flushMailbox('stream:alerts');
  ack();
  assert.equal(store.getWakeTarget('stream:alerts')!.completedWaves, 1);
  enqueue('two');
  await service.flushMailbox('stream:alerts');
  assert.equal(state.created, 0, 'waves below the threshold reuse the bound tab');
  assert.equal(sendsTo(state.calls, 'term-alerts').length, 2);
  ack();
  assert.equal(store.getWakeTarget('stream:alerts')!.completedWaves, 2);
  enqueue('three');
  await service.flushMailbox('stream:alerts');
  assert.equal(state.created, 1);
  assert.equal(store.getWakeTarget('stream:alerts')!.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(store.getWakeTarget('stream:alerts')!.completedWaves, 0);
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.match(textOf(sendsTo(state.calls, 'term-new-1')[0]), /^You have 1 Dealer message\(s\) in stream:alerts/);
  assert.equal(terminalSends(state.calls).some(call => textOf(call) === '/new'), false);
});

for (const rotateAfterWaves of [1, 2] as const) {
  test(`rotation opens a new session tab despite an unsent draft in the retained tab (rotateAfterWaves: ${rotateAfterWaves})`, async t => {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const workspacePath = join(root, 'retained');
    const { runner, state } = fakeOrcaWorkspace(workspacePath, [
      { handle: 'term-retained', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    ]);
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());
    const enqueue = (id: string) =>
      store.enqueue([alert(id)], {
        mailboxId: 'stream:retained',
        wakeTarget: {
          driver: 'orca-terminal',
          coalesceMs: 0,
          rotateAfterWaves,
          driverConfig: { terminalHandle: 'term-retained', workspacePath },
        },
      });
    const ack = () => {
      const lease = store.check({ mailboxId: 'stream:retained' });
      store.ack(lease.deliveryId!);
    };

    // Fill the bound tab's rotation window; every wave is acknowledged before the next arrives.
    for (let wave = 1; wave <= rotateAfterWaves; wave += 1) {
      enqueue(`wave-${wave}`);
      const delivered = await service.flushMailbox('stream:retained');
      assert.equal(delivered.woke, true, delivered.reason);
      ack();
    }
    assert.equal(store.getWakeTarget('stream:retained')!.completedWaves, rotateAfterWaves);
    const retainedSends = sendsTo(state.calls, 'term-retained').length;
    assert.equal(retainedSends, rotateAfterWaves);

    // A human leaves an unsent draft in the retained tab after acknowledging the wave.
    state.terminals = state.terminals.map(terminal =>
      terminal.handle === 'term-retained' ? { ...terminal, preview: '> unsent draft' } : terminal);

    enqueue('after-ack');
    const rotated = await service.flushMailbox('stream:retained');
    assert.equal(rotated.woke, true, rotated.reason);
    assert.equal(rotated.rotated, true);
    assert.equal(state.created, 1, 'the retained draft must not block rotation');
    assert.equal(
      sendsTo(state.calls, 'term-retained').length,
      retainedSends,
      'the retained tab is never written to again',
    );
    assert.equal(store.getWakeTarget('stream:retained')!.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(store.getWakeTarget('stream:retained')!.completedWaves, 0);
    assert.equal(agentLaunches(state.calls).length, 1);
    const fresh = sendsTo(state.calls, 'term-new-1');
    assert.equal(fresh.length, 1);
    assert.match(textOf(fresh[0]), /^You have 1 Dealer message\(s\) in stream:retained/);
    assert.equal(terminalSends(state.calls).some(call => textOf(call) === '/new'), false);
  });
}

test('orca-spawn with custom command never injects after a failed idle wait and redrive sends the task preamble', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  let idle = false;
  let waitOk = false;
  let terminalCount = 0;
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      return {
        stdout: JSON.stringify({ ok: true, result: { worktree: { path: join(root, 'child') } } }),
      };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      terminalCount += 1;
      return {
        stdout: JSON.stringify({ ok: true, result: { terminal: { handle: `term-worker-${terminalCount}` } } }),
      };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'wait') {
      return {
        stdout: JSON.stringify(
          waitOk ? { ok: true } : { ok: false, error: { code: 'timeout' } },
        ),
      };
    }
    if (request.args[1] === 'ps') return { stdout: JSON.stringify({ ok: true, result: { worktrees: [{ path: join(root, 'child'), worktreeId: 'child', unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }] } }) };
    if (request.args[1] === 'list') return { stdout: JSON.stringify({ ok: true, result: { terminals: [{ handle: `term-worker-${terminalCount}`, connected: true, writable: true, preview: '>' }] } }) };
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner, idleCheck: async () => ({ idle }) }),
  });
  t.after(() => service.stop());
  const executor = createOrcaSpawnExecutorPlugin({
    commandRunner: runner,
    command: 'codex',
    cwd: join(root, 'workspace'),
    interactiveCommand: 'agy --model custom',
    store,
    wakeup: service,
  });

  const timedOut = alert('task-timeout', { payload: { interactive: true } });
  await executor.execute([timedOut], {} as ExecutionContext);
  assert.equal(terminalSends(calls).length, 0, 'must not send on a failed idle wait');
  assert.equal(store.getWakeTarget('task:task-timeout')!.pendingWake, true);
  assert.equal(store.list({ mailboxId: 'task:task-timeout' }).queuedCount, 1);

  await until(() => store.getWakeTarget('task:task-timeout')!.attemptCount > 0, 'claim release probes busy target');
  await service.flushMailbox('task:task-timeout');
  idle = true;
  await service.flushMailbox('task:task-timeout', { force: true });
  const preambleSends = terminalSends(calls);
  assert.equal(preambleSends.length, 1);
  const preamble = textOf(preambleSends[0]);
  assert.match(
    preamble,
    /^alert body — Dealer Task dispatched to mailbox task:task-timeout \(Message ID: task-timeout\)\./,
  );
  assert.equal(/[\r\n]/.test(preamble), false);
  assert.ok(preamble.includes('dealer ask --reply-to task-timeout'));
  assert.ok(preamble.includes('dealer settle task-timeout --outcome succeeded'));
  assert.equal(store.getWakeTarget('task:task-timeout')!.pendingWake, false);

  calls.length = 0;
  waitOk = true;
  const ready = alert('task-ready', { payload: { interactive: true } });
  await executor.execute([ready], {} as ExecutionContext);
  const directSends = terminalSends(calls);
  assert.equal(directSends.length, 1);
  assert.match(
    textOf(directSends[0]),
    /^alert body — Dealer Task dispatched to mailbox task:task-ready \(Message ID: task-ready\)\./,
  );
  assert.equal(store.getWakeTarget('task:task-ready')!.pendingWake, false);

  const promptCases = [
    { terminalPrompt: '  Custom\n task\r\n prompt  ', body: 'Body', subject: 'Subject', lead: 'Custom task prompt' },
    { terminalPrompt: ' \n ', body: '  Body\n details  ', subject: 'Subject', lead: 'Body details' },
    { terminalPrompt: 42, body: '', subject: '  Subject\n fallback ', lead: 'Subject fallback' },
    { terminalPrompt: undefined, body: '', subject: '', lead: '' },
  ];
  for (const [index, promptCase] of promptCases.entries()) {
    for (const direct of [false, true]) {
      calls.length = 0;
      waitOk = direct;
      const message = alert(`prompt-${index}-${direct}`, {
        body: promptCase.body,
        subject: promptCase.subject,
        payload: { interactive: true, terminalPrompt: promptCase.terminalPrompt },
      });
      const claim = direct ? undefined : service.claim(`task:${message.id}`);
      try {
        await executor.execute([message], {} as ExecutionContext);
        if (!direct) assert.equal(terminalSends(calls).length, 0);
      } finally {
        claim?.dispose();
      }
      if (!direct) {
        await service.flushMailbox(`task:${message.id}`);
      }
      const sends = terminalSends(calls);
      assert.equal(sends.length, 1);
      const text = textOf(sends[0]);
      const prefix = promptCase.lead ? `${promptCase.lead} — ` : '';
      assert.ok(text.startsWith(`${prefix}Dealer Task dispatched to mailbox task:${message.id}`));
      assert.equal(/[\r\n]/.test(text), false);
    }
  }
});

test('single-machine loopback send -> ask -> reply -> settle keeps both thread legs', async t => {
  const root = directory(t);
  const calls: CommandRequest[] = [];
  const runtime = await new DealerNodeRuntime({
    stateDir: join(root, 'node'),
    member: 'alice',
    name: 'alice',
    profile: 'headless-relay',
    transport: { discoveryDir: join(root, 'mesh') },
    commandRunner: async request => {
      calls.push(request);
      if (request.args[0] === 'worktree' && request.args[1] === 'ps') return { stdout: '{"ok":true,"result":{"worktrees":[]}}' };
      return { stdout: '{"ok":true}' };
    },
    wakeupIdleCheck: async () => ({ idle: true }),
    patch: { defaultExecutor: 'inbox', gateMode: 'open' },
  }).start();
  t.after(() => runtime.stop());

  const sent = await cli(
    runtime,
    'send',
    '--network',
    'local',
    '--to',
    'member:alice',
    '--topic',
    'triage',
    '--mailbox',
    'task:w1',
    '--reply-mailbox',
    'worktree:coord',
    '--subject',
    'Please fix',
    '--body',
    'Investigate the bug',
  );
  assert.equal(sent.receipts[0].stage, 'dispatched');
  const messageId = String(sent.messageId);
  assert.equal(runtime.mailbox.list({ mailboxId: 'task:w1' }).queuedCount, 1);
  const outboundLeg = runtime.mailbox
    .listThreadRecords(messageId)
    .find(record => record.direction === 'outbound')!;
  assert.equal(outboundLeg.localMailbox, 'worktree:coord');
  assert.equal(outboundLeg.peerReplyMailbox, 'task:w1');

  const checked = await cli(runtime, 'inbox', 'check', '--mailbox', 'task:w1');
  const asked = await cli(
    runtime,
    'ask',
    '--reply-to',
    messageId,
    '--body',
    'Which branch?',
    '--ack',
    String(checked.deliveryId),
  );
  assert.equal(asked.threadId, messageId);
  assert.equal(asked.targetMailbox, 'worktree:coord');
  assert.equal(asked.replyMailbox, 'task:w1');
  assert.equal(runtime.mailbox.list({ mailboxId: 'worktree:coord' }).queuedCount, 1);

  // The inbound leg must never be clobbered by the emitter's outbound leg on loopback.
  const inboundLeg = runtime.mailbox
    .listThreadRecords(messageId)
    .find(record => record.direction === 'inbound')!;
  assert.equal(inboundLeg.localMailbox, 'task:w1');
  assert.equal(inboundLeg.peerReplyMailbox, 'worktree:coord');
  const route = runtime.mailbox.resolveReplyTarget(String(asked.questionId))!;
  assert.equal(route.targetMailbox, 'task:w1');
  assert.equal(route.localMailbox, 'worktree:coord');

  const coordinator = await cli(runtime, 'inbox', 'check', '--mailbox', 'worktree:coord');
  assert.deepEqual(
    coordinator.items.map((item: MessageEnvelope) => item.id),
    [asked.questionId],
  );

  runtime.mailbox.upsertWakeTarget('task:w1', {
    driver: 'orca-terminal',
    coalesceMs: 0,
    driverConfig: { terminalHandle: 'term-w1', workspacePath: join(root, 'workspace-w1') },
  });
  const replied = await cli(
    runtime,
    'reply',
    String(asked.questionId),
    '--body',
    'Use main',
    '--ack',
    String(coordinator.deliveryId),
  );
  assert.equal(replied.targetMailbox, 'task:w1');
  await runtime.flushWakeups();
  const wakePointer = terminalSends(calls)
    .map(textOf)
    .find(text => text.includes('task:w1'))!;
  assert.match(wakePointer, /^You have 1 Dealer message\(s\) in task:w1/);
  assert.equal(/[\r\n]/.test(wakePointer), false);

  const replyCheck = await cli(runtime, 'inbox', 'check', '--mailbox', 'task:w1');
  assert.deepEqual(
    replyCheck.items.map((item: MessageEnvelope) => item.id),
    [replied.replyId],
  );
  const settled = await cli(
    runtime,
    'settle',
    messageId,
    '--outcome',
    'succeeded',
    '--summary',
    'All done',
    '--ack',
    String(replyCheck.deliveryId),
  );
  assert.equal(settled.outcome, 'succeeded');
  assert.equal(settled.targetMailbox, 'worktree:coord');

  const thread = await cli(runtime, 'thread', 'show', messageId);
  assert.equal(thread.threadId, messageId);
  assert.equal(thread.state, 'settled');
  assert.equal(thread.settlement.outcome, 'succeeded');
  assert.equal(thread.settlement.summary, 'All done');
  assert.ok(
    thread.records.some(
      (record: { direction: string; messageId: string }) =>
        record.direction === 'inbound' && record.messageId === messageId,
    ),
  );
  assert.ok(
    thread.records.some(
      (record: { direction: string; messageId: string }) =>
        record.direction === 'outbound' && record.messageId === messageId,
    ),
  );
  const storedSettlement = runtime.mailbox
    .list({ mailboxId: 'worktree:coord' })
    .items.find(item => item.id === settled.settlementId)!;
  assert.equal(storedSettlement.envelope.semantic?.type, 'settle');
  assert.equal(storedSettlement.envelope.semantic?.outcome, 'succeeded');
});

test('session commands honor an explicit --mailbox when acknowledging a lease', async t => {
  const root = directory(t);
  const runtime = await new DealerNodeRuntime({
    stateDir: join(root, 'node'),
    member: 'alice',
    name: 'alice',
    profile: 'headless-relay',
    transport: { discoveryDir: join(root, 'mesh') },
    commandRunner: async request => request.args[0] === 'worktree' && request.args[1] === 'ps'
      ? { stdout: '{"ok":true,"result":{"worktrees":[]}}' }
      : { stdout: '{"ok":true}' },
    wakeupIdleCheck: async () => ({ idle: true }),
    patch: { defaultExecutor: 'inbox', gateMode: 'open' },
  }).start();
  t.after(() => runtime.stop());

  const sent = await cli(
    runtime,
    'send',
    '--network',
    'local',
    '--to',
    'member:alice',
    '--topic',
    'triage',
    '--mailbox',
    'task:w1',
    '--reply-mailbox',
    'worktree:coord',
    '--body',
    'Investigate',
  );
  const messageId = String(sent.messageId);

  runtime.mailbox.enqueue([alert('ack-ask')], { mailboxId: 'custom:ask' });
  const askLease = runtime.mailbox.check({ mailboxId: 'custom:ask' });
  const asked = await cli(
    runtime,
    'ask',
    '--reply-to',
    messageId,
    '--body',
    'Which branch?',
    '--mailbox',
    'custom:ask',
    '--ack',
    String(askLease.deliveryId),
  );
  assert.equal(asked.targetMailbox, 'worktree:coord');
  assert.equal(asked.replyMailbox, 'custom:ask');
  assert.equal(
    runtime.mailbox
      .list({ mailboxId: 'custom:ask', includeAcked: true })
      .items.find(item => item.id === 'ack-ask')!.status,
    'acked',
  );

  runtime.mailbox.enqueue([alert('ack-reply')], { mailboxId: 'custom:reply' });
  const replyLease = runtime.mailbox.check({ mailboxId: 'custom:reply' });
  const replied = await cli(
    runtime,
    'reply',
    messageId,
    '--body',
    'Use main',
    '--mailbox',
    'custom:reply',
    '--ack',
    String(replyLease.deliveryId),
  );
  assert.equal(replied.targetMailbox, 'worktree:coord');
  assert.equal(
    runtime.mailbox
      .list({ mailboxId: 'custom:reply', includeAcked: true })
      .items.find(item => item.id === 'ack-reply')!.status,
    'acked',
  );
});

test('two-node P2P closed loop verifies signatures and keeps unapproved knocks route-free', async t => {
  const root = directory(t);
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') return { stdout: '{"ok":true,"result":{"worktrees":[]}}' };
    return { stdout: '{"ok":true}' };
  };
  const alice = await makeNode(t, root, 'alice', { commandRunner: runner });
  const bob = await makeNode(t, root, 'bob', {
    commandRunner: runner,
    patch: { gateMode: 'approval_required' },
  });
  await alice.mountNetwork({ networkId: 'team', passphrase: 'team-secret' });
  await bob.mountNetwork({ networkId: 'team', passphrase: 'team-secret' });
  await until(
    () => alice.node.listPeers().length === 1 && bob.node.listPeers().length === 1,
    'peer discovery',
  );

  const sent = await cli(
    alice,
    'send',
    '--network',
    'team',
    '--to',
    'member:bob',
    '--topic',
    'triage',
    '--mailbox',
    'task:bob1',
    '--reply-mailbox',
    'worktree:alice',
    '--subject',
    'Please review',
    '--body',
    'Review the change',
  );
  const messageId = String(sent.messageId);
  assert.equal(sent.receipts[0].stage, 'pending_approval');
  assert.equal(bob.gate.listPendingApprovals().length, 1);
  assert.equal(bob.mailbox.getThread(messageId), undefined);
  assert.equal(bob.mailbox.list({ mailboxId: 'task:bob1' }).totalCount, 0);
  assert.equal(alice.mailbox.getThread(messageId)!.direction, 'outbound');

  await cli(bob, 'gate', 'approve', messageId);
  const inboundLeg = bob.mailbox.getThread(messageId)!;
  assert.equal(inboundLeg.direction, 'inbound');
  assert.equal(inboundLeg.localMailbox, 'task:bob1');
  assert.equal(inboundLeg.peerReplyMailbox, 'worktree:alice');
  const delivered = bob.mailbox.list({ mailboxId: 'task:bob1' }).items[0];
  assert.ok(verifyEnvelope(delivered.signedEnvelope!));
  assert.deepEqual(delivered.envelope.payload.localAttachments, []);
  assert.equal(delivered.envelope.from.nodeId, alice.transport.localNodeId);

  await cli(bob, 'gate', 'mode', 'open', '--network', 'team');
  const checked = await cli(bob, 'inbox', 'check', '--mailbox', 'task:bob1');
  const asked = await cli(
    bob,
    'ask',
    '--reply-to',
    messageId,
    '--body',
    'Which test?',
    '--ack',
    String(checked.deliveryId),
  );
  assert.equal(asked.targetMailbox, 'worktree:alice');
  assert.equal(asked.replyMailbox, 'task:bob1');
  assert.equal(asked.receipts[0].stage, 'dispatched');
  assert.equal(asked.receipts[0].fromNodeId, alice.transport.localNodeId);

  const aliceInbox = await cli(alice, 'inbox', 'check', '--mailbox', 'worktree:alice');
  assert.deepEqual(
    aliceInbox.items.map((item: MessageEnvelope) => item.id),
    [asked.questionId],
  );
  const questionItem = alice.mailbox
    .list({ mailboxId: 'worktree:alice' })
    .items.find(item => item.id === asked.questionId)!;
  assert.ok(verifyEnvelope(questionItem.signedEnvelope!));
  assert.deepEqual(questionItem.envelope.payload.localAttachments, []);

  const replied = await cli(
    alice,
    'reply',
    String(asked.questionId),
    '--body',
    'The integration test',
    '--ack',
    String(aliceInbox.deliveryId),
  );
  assert.equal(replied.targetMailbox, 'task:bob1');
  assert.equal(replied.receipts[0].stage, 'dispatched');
  assert.equal(replied.receipts[0].fromNodeId, bob.transport.localNodeId);

  const bobInbox = await cli(bob, 'inbox', 'check', '--mailbox', 'task:bob1');
  assert.deepEqual(
    bobInbox.items.map((item: MessageEnvelope) => item.id),
    [replied.replyId],
  );
  const replyItem = bob.mailbox
    .list({ mailboxId: 'task:bob1' })
    .items.find(item => item.id === replied.replyId)!;
  assert.ok(verifyEnvelope(replyItem.signedEnvelope!));
  assert.deepEqual(replyItem.envelope.payload.localAttachments, []);

  const settled = await cli(
    bob,
    'settle',
    messageId,
    '--outcome',
    'succeeded',
    '--summary',
    'All checks passed',
    '--ack',
    String(bobInbox.deliveryId),
  );
  assert.equal(settled.targetMailbox, 'worktree:alice');
  assert.equal(settled.receipts[0].stage, 'dispatched');
  assert.equal(settled.receipts[0].fromNodeId, alice.transport.localNodeId);

  const aliceThread = await cli(alice, 'thread', 'show', messageId);
  assert.equal(aliceThread.state, 'settled');
  assert.equal(aliceThread.settlement.outcome, 'succeeded');
  assert.equal(aliceThread.settlement.summary, 'All checks passed');
  const bobThread = await cli(bob, 'thread', 'show', messageId);
  assert.equal(bobThread.state, 'settled');
  assert.equal(bobThread.settlement.outcome, 'succeeded');
  assert.ok(
    aliceThread.records.some(
      (record: { peerNodeId: string }) => record.peerNodeId === bob.transport.localNodeId,
    ),
  );
  assert.ok(
    bobThread.records.some(
      (record: { peerNodeId: string }) => record.peerNodeId === alice.transport.localNodeId,
    ),
  );
});

test('Orca caller bindings provide zero-mailbox P2P sessions and control RPC forwarding', async t => {
  const root = directory(t);
  const aliceWtPath = join(root, 'alice-wt');
  const bobWtPath = join(root, 'bob-wt');
  const calls: CommandRequest[] = [];
  let aliceHandle = 'term-alice';
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return { stdout: JSON.stringify({ ok: true, result: { worktrees: [
        { path: aliceWtPath, worktreeId: `repo::${aliceWtPath}`, displayName: 'alice-wt', isArchived: false, unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
        { path: bobWtPath, worktreeId: `repo::${bobWtPath}`, displayName: 'bob-wt', isArchived: false, unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
      ] } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'list') {
      const selector = request.args[request.args.indexOf('--worktree') + 1] ?? '';
      const path = selector.replace(/^path:/, '');
      const terminal = path === bobWtPath || selector === `id:repo::${bobWtPath}`
        ? { handle: 'term-bob' }
        : { handle: aliceHandle, tabId: 'alice', leafId: 'root' };
      return { stdout: JSON.stringify({ ok: true, result: { terminals: [{ ...terminal, connected: true, writable: true, preview: '' }] } }) };
    }
    return { stdout: JSON.stringify({ ok: true }) };
  };
  const alice = await makeNode(t, root, 'alice', { commandRunner: runner });
  const bob = await makeNode(t, root, 'bob', { commandRunner: runner });
  await alice.mountNetwork({ networkId: 'team', passphrase: 'team-secret' });
  await bob.mountNetwork({ networkId: 'team', passphrase: 'team-secret' });
  await until(() => alice.node.listPeers().length === 1 && bob.node.listPeers().length === 1, 'peer discovery');
  const aliceEnv = { ORCA_TERMINAL_HANDLE: 'term-alice', ORCA_WORKTREE_ID: `repo::${aliceWtPath}`, ORCA_PANE_KEY: 'alice:root' };
  const bobEnv = { ORCA_TERMINAL_HANDLE: 'term-bob', ORCA_WORKTREE_ID: `repo::${bobWtPath}` };
  const taskMailbox = 'task:alice-agent';
  alice.mailbox.upsertWakeTarget(taskMailbox, {
    driver: 'orca-terminal', driverConfig: { workspacePath: aliceWtPath, terminalHandle: 'term-alice' },
  });
  const askOut: string[] = [];
  await runDealerCli(['ask', '--network', 'team', '--to', 'member:bob', '--target-mailbox', 'worktree:bob-wt', '--body', 'Please review'], { runtime: alice, env: aliceEnv, stdout: line => askOut.push(line) });
  const asked = JSON.parse(askOut.join('\n'));
  assert.equal(asked.replyMailbox, 'worktree:alice-wt');
  assert.equal(alice.mailbox.getWakeTarget('worktree:alice-wt')?.driver, 'orca-terminal');
  assert.equal(alice.mailbox.getWakeTarget('worktree:alice-wt')?.driverConfig?.terminalHandle, 'term-alice');
  assert.equal(alice.mailbox.getWakeTarget('worktree:alice-wt')?.driverConfig?.workspacePath, aliceWtPath);
  await until(() => bob.mailbox.list({ mailboxId: 'worktree:bob-wt' }).totalCount > 0, 'Bob inbound mailbox');
  await until(() => calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'send' && call.args.includes('term-bob')), 'Bob terminal wake');
  const checkOut: string[] = [];
  await runDealerCli(['inbox', 'check'], { runtime: bob, env: bobEnv, stdout: line => checkOut.push(line) });
  const checked = JSON.parse(checkOut.join('\n'));
  assert.equal(checked.mailboxId, 'worktree:bob-wt');
  assert.equal(checked.items.length, 1);
  const replyOut: string[] = [];
  await runDealerCli(['reply', asked.questionId, '--body', 'Approved', '--ack', checked.deliveryId], { runtime: bob, env: bobEnv, stdout: line => replyOut.push(line) });
  const replied = JSON.parse(replyOut.join('\n'));
  assert.equal(replied.replyMailbox, 'worktree:bob-wt');
  assert.equal(replied.targetMailbox, 'worktree:alice-wt');
  assert.equal(bob.mailbox.getWakeTarget('worktree:bob-wt')?.driver, 'orca-terminal');
  assert.equal(bob.mailbox.getWakeTarget('worktree:bob-wt')?.driverConfig?.terminalHandle, 'term-bob');
  assert.equal(bob.mailbox.getWakeTarget('worktree:bob-wt')?.driverConfig?.workspacePath, bobWtPath);
  await until(() => alice.mailbox.list({ mailboxId: 'worktree:alice-wt' }).totalCount > 0, 'Alice reply mailbox');
  await until(() => calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'send' && call.args.includes('term-alice')), 'Alice terminal wake');
  const aliceCheckOut: string[] = [];
  await runDealerCli(['inbox', 'check'], { runtime: alice, env: aliceEnv, stdout: line => aliceCheckOut.push(line) });
  const aliceCheck = JSON.parse(aliceCheckOut.join('\n'));
  assert.equal(aliceCheck.mailboxId, 'worktree:alice-wt');
  assert.equal(aliceCheck.items.length, 1);
  const followUpOut: string[] = [];
  await runDealerCli(['ask', '--reply-to', replied.replyId, '--body', 'Follow-up', '--ack', aliceCheck.deliveryId], { runtime: alice, env: aliceEnv, stdout: line => followUpOut.push(line) });
  await until(() => bob.mailbox.list({ mailboxId: 'worktree:bob-wt' }).totalCount > 0, 'Bob follow-up mailbox');
  await until(() => calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'send' && call.args.includes('term-bob')), 'Bob terminal wake');
  const bobCheckOut: string[] = [];
  await runDealerCli(['inbox', 'check'], { runtime: bob, env: bobEnv, stdout: line => bobCheckOut.push(line) });
  const bobCheck = JSON.parse(bobCheckOut.join('\n'));
  assert.equal(bobCheck.mailboxId, 'worktree:bob-wt');
  assert.equal(bobCheck.items.length, 1);
  const settleOut: string[] = [];
  await runDealerCli(['settle', asked.questionId, '--outcome', 'succeeded', '--summary', 'Done', '--ack', bobCheck.deliveryId], { runtime: bob, env: bobEnv, stdout: line => settleOut.push(line) });
  await until(() => calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'send' && call.args.includes('term-alice')).length >= 2, 'Alice terminal settle wake');

  alice.mailbox.enqueue([alert('task-follow-up')], { mailboxId: taskMailbox });
  await until(() => sendsTo(calls, 'term-alice').some(call => textOf(call).includes(`--mailbox ${taskMailbox} --json`)), 'Alice task wake');
  const taskCheckOut: string[] = [];
  await runDealerCli(['inbox', 'check', '--mailbox', taskMailbox, '--json'], {
    runtime: alice,
    env: aliceEnv,
    stdout: line => taskCheckOut.push(line),
  });
  assert.equal(JSON.parse(taskCheckOut.join('\n')).items.length, 1);
  assert.equal(alice.mailbox.getWakeTarget(taskMailbox)?.driverConfig?.paneKey, 'alice:root');

  aliceHandle = 'term-alice-restored';
  alice.mailbox.enqueue([alert('restored-task-mail')], { mailboxId: taskMailbox });
  await until(() => sendsTo(calls, aliceHandle).some(call => textOf(call).includes(`--mailbox ${taskMailbox} --json`)), 'task wakes on the restored pane');
  assert.equal(alice.mailbox.getWakeTarget(taskMailbox)?.driverConfig?.terminalHandle, aliceHandle);
  assert.equal(alice.mailbox.getWakeTarget('worktree:alice-wt')?.driverConfig?.terminalHandle, 'term-alice');
  alice.mailbox.enqueue([alert('rpc-mail')], { mailboxId: 'worktree:alice-wt' });
  await until(() => sendsTo(calls, aliceHandle).some(call => textOf(call).includes('--mailbox worktree:alice-wt --json')), 'worktree alias wakes on the restored pane');
  assert.equal(alice.mailbox.getWakeTarget('worktree:alice-wt')?.driverConfig?.terminalHandle, aliceHandle);
  await alice.serveControl(async (argv, context) => {
    const stdout: string[] = [];
    const stderr: string[] = [];
    const code = await runDealerCli(argv, { runtime: alice, signal: context.signal, stdout: line => stdout.push(line), stderr: line => stderr.push(line) });
    return { code, stdout, stderr };
  });
  await runDealerCli(['inbox', 'check', '--json'], { stateDir: alice.stateDir, env: { ORCA_TERMINAL_HANDLE: 'term-rpc', ORCA_WORKTREE_ID: `repo::${aliceWtPath}` }, stdout: () => {} });
  assert.equal(alice.mailbox.getWakeTarget('worktree:alice-wt')?.driverConfig?.terminalHandle, 'term-rpc');

  await assert.rejects(() => findOrcaWorktreeByName(async () => ({ stdout: '{' }), 'orca', 'alice-wt'), /Unexpected end|JSON/);
  await assert.rejects(() => findOrcaWorktreeByName(async () => ({ stdout: '{"ok":false}' }), 'orca', 'alice-wt'), /Orca worktree ps failed/);
  await assert.rejects(() => findOrcaWorktreeByName(async () => ({ stdout: '{"ok":true}' }), 'orca', 'alice-wt'), /Incomplete Orca workspace inventory/);
});

test('dealer send binds an Orca caller mailbox when the topic is locally bound', async t => {
  const root = directory(t);
  const callerPath = join(root, 'caller-wt');
  const prodPath = join(root, 'prod-release');
  const calls: CommandRequest[] = [];
  const runtime = await makeNode(t, root, 'prod', {
    commandRunner: async request => {
      calls.push(request);
      if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
        return { stdout: JSON.stringify({ ok: true, result: { worktrees: [
          { path: callerPath, worktreeId: `repo::${callerPath}`, displayName: 'caller-wt', isArchived: false, unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
          { path: prodPath, worktreeId: `repo::${prodPath}`, displayName: 'prod-release', isArchived: false, unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
        ] } }) };
      }
      if (request.args[0] === 'terminal' && request.args[1] === 'list') {
        const selector = request.args[request.args.indexOf('--worktree') + 1] ?? '';
        const path = selector.replace(/^path:/, '');
        const isCaller = path === callerPath || selector === `id:repo::${callerPath}`;
        return { stdout: JSON.stringify({ ok: true, result: { terminals: [{ handle: isCaller ? 'term-caller' : 'term-prod', connected: true, writable: true, preview: '' }] } }) };
      }
      return { stdout: JSON.stringify({ ok: true }) };
    },
    patch: {
      gateMode: 'open',
      executors: ['orca-wave', 'inbox'],
      topicBindings: {
        'release.prod.v1': {
          executor: 'orca-wave', streamKey: 'prod-release', workspacePath: prodPath, terminalHandle: 'term-prod',
        },
      },
    },
  });
  const sendOut: string[] = [];
  await runDealerCli(['send', '--network', 'local', '--to', 'member:prod', '--topic', 'release.prod.v1', '--body', '{}', '--json'], {
    runtime,
    env: { ORCA_TERMINAL_HANDLE: 'term-caller', ORCA_WORKTREE_ID: `repo::${callerPath}` },
    stdout: line => sendOut.push(line),
    stderr: line => assert.fail(line),
  });
  const sent = JSON.parse(sendOut.join('\n')) as { messageId: string };
  const inbound = runtime.mailbox.listItemsAfterSequence(-1).find(item => item.envelope?.id === sent.messageId);
  assert.equal(inbound?.mailboxId, 'stream:prod-release');
  assert.equal(inbound?.envelope?.semantic?.replyMailbox, 'worktree:caller-wt');
  assert.equal(runtime.mailbox.getWakeTarget('worktree:caller-wt')?.driverConfig?.terminalHandle, 'term-caller');

  const checkedOut: string[] = [];
  await runDealerCli(['inbox', 'check', '--mailbox', 'stream:prod-release', '--json'], {
    runtime, stdout: line => checkedOut.push(line), stderr: line => assert.fail(line),
  });
  const checked = JSON.parse(checkedOut.join('\n')) as { items: Array<{ id: string }>; deliveryId: string };
  const replyOut: string[] = [];
  await runDealerCli(['reply', checked.items[0].id, '--body', 'released', '--ack', checked.deliveryId, '--json'], {
    runtime,
    env: { ORCA_TERMINAL_HANDLE: 'term-prod', ORCA_WORKTREE_ID: `repo::${prodPath}` },
    stdout: line => replyOut.push(line),
    stderr: line => assert.fail(line),
  });
  assert.equal(JSON.parse(replyOut.join('\n')).targetMailbox, 'worktree:caller-wt');
  await until(() => runtime.mailbox.list({ mailboxId: 'worktree:caller-wt' }).totalCount > 0, 'caller reply mailbox');
  await until(() => calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'send' && call.args.includes('term-caller')), 'caller terminal wake');

  const boundSendOut: string[] = [];
  await runDealerCli(['send', '--network', 'local', '--to', 'member:prod', '--topic', 'release.prod.v1', '--body', '{}', '--json'], {
    runtime,
    env: { ORCA_TERMINAL_HANDLE: 'term-prod', ORCA_WORKTREE_ID: `repo::${prodPath}` },
    stdout: line => boundSendOut.push(line),
    stderr: line => assert.fail(line),
  });
  const boundSent = JSON.parse(boundSendOut.join('\n')) as { messageId: string };
  const boundInbound = runtime.mailbox.listItemsAfterSequence(-1).find(item => item.envelope?.id === boundSent.messageId);
  assert.equal(boundInbound?.envelope?.semantic?.replyMailbox, 'stream:prod-release');
  assert.equal(runtime.mailbox.getWakeTarget('worktree:prod-release'), undefined);
});

test('slotted Orca replies wake the inferred tab and preserve explicit mailbox overrides', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'alert-processor-prod');
  const worktreeMailbox = 'worktree:alert-processor-prod';
  const { runner, state } = fakeOrcaWorkspace(workspacePath, ['term-1', 'term-2'].map(handle => ({
    handle, connected: true, writable: true, agentIdentity: 'codex', preview: '',
  })));
  const alerts = await makeNode(t, root, 'alerts', { commandRunner: runner });
  const prod = await makeNode(t, root, 'prod', { patch: { gateMode: 'open' } });
  await alerts.mountNetwork({ networkId: 'team', passphrase: 'team-secret' });
  await prod.mountNetwork({ networkId: 'team', passphrase: 'team-secret' });
  await until(() => alerts.node.listPeers().length === 1 && prod.node.listPeers().length === 1, 'peer discovery');

  alerts.mailbox.upsertWakeTarget(worktreeMailbox, {
    driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'term-1' },
  });
  for (const [mailboxId, terminalHandle] of [
    ['stream:alert-processor-prod', 'term-1'],
    ['stream:alert-processor-prod:2', 'term-2'],
  ]) {
    alerts.mailbox.upsertWakeTarget(mailboxId, {
      driver: 'orca-terminal', rotateAfterWaves: 1, coalesceMs: 0,
      driverConfig: { workspacePath, terminalHandle, worktreeId: `repo::${workspacePath}`, agent: 'codex' },
    });
  }

  const callerArgs = ['--terminal-handle', 'term-2', '--workspace-path', workspacePath];
  const peerArgs = ['--network', 'team', '--to', 'member:prod', '--topic', 'release.prod.v1', ...callerArgs];
  const sent = await cli(alerts, 'send', ...peerArgs, '--body', '{}');
  assert.equal(sent.receipts[0].stage, 'dispatched');
  const inbound = prod.mailbox.listItemsAfterSequence(-1).find(item => item.id === sent.messageId);
  assert.equal(inbound?.envelope?.semantic?.replyMailbox, 'terminal:term-2');
  const pinned = alerts.mailbox.getWakeTarget('terminal:term-2');
  assert.equal(pinned?.driverConfig?.workspacePath, workspacePath);
  assert.equal(pinned?.driverConfig?.worktreeId, `repo::${workspacePath}`);
  assert.equal(pinned?.driverConfig?.agent, 'codex');
  assert.equal(pinned?.rotateAfterWaves, undefined);

  const replied = await cli(prod, 'reply', sent.messageId, '--body', 'Released');
  assert.equal(replied.targetMailbox, 'terminal:term-2');
  assert.equal(replied.receipts[0].stage, 'dispatched');
  await until(() => sendsTo(state.calls, 'term-2').some(call => textOf(call).includes('--mailbox terminal:term-2 --json')), 'second tab reply wake');
  assert.equal(alerts.mailbox.list({ mailboxId: 'terminal:term-2' }).items[0]?.id, replied.replyId);
  assert.equal(alerts.mailbox.getWakeTarget(worktreeMailbox)?.driverConfig?.terminalHandle, 'term-1');
  assert.equal(sendsTo(state.calls, 'term-1').length, 0);

  for (const explicitMailbox of ['custom:coord', worktreeMailbox]) {
    const explicitSend = await cli(alerts, 'send', ...peerArgs, '--body', '{}', '--reply-mailbox', explicitMailbox);
    const explicitInbound = prod.mailbox.listItemsAfterSequence(-1).find(item => item.id === explicitSend.messageId);
    assert.equal(explicitInbound?.envelope?.semantic?.replyMailbox, explicitMailbox);
  }
  const asked = await cli(alerts, 'ask', ...peerArgs, '--body', 'Release status?', '--mailbox', 'custom:ask');
  assert.equal(asked.replyMailbox, 'custom:ask');
});

test('thread show fails loudly for an unknown thread', async t => {
  const root = directory(t);
  const runtime = await makeNode(t, root, 'solo');
  const out: string[] = [];
  const err: string[] = [];
  const code = await runDealerCli(['thread', 'show', 'missing', '--json'], {
    runtime,
    stdout: line => out.push(line),
    stderr: line => err.push(line),
  });
  assert.equal(code, 1);
  assert.match(JSON.parse(err.join('\n')).error, /Unknown thread: missing/);
});

test('composer emptiness ignores Antigravity mode placeholders and status chrome', () => {
  for (const preview of ['', 'history', '>', '>   \n────────\nstatus bar']) assert.equal(isOrcaComposerEmpty(preview), true);
  assert.equal(isOrcaComposerEmpty('> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)', 'antigravity'), true);
  assert.equal(isOrcaComposerEmpty('> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)', 'codex'), false);
  assert.equal(isOrcaComposerEmpty('>\nsecond line'), false);
});

test('workspace idle inspection scopes composer checks to the terminal the wakeup will write', async t => {
  const root = directory(t);
  let terminals = [
    { handle: 'human', connected: true, writable: true, agentIdentity: 'antigravity', preview: 'history\n> unsent draft' },
    { handle: 'target', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ];
  const runner: CommandRunner = async request => {
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return { stdout: JSON.stringify({ ok: true, result: { truncated: false, worktrees: [
        { path: root, worktreeId: 'root', childWorktreeIds: [], unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
      ] } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { terminals } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  // Legacy callers inspect every reachable composer in the root workspace.
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', root)).idle, false);
  // A bound target ignores drafts in other retained conversation tabs.
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, { targetTerminalHandle: 'target' }),
    { idle: true, reason: undefined },
  );
  // A fresh session tab has its own empty composer, so no retained tab can block it.
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, { targetTerminalHandle: null }),
    { idle: true, reason: undefined },
  );
  // A closed bound handle only inspects the terminals a rebind could reuse.
  assert.equal(
    (await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, { targetTerminalHandle: 'closed' })).idle,
    false,
  );

  const suggestion = '继续检查剩余任务';
  terminals = [
    { handle: 'human', connected: true, writable: true, agentIdentity: 'antigravity', preview: `• ,1（主推）：${suggestion}\n> ${suggestion}` },
    ...terminals.slice(1),
  ];
  assert.equal((await checkOrcaWorkspaceIdle(runner, 'orca', root)).idle, false);
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, { targetTerminalHandle: null }),
    { idle: true, reason: undefined },
  );
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, { targetTerminalHandle: 'target' }),
    { idle: true, reason: undefined },
  );
});

const narrowAntigravityPlaceholder = '> Auto mode: edits & safe commands auto-approved (shif...';

test('only full or ellipsis-truncated official Antigravity mode placeholders relax the draft guard', () => {
  const placeholders = [
    '> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)',
    '> Plan mode: research & plan only (shift+tab to cycle)',
    '> Accept-edits mode: file edits auto-approved (shift+tab to cycle)',
    '> Best-of-N mode: fork into parallel arms and pick a winner (shift+tab to cycle)',
  ];
  for (const line of placeholders) {
    assert.equal(isAntigravityModePlaceholder(line, 'antigravity'), true, line);
    for (const ellipsis of ['...', '…']) {
      const truncated = line.slice(0, -8) + ellipsis;
      assert.equal(isAntigravityModePlaceholder(truncated, 'antigravity'), true, truncated);
      assert.equal(isAntigravityModePlaceholder(line + ellipsis, 'antigravity'), false, line + ellipsis);
    }
  }
  assert.equal(isAntigravityModePlaceholder(narrowAntigravityPlaceholder, 'antigravity'), true);
  assert.equal(isAntigravityModePlaceholder('> Auto mode: e…', 'antigravity'), true);
  for (const draft of [
    '> Auto mode: edits & safe commands auto-approved',
    '> Auto mode...',
    '> Auto mode: ...',
    '> Auto mode: …',
    '> Auto mode: fix bug...',
    '> unsent draft',
  ]) {
    assert.equal(isAntigravityModePlaceholder(draft, 'antigravity'), false, draft);
  }
  for (const otherAgent of ['claude', 'codex', undefined]) {
    assert.equal(isAntigravityModePlaceholder(placeholders[0], otherAgent), false, String(otherAgent));
    assert.equal(isAntigravityModePlaceholder(narrowAntigravityPlaceholder, otherAgent), false, String(otherAgent));
  }
});

test('only the full or anchored ellipsis-truncated Codex meta-placeholder relaxes the draft guard', () => {
  const placeholder = '› Ask Codex to do anything';
  assert.equal(isCodexComposerPlaceholder(placeholder, 'codex'), true);
  for (const ellipsis of ['...', '…']) {
    assert.equal(isCodexComposerPlaceholder(`› Ask Codex to d${ellipsis}`, 'codex'), true);
    assert.equal(isCodexComposerPlaceholder(`› Ask Codex to do${ellipsis}`, 'codex'), true);
    assert.equal(isCodexComposerPlaceholder(`› Ask Codex to do any${ellipsis}`, 'codex'), true);
    assert.equal(isCodexComposerPlaceholder(`${placeholder}${ellipsis}`, 'codex'), false);
  }
  for (const draft of [
    'Ask Codex to do anything',
    '> Ask Codex to do anything',
    '› Ask...',
    '› Ask Codex...',
    '› Ask Codex…',
    '› Ask Codex to ...',
    '› Ask Codex to …',
    '› Ask Codex to do',
    '› Ask Codex to fix bug...',
    '› Summarize recent commits',
    '› Summarize recent…',
    '› Summarize recent...',
    '› Explain this codebase',
    '› Explain this…',
    '› Write tests for @filename',
    '› Find and fix a bug in @filename',
    '› Improve documentation in @filename',
    '› fix auth',
  ]) {
    assert.equal(isCodexComposerPlaceholder(draft, 'codex'), false, draft);
  }
  for (const otherAgent of ['antigravity', 'claude', undefined]) {
    assert.equal(isCodexComposerPlaceholder(placeholder, otherAgent), false, String(otherAgent));
    assert.equal(isCodexComposerPlaceholder('› Ask Codex to do…', otherAgent), false, String(otherAgent));
  }
});

test('Codex TUI composer detection handles › prompt, borderless footer, Markdown quotes, and unsent drafts', () => {
  const liveFooter = [
    '  GPT-6.3-Astra high · ~/orca/workspaces/alter-service/queenfish · Context 87% used · weekly 94% left',
    '  ← for agents · ? for shortcuts                                                    ⚠ 1 warning · f2 to view',
  ].join('\n');
  const liveEmptyScreen = [
    'Summary:',
    '> quoted line from previous assistant response',
    '',
    '› Ask Codex to do anything',
    liveFooter,
  ].join('\n');

  assert.equal(hasOrcaComposerPrompt(liveEmptyScreen, 'codex'), true);
  assert.equal(hasOrcaComposerPrompt('›', 'codex'), true);
  assert.equal(hasOrcaComposerPrompt('›', 'antigravity'), false);
  assert.equal(isOrcaComposerEmpty(liveEmptyScreen, 'codex'), true);
  assert.equal(isOrcaComposerEmpty(`> quote\n› Ask Codex to do…\n${liveFooter}`, 'codex'), true);
  assert.equal(isOrcaComposerEmpty(`› \n${liveFooter}`, 'codex'), true);
  assert.equal(isOrcaComposerEmpty(`› \n\n${liveFooter}`, 'codex'), true);
  assert.equal(isOrcaComposerEmpty('› Ask Codex to do anything\n  gpt-5-codex · 100% context left\n  ? for shortcuts', 'codex'), true);

  for (const footer of [
    '  GPT-6.3-Astra high · ~/repo · Context 87% used · weekly 94% left',
    '  gpt-5-codex · 100% context left',
    '  GPT-5 · ~/repo · 42% left',
    '  ← for agents · ? for shortcuts',
    '  ? for shortcuts',
    '  ctrl+c to quit',
    '  shift+tab to cycle',
    '  tab to queue',
    '  esc to interrupt',
  ]) {
    assert.equal(isCodexFooterLine(footer), true, footer);
  }
  for (const nonFooter of [
    '',
    '  line 2',
    '  Context 50% used',
    '  foo · bar',
    '  ctrl+c fails in this terminal',
    '  ctrl+c to quit is broken',
    '  ? for shortcuts is broken',
  ]) {
    assert.equal(isCodexFooterLine(nonFooter), false, nonFooter);
  }

  for (const draftPreview of [
    `› fix auth\n${liveFooter}`,
    `› Ask...\n${liveFooter}`,
    `› Ask Codex...\n${liveFooter}`,
    `› Summarize recent commits\n${liveFooter}`,
    `› Summarize recent…\n${liveFooter}`,
    `› Explain this codebase\n${liveFooter}`,
    `› Write tests for @filename\n${liveFooter}`,
    `› \n  line 2\n  GPT-6.3-Astra high · ~/repo · Context 50% used`,
    `› first line\n  line 2\n${liveFooter}`,
    '› fix auth\n  ›\n  gpt-5-codex · 100% context left',
    '› \n  ›\n  gpt-5-codex · 100% context left',
    '› \n  ctrl+c fails in this terminal\n  please fix it',
    '› \n  ctrl+c fails in this terminal',
    `› \n  ? for shortcuts\n${liveFooter}`,
    '› \n  ? for shortcuts\n  please fix it',
    '> previous quote\n› \n  -----\n  unsent instructions\n  gpt-5-codex · 100% context left\n  ? for shortcuts',
    '› \n  ─────\n  unsent instructions\n  gpt-5-codex · 100% context left\n  ? for shortcuts',
    '> Ask Codex to do anything',
    '> \n  GPT-6.3-Astra high · ~/repo · Context 50% used',
  ]) {
    assert.equal(isOrcaComposerEmpty(draftPreview, 'codex'), false, draftPreview);
  }
  assert.equal(
    isOrcaComposerEmpty('> \n  GPT-6.3-Astra high · ~/repo · Context 50% used', 'antigravity'),
    false,
  );
});

test('Codex live empty composer wakes while single-line, task-like, multiline, indented-›, and footer-like drafts block workspace and terminal-only wakes', async t => {
  const liveFooter = [
    '  GPT-6.3-Astra high · ~/orca/workspaces/alter-service/queenfish · Context 87% used · weekly 94% left',
    '  ← for agents · ? for shortcuts                                                    ⚠ 1 warning · f2 to view',
  ].join('\n');
  const emptyCodexScreen = [
    '> Markdown quote above composer',
    '› Ask Codex to do anything',
    liveFooter,
  ].join('\n');

  for (const draftScreen of [
    `> Markdown quote above composer\n› fix auth\n${liveFooter}`,
    `› Summarize recent commits\n${liveFooter}`,
    `› Summarize recent…\n${liveFooter}`,
    `› Explain this codebase\n${liveFooter}`,
    `› Write tests for @filename\n${liveFooter}`,
    `› Ask Codex...\n${liveFooter}`,
    `› \n  line 2\n  GPT-6.3-Astra high · ~/repo · Context 50% used`,
    '› fix auth\n  ›\n  gpt-5-codex · 100% context left',
    '› \n  ctrl+c fails in this terminal\n  please fix it',
    `› \n  ? for shortcuts\n${liveFooter}`,
    '> previous quote\n› \n  -----\n  unsent instructions\n  gpt-5-codex · 100% context left\n  ? for shortcuts',
  ]) {
    for (const scoped of [false, true]) {
      const root = directory(t);
      const store = new MailboxStore(join(root, 'mailbox.json'));
      const fake = fakeOrcaWorkspace(root, [
        { handle: 'term-codex', connected: true, writable: true, agentIdentity: 'codex', preview: draftScreen },
      ]);
      const runner: CommandRunner = async request => {
        if (request.args[0] === 'terminal' && request.args[1] === 'show') {
          return { stdout: JSON.stringify({ ok: true, result: { terminal: fake.state.terminals[0] } }) };
        }
        if (request.args[0] === 'terminal' && request.args[1] === 'read') {
          return {
            stdout: JSON.stringify({
              ok: true,
              result: { terminal: { source: 'screen', tail: fake.state.terminals[0].preview.split('\n') } },
            }),
          };
        }
        return fake.runner(request);
      };
      assert.deepEqual(
        await probeOrcaTerminalIdle(runner, 'orca', 'term-codex', scoped ? root : undefined, undefined, {
          readScreen: true,
          verifyComposerLast: true,
          expectedAgent: 'codex',
        }),
        { idle: false, reason: 'Terminal composer has unsent draft' },
      );

      const service = new WakeupRedriveService({
        store,
        flushIntervalMs: 100_000,
        drivers: createTestWakeupDrivers({ commandRunner: runner }),
      });
      t.after(() => service.stop());
      store.enqueue([alert(`codex-draft-${scoped}`)], {
        mailboxId: 'terminal:term-codex',
        wakeTarget: {
          driver: 'orca-terminal',
          driverConfig: {
            terminalHandle: 'term-codex',
            agent: 'codex',
            ...(scoped ? { workspacePath: root } : {}),
          },
        },
      });
      const blocked = await service.flushMailbox('terminal:term-codex', { force: true });
      assert.equal(blocked.woke, false);
      assert.equal(terminalSends(fake.state.calls).length, 0);

      fake.state.terminals[0].preview = emptyCodexScreen;
      assert.deepEqual(
        await probeOrcaTerminalIdle(runner, 'orca', 'term-codex', scoped ? root : undefined, undefined, {
          readScreen: true,
          verifyComposerLast: true,
          expectedAgent: 'codex',
        }),
        { idle: true },
      );
      const woke = await service.flushMailbox('terminal:term-codex', { force: true });
      assert.equal(woke.woke, true, woke.reason);
      assert.equal(terminalSends(fake.state.calls).length, 1);
    }
  }

  // Collapsed viewport still fails closed for Codex, whereas a minimal `›` prompt does not.
  for (const [tail, expected] of [
    [['?'], { idle: false, reason: 'Orca terminal viewport is collapsed (cannot verify composer; open the terminal in Orca to restore size)' }],
    [['›'], { idle: true }],
  ] as const) {
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'terminal' && request.args[1] === 'show') {
        return { stdout: JSON.stringify({ ok: true, result: { terminal: { handle: 'term-codex', connected: true, writable: true } } }) };
      }
      if (request.args[0] === 'terminal' && request.args[1] === 'read') {
        return { stdout: JSON.stringify({ ok: true, result: { terminal: { source: 'screen', tail } } }) };
      }
      return { stdout: '{"ok":true}' };
    };
    assert.deepEqual(
      await probeOrcaTerminalIdle(runner, 'orca', 'term-codex', undefined, undefined, {
        readScreen: true,
        verifyComposerLast: true,
        expectedAgent: 'codex',
      }),
      expected,
    );
  }
});

test('a TUI mode placeholder on an empty composer never wedges a bound wave delivery', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'agy-placeholder');
  const placeholder = '> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)';
  const calls: CommandRequest[] = [];
  const waits: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return { stdout: JSON.stringify({ ok: true, result: { truncated: false, worktrees: [
        { path: workspacePath, worktreeId: 'agy', childWorktreeIds: [], unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
      ] } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { terminals: [
        { handle: 'term-agy', connected: true, writable: true, agentIdentity: 'antigravity', preview: `history\n${placeholder}` },
      ] } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'wait') {
      waits.push(request);
      return { stdout: '{"ok":true}' };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('placeholder')], {
    mailboxId: 'stream:placeholder',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 10,
      completedWaves: 1,
      driverConfig: { terminalHandle: 'term-agy', workspacePath },
    },
  });

  const delivered = await service.flushMailbox('stream:placeholder');
  assert.equal(delivered.woke, true, delivered.reason);
  // The exact placeholder and Orca's readiness verdict must both agree before delivery
  // (authoritative probe, standing-worktree sync check, and final pointer check).
  assert.equal(waits.length, 3);
  for (const wait of waits) {
    assert.deepEqual(wait.args, ['terminal', 'wait', '--terminal', 'term-agy', '--for', 'tui-idle', '--timeout-ms', '1', '--json']);
  }
  const sends = sendsTo(calls, 'term-agy');
  assert.equal(sends.length, 1);
  assert.match(textOf(sends[0]), /^You have 1 Dealer message\(s\) in stream:placeholder/);
  assert.equal(terminalSends(calls).some(call => textOf(call) === '\x15'), false, 'an empty composer is never cleared');
  assert.equal(store.getWakeTarget('stream:placeholder')!.completedWaves, 1);
});

test('an unsent human draft stays busy even when tui-idle reports a title-idle agent', async t => {
  for (const agentIdentity of ['antigravity', 'claude'] as const) {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const workspacePath = join(root, `${agentIdentity}-draft`);
    const calls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      calls.push(request);
      if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
        return { stdout: JSON.stringify({ ok: true, result: { truncated: false, worktrees: [
          { path: workspacePath, worktreeId: 'draft', childWorktreeIds: [], unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
        ] } }) };
      }
      if (request.args[0] === 'terminal' && request.args[1] === 'list') {
        return { stdout: JSON.stringify({ ok: true, result: { terminals: [
          { handle: 'term-draft', connected: true, writable: true, agentIdentity, preview: 'history\n> unsent draft' },
        ] } }) };
      }
      if (request.args[0] === 'terminal' && request.args[1] === 'wait') {
        // `tui-idle` is a readiness verdict, not a composer-draft check: title-idle agents report
        // ready even while a human draft sits in the composer.
        return { stdout: '{"ok":true}' };
      }
      return { stdout: '{"ok":true}' };
    };
    assert.deepEqual(
      await checkOrcaWorkspaceIdle(runner, 'orca', workspacePath),
      { idle: false, reason: 'Terminal composer has unsent draft' },
    );
    assert.equal(
      calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'wait').length,
      0,
      'an unsent draft is never resolved by a readiness probe',
    );
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());
    store.enqueue([alert(`draft-${agentIdentity}`)], {
      mailboxId: 'stream:draft',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { terminalHandle: 'term-draft', workspacePath },
      },
    });

    const deferred = await service.flushMailbox('stream:draft');
    assert.equal(deferred.woke, false);
    assert.equal(deferred.reason, 'Terminal composer has unsent draft');
    assert.equal(terminalSends(calls).length, 0, 'nothing is injected while the draft is present');
    assert.equal(store.getWakeTarget('stream:draft')!.pendingWake, true);
  }
});

test('fresh-tab and bound-tab plans ignore disconnected or non-writable retained tabs', async t => {
  const root = directory(t);
  const { runner, state } = fakeOrcaWorkspace(root, [
    { handle: 'target', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'dead-human', connected: false, writable: true, agentIdentity: 'antigravity', preview: '> unsent draft' },
    { handle: 'readonly-human', connected: true, writable: false, agentIdentity: 'antigravity', preview: '> unsent draft' },
  ]);
  // A fresh session tab receives the pointer, so no retained tab can gate the wakeup.
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, { targetTerminalHandle: null }),
    { idle: true, reason: undefined },
  );
  // A bound target gates only itself; unrelated dead or non-writable tabs are irrelevant.
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, { targetTerminalHandle: 'target' }),
    { idle: true, reason: undefined },
  );
  // Legacy inspection still rejects the disconnected retained tab.
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runner, 'orca', root),
    { idle: false, reason: 'Terminal is disconnected or not writable' },
  );
  // The terminal that actually receives the pointer must still be connected and writable.
  state.terminals = [
    { handle: 'target', connected: true, writable: false, agentIdentity: 'antigravity', preview: '' },
    { handle: 'live-human', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ];
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, { targetTerminalHandle: 'target' }),
    { idle: false, reason: 'Terminal is disconnected or not writable' },
  );
});

test('fresh-tab delivery is not blocked by a disconnected retained tab', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'fresh');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-live', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-dead', connected: false, writable: true, agentIdentity: 'antigravity', preview: '> unsent draft' },
  ]);
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('fresh-dead')], {
    mailboxId: 'stream:fresh-dead',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { workspacePath },
    },
  });

  const delivered = await service.flushMailbox('stream:fresh-dead');
  assert.equal(delivered.woke, true, delivered.reason);
  assert.equal(state.created, 1);
  assert.equal(sendsTo(state.calls, 'term-dead').length, 0);
  assert.equal(agentLaunches(state.calls).length, 1);
  const pointer = sendsTo(state.calls, 'term-new-1')[0];
  assert.match(textOf(pointer), /^You have 1 Dealer message\(s\) in stream:fresh-dead/);
});

test('rotation is not blocked by a non-writable retained tab', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'rotate');
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'term-bound', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'term-live', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  const enqueue = (id: string) =>
    store.enqueue([alert(id)], {
      mailboxId: 'stream:rotate-readonly',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { terminalHandle: 'term-bound', workspacePath },
      },
    });

  enqueue('wave-one');
  assert.equal((await service.flushMailbox('stream:rotate-readonly')).woke, true);
  const lease = store.check({ mailboxId: 'stream:rotate-readonly' });
  store.ack(lease.deliveryId!);
  assert.equal(sendsTo(state.calls, 'term-bound').length, 1);

  state.terminals = state.terminals.map(terminal =>
    terminal.handle === 'term-bound' ? { ...terminal, writable: false } : terminal);
  enqueue('wave-two');
  const rotated = await service.flushMailbox('stream:rotate-readonly');
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(state.created, 1);
  assert.equal(
    sendsTo(state.calls, 'term-bound').length,
    1,
    'the retained tab is never written to again',
  );
  assert.equal(agentLaunches(state.calls).length, 1);
  const pointer = sendsTo(state.calls, 'term-new-1')[0];
  assert.match(textOf(pointer), /^You have 1 Dealer message\(s\) in stream:rotate-readonly/);
});

test('refreshTopicBindings keeps a runtime-resolved terminal handle across restarts', async t => {
  const root = directory(t);
  const stateDir = join(root, 'state');
  const workspacePath = join(root, 'workspace');
  const patch = {
    defaultExecutor: 'orca-wave',
    topicBindings: {
      'collab.request.v4': {
        executor: 'orca-wave',
        mailboxId: 'stream:collab.request.v4',
        workspacePath,
      },
    },
    wave: { flushIntervalMs: 100_000 },
  };
  const make = () =>
    new DealerNodeRuntime({
      stateDir,
      member: 'worker',
      name: 'worker',
      profile: 'dedicated-worker',
      transport: { discoveryDir: join(root, 'mesh') },
      commandRunner: async () => {
        throw new Error('Unexpected external command');
      },
      patch,
    });
  const first = await make().start();
  t.after(() => first.stop());
  const target = first.mailbox.getWakeTarget('stream:collab.request.v4')!;
  assert.equal(target.rotateAfterWaves, 1);
  first.mailbox.upsertWakeTarget('stream:collab.request.v4', { driverConfig: {...{ paneKey: 'runtime:pane' }, terminalHandle: 'runtime-tab', agent: 'claude', sessionId: 'runtime-session'}});
  await first.stop();

  const second = await make().start();
  t.after(() => second.stop());
  assert.equal(
    second.mailbox.getWakeTarget('stream:collab.request.v4')!.driverConfig?.terminalHandle,
    'runtime-tab',
    'a restart must not erase the live tab resolved at runtime',
  );
  assert.equal(second.mailbox.getWakeTarget('stream:collab.request.v4')!.rotateAfterWaves, 1);
  assert.equal(second.mailbox.getWakeTarget('stream:collab.request.v4')!.driverConfig?.agent, 'claude');
  assert.equal(second.mailbox.getWakeTarget('stream:collab.request.v4')!.driverConfig?.sessionId, 'runtime-session');
  assert.equal(sessionBinding(second.mailbox.getWakeTarget('stream:collab.request.v4')).paneKey, 'runtime:pane');

  // Refreshing the same binding keeps the runtime handle; switching workspaces clears it.
  await second.applyAgentPreset({
    host: 'orca', agent: 'claude', conversationMode: 'fixed', topic: 'collab.request.v4', workspacePath,
  });
  assert.equal(second.mailbox.getWakeTarget('stream:collab.request.v4')!.driverConfig?.terminalHandle, 'runtime-tab');
  await second.applyAgentPreset({
    host: 'orca', conversationMode: 'fixed', topic: 'collab.request.v4', workspacePath: join(root, 'other'),
  });
  assert.equal(second.mailbox.getWakeTarget('stream:collab.request.v4')!.driverConfig?.terminalHandle, undefined);

  // Reconfiguring the binding to an explicitly pinned tab or an Orca Run clears the stale
  // rotation default; any preset application re-reads every binding.
  second.config.topicBindings = {
    ...second.config.topicBindings,
    'collab.request.v4': {
      executor: 'orca-wave', mailboxId: 'stream:collab.request.v4',
      workspacePath, terminalHandle: 'explicit-tab',
    },
  };
  await second.applyAgentPreset({
    host: 'codex', conversationMode: 'inbox-only', topic: 'reconfiguration.trigger',
  });
  const pinned = second.mailbox.getWakeTarget('stream:collab.request.v4')!;
  assert.equal(pinned.driverConfig?.terminalHandle, 'explicit-tab');
  assert.equal(pinned.rotateAfterWaves, undefined, 'an explicitly pinned tab never rotates');

  second.config.topicBindings = {
    ...second.config.topicBindings,
    'collab.request.v4': {
      executor: 'orca-wave', mailboxId: 'stream:collab.request.v4',
      workspacePath, runId: 'run-owner',
    },
  };
  await second.applyAgentPreset({
    host: 'codex', conversationMode: 'inbox-only', topic: 'reconfiguration.trigger',
  });
  const runBound = second.mailbox.getWakeTarget('stream:collab.request.v4')!;
  assert.equal(runBound.driver, 'orca-run');
  assert.equal(runBound.driverConfig?.terminalHandle, undefined, 'an Orca Run clears the stale pinned tab');
  assert.equal(runBound.rotateAfterWaves, undefined, 'an Orca Run owns its coordinator session');

  for (const change of [
    { workspacePath: join(root, 'changed') },
    { terminalHandle: 'different-tab' },
    { runId: 'different-run' },
    { terminalHandle: 'runtime-tab' },
    { sessionId: 'configured-session' },
  ]) {
    second.mailbox.upsertWakeTarget('stream:collab.request.v4', {
      driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'runtime-tab',...{ paneKey: 'runtime:pane' }, agent: 'codex', sessionId: 'runtime-session'}});
    second.config.topicBindings = {
      'collab.request.v4': { executor: 'orca-wave', mailboxId: 'stream:collab.request.v4', workspacePath, ...change },
    };
    await second.applyAgentPreset({ host: 'codex', conversationMode: 'inbox-only', topic: 'reconfiguration.trigger' });
    const refreshed = second.mailbox.getWakeTarget('stream:collab.request.v4')!;
    const preserved = change.terminalHandle === 'runtime-tab' || change.sessionId !== undefined;
    assert.equal(refreshed.driverConfig?.sessionId, change.sessionId ?? (preserved ? 'runtime-session' : undefined));
    assert.equal(sessionBinding(refreshed).paneKey, change.terminalHandle === 'runtime-tab' ? 'runtime:pane' : undefined);
    assert.equal(refreshed.driverConfig?.agent, preserved ? 'codex' : undefined);
  }

});

test('inline wakeup previews include bounded latest body, semantic sender and thread on one line', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const calls: CommandRequest[] = [];
  const wakeup = new WakeupRedriveService({
    store,
    drivers: createTestWakeupDrivers({
      commandRunner: async (call) => {
        calls.push(call);
        return { stdout: '{"ok":true}' };
      },
    }),
  });
  t.after(() => wakeup.stop());
  for (const [id, body, semantic] of [
    ['long', 'x'.repeat(450) + '\r\nend', { type: 'question', threadId: 'thread-1' }],
    ['short', 'hello\r\nworld', { type: 'message', threadId: 'thread-2' }],
    ['empty', ' \n ', undefined],
  ] as const) {
    const claim = wakeup.claim(id);
    store.enqueue([alert(id, { body, semantic })], { mailboxId: id, wakeTarget: { driver: 'orca-run', driverConfig: { runId: 'run' } } });
    await wakeup.flushMailbox(id);
    claim.dispose();
    const result = await wakeup.flushMailbox(id, { force: true });
    const pointer = result.pointer!;
    assert.match(pointer, new RegExp(`^You have 1 Dealer message\\(s\\) in ${id}`));
    assert.equal(/[\r\n]/.test(pointer), false);
    if (id === 'long') {
      assert.ok(pointer.includes(`Latest (question from sender, thread thread-1): "${'x'.repeat(400)}...".`));
      assert.ok(!pointer.includes('x'.repeat(401)));
    } else if (id === 'short') {
      assert.ok(pointer.includes('Latest (alerts from sender, thread thread-2): "hello world".'));
    } else assert.ok(!pointer.includes('Latest'));
  }
});

function readinessFixture(t: TestContext) {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const mailboxId = 'readiness';
  const watches: { ready: () => void; disposed: boolean; destination: unknown }[] = [];
  let now = Date.now();
  let idle = false;
  let attempts = 0;
  const driver: WakeupDriver = {
    name: 'mock-readiness',
    subscribeReadiness({ target }, ready) {
      const watch = { ready, disposed: false, destination: target.driverConfig?.destination };
      assert.ok(watches.every(previous => previous.disposed));
      watches.push(watch);
      return { dispose: () => { assert.equal(watch.disposed, false); watch.disposed = true; } };
    },
    async deliver({ preview }) {
      attempts++;
      if (!idle) return { kind: 'defer', reason: 'busy' };
      store.completeWakeDelivery(mailboxId, maxPreviewSequence(preview));
      return { kind: 'delivered', pointer: 'wake' };
    },
  };
  store.enqueue([alert('first')], { mailboxId, wakeTarget: { driver: driver.name } });
  store.upsertWakeTarget(mailboxId, { earliestWakeAt: 0 });
  const service = new WakeupRedriveService({ store, drivers: [driver], now: () => now, flushIntervalMs: 100_000 });
  t.after(async () => { await service.stop(); store.close(); });
  return {
    store, service, mailboxId, watches,
    advance: (ms: number) => { now += ms; },
    markIdle: () => { idle = true; },
    now: () => now,
    attempts: () => attempts,
  };
}

test('readiness bypasses backoff and background reconciliation runs at most every 30 seconds', async t => {
  const { service, store, mailboxId, watches, advance, markIdle, attempts } = readinessFixture(t);
  assert.equal((await service.flushReady())[0]?.woke, false);
  assert.equal(watches.length, 1);
  advance(29_999);
  assert.deepEqual(await service.flushReady(), []);
  assert.equal(attempts(), 1);
  advance(1);
  assert.equal((await service.flushReady()).length, 1);
  assert.equal(watches.length, 1);
  advance(2_000);
  assert.deepEqual(await service.flushReady(), []);
  assert.equal((await service.flushWakeups()).length, 1);
  assert.equal(attempts(), 3);

  assert.equal((await service.flushMailbox(mailboxId)).reason, 'Coalescing');
  markIdle();
  watches[0].ready();
  await until(() => !store.getWakeTarget(mailboxId)?.pendingWake, 'readiness sends before the deadline');
  assert.equal(watches[0].disposed, true);
  assert.equal(attempts(), 4);
});

test('early readiness suppresses subscriptions for the same backoff cycle, then normal retries resume', async t => {
  const { service, store, mailboxId, watches, advance, attempts } = readinessFixture(t);
  await service.flushMailbox(mailboxId);
  advance(249);
  watches[0].ready();
  assert.equal(watches[0].disposed, true);
  store.enqueue([alert('more')], { mailboxId });
  assert.deepEqual(await service.flushReady(), []);
  assert.equal(watches.length, 1);
  assert.equal(attempts(), 1);
  advance(751);
  await service.flushReady();
  assert.equal(watches.length, 2);
  assert.equal(attempts(), 2);
});

test('readiness ownership follows binding revisions, claims, fences, disarm and shutdown', async t => {
  const { service, store, mailboxId, watches, advance, markIdle, now, attempts } = readinessFixture(t);
  await service.flushMailbox(mailboxId);
  store.upsertWakeTarget(mailboxId, { driverConfig: { destination: 'replacement' } });
  assert.equal(watches[0].disposed, true);
  assert.equal(watches[1].destination, 'replacement');
  advance(250);
  watches[0].ready();
  const claim = service.claim(mailboxId);
  assert.equal(watches[1].disposed, true);
  watches[1].ready();
  claim.dispose();
  assert.equal(watches.length, 3);
  assert.equal(attempts(), 1);

  store.beginWakeDelivery(mailboxId);
  assert.equal(watches[2].disposed, true);
  store.upsertWakeTarget(mailboxId, { deliveryInDoubt: undefined, pendingWake: true });
  store.disarmWakeTargetIfCurrent(mailboxId, store.getWakeTarget(mailboxId)!.bindingRevision!);
  assert.equal(watches[3].disposed, true);

  await service.flushMailbox(mailboxId, { force: true });
  // Re-arm by recording a deferral, then force a successful delivery without a readiness event.
  store.deferWakeAttempt(mailboxId, undefined, 'still busy', now());
  markIdle();
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
  assert.equal(watches[4].disposed, true);

  store.deferWakeAttempt(mailboxId, undefined, 'busy again', now());
  await service.stop();
  assert.equal(watches[5].disposed, true);
  watches[5].ready();
  assert.equal(attempts(), 2);
});

test('ack wakes a queued wave before the backoff deadline and cancels the readiness wait', async t => {
  const { service, store, mailboxId, watches, markIdle, attempts } = readinessFixture(t);
  const lease = store.check({ mailboxId });
  store.enqueue([alert('next')], { mailboxId });
  await service.flushMailbox(mailboxId, { force: true });
  assert.equal(watches.length, 1);
  assert.ok(store.getWakeTarget(mailboxId)!.earliestWakeAt > 0);
  markIdle();
  store.ack(lease.deliveryId!);
  assert.equal(watches[0].disposed, true);
  await until(() => attempts() === 2 && !store.getWakeTarget(mailboxId)?.pendingWake, 'ack redrives without the clock advancing');
});

test('ack supersedes a deferral that began against the previous lease', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const now = Date.now();
  const mailboxId = 'ack-race';
  store.enqueue([alert('first')], { mailboxId });
  const lease = store.check({ mailboxId });
  store.enqueue([alert('second')], { mailboxId, wakeTarget: { driver: 'mock-readiness' } });
  let finishProbe!: () => void;
  const held = new Promise<void>(resolve => { finishProbe = resolve; });
  const previews: (string | null)[] = [];
  const service = new WakeupRedriveService({ store, now: () => now, flushIntervalMs: 100_000, drivers: [{
    name: 'mock-readiness',
    async deliver({ preview }) {
      previews.push(preview.deliveryId);
      if (preview.deliveryId) {
        await held;
        return { kind: 'defer', reason: 'previous session was busy' };
      }
      store.completeWakeDelivery(mailboxId, maxPreviewSequence(preview));
      return { kind: 'delivered', pointer: 'new wave' };
    },
  }] });
  t.after(async () => { finishProbe(); await service.stop(); store.close(); });
  const first = service.flushMailbox(mailboxId, { force: true });
  await until(() => previews.length === 1, 'first wake probes the outstanding lease');
  store.ack(lease.deliveryId!);
  finishProbe();
  await first;
  await until(() => previews.length === 2, 'ack triggers a fresh attempt after the old probe');
  assert.deepEqual(previews, [lease.deliveryId, null]);
  assert.equal(store.getWakeTarget(mailboxId)?.attemptCount, 0);
});

test('persisted deferrals subscribe when redrive starts', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  store.enqueue([alert('pending')], { wakeTarget: { driver: 'mock-readiness' } });
  store.deferWakeAttempt('default', undefined, 'busy', 0);
  const destinations: string[] = [];
  const service = new WakeupRedriveService({ store, now: () => 0, drivers: [{
    name: 'mock-readiness',
    deliver: async () => ({ kind: 'defer', reason: 'busy' }),
    subscribeReadiness({ mailboxId }) {
      destinations.push(mailboxId);
      return { dispose() {} };
    },
  }] });
  t.after(async () => { await service.stop(); store.close(); });
  assert.deepEqual(destinations, ['default']);
  assert.deepEqual(await service.flushReady(), []);
});

test('Orca readiness waits on the bound terminal and ignores timeout and cancellation', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  t.after(() => store.close());
  const requests: CommandRequest[] = [];
  let complete!: (output: Awaited<ReturnType<CommandRunner>>) => void;
  const runner: CommandRunner = request => {
    requests.push(request);
    return new Promise(resolve => { complete = resolve; });
  };
  assert.ok(createOrcaWakeupDrivers().every(driver => driver.subscribeReadiness));
  for (const options of [{ commandRunner: runner }, { enableReadinessSubscription: false },
    { commandRunner: runner, enableReadinessSubscription: true, idleCheck: async () => ({ idle: true }) }]) {
    assert.ok(createOrcaWakeupDrivers(options).every(driver => !driver.subscribeReadiness));
  }
  for (const driver of createOrcaWakeupDrivers({ commandRunner: runner, enableReadinessSubscription: true })) {
    const mailboxId = 'bound';
    const unbound = store.upsertWakeTarget(mailboxId, { driver: driver.name });
    assert.equal(driver.subscribeReadiness!({ mailboxId, target: unbound }, () => assert.fail('unbound terminal')), undefined);
    const target = store.upsertWakeTarget(mailboxId, { driverConfig: { terminalHandle: 'tab', workspacePath: '/workspace' } });
    for (const outcome of ['idle', 'gone', 'timeout', 'disposed']) {
      let callbacks = 0;
      const subscription = driver.subscribeReadiness!({ target, mailboxId }, () => { callbacks++; })!;
      const request = requests.at(-1)!;
      assert.deepEqual(request.args, ['terminal', 'wait', '--terminal', 'tab', '--for', 'tui-idle', '--timeout-ms', '60000', '--json']);
      assert.equal(request.cwd, '/workspace');
      assert.equal(request.signal?.aborted, false);
      if (outcome === 'disposed') subscription.dispose();
      const code = outcome === 'gone' ? 'terminal_handle_stale' : outcome === 'timeout' ? 'timeout' : undefined;
      complete(code ? { stdout: JSON.stringify({ ok: false, error: { code } }), exitCode: 1 } : { stdout: '{"ok":true}' });
      await new Promise<void>(resolve => setImmediate(resolve));
      assert.equal(callbacks, Number(outcome === 'idle' || outcome === 'gone'));
      subscription.dispose();
      assert.equal(request.signal?.aborted, true);
    }
  }
});

test('an Orca readiness wait renews after a timeout and wakes on the next idle event', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const mailboxId = 'terminal:term-wave';
  const waits: { signal?: AbortSignal; finish: (output: Awaited<ReturnType<CommandRunner>>) => void }[] = [];
  let now = Date.now();
  let idle = false;
  let probes = 0;
  let sends = 0;
  const runner: CommandRunner = async ({ args, signal }) => {
    if (args[1] === 'show') {
      return { stdout: JSON.stringify({ ok: true, result: { terminal: probeTerminal } }) };
    }
    if (args[1] === 'wait') {
      if (args[7] === '60000') return new Promise(resolve => waits.push({ signal, finish: resolve }));
      assert.equal(args[7], '1');
      probes++;
      return { stdout: JSON.stringify({ ok: idle }) };
    }
    assert.equal(args[1], 'send');
    sends++;
    return orcaTerminalSendReceipt({ accepted: true, prompt: acceptedOrcaPrompt });
  };
  store.enqueue([alert('waiting')], {
    mailboxId,
    wakeTarget: { driver: 'orca-terminal', driverConfig: { terminalHandle: probeTerminal.handle } },
  });
  const service = new WakeupRedriveService({
    store, now: () => now, flushIntervalMs: 100_000,
    drivers: createOrcaWakeupDrivers({ commandRunner: runner, enableReadinessSubscription: true }),
  });
  t.after(async () => { await service.stop(); store.close(); });
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, false);
  assert.equal(waits.length, 1);

  now += 59_999;
  assert.equal((await service.flushReady())[0]?.woke, false);
  assert.equal(waits.length, 1, 'reconciliation retains the current wait until it ends');
  assert.equal(probes, 2);
  now += 1;
  waits[0].finish({ stdout: '{"ok":false,"error":{"code":"timeout"}}', exitCode: 1 });
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(probes, 2, 'timeout does not trigger a wake attempt');
  assert.equal(waits.length, 1, 'timeout leaves renewal to reconciliation');

  now = store.getWakeTarget(mailboxId)!.earliestWakeAt;
  assert.equal((await service.flushReady())[0]?.woke, false);
  assert.equal(waits.length, 2, 'the next deferred reconciliation renews the wait');
  assert.equal(waits[0].signal?.aborted, true);

  now += 250;
  assert.ok(now < store.getWakeTarget(mailboxId)!.earliestWakeAt);
  idle = true;
  waits[1].finish({ stdout: '{"ok":true}' });
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(sends, 1, 'idle wakes the mailbox before the backoff expires');
  assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, false);
});

test('only newly inserted conversational frames bypass coalescing and never reset retry backoff', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 10_000 });
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  for (const type of ['question', 'reply', 'settle'] as const) {
    store.enqueue([alert(type, { semantic: { type, threadId: type, ...(type === 'settle' ? { outcome: 'succeeded' as const } : {}) } })], {
      mailboxId: type,
      wakeTarget: { driver: 'orca-run', coalesceMs: 5000, driverConfig: { runId: 'run' } },
    });
    assert.equal(store.getWakeTarget(type)?.earliestWakeAt, 10_000);
  }
  store.enqueue([alert('normal'), alert('control', { semantic: { type: 'reply', threadId: 'mixed' } })], {
    mailboxId: 'mixed',
    wakeTarget: { driver: 'orca-run', coalesceMs: 5000, driverConfig: { runId: 'run' } },
  });
  assert.equal(store.getWakeTarget('mixed')?.earliestWakeAt, 15_000);
  store.enqueue([alert('normal'), alert('new-control', { semantic: { type: 'question', threadId: 'mixed' } })], { mailboxId: 'mixed' });
  assert.equal(store.getWakeTarget('mixed')?.earliestWakeAt, 10_000, 'duplicates do not affect classification');
  store.upsertWakeTarget('mixed', { attemptCount: 2, earliestWakeAt: 30_000 });
  store.enqueue([alert('retry', { semantic: { type: 'settle', threadId: 'mixed', outcome: 'succeeded' } })], { mailboxId: 'mixed' });
  assert.equal(store.getWakeTarget('mixed')?.earliestWakeAt, 30_000);
  const calls: CommandRequest[] = [];
  const wakeup = new WakeupRedriveService({
    store,
    now: () => 10_000,
    drivers: createTestWakeupDrivers({
      commandRunner: async (call) => {
        calls.push(call);
        return { stdout: '{"ok":true}' };
      },
    }),
  });
  t.after(() => wakeup.stop());
  assert.equal((await wakeup.flushReady()).filter(result => result.woke).length, 3);
  assert.equal(calls.length, 3);
});

test('outstanding lease exposes a cloned latest queued reply in both check and peek', t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  store.enqueue([alert('task')], { mailboxId: 'box' });
  const lease = store.check({ mailboxId: 'box' });
  store.enqueue([alert('reply', { body: 'The answer', semantic: { type: 'reply', threadId: 'task' } })], { mailboxId: 'box' });
  for (const peek of [false, true]) {
    const preview = store.check({ mailboxId: 'box', peek });
    assert.equal(preview.deliveryId, lease.deliveryId);
    assert.deepEqual(preview.items.map(item => item.id), ['task']);
    assert.equal(preview.newerQueuedCount, 1);
    assert.equal(preview.latestQueued?.id, 'reply');
    preview.latestQueued!.envelope.body = 'mutated';
    assert.equal(store.check({ mailboxId: 'box', peek: true }).latestQueued!.envelope.body, 'The answer');
  }
});

for (const mode of ['passive', 'orca-run', 'orca-terminal'] as const) {
  test(`${mode} wake delivery redrives newer sequences immediately after its in-flight command`, async t => {
    const store = new MailboxStore(join(directory(t), 'mailbox.json'));
    const mailboxId = 'box';
    store.enqueue([alert('old')], { mailboxId });
    store.check({ mailboxId });
    store.enqueue([alert('first', { semantic: { type: 'reply', threadId: 'old' } })], {
      mailboxId,
      wakeTarget: {
        driver: mode === 'passive' ? 'agent-host' : mode,
        driverConfig: {
          ...(mode === 'passive' ? { hostAgent: 'claude-code', conversationMode: 'spawn' } : {}),
          runId: 'run',
          terminalHandle: 'term',
        },
      },
    });
    let release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const pointers: string[] = [];
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({
        idleCheck: async () => ({ idle: true }),
        commandRunner: async (call) => {
          if (mode !== 'orca-terminal' || call.args[1] === 'send') {
            pointers.push(
              mode === 'passive' ? call.args.at(-1)! : mode === 'orca-run' ? bodyOf(call) : textOf(call),
            );
            if (pointers.length === 1) await held;
          }
          return { stdout: '{"ok":true}' };
        },
      }),
    });
    t.after(() => service.stop());
    const first = service.flushMailbox(mailboxId);
    await until(() => pointers.length === 1, 'first command starts');
    store.enqueue([alert('second', { body: 'Second reply', semantic: { type: 'reply', threadId: 'old' } })], { mailboxId });
    release();
    await first;
    await until(() => pointers.length === 2 && !store.getWakeTarget(mailboxId)!.pendingWake, 'new message redrives without timer');
    assert.match(pointers[0], /Latest \(reply from sender, thread old\)/);
    assert.match(pointers[1], /Second reply/);
    if (mode === 'passive') {
      assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.conversationMode, 'fixed');
      assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.sessionId, 'box');
    }
  });
}

test('sequence settlement remains finite when wall clock order differs from arrival order', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 20_000 });
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  store.enqueue([alert('leased')], { mailboxId: 'box' });
  store.check({ mailboxId: 'box' });
  store.enqueue([alert('later-clock')], {
    mailboxId: 'box',
    wakeTarget: { driver: 'agent-host', driverConfig: { hostAgent: 'codex', sessionId: 'existing' } },
  });
  t.mock.timers.setTime(10_000);
  store.enqueue([alert('later-sequence')], { mailboxId: 'box' });
  assert.equal(store.check({ mailboxId: 'box', peek: true }).latestQueued?.id, 'later-clock');
  const fakeCodex = createFakeCodexAppServer();
  const wakeup = new WakeupRedriveService({
    store,
    drivers: createTestWakeupDrivers({
      stdioSpawner: fakeCodex.spawner,
    }),
  });
  t.after(() => wakeup.stop());
  await wakeup.flushMailbox('box', { force: true });
  assert.equal(fakeCodex.sessions.length, 1);
  assert.equal(store.getWakeTarget('box')?.pendingWake, false);
});

test('in-flight ordinary arrivals retain enqueue coalescing deadline while replies remain immediate', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 10_000 });
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  store.enqueue([alert('first')], {
    mailboxId: 'box',
    wakeTarget: {
      driver: 'agent-host',
      coalesceMs: 5000,
      driverConfig: { hostAgent: 'claude-code', conversationMode: 'fixed', sessionId: 'session' },
    },
  });
  let calls = 0;
  const wakeup = new WakeupRedriveService({
    store,
    drivers: createTestWakeupDrivers({
      commandRunner: async () => {
        calls++;
        if (calls === 1) {
          t.mock.timers.setTime(11_000);
          store.enqueue([alert('ordinary')], { mailboxId: 'box' });
        }
        return { stdout: '{}' };
      },
    }),
  });
  t.after(() => wakeup.stop());
  await wakeup.flushMailbox('box', { force: true });
  assert.equal(calls, 1);
  assert.equal(store.getWakeTarget('box')?.pendingWake, true);
  assert.equal(store.getWakeTarget('box')?.earliestWakeAt, 16_000);
  assert.deepEqual(await wakeup.flushReady(), []);
  t.mock.timers.setTime(16_000);
  await wakeup.flushReady();
  assert.equal(calls, 2);
  assert.equal(store.getWakeTarget('box')?.pendingWake, false);
});

test('spawned terminal handles persist across deferral and completion', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  let idleChecks = 0;
  let created = 0;
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'terminal' && request.args[1] === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { terminals: [] } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      created += 1;
      return { stdout: JSON.stringify({ ok: true, result: { handle: `term-${created}` } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({
      commandRunner: runner,
      idleCheck: async () => ({ idle: ++idleChecks !== 2 }),
    }),
  });
  t.after(() => service.stop());

  store.enqueue([alert('deferred')], {
    mailboxId: 'stream:deferred',
    wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath: '/fixed', interactiveCommand: 'agy --model custom' } },
  });
  const deferred = await service.flushMailbox('stream:deferred');
  assert.equal(deferred.woke, false);
  assert.match(deferred.reason!, /Terminal spawned/);
  assert.equal(store.getWakeTarget('stream:deferred')!.driverConfig?.terminalHandle, 'term-1');
  const delivered = await service.flushMailbox('stream:deferred', { force: true });
  assert.equal(delivered.woke, true);
  assert.equal(store.getWakeTarget('stream:deferred')!.driverConfig?.terminalHandle, 'term-1');
  assert.equal(store.getWakeTarget('stream:deferred')!.pendingWake, false);
  const send = calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'send').at(-1)!;
  assert.equal(send.args[send.args.indexOf('--terminal') + 1], 'term-1');
  assert.equal(
    calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'create').length,
    1,
    'the deferred terminal is reused instead of respawned',
  );

  idleChecks = 10;
  store.enqueue([alert('direct')], {
    mailboxId: 'stream:direct',
    wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath: '/fixed-direct', interactiveCommand: 'agy --model custom' } },
  });
  const direct = await service.flushMailbox('stream:direct');
  assert.equal(direct.woke, true);
  assert.equal(store.getWakeTarget('stream:direct')!.driverConfig?.terminalHandle, 'term-2');
  assert.equal(store.getWakeTarget('stream:direct')!.pendingWake, false);
});

test('a closed persisted terminal is rebound to the live one before the pointer is sent', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const workspacePath = join(root, 'fixed');
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return { stdout: JSON.stringify({ ok: true, result: { worktrees: [
        { path: workspacePath, worktreeId: 'fixed', unverifiableTerminalCount: 0, agents: [{ state: 'done' }] },
      ] } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { terminals: [
        { handle: 'term-live', connected: true, writable: true, agentIdentity: 'antigravity' },
      ] } }) };
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'send') {
      const handle = String(request.args[request.args.indexOf('--terminal') + 1]);
      return { stdout: JSON.stringify({ ok: handle !== 'term-dead' }) };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  store.enqueue([alert('heal')], {
    mailboxId: 'box',
    wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'term-dead' } },
  });

  // Resolution runs before the external send, so the closed handle is replaced on the first
  // attempt instead of failing into the backoff ledger.
  const healed = await service.flushMailbox('box');
  assert.equal(healed.woke, true, healed.reason);
  const sends = terminalSends(calls);
  assert.equal(sends.length, 1);
  assert.equal(sends[0].args[sends[0].args.indexOf('--terminal') + 1], 'term-live');
  assert.match(textOf(sends[0]), /^You have 1 Dealer message\(s\) in box/);
  const lastList = calls.findLastIndex(call => call.args[0] === 'terminal' && call.args[1] === 'list');
  const lastWait = calls.findLastIndex(call => call.args[0] === 'terminal' && call.args[1] === 'wait' && call.args.includes('term-live'));
  assert.ok(lastList < lastWait && lastWait < calls.indexOf(sends[0]), 'the resolved terminal receives a fresh idle check before send');
  assert.equal(
    calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'create').length,
    0,
    'the live terminal is reused instead of spawning another',
  );
  const target = store.getWakeTarget('box')!;
  assert.equal(target.driverConfig?.terminalHandle, 'term-live');
  assert.equal(target.pendingWake, false);
  assert.equal(target.deliveryInDoubt, undefined);
});

test('runCommand keeps strict cwd semantics while only the read-only workspace probe narrows a gone cwd', async t => {
  const root = directory(t);
  const missing = join(root, 'removed-worktree');

  // The shared runner still proves the process boundary: requesting a cwd that is gone is a
  // CommandNotStartedError, never a silent fallback to the daemon's own cwd.
  await assert.rejects(
    runCommand({
      command: process.execPath,
      args: ['-e', 'process.stdout.write(process.cwd())'],
      cwd: missing,
    }),
    { name: 'CommandNotStartedError' },
  );

  // Only the read-only global inventory probe narrows the cwd: it runs from the daemon cwd and
  // reports the removed workspace before anything is spawned inside the gone directory.
  const fakeOrca = join(root, 'fake-orca');
  writeFileSync(fakeOrca, [
    `#!${process.execPath}`,
    `if (process.cwd() !== ${JSON.stringify(process.cwd())}) process.exit(3);`,
    `if (process.argv.slice(2).join(' ') !== 'worktree ps --limit 10000 --json') process.exit(4);`,
    `process.stdout.write(JSON.stringify({ ok: true, result: { worktrees: [] } }));`,
    '',
  ].join('\n'), { mode: 0o755 });
  assert.deepEqual(
    await checkOrcaWorkspaceIdle(runCommand, fakeOrca, missing),
    { idle: false, reason: 'Workspace not found' },
  );
});

test('a removed non-auto-created workspace disarms wake retries but keeps the queued mail', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const gonePath = join(root, 'removed-worktree');
  const livePath = join(root, 'live-workspace');
  mkdirSync(livePath);
  const calls: CommandRequest[] = [];
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
      return { stdout: JSON.stringify({ ok: true, result: { worktrees: [] } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());

  store.enqueue([alert('gone-reply', { semantic: { type: 'reply', threadId: 'gone-task' } })], {
    mailboxId: 'worktree:gone',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { terminalHandle: 'term-gone', workspacePath: gonePath },
    },
  });
  const results = await service.flushWakeups();
  assert.equal(results.length, 1);
  assert.equal(results[0].woke, false);
  assert.equal(results[0].reason, 'Workspace not found');
  const disarmed = store.getWakeTarget('worktree:gone')!;
  assert.equal(disarmed.pendingWake, false);
  assert.equal(disarmed.attemptCount, 0);
  assert.equal(disarmed.earliestWakeAt, 0);
  assert.equal(disarmed.lastWakeError, undefined);
  assert.equal(store.list({ mailboxId: 'worktree:gone' }).queuedCount, 1);
  assert.equal(terminalSends(calls).length, 0);
  const probes = calls.length;
  assert.deepEqual(await service.flushWakeups(), []);
  assert.equal(calls.length, probes, 'a disarmed target is never probed again');

  // An unspawned task must still disarm on a removed workspace instead of creating a tab.
  store.enqueue([alert('gone-spawn')], {
    mailboxId: 'task:gone-spawn',
    wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath: gonePath } },
  });
  assert.equal((await service.flushMailbox('task:gone-spawn')).reason, 'Workspace not found');
  assert.equal(store.getWakeTarget('task:gone-spawn')!.pendingWake, false);
  assert.equal(calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'create').length, 0);

  // A workspace whose directory still exists keeps its durable retry ledger even while Orca's
  // inventory is incomplete; only a path that is truly gone is disarmed.
  store.enqueue([alert('live-reply', { semantic: { type: 'reply', threadId: 'live-task' } })], {
    mailboxId: 'worktree:live',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { terminalHandle: 'term-live', workspacePath: livePath },
    },
  });
  const deferred = await service.flushMailbox('worktree:live', { force: true });
  assert.equal(deferred.woke, false);
  assert.equal(store.getWakeTarget('worktree:live')!.pendingWake, true);
  assert.equal(store.getWakeTarget('worktree:live')!.attemptCount, 1);
  assert.match(store.getWakeTarget('worktree:live')!.lastWakeError!, /Workspace not found/);
});

test('a persisted unknown-effect fence survives reload and blocks delivery', async t => {
  const root = directory(t);
  const path = join(root, 'mailbox.json');
  const seed = new MailboxStore(path);
  seed.enqueue([alert('legacy')], { mailboxId: 'box', wakeTarget: { driver: 'orca-run', driverConfig: { runId: 'run-legacy' } } });
  seed.beginWakeDelivery('box');
  seed.close();

  const store = new MailboxStore(path);
  const loaded = store.getWakeTarget('box')!;
  assert.equal(loaded.deliveryInDoubt, true);
  assert.equal(loaded.pendingWake, false);

  const calls: CommandRequest[] = [];
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({
      commandRunner: async (request) => {
        calls.push(request);
        return { stdout: '{"ok":true}' };
      },
    }),
  });
  t.after(() => service.stop());
  assert.deepEqual(await service.flushReady(), []);
  const forced = await service.flushMailbox('box', { force: true });
  assert.equal(forced.woke, false);
  assert.match(forced.reason!, /outcome is not yet confirmed/);
  assert.equal(calls.length, 0, 'an unknown external outcome must never be replayed');
  assert.equal(store.getWakeTarget('box')!.deliveryInDoubt, true);
});

for (const mode of ['passive', 'orca-run', 'orca-terminal'] as const) {
  test(`${mode} uncertain external delivery is fenced against retries, later mail and restart`, async t => {
    const file = join(directory(t), 'mailbox.json');
    const store = new MailboxStore(file);
    store.enqueue([alert('first')], {
      mailboxId: 'box',
      wakeTarget: {
        driver: mode === 'passive' ? 'agent-host' : mode,
        driverConfig: {
          ...(mode === 'passive'
            ? { hostAgent: 'claude-code' as const, conversationMode: 'spawn' as const }
            : {}),
          runId: 'run',
          terminalHandle: 'term',
        },
      },
    });
    let effects = 0;
    const wakeup = new WakeupRedriveService({
      store,
      drivers: createTestWakeupDrivers({
        idleCheck: async () => ({ idle: true }),
        commandRunner: async (call) => {
          if (mode !== 'orca-terminal' || call.args[1] === 'send') {
            effects++;
            throw new Error('accepted then result lost');
          }
          return { stdout: '{"ok":true}' };
        },
      }),
    });
    t.after(() => wakeup.stop());
    assert.equal((await wakeup.flushMailbox('box')).woke, false);
    assert.equal(store.getWakeTarget('box')?.deliveryInDoubt, true);
    assert.equal(store.getWakeTarget('box')?.pendingWake, false);
    assert.match(store.getWakeTarget('box')!.lastWakeError!, /result lost/);
    assert.equal(effects, 1);
    await wakeup.stop();
    const restarted = new MailboxStore(file);
    const recovery = new WakeupRedriveService({
      store: restarted,
      drivers: createTestWakeupDrivers({
        idleCheck: async () => ({ idle: true }),
        commandRunner: async () => {
          effects++;
          return { stdout: '{"ok":true}' };
        },
      }),
    });
    t.after(() => recovery.stop());
    restarted.enqueue([alert('next')], { mailboxId: 'box' });
    assert.deepEqual(await recovery.flushReady(), []);
    assert.equal((await recovery.flushMailbox('box', { force: true })).woke, false);
    assert.equal(effects, 1);
    assert.equal(restarted.getWakeTarget('box')?.deliveryInDoubt, true);
  });
}

test('a restart with an unfinished external wake remains fenced even without a failure callback', async t => {
  const file = join(directory(t), 'mailbox.json');
  const store = new MailboxStore(file);
  store.enqueue([alert('first')], {
    mailboxId: 'box',
    wakeTarget: { driver: 'agent-host', driverConfig: { hostAgent: 'claude-code' } },
  });
  store.beginWakeDelivery('box');
  const restarted = new MailboxStore(file);
  const service = new WakeupRedriveService({
    store: restarted,
    drivers: createTestWakeupDrivers({
      commandRunner: async () => {
        assert.fail('unknown delivery must not be replayed');
      },
    }),
  });
  t.after(() => service.stop());
  assert.equal((await service.flushMailbox('box', { force: true })).woke, false);
  assert.equal(restarted.getWakeTarget('box')?.deliveryInDoubt, true);
});

for (const mode of ['passive', 'orca-run', 'orca-terminal'] as const) {
  test(`${mode} pre-effect command failure backs off and resumes safely after repair`, async t => {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    store.enqueue([alert('first')], {
      mailboxId: 'box',
      wakeTarget: {
        driver: mode === 'passive' ? 'agent-host' : mode,
        driverConfig: {
          ...(mode === 'passive' ? { hostAgent: 'claude-code' as const } : {}),
          runId: 'run',
          terminalHandle: 'term',
          interactiveCommand: join(root, 'missing'),
          orcaCommand: join(root, 'missing'),
        },
      },
    });
    const failing = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ idleCheck: async () => ({ idle: true }) }) });
    t.after(() => failing.stop());
    assert.equal((await failing.flushMailbox('box')).woke, false);
    const failed = store.getWakeTarget('box')!;
    assert.equal(failed.deliveryInDoubt, undefined);
    assert.equal(failed.pendingWake, true);
    assert.equal(failed.attemptCount, 1);
    assert.ok(failed.earliestWakeAt > Date.now());
    assert.match(failed.lastWakeError!, /did not start|ENOENT/);
    await failing.stop();
    const repaired = new WakeupRedriveService({
      store,
      drivers: createTestWakeupDrivers({
        idleCheck: async () => ({ idle: true }),
        commandRunner: async () => ({ stdout: '{"ok":true}' }),
      }),
    });
    t.after(() => repaired.stop());
    assert.equal((await repaired.flushMailbox('box', { force: true })).woke, true);
    assert.equal(store.getWakeTarget('box')?.pendingWake, false);
  });
}

test('local Orca target validation does not create an unknown-effect fence', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  let effects = 0;
  const service = new WakeupRedriveService({
    store,
    drivers: createTestWakeupDrivers({
      idleCheck: async () => ({ idle: true }),
      commandRunner: async () => {
        effects++;
        return { stdout: '{"ok":true}' };
      },
    }),
  });
  t.after(() => service.stop());
  const claim = service.claim('box');
  store.enqueue([alert('first')], { mailboxId: 'box', wakeTarget: { driver: 'orca-run' } });
  claim.dispose();
  assert.equal((await service.flushMailbox('box')).woke, false);
  assert.equal(effects, 0);
  assert.equal(store.getWakeTarget('box')?.deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('box')?.pendingWake, true);
  assert.equal(store.getWakeTarget('box')?.attemptCount, 1);
  store.upsertWakeTarget('box', { driverConfig: { runId: 'repaired' } });
  assert.equal((await service.flushMailbox('box', { force: true })).woke, true);
  assert.equal(effects, 1);
});


test('Orca sender retry preserves delivery fences', async t => {
  const calls: CommandRequest[] = [];
  let attempt = 0;
  const runner: CommandRunner = async request => {
    calls.push(request);
    attempt += 1;
    if (attempt === 1) throw new Error('no_active_sender_terminal');
    return { stdout: '{"ok":true}' };
  };
  await sendOrcaTerminalText(runner, 'orca', 'term-1', 'hello');
  assert.equal(calls.length, 2);
  assert.ok(calls[1]?.args.includes('--allow-self'));
  assert.equal(calls[1]?.env?.ORCA_TERMINAL_ID, 'term-1');
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  store.upsertWakeTarget('box', { driver: 'orca-terminal', driverConfig: { terminalHandle: 'term-1' } });
  settleWakeDeliveryFailure(store, 'box', new Error('no_active_sender_terminal'));
  assert.equal(store.getWakeTarget('box')?.deliveryInDoubt, true);
});

test('a spawned Orca wake waits for the target agent and rendered composer', async t => {
  const root = directory(t);
  const unreadyTerminals = [
    { preview: 'login shell', agentIdentity: undefined },
    { preview: '> ', agentIdentity: 'codex' },
    { preview: 'Starting Antigravity…', agentIdentity: 'antigravity' },
  ];
  for (const workspacePath of [root, undefined]) {
    for (const [index, unready] of unreadyTerminals.entries()) {
      const mailboxId = 'task:starting';
      const store = new MailboxStore(join(root, `starting-${Boolean(workspacePath)}-${index}.json`));
      const terminal = { handle: 'starting', connected: true, writable: true, ...unready };
      const { runner: inventory, state } = fakeOrcaWorkspace(root, [terminal]);
      const runner: CommandRunner = async request => request.args[1] === 'show'
        ? { stdout: JSON.stringify({ ok: true, result: { terminal: state.terminals[0] } }) }
        : inventory(request);
      store.enqueue([alert('starting')], {
        mailboxId,
        wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: terminal.handle, agent: 'antigravity' } },
      });
      const initial = await deliverSpawnedOrcaTerminalWakeup(store, runner, mailboxId);
      assert.equal(initial.sent, false, JSON.stringify(unready));
      assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, true);
      assert.equal(terminalSends(state.calls).length, 0);
      state.terminals[0] = { ...terminal, agentIdentity: 'antigravity', preview: '> ' };
      assert.equal((await deliverSpawnedOrcaTerminalWakeup(store, runner, mailboxId)).sent, true);
      assert.equal(terminalSends(state.calls).length, 1);
    }
  }
});

test('fresh Orca tab wait has a 25-second budget and stops with redrive', async t => {
  for (const timeout of [undefined, 1234]) {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const mailboxId = 'task:cold-start';
    const { runner: inventory, state } = fakeOrcaWorkspace(root);
    let waiting: CommandRequest | undefined;
    const runner: CommandRunner = async request => {
      if (request.args[1] !== 'wait' || !request.args.includes('term-new-1')) return inventory(request);
      waiting = request;
      if (!request.signal) return { stdout: '{"ok":false}' };
      return new Promise((_, reject) => {
        request.signal!.addEventListener('abort', () => reject(request.signal!.reason), { once: true });
      });
    };
    store.enqueue([alert('cold-start')], {
      mailboxId,
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath: root, agent: 'antigravity', interactiveCommand: 'agy --model custom' } },
    });
    const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner, freshTabIdleTimeoutMs: timeout }) });
    t.after(async () => { await service.stop(); store.close(); });
    const attempt = service.flushMailbox(mailboxId);
    await until(() => waiting !== undefined, 'fresh tab wait starts');
    assert.equal(waiting!.args[7], String(timeout ?? 25_000));
    assert.equal(waiting!.signal?.aborted, false);
    await service.stop();
    assert.equal(waiting!.signal?.aborted, true);
    assert.equal((await attempt).woke, false);
    assert.equal(terminalSends(state.calls).length, 0);
    assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, true);
    assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, undefined);
  }
});

test('a fresh narrow Antigravity tab delivers one wake on the first flush', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const mailboxId = 'stream:narrow-placeholder';
  const { runner: inventory, state } = fakeOrcaWorkspace(root);
  const runner: CommandRunner = async request => {
    const output = await inventory(request);
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      state.terminals.at(-1)!.preview = `${narrowAntigravityPlaceholder}\n${'─'.repeat(58)}`;
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'send') {
      return { stdout: JSON.stringify({ ok: true, result: { send: { accepted: true, prompt: acceptedOrcaPrompt } } }) };
    }
    return output;
  };
  store.enqueue([alert('narrow-placeholder')], {
    mailboxId,
    wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath: root, agent: 'antigravity', interactiveCommand: 'agy --model custom' } },
  });
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());

  const delivered = await service.flushMailbox(mailboxId);
  assert.equal(delivered.woke, true, delivered.reason);
  assert.equal(state.created, 1);
  assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, false);
  assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, undefined);
  assert.equal((await service.flushMailbox(mailboxId)).woke, false);
  assert.equal(terminalSends(state.calls).length, 1);
  const sends = sendsTo(state.calls, 'term-new-1');
  assert.equal(sends.length, 1);
  assert.match(textOf(sends[0]), /^You have 1 Dealer message\(s\) in stream:narrow-placeholder/);
});

test('a fresh redrive tab defers until the expected composer appears', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const mailboxId = 'task:fresh-composer';
  const { runner: inventory, state } = fakeOrcaWorkspace(root);
  const runner: CommandRunner = async request => {
    const output = await inventory(request);
    if (request.args[0] === 'terminal' && request.args[1] === 'create') {
      state.terminals.at(-1)!.preview = 'Starting Antigravity…';
    }
    return output;
  };
  store.enqueue([alert('fresh-composer')], {
    mailboxId,
    wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath: root, agent: 'antigravity', interactiveCommand: 'agy --model custom' } },
  });
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  const first = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(first.woke, false);
  assert.match(first.reason!, /Antigravity composer prompt is not ready/);
  assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, true);
  assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, undefined);
  assert.equal(terminalSends(state.calls).length, 0);
  state.terminals[0].preview = '> ';
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
  assert.equal(state.created, 1);
  assert.equal(terminalSends(state.calls).length, 1);
});

const acceptedOrcaPrompt = {
  provider: 'antigravity', observation: 'supported', stages: ['input_accepted', 'turn_started'], requestId: 'request-1',
};

const antigravityScreenTail = ['─'.repeat(58), narrowAntigravityPlaceholder, '─'.repeat(58), '? for shortcuts'];
const antigravitySplash = 'Antigravity Ready\nWelcome to Antigravity';

function orcaScreenResult(terminal: { source?: string; tail: string[]; draft?: string }) {
  return {
    stdout: JSON.stringify({ ok: true, result: { terminal: { handle: probeTerminal.handle, status: 'running', ...terminal } } }),
  };
}

test('Orca wake verifies the rendered composer and UI draft before sending', async t => {
  const unsupportedScreen = {
    stdout: JSON.stringify({ ok: false, error: {
      code: 'invalid_argument', message: 'Unknown flag --screen for command: terminal read',
    } }),
    exitCode: 1,
  };
  const ready = orcaScreenResult({ source: 'screen', tail: antigravityScreenTail });
  const unavailable = orcaScreenResult({ source: 'screen-unavailable', tail: antigravityScreenTail });
  const missingPrompt = /Antigravity composer prompt is not ready/;
  const cases = [
    { name: 'background preview omits prompt', preview: antigravitySplash, result: ready, reads: 3 },
    { name: 'stale preview appears to contain a draft', preview: '> already submitted', result: ready },
    { name: 'ready preview takes one screen read', result: ready, reads: 1 },
    { name: 'screen fallback to ready preview', result: unavailable, reads: 1 },
    { name: 'legacy response without a source falls back to ready preview',
      result: orcaScreenResult({ tail: ['stream history'] }), reads: 1 },
    { name: 'legacy flag rejection falls back to ready preview', result: unsupportedScreen, rejected: true, reads: 1 },
    { name: 'screen still loading', result: orcaScreenResult({ source: 'screen', tail: ['Starting Antigravity…'] }),
      reason: /Antigravity composer prompt is not ready/ },
    { name: 'native draft with empty prompt', result: orcaScreenResult({ source: 'screen', tail: antigravityScreenTail, draft: ' human input ' }),
      reason: /Terminal composer has unsent draft/ },
    { name: 'native draft with stream fallback', result: orcaScreenResult({ source: 'stream', tail: [], draft: ' human input ' }),
      reason: /Terminal composer has unsent draft/ },
    { name: 'multiline rendered draft', result: orcaScreenResult({ source: 'screen', tail: ['─────', '> ', 'draft continuation', '─────', 'esc to cancel'] }),
      reason: /Terminal composer has unsent draft/ },
    { name: 'screen unavailable and preview missing prompt', preview: antigravitySplash, result: unavailable,
      reason: missingPrompt },
    { name: 'legacy flag rejection and preview missing prompt', preview: antigravitySplash, result: unsupportedScreen,
      reason: missingPrompt },
    { name: 'runtime error', result: { stdout: '{"ok":false,"error":{"code":"runtime_unavailable","message":"Orca daemon disconnected"}}', exitCode: 1 },
      reason: /Orca daemon disconnected/ },
    { name: 'unrelated flag rejection', result: { stdout: '{"ok":false,"error":{"code":"invalid_argument","message":"Unknown flag --terminal; valid flags include --screen"}}' },
      reason: /Unknown flag --terminal/ },
    { name: 'timeout', result: { stdout: '' }, rejected: true, reason: /Screen read timed out/ },
    { name: 'malformed JSON', result: { stdout: '{' }, reason: /JSON/ },
    { name: 'inferred Antigravity on AskQuestion', inferAgent: true,
      result: orcaScreenResult({ source: 'screen', tail: ['Choose an option', '❯ Yes', '  No', 'Enter to select'] }),
      reason: missingPrompt, reads: 1 },
    { name: 'inferred Antigravity on an empty screen', inferAgent: true,
      result: orcaScreenResult({ source: 'screen', tail: [] }), reason: missingPrompt, reads: 1 },
    { name: 'inferred Antigravity with no screen or preview', inferAgent: true, preview: '',
      result: unavailable, reason: missingPrompt, reads: 1 },
    { name: 'inferred Antigravity with an unsupported screen flag and no preview', inferAgent: true, preview: '',
      result: unsupportedScreen, rejected: true, reason: missingPrompt, reads: 1 },
    { name: 'inferred Antigravity with a stale preview and a ready screen', inferAgent: true, preview: antigravitySplash,
      result: ready, reads: 3 },
  ];
  for (const target of ['workspace', 'terminal'] as const) {
    for (const { name, preview = '> ', result, rejected, reason, reads, inferAgent } of cases) {
      await t.test(`${target}: ${name}`, async t => {
        const root = directory(t);
        const workspacePath = target === 'workspace' ? root : undefined;
        const store = new MailboxStore(join(root, 'mailbox.json'));
        const mailboxId = 'stream:screen-composer';
        const terminal = { ...probeTerminal, preview };
        const { runner: inventory, state } = fakeOrcaWorkspace(root, [terminal]);
        const screenReads: CommandRequest[] = [];
        const runner: CommandRunner = async request => {
          const { args } = request;
          if (args[1] === 'show') return { stdout: JSON.stringify({ ok: true, result: { terminal } }) };
          if (args[1] === 'read') {
            state.calls.push(request);
            screenReads.push(request);
            assert.deepEqual(args, ['terminal', 'read', '--terminal', terminal.handle, '--screen', '--json']);
            assert.equal(request.cwd, workspacePath);
            if (rejected) throw Object.assign(new Error(result.stdout || 'Screen read timed out'), result);
            return result;
          }
          const output = await inventory(request);
          return args[1] === 'send' ? orcaTerminalSendReceipt({ accepted: true, prompt: acceptedOrcaPrompt }) : output;
        };
        store.enqueue([alert('screen-composer')], {
          mailboxId,
          wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: {
            workspacePath, terminalHandle: terminal.handle, agent: inferAgent ? undefined : 'antigravity',
          } },
        });
        const service = new WakeupRedriveService({
          store,
          drivers: createTestWakeupDrivers({ commandRunner: runner, readScreen: true }),
        });
        t.after(async () => { await service.stop(); store.close(); });

        assert.equal(store.getWakeTarget(mailboxId)?.attemptCount, 0);
        const delivery = await service.flushMailbox(mailboxId, { force: true });
        assert.equal(delivery.woke, !reason, delivery.reason);
        assert.equal(sendsTo(state.calls, terminal.handle).length, reason ? 0 : 1);
        assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, Boolean(reason));
        assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, undefined);
        if (reason) {
          assert.match(delivery.reason ?? '', reason);
        } else {
          const sent = sendsTo(state.calls, terminal.handle)[0];
          const finalRead = screenReads.at(-1)!;
          assert.ok(state.calls.lastIndexOf(finalRead) > state.calls.findLastIndex(call => call.args[1] === 'wait'));
          assert.equal(state.calls[state.calls.indexOf(sent) - 1], finalRead);
        }
        if (reads !== undefined) assert.equal(screenReads.length, reads);
        else assert.ok(screenReads.length >= 1);
      });
    }
  }
});

test('Orca wake reports collapsed viewport instead of busy and delivers once restored', async t => {
  const collapsedReason = 'Orca terminal viewport is collapsed (cannot verify composer; open the terminal in Orca to restore size)';
  const shapes = [
    { name: '2x1 tail', preview: 'q\nu\ne\ns\nt\n?', tail: ['?'] },
    { name: '2xN vertical wrap', preview: 'q\nu\ne\ns\nt\n?', tail: ['q', 'u', 'e', 's', 't', '?'] },
    { name: 'stale ready preview with 2x1 screen', preview: '> ', tail: ['?'] },
  ];
  const agents = [
    { agent: 'antigravity' as const, agentIdentity: 'antigravity', provider: 'antigravity', restoredTail: antigravityScreenTail },
    { agent: 'claude' as const, agentIdentity: 'claude-code', provider: 'claude-code',
      restoredTail: ['─'.repeat(58), '> ', '─'.repeat(58), '? for shortcuts'] },
  ];
  for (const target of ['workspace', 'terminal'] as const) {
    for (const { agent, agentIdentity, provider, restoredTail } of agents) {
      for (const { name, preview, tail } of shapes) {
        await t.test(`${target} ${agent}: ${name}`, async t => {
          const root = directory(t);
          const workspacePath = target === 'workspace' ? root : undefined;
          const store = new MailboxStore(join(root, 'mailbox.json'));
          const mailboxId = `stream:collapsed-${target}-${agent}`;
          const terminal = { ...probeTerminal, agentIdentity, preview };
          let screenTail = tail;
          const { runner: inventory, state } = fakeOrcaWorkspace(root, [terminal]);
          const runner: CommandRunner = async request => {
            const { args } = request;
            if (args[1] === 'show') return { stdout: JSON.stringify({ ok: true, result: { terminal } }) };
            if (args[1] === 'read') {
              state.calls.push(request);
              return orcaScreenResult({ source: 'screen', tail: screenTail });
            }
            const output = await inventory(request);
            return args[1] === 'send'
              ? orcaTerminalSendReceipt({ accepted: true, prompt: { ...acceptedOrcaPrompt, provider } })
              : output;
          };
          const service = new WakeupRedriveService({
            store,
            drivers: createTestWakeupDrivers({ commandRunner: runner, readScreen: true }),
          });
          t.after(async () => { await service.stop(); store.close(); });

          store.enqueue([alert(`collapsed-${agent}`)], {
            mailboxId,
            wakeTarget: {
              driver: 'orca-terminal',
              coalesceMs: 0,
              driverConfig: { workspacePath, terminalHandle: terminal.handle, agent },
            },
          });

          const deferred = await service.flushMailbox(mailboxId, { force: true });
          assert.equal(deferred.woke, false);
          assert.equal(deferred.reason, collapsedReason);
          assert.equal(sendsTo(state.calls, terminal.handle).length, 0);
          assert.equal(state.calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'switch').length, 0);
          assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, true);
          assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, undefined);
          assert.equal(store.getWakeTarget(mailboxId)?.lastWakeError, collapsedReason);

          if (preview !== '> ') {
            const directProbe = target === 'workspace'
              ? await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, {
                targetTerminalHandle: terminal.handle,
                agent,
                readScreen: true,
              })
              : await probeOrcaTerminalIdle(runner, 'orca', terminal.handle, undefined, undefined, {
                readScreen: true,
              });
            assert.deepEqual(directProbe, { idle: false, reason: collapsedReason });
          }

          terminal.preview = '> ';
          screenTail = restoredTail;
          const delivered = await service.flushMailbox(mailboxId, { force: true });
          assert.equal(delivered.woke, true, delivered.reason);
          assert.equal(sendsTo(state.calls, terminal.handle).length, 1);
          assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, false);
          assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, undefined);
        });
      }
    }
  }
});

test('collapsed viewport guard does not false-positive on bare shells, empty screens, short words, or AskQuestion dialogs', async t => {
  const collapsedReason = /viewport is collapsed/i;
  const cases: Array<{
    name: string;
    agent?: 'antigravity' | 'claude';
    agentIdentity?: string;
    preview: string;
    tail: string[];
    expectedIdle: boolean;
    expectedReason?: string;
  }> = [
    { name: 'bare shell zsh prompt', preview: '%', tail: ['%'], expectedIdle: true },
    { name: 'bare shell bash prompt', preview: '$', tail: ['$'], expectedIdle: true },
    { name: 'antigravity empty screen', agent: 'antigravity', agentIdentity: 'antigravity', preview: '', tail: [],
      expectedIdle: false, expectedReason: 'Antigravity composer prompt is not ready' },
    { name: 'claude empty screen', agent: 'claude', agentIdentity: 'claude-code', preview: '', tail: [],
      expectedIdle: true },
    { name: 'antigravity short word busy', agent: 'antigravity', agentIdentity: 'antigravity', preview: 'busy', tail: ['busy'],
      expectedIdle: false, expectedReason: 'Antigravity composer prompt is not ready' },
    { name: 'claude short word busy', agent: 'claude', agentIdentity: 'claude-code', preview: 'busy', tail: ['busy'],
      expectedIdle: true },
    { name: 'antigravity AskQuestion dialog', agent: 'antigravity', agentIdentity: 'antigravity',
      preview: 'Choose an option', tail: ['Choose an option', '❯ Yes', '  No', 'Enter to select'],
      expectedIdle: false, expectedReason: 'Antigravity composer prompt is not ready' },
    { name: 'claude AskQuestion dialog', agent: 'claude', agentIdentity: 'claude-code',
      preview: 'Choose an option', tail: ['Choose an option', '❯ Yes', '  No', 'Enter to select'],
      expectedIdle: true },
  ];
  for (const { name, agent, agentIdentity, preview, tail, expectedIdle, expectedReason } of cases) {
    await t.test(name, async t => {
      const root = directory(t);
      const terminal = { ...probeTerminal, agentIdentity, preview };
      const { runner: inventory } = fakeOrcaWorkspace(root, [terminal]);
      const runner: CommandRunner = async request => {
        if (request.args[1] === 'show') return { stdout: JSON.stringify({ ok: true, result: { terminal } }) };
        if (request.args[1] === 'read') return orcaScreenResult({ source: 'screen', tail });
        return inventory(request);
      };
      const workspaceResult = await checkOrcaWorkspaceIdle(runner, 'orca', root, undefined, {
        targetTerminalHandle: terminal.handle,
        agent,
        requireTarget: true,
        readScreen: true,
      });
      assert.equal(workspaceResult.idle, expectedIdle, workspaceResult.reason);
      assert.doesNotMatch(workspaceResult.reason ?? '', collapsedReason);
      if (expectedReason) assert.equal(workspaceResult.reason, expectedReason);

      const terminalResult = await probeOrcaTerminalIdle(runner, 'orca', terminal.handle, root, undefined, {
        readScreen: true,
        verifyComposerLast: true,
        expectedAgent: agent,
      });
      assert.equal(terminalResult.idle, expectedIdle, terminalResult.reason);
      assert.doesNotMatch(terminalResult.reason ?? '', collapsedReason);
      if (expectedReason) assert.equal(terminalResult.reason, expectedReason);
    });
  }
});

const orcaReceiptFailures = [
  { name: 'refused', send: { accepted: false, refusedReason: 'terminal_busy' }, detail: /terminal_busy/, retryable: true },
  { name: 'missing-acceptance', send: { prompt: acceptedOrcaPrompt }, detail: /did not verify input acceptance/, retryable: false },
  { name: 'missing-prompt', send: { accepted: true }, detail: /missing prompt receipt/, retryable: false },
  { name: 'malformed-prompt', send: { accepted: true, prompt: [] }, detail: /missing prompt receipt/, retryable: false },
  { name: 'missing-provider', send: { accepted: true, prompt: { observation: 'supported', stages: ['input_accepted'] } }, detail: /missing provider/, retryable: false },
  { name: 'missing-observation', send: { accepted: true, prompt: { ...acceptedOrcaPrompt, observation: undefined } }, detail: /invalid observation/, retryable: false },
  { name: 'malformed-stages', send: { accepted: true, prompt: { ...acceptedOrcaPrompt, stages: 'turn_started' } }, detail: /invalid stages/, retryable: false },
  { name: 'unsupported', send: { accepted: true, prompt: { ...acceptedOrcaPrompt, provider: 'unsupported', stages: ['input_accepted'] } }, detail: /unsupported.*antigravity/, retryable: false },
  { name: 'wrong-provider', send: { accepted: true, prompt: { ...acceptedOrcaPrompt, provider: 'codex' } }, detail: /codex.*antigravity/, retryable: false },
  { name: 'queued', send: { accepted: true, prompt: { ...acceptedOrcaPrompt, stages: ['input_accepted'] } }, detail: /request-1.*antigravity.*supported.*input_accepted/, retryable: false },
  ...(['permission', 'incarnation_replaced'] as const).map(observation => ({
    name: observation,
    send: { accepted: true, prompt: { ...acceptedOrcaPrompt, observation } },
    detail: new RegExp(`${observation}.*request-1`),
    retryable: false,
  })),
];

function orcaTerminalSendReceipt(send: object) {
  return { stdout: JSON.stringify({ ok: true, result: { send } }) };
}

test('Orca terminal sends classify exit 1 refusal receipts on either attempt', async () => {
  for (const rejects of [true, false]) {
    for (const retry of [true, false]) {
      const refusedReason = retry ? 'no_active_sender_terminal' : 'terminal_busy';
      const output = { ...orcaTerminalSendReceipt({ accepted: false, refusedReason }), exitCode: 1 };
      const calls: CommandRequest[] = [];
      const runner: CommandRunner = async request => {
        calls.push(request);
        if (retry && calls.length === 1) throw new Error('no_active_sender_terminal');
        if (rejects) throw Object.assign(new Error('orca exited 1'), output);
        return output;
      };
      await assert.rejects(sendOrcaTerminalText(runner, 'orca', 'tab', 'wake'), {
        constructor: OrcaTerminalSendRefusedError, message: `Orca terminal send refused: ${refusedReason}`,
      });
      assert.equal(calls.length, retry ? 2 : 1);
      assert.equal(calls.at(-1)?.args.includes('--allow-self'), retry);
    }
  }
});

test('Orca terminal sends recover from a structured missing sender context once', async () => {
  for (const failure of ['zero', 'exit 1', 'rejection']) {
    const calls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      calls.push(request);
      if (request.args.includes('--allow-self')) return { stdout: '{"ok":true}' };
      const output = {
        ...orcaTerminalSendReceipt({ accepted: false, refusedReason: 'no_active_sender_terminal' }),
        exitCode: failure === 'zero' ? 0 : 1,
      };
      if (failure === 'rejection') throw Object.assign(new Error('orca exited 1'), output);
      return output;
    };
    await sendOrcaTerminalText(runner, 'orca', 'tab', 'wake');
    assert.equal(calls.length, 2);
    assert.equal(calls[1].env?.ORCA_TERMINAL_ID, 'tab');
  }
});

test('Orca terminal send keeps unverified command failures intact', async () => {
  const signalFailure = Object.assign(new Error('process interrupted'), {
    ...orcaTerminalSendReceipt({ accepted: false, refusedReason: 'terminal_busy' }), exitCode: null,
  });
  const otherFailure = Object.assign(new Error('orca exited 1: transport disconnected'), {
    stdout: '{"ok":false}', exitCode: 1,
  });
  for (const failure of [signalFailure, otherFailure]) {
    await assert.rejects(sendOrcaTerminalText(async () => { throw failure; }, 'orca', 'tab', 'wake'),
      (error: unknown) => error === failure);
  }
  await assert.rejects(sendOrcaTerminalText(async () => ({
    stdout: 'incomplete JSON', stderr: 'transport disconnected', exitCode: 1,
  }), 'orca', 'tab', 'wake'), { message: 'orca exited 1: transport disconnected' });
});

test('Orca terminal sends classify top-level pre-effect RPC refusals only when effectsApplied is false', async () => {
  const blockedPayload = JSON.stringify({
    ok: false,
    error: {
      code: 'agent_prompt_blocked',
      message: 'Terminal is waiting on a permission dialog',
      data: { effectsApplied: false },
    },
  });
  for (const mode of ['reject-exit-1', 'return-exit-1', 'return-exit-0'] as const) {
    const runner: CommandRunner = async () => {
      const output = { stdout: blockedPayload, exitCode: mode === 'return-exit-0' ? 0 : 1 };
      if (mode === 'reject-exit-1') throw Object.assign(new Error('orca exited 1'), output);
      return output;
    };
    await assert.rejects(sendOrcaTerminalText(runner, 'orca', 'tab', 'wake'), (error: unknown) => {
      assert.ok(error instanceof OrcaTerminalSendRefusedError);
      assert.equal(error.refusedReason, 'agent_prompt_blocked');
      assert.equal(error.message, 'Orca terminal send refused: agent_prompt_blocked');
      return true;
    });
  }

  const stalePayload = JSON.stringify({
    ok: false,
    error: { code: 'terminal_handle_stale', data: { effectsApplied: false } },
  });
  await assert.rejects(
    sendOrcaTerminalText(async () => ({ stdout: stalePayload, exitCode: 1 }), 'orca', 'tab', 'wake'),
    (error: unknown) => {
      assert.ok(error instanceof OrcaTerminalSendRefusedError);
      assert.equal(error.refusedReason, 'terminal_handle_stale');
      return true;
    },
  );

  // Top-level missing sender refusal with effectsApplied: false still triggers the single --allow-self retry.
  const retryCalls: CommandRequest[] = [];
  await sendOrcaTerminalText(async request => {
    retryCalls.push(request);
    if (request.args.includes('--allow-self')) return { stdout: '{"ok":true}' };
    return {
      stdout: JSON.stringify({
        ok: false,
        error: { code: 'no_active_sender_terminal', data: { effectsApplied: false } },
      }),
      exitCode: 1,
    };
  }, 'orca', 'tab', 'wake');
  assert.equal(retryCalls.length, 2);
  assert.equal(retryCalls[1].args.includes('--allow-self'), true);

  // Errors without explicit effectsApplied: false (mid-write races or effectsApplied: true) must NOT be classified as refusals.
  const nonRefusalPayloads = [
    JSON.stringify({
      ok: false,
      error: { code: 'agent_prompt_blocked', data: { orchestrationRequestId: 'req-1' } },
    }),
    JSON.stringify({
      ok: false,
      error: { code: 'agent_prompt_blocked', data: { effectsApplied: true } },
    }),
  ];
  for (const stdout of nonRefusalPayloads) {
    for (const exitCode of [1, 0]) {
      await assert.rejects(
        sendOrcaTerminalText(async () => ({ stdout, exitCode }), 'orca', 'tab', 'wake'),
        (error: unknown) => {
          assert.ok(error instanceof Error);
          assert.equal(error instanceof OrcaTerminalSendRefusedError, false);
          return true;
        },
      );
    }
  }

  // Signal-interrupted exits (exitCode: null) are never trusted as pre-effect refusals.
  const signalInterrupted = Object.assign(new Error('process interrupted'), {
    stdout: blockedPayload,
    exitCode: null,
  });
  await assert.rejects(
    sendOrcaTerminalText(async () => { throw signalInterrupted; }, 'orca', 'tab', 'wake'),
    (error: unknown) => {
      assert.equal(error, signalInterrupted);
      assert.equal(error instanceof OrcaTerminalSendRefusedError, false);
      return true;
    },
  );
});

test('Orca wake redrive defers top-level effectsApplied:false refusals and fences mid-write errors', async t => {
  const root = directory(t);

  // Case 1: top-level error with effectsApplied: false defers retry and recovers once dialog clears.
  {
    const store = new MailboxStore(join(root, 'pre-effect.json'));
    t.after(() => store.close());
    const mailboxId = 'task:pre-effect-refusal';
    const { runner: inventory, state } = fakeOrcaWorkspace(root, [
      { handle: 'tab', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ' },
    ]);
    store.enqueue([alert('pre-effect-blocked')], {
      mailboxId,
      wakeTarget: {
        driver: 'orca-terminal',
        driverConfig: { workspacePath: root, terminalHandle: 'tab', agent: 'antigravity' },
      },
    });
    let sendOutput: { stdout: string; exitCode: number } = {
      stdout: JSON.stringify({
        ok: false,
        error: {
          code: 'agent_prompt_blocked',
          message: 'Terminal blocked by permission dialog',
          data: { effectsApplied: false },
        },
      }),
      exitCode: 1,
    };
    const runner: CommandRunner = async request => {
      if (request.args[0] !== 'terminal' || request.args[1] !== 'send') return inventory(request);
      state.calls.push(request);
      return sendOutput;
    };
    const service = new WakeupRedriveService({
      store,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    const deferred = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(deferred.woke, false);
    assert.match(deferred.reason ?? '', /agent_prompt_blocked/);

    const afterRefusal = store.getWakeTarget(mailboxId)!;
    assert.equal(afterRefusal.pendingWake, true);
    assert.equal(afterRefusal.deliveryInDoubt, undefined);
    assert.match(afterRefusal.lastWakeError ?? '', /agent_prompt_blocked/);
    assert.equal(terminalSends(state.calls).length, 1);

    sendOutput = {
      ...orcaTerminalSendReceipt({ accepted: true, prompt: acceptedOrcaPrompt }),
      exitCode: 0,
    };
    const recovered = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(recovered.woke, true, recovered.reason);
    assert.equal(terminalSends(state.calls).length, 2);
    const afterRecovery = store.getWakeTarget(mailboxId)!;
    assert.equal(afterRecovery.pendingWake, false);
    assert.equal(afterRecovery.deliveryInDoubt, undefined);
  }

  // Case 2: control — same error code without effectsApplied: false must fence under deliveryInDoubt.
  {
    const store = new MailboxStore(join(root, 'mid-write.json'));
    t.after(() => store.close());
    const mailboxId = 'task:mid-write-blocked';
    const { runner: inventory, state } = fakeOrcaWorkspace(root, [
      { handle: 'tab', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ' },
    ]);
    store.enqueue([alert('mid-write-blocked')], {
      mailboxId,
      wakeTarget: {
        driver: 'orca-terminal',
        driverConfig: { workspacePath: root, terminalHandle: 'tab', agent: 'antigravity' },
      },
    });
    let sendOutput: { stdout: string; exitCode: number } = {
      stdout: JSON.stringify({
        ok: false,
        error: {
          code: 'agent_prompt_blocked',
          message: 'Blocked after writing input',
          data: { orchestrationRequestId: 'req-1' },
        },
      }),
      exitCode: 1,
    };
    const runner: CommandRunner = async request => {
      if (request.args[0] !== 'terminal' || request.args[1] !== 'send') return inventory(request);
      state.calls.push(request);
      return sendOutput;
    };
    const service = new WakeupRedriveService({
      store,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    const fenced = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(fenced.woke, false);

    const afterFence = store.getWakeTarget(mailboxId)!;
    assert.equal(afterFence.pendingWake, false);
    assert.equal(afterFence.deliveryInDoubt, true);
    assert.equal(terminalSends(state.calls).length, 1);

    sendOutput = {
      ...orcaTerminalSendReceipt({ accepted: true, prompt: acceptedOrcaPrompt }),
      exitCode: 0,
    };
    const stillFenced = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(stillFenced.woke, false);
    assert.equal(terminalSends(state.calls).length, 1);
  }
});

test('Orca terminal sends verify observed turns and retain legacy receipt compatibility', async () => {
  const options = { waitSubmit: 15, expectedAgent: 'antigravity' } as const;
  for (const { send, detail, retryable } of orcaReceiptFailures) {
    await assert.rejects(sendOrcaTerminalText(async () => orcaTerminalSendReceipt(send), 'orca', 'tab', 'wake', options),
      (error: unknown) => {
        assert.ok(error instanceof Error);
        assert.match(error.message, detail);
        assert.equal(error instanceof OrcaTerminalSendRefusedError, retryable);
        return true;
      });
  }
  for (const output of [
    orcaTerminalSendReceipt({ accepted: true, prompt: acceptedOrcaPrompt }),
    orcaTerminalSendReceipt({ accepted: true, prompt: { provider: 'old-host', stages: ['input_accepted'] } }),
    { stdout: '{"ok":true}' },
  ]) {
    await sendOrcaTerminalText(async () => output, 'orca', 'tab', 'wake', options);
  }
  await sendOrcaTerminalText(async () => orcaTerminalSendReceipt({
    accepted: true, prompt: { ...acceptedOrcaPrompt, provider: 'claude-code' },
  }), 'orca', 'tab', 'wake', { ...options, expectedAgent: 'claude' });
  await sendOrcaTerminalText(async () => orcaTerminalSendReceipt({
    accepted: true, prompt: { provider: 'unsupported', stages: ['input_accepted'] },
  }), 'orca', 'shell', 'agy --dangerously-skip-permissions');
});

async function receiptInboxCli(stateDir: string, workspacePath: string, terminalHandle: string, ...args: string[]) {
  const stdout: string[] = [];
  const stderr: string[] = [];
  const code = await runDealerCli(['inbox', ...args, '--json'], {
    stateDir,
    env: {
      ORCA_TERMINAL_HANDLE: terminalHandle,
      ORCA_WORKTREE_ID: `repo::${workspacePath}`,
      ORCA_PANE_KEY: `${terminalHandle}:pane`,
      ANTIGRAVITY_CONVERSATION_ID: `${terminalHandle}-session`,
    },
    stdout: line => stdout.push(line),
    stderr: line => stderr.push(line),
  });
  assert.equal(code, 0, stderr.join('\n'));
  return JSON.parse(stdout.join('\n'));
}

for (const delivery of ['spawned', 'redrive'] as const) {
  test(`Orca ${delivery} wake retries a refusal and fences each unverified pointer receipt`, async t => {
    const root = directory(t);
    for (const { name, send, detail, retryable } of orcaReceiptFailures) {
      const store = new MailboxStore(join(root, `${name}.json`));
      const mailboxId = 'task:receipt';
      const { runner: inventory, state } = fakeOrcaWorkspace(root, [
        { handle: 'tab', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ' },
      ]);
      store.enqueue([alert(name)], {
        mailboxId,
        wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath: root, terminalHandle: 'tab', agent: 'antigravity' } },
      });
      let output = { ...orcaTerminalSendReceipt(send), exitCode: retryable ? 1 : 0 };
      const runner: CommandRunner = async request => {
        if (request.args[0] !== 'terminal' || request.args[1] !== 'send') return inventory(request);
        state.calls.push(request);
        return output;
      };
      const service = () => new WakeupRedriveService({
        store: new MailboxStore(store.path),
        drivers: createTestWakeupDrivers({ commandRunner: runner }),
      });
      if (delivery === 'spawned') {
        await assert.rejects(deliverSpawnedOrcaTerminalWakeup(store, runner, mailboxId), detail);
      } else {
        const initial = service();
        t.after(() => initial.stop());
        const first = await initial.flushMailbox(mailboxId, { force: true });
        assert.equal(first.woke, false, name);
        assert.match(first.reason!, detail);
        await initial.stop();
      }
      const [attempt] = terminalSends(state.calls);
      assert.ok(attempt.args.includes('--wait-submit'));
      assert.equal(attempt.args[attempt.args.indexOf('--wait-submit') + 1], '15');
      const target = new MailboxStore(store.path).getWakeTarget(mailboxId)!;
      assert.equal(target.pendingWake, retryable, name);
      assert.equal(target.deliveryInDoubt, retryable ? undefined : true, name);
      assert.equal(target.attemptCount, 1);
      if (retryable) assert.ok(target.earliestWakeAt > Date.now());
      output = { ...orcaTerminalSendReceipt({ accepted: true, prompt: acceptedOrcaPrompt }), exitCode: 0 };
      const restarted = service();
      t.after(() => restarted.stop());
      assert.equal((await restarted.flushMailbox(mailboxId, { force: true })).woke, retryable, name);
      assert.equal(terminalSends(state.calls).length, retryable ? 2 : 1, name);
      await restarted.stop();
    }
  });

  test(`Orca ${delivery} wake leaves a consumer-confirmed lease alone when turn observation times out`, async t => {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    t.after(() => store.close());
    const mailboxId = delivery === 'redrive' ? 'stream:receipt' : 'task:receipt';
    const { runner: inventory, state } = fakeOrcaWorkspace(root, [
      { handle: 'tab', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ' },
    ]);
    store.enqueue([alert('consumer-confirmed', { semantic: { type: 'message', threadId: 'first' } })], {
      mailboxId,
      wakeTarget: {
        driver: 'orca-terminal',
        ...(delivery === 'redrive' ? { rotateAfterWaves: 1 } : {}),
        driverConfig: { workspacePath: root, terminalHandle: 'tab', agent: 'antigravity' },
      },
    });
    let fencedAtSend: boolean | undefined;
    let claimedLease: string | null = null;
    const runner: CommandRunner = async request => {
      if (request.args[0] !== 'terminal' || request.args[1] !== 'send') return inventory(request);
      if (claimedLease !== null) return inventory(request);
      state.calls.push(request);
      fencedAtSend = store.getWakeTarget(mailboxId)?.deliveryInDoubt;
      claimedLease = store.check({ mailboxId }).deliveryId;
      return orcaTerminalSendReceipt({
        accepted: true, prompt: { ...acceptedOrcaPrompt, stages: ['input_accepted'] },
      });
    };
    if (delivery === 'spawned') {
      assert.deepEqual(await deliverSpawnedOrcaTerminalWakeup(store, runner, mailboxId), { terminalHandle: 'tab', sent: true });
    } else {
      const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
      try {
        const result = await service.flushMailbox(mailboxId, { force: true });
        assert.equal(result.reason, 'Wake delivery already confirmed by consumer');
        assert.equal(store.resolveThreadLocalMailbox('first'), 'terminal:tab');
        assert.ok(claimedLease);
        store.ack(claimedLease, mailboxId);
        store.enqueue([alert('next-wave')], { mailboxId });
        assert.equal((await service.flushMailbox(mailboxId, { force: true })).rotated, true);
        assert.equal(state.created, 1);
        const wave = createOrcaWaveExecutorPlugin({
          store, commandRunner: runner,
          resolveTopicBinding: () => ({ executor: 'orca-wave', mailboxId, workspacePath: root }),
        });
        await wave.execute([alert('thread-follow-up', { semantic: { type: 'message', threadId: 'first' } })], {} as ExecutionContext);
        assert.deepEqual(store.list({ mailboxId: 'terminal:tab' }).items.map(item => item.id), ['thread-follow-up']);
      } finally {
        await service.stop();
      }
    }
    const [attempt] = terminalSends(state.calls);
    assert.equal(attempt.args[attempt.args.indexOf('--wait-submit') + 1], '15');
    assert.equal(fencedAtSend, true);
    assert.ok(claimedLease);
    if (delivery === 'spawned') assert.equal(store.check({ mailboxId, peek: true }).deliveryId, claimedLease);
    const target = store.getWakeTarget(mailboxId)!;
    assert.equal(target.deliveryInDoubt, undefined);
    assert.equal(target.pendingWake, false);
    assert.equal(target.lastWakeError, undefined);
    assert.equal(target.attemptCount, 0);
    assert.equal(target.earliestWakeAt, 0);
  });

  for (const claimTiming of ['during send', 'after timeout'] as const) {
    test(`Orca ${delivery} wake reconciles a CLI claim ${claimTiming} with caller identity`, async t => {
      const root = directory(t);
      const runtime = delivery === 'redrive' && claimTiming === 'after timeout' ? await makeNode(t, root, 'receiver') : undefined;
      const stateDir = runtime?.stateDir ?? root;
      const store = runtime?.mailbox ?? new MailboxStore(join(stateDir, 'mailbox.json'));
      const forwardedCommands: string[] = [];
      if (runtime) {
        await runtime.wakeups.stop();
        await runtime.serveControl(async (argv, context) => {
          forwardedCommands.push(argv[1]);
          const stdout: string[] = [];
          const stderr: string[] = [];
          const code = await runDealerCli(argv, {
            runtime, signal: context.signal, stdout: line => stdout.push(line), stderr: line => stderr.push(line),
          });
          return { code, stdout, stderr };
        });
      } else {
        t.after(() => store.close());
      }
      const mailboxId = 'stream:receipt-caller';
      const { runner: inventory, state } = fakeOrcaWorkspace(root, [
        { handle: 'tab', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ' },
      ]);
      store.enqueue([alert('first-wave', { semantic: { type: 'message', threadId: 'first-wave' } })], {
        mailboxId,
        wakeTarget: { driver: 'orca-terminal', rotateAfterWaves: 3, driverConfig: { workspacePath: root, terminalHandle: 'tab', agent: 'antigravity' } },
      });
      let firstLease: string | undefined;
      const claim = async () => {
        const result = await receiptInboxCli(stateDir, root, 'tab', 'check', '--mailbox', mailboxId);
        assert.deepEqual(result.items.map((item: { id: string }) => item.id), ['first-wave']);
        firstLease = result.deliveryId;
      };
      const runner: CommandRunner = async request => {
        if (request.args[0] !== 'terminal' || request.args[1] !== 'send') return inventory(request);
        state.calls.push(request);
        if (terminalSends(state.calls).length > 1) return orcaTerminalSendReceipt({ accepted: true, prompt: acceptedOrcaPrompt });
        if (claimTiming === 'during send') await claim();
        return orcaTerminalSendReceipt({ accepted: true, prompt: { ...acceptedOrcaPrompt, stages: ['input_accepted'] } });
      };
      const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
      t.after(() => service.stop());
      if (delivery === 'spawned') {
        const attempted = deliverSpawnedOrcaTerminalWakeup(store, runner, mailboxId);
        if (claimTiming === 'after timeout') await assert.rejects(attempted, /input_accepted/);
        else assert.deepEqual(await attempted, { terminalHandle: 'tab', sent: true });
      } else {
        assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, false);
      }
      if (claimTiming === 'after timeout') {
        assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, true);
        await claim();
      }
      const checked = store.getWakeTarget(mailboxId)!;
      assert.equal(checked.driverConfig?.sessionId, 'tab-session');
      assert.equal(checked.driverConfig?.paneKey, 'tab:pane');
      assert.equal(checked.deliveryInDoubt, undefined);
      assert.equal(checked.attemptCount, 0);
      assert.equal(store.resolveThreadLocalMailbox('first-wave'), 'terminal:tab');
      const pinned = store.getWakeTarget('terminal:tab')!;
      assert.equal(pinned.driverConfig?.sessionId, 'tab-session');
      assert.equal(pinned.driverConfig?.paneKey, 'tab:pane');
      assert.ok(firstLease);
      const holdRedrive = service.claim(mailboxId);
      try {
        store.enqueue([alert('next-wave')], { mailboxId });
        const ack = await receiptInboxCli(stateDir, root, 'tab', 'ack', firstLease, '--mailbox', mailboxId);
        assert.deepEqual(ack.itemIds, ['first-wave']);
      } finally {
        holdRedrive.dispose();
      }
      if (runtime) assert.deepEqual(forwardedCommands, ['check', 'ack']);
      assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
      assert.equal(terminalSends(state.calls).length, 2);
      assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, undefined);
    });
  }

  for (const receiptState of ['destination enriched', 'both bindings enriched', 'consumer confirmed'] as const) {
    test(`Orca ${delivery} wake preserves destination identity on a delayed receipt with ${receiptState}`, async t => {
      const root = directory(t);
      const store = new MailboxStore(join(root, 'mailbox.json'));
      t.after(() => store.close());
      const mailboxId = 'stream:delayed-receipt';
      const sessionMailbox = 'terminal:tab';
      const { runner: inventory } = fakeOrcaWorkspace(root, [
        { handle: 'tab', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ' },
      ]);
      const frame = alert('delayed-frame', { semantic: { type: 'message', threadId: 'delayed-thread' } });
      store.enqueue([frame], {
        mailboxId,
        wakeTarget: { driver: 'orca-terminal', rotateAfterWaves: 2, driverConfig: { workspacePath: root, terminalHandle: 'tab', agent: 'antigravity' } },
      });
      let confirmedTarget: ReturnType<MailboxStore['getWakeTarget']>;
      let confirmedSession: ReturnType<MailboxStore['getWakeTarget']>;
      const runner: CommandRunner = async request => {
        if (request.args[0] !== 'terminal' || request.args[1] !== 'send') return inventory(request);
        const caller = { mailboxId: sessionMailbox, workspacePath: root, terminalHandle: 'tab', sessionId: 'new-session', paneKey: 'tab:pane' };
        if (receiptState !== 'destination enriched') reconcileCallerOrcaWakeTarget(store, mailboxId, caller);
        reconcileCallerOrcaWakeTarget(store, sessionMailbox, { ...caller, sessionId: 'destination-session' });
        if (receiptState === 'consumer confirmed') {
          assert.ok(store.check({ mailboxId }).deliveryId);
          assert.equal(store.resolveThreadLocalMailbox('delayed-thread'), sessionMailbox);
          confirmedTarget = store.getWakeTarget(mailboxId);
          confirmedSession = store.getWakeTarget(sessionMailbox);
        }
        return orcaTerminalSendReceipt({ accepted: true, prompt: acceptedOrcaPrompt });
      };
      const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
      t.after(() => service.stop());
      if (delivery === 'spawned') {
        const result = await deliverSpawnedOrcaTerminalWakeup(store, runner, mailboxId);
        if (receiptState !== 'consumer confirmed') assert.equal(result.sent, true);
      } else {
        const result = await service.flushMailbox(mailboxId, { force: true });
        if (receiptState !== 'consumer confirmed') assert.equal(result.woke, true, result.reason);
      }
      const target = store.getWakeTarget(mailboxId);
      const session = store.getWakeTarget(sessionMailbox);
      assert.equal(target?.deliveryInDoubt, undefined);
      assert.equal(store.resolveThreadLocalMailbox('delayed-thread'), sessionMailbox);
      assert.equal(session?.driverConfig?.sessionId, 'destination-session');
      assert.equal(session?.driverConfig?.paneKey, 'tab:pane');
      if (receiptState === 'consumer confirmed') {
        assert.deepEqual(target, confirmedTarget);
        assert.deepEqual(session, confirmedSession);
      }
    });
  }
}

test('a real Orca caller switch leaves the previous delivery fenced and cannot confirm the new binding', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  t.after(() => store.close());
  const workspacePath = join(root, 'worker');
  const mailboxId = 'worktree:worker';
  store.enqueue([alert('previous-binding')], {
    mailboxId,
    wakeTarget: { driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'old-tab', sessionId: 'old-session' } },
  });
  const previous = store.getWakeTarget(mailboxId)!;
  store.beginWakeDelivery(mailboxId, previous.bindingRevision, { deliveredSequence: maxPreviewSequence(store.check({ mailboxId, peek: true })) });
  const check = await receiptInboxCli(root, workspacePath, 'new-tab', 'check');
  await receiptInboxCli(root, workspacePath, 'new-tab', 'ack', check.deliveryId);
  const switched = store.getWakeTarget(mailboxId)!;
  assert.equal(switched.driverConfig?.terminalHandle, 'new-tab');
  assert.equal(switched.deliveryInDoubt, true);
  assert.equal(switched.pendingDelivery?.bindingRevision, previous.bindingRevision);
  assert.notEqual(switched.bindingRevision, previous.bindingRevision);

  store.clearWakeFence({ mailboxId });
  store.enqueue([alert('new-binding')], { mailboxId });
  const started = store.beginWakeDelivery(mailboxId, switched.bindingRevision, { deliveredSequence: maxPreviewSequence(store.check({ mailboxId, peek: true })) });
  assert.ok(started);
  assert.equal(store.completeWakeDelivery(mailboxId, 0, {}, undefined, previous.bindingRevision).superseded, true);
  assert.deepEqual(store.getWakeTarget(mailboxId), started);
});

test('rotating inbound delivery preserves terminal thread affinity across call order', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  store.upsertWakeTarget('stream:inbox', {
    driver: 'orca-terminal',
    rotateAfterWaves: 1,
    coalesceMs: 0,
    driverConfig: { terminalHandle: 'term-1' },
  });
  const inbound = alert('thread-a', { semantic: { type: 'message', threadId: 'thread-a', replyMailbox: 'default' } });
  store.enqueue([inbound], { mailboxId: 'stream:inbox' });
  store.completeWakeDelivery('stream:inbox', 0, { driverConfig: { terminalHandle: 'term-1' } });
  store.recordInboundEnvelope(inbound, pinOrcaTerminalSessionMailbox(store, 'stream:inbox', 'term-1'));
  assert.equal(store.resolveThreadLocalMailbox('thread-a'), 'terminal:term-1');
  assert.equal(store.getWakeTarget('terminal:term-1')?.rotateAfterWaves, undefined);
});

test('pinning a rotating session preserves existing terminal wake fences', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  store.upsertWakeTarget('stream:inbox', { driver: 'orca-terminal', rotateAfterWaves: 1, driverConfig: { terminalHandle: 'term-1' } });
  store.upsertWakeTarget('terminal:term-1', { driver: 'orca-terminal', pendingWake: true, driverConfig: { terminalHandle: 'term-1' } });
  const notifications: string[] = [];
  const subscription = store.onWakeTarget(mailbox => notifications.push(mailbox));
  t.after(() => subscription.dispose());
  assert.equal(pinOrcaTerminalSessionMailbox(store, 'stream:inbox', 'term-1'), 'terminal:term-1');
  const target = store.getWakeTarget('terminal:term-1');
  assert.equal(target?.pendingWake, true);
  assert.ok(notifications.includes('terminal:term-1'));
  store.parkWakeDelivery('stream:inbox', 'unknown stream send');
  store.parkWakeDelivery('terminal:term-1', 'unknown terminal send');
  assert.equal(pinOrcaTerminalSessionMailbox(store, 'stream:inbox', 'term-1'), 'terminal:term-1');
  assert.equal(store.getWakeTarget('terminal:term-1')?.deliveryInDoubt, true);
  assert.equal(store.getWakeTarget('terminal:term-1')?.lastWakeError, 'unknown terminal send');
  assert.equal(pinOrcaTerminalSessionMailbox(store, 'stream:inbox', 'term-2'), 'terminal:term-2');
  assert.equal(store.getWakeTarget('terminal:term-2')?.deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('terminal:term-2')?.lastWakeError, undefined);
});

test('durable spawn survives the account gate and redrives into one dedicated agent tab', async t => {
  // A created worktree is already an external effect: terminal launch failure must settle CAS
  // against a durable task, and recovery must never bootstrap agy inside Terminal 1.
  const root = directory(t);
  const workspacePath = join(root, 'child');
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const watermarksPath = join(root, 'dedup.json');
  const { runner: inventory, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'bare-shell', connected: true, writable: true, preview: 'user@host %' },
  ]);
  let accountReady = false;
  let launches = 0;
  const accountError = 'The native Antigravity account changed. Select the account again in Accounts before launching agy.';
  const runner: CommandRunner = async request => {
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      state.calls.push(request);
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: workspacePath } } }) };
    }
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      launches += 1;
      assert.equal(store.list({ mailboxId: 'task:account-gate' }).queuedCount, 1);
      assert.equal(request.args[request.args.indexOf('--agent') + 1], 'antigravity');
      assert.equal(request.args[request.args.indexOf('--surface') + 1], 'terminal');
      if (!accountReady) {
        state.calls.push(request);
        return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: { code: 'runtime_error', message: accountError } }) };
      }
    }
    return inventory(request);
  };
  const kernel = new Kernel();
  kernel.ctx.provide('node', { getSelfCard: () => ({ nodeId: 'receiver' }) } as NodeService);
  await kernel.use(createDispatcherPlugin());
  t.after(() => kernel.stop());
  const dispatcher = kernel.ctx.services.dispatcher;
  dispatcher.registerPolicy(createDedupCasPolicyPlugin({ watermarksPath }));
  dispatcher.registerExecutor(createOrcaSpawnExecutorPlugin({
    store, commandRunner: runner, cwd: root, interactive: true, noParent: true,
  }), {});
  const message = alert('account-gate', {
    idempotencyKey: 'feedback:account', payload: { revision: 2, workspaceComment: 'Investigate account feedback' },
  });
  assert.equal((await dispatcher.dispatch(message)).stage, 'dispatched');
  assert.ok(Object.values(JSON.parse(readFileSync(watermarksPath, 'utf8'))).some((entry: any) => entry.status === 'settled'));
  const duplicate = await dispatcher.dispatch({ ...message, id: 'next-poll' });
  assert.equal(duplicate.detail, DEDUP_CAS_DUPLICATE_DETAIL);
  const initial = store.getWakeTarget('task:account-gate')!;
  assert.equal(initial.pendingWake, true);
  assert.equal(initial.attemptCount, 1);
  assert.equal(initial.deliveryInDoubt, undefined);
  assert.match(initial.lastWakeError!, /native Antigravity account changed/);
  assert.ok(state.calls.some(call => call.args[0] === 'worktree' && call.args[1] === 'set'));
  assert.equal(terminalSends(state.calls).length, 0);

  // Reload the durable owner to prove recovery does not depend on the executor's memory.
  const recovered = new MailboxStore(store.path);
  const service = new WakeupRedriveService({
    store: recovered,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  assert.equal((await service.flushMailbox('task:account-gate', { force: true })).woke, false);
  assert.equal(recovered.getWakeTarget('task:account-gate')!.attemptCount, 2);
  assert.equal(recovered.getWakeTarget('task:account-gate')!.deliveryInDoubt, undefined);
  accountReady = true;
  assert.equal((await service.flushMailbox('task:account-gate', { force: true })).woke, true);
  assert.equal(recovered.getWakeTarget('task:account-gate')!.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(state.created, 1);
  assert.equal(launches, 3, 'two failed launches and one native launch followed by verified terminal send');
  assert.equal(sendsTo(state.calls, 'bare-shell').length, 0);
  const sends = sendsTo(state.calls, 'term-new-1');
  assert.equal(sends.length, 1);
  assert.match(textOf(sends[0]), /Dealer Task dispatched to mailbox task:account-gate/);
  assert.equal(recovered.getWakeTarget('task:account-gate')!.pendingWake, false);
  assert.ok(state.calls.filter(call => call.args[0] === 'worktree' && call.args[1] === 'set').length >= 2);
});

test('a named Orca spawn mailbox recovers its own terminal after restart', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'child');
  const mailboxId = 'named-spawn';
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const { runner: inventory, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'shell', connected: true, writable: true, preview: 'user@host %' },
    { handle: 'sibling-agent', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  let failInitialLaunch = true;
  const runner: CommandRunner = async request => {
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      state.calls.push(request);
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: workspacePath } } }) };
    }
    if (request.args[0] === 'agent' && request.args[1] === 'launch' && failInitialLaunch) {
      failInitialLaunch = false;
      state.calls.push(request);
      return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: { code: 'runtime_error', message: 'account gate' } }) };
    }
    return inventory(request);
  };
  const plugin = createOrcaSpawnExecutorPlugin({
    store, commandRunner: runner, cwd: root, noParent: true,
    resolveTopicBinding: () => ({ mailboxId, mode: 'spawn' }),
  });
  const receipt = await plugin.execute([alert('named-spawn')], { networkId: 'team', nodeId: 'receiver', traceId: 'spawn' }, {});
  assert.equal(receipt.mailboxId, mailboxId);
  assert.equal(receipt.woke, false);
  assert.equal(state.created, 0);
  assert.equal(terminalSends(state.calls).length, 0);

  const recovered = new MailboxStore(store.path);
  const wakeup = new WakeupRedriveService({ store: recovered, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => wakeup.stop());
  assert.equal((await wakeup.flushMailbox(mailboxId, { force: true })).woke, true);
  assert.equal(state.calls.filter(call => call.args[0] === 'worktree' && call.args[1] === 'create').length, 1);
  assert.equal(state.created, 1);
  assert.equal(terminalSends(state.calls).length, 1);
  assert.match(textOf(sendsTo(state.calls, 'term-new-1')[0]), /dealer inbox check --mailbox named-spawn --json/);
  assert.equal(recovered.getWakeTarget(mailboxId)?.driverConfig?.dedicatedSpawn, true);
});

test('spawn keeps durable custody through launch, comment and pointer failures', async t => {
  // Preparation failures remain retryable; an attempted launch with unknown outcome remains fenced.
  // Neither may turn the already-committed task into a failed dispatcher/CAS handoff.
  const root = directory(t);
  for (const failure of ['non-start', 'throw', 'rejected', 'rejected-exit1', 'thrown-rejection', 'signal-rejection', 'malformed', 'no-handle', 'comment', 'send']) {
    const store = new MailboxStore(join(root, `${failure}.json`));
    const calls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      calls.push(request);
      const operation = request.args.slice(0, 2).join(' ');
      if (operation === 'worktree create') return { stdout: JSON.stringify({ ok: true, result: { path: join(root, failure) } }) };
      if (operation === 'agent launch') {
        assert.equal(request.args.includes('--prompt'), false);
        assert.equal(new MailboxStore(store.path).getWakeTarget(`task:${failure}`)!.deliveryInDoubt, true,
          'launch uncertainty is durable before the command starts');
        if (failure === 'non-start') throw new CommandNotStartedError('ENOENT');
        if (failure === 'throw') throw new Error('connection lost');
        if (failure === 'rejected-exit1') return { stdout: '{"ok":false}', exitCode: 1 };
        if (failure === 'thrown-rejection' || failure === 'signal-rejection') {
          throw Object.assign(new Error('Orca refused or was interrupted'), { stdout: '{"ok":false}', exitCode: failure === 'signal-rejection' ? null : 1 });
        }
        if (failure === 'malformed') return { stdout: 'broken JSON' };
        if (failure === 'rejected') return { stdout: '{"ok":false}' };
        if (failure === 'no-handle') return { stdout: '{"ok":true,"result":{"outcome":{"kind":"terminal"}}}' };
        return {
          stdout: JSON.stringify({
            ok: true,
            result: {
              outcome: { kind: 'terminal', handle: 'task-tab' },
            },
          }),
        };
      }
      if (operation === 'worktree set' && failure === 'comment') throw new Error('comment unavailable');
      if (operation === 'terminal send' && failure === 'send') throw new Error('send outcome unknown');
      if (operation === 'worktree ps') return { stdout: JSON.stringify({ ok: true, result: { worktrees: [{ path: join(root, failure), worktreeId: failure, unverifiableTerminalCount: 0, agents: [{ state: 'done' }] }] } }) };
      if (operation === 'terminal list') return { stdout: JSON.stringify({ ok: true, result: { terminals: [{ handle: 'task-tab', connected: true, writable: true, preview: '>', agentIdentity: 'antigravity' }] } }) };
      return { stdout: '{"ok":true}' };
    };
    const receipt = await createOrcaSpawnExecutorPlugin({ store, commandRunner: runner, cwd: root, interactive: true })
      .execute([alert(failure, { payload: { workspaceComment: 'Task summary' } })], {} as ExecutionContext);
    const target = store.getWakeTarget(`task:${failure}`)!;
    assert.equal(store.list({ mailboxId: `task:${failure}` }).queuedCount, 1);
    if (failure === 'comment') {
      assert.equal(receipt.woke, true);
      assert.match(String(receipt.warning), /comment unavailable/);
      assert.equal(target.pendingWake, false);
    } else {
      assert.equal(receipt.woke, false);
      const retryable = ['non-start', 'rejected', 'rejected-exit1', 'thrown-rejection'].includes(failure);
      assert.equal(target.pendingWake, retryable, failure);
      assert.ok(receipt.reason);
      if (retryable) {
        assert.equal(target.deliveryInDoubt, undefined);
        assert.equal(target.attemptCount, 1);
        assert.equal(terminalSends(calls).length, 0);
      } else {
        assert.equal(target.deliveryInDoubt, true, 'unknown launch/pointer effects must never be automatically replayed');
        const before = calls.length;
        const service = new WakeupRedriveService({
          store: new MailboxStore(store.path),
          drivers: createTestWakeupDrivers({ commandRunner: runner }),
        });
        t.after(() => service.stop());
        await service.flushMailbox(`task:${failure}`, { force: true });
        assert.equal(calls.length, before, 'restart and forced redrive preserve the launch fence');
      }
    }
  }
});

test('task tab disappearing after idle proof is replaced without borrowing another terminal', async t => {
  // The dedicated-task policy must survive the final resolution race, not just initial planning.
  const root = directory(t);
  const workspacePath = join(root, 'workspace');
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const { runner: inventory, state } = fakeOrcaWorkspace(workspacePath, [
    { handle: 'task-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
    { handle: 'bare-shell', connected: true, writable: true, preview: 'user@host %' },
    { handle: 'other-agent', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
  ]);
  let lists = 0;
  const runner: CommandRunner = async request => {
    if (request.args[0] === 'terminal' && request.args[1] === 'list') {
      lists++;
      // First inventory plans reuse; second proves the target idle; third is deliver's final check.
      if (lists === 3) state.terminals = state.terminals.filter(row => row.handle !== 'task-old');
    }
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      assert.equal(new MailboxStore(store.path).getWakeTarget('task:race')!.deliveryInDoubt, true);
      assert.equal(request.args.includes('--prompt'), false);
    }
    if (request.args[1] === 'wait' && request.args.includes('task-old')) return { stdout: '{"ok":true}' };
    return inventory(request);
  };
  store.enqueue([alert('race')], {
    mailboxId: 'task:race',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { workspacePath, terminalHandle: 'task-old', agent: 'antigravity' },
    },
  });
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  const delivered = await service.flushMailbox('task:race', { force: true });
  assert.equal(delivered.woke, true, delivered.reason);
  assert.equal(state.created, 1);
  assert.equal(store.getWakeTarget('task:race')!.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(sendsTo(state.calls, 'bare-shell').length, 0);
  assert.equal(sendsTo(state.calls, 'other-agent').length, 0);
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
});

test('Orca launch classification preserves structured refusal from a real nonzero subprocess', async () => {
  // runCommand rejects nonzero exits: stdout must survive that boundary for explicit refusal.
  const refusalRunner: CommandRunner = request => runCommand({
    ...request, command: process.execPath, cwd: undefined,
    args: ['-e', 'console.log(JSON.stringify({ok:false})); console.error("account gate"); process.exit(1)'],
  });
  await assert.rejects(spawnOrcaWorkspaceTerminal(refusalRunner, 'orca', '/unused'),
    error => error instanceof OrcaTerminalLaunchRejectedError && /account gate/.test(error.message));
  await assert.rejects(runCommand({ command: '/definitely-missing-dealer-test', args: [] }),
    error => error instanceof CommandNotStartedError && !('beforeExternalEffect' in error));
});

test('launch crash and handle persistence failure stay fenced across restart', async t => {
  // An absent handle after launch is not evidence that no tab was created.
  const root = directory(t);
  for (const failure of ['crash', 'persist']) {
    const store = new MailboxStore(join(root, `${failure}.json`));
    const mailboxId = `task:${failure}`;
    store.enqueue([alert(failure)], {
      mailboxId,
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath: root } },
    });
    if (failure === 'crash') {
      store.beginWakeDelivery(mailboxId); // Simulate a process exit during terminal creation.
    } else {
      t.mock.method(store, 'commitWakeLaunch', () => { throw new Error('handle persistence failed'); });
      await assert.rejects(launchFencedOrcaWorkspaceTerminal(store, async () => ({
        stdout: '{"ok":true,"result":{"outcome":{"kind":"terminal","handle":"created-before-disk-error"}}}',
      }), mailboxId, { command: 'orca', workspacePath: root }), /persistence failed/);
    }
    const restarted = new MailboxStore(store.path);
    assert.equal(restarted.getWakeTarget(mailboxId)!.deliveryInDoubt, true);
    assert.equal(restarted.getWakeTarget(mailboxId)!.pendingWake, false);
    let calls = 0;
    const service = new WakeupRedriveService({
      store: restarted,
      drivers: createTestWakeupDrivers({
        commandRunner: async () => {
          calls++;
          throw new Error('Must not retry an unknown launch');
        },
      }),
    });
    t.after(() => service.stop());
    await service.flushMailbox(mailboxId, { force: true });
    assert.equal(calls, 0);
  }
});

test('redrive fences both dedicated tab creation and non-task shell bootstrap once', async t => {
  // Shared launch settlement distinguishes non-start from unknown effects without double backoff.
  const root = directory(t);
  for (const task of [false, true]) {
    for (const nonStart of [false, true]) {
      const mailboxId = `${task ? 'task' : 'stream'}:launch-${nonStart}`;
      const store = new MailboxStore(join(root, `${task}-${nonStart}.json`));
      const { runner: inventory, state } = fakeOrcaWorkspace(root, [
        { handle: 'shell', connected: true, writable: true, preview: 'user@host %' },
      ]);
      const runner: CommandRunner = async request => {
        if ((request.args[0] === 'agent' && request.args[1] === 'launch') ||
            (request.args[0] === 'terminal' && ['create', 'send'].includes(request.args[1]))) {
          state.calls.push(request);
          assert.equal(new MailboxStore(store.path).getWakeTarget(mailboxId)!.deliveryInDoubt, true);
          throw nonStart ? new CommandNotStartedError('ENOENT') : new Error('connection lost during launch');
        }
        return inventory(request);
      };
      store.enqueue([alert(mailboxId)], {
        mailboxId,
        wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath: root } },
      });
      const service = new WakeupRedriveService({
        store,
        drivers: createTestWakeupDrivers({ commandRunner: runner, idleCheck: async () => ({ idle: true }) }),
      });
      t.after(() => service.stop());
      assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, false);
      const target = store.getWakeTarget(mailboxId)!;
      assert.equal(target.pendingWake, nonStart);
      assert.equal(target.deliveryInDoubt, nonStart ? undefined : true);
      assert.equal(target.attemptCount, 1, 'the shared helper settles once, including parked outcomes');
      assert.equal(
        state.calls.filter(call => task
          ? (call.args[0] === 'agent' && call.args[1] === 'launch')
          : (call.args[0] === 'terminal' && call.args[1] === 'send')).length,
        1,
      );
    }
  }
});

for (const preview of [
  '> human draft',
  '• ,1（主推）：原始建议\n> 原始建议',
  '下一步建议\n• 原始建议\n> 用户改写的草稿',
  '• ,1（主推）：原始建议\n> 原始建议\n第二行草稿',
  '> unsent draft\n────────\nstatus bar',
]) {
  test(`composer drafts block both workspace and terminal-only wakes: ${JSON.stringify(preview)}`, async t => {
    assert.equal(isOrcaComposerEmpty(preview), false);
    for (const scoped of [false, true]) {
      const root = directory(t);
      const store = new MailboxStore(join(root, 'mailbox.json'));
      const fake = fakeOrcaWorkspace(root, [{ handle: 'draft', connected: true, writable: true, agentIdentity: 'codex', preview }]);
      const runner: CommandRunner = async request => request.args[1] === 'show'
        ? { stdout: JSON.stringify({ ok: true, result: { terminal: fake.state.terminals[0] } }) }
        : fake.runner(request);
      const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }), flushIntervalMs: 100_000 });
      t.after(() => service.stop());
      store.enqueue([alert(`draft-${scoped}`)], { mailboxId: 'terminal:draft', wakeTarget: {
        driver: 'orca-terminal', driverConfig: { terminalHandle: 'draft', ...(scoped ? { workspacePath: root } : {}) },
      } });
      const result = await service.flushMailbox('terminal:draft', { force: true });
      assert.equal(result.woke, false);
      assert.equal(store.getWakeTarget('terminal:draft')?.pendingWake, true);
      assert.equal(terminalSends(fake.state.calls).length, 0);
      fake.state.terminals[0].preview = '>\n────────\nstatus bar';
      assert.equal((await service.flushMailbox('terminal:draft', { force: true })).woke, true);
      assert.equal(terminalSends(fake.state.calls).length, 1);
      assert.equal(store.getWakeTarget('terminal:draft')?.pendingWake, false);
    }
  });
}

test('terminal session inference enriches workspace and terminal probes fail closed', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const calls: CommandRequest[] = [];
  let terminal = { connected: true, writable: true, preview: '>', worktreePath: root };
  let failedShow = false;
  const runner: CommandRunner = async request => {
    calls.push(request);
    if (request.args[1] === 'show') {
      if (failedShow) throw new Error('show unavailable');
      return { stdout: JSON.stringify({ ok: true, result: { terminal } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  assert.equal((await service.resolveSessionWakeTarget('terminal:target'))?.driverConfig?.workspacePath, root);
  store.enqueue([alert('disconnected')], { mailboxId: 'terminal:target', wakeTarget: {
    driver: 'orca-terminal', driverConfig: { terminalHandle: 'target' },
  } });
  for (const condition of ['disconnected', 'unwritable', 'show-failed']) {
    terminal = { ...terminal, connected: condition !== 'disconnected', writable: condition !== 'unwritable' };
    failedShow = condition === 'show-failed';
    assert.equal((await service.flushMailbox('terminal:target', { force: true })).woke, false);
    assert.equal(store.getWakeTarget('terminal:target')?.pendingWake, true);
  }
  assert.equal(terminalSends(calls).length, 0);
});

function sessionBinding(target) { return target?.driverConfig ?? {}; }

function orcaSessionRecoveryFixture(t: TestContext, mailboxId = 'worktree:recover') {
  const workspacePath = directory(t);
  const store = new MailboxStore(join(workspacePath, 'mailbox.json'));
  const terminal: FakeTerminalRow = { ...probeTerminal, preview: '> ' };
  const driverConfig = {
    workspacePath, agent: 'antigravity', sessionId: 'original-session',
    terminalHandle: terminal.handle, paneKey: 'wave:root',
  };
  store.upsertWakeTarget(mailboxId, { driver: 'orca-terminal', coalesceMs: 0, driverConfig });
  return { workspacePath, store, mailboxId, terminal, driverConfig, ...fakeOrcaWorkspace(workspacePath) };
}

test('a claimed Orca terminal still guards its bound conversation until an independent wave rotates', async t => {
  const { store, mailboxId, terminal, driverConfig, runner, state } = orcaSessionRecoveryFixture(t, 'stream:recover');
  state.terminals = [terminal];
  store.upsertWakeTarget('stream:sibling', { driver: 'orca-terminal', driverConfig });
  const { service } = startSlotProbeService(t, store, runner);
  assert.deepEqual(await service.probeSlot(mailboxId), { busy: true, ready: false, reason: 'Bound terminal is still live' });
  store.enqueue([alert('shared-conversation')], { mailboxId });

  const blocked = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(blocked.woke, false);
  assert.equal(blocked.reason, 'Bound terminal is still live');
  assert.equal(state.created, 0);
  assert.equal(terminalSends(state.calls).length, 0);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, terminal.handle);

  store.upsertWakeTarget(mailboxId, { rotateAfterWaves: 1, completedWaves: 1 });
  const rotated = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(state.created, 1);
  const launched = agentLaunches(state.calls)[0]!;
  assert.equal(launched.args[launched.args.indexOf('--agent') + 1], 'antigravity');
  assert.equal(launched.args[launched.args.indexOf('--surface') + 1], 'terminal');
  assert.equal(launched.args.includes('--prompt'), false);
  assert.equal(sendsTo(state.calls, terminal.handle).length, 0);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
  assert.ok(state.terminals.some(row => row.handle === terminal.handle));
});

test('a restored pane does not rebind while its claimed Orca terminal reappears', async t => {
  const { store, mailboxId, terminal, driverConfig, runner, state } = orcaSessionRecoveryFixture(t, 'stream:recover');
  const restored = { ...terminal, handle: 'term-restored', tabId: 'restored', recordedPaneKey: driverConfig.paneKey };
  state.terminals = [restored];
  store.upsertWakeTarget('stream:sibling', { driver: 'orca-terminal', driverConfig });
  let reattach = true;
  const { service } = startSlotProbeService(t, store, async request => {
    const result = await runner(request);
    if (reattach && request.args[0] === 'terminal' && request.args[1] === 'wait' && request.args.includes(restored.handle)) {
      state.terminals = [terminal, restored];
    }
    return result;
  });
  store.enqueue([alert('claimed-tab-reattached')], { mailboxId });

  const blocked = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(blocked.woke, false);
  assert.equal(blocked.reason, 'Bound terminal is still live');
  assert.equal(state.created, 0);
  assert.equal(terminalSends(state.calls).length, 0);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, terminal.handle);

  reattach = false;
  state.terminals = [restored];
  const recovered = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(recovered.woke, true, recovered.reason);
  assert.equal(state.created, 0);
  assert.equal(sendsTo(state.calls, restored.handle).length, 1);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, restored.handle);
});

test('a pane-only Orca binding opens its own tab when a sibling owns that pane', async t => {
  const { store, mailboxId, terminal, driverConfig, runner, state } = orcaSessionRecoveryFixture(t, 'stream:recover');
  const unrelated = { ...terminal, handle: 'term-unrelated', tabId: 'unrelated' };
  state.terminals = [terminal, unrelated];
  store.upsertWakeTarget(mailboxId, { driverConfig: { ...driverConfig, terminalHandle: undefined, sessionId: undefined } });
  store.upsertWakeTarget('stream:sibling', { driver: 'orca-terminal', driverConfig });
  const { service } = startSlotProbeService(t, store, runner);
  store.enqueue([alert('claimed-pane-only')], { mailboxId });

  const delivered = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(delivered.woke, true, delivered.reason);
  assert.equal(state.created, 1);
  assert.equal(sendsTo(state.calls, terminal.handle).length, 0);
  assert.equal(sendsTo(state.calls, unrelated.handle).length, 0);
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, 'term-new-1');
});

for (const [name, availability] of [
  ['disconnected', { connected: false }],
  ['read-only', { writable: false }],
] as const) {
  test(`a ${name} bound Orca tab defers wakeup until the original tab is usable`, async t => {
    const { store, mailboxId, terminal, runner, state } = orcaSessionRecoveryFixture(t);
    state.terminals = [{ ...terminal, ...availability }];
    const { service } = startSlotProbeService(t, store, runner);
    const reason = 'Terminal is disconnected or not writable';
    assert.deepEqual(await service.probeSlot(mailboxId), { busy: true, ready: false, reason });
    store.enqueue([alert(name)], { mailboxId });
    const blocked = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(blocked.woke, false);
    assert.equal(blocked.reason, reason);
    assert.equal(state.created, 0);
    assert.equal(terminalSends(state.calls).length, 0);
    assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, true);

    state.terminals = [terminal];
    const resumed = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(resumed.woke, true, resumed.reason);
    assert.equal(state.created, 0);
    assert.equal(sendsTo(state.calls, terminal.handle).length, 1);
  });
}

test('a handle-only Orca binding defers if its tab becomes unusable during terminal selection', async t => {
  const { store, mailboxId, terminal, driverConfig, runner, state } = orcaSessionRecoveryFixture(t);
  store.upsertWakeTarget(mailboxId, { driverConfig: { ...driverConfig, sessionId: undefined, paneKey: undefined } });
  const sibling = { ...terminal, handle: 'sibling', tabId: 'sibling' };
  state.terminals = [terminal, sibling];
  const { service } = startSlotProbeService(t, store, async request => {
    const result = await runner(request);
    if (request.args[0] === 'terminal' && request.args[1] === 'wait' && request.args.includes(terminal.handle)) {
      state.terminals = [{ ...terminal, writable: false }, sibling];
    }
    return result;
  });
  store.enqueue([alert('bound-tab-became-read-only')], { mailboxId });
  const blocked = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(blocked.woke, false);
  assert.equal(blocked.reason, 'Terminal is disconnected or not writable');
  assert.equal(state.created, 0);
  assert.equal(terminalSends(state.calls).length, 0);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, terminal.handle);
});

for (const { name, pendingTopology, reason, sessionOnly } of [
  { name: 'unverifiable terminal count', pendingTopology: { unverifiableTerminalCount: 1 },
    reason: 'Workspace has unverifiable terminals before session recovery' },
  { name: 'unsettled terminal verdict', pendingTopology: { terminalVerdict: 'unverifiable' },
    reason: 'Workspace terminal verdict is not settled' },
  { name: 'live terminal count', pendingTopology: { liveTerminalCount: 1 },
    reason: 'Workspace terminals are still reattaching' },
  { name: 'bound pane', pendingTopology: { agents: [{ state: 'done', paneKey: 'wave:root', hasLivePty: true }] },
    reason: 'Bound terminal agent is still active or reattaching' },
  { name: 'bound address', pendingTopology: { agents: [{ state: 'working', paneKey: 'old:leaf', address: 'term-wave', hasLivePty: true }] },
    reason: 'Bound terminal agent is still active or reattaching' },
  { name: 'unmounted agent PTY', pendingTopology: { agents: [{ state: 'done', hasLivePty: true }] },
    reason: 'Workspace terminals are still reattaching' },
  { name: 'session-only binding with an unsettled terminal verdict', sessionOnly: true,
    pendingTopology: { terminalVerdict: 'unverifiable' }, reason: 'Workspace terminal verdict is not settled' },
]) {
  test(`Orca session recovery waits for ${name}`, async t => {
    const { store, mailboxId, terminal, runner, state, driverConfig } = orcaSessionRecoveryFixture(t);
    if (sessionOnly) {
      store.upsertWakeTarget(mailboxId, { driverConfig: { ...driverConfig, terminalHandle: undefined, paneKey: undefined } });
    }
    const { service } = startSlotProbeService(t, store, runner);
    Object.assign(state, pendingTopology);
    assert.deepEqual(await service.probeSlot(mailboxId), { busy: true, ready: false, reason });
    store.enqueue([alert(name)], { mailboxId });
    const blocked = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(blocked.woke, false);
    assert.equal(blocked.reason, reason);
    assert.equal(state.created, 0);
    assert.equal(terminalSends(state.calls).length, 0);
    assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, true);

    Object.assign(state, { unverifiableTerminalCount: 0, agents: undefined });
    state.terminalVerdict = sessionOnly ? 'none' : 'live';
    state.liveTerminalCount = sessionOnly ? 0 : 1;
    state.terminals = sessionOnly ? [] : [terminal];
    const resumed = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(resumed.woke, true, resumed.reason);
    if (sessionOnly) {
      assert.equal(state.created, 1);
      assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
      assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.sessionId, driverConfig.sessionId);
    } else {
      assert.equal(state.created, 0);
      assert.equal(sendsTo(state.calls, terminal.handle).length, 1);
    }
  });
}

for (const key of ['pane', 'handle'] as const) {
  test(`Orca session recovery ignores stale activity on a matching ${key} without a live PTY`, async t => {
    const { store, mailboxId, terminal, runner, state, driverConfig } = orcaSessionRecoveryFixture(t);
    const staleAgent = key === 'pane'
      ? { state: 'working', paneKey: driverConfig.paneKey }
      : { state: 'working', paneKey: 'old:leaf', address: terminal.handle };
    if (key === 'handle') {
      store.upsertWakeTarget(mailboxId, { driverConfig: { ...driverConfig, paneKey: undefined } });
    }
    state.terminalVerdict = 'none';
    state.liveTerminalCount = 0;
    state.agents = [staleAgent];
    const { service } = startSlotProbeService(t, store, runner);
    assert.deepEqual(await service.probeSlot(mailboxId), { busy: false, ready: true });

    state.agents.push({ state: 'working' });
    store.enqueue([alert('stale-bound-agent')], { mailboxId });
    const blocked = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(blocked.woke, false);
    assert.equal(state.created, 0);

    state.agents = [staleAgent];
    const resumed = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(resumed.woke, true, resumed.reason);
    assert.equal(state.created, 1);
    assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
    assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.sessionId, driverConfig.sessionId);
  });
}

for (const [connected, reason] of [
  [false, 'Terminal is disconnected or not writable'],
  [true, 'Bound terminal is still live'],
] as const) {
  test(`Orca session recovery defers when a ${connected ? 'live' : 'disconnected'} bound terminal row returns during the workspace census`, async t => {
    const { store, mailboxId, terminal, runner, state } = orcaSessionRecoveryFixture(t);
    const { service } = startSlotProbeService(t, store, async request => {
      const result = await runner(request);
      if (request.args[0] === 'worktree' && request.args[1] === 'ps') {
        state.terminals = [{ ...terminal, handle: 'reattached-handle', connected }];
      }
      return result;
    });
    store.enqueue([alert('bound-pane-reattaching')], { mailboxId });
    const blocked = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(blocked.woke, false);
    assert.equal(blocked.reason, reason);
    assert.equal(state.created, 0);
    assert.equal(terminalSends(state.calls).length, 0);
  });
}

test('Orca session recovery ignores a vanished tab’s stale blocked question after its PTY is gone', async t => {
  const { store, mailboxId, terminal, runner, state, driverConfig } = orcaSessionRecoveryFixture(t);
  const boundAgent: FakeOrcaAgent = {
    state: 'done', paneKey: driverConfig.paneKey, hasLivePty: true,
    programStatus: { state: 'blocked', kind: 'question' },
  };
  state.agents = [boundAgent];
  const { service } = startSlotProbeService(t, store, runner);
  store.enqueue([alert('recover-stale-question')], { mailboxId });
  const blocked = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(blocked.woke, false);
  assert.equal(blocked.reason, 'Bound terminal agent is still active or reattaching');
  assert.equal(state.created, 0);
  assert.equal(terminalSends(state.calls).length, 0);

  boundAgent.hasLivePty = false;
  const resumed = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(resumed.woke, true, resumed.reason);
  assert.equal(state.created, 1);
  assert.equal(sendsTo(state.calls, terminal.handle).length, 0);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.sessionId, driverConfig.sessionId);
});

test('Orca session recovery defers if the original tab reattaches during descendant inspection', async t => {
  const { workspacePath, store, mailboxId, terminal, runner, state } = orcaSessionRecoveryFixture(t);
  const childPath = join(workspacePath, 'child');
  state.children = [{ path: childPath, worktreeId: 'child', unverifiableTerminalCount: 0, agents: [] }];
  const { service } = startSlotProbeService(t, store, async request => {
    const result = await runner(request);
    if (request.args[0] === 'terminal' && request.args[1] === 'list' &&
      (request.args.includes('id:child') || request.args.includes(`path:${childPath}`))) {
      state.terminals = [terminal];
    }
    return result;
  });
  store.enqueue([alert('reattaching')], { mailboxId });
  const blocked = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(blocked.woke, false);
  assert.equal(blocked.reason, 'Bound Orca terminal reappeared before replacement launch');
  assert.equal(state.created, 0);
  assert.equal(terminalSends(state.calls).length, 0);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, terminal.handle);

  const resumed = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(resumed.woke, true, resumed.reason);
  assert.equal(state.created, 0);
  assert.equal(sendsTo(state.calls, terminal.handle).length, 1);
});

test('Orca wave rotation opens a fresh conversation when the retiring tab is read-only', async t => {
  const { store, mailboxId, terminal, runner, state } = orcaSessionRecoveryFixture(t);
  state.terminals = [{ ...terminal, writable: false }];
  store.upsertWakeTarget(mailboxId, { rotateAfterWaves: 1, completedWaves: 1 });
  const { service } = startSlotProbeService(t, store, runner);
  store.enqueue([alert('new-wave')], { mailboxId });
  const rotated = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  const launched = agentLaunches(state.calls)[0]!;
  assert.equal(launched.args[launched.args.indexOf('--agent') + 1], 'antigravity');
  assert.equal(launched.args[launched.args.indexOf('--surface') + 1], 'terminal');
  assert.equal(launched.args.includes('--prompt'), false);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.retiredSessionId, 'original-session');
  assert.equal(state.terminals.some(row => row.handle === terminal.handle), false);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
});

for (const [agent, envKey, resumeCommand] of [
  ['antigravity', 'ANTIGRAVITY_CONVERSATION_ID', "agy --dangerously-skip-permissions --conversation 'original-session'"],
  ['claude', 'CLAUDE_CODE_SESSION_ID', "claude --dangerously-skip-permissions --resume 'original-session'"],
  ['codex', 'CODEX_THREAD_ID', "codex --dangerously-bypass-approvals-and-sandbox resume 'original-session'"],
] as const) {
  test(`RPC caller capture and sleeping conversation resume: ${agent}`, async t => {
    const root = directory(t);
    const workspacePath = join(root, 'sleeping');
    const { runner, state } = fakeOrcaWorkspace(workspacePath);
    state.agents = [{ state: 'done', paneKey: 'tab:leaf', address: 'term-origin' }];
    state.terminalVerdict = 'none';
    state.liveTerminalCount = 0;
    const runtime = await makeNode(t, root, 'self', { commandRunner: runner });
    await runtime.serveControl(async (argv, context) => {
      const stdout: string[] = [];
      const stderr: string[] = [];
      const code = await runDealerCli(argv, { runtime, signal: context.signal, stdout: line => stdout.push(line), stderr: line => stderr.push(line) });
      return { code, stdout, stderr };
    });
    const env = { ORCA_TERMINAL_HANDLE: 'term-origin', ORCA_WORKTREE_ID: `repo::${workspacePath}`, ORCA_PANE_KEY: 'tab:leaf', [envKey]: 'original-session' };
    const invoke = async (args: string[], callerEnv = env) => {
      const out: string[] = [];
      const code = await runDealerCli([...args, '--json'], { stateDir: runtime.stateDir, env: callerEnv, stdout: line => out.push(line), stderr: line => assert.fail(line) });
      assert.equal(code, 0);
      return JSON.parse(out.join('\n'));
    };
    const sent = await invoke(['send', '--network', 'local', '--to', 'member:self', '--topic', 'test.resume', '--body', 'hello']);
    const mailboxId = 'worktree:sleeping';
    const bound = runtime.mailbox.getWakeTarget(mailboxId)!;
    assert.equal(bound.driverConfig?.agent, agent);
    assert.equal(bound.driverConfig?.sessionId, 'original-session');
    assert.equal(sessionBinding(bound).paneKey, 'tab:leaf');
    for (const args of [['inbox', 'list'], ['inbox', 'check', '--peek']]) {
      await invoke(args, { ...env, ORCA_TERMINAL_HANDLE: 'term-foreign', [envKey]: 'foreign-session' });
      assert.deepEqual(runtime.mailbox.getWakeTarget(mailboxId), bound);
    }
    await invoke(['reply', sent.messageId, '--body', 'reply'], {} as typeof env);
    await until(() => state.calls.some(call => call.args[1] === 'send' && call.args.includes('term-new-1')), 'resumed conversation pointer');
    const create = state.calls.find(call => call.args[1] === 'create')!;
    assert.equal(create.args[create.args.indexOf('--command') + 1], resumeCommand);
    assert.ok(!create.args.includes('--focus'));
    assert.ok(state.calls.findIndex(call => call.args[1] === 'wait') < state.calls.findIndex(call => call.args[1] === 'send'));
    const resumed = runtime.mailbox.getWakeTarget(mailboxId)!;
    assert.equal(resumed.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(resumed.driverConfig?.sessionId, 'original-session');
    assert.equal(sessionBinding(resumed).paneKey, undefined);
    await invoke(['inbox', 'check'], { ...env, ORCA_TERMINAL_HANDLE: 'term-new-1', [envKey]: '' });
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.sessionId, 'original-session');
    await invoke(['inbox', 'check'], { ...env, ORCA_TERMINAL_HANDLE: 'term-restored-shell', [envKey]: '' });
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.sessionId, 'original-session');
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.terminalHandle, 'term-restored-shell');
    await invoke(['inbox', 'check'], { ...env, ORCA_TERMINAL_HANDLE: 'term-shell', ORCA_PANE_KEY: '', [envKey]: '' });
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.sessionId, undefined);
    assert.equal(sessionBinding(runtime.mailbox.getWakeTarget(mailboxId)).paneKey, undefined);
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.agent, undefined);
    await runtime.mountNetwork({ networkId: 'capture', passphrase: 'capture-test-secret' });
    await invoke(['broadcast', '--network', 'capture', '--topic', 'test.capture', '--body', 'hello']);
    const broadcastTarget = runtime.mailbox.getWakeTarget(mailboxId)!;
    assert.equal(broadcastTarget.driverConfig?.terminalHandle, 'term-origin');
    assert.equal(broadcastTarget.driverConfig?.agent, agent);
    assert.equal(broadcastTarget.driverConfig?.sessionId, 'original-session');
    assert.equal(sessionBinding(broadcastTarget).paneKey, 'tab:leaf');
    await runtime.stop();
  });
}

for (const mailboxId of ['worktree:bound', 'task:bound']) {
  for (const restored of [undefined, 'recorded', 'coordinates'] as const) {
    test(`conversation isolation with busy sibling (${mailboxId}): ${restored ?? 'resume'}`, async t => {
      const root = directory(t);
      const workspacePath = join(root, 'bound');
      const store = new MailboxStore(join(root, 'mailbox.json'));
      const { runner, state } = fakeOrcaWorkspace(workspacePath, [
        { handle: 'term-sibling', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> human draft' },
      ]);
      if (restored) state.terminals.push({ handle: 'term-restored', connected: true, writable: true, agentIdentity: 'antigravity', preview: '', orphaned: true,
        ...(restored === 'recorded' ? { recordedPaneKey: 'tab:leaf' } : { tabId: 'tab', leafId: 'leaf' }),
      });
      state.agents = [{ state: 'working', paneKey: 'sibling:pane' }, ...(restored ? [{ state: 'done', paneKey: 'tab:leaf' }] : [])];
      const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner })});
      t.after(() => service.stop());
      store.enqueue([alert('conversation-mail')], { mailboxId, wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: {...{ paneKey: 'tab:leaf' }, workspacePath, terminalHandle: 'term-origin', sessionId: 'original'}} });
      const result = await service.flushMailbox(mailboxId, { force: true });
      assert.equal(result.woke, true);
      assert.equal(state.created, restored ? 0 : 1);
      assert.equal(sendsTo(state.calls, 'term-sibling').length, 0);
      assert.equal(sendsTo(state.calls, restored ? 'term-restored' : 'term-new-1').length, 1);
    });
  }

}

test('Orca resume commands quote conversation IDs and reject control characters before launch', async () => {
  assert.equal(buildOrcaAgentLaunchCommand({ agent: 'claude', sessionId: "a'b;$(touch nope)" }),
    "claude --dangerously-skip-permissions --resume 'a'\\''b;$(touch nope)'");
  assert.throws(() => buildOrcaAgentLaunchCommand({ sessionId: 'session', interactiveCommand: 'custom-agent --flag' }), OrcaTerminalLaunchRejectedError);
  assert.equal(buildOrcaAgentLaunchCommand({ sessionId: 'session', interactiveCommand: 'agy --dangerously-skip-permissions' }), "agy --dangerously-skip-permissions --conversation 'session'");
  let calls = 0;
  for (const sessionId of ['bad\nvalue', 'bad\rvalue', 'bad\0value']) {
    await assert.rejects(spawnOrcaWorkspaceTerminal(async () => { calls++; return { stdout: '' }; }, 'orca', '/workspace', undefined, { sessionId }), /Invalid Orca conversation ID/);
  }
  assert.equal(calls, 0);
});

test('rotating mailbox pins the active conversation identity durably', t => {
  const file = join(directory(t), 'mailbox.json');
  const store = new MailboxStore(file);
  store.upsertWakeTarget('stream:wave', {
    driver: 'orca-terminal', rotateAfterWaves: 1, driverConfig: { workspacePath: '/workspace', terminalHandle: 'term-original',...{ retiredSessionId: 'prior-session', configuredSessionId: 'original-session', configuredTerminalHandle: 'term-original', retiredTerminalHandle: 'term-retired', paneKey: 'tab:leaf' }, agent: 'codex', sessionId: 'original-session'}});
  assert.equal(pinOrcaTerminalSessionMailbox(store, 'stream:wave', 'term-original'), 'terminal:term-original');
  const pinned = new MailboxStore(file).getWakeTarget('terminal:term-original')!;
  assert.equal(pinned.driverConfig?.agent, 'codex');
  assert.equal(pinned.driverConfig?.sessionId, 'original-session');
  assert.equal(sessionBinding(pinned).paneKey, 'tab:leaf');
  assert.equal(pinned.rotateAfterWaves, undefined);
  assert.equal(sessionBinding(pinned).configuredSessionId, undefined);
  assert.equal(sessionBinding(pinned).configuredTerminalHandle, undefined);
  assert.equal(sessionBinding(pinned).retiredSessionId, undefined);
  assert.equal(sessionBinding(pinned).retiredTerminalHandle, undefined);
});

for (const busyOwner of ['restored', 'child'] as const) {
  test(`restored orphan pane gates its ${busyOwner} agent by recorded identity`, async t => {
    const root = directory(t);
    const workspacePath = join(root, 'restored');
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner, state } = fakeOrcaWorkspace(workspacePath, [{
      handle: 'term-restored', connected: true, writable: true, orphaned: true,
      tabId: 'pty:5afdf9f6', leafId: 'pty:5afdf9f6', recordedPaneKey: 'tab:leaf',
      agentIdentity: 'antigravity', preview: '',
    }]);
    let busy = true;
    const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: async request => {
      state.agents = [{ state: busy && busyOwner === 'restored' ? 'working' : 'done', paneKey: 'tab:leaf' }];
      const output = await runner(request);
      if (busyOwner === 'child' && request.args[0] === 'worktree' && request.args[1] === 'ps') {
        const inventory = JSON.parse(output.stdout);
        inventory.result.worktrees[0].childWorktreeIds = ['child'];
        inventory.result.worktrees.push({ path: join(workspacePath, 'child'), worktreeId: 'child',
          unverifiableTerminalCount: 0, agents: [{ state: busy ? 'working' : 'done', parentPaneKey: 'tab:leaf' }],
        });
        return { stdout: JSON.stringify(inventory) };
      }
      return output;
    } })});
    t.after(() => service.stop());
    store.enqueue([alert('restored-busy')], { mailboxId: 'worktree:restored', wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: {...{ paneKey: 'tab:leaf' }, workspacePath, terminalHandle: 'term-old', sessionId: 'original'}} });
    assert.equal((await service.flushMailbox('worktree:restored', { force: true })).woke, false);
    assert.equal(terminalSends(state.calls).length, 0);
    busy = false;
    assert.equal((await service.flushMailbox('worktree:restored', { force: true })).woke, true);
    assert.equal(state.created, 0);
    assert.equal(sendsTo(state.calls, 'term-restored').length, 1);
  });
}

for (const siblingAgent of ['antigravity', undefined]) {
  test(`dedicated task cannot rebind to ${siblingAgent ?? 'shell'} after its pane exits during selection`, async t => {
    const root = directory(t);
    const workspacePath = join(root, 'task');
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner, state } = fakeOrcaWorkspace(workspacePath, [
      { handle: 'term-task', connected: true, writable: true, agentIdentity: 'antigravity', preview: '' },
      { handle: 'term-sibling', connected: true, writable: true, agentIdentity: siblingAgent, preview: '' },
    ]);
    const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: async request => {
      const result = await runner(request);
      // The pane exits after its TUI reports idle, before terminal selection.
      if (request.args[0] === 'terminal' && request.args[1] === 'wait' && request.args.includes('term-task')) {
        state.terminals = state.terminals.filter(terminal => terminal.handle !== 'term-task');
      }
      return result;
    } })});
    t.after(() => service.stop());
    store.enqueue([alert('task-race')], { mailboxId: 'task:isolated', wakeTarget: {
      driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath, terminalHandle: 'term-task'}} });
    const result = await service.flushMailbox('task:isolated', { force: true });
    assert.equal(result.woke, true);
    assert.equal(state.created, 1);
    assert.equal(sendsTo(state.calls, 'term-sibling').length, 0);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(store.getWakeTarget('task:isolated')?.driverConfig?.terminalHandle, 'term-new-1');
  });
}

test('caller identity transitions clear omitted fields only when identity changes', async t => {
  const root = directory(t);
  const runtime = await makeNode(t, root, 'identity');
  const workspacePath = join(root, 'identity');
  const mailboxId = 'worktree:identity';
  const cases = [
    { name: 'new session without pane', env: { CODEX_THREAD_ID: 'new-session' }, expected: { agent: 'codex', sessionId: 'new-session', paneKey: undefined } },
    { name: 'new pane without session', env: { ORCA_PANE_KEY: 'new:pane' }, expected: { agent: undefined, sessionId: undefined, paneKey: 'new:pane' } },
    { name: 'restored pane subshell', env: { ORCA_TERMINAL_HANDLE: 'term-restored', ORCA_PANE_KEY: 'old:pane' }, expected: { agent: 'codex', sessionId: 'old-session', paneKey: 'old:pane' } },
    { name: 'same session new handle', env: { ORCA_TERMINAL_HANDLE: 'term-restored', CODEX_THREAD_ID: 'old-session' }, expected: { agent: 'codex', sessionId: 'old-session', paneKey: 'old:pane' } },
    { name: 'bare shell new handle', env: { ORCA_TERMINAL_HANDLE: 'term-shell' }, expected: { agent: undefined, sessionId: undefined, paneKey: undefined } },
  ];
  for (const { name, env, expected } of cases) {
    runtime.mailbox.upsertWakeTarget(mailboxId, {
      driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'term-original',...{ paneKey: 'old:pane' }, agent: 'codex', sessionId: 'old-session'}});
    const code = await runDealerCli(['inbox', 'check', '--json'], {
      runtime, env: { ORCA_WORKTREE_ID: `repo::${workspacePath}`, ORCA_TERMINAL_HANDLE: 'term-original', ...env },
      stdout: () => {}, stderr: line => assert.fail(line),
    });
    assert.equal(code, 0, name);
    const actual = runtime.mailbox.getWakeTarget(mailboxId)!;
    assert.deepEqual({ agent: actual.driverConfig?.agent, sessionId: actual.driverConfig?.sessionId, paneKey: sessionBinding(actual).paneKey }, expected, name);
  }
});

for (const source of ['refresh', 'wave'] as const) {
  test(`${source} replaces configured sessions and never resurrects a rotated session during recovery`, async t => {
    const root = directory(t);
    const workspacePath = join(root, 'configured');
    const mailboxId = 'stream:configured';
    const { runner, state } = fakeOrcaWorkspace(workspacePath, [
      { handle: 'term-A', connected: true, writable: true, agentIdentity: 'claude', preview: '', tabId: 'pane', leafId: 'A' },
    ]);
    const binding = { executor: 'orca-wave', mailboxId, workspacePath, agent: 'claude' as const, sessionId: 'B', rotateAfterWaves: 1 };
    const options = { stateDir: join(root, 'state'), member: 'worker', name: 'worker', profile: 'headless-relay',
      transport: { discoveryDir: join(root, 'mesh') }, commandRunner: runner,
      patch: { defaultExecutor: 'inbox', executors: ['orca-wave', 'inbox'], topicBindings: { configured: binding }, wave: { flushIntervalMs: 100_000 } },
    };
    let runtime = await new DealerNodeRuntime(options).start();
    t.after(() => runtime.stop());
    await runtime.wakeups.stop();
    runtime.mailbox.upsertWakeTarget(mailboxId, { driver: 'orca-terminal', completedWaves: 1, rotateAfterWaves: 1, driverConfig: { workspacePath,...{ paneKey: 'pane:A', configuredSessionId: undefined }, agent: 'claude', sessionId: 'A', terminalHandle: 'term-A'}});
    const refresh = () => runtime.applyAgentPreset({ host: 'codex', conversationMode: 'inbox-only', topic: 'refresh.trigger' });
    const ingest = async (id: string) => {
      if (source === 'refresh') {
        await refresh();
        runtime.mailbox.enqueue([alert(id)], { mailboxId });
      } else {
        const plugin = createOrcaWaveExecutorPlugin({ store: runtime.mailbox, resolveTopicBinding: () => binding, commandRunner: runner });
        await plugin.execute([alert(id)], { networkId: 'team', nodeId: 'receiver', traceId: id }, {});
      }
    };
    let service = new WakeupRedriveService({ store: runtime.mailbox, drivers: createTestWakeupDrivers({ commandRunner: runner })});
    t.after(() => service.stop());
    const initialClaim = service.claim(mailboxId);
    try {
      await ingest('wave-one');
      assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.terminalHandle, undefined);
      assert.equal(sessionBinding(runtime.mailbox.getWakeTarget(mailboxId)).paneKey, undefined);
      assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.completedWaves, 0);
    } finally {
      initialClaim.dispose();
    }
    assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
    assert.equal(sendsTo(state.calls, 'term-A').length, 0);
    const firstCreate = state.calls.find(call => call.args[1] === 'create')!;
    assert.equal(firstCreate.args[firstCreate.args.indexOf('--command') + 1], "claude --dangerously-skip-permissions --resume 'B'");
    const firstLease = runtime.mailbox.check({ mailboxId });
    runtime.mailbox.ack(firstLease.deliveryId!);
    await ingest('wave-two');
    assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.sessionId, undefined);
    assert.equal(sessionBinding(runtime.mailbox.getWakeTarget(mailboxId)).configuredSessionId, 'B');
    runtime.mailbox.check({ mailboxId });
    await service.stop();
    await runtime.stop();
    runtime = await new DealerNodeRuntime(options).start();
    await runtime.wakeups.stop();
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.sessionId, undefined, 'restart must not restore retired B');
    assert.equal(sessionBinding(runtime.mailbox.getWakeTarget(mailboxId)).configuredSessionId, 'B');
    service = new WakeupRedriveService({ store: runtime.mailbox, drivers: createTestWakeupDrivers({ commandRunner: runner })});
    state.terminals = state.terminals.filter(terminal => terminal.handle === 'term-A');
    await ingest('recovery-mail');
    assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.sessionId, undefined, 'ingestion must not restore retired B');
    assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
    const creates = state.calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'create');
    const launches = agentLaunches(state.calls);
    assert.equal(creates.length, 1, 'only the initial configured sessionId B resumes via terminal create');
    assert.equal(launches.length, 2, 'rotation and recovery after rotation launch fresh claude sessions natively');
    for (const launch of launches) {
      assert.equal(launch.args[launch.args.indexOf('--agent') + 1], 'claude');
      assert.equal(launch.args[launch.args.indexOf('--surface') + 1], 'terminal');
    }
    assert.equal(sendsTo(state.calls, 'term-A').length, 0);
  });
}

for (const disappearsLate of [false, true]) {
  for (const agent of ['antigravity', undefined]) {
    test(`pane-only isolation from ${agent ?? 'shell'} when pane disappears ${disappearsLate ? 'during selection' : 'before flush'}`, async t => {
      const root = directory(t);
      const workspacePath = join(root, 'pane-only');
      const store = new MailboxStore(join(root, 'mailbox.json'));
      const { runner, state } = fakeOrcaWorkspace(workspacePath, [
        { handle: 'term-sibling', connected: true, writable: true, agentIdentity: agent, preview: '' },
        ...(disappearsLate ? [{ handle: 'term-bound', connected: true, writable: true, agentIdentity: 'antigravity', preview: '', tabId: 'gone', leafId: 'pane' }] : []),
      ]);
      let lists = 0;
      const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: async request => {
        if (request.args[0] === 'terminal' && request.args[1] === 'list' && ++lists === 3 && disappearsLate) {
          state.terminals = state.terminals.filter(terminal => terminal.handle !== 'term-bound');
        }
        return runner(request);
      } })});
      t.after(() => service.stop());
      store.enqueue([alert('pane-only')], { mailboxId: 'worktree:pane-only', wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: {...{ paneKey: 'gone:pane' }, workspacePath}} });
      assert.equal((await service.flushMailbox('worktree:pane-only', { force: true })).woke, true);
      assert.equal(state.created, 1);
      assert.equal(sendsTo(state.calls, 'term-sibling').length, 0);
      assert.equal(sessionBinding(store.getWakeTarget('worktree:pane-only')).paneKey, undefined);
    });
  }
}

for (const [agent, command, suffix] of [
  ['claude', 'claude --dangerously-skip-permissions --model opus', " --resume 'A'"],
  ['antigravity', 'agy --dangerously-skip-permissions --model gemini-2.5-pro', " --conversation 'A'"],
  ['codex', 'codex --dangerously-bypass-approvals-and-sandbox --model gpt-5', " resume 'A'"],
  ['claude', 'custom-wrapper --session {sessionId}', 'template'],
  ['claude', 'custom-wrapper --flag', 'reject'],
  ['claude', 'wrapper {sessionId}\nother', 'reject'],
  ['claude', 'claude --dangerously-skip-permissions --model opus # worker', 'reject'],
  ['claude', 'custom-wrapper --session {sessionId} # comment', 'reject'],
  ['claude', 'custom-wrapper --session {sessionId}; other', 'reject'],
] as const) {
  test(`custom continuation through wakeup: ${command}`, async t => {
    const root = directory(t);
    const workspacePath = join(root, 'custom');
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner, state } = fakeOrcaWorkspace(workspacePath, [], agent);
    const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner })});
    t.after(() => service.stop());
    store.enqueue([alert('custom')], { mailboxId: 'worktree:custom', wakeTarget: {
      driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath, agent, sessionId: 'A',
      interactiveCommand: command.includes('{sessionId}') ? 'custom-wrapper' : command,...{ resumeCommand: command.includes('{sessionId}') ? command : undefined }}} });
    const result = await service.flushMailbox('worktree:custom', { force: true });
    const target = store.getWakeTarget('worktree:custom')!;
    if (suffix === 'reject') {
      assert.equal(result.woke, false);
      assert.equal(state.created, 0);
      assert.equal(terminalSends(state.calls).length, 0);
      assert.equal(store.list({ mailboxId: 'worktree:custom' }).queuedCount, 1);
      assert.equal(target.pendingWake, true);
      assert.equal(target.deliveryInDoubt, undefined);
      assert.match(target.lastWakeError!, /Unsupported Orca session continuation command/);
    } else {
      assert.equal(result.woke, true);
      const create = state.calls.find(call => call.args[1] === 'create')!;
      assert.equal(create.args[create.args.indexOf('--command') + 1], suffix === 'template' ? "custom-wrapper --session 'A'" : command + suffix);
      assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
      assert.equal(target.driverConfig?.sessionId, 'A');
    }
  });
}

test('session transition owner retires configuration and invalidates incompatible caller identities', t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const existing = store.upsertWakeTarget('stream:identity', {
    driver: 'orca-terminal', driverConfig: { workspacePath: '/workspace', agent: 'claude', terminalHandle: 'term-A',...{ paneKey: 'pane:A', configuredSessionId: 'A' }, sessionId: 'A'}});
  const input = { workspacePath: '/workspace', hasTopicBinding: true, authoritativeConfig: true };
  const removed = resolveConfiguredOrcaWakeTargetPatch(existing, input);
  assert.equal(sessionBinding(removed).configuredSessionId, undefined);
  assert.equal(removed.driverConfig?.terminalHandle, undefined);
  assert.equal(removed.driverConfig?.sessionId, undefined);
  const rotated = { ...existing, driverConfig: { ...existing.driverConfig, terminalHandle: 'term-fresh', sessionId: undefined, paneKey: undefined } };
  const removeAfterRotation = resolveConfiguredOrcaWakeTargetPatch(rotated, input);
  assert.equal(removeAfterRotation.driverConfig?.terminalHandle, 'term-fresh');
  assert.equal(sessionBinding(removeAfterRotation).configuredSessionId, undefined);
  const changedTarget = resolveConfiguredOrcaWakeTargetPatch(rotated, { ...input, workspacePath: '/other', configuredSessionId: 'A' });
  assert.equal(changedTarget.driverConfig?.terminalHandle, undefined);
  assert.equal(changedTarget.driverConfig?.sessionId, 'A');
  assert.equal(changedTarget.driverConfig?.agent, undefined);
  const unchanged = resolveConfiguredOrcaWakeTargetPatch(rotated, { ...input, configuredSessionId: 'A' });
  assert.equal(unchanged.driverConfig?.sessionId, undefined);
  assert.equal(unchanged.driverConfig?.terminalHandle, 'term-fresh');
  const newlyConfigured = resolveConfiguredOrcaWakeTargetPatch({ ...existing, driverConfig: { ...existing.driverConfig, configuredSessionId: undefined } }, { ...input, configuredSessionId: 'A' });
  assert.equal(newlyConfigured.driverConfig?.terminalHandle, 'term-A');
  assert.equal(sessionBinding(newlyConfigured).paneKey, 'pane:A');
  for (const caller of [{ sessionId: 'B' }, { workspacePath: '/other' }, { agent: 'codex' as const }]) {
    const patch = resolveCallerOrcaWakeTargetPatch(existing, caller);
    assert.ok(Object.hasOwn(patch.driverConfig!, 'terminalHandle'));
    assert.equal(patch.driverConfig?.terminalHandle, undefined);
    assert.equal(sessionBinding(patch).paneKey, undefined);
  }
  const run = resolveConfiguredOrcaWakeTargetPatch(existing, { ...input, runId: 'run' });
  assert.equal(run.driver, 'orca-run');
  assert.equal(run.driverConfig?.sessionId, undefined);
  assert.equal(sessionBinding(run).configuredSessionId, undefined);
});

test('custom continuation rejects ambiguous syntax, quoted placeholders and conflicting host modes', () => {
  for (const interactiveCommand of [
    "wrapper '{sessionId}'", 'wrapper "{sessionId}"', 'wrapper --session={sessionId}',
    'wrapper \\{sessionId}', 'wrapper {sessionId}suffix', 'wrapper {sessionId} "unclosed',
    'claude --resume old', 'claude --resume=old', 'claude -r old', 'claude --session-id old',
    'claude --print', 'claude -p', 'other --flag', 'claude; echo bad', 'claude | cat',
    'claude $(bad)', 'claude "$(bad)"', 'claude > /tmp/output', 'claude `bad`', 'claude "unterminated',
  ]) {
    assert.throws(() => buildOrcaAgentLaunchCommand({ agent: 'claude', sessionId: 'A', interactiveCommand }), OrcaTerminalLaunchRejectedError, interactiveCommand);
  }
  for (const [agent, interactiveCommand] of [
    ['antigravity', 'agy run'], ['antigravity', 'agy --conversation=A'],
    ['codex', 'codex exec'], ['codex', 'codex resume A'], ['codex', 'codex --'], ['codex', 'codex mcp'],
  ] as const) assert.throws(() => buildOrcaAgentLaunchCommand({ agent, interactiveCommand, sessionId: 'A' }), OrcaTerminalLaunchRejectedError);
  for (const [agent, flags] of [
    ['antigravity', ['-c', '--continue', '-p', '--print', '--prompt', '--']],
    ['claude', ['-c', '--continue', '--bg', '--background', '--']],
  ] as const) {
    for (const flag of flags) assert.throws(() => buildOrcaAgentLaunchCommand({
      agent, sessionId: 'A', interactiveCommand: `${agent === 'antigravity' ? 'agy' : agent} ${flag}`,
    }), OrcaTerminalLaunchRejectedError);
  }
  assert.throws(() => buildOrcaAgentLaunchCommand({ interactiveCommand: 'wrapper {sessionId}' }), /fresh-session command/);
  assert.equal(buildOrcaAgentLaunchCommand({ agent: 'claude', interactiveCommand: '"/opt/claude" --model "opus"', sessionId: 'A' }), "/opt/claude --model opus --resume 'A'");
  assert.equal(buildOrcaAgentLaunchCommand({ interactiveCommand: 'wrapper', resumeCommand: 'wrapper {sessionId} {sessionId}', sessionId: "a'b" }), "wrapper 'a'\\''b' 'a'\\''b'");
  assert.equal(buildOrcaAgentLaunchCommand({ agent: 'claude', interactiveCommand: 'claude --model \"\"', sessionId: 'A' }), "claude --model '' --resume 'A'");
});

for (const source of ['refresh', 'wave'] as const) {
  test(`${source} commits mail before rejecting an unsupported configured continuation`, async t => {
    const root = directory(t);
    const stateDir = join(root, 'state');
    const workspacePath = join(root, 'workspace');
    const mailboxId = 'stream:unsupported';
    const { runner, state } = fakeOrcaWorkspace(workspacePath);
    new MailboxStore(join(stateDir, 'mailbox.json')).upsertWakeTarget(mailboxId, { driver: 'orca-terminal', driverConfig: {...{ configuredSessionId: 'A' }, workspacePath, sessionId: 'A', agent: 'claude',
      interactiveCommand: 'claude --dangerously-skip-permissions'}});
    const binding = { executor: 'orca-wave', mailboxId, workspacePath, sessionId: 'A', agent: 'claude',
      interactiveCommand: 'custom-wrapper --flag',
    };
    const runtime = await new DealerNodeRuntime({
      stateDir, member: 'worker', name: 'worker', profile: 'headless-relay',
      transport: { discoveryDir: join(root, 'mesh') }, commandRunner: runner,
      patch: { defaultExecutor: 'inbox', executors: ['orca-wave', 'inbox'], topicBindings: {
        unsupported: { ...binding, interactiveCommand: source === 'refresh' ? binding.interactiveCommand : 'claude --dangerously-skip-permissions' },
      } },
    }).start();
    t.after(() => runtime.stop());
    await runtime.wakeups.stop();
    const service = new WakeupRedriveService({ store: runtime.mailbox, drivers: createTestWakeupDrivers({ commandRunner: runner })});
    t.after(() => service.stop());
    if (source === 'wave') {
      const plugin = createOrcaWaveExecutorPlugin({ store: runtime.mailbox, resolveTopicBinding: () => binding, commandRunner: runner });
      await plugin.execute([alert('unsupported')], { networkId: 'team', nodeId: 'receiver', traceId: 'unsupported' }, {});
    } else runtime.mailbox.enqueue([alert('unsupported')], { mailboxId });
    assert.equal(runtime.mailbox.list({ mailboxId }).queuedCount, 1);
    assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, false);
    const target = runtime.mailbox.getWakeTarget(mailboxId)!;
    assert.equal(target.pendingWake, true);
    assert.equal(target.deliveryInDoubt, undefined);
    assert.match(target.lastWakeError!, /Unsupported Orca session continuation command/);
    assert.equal(runtime.mailbox.list({ mailboxId }).queuedCount, 1);
    assert.equal(state.created, 0);
    assert.equal(terminalSends(state.calls).length, 0);
  });
}

for (const source of ['refresh', 'wave'] as const) {
  for (const initial of ['active', 'retired', 'established'] as const) {
    test(`${source} handles ${initial} session provenance`, async t => {
      const baseline = initial === 'retired';
      const established = initial === 'established';
      const root = directory(t);
      const stateDir = join(root, 'state');
      const workspacePath = join(root, 'workspace');
      const mailboxId = 'stream:provenance';
      const originalHandle = baseline ? 'term-rotated' : established ? 'term-existing' : 'term-A';
      const { runner, state } = fakeOrcaWorkspace(workspacePath, [
        { handle: originalHandle, connected: true, writable: true, agentIdentity: 'claude', preview: '' },
      ]);
      new MailboxStore(join(stateDir, 'mailbox.json')).upsertWakeTarget(mailboxId, {
        driver: 'orca-terminal',
        ...(baseline || established ? { rotateAfterWaves: 1, completedWaves: 0 } : {}),
        driverConfig: { workspacePath, terminalHandle: originalHandle, agent: 'claude',
          ...(baseline ? { retiredSessionId: 'B' } : established ? {} : {
            paneKey: 'pane:A', configuredSessionId: 'A', configuredTerminalHandle: 'term-A', sessionId: 'A',
          }),
        },
      });
      const binding = { executor: 'orca-wave', mailboxId, workspacePath, agent: 'claude', sessionId: 'B',
        ...(baseline || established ? { rotateAfterWaves: 1 } : { terminalHandle: 'term-A' }),
      };
      const runtime = await new DealerNodeRuntime({ stateDir, member: 'worker', name: 'worker', profile: 'headless-relay',
        transport: { discoveryDir: join(root, 'mesh') }, commandRunner: runner,
        patch: { defaultExecutor: 'inbox', executors: ['orca-wave', 'inbox'], topicBindings: source === 'refresh' ? { provenance: binding } : {} },
      }).start();
      t.after(() => runtime.stop());
      await runtime.wakeups.stop();
      const service = new WakeupRedriveService({ store: runtime.mailbox, drivers: createTestWakeupDrivers({ commandRunner: runner })});
      t.after(() => service.stop());
      const ingest = async (id: string) => {
        if (source === 'refresh') {
          await runtime.applyAgentPreset({ host: 'codex', conversationMode: 'inbox-only', topic: 'refresh.trigger' });
          runtime.mailbox.enqueue([alert(id)], { mailboxId });
        } else {
          const plugin = createOrcaWaveExecutorPlugin({ store: runtime.mailbox, commandRunner: runner, resolveTopicBinding: () => binding });
          await plugin.execute([alert(id)], { networkId: 'team', nodeId: 'receiver', traceId: id }, {});
        }
      };
      const initialClaim = service.claim(mailboxId);
      try {
        await ingest('first');
        assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.terminalHandle, baseline ? 'term-rotated' : undefined);
        assert.equal(runtime.mailbox.getWakeTarget(mailboxId)!.driverConfig?.sessionId, baseline ? undefined : 'B');
      } finally {
        initialClaim.dispose();
      }
      assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
      assert.equal(state.created, baseline ? 0 : 1);
      if (baseline) {
        assert.equal(sendsTo(state.calls, 'term-rotated').length, 1);
        state.terminals = [];
      } else assert.equal(sendsTo(state.calls, originalHandle).length, 0);
      await ingest('second');
      assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
      assert.equal(state.created, 1);
      if (baseline) {
        const launch = agentLaunches(state.calls)[0]!;
        assert.ok(launch);
        assert.equal(launch.args[launch.args.indexOf('--agent') + 1], 'claude');
        assert.equal(launch.args[launch.args.indexOf('--surface') + 1], 'terminal');
      } else {
        const create = state.calls.find(call => call.args[0] === 'terminal' && call.args[1] === 'create')!;
        assert.equal(create.args[create.args.indexOf('--command') + 1], "claude --dangerously-skip-permissions --resume 'B'");
      }
      const target = runtime.mailbox.getWakeTarget(mailboxId)!;
      assert.equal(target.driverConfig?.terminalHandle, 'term-new-1');
      assert.equal(sessionBinding(target).configuredSessionId, 'B');
      if (!baseline) {
        assert.equal(sessionBinding(target).configuredTerminalHandle, established ? undefined : 'term-A');
        assert.equal(sendsTo(state.calls, originalHandle).length, 0);
        assert.equal(sendsTo(state.calls, 'term-new-1').length, 2);
      } else {
        const changed = resolveConfiguredOrcaWakeTargetPatch(target, { workspacePath, configuredSessionId: 'C', hasTopicBinding: true, authoritativeConfig: true });
        assert.equal(changed.driverConfig?.sessionId, 'C');
        assert.equal(changed.driverConfig?.terminalHandle, undefined);
      }
    });
  }
}

test('wrapper continuation rotates and recovers with its receiver-owned fresh command', async t => {
  const root = directory(t);
  const workspacePath = join(root, 'wrapper');
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const { runner, state } = fakeOrcaWorkspace(workspacePath, [], 'claude');
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner })});
  t.after(() => service.stop());
  const mailboxId = 'stream:wrapper';
  store.enqueue([alert('wrapper-one')], { mailboxId, wakeTarget: {
    driver: 'orca-terminal', rotateAfterWaves: 1, coalesceMs: 0, driverConfig: { workspacePath, agent: 'claude', sessionId: 'S1',...{ resumeCommand: 'custom-wrapper --auto --session {sessionId}' }, interactiveCommand: 'custom-wrapper --auto'}} });
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
  const lease = store.check({ mailboxId });
  store.ack(lease.deliveryId!);
  store.enqueue([alert('wrapper-two')], { mailboxId });
  const second = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(second.woke, true);
  assert.equal(second.rotated, true);
  assert.equal(store.getWakeTarget(mailboxId)!.driverConfig?.sessionId, undefined);
  assert.equal(sessionBinding(store.getWakeTarget(mailboxId)).retiredSessionId, 'S1');
  state.terminals = [];
  store.enqueue([alert('wrapper-three')], { mailboxId });
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
  const commands = state.calls.filter(call => call.args[1] === 'create').map(call => call.args[call.args.indexOf('--command') + 1]);
  assert.deepEqual(commands, ["custom-wrapper --auto --session 'S1'", 'custom-wrapper --auto', 'custom-wrapper --auto']);
  assert.equal(terminalSends(state.calls).length, 3);
});

for (const variant of ['host-change', 'wrapper-host-change', 'same-host'] as const) {
  test(`caller binding atomically reconciles launch config: ${variant}`, async t => {
    const root = directory(t);
    const workspacePath = join(root, 'caller');
    const { runner, state } = fakeOrcaWorkspace(workspacePath);
    const runtime = await makeNode(t, root, 'caller', { commandRunner: runner });
    await runtime.wakeups.stop();
    const mailboxId = 'worktree:caller';
    const command = variant === 'wrapper-host-change' ? 'claude-wrapper' : 'claude --dangerously-skip-permissions --model opus';
    runtime.mailbox.upsertWakeTarget(mailboxId, {
      driver: 'orca-terminal',
      completedWaves: 1, rotateAfterWaves: 1,
       driverConfig: { workspacePath, terminalHandle: 'term-original', agent: 'claude', sessionId: 'claude-1', interactiveCommand: command}});
    const code = await runDealerCli(['inbox', 'check', '--json'], { runtime,
      env: { ORCA_WORKTREE_ID: `repo::${workspacePath}`, ORCA_TERMINAL_HANDLE: 'term-original',
        ...(variant === 'same-host' ? { CLAUDE_CODE_SESSION_ID: 'claude-2' } : { CODEX_THREAD_ID: 'codex-next' }),
      }, stdout: () => {}, stderr: line => assert.fail(line),
    });
    assert.equal(code, 0);
    const target = runtime.mailbox.getWakeTarget(mailboxId)!;
    assert.equal(target.completedWaves, 0);
    assert.equal(target.driverConfig?.interactiveCommand, variant === 'same-host' ? command : undefined);
    assert.equal(sessionBinding(target).resumeCommand, undefined);
    const service = new WakeupRedriveService({ store: runtime.mailbox, drivers: createTestWakeupDrivers({ commandRunner: runner })});
    t.after(() => service.stop());
    runtime.mailbox.enqueue([alert('host-recovery')], { mailboxId });
    assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
    const create = state.calls.find(call => call.args[1] === 'create')!;
    assert.equal(create.args[create.args.indexOf('--command') + 1], variant === 'same-host'
      ? "claude --dangerously-skip-permissions --model opus --resume 'claude-2'"
      : "codex --dangerously-bypass-approvals-and-sandbox resume 'codex-next'");
    assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
  });
}

test('continuation templates require a matching fresh-session launcher before any launch', () => {
  for (const sessionId of [undefined, 'A']) {
    assert.throws(() => buildOrcaAgentLaunchCommand({ interactiveCommand: 'wrapper {sessionId}', sessionId }), /fresh-session command/);
    assert.throws(() => buildOrcaAgentLaunchCommand({ resumeCommand: 'wrapper --session {sessionId}', sessionId }), /matching fresh-session/);
    assert.throws(() => buildOrcaAgentLaunchCommand({ interactiveCommand: 'other-wrapper', resumeCommand: 'wrapper --session {sessionId}', sessionId }), /matching fresh-session/);
    assert.throws(() => buildOrcaAgentLaunchCommand({ agent: 'claude', interactiveCommand: 'codex', resumeCommand: 'claude --resume {sessionId}', sessionId }), /does not match target agent/);
    assert.throws(() => buildOrcaAgentLaunchCommand({ resumeCommand: 'wrapper --flag', sessionId }), /standalone/);
  }
});

test('known-host fresh commands reject embedded continuation in every launch mode', () => {
  for (const [agent, interactiveCommand, resumeCommand] of [
    ['claude', 'claude --resume old-session', 'claude --resume {sessionId}'],
    ['antigravity', 'agy --conversation old-session', 'agy --conversation {sessionId}'],
    ['codex', 'codex resume old-session', 'codex resume {sessionId}'],
    ['claude', 'claude -p hi', 'claude --resume {sessionId}'],
  ] as const) {
    for (const sessionId of [undefined, 'A']) {
      for (const template of [undefined, resumeCommand]) {
        assert.throws(() => buildOrcaAgentLaunchCommand({
          agent, interactiveCommand, sessionId, resumeCommand: template,
        }), OrcaTerminalLaunchRejectedError);
      }
    }
  }
});

for (const change of ['configuration', 'caller'] as const) {
  test(`in-flight ${change === 'configuration' ? 'rotation' : 'recovery'} cannot overwrite a newer ${change} binding`, async t => {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const mailboxId = 'stream:cas';
    const { runner, state } = fakeOrcaWorkspace(root);
    store.enqueue([alert('cas')], { mailboxId, wakeTarget: {
      driver: 'orca-terminal', coalesceMs: 0,
      ...(change === 'configuration' ? { rotateAfterWaves: 1, completedWaves: 1 } : {}), driverConfig: { workspacePath: root, agent: 'claude', sessionId: 'A',
      terminalHandle: 'term-A',...{ paneKey: 'pane:A', configuredSessionId: 'A' }}} });
    let entered!: () => void;
    let release!: () => void;
    const creating = new Promise<void>(resolve => { entered = resolve; });
    const held = new Promise<void>(resolve => { release = resolve; });
    let intercepted = false;
    const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: async request => {
      if (!intercepted && (
        (request.args[0] === 'agent' && request.args[1] === 'launch') ||
        (request.args[0] === 'terminal' && request.args[1] === 'create')
      )) {
        intercepted = true;
        entered();
        await held;
      }
      return runner(request);
    } })});
    t.after(() => service.stop());
    const pending = service.flushMailbox(mailboxId, { force: true });
    await creating;
    const current = store.getWakeTarget(mailboxId)!;
    if (change === 'configuration') {
      store.upsertWakeTarget(mailboxId, resolveConfiguredOrcaWakeTargetPatch(current, {
        mailboxId, configuredAgent: 'claude',
        hasTopicBinding: true, authoritativeConfig: true, workspacePath: root, configuredSessionId: 'B'}));
    } else {
      state.terminals.push({ handle: 'term-caller', connected: true, writable: true, agentIdentity: 'claude', preview: '' });
      store.upsertWakeTarget(mailboxId, resolveCallerOrcaWakeTargetPatch(current, {
        terminalHandle: 'term-caller', sessionId: 'caller-session', agent: 'claude'}));
    }
    release();
    const stale = await pending;
    assert.equal(stale.reason, 'Wake launch superseded by a newer binding');
    const rebound = store.getWakeTarget(mailboxId)!;
    assert.equal(rebound.driverConfig?.sessionId, change === 'configuration' ? 'B' : 'caller-session');
    assert.equal(sessionBinding(rebound).retiredSessionId, undefined);
    assert.notEqual(rebound.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(sendsTo(state.calls, 'term-new-1').length, 0);
    assert.equal(rebound.deliveryInDoubt, undefined);
    assert.equal(rebound.earliestWakeAt, 0);
    const destination = change === 'configuration' ? 'term-new-2' : 'term-caller';
    await until(() => sendsTo(state.calls, destination).length === 1, 'superseding binding redrives immediately');
    assert.equal(sendsTo(state.calls, destination).length, 1);
    assert.equal(sendsTo(state.calls, 'term-new-1').length, 0);
    if (change === 'configuration') {
      const commands = state.calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'create');
      assert.equal(commands[0].args[commands[0].args.indexOf('--command') + 1], "claude --dangerously-skip-permissions --resume 'B'");
    }
  });
}

test('generic adapter state drives binding CAS without retry metadata or key-order churn', t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const driverConfig = { pane: 'one', session: 'two' };
  const initial = store.upsertWakeTarget('stream:revision', { driverConfig: {...driverConfig}});
  driverConfig.pane = 'mutated';
  assert.equal(store.getWakeTarget('stream:revision')!.driverConfig!.pane, 'one');
  const unchanged = store.upsertWakeTarget('stream:revision', { attemptCount: 4, driverConfig: {...{ session: 'two', pane: 'one' }}});
  assert.equal(unchanged.bindingRevision, initial.bindingRevision);
  const changed = store.upsertWakeTarget('stream:revision', { driverConfig: {...{ pane: 'new' }}});
  assert.ok(changed.bindingRevision! > initial.bindingRevision!);
  assert.equal(store.beginWakeDelivery('stream:revision', initial.bindingRevision), undefined);
  let built = false;
  const result = store.commitWakeLaunch('stream:revision', initial.bindingRevision!, () => { built = true; return {}; });
  assert.equal(built, false);
  assert.equal(result.committed, false);
  assert.deepEqual(result.target.driverConfig, { pane: 'new', session: 'two' });
  assert.equal(result.target.deliveryInDoubt, undefined);
});

for (const path of ['fresh-busy', 'redrive-send', 'spawned-busy', 'spawned-send'] as const) {
  test(`post-await ${path} settlement preserves a newer caller binding`, async t => {
    const root = directory(t);
    const mailboxId = 'stream:post-await';
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const fresh = path === 'fresh-busy';
    const busy = path.endsWith('busy');
    const spawned = path.startsWith('spawned');
    const { runner, state } = fakeOrcaWorkspace(root, fresh ? [] : [{
      handle: 'term-A', connected: true, writable: true, agentIdentity: 'claude', preview: '',
    }]);
    store.enqueue([alert('post-await')], { mailboxId, wakeTarget: {
      driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath: root, terminalHandle: 'term-A',
      agent: 'claude', sessionId: 'A'}} });
    let entered!: () => void;
    let release!: () => void;
    const suspended = new Promise<void>(resolve => { entered = resolve; });
    const held = new Promise<void>(resolve => { release = resolve; });
    let intercepted = false;
    const controlledRunner: CommandRunner = async request => {
      if (!intercepted && request.args[0] === 'terminal' && request.args[1] === (busy ? 'wait' : 'send')) {
        intercepted = true;
        entered();
        await held;
        if (busy) return { stdout: '{"ok":false}' };
      }
      return runner(request);
    };
    const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: controlledRunner })});
    t.after(() => service.stop());
    const pending = spawned
      ? deliverSpawnedOrcaTerminalWakeup(store, controlledRunner, mailboxId)
      : service.flushMailbox(mailboxId, { force: true });
    await suspended;
    // Hold automatic redrive only while inspecting the atomic settlement result.
    const claim = service.claim(mailboxId);
    state.terminals.push({ handle: 'term-B', connected: true, writable: true, agentIdentity: 'claude', preview: '' });
    store.upsertWakeTarget(mailboxId, resolveCallerOrcaWakeTargetPatch(store.getWakeTarget(mailboxId), {
      terminalHandle: 'term-B', sessionId: 'B', paneKey: 'pane-B', agent: 'claude'}));
    release();
    const result = await pending;
    if (spawned) assert.equal((result as { sent: boolean }).sent, false);
    else assert.equal((result as { reason?: string }).reason, 'Wake launch superseded by a newer binding');
    const current = store.getWakeTarget(mailboxId)!;
    assert.equal(current.driverConfig?.terminalHandle, 'term-B');
    assert.equal(current.driverConfig?.sessionId, 'B');
    assert.equal(sessionBinding(current).paneKey, 'pane-B');
    assert.equal(current.pendingWake, true);
    assert.equal(current.attemptCount, 0);
    assert.equal(current.earliestWakeAt, 0);
    if (busy) assert.equal(terminalSends(state.calls).length, 0);
    claim.dispose();
    service.notifyMailbox(mailboxId);
    await until(() => sendsTo(state.calls, 'term-B').length === 1, 'new binding receives the pending pointer');
    assert.equal(store.getWakeTarget(mailboxId)!.driverConfig?.terminalHandle, 'term-B');
    assert.equal(sendsTo(state.calls, 'term-new-1').length, 0);
  });
}

test('passive host completion cannot install continuation over a newer binding', async t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const mailboxId = 'stream:passive-cas';
  store.enqueue([alert('passive-cas')], { mailboxId, wakeTarget: {
    driver: 'agent-host', coalesceMs: 0, driverConfig: { hostAgent: 'claude', conversationMode: 'fixed', sessionId: 'A'}} });
  let entered!: () => void;
  let release!: () => void;
  const suspended = new Promise<void>(resolve => { entered = resolve; });
  const held = new Promise<void>(resolve => { release = resolve; });
  const delivery = deliverAgentHostWakeTarget(store, async () => {
    entered();
    await held;
    return { stdout: '{}' };
  }, mailboxId);
  await suspended;
  store.upsertWakeTarget(mailboxId, { driverConfig: { sessionId: 'B' }});
  release();
  await assert.rejects(delivery, /superseded by a newer binding/);
  const target = store.getWakeTarget(mailboxId)!;
  assert.equal(target.driverConfig?.sessionId, 'B');
  assert.equal(target.pendingWake, true);
  assert.equal(target.deliveryInDoubt, undefined);
  assert.equal(target.attemptCount, 0);
});

test('stale workspace discovery and missing-workspace disarm preserve the replacement target', t => {
  const store = new MailboxStore(join(directory(t), 'mailbox.json'));
  const mailboxId = 'stream:workspace-cas';
  const original = store.upsertWakeTarget(mailboxId, {
    driver: 'orca-terminal', driverConfig: { workspacePath: '/old', terminalHandle: 'term-A', sessionId: 'A'}});
  const replacement = store.upsertWakeTarget(mailboxId, { pendingWake: true, driverConfig: {
    workspacePath: '/new', terminalHandle: 'term-B', sessionId: 'B'}});
  const discovered = store.updateWakeDriverConfigIfCurrent(mailboxId, original.bindingRevision!, { workspacePath: '/discovered-old' });
  assert.equal(discovered.superseded, true);
  assert.deepEqual(discovered.target, replacement);
  const disarmed = store.disarmWakeTargetIfCurrent(mailboxId, original.bindingRevision!);
  assert.equal(disarmed.superseded, true);
  assert.equal(disarmed.target.pendingWake, true);
  assert.equal(disarmed.target.driverConfig?.workspacePath, '/new');
  assert.equal(disarmed.target.driverConfig?.terminalHandle, 'term-B');
  const deferred = store.deferWakeAttempt(mailboxId, original.bindingRevision!, 'old discovery failed');
  assert.equal(deferred.superseded, true);
  assert.equal(deferred.target.attemptCount, 0);
  assert.equal(deferred.target.lastWakeError, undefined);
});

test('rotating wave pinning preserves session-owned identity and clears parent provenance', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const mailboxId = 'stream:pinned-identity';
  const sessionMailbox = 'terminal:term-1';
  const { runner, state } = fakeOrcaWorkspace(root, [{
    handle: 'term-1', connected: true, writable: true, agentIdentity: 'claude', preview: '',
  }]);
  const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());
  store.enqueue([alert('pinned-first')], { mailboxId, wakeTarget: {
    driver: 'orca-terminal', rotateAfterWaves: 2, coalesceMs: 0,
    driverConfig: { workspacePath: root, terminalHandle: 'term-1', agent: 'claude',
      sessionId: 'parent-session', paneKey: 'parent:pane', configuredSessionId: 'parent-session',
      retiredTerminalHandle: 'term-retired' },
  } });
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
  store.upsertWakeTarget(sessionMailbox, {
    driverConfig: { sessionId: 'conv-1', paneKey: 'pane-1', interactiveCommand: 'claude --model opus',
      configuredSessionId: 'obsolete', configuredTerminalHandle: 'obsolete-handle', retiredSessionId: 'obsolete',
      retiredTerminalHandle: 'obsolete-retirement' },
  });
  const assertPinnedIdentity = () => {
    const config = store.getWakeTarget(sessionMailbox)!.driverConfig!;
    assert.equal(config.sessionId, 'conv-1');
    assert.equal(config.paneKey, 'pane-1');
    assert.equal(config.interactiveCommand, 'claude --model opus');
    for (const key of ['configuredSessionId', 'configuredTerminalHandle', 'retiredSessionId', 'retiredTerminalHandle']) {
      assert.equal(Object.hasOwn(config, key), false, key);
    }
  };
  pinOrcaTerminalSessionMailbox(store, mailboxId, 'term-1');
  assertPinnedIdentity();
  store.ack(store.check({ mailboxId }).deliveryId!);
  // Exercise the completion path independently from explicit pinning.
  store.upsertWakeTarget(sessionMailbox, { driverConfig: {
    configuredSessionId: 'obsolete-again', retiredSessionId: 'obsolete-again',
  } });
  store.enqueue([alert('pinned-second')], { mailboxId });
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
  assert.equal(sendsTo(state.calls, 'term-1').length, 2);
  assertPinnedIdentity();
  store.ack(store.check({ mailboxId }).deliveryId!);
  store.enqueue([alert('pinned-third')], { mailboxId });
  assert.equal((await service.flushMailbox(mailboxId, { force: true })).rotated, true);
  const newHandle = store.getWakeTarget(mailboxId)!.driverConfig!.terminalHandle as string;
  assert.notEqual(newHandle, 'term-1');
  store.upsertWakeTarget(mailboxId, resolveCallerOrcaWakeTargetPatch(store.getWakeTarget(mailboxId), {
    terminalHandle: newHandle, sessionId: 'conv-2', paneKey: 'pane-2', agent: 'claude',
  }));
  // A late command in the old tab cannot inherit the new wave's conversation.
  pinOrcaTerminalSessionMailbox(store, mailboxId, 'term-1');
  assertPinnedIdentity();
  pinOrcaTerminalSessionMailbox(store, mailboxId, 'term-unrecorded');
  const unrecorded = store.getWakeTarget('terminal:term-unrecorded')!.driverConfig!;
  assert.equal(unrecorded.sessionId, undefined);
  assert.equal(unrecorded.paneKey, undefined);
  assert.equal(unrecorded.workspacePath, root);
  assert.equal(unrecorded.terminalHandle, 'term-unrecorded');
});

for (const mailboxId of ['worktree:standalone', 'terminal:term-standalone']) {
  test(`standalone wave executor resolves ${mailboxId} without a redrive service`, async t => {
    const root = directory(t);
    const workspacePath = join(root, 'standalone');
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const calls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      calls.push(request);
      if (request.args[0] === 'worktree') return { stdout: JSON.stringify({
        ok: true, result: { truncated: false, worktrees: [{ path: workspacePath, worktreeId: 'receiver-worktree' }] },
      }) };
      return { stdout: JSON.stringify({ ok: true, result: { terminal: { worktreePath: workspacePath } } }) };
    };
    const executor = createOrcaWaveExecutorPlugin({ store, commandRunner: runner });
    for (const initial of ['missing', 'passive', 'bound'] as const) {
      if (initial === 'passive') store.upsertWakeTarget(mailboxId, { driver: 'passive' });
      if (initial === 'bound') store.upsertWakeTarget(mailboxId, { driverConfig: { sessionId: 'preserved' } });
      const beforeCalls = calls.length;
      await executor.execute([alert(`standalone-${initial}`, {
        semantic: { type: 'message', threadId: `standalone-${initial}`, targetMailbox: mailboxId },
        payload: { workspacePath: '/sender/impostor' },
      })], { networkId: 'team', nodeId: 'receiver', traceId: 'standalone' }, {});
      const target = store.getWakeTarget(mailboxId)!;
      assert.equal(target.driver, 'orca-terminal');
      assert.equal(target.driverConfig!.workspacePath, workspacePath);
      if (initial === 'bound') {
        assert.equal(target.driverConfig!.sessionId, 'preserved');
        assert.equal(calls.length, beforeCalls);
      } else assert.ok(calls.length > beforeCalls);
    }
    assert.equal(store.list({ mailboxId }).queuedCount, 3);
  });
}

for (const kind of ['task', 'stream'] as const) {
  test(`generated ${kind} inbox commands capture only their owning worker and resume after sleep`, async t => {
    const root = directory(t);
    const workspacePath = join(root, 'worker');
    const fake = fakeOrcaWorkspace(workspacePath);
    const runner: CommandRunner = async request => request.args[0] === 'worktree' && request.args[1] === 'create'
      ? { stdout: JSON.stringify({ ok: true, result: { worktree: { path: workspacePath } } }) }
      : fake.runner(request);
    const runtime = await makeNode(t, root, 'explicit', { commandRunner: runner });
    await runtime.wakeups.stop();
    const store = runtime.mailbox;
    const service = new WakeupRedriveService({ store, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
    t.after(() => service.stop());
    const mailboxId = `${kind}:generated-worker`;
    const binding = { executor: 'orca-wave', mailboxId, workspacePath, rotateAfterWaves: 1 };
    const wave = createOrcaWaveExecutorPlugin({ store, commandRunner: runner, resolveTopicBinding: () => binding });
    const first = alert('generated-worker', { semantic: { type: 'message', threadId: 'thread-wave-1' } });
    store.recordInboundEnvelope(first, mailboxId);
    if (kind === 'task') {
      await createOrcaSpawnExecutorPlugin({ store, commandRunner: runner, command: 'codex', cwd: workspacePath, interactive: true }).execute([first], {} as ExecutionContext);
    } else {
      await wave.execute([first], {} as ExecutionContext);
      assert.equal((await service.flushMailbox(mailboxId, { force: true })).woke, true);
    }
    const promptCommand = (id: string) => {
      const text = terminalSends(fake.state.calls).map(textOf).reverse().find(text => text.includes(`dealer inbox check --mailbox ${id} --json`));
      assert.ok(text, `missing generated command for ${id}`);
      return text.match(/`(dealer inbox check --mailbox [^`]+)`/)![1].split(' ').slice(1);
    };
    const claim = service.claim(mailboxId);
    const command = promptCommand(mailboxId);
    const handle = store.getWakeTarget(mailboxId)!.driverConfig!.terminalHandle as string;
    const env = { ORCA_WORKTREE_ID: `repo::${workspacePath}`, ORCA_TERMINAL_HANDLE: handle,
      ORCA_PANE_KEY: 'worker:pane', [kind === 'task' ? 'CODEX_THREAD_ID' : 'CLAUDE_CODE_SESSION_ID']: 'worker-session' };
    const invoke = async (args: string[], caller = env, expected = 0) => {
      const out: string[] = [], err: string[] = [];
      const code = await runDealerCli(args, { runtime, env: caller, stdout: line => out.push(line), stderr: line => err.push(line) });
      assert.equal(code, expected, err.join('\n'));
      return code === 0 ? JSON.parse(out.join('\n')) : undefined;
    };
    const before = store.getWakeTarget(mailboxId);
    const foreign = { ...env, ORCA_TERMINAL_HANDLE: 'term-foreign', ORCA_PANE_KEY: 'foreign:pane' };
    await invoke(['inbox', 'list', '--mailbox', mailboxId, '--json']);
    await invoke([...command, '--peek']);
    await invoke([...command, '--timeout-ms', '1'], env, 1);
    assert.deepEqual(store.getWakeTarget(mailboxId), before);
    const foreignLease = await invoke(command, foreign);
    assert.deepEqual(store.getWakeTarget(mailboxId), before);
    await invoke(['inbox', 'ack', foreignLease.deliveryId, '--json'], foreign);
    assert.deepEqual(store.getWakeTarget(mailboxId)!.driverConfig, before!.driverConfig);
    assert.equal(store.getWakeTarget('terminal:term-foreign'), undefined);
    assert.equal(store.getWakeTarget('worktree:worker'), undefined);
    // Requeue after the foreign lease was legitimately acknowledged; identity was not trusted.
    store.enqueue([alert('worker-consume')], { mailboxId });
    const lease = await invoke(command);
    assert.equal(store.getWakeTarget(mailboxId)!.driverConfig!.sessionId, 'worker-session');
    await invoke(['inbox', 'ack', lease.deliveryId, ...(kind === 'stream' ? ['--mailbox', mailboxId] : []), '--json']);
    const pinned = `terminal:${handle}`;
    if (kind === 'stream') {
      assert.equal(store.getWakeTarget(pinned)!.driverConfig!.sessionId, 'worker-session');
      assert.equal(store.getWakeTarget(pinned)!.driverConfig!.paneKey, 'worker:pane');
      await wave.execute([alert('wave-two', { semantic: { type: 'message', threadId: 'thread-wave-2' } })], {} as ExecutionContext);
      claim.dispose();
      const rotatedResult = await service.flushMailbox(mailboxId, { force: true });
      assert.equal(rotatedResult.rotated, true, JSON.stringify(rotatedResult));
      const rotatedLaunch = agentLaunches(fake.state.calls).at(-1)!;
      assert.equal(rotatedLaunch.args[rotatedLaunch.args.indexOf('--agent') + 1], 'claude');
      assert.equal(rotatedLaunch.args[rotatedLaunch.args.indexOf('--surface') + 1], 'terminal');
    } else {
      await invoke(command, { ...env, ORCA_TERMINAL_HANDLE: 'term-restored' });
      assert.equal(store.getWakeTarget(mailboxId)!.driverConfig!.terminalHandle, 'term-restored');
    }
    fake.state.terminals = [];
    const recoveryMailbox = kind === 'stream' ? pinned : mailboxId;
    if (kind === 'stream') {
      await wave.execute([alert('old-thread-followup', { semantic: { type: 'message', threadId: 'thread-wave-1' } })], {} as ExecutionContext);
      assert.equal(store.list({ mailboxId: pinned }).queuedCount, 1);
    } else store.enqueue([alert('task-followup')], { mailboxId });
    claim.dispose();
    const recoveryResult = await service.flushMailbox(recoveryMailbox, { force: true });
    assert.equal(recoveryResult.woke, true, JSON.stringify(recoveryResult));
    const create = fake.state.calls.filter(c => c.args[1] === 'create').at(-1)!;
    assert.equal(create.args[create.args.indexOf('--command') + 1], kind === 'task'
      ? "codex --dangerously-bypass-approvals-and-sandbox resume 'worker-session'"
      : "claude --dangerously-skip-permissions --resume 'worker-session'");
    const resumedHandle = store.getWakeTarget(recoveryMailbox)!.driverConfig!.terminalHandle as string;
    await invoke(promptCommand(recoveryMailbox), { ...env, ORCA_TERMINAL_HANDLE: resumedHandle, ORCA_PANE_KEY: 'resumed:pane' });
    assert.equal(store.getWakeTarget(recoveryMailbox)!.driverConfig!.paneKey, 'resumed:pane');
    await runtime.stop();
  });
}

test('real Orca probes share short-lived workspace and terminal inventories and refresh after a send', async t => {
  const root = directory(t);
  const executable = join(root, 'orca-stub');
  const log = join(root, 'commands.log');
  t.mock.timers.enable({ apis: ['Date'], now: 100_000 });
  writeFileSync(executable, `#!${process.execPath}
const fs = require('node:fs');
const action = process.argv.slice(2, 4).join(' ');
fs.appendFileSync(${JSON.stringify(log)}, action + '\\n');
const result = action === 'worktree ps'
  ? { worktrees: [{ path: ${JSON.stringify(root)}, worktreeId: 'root' }] }
  : { terminals: [{ handle: 'tab-1', connected: true, writable: true }] };
console.log(JSON.stringify({ ok: true, result }));
`, { mode: 0o700 });
  const worktree = () => checkOrcaWorkspaceIdle(runCommand, executable, root, undefined, { targetTerminalHandle: null, advisory: true });
  const terminal = () => inspectOrcaWorkspaceTerminal(runCommand, executable, root, 'tab-1', undefined, undefined, true);
  const calls = (action: string) => readFileSync(log, 'utf8').split('\n').filter(line => line === action).length;

  const probes = await Promise.all([worktree(), worktree(), terminal(), terminal()]);
  assert.deepEqual(probes, [{ idle: true, reason: undefined }, { idle: true, reason: undefined }, 'live', 'live']);
  await Promise.all([worktree(), terminal()]);
  assert.equal(calls('worktree ps'), 1);
  assert.equal(calls('terminal list'), 1);

  t.mock.timers.tick(1_000);
  await Promise.all([worktree(), terminal()]);
  assert.equal(calls('worktree ps'), 1);
  assert.equal(calls('terminal list'), 2);
  t.mock.timers.tick(500);
  await Promise.all([worktree(), terminal()]);
  assert.equal(calls('worktree ps'), 2);
  assert.equal(calls('terminal list'), 2);

  await sendOrcaTerminalText(runCommand, executable, 'tab-1', 'wake', { cwd: root });
  await Promise.all([worktree(), terminal()]);
  assert.equal(calls('worktree ps'), 3);
  assert.equal(calls('terminal list'), 3);
});

for (const scenario of ['behind', 'dirty', 'ahead', 'sibling', 'fenced sibling', 'unrelated sibling', 'dirty after fetch', 'sibling after fetch', 'fetch failure', 'terminal alias', 'orca run', 'other driver', 'active unclaimed tab', 'activity after fetch'] as const) {
  test(`standing worktree rotation preserves custody and checks Git safety when ${scenario}`, async t => {
    const root = directory(t);
    const upstream = join(root, 'upstream');
    const workspacePath = join(root, 'standing');
    const git = (cwd: string, ...args: string[]) =>
      execFileSync('git', ['-C', cwd, '-c', 'core.fsmonitor=false', ...args], { encoding: 'utf8' }).trim();
    git(root, 'init', '--quiet', '--initial-branch=main', upstream);
    const commit = (cwd: string, message: string) =>
      git(cwd, '-c', 'user.name=Dealer Test', '-c', 'user.email=test@example.com', '-c', 'commit.gpgsign=false',
        'commit', '--quiet', '--allow-empty', '-m', message);
    commit(upstream, 'base');
    git(root, 'clone', '--quiet', upstream, workspacePath);
    commit(upstream, 'new main');
    if (scenario === 'dirty') writeFileSync(join(workspacePath, 'untracked'), 'keep');
    if (scenario === 'ahead') commit(workspacePath, 'local change');
    if (scenario === 'fetch failure') git(workspacePath, 'remote', 'set-url', 'origin', join(root, 'missing'));
    const originalHead = git(workspacePath, 'rev-parse', 'HEAD');
    const newHead = git(upstream, 'rev-parse', 'HEAD');

    const store = new MailboxStore(join(root, 'mailbox.json'));
    const fake = fakeOrcaWorkspace(workspacePath);
    const gitCalls: CommandRequest[] = [];
    const bindSibling = (path: string) => store.enqueue([alert('sibling-work')], {
      mailboxId: 'stream:alert-wave:2',
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 60_000, driverConfig: { workspacePath: path, terminalHandle: 'sibling' } },
    });
    const { service, errors } = startSlotProbeService(t, store, async request => {
      if (request.command !== 'git') return fake.runner(request);
      gitCalls.push(request);
      const result = await runCommand(request);
      if (request.args[4] === 'fetch') {
        if (scenario === 'dirty after fetch') writeFileSync(join(workspacePath, 'untracked'), 'keep');
        if (scenario === 'sibling after fetch') bindSibling(workspacePath);
        if (scenario === 'activity after fetch') {
          fake.state.terminals.push({ ...probeTerminal, handle: 'new-activity' });
          fake.state.agents = [{ state: 'working' }];
        }
      }
      return result;
    });
    store.upsertWakeTarget(probeMailbox, {
      driver: 'orca-terminal', rotateAfterWaves: 1, completedWaves: 1,
      driverConfig: { workspacePath },
    });
    if (scenario === 'sibling' || scenario === 'unrelated sibling') {
      bindSibling(scenario === 'sibling' ? workspacePath : upstream);
    }
    if (scenario === 'fenced sibling') {
      store.upsertWakeTarget('stream:alert-wave:2', {
        driver: 'orca-terminal', coalesceMs: 60_000, driverConfig: { workspacePath, terminalHandle: 'sibling' },
      });
      store.parkWakeDelivery('stream:alert-wave:2', 'Orca prompt turn not observed');
    }
    if (scenario === 'terminal alias') {
      fake.state.terminals.push({ ...probeTerminal, handle: 'independent' });
      store.upsertWakeTarget('terminal:independent', {
        driver: 'orca-terminal', driverConfig: { workspacePath, terminalHandle: 'independent' },
      });
    }
    if (scenario === 'orca run') {
      store.enqueue([alert('run-work')], {
        mailboxId: 'separate-run',
        wakeTarget: { driver: 'orca-run', coalesceMs: 60_000, driverConfig: { workspacePath, runId: 'run' } },
      });
    }
    if (scenario === 'other driver') {
      store.upsertWakeTarget('separate-run', {
        driver: 'agent-host',
        driverConfig: { workspacePath, runId: 'run' },
      });
    }
    if (scenario === 'active unclaimed tab') {
      fake.state.terminals.push({ ...probeTerminal, handle: 'unclaimed' });
      fake.state.agents = [{ state: 'working', paneKey: 'wave:root' }];
    }
    store.enqueue([alert('next-wave')], { mailboxId: probeMailbox });
    const result = await service.flushMailbox(probeMailbox, { force: true });
    assert.equal(result.woke, true, JSON.stringify(result));
    assert.equal(result.rotated, true);
    const shouldUpdate = scenario === 'behind' || scenario === 'unrelated sibling';
    assert.equal(git(workspacePath, 'rev-parse', 'HEAD'), shouldUpdate ? newHead : originalHead);

    const actions = gitCalls.map(call => call.args[4]);
    if (shouldUpdate) {
      assert.deepEqual(actions, ['symbolic-ref', 'status', 'symbolic-ref', 'fetch', 'rev-list', 'rev-parse', 'rev-list', 'status', 'merge', 'rev-parse']);
    }
    if (scenario === 'dirty after fetch' || scenario === 'sibling after fetch' || scenario === 'activity after fetch') {
      assert.deepEqual(actions, ['symbolic-ref', 'status', 'symbolic-ref', 'fetch', 'rev-list', 'rev-parse', 'rev-list', 'status']);
    }
    if (scenario === 'dirty') assert.deepEqual(actions, ['symbolic-ref', 'status']);
    if (scenario === 'ahead') assert.deepEqual(actions, ['symbolic-ref', 'status', 'symbolic-ref', 'fetch', 'rev-list']);
    if (['sibling', 'fenced sibling', 'terminal alias', 'orca run', 'other driver', 'active unclaimed tab'].includes(scenario)) {
      assert.deepEqual(actions, []);
    }
    if (scenario === 'fetch failure') {
      assert.deepEqual(actions, ['symbolic-ref', 'status', 'symbolic-ref', 'fetch']);
      assert.match(String(errors[0]), /git exited/);
    } else {
      assert.deepEqual(errors, []);
    }
  });
}

test('stale working programStatus older than stateStartedAt or updatedAt does not block readiness or rotation', async t => {
  const { service, state, store } = slotProbeFixture(t, { paneKey: 'wave:root' });
  const doneAt = 1_796_135_000_000;
  // Exact production incident shape: agy-switch restart left programStatus.working 35m older than done.
  state.agents = [{
    state: 'done',
    stateStartedAt: doneAt,
    programStatus: { state: 'working', observedAt: doneAt - 35 * 60_000 },
    paneKey: 'wave:root',
  }];
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });

  // Also verify updatedAt fallback when stateStartedAt is absent.
  state.agents = [{
    state: 'done',
    updatedAt: doneAt,
    programStatus: { state: 'working', observedAt: doneAt - 1_000 },
    paneKey: 'wave:root',
  }];
  assert.deepEqual(await service.probeSlot(probeMailbox), { busy: false, ready: true });

  // Rotation proceeds cleanly despite the stale working programStatus.
  store.upsertWakeTarget(probeMailbox, { completedWaves: 1 });
  store.enqueue([alert('stale-working-rotate')], { mailboxId: probeMailbox });
  const rotated = await service.flushMailbox(probeMailbox, { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(agentLaunches(state.calls).length, 1);
  assert.equal(state.calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'create'), false);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);

  // Confirm equal or newer working observedAt still blocks.
  assert.deepEqual(
    classifyOrcaAgentActivity({ state: 'done', stateStartedAt: doneAt, programStatus: { state: 'working', observedAt: doneAt } }),
    { busy: true, reason: 'Agent busy (programStatus=working)' },
  );
  assert.deepEqual(
    classifyOrcaAgentActivity({ state: 'done', stateStartedAt: doneAt, programStatus: { state: 'working', observedAt: doneAt + 100 } }),
    { busy: true, reason: 'Agent busy (programStatus=working)' },
  );
});

test('fresh blocked programStatus and missing timestamps still block readiness while >5s stale blocked clears', async t => {
  const doneAt = 1_796_135_000_000;
  for (const kind of ['permission', 'question', 'auth'] as const) {
    // Fresh (observedAt >= stateStartedAt) blocks.
    assert.deepEqual(
      classifyOrcaAgentActivity({ state: 'done', stateStartedAt: doneAt, programStatus: { state: 'blocked', kind, observedAt: doneAt } }),
      { busy: true, reason: `Agent blocked (programStatus=blocked:${kind})` },
    );
    // Within 5-second hook/PTY ordering guard still blocks.
    assert.deepEqual(
      classifyOrcaAgentActivity({ state: 'done', stateStartedAt: doneAt, programStatus: { state: 'blocked', kind, observedAt: doneAt - 4_999 } }),
      { busy: true, reason: `Agent blocked (programStatus=blocked:${kind})` },
    );
    // Missing observedAt fails closed and blocks.
    assert.deepEqual(
      classifyOrcaAgentActivity({ state: 'done', stateStartedAt: doneAt, programStatus: { state: 'blocked', kind } }),
      { busy: true, reason: `Agent blocked (programStatus=blocked:${kind})` },
    );
    // Strictly older than 5-second guard before doneAt is stale and does not block.
    assert.deepEqual(
      classifyOrcaAgentActivity({ state: 'done', stateStartedAt: doneAt, programStatus: { state: 'blocked', kind, observedAt: doneAt - 5_001 } }),
      { busy: false },
    );
  }
  const { service, state } = slotProbeFixture(t, { paneKey: 'wave:root' });
  state.agents = [{
    state: 'done',
    stateStartedAt: doneAt,
    programStatus: { state: 'blocked', kind: 'permission', observedAt: doneAt + 50 },
    paneKey: 'wave:root',
  }];
  assert.deepEqual(await service.probeSlot(probeMailbox), {
    busy: true,
    ready: false,
    reason: 'Agent blocked (programStatus=blocked:permission)',
  });
});

test('specific deferral reasons propagate for root busy, stale vs live blocked, child busy, unverifiable terminal, and tui-idle timeout', async t => {
  const root = directory(t);
  const { runner, state } = fakeOrcaWorkspace(root, [{ ...probeTerminal, preview: '> ' }]);
  const doneAt = 1_796_135_000_000;

  // 1. Root busy agent.
  state.agents = [{ state: 'working', paneKey: 'wave:root' }];
  assert.deepEqual(await checkOrcaWorkspaceIdle(runner, 'orca', root), {
    idle: false,
    reason: 'Agent busy (state=working)',
  });

  // 2. Live blocked vs stale blocked.
  state.agents = [{
    state: 'done',
    stateStartedAt: doneAt,
    programStatus: { state: 'blocked', kind: 'auth', observedAt: doneAt },
    paneKey: 'wave:root',
  }];
  assert.deepEqual(await checkOrcaWorkspaceIdle(runner, 'orca', root), {
    idle: false,
    reason: 'Agent blocked (programStatus=blocked:auth)',
  });
  state.agents = [{
    state: 'done',
    stateStartedAt: doneAt,
    programStatus: { state: 'blocked', kind: 'auth', observedAt: doneAt - 10_000 },
    paneKey: 'wave:root',
  }];
  assert.deepEqual(await checkOrcaWorkspaceIdle(runner, 'orca', root), { idle: true, reason: undefined });

  // 3. Unverifiable terminal count.
  state.unverifiableTerminalCount = 2;
  assert.deepEqual(await checkOrcaWorkspaceIdle(runner, 'orca', root), {
    idle: false,
    reason: 'Workspace has unverifiable terminals (2)',
  });
  state.unverifiableTerminalCount = 0;

  // 4. Child worktree busy agent.
  state.children = [{
    path: join(root, 'worker-child'),
    worktreeId: 'wt-worker-child',
    unverifiableTerminalCount: 0,
    agents: [{ state: 'working', parentPaneKey: 'wave:root' }],
    terminals: [{ ...probeTerminal, handle: 'term-child', tabId: 'child' }],
  }];
  assert.deepEqual(await checkOrcaWorkspaceIdle(runner, 'orca', root), {
    idle: false,
    reason: 'Child worktree worker-child: Agent busy (state=working)',
  });
  state.children = [];

  // 5. tui-idle timeout.
  state.waitOk = false;
  assert.deepEqual(await checkOrcaWorkspaceIdle(runner, 'orca', root), {
    idle: false,
    reason: `Terminal ${probeTerminal.handle} did not reach tui-idle`,
  });
});

test('rotate, spawn-unbound, and orca-spawn default launches use native agent launch without --prompt and verify delivery via terminal send --wait-submit 15', async t => {
  // 1. Admission predicate sanity checks.
  assert.equal(canUseNativeOrcaAgentLaunch({}), true);
  assert.equal(canUseNativeOrcaAgentLaunch({ agent: 'claude', interactiveCommand: 'claude --dangerously-skip-permissions' }), true);
  assert.equal(canUseNativeOrcaAgentLaunch({ agent: 'codex', interactiveCommand: 'codex  --dangerously-bypass-approvals-and-sandbox' }), true);
  assert.equal(canUseNativeOrcaAgentLaunch({ agent: 'antigravity', interactiveCommand: 'agy --model custom' }), false);
  assert.equal(canUseNativeOrcaAgentLaunch({ agent: 'antigravity', sessionId: 'conv-1' }), false);
  assert.equal(canUseNativeOrcaAgentLaunch({ agent: 'claude', resumeCommand: 'claude --resume {sessionId}' }), false);

  // 2. spawn-unbound + rotate via WakeupRedriveService.
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const { runner: baseRunner, state } = fakeOrcaWorkspace(root);
  const fencedAtLaunch: boolean[] = [];
  const runner: CommandRunner = async request => {
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      fencedAtLaunch.push(new MailboxStore(store.path).getWakeTarget('stream:native')?.deliveryInDoubt === true);
    }
    return baseRunner(request);
  };
  const service = new WakeupRedriveService({ store, flushIntervalMs: 100_000, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
  t.after(() => service.stop());

  store.enqueue([alert('unbound-1')], {
    mailboxId: 'stream:native',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { workspacePath: root, agent: 'codex' },
    },
  });
  const first = await service.flushMailbox('stream:native', { force: true });
  assert.equal(first.woke, true, first.reason);
  assert.equal(store.getWakeTarget('stream:native')?.driverConfig?.terminalHandle, 'term-new-1');

  const lease = store.check({ mailboxId: 'stream:native' });
  store.ack(lease.deliveryId!, 'stream:native');
  store.enqueue([alert('rotate-2')], { mailboxId: 'stream:native' });
  const second = await service.flushMailbox('stream:native', { force: true });
  assert.equal(second.woke, true, second.reason);
  assert.equal(second.rotated, true);
  assert.equal(store.getWakeTarget('stream:native')?.driverConfig?.terminalHandle, 'term-new-2');
  assert.deepEqual(fencedAtLaunch, [true, true]);
  assert.equal(agentLaunches(state.calls).length, 2);
  for (const call of agentLaunches(state.calls)) {
    assert.equal(call.args[call.args.indexOf('--agent') + 1], 'codex');
    assert.equal(call.args[call.args.indexOf('--surface') + 1], 'terminal');
    assert.equal(call.args.includes('--prompt'), false);
  }
  assert.equal(state.calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'create'), false);
  const sends = terminalSends(state.calls);
  assert.equal(sends.length, 2);
  assert.equal(sends[0].args[sends[0].args.indexOf('--terminal') + 1], 'term-new-1');
  assert.equal(sends[1].args[sends[1].args.indexOf('--terminal') + 1], 'term-new-2');
  for (const send of sends) {
    assert.ok(send.args.includes('--enter'));
    assert.equal(send.args[send.args.indexOf('--wait-submit') + 1], '15');
    assert.match(textOf(send), /dealer inbox check --mailbox stream:native --json/);
  }

  // 3. orca-spawn default interactive launch.
  const spawnPath = join(root, 'spawn-wt');
  const { runner: spawnWorkspaceRunner, state: spawnState } = fakeOrcaWorkspace(spawnPath);
  const spawnCalls: CommandRequest[] = [];
  const spawnRunner: CommandRunner = async request => {
    spawnCalls.push(request);
    if (request.args[0] === 'worktree' && request.args[1] === 'create') {
      return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: `repo::${spawnPath}` } } }) };
    }
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      assert.equal(request.args.includes('--prompt'), false);
      assert.equal(new MailboxStore(store.path).getWakeTarget('task:native-spawn')?.deliveryInDoubt, true);
      spawnState.terminals.push({ handle: 'term-spawn-native', connected: true, writable: true, agentIdentity: 'claude', preview: '> ', tabId: 'term-spawn-native', leafId: 'root' });
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            outcome: { kind: 'terminal', handle: 'term-spawn-native' },
          },
        }),
      };
    }
    return spawnWorkspaceRunner(request);
  };
  const spawnReceipt = await createOrcaSpawnExecutorPlugin({
    store,
    commandRunner: spawnRunner,
    cwd: root,
    noParent: true,
    interactive: true,
    agent: 'claude',
  }).execute([alert('native-spawn')], {} as ExecutionContext);
  assert.equal(spawnReceipt.woke, true);
  assert.equal(store.getWakeTarget('task:native-spawn')?.driverConfig?.terminalHandle, 'term-spawn-native');
  assert.equal(agentLaunches(spawnCalls).length, 1);
  assert.equal(agentLaunches(spawnCalls)[0].args.includes('--prompt'), false);
  assert.equal(spawnCalls.some(call => call.args[0] === 'terminal' && call.args[1] === 'create'), false);
  const spawnSends = terminalSends(spawnCalls);
  assert.equal(spawnSends.length, 1);
  assert.equal(spawnSends[0].args[spawnSends[0].args.indexOf('--terminal') + 1], 'term-spawn-native');
  assert.equal(spawnSends[0].args[spawnSends[0].args.indexOf('--wait-submit') + 1], '15');
  assert.match(textOf(spawnSends[0]), /task:native-spawn/);
});

test('custom interactiveCommand and sessionId resume retain terminal create plus terminal send path', async t => {
  for (const mode of ['custom-command', 'session-resume'] as const) {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner, state } = fakeOrcaWorkspace(root);
    const service = new WakeupRedriveService({ store, flushIntervalMs: 100_000, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
    t.after(() => service.stop());
    const mailboxId = `stream:${mode}`;
    store.enqueue([alert(mode)], {
      mailboxId,
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: mode === 'custom-command' ? 1 : undefined,
        driverConfig: {
          workspacePath: root,
          agent: 'claude',
          ...(mode === 'custom-command'
            ? { interactiveCommand: 'claude --dangerously-skip-permissions --model opus' }
            : { sessionId: 'sess-keep' }),
        },
      },
    });
    const delivered = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(delivered.woke, true, delivered.reason);
    assert.equal(agentLaunches(state.calls).length, 0);
    assert.equal(state.calls.filter(call => call.args[0] === 'terminal' && call.args[1] === 'create').length, 1);
    assert.equal(terminalSends(state.calls).length, 1);
  }
});

test('launchNativeOrcaAgentTerminal classifies valid, refusal, and uncertain/invalid outcomes without terminal create fallback', async t => {
  // 1. Direct unit checks on launchNativeOrcaAgentTerminal arguments & receipt validation.
  let observedArgs: readonly string[] = [];
  const valid = await launchNativeOrcaAgentTerminal(
    async request => {
      observedArgs = request.args;
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { outcome: { kind: 'terminal', handle: ' term-ok-1 ' } },
        }),
      };
    },
    'orca',
    '/workspace',
    undefined,
    { agent: 'antigravity' },
  );
  assert.equal(valid.handle, 'term-ok-1');
  assert.deepEqual(observedArgs, [
    'agent', 'launch', '--agent', 'antigravity', '--worktree', 'path:/workspace', '--surface', 'terminal', '--json',
  ]);
  assert.equal(observedArgs.includes('--prompt'), false);

  await assert.rejects(
    launchNativeOrcaAgentTerminal(
      async () => ({
        stdout: JSON.stringify({ ok: false, error: { code: 'selector_not_found', message: 'missing' } }),
        exitCode: 1,
      }),
      'orca',
      '/workspace',
      undefined,
      { agent: 'antigravity' },
    ),
    OrcaTerminalLaunchRejectedError,
  );
  // Uncertain ok:false carrying operationId must NOT be treated as a safe pre-effect refusal.
  await assert.rejects(
    launchNativeOrcaAgentTerminal(
      async () => ({
        stdout: JSON.stringify({
          ok: false,
          error: { code: 'reply_lost', data: { operationId: 'op-123' } },
        }),
        exitCode: 1,
      }),
      'orca',
      '/workspace',
      undefined,
      { agent: 'antigravity' },
    ),
    error => !(error instanceof OrcaTerminalLaunchRejectedError) && /uncertain/i.test(String(error)),
  );
  for (const [stdout, pattern] of [
    [JSON.stringify({ ok: true, result: { outcome: { kind: 'terminal', handle: '' } } }), /returned no terminal handle/],
    [JSON.stringify({ ok: true, result: { outcome: { kind: 'chat', handle: 'chat-1' } } }), /did not start a terminal/],
    ['not-json', /invalid JSON/],
  ] as const) {
    await assert.rejects(
      launchNativeOrcaAgentTerminal(
        async () => ({ stdout }),
        'orca',
        '/workspace',
        undefined,
        { agent: 'antigravity' },
      ),
      error => !(error instanceof OrcaTerminalLaunchRejectedError) && pattern.test(String(error)),
    );
  }

  // 2. End-to-end redrive check: refusal defers without fence; uncertain/malformed/invalid outcomes fence without terminal create fallback.
  for (const scenario of [
    'refusal',
    'missing-handle',
    'non-terminal-kind',
    'uncertain-op-id',
    'malformed-json',
  ] as const) {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner: baseRunner, state } = fakeOrcaWorkspace(root);
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'agent' && request.args[1] === 'launch') {
        assert.equal(request.args.includes('--prompt'), false);
        state.calls.push(request);
        if (scenario === 'refusal') {
          return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: { code: 'account_gate', message: 'not logged in' } }) };
        }
        if (scenario === 'missing-handle') {
          return {
            stdout: JSON.stringify({
              ok: true,
              result: { outcome: { kind: 'terminal', handle: '   ' } },
            }),
          };
        }
        if (scenario === 'uncertain-op-id') {
          return {
            exitCode: 1,
            stdout: JSON.stringify({
              ok: false,
              error: { code: 'reply_lost', data: { operationId: 'op-uncertain-1' } },
            }),
          };
        }
        if (scenario === 'malformed-json') {
          return { stdout: '{not-json' };
        }
        return {
          stdout: JSON.stringify({
            ok: true,
            result: { outcome: { kind: 'chat', handle: 'chat-1' } },
          }),
        };
      }
      return baseRunner(request);
    };
    const service = new WakeupRedriveService({ store, flushIntervalMs: 100_000, drivers: createTestWakeupDrivers({ commandRunner: runner }) });
    t.after(() => service.stop());
    const mailboxId = `stream:${scenario}`;
    store.enqueue([alert(scenario)], {
      mailboxId,
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { workspacePath: root, agent: 'antigravity' },
      },
    });
    const result = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(result.woke, false);
    assert.equal(
      state.calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'create'),
      false,
      'must never silently fall back to terminal create',
    );
    const target = store.getWakeTarget(mailboxId)!;
    if (scenario === 'refusal') {
      assert.equal(target.deliveryInDoubt, undefined);
      assert.equal(target.pendingWake, true);
      assert.equal(target.attemptCount, 1);
    } else {
      assert.equal(target.deliveryInDoubt, true);
      assert.equal(target.pendingWake, false);
      assert.equal(
        target.pendingDelivery,
        undefined,
        'unconfirmed native launch uses a launch fence without pendingDelivery so batch claims cannot clear it',
      );
    }
  }
});

test('unresolved native agent launch stays fenced across consumer check/ack and store restart', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const { runner: baseRunner, state } = fakeOrcaWorkspace(root, [
    { handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ' },
  ]);
  let launchStarted!: () => void;
  const started = new Promise<void>(resolve => {
    launchStarted = resolve;
  });
  let releaseLaunch!: (result: { stdout: string; exitCode?: number }) => void;
  const launchGate = new Promise<{ stdout: string; exitCode?: number }>(resolve => {
    releaseLaunch = resolve;
  });
  let launchCalls = 0;
  const runner: CommandRunner = async request => {
    if (request.args[0] === 'agent' && request.args[1] === 'launch') {
      assert.equal(request.args.includes('--prompt'), false);
      launchCalls += 1;
      state.calls.push(request);
      launchStarted();
      return launchGate;
    }
    return baseRunner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());
  const mailboxId = 'stream:launch-fence';

  store.upsertWakeTarget(mailboxId, {
    driver: 'orca-terminal',
    coalesceMs: 0,
    rotateAfterWaves: 1,
    completedWaves: 1,
    driverConfig: { workspacePath: root, terminalHandle: 'term-old', agent: 'antigravity' },
  });
  store.enqueue([alert('wave-2')], { mailboxId });

  const flushPromise = service.flushMailbox(mailboxId, { force: true });
  await started;

  // Consumer claims and acks the queued batch while the native launch receipt is still pending.
  const inflightTarget = store.getWakeTarget(mailboxId)!;
  assert.equal(inflightTarget.deliveryInDoubt, true);
  assert.equal(inflightTarget.pendingDelivery, undefined);
  const lease = store.check({ mailboxId });
  assert.equal(lease.items.length, 1);
  store.ack(lease.deliveryId!, mailboxId);

  const afterConsumerAck = store.getWakeTarget(mailboxId)!;
  assert.equal(afterConsumerAck.deliveryInDoubt, true, 'consumer batch check/ack must not clear an unresolved launch fence');
  assert.equal(afterConsumerAck.pendingDelivery, undefined);
  assert.equal(afterConsumerAck.driverConfig?.terminalHandle, 'term-old');

  // Native launch receipt is lost/malformed (uncertain outcome with operationId).
  releaseLaunch({
    exitCode: 1,
    stdout: JSON.stringify({ ok: false, error: { code: 'reply_lost', data: { operationId: 'op-lost-1' } } }),
  });
  const flushed = await flushPromise;
  assert.equal(flushed.woke, false);

  const parked = store.getWakeTarget(mailboxId)!;
  assert.equal(parked.deliveryInDoubt, true);
  assert.equal(parked.pendingDelivery, undefined);
  assert.equal(parked.pendingWake, false);
  assert.equal(parked.driverConfig?.terminalHandle, 'term-old');
  assert.equal(store.getWakeTarget('terminal:term-new-1'), undefined);

  // Simulated daemon restart must preserve the unresolved launch fence and block subsequent launches.
  const restartedStore = new MailboxStore(store.path);
  const restartedTarget = restartedStore.getWakeTarget(mailboxId)!;
  assert.equal(restartedTarget.deliveryInDoubt, true);
  assert.equal(restartedTarget.pendingDelivery, undefined);
  assert.equal(restartedTarget.pendingWake, false);

  const restartedService = new WakeupRedriveService({
    store: restartedStore,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => restartedService.stop());
  restartedStore.enqueue([alert('wave-3')], { mailboxId });
  const afterRestartFlush = await restartedService.flushMailbox(mailboxId, { force: true });
  assert.equal(afterRestartFlush.woke, false);
  assert.equal(launchCalls, 1, 'subsequent mail after restart must not launch a duplicate tab while launch fence is unresolved');
});

test('delayed native agent launch receipt preserves post-launch ack and still rotates on the next wave', async t => {
  const root = directory(t);
  const store = new MailboxStore(join(root, 'mailbox.json'));
  const { runner: baseRunner, state } = fakeOrcaWorkspace(root, [
    { handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ' },
  ]);
  let firstLaunchStarted!: () => void;
  const started = new Promise<void>(resolve => {
    firstLaunchStarted = resolve;
  });
  let releaseFirstLaunch!: () => void;
  const firstLaunchGate = new Promise<void>(resolve => {
    releaseFirstLaunch = resolve;
  });
  let firstLaunchSeen = false;
  let retiredHandleAtClose: string | undefined;
  let terminalHandleAtClose: string | undefined;
  let completedWavesAtClose: number | undefined;
  const mailboxId = 'stream:delayed-rotate';

  const runner: CommandRunner = async request => {
    if (request.args[0] === 'agent' && request.args[1] === 'launch' && !firstLaunchSeen) {
      firstLaunchSeen = true;
      firstLaunchStarted();
      await firstLaunchGate;
      return baseRunner(request);
    }
    if (request.args[0] === 'terminal' && request.args[1] === 'close' && retiredHandleAtClose === undefined) {
      const targetAtClose = store.getWakeTarget(mailboxId)!;
      retiredHandleAtClose = targetAtClose.driverConfig?.retiredTerminalHandle as string | undefined;
      terminalHandleAtClose = targetAtClose.driverConfig?.terminalHandle as string | undefined;
      completedWavesAtClose = targetAtClose.completedWaves;
    }
    return baseRunner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());

  store.upsertWakeTarget(mailboxId, {
    driver: 'orca-terminal',
    coalesceMs: 0,
    rotateAfterWaves: 1,
    completedWaves: 1,
    driverConfig: { workspacePath: root, terminalHandle: 'term-old', agent: 'antigravity' },
  });
  const wave2Message = alert('wave-2');
  store.enqueue([wave2Message], { mailboxId });

  const firstRotatePromise = service.flushMailbox(mailboxId, { force: true });
  await started;

  // Fast consumer claims and acknowledges wave-2 while the native launch RPC is still in flight.
  const lease = store.check({ mailboxId });
  assert.equal(lease.items.length, 1);
  store.ack(lease.deliveryId!, mailboxId);
  assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, true);
  assert.equal(store.getWakeTarget(mailboxId)?.completedWaves, 2);

  releaseFirstLaunch();
  const firstRotated = await firstRotatePromise;
  assert.equal(firstRotated.woke, true, firstRotated.reason);
  assert.equal(firstRotated.rotated, true);

  // Rotation settlement committed handle, retirement, session pinning, and preserved the post-launch ack.
  assert.equal(terminalHandleAtClose, 'term-new-1');
  assert.equal(retiredHandleAtClose, 'term-old');
  assert.equal(completedWavesAtClose, 1);

  const settled = store.getWakeTarget(mailboxId)!;
  assert.equal(settled.driverConfig?.terminalHandle, 'term-new-1');
  assert.equal(settled.driverConfig?.retiredTerminalHandle, undefined);
  assert.equal(settled.completedWaves, 1, 'post-launch ack must be preserved instead of reset to 0');
  assert.equal(settled.deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('terminal:term-new-1')?.driverConfig?.terminalHandle, 'term-new-1');

  // Next queued wave must rotate again instead of reusing term-new-1.
  store.enqueue([alert('wave-3')], { mailboxId });
  const secondRotated = await service.flushMailbox(mailboxId, { force: true });
  assert.equal(secondRotated.woke, true, secondRotated.reason);
  assert.equal(secondRotated.rotated, true);
  assert.equal(store.getWakeTarget(mailboxId)?.driverConfig?.terminalHandle, 'term-new-2');
  assert.equal(store.getWakeTarget(mailboxId)?.completedWaves, 0);
  assert.equal(agentLaunches(state.calls).length, 2);
  assert.equal(sendsTo(state.calls, 'term-new-1').length, 1);
  assert.equal(sendsTo(state.calls, 'term-new-2').length, 1);
});

test('native launch followed by missing turn_started (Eligibility Check EOF) parks deliveryInDoubt with pendingDelivery on committed handle', async t => {
  // Reproduces Dec 4 stream:inbox incident: `agy` launches cleanly, accepts bytes into PTY,
  // then fails Eligibility Check EOF and resets to blank `>` without emitting `turn_started`.
  const eofSendReceipt = {
    ok: true,
    result: {
      send: {
        accepted: true,
        requestId: 'req-eligibility-eof',
        prompt: {
          provider: 'antigravity',
          observation: 'supported',
          stages: ['input_accepted'],
        },
      },
    },
  };

  // 1. WakeupRedriveService (`stream:inbox`): parks deliveryInDoubt + pendingDelivery on committed handle, no duplicate tab, self-heals on consumer claim.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner: baseRunner, state } = fakeOrcaWorkspace(root);
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'terminal' && request.args[1] === 'send') {
        state.calls.push(request);
        return { stdout: JSON.stringify(eofSendReceipt) };
      }
      return baseRunner(request);
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    const mailboxId = 'stream:inbox';
    store.enqueue([alert('REQ-20261204-b53b')], {
      mailboxId,
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { workspacePath: root, agent: 'antigravity' },
      },
    });

    const flushed = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(flushed.woke, false);
    assert.match(flushed.reason ?? '', /Orca prompt turn not observed/);

    const parked = store.getWakeTarget(mailboxId)!;
    assert.equal(parked.driverConfig?.terminalHandle, 'term-new-1', 'launched terminal handle stays committed');
    assert.equal(parked.deliveryInDoubt, true, 'missing turn_started must fence instead of silently clearing pendingWake');
    assert.equal(parked.pendingWake, false);
    assert.ok(parked.pendingDelivery, 'pointer fence records pendingDelivery for #43 consumer self-heal');
    assert.equal(parked.pendingDelivery.bindingRevision, parked.bindingRevision);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(agentLaunches(state.calls)[0].args.includes('--prompt'), false);
    assert.equal(terminalSends(state.calls).length, 1);
    assert.equal(terminalSends(state.calls)[0].args[terminalSends(state.calls)[0].args.indexOf('--wait-submit') + 1], '15');

    // Subsequent forced flush must NOT open a duplicate tab or blindly resend while fenced.
    const blocked = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(blocked.woke, false);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(terminalSends(state.calls).length, 1);

    // #43 self-heal: consumer claiming the recorded batch clears the fence and pins the committed session.
    const claimed = store.check({ mailboxId });
    assert.equal(claimed.items.length, 1);
    const healed = store.getWakeTarget(mailboxId)!;
    assert.equal(healed.deliveryInDoubt, undefined);
    assert.equal(healed.pendingDelivery, undefined);
    assert.equal(store.getWakeTarget('terminal:term-new-1')?.driverConfig?.terminalHandle, 'term-new-1');
  }

  // 2. orca-spawn (`task:eligibility-eof`): identical verified delivery fence on committed handle.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const spawnPath = join(root, 'spawn-eof');
    const { runner: workspaceRunner, state } = fakeOrcaWorkspace(spawnPath);
    const calls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      calls.push(request);
      if (request.args[0] === 'worktree' && request.args[1] === 'create') {
        return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: `repo::${spawnPath}` } } }) };
      }
      if (request.args[0] === 'terminal' && request.args[1] === 'send') {
        return { stdout: JSON.stringify(eofSendReceipt) };
      }
      return workspaceRunner(request);
    };

    const receipt = await createOrcaSpawnExecutorPlugin({
      store,
      commandRunner: runner,
      cwd: root,
      noParent: true,
      interactive: true,
      agent: 'antigravity',
    }).execute([alert('eligibility-eof')], {} as ExecutionContext);

    assert.equal(receipt.woke, false);
    assert.match(String(receipt.reason), /Orca prompt turn not observed/);
    const parked = store.getWakeTarget('task:eligibility-eof')!;
    assert.equal(parked.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(parked.deliveryInDoubt, true);
    assert.equal(parked.pendingWake, false);
    assert.ok(parked.pendingDelivery);
    assert.equal(agentLaunches(calls).length, 1);
    assert.equal(agentLaunches(calls)[0].args.includes('--prompt'), false);
    assert.equal(terminalSends(calls).length, 1);
    assert.equal(state.created, 1);
  }
});

test('orca-spawn native launch commits handle and delivers on same terminal across immediate and deferred tui-idle', async t => {
  // 1. Fresh tab becomes idle immediately -> commits handle, clears launch fence, verifies delivery via terminal send.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const spawnPath = join(root, 'spawn-native-idle');
    const { runner: workspaceRunner, state } = fakeOrcaWorkspace(spawnPath);
    const calls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      calls.push(request);
      if (request.args[0] === 'worktree' && request.args[1] === 'create') {
        return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: `repo::${spawnPath}` } } }) };
      }
      if (request.args[0] === 'agent' && request.args[1] === 'launch') {
        assert.equal(request.args.includes('--prompt'), false);
        state.terminals.push({ handle: 'term-spawn-native-idle', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ', tabId: 'term-spawn-native-idle', leafId: 'root' });
        return {
          stdout: JSON.stringify({
            ok: true,
            result: { outcome: { kind: 'terminal', handle: 'term-spawn-native-idle' } },
          }),
        };
      }
      return workspaceRunner(request);
    };

    const receipt = await createOrcaSpawnExecutorPlugin({
      store,
      commandRunner: runner,
      cwd: root,
      noParent: true,
      interactive: true,
      agent: 'antigravity',
    }).execute([alert('spawn-native-idle')], {} as ExecutionContext);

    assert.equal(receipt.woke, true);
    const target = store.getWakeTarget('task:spawn-native-idle')!;
    assert.equal(target.driverConfig?.terminalHandle, 'term-spawn-native-idle');
    assert.equal(target.deliveryInDoubt, undefined);
    assert.equal(target.pendingWake, false);
    assert.equal(agentLaunches(calls).length, 1);
    assert.equal(calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'create'), false);
    const sends = terminalSends(calls);
    assert.equal(sends.length, 1);
    assert.equal(sends[0].args[sends[0].args.indexOf('--terminal') + 1], 'term-spawn-native-idle');
    assert.equal(sends[0].args[sends[0].args.indexOf('--wait-submit') + 1], '15');
    assert.match(textOf(sends[0]), /task:spawn-native-idle/);
  }

  // 2. Fresh tab not yet idle -> commits handle, clears launch fence, retains pendingWake, redrive finishes on same handle.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const spawnPath = join(root, 'spawn-native-wait');
    const { runner: workspaceRunner, state } = fakeOrcaWorkspace(spawnPath);
    state.waitOk = false;
    const calls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      calls.push(request);
      if (request.args[0] === 'worktree' && request.args[1] === 'create') {
        return { stdout: JSON.stringify({ ok: true, result: { worktree: { path: spawnPath, worktreeId: `repo::${spawnPath}` } } }) };
      }
      if (request.args[0] === 'agent' && request.args[1] === 'launch') {
        assert.equal(request.args.includes('--prompt'), false);
        state.terminals.push({ handle: 'term-spawn-native-wait', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ', tabId: 'term-spawn-native-wait', leafId: 'root' });
        return {
          stdout: JSON.stringify({
            ok: true,
            result: { outcome: { kind: 'terminal', handle: 'term-spawn-native-wait' } },
          }),
        };
      }
      return workspaceRunner(request);
    };

    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    const receipt = await createOrcaSpawnExecutorPlugin({
      store,
      wakeup: service,
      commandRunner: runner,
      cwd: root,
      noParent: true,
      interactive: true,
      agent: 'antigravity',
    }).execute([alert('spawn-native-wait')], {} as ExecutionContext);

    assert.equal(receipt.woke, false);
    const targetAfterSpawn = store.getWakeTarget('task:spawn-native-wait')!;
    assert.equal(targetAfterSpawn.driverConfig?.terminalHandle, 'term-spawn-native-wait');
    assert.equal(targetAfterSpawn.deliveryInDoubt, undefined);
    assert.equal(targetAfterSpawn.pendingWake, true);
    assert.equal(terminalSends(calls).length, 0);

    state.waitOk = true;
    const redriven = await service.flushMailbox('task:spawn-native-wait', { force: true });
    assert.equal(redriven.woke, true, redriven.reason);
    assert.equal(agentLaunches(calls).length, 1, 'redrive must reuse the committed handle without a second launch');
    assert.equal(calls.some(call => call.args[0] === 'terminal' && call.args[1] === 'create'), false);
    const sends = terminalSends(calls);
    assert.equal(sends.length, 1);
    assert.equal(sends[0].args[sends[0].args.indexOf('--terminal') + 1], 'term-spawn-native-wait');
    assert.equal(sends[0].args[sends[0].args.indexOf('--wait-submit') + 1], '15');
    assert.equal(store.getWakeTarget('task:spawn-native-wait')?.pendingWake, false);
    assert.equal(store.getWakeTarget('task:spawn-native-wait')?.deliveryInDoubt, undefined);
  }
});

test('WakeupRedriveService uses native launch without --prompt plus verified terminal send across rotate, spawn-unbound, recover-absent, and reuse-create', async t => {
  // 1. rotate + immediate idle -> commits handle, retires old tab, sends pointer & pins session.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner, state } = fakeOrcaWorkspace(root, [
      { handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ', tabId: 'old', leafId: 'root' },
    ]);
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.upsertWakeTarget('stream:rot-native-idle', {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath: root, terminalHandle: 'term-old', agent: 'antigravity' },
    });
    store.enqueue([alert('rot-native-1')], { mailboxId: 'stream:rot-native-idle' });

    const flushed = await service.flushMailbox('stream:rot-native-idle', { force: true });
    assert.equal(flushed.woke, true, flushed.reason);
    assert.equal(flushed.rotated, true);
    const settled = store.getWakeTarget('stream:rot-native-idle')!;
    assert.equal(settled.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(settled.driverConfig?.retiredTerminalHandle, undefined);
    assert.equal(settled.completedWaves, 0);
    assert.equal(settled.deliveryInDoubt, undefined);
    assert.equal(settled.pendingWake, false);
    assert.equal(store.getWakeTarget('terminal:term-new-1')?.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'close' && c.args.includes('term-old')), true);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'create'), false);
    const sends = terminalSends(state.calls);
    assert.equal(sends.length, 1);
    assert.equal(sends[0].args[sends[0].args.indexOf('--terminal') + 1], 'term-new-1');
  }

  // 2. rotate + not-idle -> commits handle, retires old tab, defers with rotated: true, next flush delivers on same handle.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner: baseRunner, state } = fakeOrcaWorkspace(root, [
      { handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ', tabId: 'old', leafId: 'root' },
    ]);
    let failNewTabWait = true;
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'terminal' && request.args[1] === 'wait' && request.args.includes('term-new-1') && failNewTabWait) {
        state.calls.push(request);
        return { stdout: JSON.stringify({ ok: false }) };
      }
      return baseRunner(request);
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.upsertWakeTarget('stream:rot-native-wait', {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      completedWaves: 1,
      driverConfig: { workspacePath: root, terminalHandle: 'term-old', agent: 'antigravity' },
    });
    store.enqueue([alert('rot-native-wait-1')], { mailboxId: 'stream:rot-native-wait' });

    const deferred = await service.flushMailbox('stream:rot-native-wait', { force: true });
    assert.equal(deferred.woke, false);
    assert.equal(deferred.rotated, true);
    const afterDefer = store.getWakeTarget('stream:rot-native-wait')!;
    assert.equal(afterDefer.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(afterDefer.driverConfig?.retiredTerminalHandle, undefined);
    assert.equal(afterDefer.deliveryInDoubt, undefined);
    assert.equal(afterDefer.pendingWake, true);
    assert.equal(afterDefer.attemptCount, 1);
    assert.equal(afterDefer.completedWaves, 0);
    assert.equal(terminalSends(state.calls).length, 0);

    failNewTabWait = false;
    const delivered = await service.flushMailbox('stream:rot-native-wait', { force: true });
    assert.equal(delivered.woke, true, delivered.reason);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'create'), false);
    const sends = terminalSends(state.calls);
    assert.equal(sends.length, 1);
    assert.equal(sends[0].args[sends[0].args.indexOf('--terminal') + 1], 'term-new-1');
    assert.equal(store.getWakeTarget('terminal:term-new-1')?.driverConfig?.terminalHandle, 'term-new-1');
  }

  // 3. spawn-unbound + not-idle -> redrive delivers on committed handle.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner, state } = fakeOrcaWorkspace(root);
    state.waitOk = false;
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.enqueue([alert('unbound-native-1')], {
      mailboxId: 'stream:unbound-native',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { workspacePath: root, agent: 'codex' },
      },
    });
    const first = await service.flushMailbox('stream:unbound-native', { force: true });
    assert.equal(first.woke, false);
    assert.equal(store.getWakeTarget('stream:unbound-native')?.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(store.getWakeTarget('stream:unbound-native')?.deliveryInDoubt, undefined);
    assert.equal(store.getWakeTarget('stream:unbound-native')?.pendingWake, true);

    state.waitOk = true;
    const second = await service.flushMailbox('stream:unbound-native', { force: true });
    assert.equal(second.woke, true, second.reason);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(terminalSends(state.calls).length, 1);
    assert.equal(terminalSends(state.calls)[0].args[terminalSends(state.calls)[0].args.indexOf('--terminal') + 1], 'term-new-1');
  }

  // 4. recover-absent + immediate idle -> commits new handle and sends pointer without second tab.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner, state } = fakeOrcaWorkspace(root);
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.upsertWakeTarget('stream:recover-native', {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { workspacePath: root, terminalHandle: 'term-gone', agent: 'antigravity' },
    });
    store.enqueue([alert('recover-native-1')], { mailboxId: 'stream:recover-native' });

    const flushed = await service.flushMailbox('stream:recover-native', { force: true });
    assert.equal(flushed.woke, true, flushed.reason);
    assert.equal(store.getWakeTarget('stream:recover-native')?.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(store.getWakeTarget('stream:recover-native')?.deliveryInDoubt, undefined);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'create'), false);
    assert.equal(terminalSends(state.calls).length, 1);
    assert.equal(terminalSends(state.calls)[0].args[terminalSends(state.calls)[0].args.indexOf('--terminal') + 1], 'term-new-1');
  }

  // 5. reuse -> create (non-dedicated unbound target) + immediate idle -> commits handle and sends pointer.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner, state } = fakeOrcaWorkspace(root);
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.enqueue([alert('reuse-create-native-1')], {
      mailboxId: 'stream:reuse-create-native',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { workspacePath: root, agent: 'antigravity' },
      },
    });

    const flushed = await service.flushMailbox('stream:reuse-create-native', { force: true });
    assert.equal(flushed.woke, true, flushed.reason);
    assert.equal(store.getWakeTarget('stream:reuse-create-native')?.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(store.getWakeTarget('stream:reuse-create-native')?.deliveryInDoubt, undefined);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'create'), false);
    assert.equal(terminalSends(state.calls).length, 1);
    assert.equal(terminalSends(state.calls)[0].args[terminalSends(state.calls)[0].args.indexOf('--terminal') + 1], 'term-new-1');
  }
});

test('native agent launch defers cleanly on fresh-tab idle wait error and respects concurrent rebind', async t => {
  // 1. Transient error thrown by waitFreshTabIdle after commitWakeLaunch must defer cleanly, never misclassify as consumer-confirmed.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner: baseRunner, state } = fakeOrcaWorkspace(root);
    let throwWaitOnce = true;
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'terminal' && request.args[1] === 'wait' && throwWaitOnce) {
        throwWaitOnce = false;
        state.calls.push(request);
        throw new Error('transient ipc disconnect');
      }
      return baseRunner(request);
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.enqueue([alert('native-transient-1')], {
      mailboxId: 'stream:native-transient',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { workspacePath: root, agent: 'antigravity' },
      },
    });

    const failedWait = await service.flushMailbox('stream:native-transient', { force: true });
    assert.equal(failedWait.woke, false);
    assert.match(failedWait.reason ?? '', /transient ipc disconnect/);
    assert.doesNotMatch(failedWait.reason ?? '', /Wake delivery already confirmed by consumer/);
    const afterFailure = store.getWakeTarget('stream:native-transient')!;
    assert.equal(afterFailure.driverConfig?.terminalHandle, 'term-new-1');
    assert.equal(afterFailure.deliveryInDoubt, undefined);
    assert.equal(afterFailure.pendingWake, true);
    assert.equal(afterFailure.attemptCount, 1);

    const recovered = await service.flushMailbox('stream:native-transient', { force: true });
    assert.equal(recovered.woke, true, recovered.reason);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(terminalSends(state.calls).length, 1);
    assert.equal(terminalSends(state.calls)[0].args[terminalSends(state.calls)[0].args.indexOf('--terminal') + 1], 'term-new-1');
  }

  // 2. Concurrent binding revision change while native launch is in flight -> commitWakeLaunch returns committed: false without overwriting new binding.
  {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner: baseRunner, state } = fakeOrcaWorkspace(root, [
      { handle: 'term-rebound', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ', tabId: 'rebound', leafId: 'root' },
    ]);
    let launchStarted!: () => void;
    const started = new Promise<void>(resolve => {
      launchStarted = resolve;
    });
    let releaseLaunch!: () => void;
    const gate = new Promise<void>(resolve => {
      releaseLaunch = resolve;
    });
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'agent' && request.args[1] === 'launch') {
        assert.equal(request.args.includes('--prompt'), false);
        state.calls.push(request);
        launchStarted();
        await gate;
        return {
          stdout: JSON.stringify({
            ok: true,
            result: { outcome: { kind: 'terminal', handle: 'term-stale-launch' } },
          }),
        };
      }
      return baseRunner(request);
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    const mailboxId = 'stream:native-rebind';
    store.enqueue([alert('native-rebind-1')], {
      mailboxId,
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { workspacePath: root, agent: 'antigravity' },
      },
    });

    const flushPromise = service.flushMailbox(mailboxId, { force: true });
    await started;

    // Concurrent rebind advances bindingRevision before native launch returns.
    store.upsertWakeTarget(mailboxId, {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { workspacePath: root, terminalHandle: 'term-rebound', agent: 'antigravity' },
    });
    releaseLaunch();

    const outcome = await flushPromise;
    assert.equal(outcome.woke, false);
    assert.equal(outcome.reason, 'Wake launch superseded by a newer binding');
    const target = store.getWakeTarget(mailboxId)!;
    assert.equal(target.driverConfig?.terminalHandle, 'term-rebound');
    assert.equal(
      terminalSends(state.calls).some(c => c.args.includes('term-stale-launch')),
      false,
      'must not send to superseded launch handle',
    );
  }

  // 3. Concurrent rebind during in-flight native launch followed by confirmed pre-effect failure
  //    (explicit refusal, CommandNotStartedError, or selector ambiguity) must clear the inherited
  //    launch fence via revision-aware deferral, preserve the new binding, and immediately deliver.
  for (const failureKind of ['refusal', 'non-start', 'selector-ambiguous'] as const) {
    const root = directory(t);
    const store = new MailboxStore(join(root, 'mailbox.json'));
    const { runner: baseRunner, state } = fakeOrcaWorkspace(root, [
      { handle: 'term-rebound', connected: true, writable: true, agentIdentity: 'antigravity', preview: '> ', tabId: 'rebound', leafId: 'root' },
    ]);
    let launchStarted!: () => void;
    const started = new Promise<void>(resolve => {
      launchStarted = resolve;
    });
    let releaseLaunch!: () => void;
    const gate = new Promise<void>(resolve => {
      releaseLaunch = resolve;
    });
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'agent' && request.args[1] === 'launch') {
        assert.equal(request.args.includes('--prompt'), false);
        state.calls.push(request);
        launchStarted();
        await gate;
        if (failureKind === 'non-start') {
          throw new CommandNotStartedError('ENOENT');
        }
        if (failureKind === 'selector-ambiguous') {
          return {
            exitCode: 1,
            stdout: JSON.stringify({ ok: false, error: { code: 'selector_ambiguous', message: 'multiple worktrees match path' } }),
          };
        }
        return {
          exitCode: 1,
          stdout: JSON.stringify({ ok: false, error: { code: 'account_gate', message: 'not logged in' } }),
        };
      }
      return baseRunner(request);
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    const mailboxId = `stream:rebind-${failureKind}`;
    store.enqueue([alert(`rebind-${failureKind}-1`)], {
      mailboxId,
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: { workspacePath: root, agent: 'antigravity' },
      },
    });

    const flushPromise = service.flushMailbox(mailboxId, { force: true });
    await started;

    // Concurrent rebind advances bindingRevision while the launch fence is active.
    store.upsertWakeTarget(mailboxId, {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { workspacePath: root, terminalHandle: 'term-rebound', agent: 'antigravity' },
    });
    assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, true);

    releaseLaunch();
    const outcome = await flushPromise;
    assert.equal(outcome.woke, false);
    assert.equal(outcome.reason, 'Wake launch superseded by a newer binding');

    const afterSupersede = store.getWakeTarget(mailboxId)!;
    assert.equal(afterSupersede.driverConfig?.terminalHandle, 'term-rebound', 'must preserve new binding');
    assert.equal(afterSupersede.deliveryInDoubt, undefined, `must clear inherited launch fence on ${failureKind}`);
    assert.equal(afterSupersede.pendingWake, true, `must rearm new binding on ${failureKind}`);
    assert.equal(afterSupersede.attemptCount, 0);
    assert.equal(afterSupersede.earliestWakeAt, 0);
    assert.equal(afterSupersede.lastWakeError, undefined);

    // Subsequent flush delivers immediately on the rebound terminal without launching another tab.
    const delivered = await service.flushMailbox(mailboxId, { force: true });
    assert.equal(delivered.woke, true, delivered.reason);
    assert.equal(agentLaunches(state.calls).length, 1);
    assert.equal(sendsTo(state.calls, 'term-rebound').length, 1);
  }
});
