import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { CommandRequest, CommandRunner, MessageEnvelope } from '../packages/index.ts';
import {
  DealerNodeRuntime,
  MailboxStore,
  WakeupRedriveService,
  buildAgentBindingPreset,
  createOrcaExecutorPlugin,
  createOrcaSpawnExecutorPlugin,
  createOrcaTerminalWakeupDriver,
  createOrcaWaveExecutorPlugin,
  extractOrcaSessionIdFromPaneKey,
  formatOrcaSessionAddress,
  launchNativeOrcaAgentChat,
  normalizeOrcaSessionId,
  orcaChatMailboxId,
  pinDeliveredOrcaMailbox,
  pinOrcaTerminalSessionMailbox,
  probeOrcaChatIdle,
  resolveConfiguredOrcaWakeTargetPatch,
  runDealerCli,
  sendOrcaChatMessage,
  validateTopicBindings,
} from '../packages/index.ts';

const context = { networkId: 'test', nodeId: `ed25519:${'a'.repeat(64)}`, traceId: 'trace-chat' };

function makeMessage(id: string, overrides: Partial<MessageEnvelope> = {}): MessageEnvelope {
  return {
    id,
    networkId: 'test',
    traceId: id,
    from: { nodeId: context.nodeId, member: 'fourier', nodeName: 'laptop' },
    routing: { mode: 'unicast' },
    kind: 'collab.request.v4',
    priority: 'normal',
    subject: `Task ${id}`,
    body: `Handle ${id}`,
    payload: {},
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: '',
    ...overrides,
  };
}

function makeDir(t: { after: (fn: () => void) => void }, prefix = 'dealer-orca-chat-'): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

interface FakeChat {
  orcaSessionId: string;
  agent: string;
  state: string;
  worktreeId: string;
  paneKey?: string;
  updatedAt: number;
  visibleInList?: boolean;
  places?: Array<{ orcaSessionId: string; kind?: string; agent?: string; state?: string; worktreeId?: string; paneKey?: string }>;
}

interface FakeWorktree {
  worktreeId: string;
  path: string;
  displayName?: string;
  childWorktreeIds?: string[];
  liveTerminalCount?: number;
  unverifiableTerminalCount?: number;
  agents?: Array<Record<string, unknown>>;
  terminals?: Array<Record<string, unknown>>;
}

function createFakeOrcaHarness(initial: {
  worktrees?: FakeWorktree[];
  chats?: FakeChat[];
  onCommand?: (req: CommandRequest, state: { worktrees: FakeWorktree[]; chats: FakeChat[]; calls: CommandRequest[] }) =>
    | { stdout: string; stderr?: string; exitCode?: number }
    | Promise<{ stdout: string; stderr?: string; exitCode?: number }>
    | undefined;
} = {}) {
  const state = {
    worktrees: [...(initial.worktrees ?? [])],
    chats: [...(initial.chats ?? [])],
    calls: [] as CommandRequest[],
  };
  let nextChatSeq = 1;
  let nextReqSeq = 1;

  const findWorktreeBySelector = (selector?: string): FakeWorktree | undefined => {
    if (!selector) return state.worktrees[0];
    if (selector.startsWith('id:')) {
      const id = selector.slice(3);
      return state.worktrees.find(w => w.worktreeId === id);
    }
    if (selector.startsWith('path:')) {
      const p = selector.slice(5);
      return state.worktrees.find(w => w.path === p);
    }
    return state.worktrees.find(w => w.worktreeId === selector || w.path === selector);
  };

  const runner: CommandRunner = async req => {
    state.calls.push(req);
    const custom = await initial.onCommand?.(req, state);
    if (custom !== undefined) return custom;

    if (req.command === 'git') {
      try {
        const stdout = execFileSync('git', [...req.args], { cwd: req.cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
        return { stdout, stderr: '', exitCode: 0 };
      } catch (error: any) {
        return {
          stdout: typeof error?.stdout === 'string' ? error.stdout : '',
          stderr: typeof error?.stderr === 'string' ? error.stderr : String(error),
          exitCode: typeof error?.status === 'number' ? error.status : 1,
        };
      }
    }

    const args = req.args;
    if (args[0] === 'worktree' && args[1] === 'ps') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            worktrees: state.worktrees.map(w => ({
              worktreeId: w.worktreeId,
              path: w.path,
              displayName: w.displayName ?? w.path.split('/').at(-1),
              childWorktreeIds: w.childWorktreeIds ?? [],
              liveTerminalCount: w.liveTerminalCount ?? (w.terminals?.length ?? 0),
              unverifiableTerminalCount: w.unverifiableTerminalCount ?? 0,
              terminalVerdict: (w.terminals?.length ?? 0) > 0 ? 'live' : 'none',
              agents: w.agents ?? state.chats
                .filter(c => c.worktreeId === w.worktreeId && c.visibleInList !== false)
                .map(c => ({
                  paneKey: c.paneKey ?? `structured-agent-session-${c.orcaSessionId}:leaf`,
                  address: `orca_session_id:${c.orcaSessionId}`,
                  orcaSessionId: c.orcaSessionId,
                  state: c.state,
                  agentType: c.agent,
                  updatedAt: c.updatedAt,
                })),
            })),
          },
        }),
        exitCode: 0,
      };
    }
    if (args[0] === 'worktree' && args[1] === 'list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            worktrees: state.worktrees.map(w => ({
              id: w.worktreeId,
              worktreeId: w.worktreeId,
              path: w.path,
            })),
          },
        }),
        exitCode: 0,
      };
    }
    if (args[0] === 'worktree' && args[1] === 'create') {
      const nameIdx = args.indexOf('--name');
      const name = nameIdx >= 0 ? args[nameIdx + 1] : `wt-${state.worktrees.length + 1}`;
      const path = join(req.cwd ?? tmpdir(), name);
      mkdirSync(path, { recursive: true });
      const worktreeId = `repo-1::${path}`;
      state.worktrees.push({ worktreeId, path, displayName: name, childWorktreeIds: [], liveTerminalCount: 0, unverifiableTerminalCount: 0, terminals: [] });
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { worktree: { id: worktreeId, worktreeId, path } },
        }),
        exitCode: 0,
      };
    }
    if (args[0] === 'worktree' && args[1] === 'set') {
      return { stdout: JSON.stringify({ ok: true }), exitCode: 0 };
    }
    if (args[0] === 'terminal' && args[1] === 'list') {
      const wtIdx = args.indexOf('--worktree');
      const wt = findWorktreeBySelector(wtIdx >= 0 ? args[wtIdx + 1] : undefined);
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { truncated: false, terminals: wt?.terminals ?? [] },
        }),
        exitCode: 0,
      };
    }
    if (args[0] === 'agent' && args[1] === 'list') {
      const wtIdx = args.indexOf('--worktree');
      const wt = findWorktreeBySelector(wtIdx >= 0 ? args[wtIdx + 1] : undefined);
      const agents = state.chats
        .filter(c => (!wt || c.worktreeId === wt.worktreeId) && c.visibleInList !== false)
        .map(c => ({
          orcaSessionId: c.orcaSessionId,
          kind: 'chat',
          agent: c.agent,
          state: c.state,
          worktreeId: c.worktreeId,
          paneKey: c.paneKey ?? `structured-agent-session-${c.orcaSessionId}:leaf`,
          updatedAt: c.updatedAt,
        }));
      return {
        stdout: JSON.stringify({ ok: true, result: { agents, truncated: false } }),
        exitCode: 0,
      };
    }
    if (args[0] === 'agent' && args[1] === 'launch') {
      assert.equal(args.includes('--prompt'), false, 'agent launch must never pass --prompt');
      assert.equal(args.includes('--focus'), false, 'agent launch must not pass --focus');
      const agentIdx = args.indexOf('--agent');
      const wtIdx = args.indexOf('--worktree');
      const surfaceIdx = args.indexOf('--surface');
      const agent = agentIdx >= 0 ? args[agentIdx + 1] : 'antigravity';
      const surface = surfaceIdx >= 0 ? args[surfaceIdx + 1] : 'terminal';
      assert.equal(surface, 'chat');
      const wt = findWorktreeBySelector(wtIdx >= 0 ? args[wtIdx + 1] : undefined);
      const sessionId = `chat-sess-${nextChatSeq++}`;
      // Mirror real Orca v1.4.313: brand-new empty chat has places: [] and is absent from agent list until first send.
      state.chats.push({
        orcaSessionId: sessionId,
        agent,
        state: 'done',
        worktreeId: wt?.worktreeId ?? 'repo-1::/unknown',
        visibleInList: false,
        places: [],
        updatedAt: Date.now(),
      });
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            outcome: {
              kind: 'structured',
              sessionId,
              handle: `structured-agent-session-${sessionId}`,
              tabId: `structured-agent-session-${sessionId}`,
            },
            worktreeId: wt?.worktreeId,
            receipt: { mode: 'structured', preferred: 'structured', reason: 'requested' },
            operationId: `op-${nextChatSeq}`,
          },
        }),
        exitCode: 0,
      };
    }
    if (args[0] === 'agent' && args[1] === 'show') {
      const id = normalizeOrcaSessionId(args[2]);
      const chat = state.chats.find(c => c.orcaSessionId === id);
      if (!chat) {
        return {
          stdout: JSON.stringify({ ok: false, error: { code: 'agent_unknown', data: { effectsApplied: false } } }),
          exitCode: 1,
        };
      }
      const places = chat.places ?? [{
        orcaSessionId: chat.orcaSessionId,
        kind: 'chat',
        agent: chat.agent,
        state: chat.state,
        worktreeId: chat.worktreeId,
        paneKey: chat.paneKey ?? `structured-agent-session-${chat.orcaSessionId}:leaf`,
      }];
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { orcaSessionId: chat.orcaSessionId, kind: 'chat', places },
        }),
        exitCode: 0,
      };
    }
    if (args[0] === 'agent' && args[1] === 'send') {
      assert.equal(args.includes('--now'), false, 'agent send must never pass --now');
      const id = normalizeOrcaSessionId(args[2]);
      const chat = state.chats.find(c => c.orcaSessionId === id);
      if (!chat || (Array.isArray(chat.places) && chat.places.length === 0 && chat.visibleInList !== false)) {
        return {
          stdout: JSON.stringify({
            ok: false,
            error: { code: 'agent_unknown', message: `Chat session ${id} is not open`, data: { effectsApplied: false } },
          }),
          exitCode: 1,
        };
      }
      const requestId = `req-${nextReqSeq++}`;
      chat.visibleInList = true;
      chat.paneKey = chat.paneKey ?? `structured-agent-session-${chat.orcaSessionId}:leaf-${nextReqSeq}`;
      chat.places = undefined;
      chat.state = 'working';
      chat.updatedAt = Date.now();
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            status: 'accepted',
            receipt: { v: 1, kind: 'chat', orcaSessionId: id, requestId, delivery: 'admitted_submitted' },
            mutation: { requestId, replayed: false },
          },
        }),
        exitCode: 0,
      };
    }
    throw new Error(`Unexpected fake orca command: ${req.command} ${args.join(' ')}`);
  };

  return { runner, state };
}

test('Orca chat session ID normalization and helpers', () => {
  assert.equal(normalizeOrcaSessionId('921ffcef-375f-4270-aa3f-e9e744caefa3'), '921ffcef-375f-4270-aa3f-e9e744caefa3');
  assert.equal(normalizeOrcaSessionId('orca_session_id:921ffcef-375f-4270-aa3f-e9e744caefa3'), '921ffcef-375f-4270-aa3f-e9e744caefa3');
  assert.equal(normalizeOrcaSessionId('structured-agent-session-921ffcef-375f-4270-aa3f-e9e744caefa3'), '921ffcef-375f-4270-aa3f-e9e744caefa3');
  assert.equal(normalizeOrcaSessionId('  '), undefined);
  assert.equal(normalizeOrcaSessionId('bad id'), undefined);
  assert.equal(normalizeOrcaSessionId('bad\nid'), undefined);
  assert.equal(formatOrcaSessionAddress('orca_session_id:abc-123'), 'orca_session_id:abc-123');
  assert.equal(orcaChatMailboxId('structured-agent-session-abc-123'), 'chat:abc-123');
  assert.equal(
    extractOrcaSessionIdFromPaneKey('structured-agent-session-921ffcef-375f-4270-aa3f-e9e744caefa3:d6be2267-20b3-4a91-ab92-a45f7ab0f924'),
    '921ffcef-375f-4270-aa3f-e9e744caefa3',
  );
  assert.equal(extractOrcaSessionIdFromPaneKey('regular-tab:leaf'), undefined);
});

test('fixed mode surface:chat auto-creates workspace, launches empty chat, sends first wave, and reuses session on wave 2', async t => {
  const root = makeDir(t);
  const repoRoot = join(root, 'repo');
  mkdirSync(repoRoot, { recursive: true });
  const workspacePath = join(repoRoot, 'dealer-inbox');
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());

  const harness = createFakeOrcaHarness();
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const executor = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({
      executor: 'orca',
      mode: 'fixed',
      agent: 'antigravity',
      surface: 'chat',
      mailboxId: 'stream:inbox',
      workspacePath,
      repoRoot,
      autoCreateWorkspace: true,
      workspaceComment: 'Dealer: chat inbox',
    }),
  });

  // Wave 1: missing workspace auto-creates, launches structured chat (places: [] right after launch), sends pointer.
  const r1 = await executor.execute([makeMessage('m1')], context);
  assert.equal(r1.woke, true);
  const target1 = store.getWakeTarget('stream:inbox');
  assert.equal(target1?.driverConfig?.surface, 'chat');
  assert.equal(target1?.driverConfig?.orcaSessionId, 'chat-sess-1');
  assert.equal(target1?.driverConfig?.lastSendRequestId, 'req-1');
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'create').length, 1);
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 1);
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'send').length, 1);
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'worktree' && c.args[1] === 'set').length, 1);

  // Ack wave 1 and mark chat done.
  const lease1 = store.check({ mailboxId: 'stream:inbox' });
  assert.ok(lease1.deliveryId);
  store.ack(lease1.deliveryId!, 'stream:inbox');
  harness.state.chats[0].state = 'done';

  // Wave 2: reuses the exact same chat-sess-1 directly via O(1) queued `agent send` without launching a second chat.
  const r2 = await executor.execute([makeMessage('m2')], context);
  assert.equal(r2.woke, true);
  const target2 = store.getWakeTarget('stream:inbox');
  assert.equal(target2?.driverConfig?.orcaSessionId, 'chat-sess-1');
  assert.equal(target2?.driverConfig?.lastSendRequestId, 'req-2');
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 1);
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'send').length, 2);
});

test('fixed unbound mode reuses newest unclaimed done chat for matching agent', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const harness = createFakeOrcaHarness({
    worktrees: [{ worktreeId: wtId, path: workspacePath }],
    chats: [
      { orcaSessionId: 'older-chat', agent: 'antigravity', state: 'done', worktreeId: wtId, updatedAt: 100 },
      { orcaSessionId: 'newer-chat', agent: 'antigravity', state: 'done', worktreeId: wtId, updatedAt: 500 },
      { orcaSessionId: 'other-agent', agent: 'codex', state: 'done', worktreeId: wtId, updatedAt: 900 },
    ],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  let clockOffset = 0;
  const wakeup = new WakeupRedriveService({
    store,
    now: () => Date.now() + clockOffset,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const executor = createOrcaWaveExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({
      executor: 'orca-wave',
      mode: 'fixed',
      agent: 'antigravity',
      surface: 'chat',
      mailboxId: 'stream:inbox',
      workspacePath,
      worktreeId: wtId,
    }),
  });
  const receipt = await executor.execute([makeMessage('m-reuse')], context);
  assert.equal(receipt.woke, true);
  assert.equal(store.getWakeTarget('stream:inbox')?.driverConfig?.orcaSessionId, 'newer-chat');
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 0);
});

test('chat state matrix (working/blocked/waiting/unknown/truncated/closed-pure-session) fails closed', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;

  for (const [stateName, expectedPattern] of [
    ['working', /is working/],
    ['blocked', /waiting for human input/],
    ['waiting', /waiting for human input/],
    ['mystery', /state is unknown/],
  ] as const) {
    const store = new MailboxStore(join(root, `st-${stateName}`, 'mailbox.json'));
    t.after(() => store.close());
    const harness = createFakeOrcaHarness({
      worktrees: [{ worktreeId: wtId, path: workspacePath }],
      chats: [{ orcaSessionId: 'sess-1', agent: 'antigravity', state: stateName, worktreeId: wtId, updatedAt: 100 }],
    });
    store.enqueue([makeMessage(`m-${stateName}`)], {
      mailboxId: 'stream:inbox',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', orcaSessionId: 'sess-1', workspacePath, worktreeId: wtId, agent: 'antigravity' },
      },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    // Slot probe fails closed on non-done chat states (so maxConcurrency pools can spill over),
    // while direct wakeup delivery queues via `orca agent send` (without `--now`).
    const probeStore = new MailboxStore(join(root, `st-probe-${stateName}`, 'mailbox.json'));
    t.after(() => probeStore.close());
    probeStore.upsertWakeTarget('stream:inbox', {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { surface: 'chat', orcaSessionId: 'sess-1', workspacePath, worktreeId: wtId, agent: 'antigravity' },
    });
    const probeWakeup = new WakeupRedriveService({
      store: probeStore,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const probed = await probeWakeup.probeSlot('stream:inbox');
    assert.equal(probed.busy, true, `${stateName} must report busy on probeSlot`);
    assert.match(String(probed.reason), expectedPattern);
    const outcome = await wakeup.flushMailbox('stream:inbox');
    assert.equal(outcome.woke, true, `${stateName} queues directly via agent send`);
    assert.equal(harness.state.calls.filter(c => c.args[1] === 'send').length, 1);
  }

  // Truncated agent list fails closed on unbound selection and never triggers a launch.
  {
    const store = new MailboxStore(join(root, 'st-truncated', 'mailbox.json'));
    t.after(() => store.close());
    const harness = createFakeOrcaHarness({
      worktrees: [{ worktreeId: wtId, path: workspacePath }],
      onCommand: req => {
        if (req.args[0] === 'agent' && req.args[1] === 'list') {
          return { stdout: JSON.stringify({ ok: true, result: { agents: [], truncated: true } }), exitCode: 0 };
        }
        return undefined;
      },
    });
    store.enqueue([makeMessage('m-trunc')], {
      mailboxId: 'stream:inbox',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', workspacePath, worktreeId: wtId, agent: 'antigravity' },
      },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const outcome = await wakeup.flushMailbox('stream:inbox');
    assert.equal(outcome.woke, false);
    assert.match(String(outcome.reason), /Incomplete Orca agent inventory/);
    assert.equal(harness.state.calls.filter(c => c.args[1] === 'launch').length, 0);
  }

  // Pure session chat:<id> with places: [] (closed) fails closed with defer (both probeSlot and direct send).
  {
    const store = new MailboxStore(join(root, 'st-pure-closed', 'mailbox.json'));
    t.after(() => store.close());
    const harness = createFakeOrcaHarness({
      chats: [{ orcaSessionId: 'closed-chat', agent: 'antigravity', state: 'done', worktreeId: wtId, places: [], updatedAt: 100 }],
    });
    store.upsertWakeTarget('chat:closed-chat', {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { surface: 'chat', orcaSessionId: 'closed-chat' },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const probed = await wakeup.probeSlot('chat:closed-chat');
    assert.equal(probed.busy, true);
    assert.match(String(probed.reason), /is not open/);
    store.enqueue([makeMessage('m-closed')], { mailboxId: 'chat:closed-chat' });
    const outcome = await wakeup.flushMailbox('chat:closed-chat');
    assert.equal(outcome.woke, false);
    assert.match(String(outcome.reason), /is not open|agent_unknown/);
    assert.notEqual(store.getWakeTarget('chat:closed-chat')?.deliveryInDoubt, true);
  }
});

test('launch and send fail-closed fencing, pre-effect refusals, and bounded in-stack retries', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;

  // 1. Silent fallback to outcome.kind === 'terminal' is rejected and parks deliveryInDoubt.
  {
    const store = new MailboxStore(join(root, 'st-fallback', 'mailbox.json'));
    t.after(() => store.close());
    const harness = createFakeOrcaHarness({
      worktrees: [{ worktreeId: wtId, path: workspacePath }],
      onCommand: req => {
        if (req.args[0] === 'agent' && req.args[1] === 'launch') {
          return {
            stdout: JSON.stringify({ ok: true, result: { outcome: { kind: 'terminal', handle: 'term_1' } } }),
            exitCode: 0,
          };
        }
        return undefined;
      },
    });
    store.enqueue([makeMessage('m-fb')], {
      mailboxId: 'stream:inbox',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', workspacePath, worktreeId: wtId, agent: 'antigravity' },
      },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const outcome = await wakeup.flushMailbox('stream:inbox');
    assert.equal(outcome.woke, false);
    const target = store.getWakeTarget('stream:inbox');
    assert.equal(target?.deliveryInDoubt, true);
    assert.match(String(target?.lastWakeError), /did not start a structured chat/);
  }

  // 2. Pre-effect launch refusal (ok: false, no operationId) defers without parking deliveryInDoubt.
  {
    const store = new MailboxStore(join(root, 'st-launch-refused', 'mailbox.json'));
    t.after(() => store.close());
    const harness = createFakeOrcaHarness({
      worktrees: [{ worktreeId: wtId, path: workspacePath }],
      onCommand: req => {
        if (req.args[0] === 'agent' && req.args[1] === 'launch') {
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'chat_unsupported', message: 'Host does not support chat' } }),
            exitCode: 1,
          };
        }
        return undefined;
      },
    });
    store.enqueue([makeMessage('m-ref')], {
      mailboxId: 'stream:inbox',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', workspacePath, worktreeId: wtId, agent: 'antigravity' },
      },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const outcome = await wakeup.flushMailbox('stream:inbox');
    assert.equal(outcome.woke, false);
    const target = store.getWakeTarget('stream:inbox');
    assert.equal(target?.deliveryInDoubt, undefined);
    assert.equal(target?.pendingWake, true);
  }

  // 3. Transient launch failure with operationId retries once via --retry-launch and succeeds.
  {
    let launchAttempts = 0;
    const retried = await launchNativeOrcaAgentChat(
      async req => {
        launchAttempts += 1;
        if (launchAttempts === 1) {
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'timeout', data: { operationId: 'op-retry-1' } } }),
            exitCode: 1,
          };
        }
        assert.ok(req.args.includes('--retry-launch'));
        assert.equal(req.args[req.args.indexOf('--retry-launch') + 1], 'op-retry-1');
        return {
          stdout: JSON.stringify({
            ok: true,
            result: { outcome: { kind: 'structured', sessionId: 'sess-retried' } },
          }),
          exitCode: 0,
        };
      },
      'orca',
      workspacePath,
      undefined,
      { agent: 'antigravity', worktreeId: wtId },
    );
    assert.equal(launchAttempts, 2);
    assert.equal(retried.orcaSessionId, 'sess-retried');
  }

  // 4. Send pre-effect refusal (effectsApplied: false) defers cleanly without parking.
  {
    const store = new MailboxStore(join(root, 'st-send-refused', 'mailbox.json'));
    t.after(() => store.close());
    const harness = createFakeOrcaHarness({
      worktrees: [{ worktreeId: wtId, path: workspacePath }],
      chats: [{ orcaSessionId: 'sess-1', agent: 'antigravity', state: 'done', worktreeId: wtId, updatedAt: 100 }],
      onCommand: req => {
        if (req.args[0] === 'agent' && req.args[1] === 'send') {
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'agent_terminal_unsupported', data: { effectsApplied: false } } }),
            exitCode: 1,
          };
        }
        return undefined;
      },
    });
    store.enqueue([makeMessage('m-sr')], {
      mailboxId: 'stream:inbox',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', orcaSessionId: 'sess-1', workspacePath, worktreeId: wtId, agent: 'antigravity' },
      },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const outcome = await wakeup.flushMailbox('stream:inbox');
    assert.equal(outcome.woke, false);
    assert.equal(store.getWakeTarget('stream:inbox')?.deliveryInDoubt, undefined);
  }

  // 5. Transient send failure with requestId retries once with --retry-request; retry_not_replayable parks fence with requestId.
  {
    let sendAttempts = 0;
    const okRetry = await sendOrcaChatMessage(
      async req => {
        sendAttempts += 1;
        if (sendAttempts === 1) {
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { requestId: 'req-replay-1' } } }),
            exitCode: 1,
          };
        }
        assert.ok(req.args.includes('--retry-request'));
        assert.equal(req.args[req.args.indexOf('--retry-request') + 1], 'req-replay-1');
        return {
          stdout: JSON.stringify({ ok: true, result: { status: 'accepted', receipt: { requestId: 'req-replay-1' } } }),
          exitCode: 0,
        };
      },
      'orca',
      'sess-1',
      'pointer line',
    );
    assert.equal(sendAttempts, 2);
    assert.equal(okRetry.requestId, 'req-replay-1');

    const store = new MailboxStore(join(root, 'st-send-uncertain', 'mailbox.json'));
    t.after(() => store.close());
    let attemptCount = 0;
    const harness = createFakeOrcaHarness({
      worktrees: [{ worktreeId: wtId, path: workspacePath }],
      chats: [{ orcaSessionId: 'sess-1', agent: 'antigravity', state: 'done', worktreeId: wtId, updatedAt: 100 }],
      onCommand: req => {
        if (req.args[0] === 'agent' && req.args[1] === 'send') {
          attemptCount += 1;
          if (attemptCount === 1) {
            return {
              stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { requestId: 'req-lost-9' } } }),
              exitCode: 1,
            };
          }
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'retry_not_replayable', data: { effectsApplied: false } } }),
            exitCode: 1,
          };
        }
        return undefined;
      },
    });
    store.enqueue([makeMessage('m-unc')], {
      mailboxId: 'stream:inbox',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', orcaSessionId: 'sess-1', workspacePath, worktreeId: wtId, agent: 'antigravity' },
      },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const outcome = await wakeup.flushMailbox('stream:inbox');
    assert.equal(outcome.woke, false);
    assert.equal(attemptCount, 2);
    const parked = store.getWakeTarget('stream:inbox');
    assert.equal(parked?.deliveryInDoubt, true);
    assert.match(String(parked?.lastWakeError), /req-lost-9/);
  }
});

test('wave rotation waits for done chat + structured-chat child quiescence, records retiredOrcaSessionId, never closes terminal, and supports subscribeReadiness', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  const childPath = join(root, 'child-chat-wt');
  mkdirSync(workspacePath, { recursive: true });
  mkdirSync(childPath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const childWtId = `repo-1::${childPath}`;

  const harness = createFakeOrcaHarness({
    worktrees: [
      { worktreeId: wtId, path: workspacePath, childWorktreeIds: [childWtId], liveTerminalCount: 0, terminals: [] },
      {
        worktreeId: childWtId,
        path: childPath,
        childWorktreeIds: [],
        liveTerminalCount: 0,
        unverifiableTerminalCount: 0,
        terminals: [],
        // Structured chat child worktree has liveTerminalCount: 0 and address: "orca_session_id:..."
        agents: [{
          paneKey: 'structured-agent-session-child-chat-1:leaf',
          address: 'orca_session_id:child-chat-1',
          state: 'working',
        }],
      },
    ],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  let clockOffset = 0;
  const wakeup = new WakeupRedriveService({
    store,
    now: () => Date.now() + clockOffset,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const executor = createOrcaWaveExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({
      executor: 'orca-wave',
      mode: 'wave',
      agent: 'antigravity',
      surface: 'chat',
      mailboxId: 'stream:inbox',
      workspacePath,
      worktreeId: wtId,
      rotateAfterWaves: 1,
    }),
  });

  // Wave 1 spawns fresh chat-sess-1 even while unrelated child exists? No, spawn-unbound has no retiring session.
  const r1 = await executor.execute([makeMessage('w1')], context);
  assert.equal(r1.woke, true);
  assert.equal(store.getWakeTarget('stream:inbox')?.driverConfig?.orcaSessionId, 'chat-sess-1');
  // Ack wave 1 -> completedWaves = 1 -> next wave requires rotation.
  const lease1 = store.check({ mailboxId: 'stream:inbox' });
  store.ack(lease1.deliveryId!, 'stream:inbox');

  // Mark chat-sess-1 done, while child structured chat is still working -> rotation must defer!
  harness.state.chats[0].state = 'done';
  const r2Blocked = await executor.execute([makeMessage('w2')], context);
  assert.equal(r2Blocked.woke, false);
  assert.match(String(r2Blocked.reason), /Child worktree child-chat-wt.*working/);

  // Mark child structured chat done (still 0 terminals!) -> checkDescendantQuiescent MUST allow rotation!
  harness.state.worktrees[1].agents = [{
    paneKey: 'structured-agent-session-child-chat-1:leaf',
    address: 'orca_session_id:child-chat-1',
    state: 'done',
  }];
  clockOffset += 5_000;
  const r2 = await wakeup.flushMailbox('stream:inbox');
  assert.equal(r2.woke, true);
  const rotated = store.getWakeTarget('stream:inbox');
  assert.equal(rotated?.driverConfig?.orcaSessionId, 'chat-sess-2');
  assert.equal(rotated?.driverConfig?.retiredOrcaSessionId, 'chat-sess-1');
  assert.equal(rotated?.driverConfig?.retiredTerminalHandle, undefined);
  assert.equal(rotated?.driverConfig?.lastSendRequestId, 'req-2');
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'terminal' && c.args[1] === 'close').length, 0);

  // subscribeReadiness: calls `orca agent wait <lastSendRequestId>` and triggers onReady / onSettled.
  const waitCalls: CommandRequest[] = [];
  let waitStatus: 'done' | 'timed_out' | 'fenced' = 'done';
  const driver = createOrcaTerminalWakeupDriver({
    enableReadinessSubscription: true,
    commandRunner: async req => {
      waitCalls.push(req);
      if (waitStatus === 'done') {
        return { stdout: JSON.stringify({ ok: true, result: { status: 'done' } }), exitCode: 0 };
      }
      if (waitStatus === 'timed_out') {
        return { stdout: JSON.stringify({ ok: true, result: { status: 'timed_out' } }), exitCode: 2 };
      }
      return { stdout: JSON.stringify({ ok: false, result: { status: 'fenced' } }), exitCode: 1 };
    },
  });
  let readyCount = 0;
  let settledCount = 0;
  const sub1 = driver.subscribeReadiness!(
    { mailboxId: 'stream:inbox', target: rotated!, onSettled: () => { settledCount += 1; } },
    () => { readyCount += 1; },
  );
  assert.ok(sub1);
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(readyCount, 1);
  assert.deepEqual(waitCalls[0].args, ['agent', 'wait', 'req-2', '--timeout', '60', '--json']);

  waitStatus = 'timed_out';
  driver.subscribeReadiness!(
    { mailboxId: 'stream:inbox', target: rotated!, onSettled: () => { settledCount += 1; } },
    () => { readyCount += 1; },
  );
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(settledCount, 1);

  // Without lastSendRequestId -> returns undefined (falls back to redrive backoff).
  const noReqTarget = { ...rotated!, driverConfig: { ...rotated!.driverConfig, lastSendRequestId: undefined } };
  assert.equal(driver.subscribeReadiness!({ mailboxId: 'stream:inbox', target: noReqTarget }, () => {}), undefined);
});

test('maxConcurrency > 1 multi-slot pool inherits surface:chat and isolates concurrent chats', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const harness = createFakeOrcaHarness({
    worktrees: [{ worktreeId: wtId, path: workspacePath }],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  let clockOffset = 0;
  const wakeup = new WakeupRedriveService({
    store,
    now: () => Date.now() + clockOffset,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const executor = createOrcaWaveExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({
      executor: 'orca-wave',
      mode: 'wave',
      agent: 'antigravity',
      surface: 'chat',
      mailboxId: 'stream:inbox',
      workspacePath,
      worktreeId: wtId,
      maxConcurrency: 2,
      rotateAfterWaves: 1,
    }),
  });

  // First thread takes slot 1 (stream:inbox -> chat-sess-1, now working).
  const r1 = await executor.execute([makeMessage('p1')], context);
  assert.equal(r1.woke, true);
  assert.equal(r1.mailboxId, 'stream:inbox');
  assert.equal(store.getWakeTarget('stream:inbox')?.driverConfig?.orcaSessionId, 'chat-sess-1');

  // Second concurrent thread inherits surface:chat into slot 2 (stream:inbox:2 -> chat-sess-2).
  const r2 = await executor.execute([makeMessage('p2')], context);
  assert.equal(r2.woke, true);
  assert.equal(r2.mailboxId, 'stream:inbox:2');
  const slot2 = store.getWakeTarget('stream:inbox:2');
  assert.equal(slot2?.driverConfig?.surface, 'chat');
  assert.equal(slot2?.driverConfig?.orcaSessionId, 'chat-sess-2');
});

test('orca-spawn interactive surface:chat launches native chat and sends initial wakeup; non-interactive rejects', async t => {
  const root = makeDir(t);
  const repoRoot = join(root, 'repo');
  mkdirSync(repoRoot, { recursive: true });
  const harness = createFakeOrcaHarness();
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  let clockOffset = 0;
  const wakeup = new WakeupRedriveService({
    store,
    now: () => Date.now() + clockOffset,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });

  const spawnInteractive = createOrcaSpawnExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    cwd: repoRoot,
    noParent: true,
    interactive: true,
    agent: 'antigravity',
    surface: 'chat',
  });
  const r1 = await spawnInteractive.execute([makeMessage('sp-1')], context);
  assert.equal(r1.woke, true);
  const taskTarget = store.getWakeTarget('task:sp-1');
  assert.equal(taskTarget?.driverConfig?.surface, 'chat');
  assert.equal(taskTarget?.driverConfig?.orcaSessionId, 'chat-sess-1');
  assert.equal(taskTarget?.driverConfig?.lastSendRequestId, 'req-1');

  const spawnNonInteractive = createOrcaSpawnExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    cwd: repoRoot,
    noParent: true,
    interactive: false,
    agent: 'antigravity',
    surface: 'chat',
  });
  await assert.rejects(
    spawnNonInteractive.execute([makeMessage('sp-2')], context),
    /requires interactive orca-spawn/,
  );
});

test('chat:<id> session pinning, resolveSessionTarget, and ORCA_AGENT_SESSION_ID caller capture', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const harness = createFakeOrcaHarness({
    worktrees: [{ worktreeId: wtId, path: workspacePath }],
    chats: [{
      orcaSessionId: 'sess-chat-42',
      agent: 'claude-code',
      state: 'done',
      worktreeId: wtId,
      paneKey: 'structured-agent-session-sess-chat-42:leaf-42',
      updatedAt: 500,
    }],
  });

  // 1. resolveSessionTarget enriches chat:<id> via orca agent show.
  const driver = createOrcaTerminalWakeupDriver({ commandRunner: harness.runner });
  const resolved = await driver.resolveSessionTarget!('chat:sess-chat-42', {} as MailboxStore);
  assert.equal(resolved?.driver, 'orca-terminal');
  assert.equal(resolved?.driverConfig?.surface, 'chat');
  assert.equal(resolved?.driverConfig?.orcaSessionId, 'sess-chat-42');
  assert.equal(resolved?.driverConfig?.worktreeId, wtId);
  assert.equal(resolved?.driverConfig?.workspacePath, workspacePath);
  assert.equal(resolved?.driverConfig?.paneKey, 'structured-agent-session-sess-chat-42:leaf-42');
  assert.equal(resolved?.driverConfig?.agent, 'claude');

  // 2. pinDeliveredOrcaMailbox and pinOrcaTerminalSessionMailbox pin rotating chat stream to chat:<id>.
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  store.upsertWakeTarget('stream:inbox', {
    driver: 'orca-terminal',
    rotateAfterWaves: 1,
    driverConfig: { surface: 'chat', orcaSessionId: 'sess-chat-42', workspacePath, worktreeId: wtId },
  });
  const target = store.getWakeTarget('stream:inbox')!;
  assert.equal(pinDeliveredOrcaMailbox(store, 'stream:inbox', target), 'chat:sess-chat-42');
  assert.equal(
    pinOrcaTerminalSessionMailbox(store, 'chat:sess-chat-42', undefined, {
      inferredCallerMailboxId: 'chat:sess-chat-42',
      orcaSessionId: 'sess-chat-42',
    }),
    'chat:sess-chat-42',
  );
  const pinnedTarget = store.getWakeTarget('chat:sess-chat-42');
  assert.equal(pinnedTarget?.driverConfig?.surface, 'chat');
  assert.equal(pinnedTarget?.driverConfig?.orcaSessionId, 'sess-chat-42');
  assert.equal(pinnedTarget?.rotateAfterWaves, undefined);

  // 3. CLI caller environment capture (real Orca v1.4.313 exports ORCA_AGENT_SESSION_ID without ORCA_WORKTREE_ID/ORCA_PANE_KEY).
  const runtime = new DealerNodeRuntime({
    stateDir: join(root, 'cli-state'),
    transport: { discoveryDir: join(root, 'discovery') },
  });
  await runtime.start();
  t.after(() => runtime.stop());
  // Seed an inbound thread so `dealer reply` can send and capture caller wake target.
  runtime.mailbox.enqueue([makeMessage('inbound-1', {
    semantic: { type: 'question', threadId: 'th-chat-1', replyMailbox: 'stream:remote' },
  })], { mailboxId: 'stream:inbox' });
  runtime.mailbox.upsertWakeTarget('stream:inbox', {
    driver: 'orca-terminal',
    rotateAfterWaves: 1,
    driverConfig: { surface: 'chat', orcaSessionId: 'sess-chat-42', workspacePath, worktreeId: wtId },
  });
  const out: string[] = [];
  const err: string[] = [];
  const code = await runDealerCli(
    ['reply', 'inbound-1', '--body', 'Done from native chat', '--json'],
    {
      runtime,
      env: {
        ORCA_AGENT_SESSION_ID: 'sess-chat-42',
        ORCA_STRUCTURED_SESSION: '1',
        ORCA_ACP_DIRECT_MCP_AGENT: 'antigravity',
      },
      stdout: line => out.push(line),
      stderr: line => err.push(line),
    },
  );
  assert.equal(code, 0, err.join('\n'));
  const replyOut = JSON.parse(out.join(''));
  assert.equal(replyOut.replyMailbox, 'chat:sess-chat-42');
  const boundChatTarget = runtime.mailbox.getWakeTarget('chat:sess-chat-42');
  assert.equal(boundChatTarget?.driver, 'orca-terminal');
  assert.equal(boundChatTarget?.driverConfig?.surface, 'chat');
  assert.equal(boundChatTarget?.driverConfig?.orcaSessionId, 'sess-chat-42');
  assert.equal(boundChatTarget?.driverConfig?.agent, 'antigravity');
});

test('standing worktree fast-forward sync allows done retired chats + zero terminals, blocks on live terminal or working chat', async t => {
  const root = makeDir(t);
  const remoteDir = join(root, 'remote.git');
  const workDir = join(root, 'work');
  const git = (cwd: string, args: string[]) => execFileSync('git', args, { cwd, encoding: 'utf8' });
  mkdirSync(remoteDir, { recursive: true });
  git(remoteDir, ['init', '--bare', '-b', 'main']);
  git(root, ['clone', remoteDir, workDir]);
  git(workDir, ['config', 'user.email', 'test@example.com']);
  git(workDir, ['config', 'user.name', 'Test']);
  writeFileSync(join(workDir, 'a.txt'), 'v1\n');
  git(workDir, ['add', 'a.txt']);
  git(workDir, ['commit', '-m', 'init']);
  git(workDir, ['push', '-u', 'origin', 'main']);

  // Advance remote with a second commit from another clone.
  const pusher = join(root, 'pusher');
  git(root, ['clone', remoteDir, pusher]);
  git(pusher, ['config', 'user.email', 'test@example.com']);
  git(pusher, ['config', 'user.name', 'Test']);
  writeFileSync(join(pusher, 'a.txt'), 'v2\n');
  git(pusher, ['add', 'a.txt']);
  git(pusher, ['commit', '-m', 'v2']);
  git(pusher, ['push', 'origin', 'main']);
  const headV2 = git(pusher, ['rev-parse', 'HEAD']).trim();

  const wtId = `repo-1::${workDir}`;
  const harness = createFakeOrcaHarness({
    worktrees: [{ worktreeId: wtId, path: workDir, liveTerminalCount: 0, terminals: [] }],
    chats: [
      { orcaSessionId: 'retired-done-chat', agent: 'antigravity', state: 'done', worktreeId: wtId, updatedAt: 100 },
    ],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  store.enqueue([makeMessage('sync-1')], {
    mailboxId: 'stream:inbox',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { surface: 'chat', workspacePath: workDir, worktreeId: wtId, agent: 'antigravity' },
    },
  });
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const outcome = await wakeup.flushMailbox('stream:inbox');
  assert.equal(outcome.woke, true);
  assert.equal(git(workDir, ['rev-parse', 'HEAD']).trim(), headV2, 'standing worktree fast-forwarded with retired done chat and 0 terminals');

  // Advance remote to v3 and add a live terminal -> sync must skip fast-forward while still delivering.
  writeFileSync(join(pusher, 'a.txt'), 'v3\n');
  git(pusher, ['add', 'a.txt']);
  git(pusher, ['commit', '-m', 'v3']);
  git(pusher, ['push', 'origin', 'main']);
  harness.state.worktrees[0].liveTerminalCount = 1;
  harness.state.worktrees[0].terminals = [{ handle: 'term-human', connected: true, writable: true }];
  const lease = store.check({ mailboxId: 'stream:inbox' });
  store.ack(lease.deliveryId!, 'stream:inbox');
  harness.state.chats.forEach(c => { c.state = 'done'; });
  store.enqueue([makeMessage('sync-2')], { mailboxId: 'stream:inbox' });
  const outcome2 = await wakeup.flushMailbox('stream:inbox');
  assert.equal(outcome2.woke, true);
  assert.equal(git(workDir, ['rev-parse', 'HEAD']).trim(), headV2, 'standing worktree did not fast-forward while live terminal existed');
});

test('pinned configuredSessionId fails closed when absent; terminal <-> chat switch resets state cleanly', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const harness = createFakeOrcaHarness({
    worktrees: [{ worktreeId: wtId, path: workspacePath }],
    chats: [],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  store.enqueue([makeMessage('pin-1')], {
    mailboxId: 'stream:inbox',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: {
        surface: 'chat',
        configuredSessionId: 'pinned-chat-99',
        orcaSessionId: 'pinned-chat-99',
        workspacePath,
        worktreeId: wtId,
        agent: 'antigravity',
      },
    },
  });
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const outcome = await wakeup.flushMailbox('stream:inbox');
  assert.equal(outcome.woke, false);
  assert.match(String(outcome.reason), /agent_unknown|not open/);
  assert.notEqual(store.getWakeTarget('stream:inbox')?.deliveryInDoubt, true);
  assert.equal(harness.state.calls.filter(c => c.args[1] === 'launch').length, 0, 'pinned absent chat must never launch a replacement');

  // terminal -> chat -> terminal config switch resets completedWaves and old handles cleanly.
  const existingTerminal = {
    mailboxId: 'stream:inbox',
    driver: 'orca-terminal',
    coalesceMs: 0,
    completedWaves: 3,
    pendingWake: false,
    earliestWakeAt: 0,
    attemptCount: 0,
    bindingRevision: 2,
    driverConfig: { workspacePath, worktreeId: wtId, terminalHandle: 'term-old', paneKey: 'tab:leaf', agent: 'antigravity' },
  };
  const toChat = resolveConfiguredOrcaWakeTargetPatch(existingTerminal, {
    mailboxId: 'stream:inbox',
    workspacePath,
    worktreeId: wtId,
    configuredAgent: 'antigravity',
    configuredSurface: 'chat',
    hasTopicBinding: true,
    authoritativeConfig: true,
  });
  assert.equal(toChat.completedWaves, 0);
  assert.equal(toChat.driverConfig?.surface, 'chat');
  assert.equal(toChat.driverConfig?.terminalHandle, undefined);
  assert.equal(toChat.driverConfig?.paneKey, undefined);

  const existingChat = {
    ...existingTerminal,
    completedWaves: 2,
    driverConfig: {
      surface: 'chat',
      orcaSessionId: 'chat-old',
      lastSendRequestId: 'req-old',
      workspacePath,
      worktreeId: wtId,
      agent: 'antigravity',
    },
  };
  const backToTerminal = resolveConfiguredOrcaWakeTargetPatch(existingChat, {
    mailboxId: 'stream:inbox',
    workspacePath,
    worktreeId: wtId,
    configuredAgent: 'antigravity',
    configuredSurface: 'terminal',
    hasTopicBinding: true,
    authoritativeConfig: true,
  });
  assert.equal(backToTerminal.completedWaves, 0);
  assert.equal(backToTerminal.driverConfig?.surface, undefined);
  assert.equal(backToTerminal.driverConfig?.orcaSessionId, undefined);
  assert.equal(backToTerminal.driverConfig?.lastSendRequestId, undefined);
});

test('surface config validation and preset guards reject invalid combinations eagerly', () => {
  // Valid Orca chat preset
  const preset = buildAgentBindingPreset({
    host: 'orca',
    mode: 'fixed',
    surface: 'chat',
    agent: 'antigravity',
    workspacePath: '/tmp/ws',
  });
  assert.equal(preset.binding.surface, 'chat');
  assert.equal(preset.binding.executor, 'orca');
  assert.equal(preset.binding.mode, 'fixed');

  // Non-Orca host or inbox-only rejects --surface
  assert.throws(() => buildAgentBindingPreset({ host: 'codex-cli', mode: 'fixed', surface: 'chat' }), /only supported for --host orca/);
  assert.throws(() => buildAgentBindingPreset({ host: 'orca', mode: 'inbox-only', surface: 'chat' }), /only supported for --host orca/);
  assert.throws(() => buildAgentBindingPreset({ host: 'orca', mode: 'fixed', surface: 'web' as any }), /Invalid Orca surface/);

  // Non-Orca executor rejects surface in topicBindings
  assert.throws(() => validateTopicBindings({ '*': { executor: 'codex-cli', mode: 'fixed', mailboxId: 'stream:inbox', surface: 'chat' } }, ['codex-cli']));
  assert.throws(() => validateTopicBindings({ '*': { executor: 'inbox', mode: 'inbox-only', mailboxId: 'stream:inbox', surface: 'chat' } }, ['inbox']));

  // Orca chat rejects terminalHandle, runId, interactiveCommand, resumeCommand, non-interactive spawn, bad sessionId
  const invalidBindings = [
    { executor: 'orca', mode: 'fixed', mailboxId: 'stream:inbox', surface: 'chat', terminalHandle: 'term_1' },
    { executor: 'orca', mode: 'fixed', mailboxId: 'stream:inbox', surface: 'chat', runId: 'run_1' },
    { executor: 'orca', mode: 'fixed', mailboxId: 'stream:inbox', surface: 'chat', interactiveCommand: 'agy' },
    { executor: 'orca', mode: 'fixed', mailboxId: 'stream:inbox', surface: 'chat', resumeCommand: 'agy --conversation {sessionId}' },
    { executor: 'orca', mode: 'fixed', mailboxId: 'stream:inbox', surface: 'chat', sessionId: 'bad id with spaces' },
    { executor: 'orca', mode: 'wave', mailboxId: 'stream:inbox', surface: 'chat', maxConcurrency: 2, sessionId: 'sess-1' },
  ];
  for (const binding of invalidBindings) {
    assert.throws(
      () => validateTopicBindings({ '*': binding }, ['orca']),
      /Invalid topic binding/,
      `Expected rejection for ${JSON.stringify(binding)}`,
    );
  }
  assert.throws(
    () => validateTopicBindings({ '*': { executor: 'orca-spawn', surface: 'chat' } }, ['orca-spawn'], undefined, { 'orca-spawn': { interactive: false } }),
    /Invalid topic binding/,
  );
});

test('fixed mode recovers closed bound chat by launching replacement when workspace has no eligible chats', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const harness = createFakeOrcaHarness({
    worktrees: [{ worktreeId: wtId, path: workspacePath }],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const executor = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({
      executor: 'orca',
      mode: 'fixed',
      agent: 'antigravity',
      surface: 'chat',
      mailboxId: 'stream:inbox',
      workspacePath,
      worktreeId: wtId,
    }),
  });

  // Wave 1 launches and binds chat-sess-1.
  const r1 = await executor.execute([makeMessage('fix-rec-1')], context);
  assert.equal(r1.woke, true);
  assert.equal(store.getWakeTarget('stream:inbox')?.driverConfig?.orcaSessionId, 'chat-sess-1');
  const lease1 = store.check({ mailboxId: 'stream:inbox' });
  store.ack(lease1.deliveryId!, 'stream:inbox');

  // User closes chat-sess-1 (0 chats remain in workspace).
  harness.state.chats.length = 0;

  // Wave 2 recovers via recover-absent, launches chat-sess-2, commits it, and sends pointer.
  const r2 = await executor.execute([makeMessage('fix-rec-2')], context);
  assert.equal(r2.woke, true, `Expected fixed recovery to wake, got: ${JSON.stringify(r2)}`);
  const target2 = store.getWakeTarget('stream:inbox');
  assert.equal(target2?.driverConfig?.orcaSessionId, 'chat-sess-2');
  assert.equal(target2?.driverConfig?.lastSendRequestId, 'req-2');
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 2);
  assert.equal(
    harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'send' && c.args[2] === 'orca_session_id:chat-sess-2').length,
    1,
  );
});

test('fixed mode rebinds closed bound chat to an open done chat of same agent without launching a 3rd chat', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  const childPath = join(root, 'child-done');
  mkdirSync(workspacePath, { recursive: true });
  mkdirSync(childPath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const childWtId = `repo-1::${childPath}`;
  const harness = createFakeOrcaHarness({
    worktrees: [
      { worktreeId: wtId, path: workspacePath, childWorktreeIds: [childWtId] },
      {
        worktreeId: childWtId,
        path: childPath,
        childWorktreeIds: [],
        liveTerminalCount: 0,
        unverifiableTerminalCount: 0,
        terminals: [],
        agents: [{ paneKey: 'structured-agent-session-child-1:leaf', address: 'orca_session_id:child-1', state: 'done' }],
      },
    ],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const executor = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({
      executor: 'orca',
      mode: 'fixed',
      agent: 'antigravity',
      surface: 'chat',
      mailboxId: 'stream:inbox',
      workspacePath,
      worktreeId: wtId,
    }),
  });

  // Wave 1 launches chat-sess-1; wave 2 reuses chat-sess-1 directly.
  assert.equal((await executor.execute([makeMessage('rb-1')], context)).woke, true);
  store.ack(store.check({ mailboxId: 'stream:inbox' }).deliveryId!, 'stream:inbox');
  harness.state.chats[0].state = 'done';
  assert.equal((await executor.execute([makeMessage('rb-2')], context)).woke, true);
  store.ack(store.check({ mailboxId: 'stream:inbox' }).deliveryId!, 'stream:inbox');

  // Close chat-sess-1 and open a user-created done chat-2 for the same agent.
  harness.state.chats.length = 0;
  harness.state.chats.push({
    orcaSessionId: 'user-open-chat-2',
    agent: 'antigravity',
    state: 'done',
    worktreeId: wtId,
    paneKey: 'structured-agent-session-user-open-chat-2:leaf-2',
    updatedAt: Date.now(),
  });

  // Wave 3 rebinds to user-open-chat-2 without launching a 3rd chat (and without false cycle error on child-done).
  const r3 = await executor.execute([makeMessage('rb-3')], context);
  assert.equal(r3.woke, true, `Expected fixed rebind to wake, got: ${JSON.stringify(r3)}`);
  const target3 = store.getWakeTarget('stream:inbox');
  assert.equal(target3?.driverConfig?.orcaSessionId, 'user-open-chat-2');
  assert.equal(target3?.driverConfig?.paneKey, 'structured-agent-session-user-open-chat-2:leaf-2');
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 1);
  assert.equal(
    harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'send' && c.args[2] === 'orca_session_id:user-open-chat-2').length,
    1,
  );
});

test('pinned chat:<id> session mailbox with workspacePath fails closed when closed and never launches or hijacks another chat', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const harness = createFakeOrcaHarness({
    worktrees: [{ worktreeId: wtId, path: workspacePath }],
    chats: [
      // Another open done chat of the same agent exists in the same workspace.
      {
        orcaSessionId: 'other-done-chat',
        agent: 'antigravity',
        state: 'done',
        worktreeId: wtId,
        paneKey: 'structured-agent-session-other-done-chat:leaf',
        updatedAt: Date.now(),
      },
    ],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  // Enqueue onto a pinned chat:<id> session mailbox (no configuredSessionId, workspacePath set).
  store.enqueue([makeMessage('sess-closed-1')], {
    mailboxId: 'chat:pinned-session-77',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: {
        surface: 'chat',
        orcaSessionId: 'pinned-session-77',
        workspacePath,
        worktreeId: wtId,
        agent: 'antigravity',
      },
    },
  });
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const outcome = await wakeup.flushMailbox('chat:pinned-session-77');
  assert.equal(outcome.woke, false);
  assert.match(String(outcome.reason), /agent_unknown|not open/);
  assert.notEqual(store.getWakeTarget('chat:pinned-session-77')?.deliveryInDoubt, true);
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 0);
  assert.equal(store.getWakeTarget('chat:pinned-session-77')?.driverConfig?.orcaSessionId, 'pinned-session-77');
});

test('sendOrcaChatMessage without structured acceptance evidence keeps deliveryInDoubt fenced on initial and retry responses', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;

  // 1. Bare {"ok":true} without result on initial send parks deliveryInDoubt.
  {
    const store = new MailboxStore(join(root, 'st-bare-ok', 'mailbox.json'));
    t.after(() => store.close());
    const harness = createFakeOrcaHarness({
      worktrees: [{ worktreeId: wtId, path: workspacePath }],
      chats: [{ orcaSessionId: 'sess-1', agent: 'antigravity', state: 'done', worktreeId: wtId, updatedAt: 100 }],
      onCommand: req => {
        if (req.args[0] === 'agent' && req.args[1] === 'send') {
          return { stdout: JSON.stringify({ ok: true }), exitCode: 0 };
        }
        return undefined;
      },
    });
    store.enqueue([makeMessage('bare-ok-1')], {
      mailboxId: 'stream:inbox',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', orcaSessionId: 'sess-1', workspacePath, worktreeId: wtId, agent: 'antigravity' },
      },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const outcome = await wakeup.flushMailbox('stream:inbox');
    assert.equal(outcome.woke, false);
    const target = store.getWakeTarget('stream:inbox');
    assert.equal(target?.deliveryInDoubt, true);
    assert.equal(target?.pendingWake, false);
    assert.match(String(target?.lastWakeError), /did not verify message acceptance/);
  }

  // 2. Bare {"ok":true} on --retry-request response also parks deliveryInDoubt.
  {
    const store = new MailboxStore(join(root, 'st-bare-retry', 'mailbox.json'));
    t.after(() => store.close());
    let sendCalls = 0;
    const harness = createFakeOrcaHarness({
      worktrees: [{ worktreeId: wtId, path: workspacePath }],
      chats: [{ orcaSessionId: 'sess-1', agent: 'antigravity', state: 'done', worktreeId: wtId, updatedAt: 100 }],
      onCommand: req => {
        if (req.args[0] === 'agent' && req.args[1] === 'send') {
          sendCalls += 1;
          if (sendCalls === 1) {
            return {
              stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { requestId: 'req-bare-retry' } } }),
              exitCode: 1,
            };
          }
          return { stdout: JSON.stringify({ ok: true }), exitCode: 0 };
        }
        return undefined;
      },
    });
    store.enqueue([makeMessage('bare-ok-2')], {
      mailboxId: 'stream:inbox',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', orcaSessionId: 'sess-1', workspacePath, worktreeId: wtId, agent: 'antigravity' },
      },
    });
    const wakeup = new WakeupRedriveService({
      store,
      drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
    });
    const outcome = await wakeup.flushMailbox('stream:inbox');
    assert.equal(outcome.woke, false);
    assert.equal(sendCalls, 2);
    const target = store.getWakeTarget('stream:inbox');
    assert.equal(target?.deliveryInDoubt, true);
    assert.match(String(target?.lastWakeError), /did not verify message acceptance/);
  }
});

test('unbound fixed chat selection shares single quiescence predicate and picks older quiescent chat when newer done chat has busy programStatus', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const now = Date.now();
  const harness = createFakeOrcaHarness({
    worktrees: [{
      worktreeId: wtId,
      path: workspacePath,
      agents: [
        {
          paneKey: 'structured-agent-session-chat-newer:leaf',
          address: 'orca_session_id:chat-newer',
          state: 'done',
          stateStartedAt: now - 10_000,
          updatedAt: now - 10_000,
          programStatus: { state: 'working', observedAt: now - 1_000 },
        },
        {
          paneKey: 'structured-agent-session-chat-older:leaf',
          address: 'orca_session_id:chat-older',
          state: 'done',
          stateStartedAt: now - 20_000,
          updatedAt: now - 20_000,
        },
      ],
    }],
    chats: [
      { orcaSessionId: 'chat-newer', agent: 'antigravity', state: 'done', worktreeId: wtId, paneKey: 'structured-agent-session-chat-newer:leaf', updatedAt: now },
      { orcaSessionId: 'chat-older', agent: 'antigravity', state: 'done', worktreeId: wtId, paneKey: 'structured-agent-session-chat-older:leaf', updatedAt: now - 5_000 },
    ],
  });
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const executor = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({
      executor: 'orca',
      mode: 'fixed',
      agent: 'antigravity',
      surface: 'chat',
      mailboxId: 'stream:inbox',
      workspacePath,
      worktreeId: wtId,
    }),
  });
  const receipt = await executor.execute([makeMessage('two-chat-1')], context);
  assert.equal(receipt.woke, true, `Expected direct queued delivery to newest active chat, got: ${JSON.stringify(receipt)}`);
  assert.equal(store.getWakeTarget('stream:inbox')?.driverConfig?.orcaSessionId, 'chat-newer');
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 0);
});

test('malformed agent show places, mismatched session IDs, and malformed agent list entries fail closed', async t => {
  // 1. Mixed valid done place + malformed place fails closed (never treated as idle).
  const mixedShow = await probeOrcaChatIdle(
    async () => ({
      stdout: JSON.stringify({
        ok: true,
        result: {
          orcaSessionId: 'sess-1',
          kind: 'chat',
          places: [
            { orcaSessionId: 'sess-1', kind: 'chat', state: 'done' },
            { kind: 'chat', state: 'working' }, // malformed: missing orcaSessionId
          ],
        },
      }),
      exitCode: 0,
    }),
    'orca',
    'sess-1',
  );
  assert.equal(mixedShow.idle, false);
  assert.match(String(mixedShow.reason), /Invalid Orca agent show place entry/);

  // 2. All-malformed places also fail closed.
  const allMalformedShow = await probeOrcaChatIdle(
    async () => ({
      stdout: JSON.stringify({
        ok: true,
        result: {
          orcaSessionId: 'sess-1',
          kind: 'chat',
          places: [{ kind: 'chat', state: 'working' }],
        },
      }),
      exitCode: 0,
    }),
    'orca',
    'sess-1',
  );
  assert.equal(allMalformedShow.idle, false);
  assert.match(String(allMalformedShow.reason), /Invalid Orca agent show place entry/);

  // 3. Mismatched session ID in agent show response fails closed.
  const mismatchedShow = await probeOrcaChatIdle(
    async () => ({
      stdout: JSON.stringify({
        ok: true,
        result: {
          orcaSessionId: 'other-sess',
          kind: 'chat',
          places: [{ orcaSessionId: 'other-sess', kind: 'chat', state: 'done' }],
        },
      }),
      exitCode: 0,
    }),
    'orca',
    'sess-1',
  );
  assert.equal(mismatchedShow.idle, false);
  assert.match(String(mismatchedShow.reason), /mismatched session ID/);

  // 4. Malformed chat entry in agent list fails closed and never triggers recover-absent launch.
  const root = makeDir(t);
  const workspacePath = join(root, 'ws');
  mkdirSync(workspacePath, { recursive: true });
  const wtId = `repo-1::${workspacePath}`;
  const store = new MailboxStore(join(root, 'state', 'mailbox.json'));
  t.after(() => store.close());
  const harness = createFakeOrcaHarness({
    worktrees: [{ worktreeId: wtId, path: workspacePath }],
    onCommand: req => {
      if (req.args[0] === 'agent' && req.args[1] === 'list') {
        return {
          stdout: JSON.stringify({
            ok: true,
            result: {
              truncated: false,
              agents: [
                { orcaSessionId: 'other-term', kind: 'terminal', state: 'done' },
                { kind: 'chat', state: 'working', worktreeId: wtId }, // malformed: missing orcaSessionId
              ],
            },
          }),
          exitCode: 0,
        };
      }
      return undefined;
    },
  });
  store.enqueue([makeMessage('malformed-list-1')], {
    mailboxId: 'stream:inbox',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { surface: 'chat', orcaSessionId: 'sess-1', workspacePath, worktreeId: wtId, agent: 'antigravity' },
    },
  });
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const outcome = await wakeup.flushMailbox('stream:inbox');
  assert.equal(outcome.woke, false);
  assert.match(String(outcome.reason), /Incomplete Orca agent inventory/);
  assert.equal(harness.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 0);
});
