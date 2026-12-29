import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { CommandRequest, CommandRunner, MessageEnvelope } from '../packages/index.ts';
import {
  DealerNodeRuntime,
  MailboxStore,
  OrcaBotNotFoundError,
  WakeupRedriveService,
  buildOrcaBotChatTitle,
  closeOrcaBotChat,
  createOrcaExecutorPlugin,
  createOrcaTerminalWakeupDriver,
  createOrcaWaveExecutorPlugin,
  openOrcaBotChat,
  parseOrcaBotChats,
  parseOrcaBotList,
  renameOrcaChat,
  resolveConfiguredOrcaWakeTargetPatch,
  resolveOrcaBot,
  syncOrcaTopicWakeTarget,
  validateTopicBindings,
} from '../packages/index.ts';

const context = { networkId: 'test', nodeId: `ed25519:${'b'.repeat(64)}`, traceId: 'trace-bot' };

function makeMessage(id: string, overrides: Partial<MessageEnvelope> = {}): MessageEnvelope {
  return {
    id,
    networkId: 'test',
    traceId: id,
    from: { nodeId: context.nodeId, member: 'alice', nodeName: 'laptop' },
    routing: { mode: 'unicast' },
    kind: 'collab.request.v4',
    priority: 'normal',
    subject: `Subject ${id}`,
    body: `Body ${id}`,
    payload: {},
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: '',
    ...overrides,
  };
}

function makeDir(t: { after: (fn: () => void) => void }, prefix = 'dealer-orca-bot-'): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

interface FakeBot {
  id: string;
  name: string;
  agent: string;
  paused?: boolean;
  worktreeId: string;
  path: string;
}

interface FakeBotChat {
  id: string;
  bot: string;
  title: string;
  agent: string;
  state: string;
  home?: boolean;
  homeOf?: string;
  closed?: boolean;
  mounted?: boolean;
  paneKey?: string;
  updatedAt?: number;
}

function createFakeOrcaBotHarness(initial: {
  bots: FakeBot[];
  chats: FakeBotChat[];
  childWorktrees?: Record<string, Array<{
    worktreeId: string;
    path: string;
    unverifiableTerminalCount?: number;
    liveTerminalCount?: number;
    agents?: Array<Record<string, unknown>>;
    terminals?: Array<Record<string, unknown>>;
  }>>;
  onOpen?: (bot: string, chatId: string, chat: FakeBotChat) => void;
  onClose?: (bot: string, chatId: string) => { status: 'closed' | 'already-closed' | 'refused'; reason?: string } | undefined;
  onRename?: (sessionId: string, name: string) => { stdout: string; exitCode?: number } | undefined;
  worktreePsTruncated?: boolean;
  extraAgents?: Record<string, Array<Record<string, unknown>>>;
}) {
  const state = {
    bots: initial.bots.map(b => ({ ...b })),
    chats: initial.chats.map(c => ({ ...c })),
    childWorktrees: initial.childWorktrees ? structuredClone(initial.childWorktrees) : {} as Record<string, Array<{
      worktreeId: string;
      path: string;
      unverifiableTerminalCount?: number;
      liveTerminalCount?: number;
      agents?: Array<Record<string, unknown>>;
      terminals?: Array<Record<string, unknown>>;
    }>>,
    calls: [] as CommandRequest[],
    sentMessages: [] as Array<{ sessionId: string; text: string }>,
    renamedChats: [] as Array<{ sessionId: string; name: string }>,
    openedChats: [] as Array<{ bot: string; chatId: string }>,
    closedChats: [] as Array<{ bot: string; chatId: string }>,
    worktreePsTruncated: initial.worktreePsTruncated ?? false,
    extraAgents: initial.extraAgents ?? {},
  };
  let nextChatSeq = 1;
  let nextReqSeq = 1;

  const botByWorktreeSelector = (selector?: string): FakeBot | undefined => {
    if (!selector) return undefined;
    const canonical = selector.startsWith('id:') ? selector.slice(3) : selector.startsWith('path:') ? selector.slice(5) : selector;
    return state.bots.find(b => b.worktreeId === canonical || b.path === canonical);
  };

  const runner: CommandRunner = async req => {
    state.calls.push(req);
    const args = req.args;

    if (req.command === 'git') {
      throw new Error(`git must never be invoked for Orca Bot folder worktrees (got: git ${args.join(' ')})`);
    }

    if (args[0] === 'bot' && args[1] === 'list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            bots: state.bots.map(b => ({ id: b.id, name: b.name, agent: b.agent, paused: Boolean(b.paused) })),
          },
        }),
        exitCode: 0,
      };
    }

    if (args[0] === 'bot' && args[1] === 'chats' && args[2] === 'close') {
      const chatId = args[3];
      const botName = args[args.indexOf('--bot') + 1];
      state.closedChats.push({ bot: botName, chatId });
      const override = initial.onClose?.(botName, chatId);
      if (override) {
        if (override.status === 'closed') {
          const found = state.chats.find(c => c.bot === botName && c.id === chatId);
          if (found) { found.closed = true; found.mounted = false; }
        }
        return {
          stdout: JSON.stringify({ ok: true, result: { bot: botName, chats: [{ chatId, title: chatId, ...override }] } }),
          exitCode: 0,
        };
      }
      const chat = state.chats.find(c => c.bot === botName && c.id === chatId);
      if (!chat) {
        return {
          stdout: JSON.stringify({ ok: true, result: { bot: botName, chats: [{ chatId, status: 'refused', reason: 'Chat not found' }] } }),
          exitCode: 0,
        };
      }
      if (chat.home) {
        return {
          stdout: JSON.stringify({ ok: true, result: { bot: botName, chats: [{ chatId, title: chat.title, status: 'refused', reason: 'It is a Home Chat.' }] } }),
          exitCode: 0,
        };
      }
      if (chat.closed) {
        return {
          stdout: JSON.stringify({ ok: true, result: { bot: botName, chats: [{ chatId, title: chat.title, status: 'already-closed' }] } }),
          exitCode: 0,
        };
      }
      chat.closed = true;
      chat.mounted = false;
      return {
        stdout: JSON.stringify({ ok: true, result: { bot: botName, chats: [{ chatId, title: chat.title, status: 'closed' }] } }),
        exitCode: 0,
      };
    }

    if (args[0] === 'bot' && args[1] === 'chats' && args[2] === 'open') {
      const chatId = args[3];
      const botName = args[args.indexOf('--bot') + 1];
      state.openedChats.push({ bot: botName, chatId });
      const chat = state.chats.find(c => c.bot === botName && c.id === chatId);
      if (!chat) {
        return { stdout: JSON.stringify({ ok: false, error: { code: 'not_found', message: `Chat ${chatId} not found` } }), exitCode: 1 };
      }
      if (initial.onOpen) {
        initial.onOpen(botName, chatId, chat);
      } else {
        chat.closed = false;
        chat.mounted = true;
      }
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { bot: botName, chatId, sessionId: chatId, title: chat.title, focused: false },
        }),
        exitCode: 0,
      };
    }

    if (args[0] === 'bot' && args[1] === 'chats') {
      const botName = args[args.indexOf('--bot') + 1];
      const all = args.includes('--all');
      const bot = state.bots.find(b => b.name === botName);
      if (!bot) {
        return { stdout: JSON.stringify({ ok: false, error: { code: 'bot_not_found', message: `Bot ${botName} not found` } }), exitCode: 1 };
      }
      const chats = state.chats
        .filter(c => c.bot === botName && (all || !c.closed))
        .map(c => ({
          id: c.id,
          title: c.title,
          lastActivityAt: c.updatedAt ?? 1000,
          home: Boolean(c.home),
          ...(c.homeOf !== undefined ? { homeOf: c.homeOf } : {}),
          self: false,
          closed: Boolean(c.closed),
        }));
      return { stdout: JSON.stringify({ ok: true, result: { bot: botName, chats } }), exitCode: 0 };
    }

    if (args[0] === 'chat' && args[1] === 'rename') {
      const sessionId = args[args.indexOf('--session') + 1];
      const name = args[args.indexOf('--name') + 1];
      state.renamedChats.push({ sessionId, name });
      const custom = initial.onRename?.(sessionId, name);
      if (custom) return custom;
      const chat = state.chats.find(c => c.id === sessionId);
      if (chat) chat.title = name;
      return { stdout: JSON.stringify({ ok: true, result: { name, applied: true } }), exitCode: 0 };
    }

    if (args[0] === 'worktree' && args[1] === 'ps') {
      const worktrees: Array<Record<string, unknown>> = [];
      for (const b of state.bots) {
        const children = state.childWorktrees[b.name] ?? [];
        worktrees.push({
          worktreeId: b.worktreeId,
          path: b.path,
          displayName: b.path.split('/').at(-1),
          bot: b.name,
          botHome: true,
          childWorktreeIds: children.map(c => c.worktreeId),
          liveTerminalCount: 0,
          unverifiableTerminalCount: 0,
          terminalVerdict: 'none',
          agents: state.extraAgents[b.name] ?? state.chats
            .filter(c => c.bot === b.name && c.mounted)
            .map(c => ({
              paneKey: c.paneKey ?? `structured-agent-session-${c.id}:leaf`,
              address: `orca_session_id:${c.id}`,
              orcaSessionId: c.id,
              state: c.state,
              agentType: c.agent,
              updatedAt: c.updatedAt ?? 1000,
            })),
        });
        for (const child of children) {
          worktrees.push({
            worktreeId: child.worktreeId,
            path: child.path,
            displayName: child.path.split('/').at(-1),
            childWorktreeIds: [],
            liveTerminalCount: child.liveTerminalCount ?? (child.terminals?.length ?? 0),
            unverifiableTerminalCount: child.unverifiableTerminalCount ?? 0,
            terminalVerdict: (child.terminals?.length ?? 0) > 0 ? 'live' : 'none',
            agents: child.agents ?? [],
          });
        }
      }
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: state.worktreePsTruncated,
            worktrees,
          },
        }),
        exitCode: 0,
      };
    }

    if (args[0] === 'terminal' && args[1] === 'list') {
      const wtSelector = args[args.indexOf('--worktree') + 1];
      const canonical = wtSelector.startsWith('id:') ? wtSelector.slice(3) : wtSelector.startsWith('path:') ? wtSelector.slice(5) : wtSelector;
      const allChildren = Object.values(state.childWorktrees).flat();
      const child = allChildren.find(c => c.worktreeId === canonical || c.path === canonical);
      return {
        stdout: JSON.stringify({ ok: true, result: { truncated: false, terminals: child?.terminals ?? [] } }),
        exitCode: 0,
      };
    }

    if (args[0] === 'agent' && args[1] === 'list') {
      const wtSelector = args[args.indexOf('--worktree') + 1];
      const bot = botByWorktreeSelector(wtSelector);
      const agents = bot
        ? state.chats
            .filter(c => c.bot === bot.name && c.mounted && !c.closed)
            .map(c => ({
              orcaSessionId: c.id,
              kind: 'chat',
              agent: c.agent,
              state: c.state,
              worktreeId: bot.worktreeId,
              paneKey: c.paneKey ?? `structured-agent-session-${c.id}:leaf`,
              updatedAt: c.updatedAt ?? 1000,
            }))
        : [];
      return { stdout: JSON.stringify({ ok: true, result: { agents, truncated: false } }), exitCode: 0 };
    }

    if (args[0] === 'agent' && args[1] === 'launch') {
      const agent = args[args.indexOf('--agent') + 1];
      const wtSelector = args[args.indexOf('--worktree') + 1];
      const surface = args[args.indexOf('--surface') + 1];
      assert.equal(surface, 'chat');
      const bot = botByWorktreeSelector(wtSelector);
      assert.ok(bot, `Unknown bot worktree selector: ${wtSelector}`);
      const id = `bot-sub-${nextChatSeq++}`;
      state.chats.push({
        id,
        bot: bot.name,
        title: 'New Chat',
        agent,
        state: 'done',
        home: false,
        closed: false,
        mounted: false, // Mirrors real Orca: brand-new empty chat has places: [] until first send.
        freshLaunch: true,
        updatedAt: Date.now(),
      } as FakeBotChat & { freshLaunch?: boolean });
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            outcome: { kind: 'structured', sessionId: id, handle: `structured-agent-session-${id}` },
            worktreeId: bot.worktreeId,
            operationId: `op-${id}`,
          },
        }),
        exitCode: 0,
      };
    }

    if (args[0] === 'agent' && args[1] === 'show') {
      const rawAddr = args[2];
      const id = rawAddr.startsWith('orca_session_id:') ? rawAddr.slice('orca_session_id:'.length) : rawAddr;
      const chat = state.chats.find(c => c.id === id);
      if (!chat) {
        return { stdout: JSON.stringify({ ok: false, error: { code: 'agent_unknown', message: 'unknown' } }), exitCode: 1 };
      }
      const bot = state.bots.find(b => b.name === chat.bot)!;
      const places = chat.mounted
        ? [{
            orcaSessionId: chat.id,
            kind: 'chat',
            agent: chat.agent,
            state: chat.state,
            worktreeId: bot.worktreeId,
            paneKey: chat.paneKey ?? `structured-agent-session-${chat.id}:leaf`,
          }]
        : [];
      return {
        stdout: JSON.stringify({ ok: true, result: { orcaSessionId: chat.id, kind: 'chat', places } }),
        exitCode: 0,
      };
    }

    if (args[0] === 'agent' && args[1] === 'send') {
      const rawAddr = args[2];
      const id = rawAddr.startsWith('orca_session_id:') ? rawAddr.slice('orca_session_id:'.length) : rawAddr;
      const text = args[3];
      const chat = state.chats.find(c => c.id === id) as (FakeBotChat & { freshLaunch?: boolean }) | undefined;
      if (!chat || chat.closed || (!chat.mounted && !chat.freshLaunch)) {
        return { stdout: JSON.stringify({ ok: false, error: { code: 'agent_unknown', message: 'unknown', data: { effectsApplied: false } } }), exitCode: 1 };
      }
      chat.mounted = true;
      chat.closed = false;
      chat.freshLaunch = false;
      state.sentMessages.push({ sessionId: id, text });
      const requestId = `req-${nextReqSeq++}`;
      return { stdout: JSON.stringify({ ok: true, result: { status: 'accepted', requestId } }), exitCode: 0 };
    }

    throw new Error(`Unexpected command in bot harness: ${req.command} ${args.join(' ')}`);
  };

  return { runner, state };
}

test('Matrix 1: targetBot validation, mutual-exclusion matrix, payload security boundary, and config switching', async t => {
  const dir = makeDir(t);
  const store = new MailboxStore(join(dir, 'mailbox.sqlite'));
  t.after(() => store.close());

  // Valid targetBot bindings (surface defaults to chat; fixed and wave both accepted)
  validateTopicBindings({
    '*': { executor: 'orca', mode: 'fixed', targetBot: 'dealer-inbox', mailboxId: 'stream:inbox' },
    'collab.request.v4': { executor: 'orca', mode: 'wave', targetBot: 'dealer-inbox', maxConcurrency: 4, rotateAfterWaves: 1 },
    'alert.v1': { executor: 'orca-wave', targetBot: 'dealer-inbox', surface: 'chat', agent: 'antigravity', maxConcurrency: 2 },
  }, ['orca', 'orca-wave', 'orca-spawn']);

  // Invalid mutual-exclusion combinations (all fail-closed)
  const invalidBindings: Array<[string, Record<string, unknown>]> = [
    ['surface: terminal', { executor: 'orca', mode: 'fixed', targetBot: 'b', surface: 'terminal', mailboxId: 'stream:inbox' }],
    ['orca-spawn', { executor: 'orca-spawn', targetBot: 'b' }],
    ['mode: spawn', { executor: 'orca', mode: 'spawn', targetBot: 'b' }],
    ['workspacePath', { executor: 'orca', mode: 'wave', targetBot: 'b', workspacePath: '/tmp/ws', mailboxId: 'stream:inbox' }],
    ['worktreeId', { executor: 'orca', mode: 'wave', targetBot: 'b', worktreeId: 'folder:123', mailboxId: 'stream:inbox' }],
    ['projectId', { executor: 'orca', mode: 'wave', targetBot: 'b', projectId: 'my-proj', mailboxId: 'stream:inbox' }],
    ['autoCreateWorkspace: true', { executor: 'orca', mode: 'wave', targetBot: 'b', autoCreateWorkspace: true, mailboxId: 'stream:inbox' }],
    ['terminalHandle', { executor: 'orca', mode: 'wave', targetBot: 'b', terminalHandle: 'term_1', mailboxId: 'stream:inbox' }],
    ['runId', { executor: 'orca', mode: 'wave', targetBot: 'b', runId: 'run_1', mailboxId: 'stream:inbox' }],
    ['interactiveCommand', { executor: 'orca', mode: 'wave', targetBot: 'b', interactiveCommand: 'codex', mailboxId: 'stream:inbox' }],
    ['resumeCommand', { executor: 'orca', mode: 'wave', targetBot: 'b', resumeCommand: 'codex resume {{sessionId}}', mailboxId: 'stream:inbox' }],
    ['sessionId', { executor: 'orca', mode: 'fixed', targetBot: 'b', sessionId: 'sess-1', mailboxId: 'stream:inbox' }],
    ['fixed + rotateAfterWaves', { executor: 'orca', mode: 'fixed', targetBot: 'b', rotateAfterWaves: 1, mailboxId: 'stream:inbox' }],
    ['fixed + maxConcurrency > 1', { executor: 'orca', mode: 'fixed', targetBot: 'b', maxConcurrency: 2, mailboxId: 'stream:inbox' }],
  ];
  for (const [label, binding] of invalidBindings) {
    assert.throws(
      () => validateTopicBindings({ '*': binding }, ['orca', 'orca-wave', 'orca-spawn']),
      /Invalid topic binding/,
      `Expected rejection for ${label}`,
    );
  }

  // Security boundary: inbound payload.targetBot is strictly ignored by orca-wave / orca
  const waveExec = createOrcaWaveExecutorPlugin({ store, cwd: '/receiver/ws' });
  await waveExec.execute([makeMessage('msg-sec', { payload: { targetBot: 'hijacked-bot' } })], context, {});
  const target = store.getWakeTarget('stream:collab.request.v4');
  assert.ok(target);
  assert.equal(target.driverConfig?.targetBot, undefined);
  assert.equal(target.driverConfig?.workspacePath, '/receiver/ws');

  // Hot-switch worktree -> botA -> botA (no revision bump) -> botB -> worktree
  store.upsertWakeTarget('stream:switch', {
    driver: 'orca-terminal',
    driverConfig: { workspacePath: '/repo/ws', worktreeId: 'wt-1', terminalHandle: 'term_old', paneKey: 'pane-1' },
  });
  syncOrcaTopicWakeTarget({
    binding: { executor: 'orca', mode: 'wave', targetBot: 'bot-a', mailboxId: 'stream:switch' },
    mailboxId: 'stream:switch',
    projectRoot: '/repo',
    store,
  });
  const afterBotA = store.getWakeTarget('stream:switch')!;
  assert.equal(afterBotA.driverConfig?.targetBot, 'bot-a');
  assert.equal(afterBotA.driverConfig?.surface, 'chat');
  assert.equal(afterBotA.driverConfig?.workspacePath, undefined);
  assert.equal(afterBotA.driverConfig?.worktreeId, undefined);
  assert.equal(afterBotA.driverConfig?.terminalHandle, undefined);
  assert.equal(afterBotA.driverConfig?.autoCreateWorkspace, undefined);
  assert.equal(afterBotA.rotateAfterWaves, 1);

  // Cache resolved bot runtime fields and verify same-bot sync preserves them without bumping bindingRevision
  store.updateWakeDriverConfigIfCurrent('stream:switch', afterBotA.bindingRevision ?? 0, {
    worktreeId: 'folder:bot-a',
    workspacePath: '/bots/bot-a',
    orcaSessionId: 'sub-a1',
    retiredOrcaSessionId: 'sub-a0',
  });
  const revBefore = store.getWakeTarget('stream:switch')!.bindingRevision;
  syncOrcaTopicWakeTarget({
    binding: { executor: 'orca', mode: 'wave', targetBot: 'bot-a', mailboxId: 'stream:switch' },
    mailboxId: 'stream:switch',
    store,
  });
  const afterSameBot = store.getWakeTarget('stream:switch')!;
  assert.equal(afterSameBot.bindingRevision, revBefore);
  assert.equal(afterSameBot.driverConfig?.worktreeId, 'folder:bot-a');
  assert.equal(afterSameBot.driverConfig?.workspacePath, '/bots/bot-a');
  assert.equal(afterSameBot.driverConfig?.orcaSessionId, 'sub-a1');
  assert.equal(afterSameBot.driverConfig?.retiredOrcaSessionId, 'sub-a0');

  // Switch bot-a -> bot-b resets stale fields cleanly
  const switchPatch = resolveConfiguredOrcaWakeTargetPatch(afterSameBot, {
    mailboxId: 'stream:switch',
    targetBot: 'bot-b',
    configuredSurface: 'chat',
    hasTopicBinding: true,
    authoritativeConfig: true,
  });
  assert.equal(switchPatch.driverConfig?.targetBot, 'bot-b');
  assert.equal(switchPatch.driverConfig?.workspacePath, undefined);
  assert.equal(switchPatch.driverConfig?.worktreeId, undefined);
  assert.equal(switchPatch.driverConfig?.orcaSessionId, undefined);
  assert.equal(switchPatch.driverConfig?.retiredOrcaSessionId, undefined);
});

test('Matrix 2: mode=fixed dynamic Home Chat tracks non-matching path, bot new-chat rotation, and unmounted open', async t => {
  const dir = makeDir(t);
  const store = new MailboxStore(join(dir, 'mailbox.sqlite'));
  t.after(() => store.close());

  const harness = createFakeOrcaBotHarness({
    bots: [
      { id: 'bot-1', name: 'mini-monitor', agent: 'antigravity', worktreeId: 'folder:63fed729', path: '/Users/dev/.orca/bots/orca' },
    ],
    chats: [
      // Unmounted Home Chat initially (open in bot chats, places: [] in agent show/list)
      { id: 'home-1', bot: 'mini-monitor', title: 'Home', agent: 'antigravity', state: 'done', home: true, homeOf: 'owner', mounted: false },
    ],
  });

  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const exec = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({ executor: 'orca', mode: 'fixed', targetBot: 'mini-monitor', mailboxId: 'stream:inbox' }),
  });

  // Sync wake target (also verify global wave.rotateAfterWaves does not override fixed targetBot)
  syncOrcaTopicWakeTarget({
    binding: { executor: 'orca', mode: 'fixed', targetBot: 'mini-monitor', mailboxId: 'stream:inbox' },
    mailboxId: 'stream:inbox',
    store,
    wave: { rotateAfterWaves: 6 },
  });
  assert.equal(store.getWakeTarget('stream:inbox')!.rotateAfterWaves, undefined);

  // Read-only probeSlot must NEVER invoke `bot chats open`
  const probe = await wakeup.probeSlot('stream:inbox');
  assert.equal(probe.ready, true);
  assert.equal(probe.busy, false);
  assert.equal(harness.state.openedChats.length, 0);

  // Wave 1: delivers to unmounted Home Chat by opening it first, using authoritative path `/Users/dev/.orca/bots/orca`
  const msg1 = makeMessage('m-fixed-1', { semantic: { type: 'message', threadId: 'thr-fixed-1' } });
  const r1 = await exec.execute([msg1], context, {});
  assert.equal(r1.woke, true, `r1 failed: ${r1.reason}`);
  assert.deepEqual(harness.state.openedChats, [{ bot: 'mini-monitor', chatId: 'home-1' }]);
  assert.equal(harness.state.sentMessages.length, 1);
  assert.equal(harness.state.sentMessages[0].sessionId, 'home-1');
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.workspacePath, '/Users/dev/.orca/bots/orca');
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.worktreeId, 'folder:63fed729');
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.orcaSessionId, 'home-1');
  // Never auto-populates workspaceComment or invokes worktree set
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.workspaceComment, undefined);
  assert.equal(harness.state.calls.some(c => c.args[0] === 'worktree' && c.args[1] === 'set'), false);

  // Acknowledge Wave 1
  const leased1 = store.check({ mailboxId: 'stream:inbox' });
  assert.ok(leased1.deliveryId);
  store.ack(leased1.deliveryId, 'stream:inbox');

  // Simulate `orca bot new-chat`: old home-1 becomes non-home, new home-2 becomes owner Home Chat
  harness.state.chats[0].home = false;
  harness.state.chats.push({
    id: 'home-2', bot: 'mini-monitor', title: 'Home 2', agent: 'antigravity', state: 'done', home: true, homeOf: 'owner', mounted: true,
  });

  // Same-thread follow-up message automatically follows new Home Chat home-2 (never pinned to old chat:home-1!)
  const msg2 = makeMessage('m-fixed-2', { semantic: { type: 'reply', threadId: 'thr-fixed-1', replyToId: 'm-fixed-1' } });
  const r2 = await exec.execute([msg2], context, {});
  assert.equal(r2.woke, true);
  assert.equal(harness.state.sentMessages.length, 2);
  assert.equal(harness.state.sentMessages[1].sessionId, 'home-2');
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.orcaSessionId, 'home-2');
  assert.equal(harness.state.closedChats.length, 0);
  assert.equal(store.getWakeTarget('chat:home-1'), undefined);
});

test('Matrix 3 & 4: mode=wave sub-chat launch, rename, maxConcurrency pool, retirement close/refusal, and delayed chat:<id> reopen', async t => {
  const dir = makeDir(t);
  const store = new MailboxStore(join(dir, 'mailbox.sqlite'));
  t.after(() => store.close());

  let closeOverride: ((bot: string, chatId: string) => { status: 'closed' | 'already-closed' | 'refused'; reason?: string } | undefined) | undefined;
  let renameShouldFail = false;

  const harness = createFakeOrcaBotHarness({
    bots: [
      { id: 'bot-inbox', name: 'dealer-inbox', agent: 'antigravity', worktreeId: 'folder:38a53f8f', path: '/Users/dev/.orca/bots/dealer-inbox' },
    ],
    chats: [
      { id: 'home-owner', bot: 'dealer-inbox', title: 'Home', agent: 'antigravity', state: 'done', home: true, homeOf: 'owner', mounted: true },
    ],
    onClose: (bot, chatId) => closeOverride?.(bot, chatId),
    onRename: () => renameShouldFail ? { stdout: JSON.stringify({ ok: false, error: { message: 'rename failed' } }), exitCode: 1 } : undefined,
  });

  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const binding = {
    executor: 'orca',
    mode: 'wave' as const,
    targetBot: 'dealer-inbox',
    mailboxId: 'stream:inbox',
    rotateAfterWaves: 1,
    maxConcurrency: 3,
  };
  const exec = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => binding,
  });

  // Sync base target before any message arrives (tests cold slot inheritance for stream:inbox:2 without workspacePath!)
  syncOrcaTopicWakeTarget({ binding, mailboxId: 'stream:inbox', store });
  assert.equal(wakeup.canInheritSlot('stream:inbox:2', 'stream:inbox'), true);

  // Wave 1 (Thread A): launches fresh sub-chat bot-sub-1, renames it with truncated <=64 char title, never hijacks home-owner
  const longSubject = `Investigate   production   latency\nspike across all clusters ${'x'.repeat(40)}`;
  assert.ok(buildOrcaBotChatTitle('stream:inbox', { items: [{ envelope: { subject: longSubject } } as any] }).length <= 64);
  const msgA = makeMessage('m-wave-a', { subject: longSubject, semantic: { type: 'message', threadId: 'thr-a' } });
  const resA = await exec.execute([msgA], context, {});
  assert.equal(resA.woke, true, `resA failed: ${resA.reason}`);
  assert.equal(resA.mailboxId, 'stream:inbox');
  assert.equal(harness.state.sentMessages[0].sessionId, 'bot-sub-1');
  assert.notEqual(harness.state.sentMessages[0].sessionId, 'home-owner');
  assert.equal(harness.state.renamedChats.length, 1);
  assert.equal(harness.state.renamedChats[0].sessionId, 'bot-sub-1');
  assert.ok(harness.state.renamedChats[0].name.length <= 64);
  assert.equal(harness.state.renamedChats[0].name.includes('\n'), false);

  // Mark bot-sub-1 working and lease Thread A; Thread B arrives concurrently -> spills to stream:inbox:2 with bot-sub-2!
  const leaseA = store.check({ mailboxId: 'stream:inbox' });
  harness.state.chats.find(c => c.id === 'bot-sub-1')!.state = 'working';
  const msgB = makeMessage('m-wave-b', { subject: 'Thread B task', semantic: { type: 'message', threadId: 'thr-b' } });
  const resB = await exec.execute([msgB], context, {});
  assert.equal(resB.woke, true);
  assert.equal(resB.mailboxId, 'stream:inbox:2');
  assert.equal(harness.state.sentMessages[1].sessionId, 'bot-sub-2');
  assert.equal(harness.state.renamedChats[1].name, 'Thread B task');

  // Acknowledge Thread A and mark bot-sub-1 done -> Thread C triggers rotation on stream:inbox & closes bot-sub-1!
  store.ack(leaseA.deliveryId!, 'stream:inbox');
  harness.state.chats.find(c => c.id === 'bot-sub-1')!.state = 'done';
  // Verify best-effort rename failure does not block rotation/delivery
  renameShouldFail = true;
  const msgC = makeMessage('m-wave-c', { subject: 'Thread C task', semantic: { type: 'message', threadId: 'thr-c' } });
  const resC = await exec.execute([msgC], context, {});
  renameShouldFail = false;
  assert.equal(resC.woke, true);
  assert.equal(resC.mailboxId, 'stream:inbox');
  assert.equal(harness.state.sentMessages[2].sessionId, 'bot-sub-3');
  assert.deepEqual(harness.state.closedChats, [{ bot: 'dealer-inbox', chatId: 'bot-sub-1' }]);
  assert.equal(harness.state.chats.find(c => c.id === 'bot-sub-1')!.closed, true);
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.retiredOrcaSessionId, undefined);

  // Matrix 4: Delayed reply on Thread A (pinned to closed chat:bot-sub-1) auto-reopens via `bot chats open`!
  const pinnedTarget = store.getWakeTarget('chat:bot-sub-1');
  assert.ok(pinnedTarget);
  assert.equal(pinnedTarget.driverConfig?.targetBot, 'dealer-inbox');

  // Read-only probeSlot on closed chat:bot-sub-1 checks `--all` and NEVER invokes `bot chats open`
  const probeClosed = await wakeup.probeSlot('chat:bot-sub-1');
  assert.equal(probeClosed.ready, true);
  assert.equal(harness.state.openedChats.length, 0);

  const replyA = makeMessage('m-reply-a', {
    subject: 'Re: Thread A',
    semantic: { type: 'reply', threadId: 'thr-a', replyToId: 'm-wave-a' },
  });
  const resReplyA = await exec.execute([replyA], context, {});
  assert.equal(resReplyA.woke, true);
  assert.equal(resReplyA.mailboxId, 'chat:bot-sub-1');
  assert.deepEqual(harness.state.openedChats, [{ bot: 'dealer-inbox', chatId: 'bot-sub-1' }]);
  assert.equal(harness.state.sentMessages[3].sessionId, 'bot-sub-1');

  // Matrix 3 refusal handling: transient refusal (user viewing) keeps retiredOrcaSessionId without blocking or parking!
  const leaseC = store.check({ mailboxId: 'stream:inbox' });
  store.ack(leaseC.deliveryId!, 'stream:inbox');
  closeOverride = () => ({ status: 'refused', reason: 'User is currently viewing this chat.' });
  const msgD = makeMessage('m-wave-d', { subject: 'Thread D task', semantic: { type: 'message', threadId: 'thr-d' } });
  const resD = await exec.execute([msgD], context, {});
  assert.equal(resD.woke, true);
  assert.equal(harness.state.sentMessages[4].sessionId, 'bot-sub-4');
  assert.equal(store.getWakeTarget('stream:inbox')!.deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.retiredOrcaSessionId, 'bot-sub-3');

  // Next rotation retries bot-sub-3 (still refused -> overwrites with bot-sub-4 and closes bot-sub-4 cleanly!)
  const leaseD = store.check({ mailboxId: 'stream:inbox' });
  store.ack(leaseD.deliveryId!, 'stream:inbox');
  closeOverride = (_bot, chatId) =>
    chatId === 'bot-sub-3'
      ? { status: 'refused', reason: 'User is currently viewing this chat.' }
      : { status: 'closed' };
  const msgE = makeMessage('m-wave-e', { subject: 'Thread E task', semantic: { type: 'message', threadId: 'thr-e' } });
  const resE = await exec.execute([msgE], context, {});
  assert.equal(resE.woke, true);
  assert.equal(harness.state.sentMessages[5].sessionId, 'bot-sub-5');
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.retiredOrcaSessionId, undefined);

  // Permanent refusal (e.g. Slack thread) clears retiredOrcaSessionId so it does not loop forever
  const leaseE = store.check({ mailboxId: 'stream:inbox' });
  store.ack(leaseE.deliveryId!, 'stream:inbox');
  closeOverride = () => ({ status: 'refused', reason: 'Slack thread cannot be closed.' });
  const msgF = makeMessage('m-wave-f', { subject: 'Thread F task', semantic: { type: 'message', threadId: 'thr-f' } });
  const resF = await exec.execute([msgF], context, {});
  assert.equal(resF.woke, true);
  assert.equal(store.getWakeTarget('stream:inbox')!.driverConfig?.retiredOrcaSessionId, undefined);

  // Missing chat in `--all` fails closed cleanly
  store.upsertWakeTarget('chat:ghost-chat', {
    driver: 'orca-terminal',
    driverConfig: { surface: 'chat', targetBot: 'dealer-inbox', orcaSessionId: 'ghost-chat' },
  });
  const ghostProbe = await wakeup.probeSlot('chat:ghost-chat');
  assert.equal(ghostProbe.ready, false);
  assert.match(ghostProbe.reason ?? '', /not found/);
});

test('Matrix 5: paused bot defers and recovers, missing bot disarms, malformed/truncated inventories fail closed', async t => {
  const dir = makeDir(t);
  const store = new MailboxStore(join(dir, 'mailbox.sqlite'));
  t.after(() => store.close());

  const harness = createFakeOrcaBotHarness({
    bots: [
      { id: 'bot-p', name: 'paused-bot', agent: 'antigravity', paused: true, worktreeId: 'folder:p1', path: '/bots/paused-bot' },
    ],
    chats: [
      { id: 'home-p', bot: 'paused-bot', title: 'Home', agent: 'antigravity', state: 'done', home: true, mounted: true },
    ],
  });

  let clock = Date.now() + 5_000;
  const wakeup = new WakeupRedriveService({
    store,
    now: () => clock,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const exec = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: kind =>
      kind === 'missing.v1'
        ? { executor: 'orca', mode: 'fixed', targetBot: 'ghost-bot', mailboxId: 'stream:missing' }
        : { executor: 'orca', mode: 'fixed', targetBot: 'paused-bot', mailboxId: 'stream:paused' },
  });

  // Probe before enqueue sees paused directly from Orca bot driver
  syncOrcaTopicWakeTarget({
    binding: { executor: 'orca', mode: 'fixed', targetBot: 'paused-bot', mailboxId: 'stream:paused' },
    mailboxId: 'stream:paused',
    store,
  });
  const pProbe = await wakeup.probeSlot('stream:paused');
  assert.equal(pProbe.busy, true);
  assert.match(pProbe.reason ?? '', /paused/);

  // Paused bot defers cleanly, retains queued mail, and delivers once unpaused
  const rPaused = await exec.execute([makeMessage('m-paused')], context, {});
  assert.equal(rPaused.woke, false);
  assert.match(rPaused.reason ?? '', /paused/);
  assert.equal(store.getWakeTarget('stream:paused')!.pendingWake, true);

  harness.state.bots[0].paused = false;
  clock += 60_000;
  const flushed = await wakeup.flushMailbox('stream:paused');
  assert.equal(flushed.woke, true);
  assert.equal(harness.state.sentMessages[0].sessionId, 'home-p');

  // Missing bot triggers disarm (no infinite 10s retry loop)
  const rMissing = await exec.execute([makeMessage('m-missing', { kind: 'missing.v1' })], context, {});
  assert.equal(rMissing.woke, false);
  assert.equal(store.getWakeTarget('stream:missing')!.pendingWake, false);
  const mProbe = await wakeup.probeSlot('stream:missing');
  assert.equal(mProbe.ready, false);
  assert.match(mProbe.reason ?? '', /not found/);

  // Direct parser & resolver fail-closed tests
  assert.throws(() => parseOrcaBotList('not-json'), /malformed JSON/);
  assert.throws(() => parseOrcaBotList(JSON.stringify({ ok: false, error: { message: 'boom' } })), /boom/);
  assert.throws(() => parseOrcaBotChats(JSON.stringify({ ok: true, result: { bot: 'other', chats: [] } }), 'expected'), /mismatched bot/);
  await assert.rejects(() => resolveOrcaBot(harness.runner, 'orca', 'nonexistent'), OrcaBotNotFoundError);

  // Truncated worktree ps fails closed
  harness.state.worktreePsTruncated = true;
  await assert.rejects(() => resolveOrcaBot(harness.runner, 'orca', 'paused-bot'), /Incomplete Orca workspace inventory/);
  harness.state.worktreePsTruncated = false;

  // Ambiguous owner Home Chats fail closed
  harness.state.chats.push({ id: 'home-p2', bot: 'paused-bot', title: 'Home 2', agent: 'antigravity', state: 'done', home: true, mounted: true });
  await assert.rejects(() => resolveOrcaBot(harness.runner, 'orca', 'paused-bot'), /Ambiguous open owner Home Chats/);

  // Direct mutation helpers validate structured responses
  const badRunner: CommandRunner = async () => ({ stdout: JSON.stringify({ ok: true, result: { chats: [] } }), exitCode: 0 });
  await assert.rejects(() => closeOrcaBotChat(badRunner, 'orca', 'paused-bot', 'c1'), /invalid result/);
  await assert.rejects(() => openOrcaBotChat(badRunner, 'orca', 'paused-bot', 'c1'), /mismatched chat ID/);
  const okRenameRunner: CommandRunner = async () => ({ stdout: JSON.stringify({ ok: true, result: { name: 'Title', applied: true } }), exitCode: 0 });
  assert.deepEqual(await renameOrcaChat(okRenameRunner, 'orca', 'c1', 'Title\nLine2'), { name: 'Title', applied: true });
});

test('Regression: unmounted and reopened Bot chats enforce descendant quiescence and fail closed on empty places', async t => {
  const dir = makeDir(t);
  const store = new MailboxStore(join(dir, 'mailbox.sqlite'));
  t.after(() => store.close());

  let keepEmptyPlacesOnOpen = false;
  let spawnBusyChildOnOpen = false;

  const harness = createFakeOrcaBotHarness({
    bots: [
      { id: 'bot-q', name: 'quiesce-bot', agent: 'antigravity', worktreeId: 'folder:q1', path: '/bots/quiesce-bot' },
    ],
    chats: [
      { id: 'home-q', bot: 'quiesce-bot', title: 'Home', agent: 'antigravity', state: 'done', home: true, homeOf: 'owner', mounted: false },
      { id: 'sub-closed', bot: 'quiesce-bot', title: 'Sub', agent: 'antigravity', state: 'done', home: false, closed: true, mounted: false },
    ],
    childWorktrees: {
      'quiesce-bot': [
        {
          worktreeId: 'repo::/bots/quiesce-bot-child',
          path: '/bots/quiesce-bot-child',
          unverifiableTerminalCount: 0,
          agents: [{ address: 'orca_session_id:child-agent', state: 'working', agentType: 'antigravity' }],
          terminals: [{ handle: 'term-child', connected: true, writable: true }],
        },
      ],
    },
    onOpen: (_bot, _chatId, chat) => {
      chat.closed = false;
      chat.mounted = !keepEmptyPlacesOnOpen;
      if (spawnBusyChildOnOpen) {
        harness.state.childWorktrees['quiesce-bot'] = [{
          worktreeId: 'repo::/bots/quiesce-bot-child-late',
          path: '/bots/quiesce-bot-child-late',
          unverifiableTerminalCount: 0,
          agents: [{ address: 'orca_session_id:late-child', state: 'working', agentType: 'antigravity' }],
          terminals: [{ handle: 'term-late', connected: true, writable: true }],
        }];
      }
    },
  });

  let clock = Date.now() + 5_000;
  const wakeup = new WakeupRedriveService({
    store,
    now: () => clock,
    drivers: [createOrcaTerminalWakeupDriver({ commandRunner: harness.runner, enableReadinessSubscription: false })],
  });
  const exec = createOrcaExecutorPlugin({
    store,
    wakeup,
    commandRunner: harness.runner,
    resolveTopicBinding: () => ({ executor: 'orca', mode: 'fixed', targetBot: 'quiesce-bot', mailboxId: 'stream:home' }),
  });

  syncOrcaTopicWakeTarget({
    binding: { executor: 'orca', mode: 'fixed', targetBot: 'quiesce-bot', mailboxId: 'stream:home' },
    mailboxId: 'stream:home',
    store,
  });

  // 1a. Busy child worktree keeps probeSlot busy (for slot pooling) without calling `bot chats open`,
  // while direct queued delivery to Home Chat opens the unmounted chat and queues via `agent send`.
  const busyProbe = await wakeup.probeSlot('stream:home');
  assert.equal(busyProbe.busy, true);
  assert.equal(busyProbe.ready, false);
  assert.equal(harness.state.openedChats.length, 0);

  const queuedRes = await exec.execute([makeMessage('m-desc-1')], context, {});
  assert.equal(queuedRes.woke, true);
  assert.equal(harness.state.openedChats.length, 1);
  assert.equal(harness.state.sentMessages.length, 1);
  assert.equal(harness.state.sentMessages[0].sessionId, 'home-q');

  // 1b. Unverifiable child worktree keeps probeSlot busy without opening the chat.
  harness.state.chats[0].mounted = false;
  harness.state.childWorktrees['quiesce-bot'] = [{
    worktreeId: 'repo::/bots/quiesce-bot-unverifiable',
    path: '/bots/quiesce-bot-unverifiable',
    unverifiableTerminalCount: 1,
    agents: [],
    terminals: [],
  }];
  store.ack(store.check({ mailboxId: 'stream:home' }).deliveryId!, 'stream:home');
  const unverifiableProbe = await wakeup.probeSlot('stream:home');
  assert.equal(unverifiableProbe.busy, true);
  assert.match(unverifiableProbe.reason ?? '', /unverifiable/i);
  assert.equal(harness.state.openedChats.length, 1);

  // 2a. Reopened Home Chat still unmounted after `bot chats open` defers cleanly via agent_unknown (no fence),
  // then succeeds once mounted.
  harness.state.childWorktrees['quiesce-bot'] = [];
  keepEmptyPlacesOnOpen = true;
  store.enqueue([makeMessage('m-home-reopen')], { mailboxId: 'stream:home' });
  clock += 60_000;
  const emptyHomeFlush = await wakeup.flushMailbox('stream:home');
  assert.equal(emptyHomeFlush.woke, false);
  assert.equal(store.getWakeTarget('stream:home')!.pendingWake, true);
  assert.notEqual(store.getWakeTarget('stream:home')!.deliveryInDoubt, true);
  assert.equal(harness.state.sentMessages.length, 1);

  keepEmptyPlacesOnOpen = false;
  clock += 60_000;
  const okHomeFlush = await wakeup.flushMailbox('stream:home');
  assert.equal(okHomeFlush.woke, true);
  assert.equal(harness.state.sentMessages.length, 2);
  assert.equal(harness.state.sentMessages[1].sessionId, 'home-q');

  // 2b. Reopened pinned `chat:sub-closed` defers cleanly when unmounted, then delivers once mounted.
  store.enqueue([makeMessage('m-pinned-reopen')], {
    mailboxId: 'chat:sub-closed',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { surface: 'chat', targetBot: 'quiesce-bot', orcaSessionId: 'sub-closed' },
    },
  });
  keepEmptyPlacesOnOpen = true;
  clock += 60_000;
  const emptyPinnedFlush = await wakeup.flushMailbox('chat:sub-closed');
  assert.equal(emptyPinnedFlush.woke, false);
  assert.equal(store.getWakeTarget('chat:sub-closed')!.pendingWake, true);
  assert.notEqual(store.getWakeTarget('chat:sub-closed')!.deliveryInDoubt, true);
  assert.equal(harness.state.sentMessages.length, 2);

  keepEmptyPlacesOnOpen = false;
  clock += 60_000;
  const okPinnedFlush = await wakeup.flushMailbox('chat:sub-closed');
  assert.equal(okPinnedFlush.woke, true);
  assert.equal(harness.state.sentMessages.length, 3);
  assert.equal(harness.state.sentMessages[2].sessionId, 'sub-closed');
});

test('Regression: executorConfig.targetBot refresh updates base and inherited slots before pending redrive resumes', async t => {
  const root = makeDir(t);
  const stateDir = join(root, 'state');

  const harness = createFakeOrcaBotHarness({
    bots: [
      { id: 'bot-a', name: 'bot-a', agent: 'antigravity', paused: true, worktreeId: 'folder:a', path: '/bots/bot-a' },
      { id: 'bot-b', name: 'bot-b', agent: 'antigravity', paused: false, worktreeId: 'folder:b', path: '/bots/bot-b' },
    ],
    chats: [
      { id: 'home-a', bot: 'bot-a', title: 'Home A', agent: 'antigravity', state: 'done', home: true, homeOf: 'owner', mounted: true },
      { id: 'home-b', bot: 'bot-b', title: 'Home B', agent: 'antigravity', state: 'done', home: true, homeOf: 'owner', mounted: true },
    ],
  });

  // Start runtime with targetBot configured via executorConfig.orca = { targetBot: 'bot-a' } (paused so mail stays pending)
  const runtime1 = new DealerNodeRuntime({
    stateDir,
    profile: 'orca-dev',
    commandRunner: harness.runner,
    transport: { discoveryDir: join(root, 'discovery') },
    patch: {
      executorConfig: { orca: { targetBot: 'bot-a' } },
      topicBindings: {
        '*': { executor: 'orca', mode: 'wave', mailboxId: 'stream:inbox', maxConcurrency: 2 },
      },
    },
  });
  await runtime1.start();
  // Seed pending work on both base slot (stream:inbox) and inherited slot (stream:inbox:2) bound to bot-a
  runtime1.mailbox.enqueue([makeMessage('m-ec-1')], {
    mailboxId: 'stream:inbox',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { surface: 'chat', targetBot: 'bot-a', worktreeId: 'folder:a', workspacePath: '/bots/bot-a', orcaSessionId: 'stale-a1' },
    },
  });
  runtime1.mailbox.enqueue([makeMessage('m-ec-2')], {
    mailboxId: 'stream:inbox:2',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { surface: 'chat', targetBot: 'bot-a', worktreeId: 'folder:a', workspacePath: '/bots/bot-a', orcaSessionId: 'stale-a2' },
    },
  });
  const baseRevBefore = runtime1.mailbox.getWakeTarget('stream:inbox')!.bindingRevision ?? 0;
  const slot2RevBefore = runtime1.mailbox.getWakeTarget('stream:inbox:2')!.bindingRevision ?? 0;
  await runtime1.stop();

  // Restart with executorConfig.orca.targetBot switched from bot-a to bot-b
  const runtime2 = new DealerNodeRuntime({
    stateDir,
    profile: 'orca-dev',
    commandRunner: harness.runner,
    transport: { discoveryDir: join(root, 'discovery') },
    patch: {
      executorConfig: { orca: { targetBot: 'bot-b' } },
      topicBindings: {
        '*': { executor: 'orca', mode: 'wave', mailboxId: 'stream:inbox', maxConcurrency: 2 },
      },
    },
  });
  await runtime2.start();
  t.after(() => runtime2.stop());

  // Both base and inherited slot targets must be updated to bot-b with bumped revision and cleared stale bot-a fields
  const refreshedBase = runtime2.mailbox.getWakeTarget('stream:inbox')!;
  const refreshedSlot2 = runtime2.mailbox.getWakeTarget('stream:inbox:2')!;
  assert.equal(refreshedBase.driverConfig?.targetBot, 'bot-b');
  assert.equal(refreshedSlot2.driverConfig?.targetBot, 'bot-b');
  assert.ok((refreshedBase.bindingRevision ?? 0) > baseRevBefore);
  assert.ok((refreshedSlot2.bindingRevision ?? 0) > slot2RevBefore);
  assert.notEqual(refreshedBase.driverConfig?.orcaSessionId, 'stale-a1');
  assert.notEqual(refreshedSlot2.driverConfig?.orcaSessionId, 'stale-a2');

  // Pending redrive delivers onto bot-b, never stale bot-a
  await runtime2.wakeups.flushMailbox('stream:inbox', { force: true });
  await runtime2.wakeups.flushMailbox('stream:inbox:2', { force: true });
  assert.equal(harness.state.sentMessages.length, 2);
  for (const sent of harness.state.sentMessages) {
    const chat = harness.state.chats.find(c => c.id === sent.sessionId);
    assert.equal(chat?.bot, 'bot-b');
  }
});
