import test from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { chmodSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  CommandNotStartedError,
  MailboxStore,
  OrcaTerminalSendRefusedError,
  WakeupRedriveService,
  createOrcaRunWakeupDriver,
  createOrcaTerminalWakeupDriver,
  createOrcaWaveExecutorPlugin,
  deliverSpawnedOrcaTerminalWakeup,
  sendOrcaChatMessage,
  sendOrcaOrchestrationWakeup,
  sendOrcaTerminalText,
} from '../packages/index.ts';
import type { CommandRequest, CommandRunner, ExecutionContext, MessageEnvelope } from '../packages/index.ts';
import { createTestWakeupDrivers } from './helpers/wakeup-drivers.ts';

function makeDir(t: TestContext): string {
  const dir = mkdtempSync(join(tmpdir(), 'dealer-orca-queued-wakeup-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

let seq = 0;
function makeEnvelope(id: string, patch: Partial<MessageEnvelope> = {}): MessageEnvelope {
  seq += 1;
  return {
    id,
    networkId: 'team',
    traceId: id,
    from: { nodeId: 'ed25519:' + 'a'.repeat(64), member: 'sender', nodeName: 'laptop' },
    routing: { mode: 'unicast' },
    kind: 'collab.request.v4',
    priority: 'normal',
    subject: `Task ${seq}`,
    body: `Body ${id}`,
    payload: {},
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: '',
    ...patch,
  };
}

interface FakeTerminal {
  handle: string;
  connected: boolean;
  writable: boolean;
  agentIdentity?: string;
  tabId?: string;
  leafId?: string;
}

interface FakeChat {
  orcaSessionId: string;
  agent: string;
  state: string;
  worktreeId: string;
  updatedAt: number;
}

interface FakeChild {
  worktreeId: string;
  path: string;
  agents: Array<{ state: string; parentPaneKey?: string | null }>;
}

function createFakeOrca(workspacePath: string, initial: {
  terminals?: FakeTerminal[];
  chats?: FakeChat[];
  agents?: Array<{ state: string; paneKey?: string }>;
  children?: FakeChild[];
} = {}) {
  const worktreeId = `repo::${workspacePath}`;
  const state = {
    calls: [] as CommandRequest[],
    terminals: [...(initial.terminals ?? [])],
    chats: [...(initial.chats ?? [])],
    agents: initial.agents,
    children: [...(initial.children ?? [])],
    created: 0,
  };
  const runner: CommandRunner = async request => {
    state.calls.push(request);
    if (request.command === 'git') {
      const stdout = execFileSync('git', [...request.args], { cwd: request.cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
      return { stdout, stderr: '', exitCode: 0 };
    }
    const [surface, action] = request.args;
    if (surface === 'worktree' && action === 'ps') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            worktrees: [
              {
                path: workspacePath,
                worktreeId,
                displayName: workspacePath.split('/').at(-1),
                childWorktreeIds: state.children.map(c => c.worktreeId),
                unverifiableTerminalCount: 0,
                terminalVerdict: state.terminals.length > 0 ? 'live' : 'none',
                liveTerminalCount: state.terminals.filter(t => t.connected).length,
                agents: state.agents ?? state.terminals.map(t => ({
                  state: 'done',
                  ...(t.tabId && t.leafId ? { paneKey: `${t.tabId}:${t.leafId}` } : {}),
                })),
              },
              ...state.children.map(child => ({
                path: child.path,
                worktreeId: child.worktreeId,
                childWorktreeIds: [],
                unverifiableTerminalCount: 0,
                agents: child.agents,
              })),
            ],
          },
        }),
      };
    }
    if (surface === 'worktree' && action === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { worktrees: state.children.map(c => ({ id: c.worktreeId })) } }) };
    }
    if (surface === 'terminal' && action === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { truncated: false, terminals: state.terminals } }) };
    }
    if (surface === 'terminal' && action === 'close') {
      const handle = request.args[request.args.indexOf('--terminal') + 1];
      state.terminals = state.terminals.filter(t => t.handle !== handle);
      return { stdout: '{"ok":true}' };
    }
    if (surface === 'agent' && action === 'list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            agents: state.chats.map(c => ({
              orcaSessionId: c.orcaSessionId,
              kind: 'chat',
              agent: c.agent,
              state: c.state,
              worktreeId: c.worktreeId,
              paneKey: `structured-agent-session-${c.orcaSessionId}:leaf`,
              updatedAt: c.updatedAt,
            })),
          },
        }),
      };
    }
    if (surface === 'agent' && action === 'launch') {
      assert.equal(request.args.includes('--prompt'), false);
      state.created += 1;
      const handle = `term-new-${state.created}`;
      const agent = request.args[request.args.indexOf('--agent') + 1] ?? 'antigravity';
      state.terminals.push({ handle, connected: true, writable: true, agentIdentity: agent, tabId: handle, leafId: 'root' });
      return { stdout: JSON.stringify({ ok: true, result: { outcome: { kind: 'terminal', handle } } }) };
    }
    if (surface === 'agent' && action === 'send') {
      assert.equal(request.args.includes('--now'), false, 'agent send must never pass --now');
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { status: 'accepted', receipt: { v: 1, kind: 'chat', requestId: `req-${state.calls.length}` } },
        }),
      };
    }
    if (surface === 'orchestration' && action === 'send') {
      assert.equal(request.args.includes('--interrupt'), false, 'orchestration send must never pass --interrupt');
      const recipient = String(request.args[request.args.indexOf('--to') + 1] ?? '');
      const live = state.terminals.find(t => t.handle === recipient && t.connected && t.writable);
      if (!recipient.startsWith('run:') && !live) {
        return {
          stdout: JSON.stringify({
            ok: false,
            error: { code: 'terminal_not_found', message: `Terminal ${recipient} not found`, data: { effectsApplied: false } },
          }),
          exitCode: 1,
        };
      }
      return { stdout: JSON.stringify({ ok: true, result: { messageId: `msg-${state.calls.length}` } }) };
    }
    return { stdout: '{"ok":true}' };
  };
  return { runner, state, worktreeId };
}

test('Pre-Mortem 1: busy terminal and busy child worktree queue immediately across bound terminal, unbound worktree, and chat with zero screen/tui-idle probes', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'busy-ws');
  mkdirSync(workspacePath, { recursive: true });
  const childPath = join(root, 'busy-child');
  mkdirSync(childPath, { recursive: true });

  // 1a. Bound terminalHandle with working agent + working child worktree -> O(1) direct queued send.
  {
    const store = new MailboxStore(join(root, 'bound-term.json'));
    t.after(() => store.close());
    const fake = createFakeOrca(workspacePath, {
      terminals: [{ handle: 'term-busy', connected: true, writable: true, agentIdentity: 'antigravity', tabId: 'tab', leafId: 'root' }],
      agents: [{ state: 'working', paneKey: 'tab:root' }],
      children: [{ worktreeId: 'wt-child', path: childPath, agents: [{ state: 'working', parentPaneKey: 'tab:root' }] }],
    });
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: fake.runner }),
    });
    t.after(() => service.stop());
    store.enqueue([makeEnvelope('m-bound-busy')], {
      mailboxId: 'worktree:busy-ws',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { workspacePath, terminalHandle: 'term-busy', paneKey: 'tab:root' },
      },
    });
    const outcome = await service.flushMailbox('worktree:busy-ws', { force: true });
    assert.equal(outcome.woke, true, outcome.reason);
    assert.equal(store.getWakeTarget('worktree:busy-ws')?.attemptCount, 0);
    const sends = fake.state.calls.filter(c => c.args[0] === 'orchestration' && c.args[1] === 'send');
    assert.equal(sends.length, 1);
    assert.equal(sends[0].args[sends[0].args.indexOf('--from') + 1], 'dealer');
    assert.equal(sends[0].args[sends[0].args.indexOf('--to') + 1], 'term-busy');
    assert.equal(sends[0].args[sends[0].args.indexOf('--type') + 1], 'handoff');
    assert.equal(sends[0].args[sends[0].args.indexOf('--delivery') + 1], 'queue');
    assert.equal(fake.state.calls.some(c => c.args[0] === 'worktree' && c.args[1] === 'ps'), false, 'O(1) bound path skips worktree ps');
    assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'read'), false);
    assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'wait'), false);
    assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'send'), false);
  }

  // 1b. Unbound worktree:<name> with only workspacePath selects active working terminal and queues directly.
  {
    const store = new MailboxStore(join(root, 'unbound-wt.json'));
    t.after(() => store.close());
    const fake = createFakeOrca(workspacePath, {
      terminals: [{ handle: 'term-active', connected: true, writable: true, agentIdentity: 'codex', tabId: 'tab', leafId: 'root' }],
      agents: [{ state: 'working', paneKey: 'tab:root' }],
      children: [{ worktreeId: 'wt-child', path: childPath, agents: [{ state: 'working', parentPaneKey: 'tab:root' }] }],
    });
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: fake.runner }),
    });
    t.after(() => service.stop());
    store.enqueue([makeEnvelope('m-unbound-busy')], {
      mailboxId: 'worktree:busy-ws',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { workspacePath },
      },
    });
    const outcome = await service.flushMailbox('worktree:busy-ws', { force: true });
    assert.equal(outcome.woke, true, outcome.reason);
    assert.equal(fake.state.created, 0, 'selects active terminal instead of spawning a duplicate');
    const sends = fake.state.calls.filter(c => c.args[0] === 'orchestration' && c.args[1] === 'send');
    assert.equal(sends.length, 1);
    assert.equal(sends[0].args[sends[0].args.indexOf('--to') + 1], 'term-active');
    assert.equal(sends[0].args[sends[0].args.indexOf('--delivery') + 1], 'queue');
    assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'read'), false);
    assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'wait'), false);
  }

  // 1c. Bound structured chat (orcaSessionId) with working chat + working child queues via `agent send` without `--now`.
  {
    const store = new MailboxStore(join(root, 'bound-chat.json'));
    t.after(() => store.close());
    const fake = createFakeOrca(workspacePath, {
      chats: [{ orcaSessionId: 'sess-busy-1', agent: 'antigravity', state: 'working', worktreeId: `repo::${workspacePath}`, updatedAt: 100 }],
      children: [{ worktreeId: 'wt-child', path: childPath, agents: [{ state: 'working', parentPaneKey: 'structured-agent-session-sess-busy-1:leaf' }] }],
    });
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: fake.runner }),
    });
    t.after(() => service.stop());
    store.enqueue([makeEnvelope('m-chat-busy')], {
      mailboxId: 'stream:chat-busy',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { surface: 'chat', orcaSessionId: 'sess-busy-1', workspacePath, agent: 'antigravity' },
      },
    });
    const outcome = await service.flushMailbox('stream:chat-busy', { force: true });
    assert.equal(outcome.woke, true, outcome.reason);
    const chatSends = fake.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'send');
    assert.equal(chatSends.length, 1);
    assert.equal(chatSends[0].args[2], 'orca_session_id:sess-busy-1');
    assert.equal(chatSends[0].args.includes('--now'), false);
    assert.equal(fake.state.calls.some(c => c.args[0] === 'worktree' && c.args[1] === 'ps'), false);
    assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'read'), false);
    assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'wait'), false);
  }
});

test('Pre-Mortem 2: destructive rotateAfterWaves and standing worktree git sync still defer while retiring slot or owned child is working', async t => {
  const root = makeDir(t);
  const upstream = join(root, 'upstream');
  const standing = join(root, 'standing');
  const childPath = join(root, 'standing-child');
  mkdirSync(childPath, { recursive: true });
  const git = (cwd: string, ...args: string[]) =>
    execFileSync('git', ['-C', cwd, '-c', 'core.fsmonitor=false', ...args], { encoding: 'utf8' }).trim();
  git(root, 'init', '--quiet', '--initial-branch=main', upstream);
  const commit = (cwd: string, msg: string) =>
    git(cwd, '-c', 'user.name=Dealer Test', '-c', 'user.email=test@example.com', '-c', 'commit.gpgsign=false',
      'commit', '--quiet', '--allow-empty', '-m', msg);
  commit(upstream, 'base');
  git(root, 'clone', '--quiet', upstream, standing);
  commit(upstream, 'upstream-ahead');
  const baseHead = git(standing, 'rev-parse', 'HEAD');
  const aheadHead = git(upstream, 'rev-parse', 'HEAD');

  const store = new MailboxStore(join(root, 'rotate-sync.json'));
  t.after(() => store.close());
  const fake = createFakeOrca(standing, {
    terminals: [{ handle: 'term-old', connected: true, writable: true, agentIdentity: 'antigravity', tabId: 'slot', leafId: 'root' }],
    agents: [{ state: 'working', paneKey: 'slot:root' }],
    children: [{ worktreeId: 'wt-child', path: childPath, agents: [{ state: 'working', parentPaneKey: 'slot:root' }] }],
  });
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: fake.runner }),
  });
  t.after(() => service.stop());

  store.upsertWakeTarget('stream:standing', {
    driver: 'orca-terminal',
    coalesceMs: 0,
    rotateAfterWaves: 1,
    completedWaves: 1,
    driverConfig: { workspacePath: standing, terminalHandle: 'term-old', paneKey: 'slot:root', agent: 'antigravity' },
  });
  store.enqueue([makeEnvelope('m-rot-1')], { mailboxId: 'stream:standing' });

  // Retiring slot working -> rotation and git merge must defer.
  const deferSelf = await service.flushMailbox('stream:standing', { force: true });
  assert.equal(deferSelf.woke, false);
  assert.match(String(deferSelf.reason), /Agent busy/);
  assert.equal(fake.state.created, 0);
  assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'close'), false);
  assert.equal(git(standing, 'rev-parse', 'HEAD'), baseHead);

  // Retiring slot done, but owned child still working -> rotation and git merge must still defer.
  fake.state.agents = [{ state: 'done', paneKey: 'slot:root' }];
  const deferChild = await service.flushMailbox('stream:standing', { force: true });
  assert.equal(deferChild.woke, false);
  assert.match(String(deferChild.reason), /Child worktree.*Agent busy/);
  assert.equal(fake.state.created, 0);
  assert.equal(fake.state.calls.some(c => c.args[0] === 'terminal' && c.args[1] === 'close'), false);
  assert.equal(git(standing, 'rev-parse', 'HEAD'), baseHead);

  // Owned child finishes -> rotation proceeds, standing worktree fast-forwards, old tab closes.
  fake.state.children[0].agents = [{ state: 'done', parentPaneKey: 'slot:root' }];
  const rotated = await service.flushMailbox('stream:standing', { force: true });
  assert.equal(rotated.woke, true, rotated.reason);
  assert.equal(rotated.rotated, true);
  assert.equal(fake.state.created, 1);
  assert.equal(fake.state.terminals.some(term => term.handle === 'term-old'), false, 'old tab closed after rotation');
  assert.equal(git(standing, 'rev-parse', 'HEAD'), aheadHead, 'standing worktree fast-forwarded only when quiescent');
});

test('Pre-Mortem 3: maxConcurrency > 1 slot pool spills new untargeted thread to slot 2 via probeSlot while anchored follow-ups queue directly to busy slot 1', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'pool-ws');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'pool.json'));
  t.after(() => store.close());

  const fake = createFakeOrca(workspacePath, {
    terminals: [{ handle: 'term-slot-1', connected: true, writable: true, agentIdentity: 'antigravity', tabId: 's1', leafId: 'root' }],
    agents: [{ state: 'working', paneKey: 's1:root' }],
  });
  const wakeup = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: fake.runner }),
  });
  t.after(() => wakeup.stop());

  // Existing slot 1 owns thread-1 and is currently working.
  store.upsertWakeTarget('stream:alerts', {
    driver: 'orca-terminal',
    coalesceMs: 0,
    rotateAfterWaves: 1,
    driverConfig: { workspacePath, terminalHandle: 'term-slot-1', paneKey: 's1:root', agent: 'antigravity' },
  });
  const seed = makeEnvelope('seed-1', { semantic: { type: 'message', threadId: 'thread-1' } });
  store.recordInboundEnvelope(seed, 'stream:alerts');

  const wave = createOrcaWaveExecutorPlugin({
    store,
    wakeup,
    commandRunner: fake.runner,
    resolveTopicBinding: () => ({
      executor: 'orca-wave',
      streamKey: 'alerts',
      workspacePath,
      agent: 'antigravity',
      rotateAfterWaves: 1,
      maxConcurrency: 2,
    }),
  });
  const execCtx: ExecutionContext = { networkId: 'team', nodeId: 'ed25519:' + 'b'.repeat(64), traceId: 'trace-pool' };

  // Brand-new untargeted thread arrives while slot 1 is working -> probeSlot reports busy, spills over to slot 2.
  assert.equal((await wakeup.probeSlot('stream:alerts')).busy, true);
  const spilled = await wave.execute([makeEnvelope('new-thread-msg', { semantic: { type: 'message', threadId: 'thread-2' } })], execCtx, {});
  assert.equal(spilled.mailboxId, 'stream:alerts:2');
  assert.equal(store.list({ mailboxId: 'stream:alerts:2' }).queuedCount, 1);

  // Anchored reply + ask on thread-1 arrive while slot 1 is STILL working -> routed to stream:alerts and queued directly to term-slot-1.
  const followUpReply = await wave.execute([makeEnvelope('reply-1', { semantic: { type: 'reply', threadId: 'thread-1' } })], execCtx, {});
  assert.equal(followUpReply.mailboxId, 'stream:alerts');
  assert.equal(followUpReply.woke, true);

  const followUpAsk = await wave.execute([makeEnvelope('ask-1', { semantic: { type: 'question', threadId: 'thread-1' } })], execCtx, {});
  assert.equal(followUpAsk.mailboxId, 'terminal:term-slot-1');
  assert.equal(followUpAsk.woke, true);

  const slot1Sends = fake.state.calls.filter(
    c => c.args[0] === 'orchestration' && c.args[1] === 'send' && c.args[c.args.indexOf('--to') + 1] === 'term-slot-1',
  );
  assert.equal(slot1Sends.length, 2, 'anchored reply and ask both queued directly onto busy slot 1');
  for (const send of slot1Sends) {
    assert.equal(send.args[send.args.indexOf('--delivery') + 1], 'queue');
  }
});

test('Pre-Mortem 4: closed bound terminalHandle returning terminal_not_found leaves no fence, runs recover-absent, launches new tab, and delivers directly', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'recover-ws');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'recover.json'));
  t.after(() => store.close());

  // term-stale is absent from Orca terminals.
  const fake = createFakeOrca(workspacePath, { terminals: [] });
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: fake.runner }),
  });
  t.after(() => service.stop());

  store.enqueue([makeEnvelope('m-recover-1')], {
    mailboxId: 'stream:recover',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      rotateAfterWaves: 1,
      driverConfig: { workspacePath, terminalHandle: 'term-stale', agent: 'antigravity' },
    },
  });

  const outcome = await service.flushMailbox('stream:recover', { force: true });
  assert.equal(outcome.woke, true, outcome.reason);
  const target = store.getWakeTarget('stream:recover')!;
  assert.equal(target.deliveryInDoubt, undefined, 'pre-effect terminal_not_found must not leave deliveryInDoubt');
  assert.equal(target.pendingWake, false);
  assert.equal(target.driverConfig?.terminalHandle, 'term-new-1');

  const orchSends = fake.state.calls.filter(c => c.args[0] === 'orchestration' && c.args[1] === 'send');
  assert.equal(orchSends.length, 2);
  assert.equal(orchSends[0].args[orchSends[0].args.indexOf('--to') + 1], 'term-stale');
  assert.equal(orchSends[1].args[orchSends[1].args.indexOf('--to') + 1], 'term-new-1');
  assert.equal(fake.state.calls.some(c => c.args[0] === 'worktree' && c.args[1] === 'ps'), true, 'recover-absent verified absence');
  assert.equal(fake.state.calls.filter(c => c.args[0] === 'agent' && c.args[1] === 'launch').length, 1);
});

test('Pre-Mortem 5: transient orchestration send replays at most once with --retry-request, unknown failure conserves fence, and consumer check/ack clears fence', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'retry-ws');
  mkdirSync(workspacePath, { recursive: true });

  // 5a. Transient error with orchestrationRequestId replays once with --retry-request and settles.
  {
    const store = new MailboxStore(join(root, 'retry-ok.json'));
    t.after(() => store.close());
    const sendCalls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'orchestration' && request.args[1] === 'send') {
        sendCalls.push(request);
        if (sendCalls.length === 1) {
          return {
            stdout: JSON.stringify({
              ok: false,
              error: { code: 'rpc_timeout', message: 'IPC timed out', data: { orchestrationRequestId: 'req-replay-1' } },
            }),
            exitCode: 1,
          };
        }
        return { stdout: JSON.stringify({ ok: true, result: { messageId: 'msg-replayed-1' } }) };
      }
      return { stdout: '{"ok":true}' };
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());
    store.enqueue([makeEnvelope('m-retry-ok')], {
      mailboxId: 'stream:retry-ok',
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath, terminalHandle: 'term-1' } },
    });
    const outcome = await service.flushMailbox('stream:retry-ok', { force: true });
    assert.equal(outcome.woke, true, outcome.reason);
    assert.equal(sendCalls.length, 2);
    assert.equal(sendCalls[0].args.includes('--retry-request'), false);
    assert.equal(sendCalls[1].args[sendCalls[1].args.indexOf('--retry-request') + 1], 'req-replay-1');
    assert.equal(store.getWakeTarget('stream:retry-ok')?.deliveryInDoubt, undefined);
  }

  // 5b. Replay also fails -> bounded at 2 calls total (at most 1 replay), parks deliveryInDoubt.
  {
    const store = new MailboxStore(join(root, 'retry-fail.json'));
    t.after(() => store.close());
    const sendCalls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'orchestration' && request.args[1] === 'send') {
        sendCalls.push(request);
        return {
          stdout: JSON.stringify({
            ok: false,
            error: { code: 'rpc_timeout', message: 'still unreachable', data: { orchestrationRequestId: 'req-replay-2' } },
          }),
          exitCode: 1,
        };
      }
      return { stdout: '{"ok":true}' };
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());
    store.enqueue([makeEnvelope('m-retry-fail')], {
      mailboxId: 'stream:retry-fail',
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath, terminalHandle: 'term-1' } },
    });
    const outcome = await service.flushMailbox('stream:retry-fail', { force: true });
    assert.equal(outcome.woke, false);
    assert.equal(sendCalls.length, 2, 'must replay at most once');
    assert.equal(store.getWakeTarget('stream:retry-fail')?.deliveryInDoubt, true);
    assert.equal(store.getWakeTarget('stream:retry-fail')?.pendingWake, false);
    // Forced flush must never replay while fenced.
    assert.equal((await service.flushMailbox('stream:retry-fail', { force: true })).woke, false);
    assert.equal(sendCalls.length, 2);
  }

  // 5c. retry_not_replayable or unknown failure without effectsApplied:false makes 1 call, parks fence, and consumer check+ack atomically clears fence.
  {
    const store = new MailboxStore(join(root, 'fence-heal.json'));
    t.after(() => store.close());
    let shouldSucceed = false;
    const sendCalls: CommandRequest[] = [];
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'orchestration' && request.args[1] === 'send') {
        sendCalls.push(request);
        if (!shouldSucceed) {
          return {
            stdout: JSON.stringify({
              ok: false,
              error: { code: 'retry_not_replayable', message: 'state unknown', data: { orchestrationRequestId: 'req-no-replay' } },
            }),
            exitCode: 1,
          };
        }
        return { stdout: JSON.stringify({ ok: true, result: { messageId: 'msg-after-heal' } }) };
      }
      return { stdout: '{"ok":true}' };
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());
    store.enqueue([makeEnvelope('m-fence-1')], {
      mailboxId: 'stream:fence-heal',
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath, terminalHandle: 'term-1' } },
    });
    const fenced = await service.flushMailbox('stream:fence-heal', { force: true });
    assert.equal(fenced.woke, false);
    assert.equal(sendCalls.length, 1, 'retry_not_replayable must not replay');
    assert.equal(store.getWakeTarget('stream:fence-heal')?.deliveryInDoubt, true);

    // Forced flush stays fenced without resending.
    shouldSucceed = true;
    assert.equal((await service.flushMailbox('stream:fence-heal', { force: true })).woke, false);
    assert.equal(sendCalls.length, 1);

    // Consumer check + ack atomically clears the fence so next wave delivers cleanly.
    const lease = store.check({ mailboxId: 'stream:fence-heal' });
    assert.equal(lease.items.length, 1);
    assert.equal(store.getWakeTarget('stream:fence-heal')?.deliveryInDoubt, undefined, 'consumer check clears fence');
    store.ack(lease.deliveryId!, 'stream:fence-heal');

    store.enqueue([makeEnvelope('m-fence-2')], { mailboxId: 'stream:fence-heal' });
    const next = await service.flushMailbox('stream:fence-heal', { force: true });
    assert.equal(next.woke, true, next.reason);
    assert.equal(sendCalls.length, 2);
  }
});

test('P0-1: recoverAbsentTerminal alternative-terminal sendPointer failure preserves deliveryInDoubt without swallowing or launching', async t => {
  const root = makeDir(t);
  const workspacePath = join(root, 'p0-1-ws');
  mkdirSync(workspacePath, { recursive: true });
  const store = new MailboxStore(join(root, 'p0-1.json'));
  t.after(() => store.close());

  const fake = createFakeOrca(workspacePath, {
    terminals: [{ handle: 'term-alt', connected: true, writable: true, agentIdentity: 'antigravity', tabId: 'alt', leafId: 'root' }],
  });
  const runner: CommandRunner = async request => {
    if (request.args[0] === 'orchestration' && request.args[1] === 'send') {
      fake.state.calls.push(request);
      const to = request.args[request.args.indexOf('--to') + 1];
      if (to === 'term-stale') {
        return {
          stdout: JSON.stringify({ ok: false, error: { code: 'terminal_not_found', data: { effectsApplied: false } } }),
          exitCode: 1,
        };
      }
      if (to === 'term-alt') {
        throw new Error('uncertain IPC drop after write');
      }
    }
    return fake.runner(request);
  };
  const service = new WakeupRedriveService({
    store,
    flushIntervalMs: 100_000,
    drivers: createTestWakeupDrivers({ commandRunner: runner }),
  });
  t.after(() => service.stop());

  store.enqueue([makeEnvelope('m-p0-1')], {
    mailboxId: 'stream:p0-1',
    wakeTarget: {
      driver: 'orca-terminal',
      coalesceMs: 0,
      driverConfig: { workspacePath, terminalHandle: 'term-stale', agent: 'antigravity' },
    },
  });

  const outcome = await service.flushMailbox('stream:p0-1', { force: true });
  assert.equal(outcome.woke, false);
  const target = store.getWakeTarget('stream:p0-1')!;
  assert.equal(target.deliveryInDoubt, true, 'uncertain failure on alternative terminal must preserve deliveryInDoubt');
  assert.equal(target.pendingWake, false);
  assert.equal(target.driverConfig?.terminalHandle, 'term-alt');
  assert.equal(fake.state.created, 0, 'must not fall through to lifecycle check and launch a duplicate tab');
  assert.equal(fake.state.calls.some(c => c.args[0] === 'worktree' && c.args[1] === 'ps'), false);
  // Forced flush must stay fenced and never duplicate send.
  const retryCallsBefore = fake.state.calls.length;
  assert.equal((await service.flushMailbox('stream:p0-1', { force: true })).woke, false);
  assert.equal(fake.state.calls.length, retryCallsBefore);
});

test('P0-2: deliveryToken fence witness protects rebind-during-send, same-rev defer, ABA unfence, and consumer settlement', async t => {
  const root = makeDir(t);

  // Unit CAS 1: concurrent rebind + new fence cannot be wiped by stale caller's deliveryToken.
  {
    const store = new MailboxStore(join(root, 'cas-rebind.json'));
    t.after(() => store.close());
    store.enqueue([makeEnvelope('m-cas-1')], {
      mailboxId: 'stream:cas',
      wakeTarget: { driver: 'orca-terminal', driverConfig: { terminalHandle: 'term-A' } },
    });
    const revA = store.getWakeTarget('stream:cas')!.bindingRevision!;
    const seq1 = store.check({ mailboxId: 'stream:cas', peek: true }).items[0].sequence;
    const fenceA = store.tryBeginWakeDelivery('stream:cas', revA, { deliveredSequence: seq1 });
    assert.equal(fenceA.kind, 'fenced');

    // Concurrent rebind to term-B starts a fresh fence with a distinct token.
    store.upsertWakeTarget('stream:cas', { driverConfig: { terminalHandle: 'term-B' } });
    const revB = store.getWakeTarget('stream:cas')!.bindingRevision!;
    assert.notEqual(revB, revA);
    store.clearWakeFence({ mailboxId: 'stream:cas' });
    const fenceB = store.tryBeginWakeDelivery('stream:cas', revB, { deliveredSequence: seq1 });
    assert.equal(fenceB.kind, 'fenced');

    const staleRelease = store.releaseRejectedWakeDelivery('stream:cas', revA, seq1, fenceA.deliveryToken);
    assert.equal(staleRelease.released, false);
    assert.equal(staleRelease.reason, 'superseded');
    assert.equal(store.getWakeTarget('stream:cas')?.deliveryInDoubt, true, 'concurrent term-B fence must remain intact');
    assert.equal(store.getWakeTarget('stream:cas')?.pendingDelivery?.deliveryToken, fenceB.deliveryToken);
    assert.equal(store.getWakeTarget('stream:cas')?.driverConfig?.terminalHandle, 'term-B');
  }

  // Unit CAS 2: consumer check/ack settling wave cannot be resurrected as pendingWake by stale caller.
  {
    const store = new MailboxStore(join(root, 'cas-settled.json'));
    t.after(() => store.close());
    store.enqueue([makeEnvelope('m-cas-2')], {
      mailboxId: 'stream:cas-settled',
      wakeTarget: { driver: 'orca-terminal', driverConfig: { terminalHandle: 'term-A' } },
    });
    const rev = store.getWakeTarget('stream:cas-settled')!.bindingRevision!;
    const seq1 = store.check({ mailboxId: 'stream:cas-settled', peek: true }).items[0].sequence;
    const fence = store.tryBeginWakeDelivery('stream:cas-settled', rev, { deliveredSequence: seq1 });
    assert.equal(fence.kind, 'fenced');
    const lease = store.check({ mailboxId: 'stream:cas-settled' });
    store.ack(lease.deliveryId!, 'stream:cas-settled');

    const settledRelease = store.releaseRejectedWakeDelivery('stream:cas-settled', rev, seq1, fence.deliveryToken);
    assert.equal(settledRelease.released, false);
    assert.equal(settledRelease.reason, 'settled');
    assert.equal(store.getWakeTarget('stream:cas-settled')?.pendingWake, false, 'must not resurrect settled wave');
  }

  // P0-2c: Same-revision same-sequence ABA after explicit unfence — stale token T1 cannot release B's fence T2.
  {
    const store = new MailboxStore(join(root, 'cas-aba.json'));
    t.after(() => store.close());
    store.enqueue([makeEnvelope('m-cas-aba')], {
      mailboxId: 'stream:cas-aba',
      wakeTarget: { driver: 'orca-terminal', driverConfig: { terminalHandle: 'term-A' } },
    });
    const rev = store.getWakeTarget('stream:cas-aba')!.bindingRevision!;
    const seq1 = store.check({ mailboxId: 'stream:cas-aba', peek: true }).items[0].sequence;
    const fenceA = store.tryBeginWakeDelivery('stream:cas-aba', rev, { deliveredSequence: seq1 });
    assert.equal(fenceA.kind, 'fenced');

    store.clearWakeFence({ mailboxId: 'stream:cas-aba' });
    const fenceB = store.tryBeginWakeDelivery('stream:cas-aba', rev, { deliveredSequence: seq1 });
    assert.equal(fenceB.kind, 'fenced');
    assert.notEqual(fenceB.deliveryToken, fenceA.deliveryToken);

    const staleRelease = store.releaseRejectedWakeDelivery('stream:cas-aba', rev, seq1, fenceA.deliveryToken);
    assert.equal(staleRelease.released, false);
    assert.equal(staleRelease.reason, 'superseded');
    const staleDefer = store.deferWakeAttempt('stream:cas-aba', rev, 'stale refusal', Date.now(), {}, undefined, fenceA.deliveryToken);
    assert.equal(staleDefer.superseded, true);
    assert.equal(store.getWakeTarget('stream:cas-aba')?.deliveryInDoubt, true, 'B fence T2 must survive stale T1');
    assert.equal(store.getWakeTarget('stream:cas-aba')?.pendingDelivery?.deliveryToken, fenceB.deliveryToken);
  }

  // P0-2a: Rebind during in-flight send (NO manual clearWakeFence) — A's pre-effect refusal clears A's stranded fence
  // and re-arms term-B so the newer binding is not stranded and delivers cleanly.
  {
    const workspacePath = join(root, 'cas-e2e-ws');
    mkdirSync(workspacePath, { recursive: true });
    const store = new MailboxStore(join(root, 'cas-e2e.json'));
    t.after(() => store.close());
    const fake = createFakeOrca(workspacePath, {
      terminals: [{ handle: 'term-B', connected: true, writable: true, agentIdentity: 'antigravity', tabId: 'b', leafId: 'root' }],
    });
    const entered = Promise.withResolvers<void>();
    const releaseSend = Promise.withResolvers<void>();
    const runner: CommandRunner = async request => {
      if (request.args[0] === 'orchestration' && request.args[1] === 'send' && request.args.includes('term-A')) {
        entered.resolve();
        await releaseSend.promise;
        return {
          stdout: JSON.stringify({ ok: false, error: { code: 'terminal_not_found', data: { effectsApplied: false } } }),
          exitCode: 1,
        };
      }
      return fake.runner(request);
    };
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.enqueue([makeEnvelope('m-cas-e2e')], {
      mailboxId: 'stream:cas-e2e',
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath, terminalHandle: 'term-A' } },
    });
    const pending = service.flushMailbox('stream:cas-e2e', { force: true });
    await entered.promise;
    // Concurrent rebind replaces term-A with term-B while A's fence (rev=1) is still active — NO manual clearWakeFence!
    const claim = service.claim('stream:cas-e2e');
    store.upsertWakeTarget('stream:cas-e2e', { driverConfig: { workspacePath, terminalHandle: 'term-B' } });
    assert.equal(store.getWakeTarget('stream:cas-e2e')?.deliveryInDoubt, true, 'stranded fence exists before A refuses');
    releaseSend.resolve();
    const stale = await pending;
    claim.dispose();
    assert.equal(stale.woke, false);
    assert.match(String(stale.reason), /superseded/);
    const afterRebind = store.getWakeTarget('stream:cas-e2e')!;
    assert.equal(afterRebind.deliveryInDoubt, undefined, 'A must clear its own stranded fence on newer binding');
    assert.equal(afterRebind.pendingWake, true, 'newer binding term-B must be re-armed');
    assert.equal(afterRebind.attemptCount, 0);
    assert.equal(afterRebind.earliestWakeAt, 0);
    assert.equal(afterRebind.driverConfig?.terminalHandle, 'term-B');
    assert.equal(fake.state.created, 0);

    // Newer binding term-B now delivers cleanly without operator intervention.
    const delivered = await service.flushMailbox('stream:cas-e2e', { force: true });
    assert.equal(delivered.woke, true, delivered.reason);
    const sends = fake.state.calls.filter(c => c.args[0] === 'orchestration' && c.args[1] === 'send');
    assert.equal(sends.length, 1);
    assert.equal(sends[0].args[sends[0].args.indexOf('--to') + 1], 'term-B');
  }

  // P0-2b: Same-revision interleaving — A releases fence and awaits recoverAbsentTerminal inventory while B starts on the
  // same revision and parks an unknown-outcome fence; A's { kind: 'defer' } must NEVER clear B's deliveryInDoubt fence.
  {
    const workspacePath = join(root, 'cas-same-rev-ws');
    mkdirSync(workspacePath, { recursive: true });
    const store = new MailboxStore(join(root, 'cas-same-rev.json'));
    t.after(() => store.close());
    const enteredRecovery = Promise.withResolvers<void>();
    const releaseRecovery = Promise.withResolvers<void>();
    let sendCalls = 0;
    const runner: CommandRunner = async request => {
      const [cmd, sub] = request.args;
      if (cmd === 'orchestration' && sub === 'send') {
        sendCalls += 1;
        if (sendCalls === 1) {
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'terminal_not_found', data: { effectsApplied: false } } }),
            exitCode: 1,
          };
        }
        throw new Error('socket hangup after unknown send');
      }
      if (cmd === 'terminal' && sub === 'list') {
        enteredRecovery.resolve();
        await releaseRecovery.promise;
        return { stdout: JSON.stringify({ ok: true, result: { truncated: true, terminals: [] } }) };
      }
      if (cmd === 'worktree' && sub === 'ps') {
        return { stdout: JSON.stringify({ ok: true, result: { truncated: true, worktrees: [] } }) };
      }
      return { stdout: JSON.stringify({ ok: true }) };
    };
    const serviceA = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    const serviceB = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => {
      serviceA.stop();
      serviceB.stop();
    });

    store.enqueue([makeEnvelope('m-same-rev')], {
      mailboxId: 'stream:same-rev',
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath, terminalHandle: 'term-A' } },
    });
    const revBefore = store.getWakeTarget('stream:same-rev')!.bindingRevision!;

    const attemptA = serviceA.flushMailbox('stream:same-rev', { force: true });
    await enteredRecovery.promise;

    // B runs on the EXACT same revision while A is paused in recoverAbsentTerminal, and parks deliveryInDoubt.
    const attemptB = await serviceB.flushMailbox('stream:same-rev', { force: true });
    assert.equal(attemptB.woke, false);
    const fencedByB = store.getWakeTarget('stream:same-rev')!;
    assert.equal(fencedByB.bindingRevision, revBefore, 'B stayed on the exact same bindingRevision');
    assert.equal(fencedByB.deliveryInDoubt, true, 'B parked unknown-outcome fence');
    const tokenB = fencedByB.pendingDelivery?.deliveryToken;
    assert.ok(tokenB);

    // Now A's incomplete inventory causes A to return { kind: 'defer', expectedRevision: revBefore }.
    releaseRecovery.resolve();
    const resA = await attemptA;
    assert.equal(resA.woke, false);
    const afterA = store.getWakeTarget('stream:same-rev')!;
    assert.equal(afterA.deliveryInDoubt, true, 'A defer must NEVER clear B unknown-outcome fence');
    assert.equal(afterA.pendingWake, false);
    assert.equal(afterA.pendingDelivery?.deliveryToken, tokenB);
  }
});

test('P1-1 and P1-2: bot wave closed chat retains old orcaSessionId across busy deferral and delayed bot retirement gates on quiescence', async t => {
  const root = makeDir(t);
  const botWs = join(root, 'bot-ws');
  const childPath = join(root, 'bot-child');
  mkdirSync(botWs, { recursive: true });
  mkdirSync(childPath, { recursive: true });
  const botWorktreeId = `folder::${botWs}`;

  let openChats: Array<{ id: string; title: string; home: boolean; closed: boolean }> = [
    { id: 'home-1', title: 'Home', home: true, closed: false },
  ];
  let childState: 'working' | 'done' = 'working';
  let retiredChatState: 'working' | 'done' = 'working';
  const calls: CommandRequest[] = [];
  let launchedSeq = 0;

  const runner: CommandRunner = async request => {
    calls.push(request);
    const [surface, action] = request.args;
    if (surface === 'bot' && action === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { bots: [{ id: 'bot-1', name: 'helper', agent: 'antigravity', paused: false }] } }) };
    }
    if (surface === 'bot' && action === 'chats') {
      if (request.args[2] === 'close') {
        const closedId = request.args[3];
        openChats = openChats.filter(c => c.id !== closedId);
        return { stdout: JSON.stringify({ ok: true, result: { chats: [{ chatId: closedId, status: 'closed' }] } }) };
      }
      return { stdout: JSON.stringify({ ok: true, result: { bot: 'helper', chats: openChats } }) };
    }
    if (surface === 'worktree' && action === 'ps') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            worktrees: [
              {
                worktreeId: botWorktreeId,
                path: botWs,
                displayName: 'bot:helper',
                bot: 'helper',
                botHome: true,
                childWorktreeIds: ['wt-bot-child'],
                unverifiableTerminalCount: 0,
                liveTerminalCount: 0,
                terminalVerdict: 'none',
                agents: openChats.map(c => ({
                  orcaSessionId: c.id,
                  kind: 'chat',
                  agent: 'antigravity',
                  state: c.id === 'retired-chat' ? retiredChatState : 'done',
                  paneKey: `structured-agent-session-${c.id}:leaf`,
                  address: `orca_session_id:${c.id}`,
                })),
              },
              {
                worktreeId: 'wt-bot-child',
                path: childPath,
                childWorktreeIds: [],
                unverifiableTerminalCount: 0,
                agents: [{ state: childState, kind: 'chat', paneKey: 'structured-agent-session-child-1:leaf', parentPaneKey: 'structured-agent-session-closed-wave:leaf' }],
              },
            ],
          },
        }),
      };
    }
    if (surface === 'terminal' && action === 'list') {
      return { stdout: JSON.stringify({ ok: true, result: { truncated: false, terminals: [] } }) };
    }
    if (surface === 'agent' && action === 'list') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: {
            truncated: false,
            agents: openChats.map(c => ({
              orcaSessionId: c.id,
              kind: 'chat',
              agent: 'antigravity',
              state: c.id === 'retired-chat' ? retiredChatState : 'done',
              worktreeId: botWorktreeId,
              paneKey: `structured-agent-session-${c.id}:leaf`,
              updatedAt: 100,
            })),
          },
        }),
      };
    }
    if (surface === 'agent' && action === 'launch') {
      launchedSeq += 1;
      const sid = `wave-chat-${launchedSeq}`;
      openChats.push({ id: sid, title: sid, home: false, closed: false });
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { outcome: { kind: 'structured', sessionId: sid, handle: `structured-agent-session-${sid}` }, worktreeId: botWorktreeId },
        }),
      };
    }
    if (surface === 'agent' && action === 'send') {
      return {
        stdout: JSON.stringify({
          ok: true,
          result: { status: 'accepted', receipt: { v: 1, kind: 'chat', requestId: `req-${calls.length}` } },
        }),
      };
    }
    return { stdout: '{"ok":true}' };
  };

  // P1-1: closed bot wave chat whose child worktree is working must retain old orcaSessionId/paneKey across deferrals.
  {
    const store = new MailboxStore(join(root, 'p1-1.json'));
    t.after(() => store.close());
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.enqueue([makeEnvelope('m-bot-p1-1')], {
      mailboxId: 'stream:bot-wave',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 1,
        driverConfig: {
          surface: 'chat',
          targetBot: 'helper',
          orcaSessionId: 'closed-wave',
          paneKey: 'structured-agent-session-closed-wave:leaf',
        },
      },
    });

    const first = await service.flushMailbox('stream:bot-wave', { force: true });
    assert.equal(first.woke, false);
    assert.match(String(first.reason), /Child worktree.*Agent busy/);
    assert.equal(store.getWakeTarget('stream:bot-wave')?.driverConfig?.orcaSessionId, 'closed-wave', 'must retain old orcaSessionId while deferred');
    assert.equal(store.getWakeTarget('stream:bot-wave')?.driverConfig?.paneKey, 'structured-agent-session-closed-wave:leaf');
    assert.equal(launchedSeq, 0);

    // Second tick while child is STILL working must still defer instead of launching a duplicate chat!
    const second = await service.flushMailbox('stream:bot-wave', { force: true });
    assert.equal(second.woke, false);
    assert.equal(launchedSeq, 0);

    childState = 'done';
    const recovered = await service.flushMailbox('stream:bot-wave', { force: true });
    assert.equal(recovered.woke, true, recovered.reason);
    assert.equal(launchedSeq, 1);
    assert.equal(store.getWakeTarget('stream:bot-wave')?.driverConfig?.orcaSessionId, 'wave-chat-1');
  }

  // P1-2: delayed bot chat retirement must defer closing while retired chat is busy and close once quiescent.
  {
    openChats = [
      { id: 'home-1', title: 'Home', home: true, closed: false },
      { id: 'active-chat', title: 'Active', home: false, closed: false },
      { id: 'retired-chat', title: 'Retired', home: false, closed: false },
    ];
    retiredChatState = 'working';
    childState = 'done';
    calls.length = 0;

    const store = new MailboxStore(join(root, 'p1-2.json'));
    t.after(() => store.close());
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({ commandRunner: runner }),
    });
    t.after(() => service.stop());

    store.enqueue([makeEnvelope('m-bot-p1-2-a')], {
      mailboxId: 'stream:bot-retire',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        rotateAfterWaves: 2,
        driverConfig: {
          surface: 'chat',
          targetBot: 'helper',
          orcaSessionId: 'active-chat',
          retiredOrcaSessionId: 'retired-chat',
        },
      },
    });

    const first = await service.flushMailbox('stream:bot-retire', { force: true });
    assert.equal(first.woke, true, first.reason);
    assert.equal(calls.some(c => c.args[0] === 'bot' && c.args[1] === 'chats' && c.args[2] === 'close'), false, 'must not close busy retired bot chat');
    assert.equal(store.getWakeTarget('stream:bot-retire')?.driverConfig?.retiredOrcaSessionId, 'retired-chat');
    assert.match(String(first.warning), /working/i);

    // Once retired chat becomes done, next wakeup closes it cleanly.
    retiredChatState = 'done';
    store.enqueue([makeEnvelope('m-bot-p1-2-b')], { mailboxId: 'stream:bot-retire' });
    const second = await service.flushMailbox('stream:bot-retire', { force: true });
    assert.equal(second.woke, true, second.reason);
    assert.equal(calls.some(c => c.args[0] === 'bot' && c.args[1] === 'chats' && c.args[2] === 'close' && c.args.includes('retired-chat')), true);
    assert.equal(store.getWakeTarget('stream:bot-retire')?.driverConfig?.retiredOrcaSessionId, undefined);
  }
});

test('P1-3: deleted workspacePath with real runCommand disarms or auto-creates without ENOENT infinite backoff', async t => {
  const root = makeDir(t);
  const gonePath = join(root, 'deleted-wt');
  const autoPath = join(root, 'auto-recreate-wt');
  const repoRoot = join(root, 'repo-root');
  mkdirSync(repoRoot, { recursive: true });

  const fakeOrcaBin = join(root, 'fake-orca.mjs');
  writeFileSync(
    fakeOrcaBin,
    `#!${process.execPath}
import { existsSync, mkdirSync } from 'node:fs';
const args = process.argv.slice(2);
if (args[0] === 'worktree' && args[1] === 'ps') {
  const worktrees = [];
  if (existsSync(${JSON.stringify(autoPath)})) {
    worktrees.push({
      path: ${JSON.stringify(autoPath)},
      worktreeId: 'repo::' + ${JSON.stringify(autoPath)},
      childWorktreeIds: [],
      unverifiableTerminalCount: 0,
      liveTerminalCount: 1,
      terminalVerdict: 'live',
      agents: [{ state: 'done', paneKey: 't1:root' }],
    });
  }
  console.log(JSON.stringify({ ok: true, result: { truncated: false, worktrees } }));
  process.exit(0);
}
if (args[0] === 'worktree' && args[1] === 'list') {
  console.log(JSON.stringify({ ok: true, result: { worktrees: [] } }));
  process.exit(0);
}
if (args[0] === 'worktree' && args[1] === 'create') {
  mkdirSync(${JSON.stringify(autoPath)}, { recursive: true });
  console.log(JSON.stringify({ ok: true, result: { worktree: { path: ${JSON.stringify(autoPath)}, id: 'repo::' + ${JSON.stringify(autoPath)} } } }));
  process.exit(0);
}
if (args[0] === 'terminal' && args[1] === 'list') {
  console.log(JSON.stringify({ ok: true, result: { truncated: false, terminals: [{ handle: 'term-recreated', connected: true, writable: true, agentIdentity: 'antigravity', tabId: 't1', leafId: 'root' }] } }));
  process.exit(0);
}
if (args[0] === 'orchestration' && args[1] === 'send') {
  const to = args[args.indexOf('--to') + 1];
  if (to === 'term-stale') {
    console.log(JSON.stringify({ ok: false, error: { code: 'terminal_not_found', data: { effectsApplied: false } } }));
    process.exit(1);
  }
  console.log(JSON.stringify({ ok: true, result: { messageId: 'msg-recreated' } }));
  process.exit(0);
}
console.log(JSON.stringify({ ok: true }));
`,
  );
  chmodSync(fakeOrcaBin, 0o755);

  // Case A: non-auto-created deleted workspace disarms cleanly on real runCommand without ENOENT backoff.
  {
    const store = new MailboxStore(join(root, 'p1-3-disarm.json'));
    t.after(() => store.close());
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: [createOrcaTerminalWakeupDriver({ orcaCommand: fakeOrcaBin, enableReadinessSubscription: false })],
    });
    t.after(() => service.stop());

    store.enqueue([makeEnvelope('m-gone')], {
      mailboxId: 'worktree:deleted-wt',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { workspacePath: gonePath, terminalHandle: 'term-stale' },
      },
    });
    const res = await service.flushMailbox('worktree:deleted-wt', { force: true });
    assert.equal(res.woke, false);
    assert.equal(res.reason, 'Workspace not found');
    const target = store.getWakeTarget('worktree:deleted-wt')!;
    assert.equal(target.pendingWake, false, 'deleted non-auto-created workspace must disarm instead of ENOENT looping');
    assert.equal(target.attemptCount, 0);
  }

  // Case B: autoCreateWorkspace=true deleted workspace recreates and delivers on real runCommand.
  {
    const store = new MailboxStore(join(root, 'p1-3-recreate.json'));
    t.after(() => store.close());
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: [createOrcaTerminalWakeupDriver({ orcaCommand: fakeOrcaBin, enableReadinessSubscription: false })],
    });
    t.after(() => service.stop());

    store.enqueue([makeEnvelope('m-auto')], {
      mailboxId: 'stream:auto-recreate',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { workspacePath: autoPath, repoRoot, autoCreateWorkspace: true, terminalHandle: 'term-stale' },
      },
    });
    const res = await service.flushMailbox('stream:auto-recreate', { force: true });
    assert.equal(res.woke, true, res.reason);
    assert.equal(store.getWakeTarget('stream:auto-recreate')?.driverConfig?.terminalHandle, 'term-recreated');
    assert.equal(store.getWakeTarget('stream:auto-recreate')?.deliveryInDoubt, undefined);
  }

  // Case C: orca-run with deleted workspacePath on real runCommand omits deleted cwd and succeeds without ENOENT.
  {
    const store = new MailboxStore(join(root, 'p1-3-orca-run.json'));
    t.after(() => store.close());
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: [createOrcaRunWakeupDriver({ orcaCommand: fakeOrcaBin })],
    });
    t.after(() => service.stop());

    store.enqueue([makeEnvelope('m-run-gone-cwd')], {
      mailboxId: 'run:r-gone-cwd',
      wakeTarget: {
        driver: 'orca-run',
        coalesceMs: 0,
        driverConfig: { runId: 'r-gone-cwd', workspacePath: gonePath },
      },
    });
    const res = await service.flushMailbox('run:r-gone-cwd', { force: true });
    assert.equal(res.woke, true, res.reason);
    assert.equal(store.getWakeTarget('run:r-gone-cwd')?.deliveryInDoubt, undefined);
  }

  // Case D: Stale Orca worktree ps & worktree list rows for a deleted directory still route through provisionMissingWorkspace.
  {
    const staleGonePath = join(root, 'stale-inv-gone');
    const staleAutoPath = join(root, 'stale-inv-auto');
    const staleOrcaBin = join(root, 'fake-orca-stale.mjs');
    writeFileSync(
      staleOrcaBin,
      `#!${process.execPath}
import { mkdirSync } from 'node:fs';
const args = process.argv.slice(2);
if (args[0] === 'worktree' && args[1] === 'ps') {
  console.log(JSON.stringify({
    ok: true,
    result: {
      truncated: false,
      worktrees: [
        { path: ${JSON.stringify(staleGonePath)}, worktreeId: 'repo::' + ${JSON.stringify(staleGonePath)}, childWorktreeIds: [], unverifiableTerminalCount: 0, liveTerminalCount: 1, terminalVerdict: 'live', agents: [{ state: 'done', paneKey: 't1:root' }] },
        { path: ${JSON.stringify(staleAutoPath)}, worktreeId: 'repo::' + ${JSON.stringify(staleAutoPath)}, childWorktreeIds: [], unverifiableTerminalCount: 0, liveTerminalCount: 1, terminalVerdict: 'live', agents: [{ state: 'done', paneKey: 't2:root' }] },
      ],
    },
  }));
  process.exit(0);
}
if (args[0] === 'worktree' && args[1] === 'list') {
  console.log(JSON.stringify({
    ok: true,
    result: {
      worktrees: [
        { path: ${JSON.stringify(staleAutoPath)}, id: 'repo::' + ${JSON.stringify(staleAutoPath)} },
      ],
    },
  }));
  process.exit(0);
}
if (args[0] === 'worktree' && args[1] === 'create') {
  mkdirSync(${JSON.stringify(staleAutoPath)}, { recursive: true });
  console.log(JSON.stringify({ ok: true, result: { worktree: { path: ${JSON.stringify(staleAutoPath)}, id: 'repo::' + ${JSON.stringify(staleAutoPath)} } } }));
  process.exit(0);
}
if (args[0] === 'terminal' && args[1] === 'list') {
  console.log(JSON.stringify({ ok: true, result: { truncated: false, terminals: [{ handle: 'term-stale-recreated', connected: true, writable: true, agentIdentity: 'antigravity', tabId: 't2', leafId: 'root' }] } }));
  process.exit(0);
}
if (args[0] === 'orchestration' && args[1] === 'send') {
  console.log(JSON.stringify({ ok: true, result: { messageId: 'msg-stale-recreated' } }));
  process.exit(0);
}
console.log(JSON.stringify({ ok: true }));
`,
    );
    chmodSync(staleOrcaBin, 0o755);

    // D1: Non-auto-create disarms despite stale worktree ps row.
    const storeDisarm = new MailboxStore(join(root, 'p1-3-stale-disarm.json'));
    t.after(() => storeDisarm.close());
    const svcDisarm = new WakeupRedriveService({
      store: storeDisarm,
      flushIntervalMs: 100_000,
      drivers: [createOrcaTerminalWakeupDriver({ orcaCommand: staleOrcaBin, enableReadinessSubscription: false })],
    });
    t.after(() => svcDisarm.stop());
    storeDisarm.enqueue([makeEnvelope('m-stale-disarm')], {
      mailboxId: 'worktree:stale-inv-gone',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { workspacePath: staleGonePath, terminalHandle: 'term-stale' },
      },
    });
    const resDisarm = await svcDisarm.flushMailbox('worktree:stale-inv-gone', { force: true });
    assert.equal(resDisarm.woke, false);
    assert.equal(resDisarm.reason, 'Workspace not found');
    assert.equal(storeDisarm.getWakeTarget('worktree:stale-inv-gone')?.pendingWake, false);

    // D2: autoCreateWorkspace=true recreates deleted dir despite stale worktree ps & worktree list rows.
    const storeAuto = new MailboxStore(join(root, 'p1-3-stale-auto.json'));
    t.after(() => storeAuto.close());
    const svcAuto = new WakeupRedriveService({
      store: storeAuto,
      flushIntervalMs: 100_000,
      drivers: [createOrcaTerminalWakeupDriver({ orcaCommand: staleOrcaBin, enableReadinessSubscription: false })],
    });
    t.after(() => svcAuto.stop());
    storeAuto.enqueue([makeEnvelope('m-stale-auto')], {
      mailboxId: 'stream:stale-inv-auto',
      wakeTarget: {
        driver: 'orca-terminal',
        coalesceMs: 0,
        driverConfig: { workspacePath: staleAutoPath, repoRoot, autoCreateWorkspace: true },
      },
    });
    const resAuto = await svcAuto.flushMailbox('stream:stale-inv-auto', { force: true });
    assert.equal(resAuto.woke, true, resAuto.reason);
    assert.equal(storeAuto.getWakeTarget('stream:stale-inv-auto')?.driverConfig?.terminalHandle, 'term-stale-recreated');
  }
});

test('P1-4: bare-shell sendOrcaTerminalText classifies returned/thrown refusals and guards --allow-self on effectsApplied:true', async () => {
  await assert.rejects(
    sendOrcaTerminalText(
      async () => ({ stdout: JSON.stringify({ ok: true, result: { send: { accepted: false, refusedReason: 'terminal_busy' } } }) }),
      'orca',
      'shell-1',
      'agy --dangerously-skip-permissions',
    ),
    (err: unknown) => err instanceof OrcaTerminalSendRefusedError && err.refusedReason === 'terminal_busy',
  );

  // Return-style { exitCode: 1, stdout } structured refusal must classify as OrcaTerminalSendRefusedError.
  await assert.rejects(
    sendOrcaTerminalText(
      async () => ({
        exitCode: 1,
        stdout: JSON.stringify({ ok: false, error: { code: 'terminal_not_writable', data: { effectsApplied: false } } }),
      }),
      'orca',
      'shell-1',
      'agy --dangerously-skip-permissions',
    ),
    (err: unknown) => err instanceof OrcaTerminalSendRefusedError && err.refusedReason === 'terminal_not_writable',
  );

  // Thrown non-zero structured refusal must also classify as OrcaTerminalSendRefusedError.
  await assert.rejects(
    sendOrcaTerminalText(
      async () => {
        throw Object.assign(new Error('orca exited 1'), {
          exitCode: 1,
          stdout: JSON.stringify({ ok: false, error: { code: 'agent_prompt_blocked', data: { effectsApplied: false } } }),
        });
      },
      'orca',
      'shell-1',
      'agy --dangerously-skip-permissions',
    ),
    (err: unknown) => err instanceof OrcaTerminalSendRefusedError && err.refusedReason === 'agent_prompt_blocked',
  );

  // no_active_sender_terminal with effectsApplied:true must NEVER retry with --allow-self (both returned and thrown).
  for (const mode of ['return', 'throw'] as const) {
    let calls = 0;
    await assert.rejects(
      sendOrcaTerminalText(
        async () => {
          calls += 1;
          const stdout = JSON.stringify({ ok: false, error: { code: 'no_active_sender_terminal', data: { effectsApplied: true } } });
          if (mode === 'return') return { exitCode: 1, stdout };
          throw Object.assign(new Error('orca exited 1: no_active_sender_terminal'), { exitCode: 1, stdout });
        },
        'orca',
        'shell-1',
        'agy --dangerously-skip-permissions',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError),
    );
    assert.equal(calls, 1, `effectsApplied:true (${mode}) must not retry with --allow-self`);
  }

  // Confirmed pre-effect no_active_sender_terminal retries once with --allow-self and succeeds.
  {
    const seenArgs: string[][] = [];
    await sendOrcaTerminalText(
      async req => {
        seenArgs.push([...req.args]);
        if (seenArgs.length === 1) {
          return {
            exitCode: 1,
            stdout: JSON.stringify({ ok: false, error: { code: 'no_active_sender_terminal', data: { effectsApplied: false } } }),
          };
        }
        return { stdout: JSON.stringify({ ok: true, result: { send: { accepted: true } } }) };
      },
      'orca',
      'shell-1',
      'agy --dangerously-skip-permissions',
    );
    assert.equal(seenArgs.length, 2);
    assert.equal(seenArgs[1].includes('--allow-self'), true);
  }

  // Missing effectsApplied:false on non-zero failure stays an uncertain Error (not refusal).
  await assert.rejects(
    sendOrcaTerminalText(
      async () => {
        throw Object.assign(new Error('orca exited 1'), {
          exitCode: 1,
          stdout: JSON.stringify({ ok: false, error: { code: 'agent_prompt_blocked' } }),
        });
      },
      'orca',
      'shell-1',
      'agy --dangerously-skip-permissions',
    ),
    (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError),
  );
});

test('P1-5: orchestration/chat send conserves fence on effectsApplied:true and conflicting replay requestId', async () => {
  // 1. Loose error.data.requestId (non-contract field) must NOT trigger a replay.
  {
    let calls = 0;
    await assert.rejects(
      sendOrcaOrchestrationWakeup(
        async req => {
          calls += 1;
          assert.equal(req.args[req.args.indexOf('--type') + 1], 'handoff');
          assert.equal(req.args[req.args.indexOf('--delivery') + 1], 'queue');
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { requestId: 'loose-non-contract-id' } } }),
            exitCode: 1,
          };
        },
        'orca',
        'term-1',
        'Dealer wakeup (stream:test)',
        'pointer',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError),
    );
    assert.equal(calls, 1, 'must ignore loose requestId outside data.orchestrationRequestId');
  }

  // 2. Attempt 1 reporting effectsApplied:true must NEVER retry and NEVER classify as refusal (both orchestration and chat).
  {
    let orchCalls = 0;
    await assert.rejects(
      sendOrcaOrchestrationWakeup(
        async () => {
          orchCalls += 1;
          return {
            stdout: JSON.stringify({
              ok: false,
              error: { code: 'terminal_not_found', data: { effectsApplied: true, orchestrationRequestId: 'req-applied-1' } },
            }),
            exitCode: 1,
          };
        },
        'orca',
        'term-1',
        'Dealer wakeup (stream:test)',
        'pointer',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError) && /uncertain/i.test(err.message),
    );
    assert.equal(orchCalls, 1, 'orchestration attempt 1 effectsApplied:true must not retry');

    let chatCalls = 0;
    await assert.rejects(
      sendOrcaChatMessage(
        async () => {
          chatCalls += 1;
          return {
            stdout: JSON.stringify({
              ok: false,
              error: { code: 'agent_busy', data: { effectsApplied: true, requestId: 'chat-applied-1' } },
            }),
            exitCode: 1,
          };
        },
        'orca',
        'chat-sess-1',
        'pointer',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError) && /uncertain/i.test(err.message),
    );
    assert.equal(chatCalls, 1, 'chat attempt 1 effectsApplied:true must not retry');
  }

  // 3. Replay returning authoritative effectsApplied:false with matching (or omitted) requestId proves pre-effect refusal.
  {
    let calls = 0;
    await assert.rejects(
      sendOrcaOrchestrationWakeup(
        async req => {
          calls += 1;
          if (calls === 1) {
            return {
              stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { orchestrationRequestId: 'req-pre-effect' } } }),
              exitCode: 1,
            };
          }
          assert.equal(req.args[req.args.indexOf('--retry-request') + 1], 'req-pre-effect');
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'terminal_not_found', data: { effectsApplied: false, orchestrationRequestId: 'req-pre-effect' } } }),
            exitCode: 1,
          };
        },
        'orca',
        'term-1',
        'Dealer wakeup (stream:test)',
        'pointer',
      ),
      (err: unknown) => err instanceof OrcaTerminalSendRefusedError && err.refusedReason === 'terminal_not_found',
    );
    assert.equal(calls, 2);
  }

  // 4. Conflicting requestId on replay (even with effectsApplied:false) is contradictory evidence and MUST conserve fence (both orchestration and chat).
  {
    let orchCalls = 0;
    await assert.rejects(
      sendOrcaOrchestrationWakeup(
        async () => {
          orchCalls += 1;
          if (orchCalls === 1) {
            return {
              stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { orchestrationRequestId: 'req-orig-1' } } }),
              exitCode: 1,
            };
          }
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'terminal_not_found', data: { effectsApplied: false, orchestrationRequestId: 'req-different-2' } } }),
            exitCode: 1,
          };
        },
        'orca',
        'term-1',
        'Dealer wakeup (stream:test)',
        'pointer',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError) && /uncertain/i.test(err.message),
    );
    assert.equal(orchCalls, 2);

    let chatCalls = 0;
    await assert.rejects(
      sendOrcaChatMessage(
        async () => {
          chatCalls += 1;
          if (chatCalls === 1) {
            return {
              stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { requestId: 'chat-orig-1' } } }),
              exitCode: 1,
            };
          }
          return {
            stdout: JSON.stringify({ ok: false, error: { code: 'chat_not_found', data: { effectsApplied: false, requestId: 'chat-different-2' } } }),
            exitCode: 1,
          };
        },
        'orca',
        'chat-sess-1',
        'pointer',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError) && /uncertain/i.test(err.message),
    );
    assert.equal(chatCalls, 2);
  }

  // 5. Replay returning terminal_not_found WITHOUT effectsApplied:false OR retry_not_replayable WITH effectsApplied:false must conserve fence.
  for (const replayError of [
    { code: 'terminal_not_found', message: 'gone after first attempt' },
    { code: 'retry_not_replayable', message: 'replay expired', data: { effectsApplied: false } },
  ]) {
    let calls = 0;
    await assert.rejects(
      sendOrcaOrchestrationWakeup(
        async () => {
          calls += 1;
          if (calls === 1) {
            return {
              stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { orchestrationRequestId: 'req-uncertain-replay' } } }),
              exitCode: 1,
            };
          }
          return {
            stdout: JSON.stringify({ ok: false, error: replayError }),
            exitCode: 1,
          };
        },
        'orca',
        'term-1',
        'Dealer wakeup (stream:test)',
        'pointer',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError) && /uncertain/i.test(err.message),
    );
    assert.equal(calls, 2);
  }
});

test('Pass-3 Invariants 1-4: persisted launch witness across reopen, completeWakeDelivery token CAS, no borrowed store token, and replay receipt ID mismatch fencing', async t => {
  const root = makeDir(t);

  // 1. Persisted launch witness survives store reopen & explicit unfence: stale T1 cannot commit or reject over T2.
  {
    const dbPath = join(root, 'launch-witness.json');
    const store1 = new MailboxStore(dbPath);
    store1.enqueue([makeEnvelope('m-launch-1')], {
      mailboxId: 'stream:launch-wit',
      wakeTarget: { driver: 'orca-terminal', driverConfig: { terminalHandle: 'term-initial' } },
    });
    const rev = store1.getWakeTarget('stream:launch-wit')!.bindingRevision!;
    const fence1 = store1.tryBeginWakeDelivery('stream:launch-wit', rev);
    assert.equal(fence1.kind, 'fenced');
    assert.equal(store1.getWakeTarget('stream:launch-wit')?.pendingDelivery?.launch, true);
    assert.equal(store1.getWakeTarget('stream:launch-wit')?.pendingDelivery?.deliveryToken, fence1.deliveryToken);
    // Consumer check/ack must NEVER clear a launch witness.
    const lease = store1.check({ mailboxId: 'stream:launch-wit' });
    store1.ack(lease.deliveryId!, 'stream:launch-wit');
    assert.equal(store1.getWakeTarget('stream:launch-wit')?.deliveryInDoubt, true);
    store1.close();

    // Reopen SQLite in a fresh MailboxStore instance: persisted launch witness allows T1 to defer cleanly across reopen.
    const store2 = new MailboxStore(dbPath);
    t.after(() => store2.close());
    assert.equal(store2.getWakeTarget('stream:launch-wit')?.pendingDelivery?.deliveryToken, fence1.deliveryToken);
    const deferredAcrossReopen = store2.deferWakeAttempt(
      'stream:launch-wit', rev, 'launch rejected after reopen', Date.now(), {}, undefined, fence1.deliveryToken,
    );
    assert.equal(deferredAcrossReopen.superseded, false);
    assert.equal(store2.getWakeTarget('stream:launch-wit')?.deliveryInDoubt, undefined);

    // Explicit unfence + T2 on same revision: stale T1 cannot commitWakeLaunch or deferWakeAttempt over T2.
    const fenceA = store2.tryBeginWakeDelivery('stream:launch-wit', rev);
    assert.equal(fenceA.kind, 'fenced');
    store2.clearWakeFence({ mailboxId: 'stream:launch-wit' });
    const fenceB = store2.tryBeginWakeDelivery('stream:launch-wit', rev);
    assert.equal(fenceB.kind, 'fenced');
    assert.notEqual(fenceB.deliveryToken, fenceA.deliveryToken);

    const staleCommit = store2.commitWakeLaunch(
      'stream:launch-wit',
      rev,
      () => ({ driverConfig: { terminalHandle: 'term-stale-T1' } }),
      fenceA.deliveryToken,
    );
    assert.equal(staleCommit.committed, false);
    const staleDefer = store2.deferWakeAttempt(
      'stream:launch-wit', rev, 'stale T1 reject', Date.now(), {}, undefined, fenceA.deliveryToken,
    );
    assert.equal(staleDefer.superseded, true);

    const afterStale = store2.getWakeTarget('stream:launch-wit')!;
    assert.equal(afterStale.deliveryInDoubt, true, 'T2 launch fence must remain intact');
    assert.equal(afterStale.pendingDelivery?.deliveryToken, fenceB.deliveryToken);
    assert.equal(afterStale.driverConfig?.terminalHandle, 'term-initial');
  }

  // 2. Late T1 completeWakeDelivery after consumer ack + T2 timeout leaves T2 fence completely untouched.
  {
    const store = new MailboxStore(join(root, 'complete-cas.json'));
    t.after(() => store.close());
    store.enqueue([makeEnvelope('m-comp-1')], {
      mailboxId: 'stream:comp-cas',
      wakeTarget: { driver: 'orca-terminal', driverConfig: { terminalHandle: 'term-A' } },
    });
    const rev = store.getWakeTarget('stream:comp-cas')!.bindingRevision!;
    const seq1 = store.check({ mailboxId: 'stream:comp-cas', peek: true }).items[0].sequence;
    const fence1 = store.tryBeginWakeDelivery('stream:comp-cas', rev, { deliveredSequence: seq1 });
    assert.equal(fence1.kind, 'fenced');

    // Consumer acks wave 1 (self-heals T1's fence), then wave 2 arrives and T2 fences + times out.
    const lease1 = store.check({ mailboxId: 'stream:comp-cas' });
    store.ack(lease1.deliveryId!, 'stream:comp-cas');
    assert.equal(store.getWakeTarget('stream:comp-cas')?.deliveryInDoubt, undefined);

    store.enqueue([makeEnvelope('m-comp-2')], { mailboxId: 'stream:comp-cas' });
    const seq2 = store.check({ mailboxId: 'stream:comp-cas', peek: true }).items[0].sequence;
    const fence2 = store.tryBeginWakeDelivery('stream:comp-cas', rev, { deliveredSequence: seq2 });
    assert.equal(fence2.kind, 'fenced');
    store.parkWakeDelivery('stream:comp-cas', 'T2 send timeout', fence2.deliveryToken);

    // Late T1 completion arrives with T1's token -> MUST return superseded and leave T2's fence intact.
    const lateComplete = store.completeWakeDelivery(
      'stream:comp-cas',
      seq1,
      { driverConfig: { terminalHandle: 'term-stale-T1' } },
      undefined,
      rev,
      fence1.deliveryToken,
    );
    assert.equal(lateComplete.superseded, true);
    const current = store.getWakeTarget('stream:comp-cas')!;
    assert.equal(current.deliveryInDoubt, true, 'T2 fence must stay intact after late T1 completeWakeDelivery');
    assert.equal(current.pendingDelivery?.deliveryToken, fence2.deliveryToken);
    assert.equal(current.lastWakeError, 'T2 send timeout');
    assert.equal(current.driverConfig?.terminalHandle, 'term-A');
  }

  // 3. Failing T1 in WakeupRedriveService never borrows T2's store token or clears/overwrites T2's unknown fence.
  for (const mode of ['unfenced-nonstart', 'unfenced-error', 'stale-token-nonstart'] as const) {
    const store = new MailboxStore(join(root, `no-borrow-${mode}.json`));
    t.after(() => store.close());
    store.enqueue([makeEnvelope(`m-nb-${mode}`)], {
      mailboxId: 'stream:no-borrow',
      wakeTarget: { driver: 'mock-nb', coalesceMs: 0 },
    });
    const enteredA = Promise.withResolvers<void>();
    const releaseA = Promise.withResolvers<void>();
    const serviceA = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: [{
        name: 'mock-nb',
        async deliver({ store: driverStore, mailboxId, preview }) {
          if (mode === 'stale-token-nonstart') {
            driverStore.beginWakeDelivery(mailboxId, undefined, { deliveredSequence: preview.items[0].sequence });
          }
          enteredA.resolve();
          await releaseA.promise;
          if (mode === 'unfenced-error') throw new Error('T1 unrelated error');
          throw new CommandNotStartedError('T1 ENOENT');
        },
      }],
    });
    t.after(() => serviceA.stop());

    const pendingA = serviceA.flushMailbox('stream:no-borrow', { force: true });
    await enteredA.promise;
    if (mode === 'stale-token-nonstart') {
      store.clearWakeFence({ mailboxId: 'stream:no-borrow' });
    }
    const rev = store.getWakeTarget('stream:no-borrow')!.bindingRevision!;
    const seq1 = store.check({ mailboxId: 'stream:no-borrow', peek: true }).items[0].sequence;
    const fence2 = store.tryBeginWakeDelivery('stream:no-borrow', rev, { deliveredSequence: seq1 });
    assert.equal(fence2.kind, 'fenced');
    store.parkWakeDelivery('stream:no-borrow', 'T2 unknown outcome', fence2.deliveryToken);

    releaseA.resolve();
    const resA = await pendingA;
    assert.equal(resA.woke, false);
    const current = store.getWakeTarget('stream:no-borrow')!;
    assert.equal(current.deliveryInDoubt, true, `${mode}: T1 failure must never clear T2 fence`);
    assert.equal(current.pendingDelivery?.deliveryToken, fence2.deliveryToken);
    assert.equal(current.lastWakeError, 'T2 unknown outcome', `${mode}: T1 failure must never overwrite T2 lastWakeError`);
  }

  // 4. Successful replay returning mismatched receipt ID B !== A throws uncertain and conserves deliveryInDoubt.
  {
    // 4a. Direct orchestration send mismatch vs match.
    let orchCalls = 0;
    await assert.rejects(
      sendOrcaOrchestrationWakeup(
        async () => {
          orchCalls += 1;
          if (orchCalls === 1) {
            return {
              stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { orchestrationRequestId: 'req-A' } } }),
              exitCode: 1,
            };
          }
          return {
            stdout: JSON.stringify({ ok: true, result: { messageId: 'msg-B', orchestrationRequestId: 'req-B' } }),
            exitCode: 0,
          };
        },
        'orca',
        'term-1',
        'Dealer wakeup (stream:test)',
        'pointer',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError) && /uncertain/i.test(err.message),
    );
    assert.equal(orchCalls, 2);

    // 4b. Direct chat send mismatch.
    let chatCalls = 0;
    await assert.rejects(
      sendOrcaChatMessage(
        async () => {
          chatCalls += 1;
          if (chatCalls === 1) {
            return {
              stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { requestId: 'chat-A' } } }),
              exitCode: 1,
            };
          }
          return {
            stdout: JSON.stringify({ ok: true, result: { accepted: true, requestId: 'chat-B' } }),
            exitCode: 0,
          };
        },
        'orca',
        'chat-sess-1',
        'pointer',
      ),
      (err: unknown) => err instanceof Error && !(err instanceof OrcaTerminalSendRefusedError) && /uncertain/i.test(err.message),
    );
    assert.equal(chatCalls, 2);

    // 4c. End-to-end WakeupRedriveService parks deliveryInDoubt on replay receipt ID mismatch.
    const workspacePath = join(root, 'replay-mismatch-ws');
    mkdirSync(workspacePath, { recursive: true });
    const store = new MailboxStore(join(root, 'replay-mismatch.json'));
    t.after(() => store.close());
    let attempts = 0;
    const service = new WakeupRedriveService({
      store,
      flushIntervalMs: 100_000,
      drivers: createTestWakeupDrivers({
        commandRunner: async req => {
          if (req.args[0] === 'orchestration' && req.args[1] === 'send') {
            attempts += 1;
            if (attempts === 1) {
              return {
                stdout: JSON.stringify({ ok: false, error: { code: 'rpc_timeout', data: { orchestrationRequestId: 'req-A' } } }),
                exitCode: 1,
              };
            }
            return {
              stdout: JSON.stringify({ ok: true, result: { messageId: 'msg-B', orchestrationRequestId: 'req-B' } }),
              exitCode: 0,
            };
          }
          return { stdout: JSON.stringify({ ok: true }) };
        },
      }),
    });
    t.after(() => service.stop());
    store.enqueue([makeEnvelope('m-replay-mismatch')], {
      mailboxId: 'stream:replay-mismatch',
      wakeTarget: { driver: 'orca-terminal', coalesceMs: 0, driverConfig: { workspacePath, terminalHandle: 'term-1' } },
    });
    const res = await service.flushMailbox('stream:replay-mismatch', { force: true });
    assert.equal(res.woke, false);
    assert.equal(attempts, 2);
    assert.equal(store.getWakeTarget('stream:replay-mismatch')?.deliveryInDoubt, true, 'mismatched replay receipt ID must conserve deliveryInDoubt');
  }
});

test('Pass-4: omitted/mismatched deliveryToken fails closed across commitWakeLaunch, completeWakeDelivery, parkWakeDelivery, and empty-preview settlement', async t => {
  const root = makeDir(t);

  // 1. Omitted-token commitWakeLaunch, completeWakeDelivery, and omitted/mismatched parkWakeDelivery cannot touch active token-bearing fence T2.
  {
    const store = new MailboxStore(join(root, 'omitted-token-cas.json'));
    t.after(() => store.close());
    store.enqueue([makeEnvelope('m-p4-1')], {
      mailboxId: 'stream:p4-cas',
      wakeTarget: { driver: 'orca-terminal', driverConfig: { terminalHandle: 'term-A' } },
    });
    const rev = store.getWakeTarget('stream:p4-cas')!.bindingRevision!;
    const seq1 = store.check({ mailboxId: 'stream:p4-cas', peek: true }).items[0].sequence;
    const fence2 = store.tryBeginWakeDelivery('stream:p4-cas', rev, { deliveredSequence: seq1 });
    assert.equal(fence2.kind, 'fenced');
    store.parkWakeDelivery('stream:p4-cas', 'T2 timed out', fence2.deliveryToken);
    const snapshotBefore = store.getWakeTarget('stream:p4-cas')!;
    assert.equal(snapshotBefore.deliveryInDoubt, true);
    assert.equal(snapshotBefore.lastWakeError, 'T2 timed out');
    assert.equal(snapshotBefore.attemptCount, 1);

    let patchCalled = false;
    const omittedCommit = store.commitWakeLaunch('stream:p4-cas', rev, () => {
      patchCalled = true;
      return { driverConfig: { terminalHandle: 'term-overwritten' } };
    });
    assert.equal(omittedCommit.committed, false);
    assert.equal(patchCalled, false);

    const omittedComplete = store.completeWakeDelivery(
      'stream:p4-cas', seq1, { driverConfig: { terminalHandle: 'term-overwritten' } }, undefined, rev,
    );
    assert.equal(omittedComplete.superseded, true);

    store.parkWakeDelivery('stream:p4-cas', 'omitted-token overwrite');
    store.parkWakeDelivery('stream:p4-cas', 'mismatched-token overwrite', 'wrong-token-T1');

    const snapshotAfter = store.getWakeTarget('stream:p4-cas')!;
    assert.deepEqual(snapshotAfter, snapshotBefore, 'all omitted/mismatched token calls must leave T2 fence, lastWakeError, and attemptCount untouched');
  }

  // 2. Empty-preview deliverSpawnedOrcaTerminalWakeup (wakeup.ts:910) never clears an unrelated active launch fence,
  //    while unfenced empty-preview settlement still settles cleanly.
  {
    const store = new MailboxStore(join(root, 'empty-preview-vs-launch.json'));
    t.after(() => store.close());
    store.upsertWakeTarget('task:p4-launch', {
      driver: 'orca-terminal',
      pendingWake: true,
      driverConfig: { terminalHandle: 'term-spawned' },
    });
    const rev = store.getWakeTarget('task:p4-launch')!.bindingRevision!;
    const launchFence = store.tryBeginWakeDelivery('task:p4-launch', rev);
    assert.equal(launchFence.kind, 'fenced');
    const before = store.getWakeTarget('task:p4-launch')!;
    assert.equal(before.pendingDelivery?.launch, true);

    const res = await deliverSpawnedOrcaTerminalWakeup(
      store,
      async () => { throw new Error('must not execute command on empty preview'); },
      'task:p4-launch',
    );
    assert.equal(res.sent, false);
    assert.deepEqual(store.getWakeTarget('task:p4-launch'), before, 'empty-preview settlement must never clear an active launch fence');

    // Once unfenced, empty-preview settlement still clears pendingWake cleanly.
    store.clearWakeFence({ mailboxId: 'task:p4-launch' });
    store.upsertWakeTarget('task:p4-launch', { pendingWake: true });
    const unfencedRes = await deliverSpawnedOrcaTerminalWakeup(
      store,
      async () => { throw new Error('must not execute command on empty preview'); },
      'task:p4-launch',
    );
    assert.equal(unfencedRes.sent, false);
    assert.equal(store.getWakeTarget('task:p4-launch')?.pendingWake, false);
    assert.equal(store.getWakeTarget('task:p4-launch')?.deliveryInDoubt, undefined);
  }

  // 3. Unfenced operator/retirement parkWakeDelivery still parks cleanly when no token-bearing fence is active.
  {
    const store = new MailboxStore(join(root, 'unfenced-retirement-park.json'));
    t.after(() => store.close());
    store.upsertWakeTarget('stream:p4-retire', {
      driver: 'orca-terminal',
      pendingWake: true,
      driverConfig: { terminalHandle: 'term-new', retiredTerminalHandle: 'term-pinned' },
    });
    const parked = store.parkWakeDelivery('stream:p4-retire', 'Orca refused to close terminal term-pinned (pinned)');
    assert.equal(parked.deliveryInDoubt, true);
    assert.equal(parked.pendingWake, false);
    assert.equal(parked.lastWakeError, 'Orca refused to close terminal term-pinned (pinned)');
    assert.equal(parked.attemptCount, 1);
  }
});
