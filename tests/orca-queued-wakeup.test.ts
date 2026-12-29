import test from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  MailboxStore,
  WakeupRedriveService,
  createOrcaWaveExecutorPlugin,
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
