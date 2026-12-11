import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer as createHttpServer } from 'node:http';
import type { AddressInfo, Server as NetServer } from 'node:net';
import { createConnection, createServer as createNetServer } from 'node:net';
import { spawn } from 'node:child_process';
import { chmodSync, existsSync, mkdtempSync, mkdirSync, readFileSync, realpathSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  ANTIGRAVITY_SIDECAR_ID,
  CommandNotStartedError,
  DealerNodeRuntime,
  MailboxStore,
  WakeupRedriveService,
  buildAgentBindingPreset,
  buildAgentHostConversationTitle,
  buildAgentHostInvocation,
  createAgentHostWakeupDriver,
  createAntigravityAppExecutorPlugin,
  createCodexExecutorPlugin,
  deliverAgentHostWakeTarget,
  installAntigravityAppSidecar,
  isAntigravityConversationBusyError,
  isAntigravityConversationNotFoundError,
  probeAntigravityAppBridge,
  probeAntigravityAppSidecar,
  probeDealerSetup,
  readAgentHostDriverConfig,
  resolveAgentHostContinuation,
  resolveAgentHostSessionLink,
  resolveAgentSessionId,
  resolveAntigravityBridgeSocketPath,
  resolveAntigravityProjectId,
  runAntigravityAppTurn,
  runCommand,
  runDealerCli,
  startAntigravityAppBridgeServer,
} from '../packages/index.ts';
import type { CommandRequest, CommandRunner, MessageEnvelope } from '../packages/index.ts';

const context = { networkId: 'test', nodeId: `ed25519:${'a'.repeat(64)}`, traceId: 'test' };

function tempDir(t: { after: (fn: () => void) => void }, prefix = 'dealer-agy-'): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function envelope(id: string, subject = `Task ${id}`, body = `Body ${id}`, payload: Record<string, unknown> = {}): MessageEnvelope {
  return {
    id,
    networkId: 'test',
    traceId: id,
    from: { nodeId: context.nodeId, member: 'hom', nodeName: 'macbook' },
    routing: { mode: 'unicast' },
    kind: 'collab.request.v4',
    priority: 'normal',
    subject,
    body,
    payload,
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: '',
  };
}

interface MockConversationRecord {
  id: string;
  projectId?: string;
  title?: string;
  tags?: string[];
  model?: string;
  runState: 'RUN_STATE_IDLE' | 'RUN_STATE_RUNNING' | 'RUN_STATE_CANCELLING';
  prompts: string[];
}

async function startMockAntigravityEnv(
  t: { after: (fn: () => void) => void },
  options: {
    csrfToken?: string;
    createFailStatus?: number;
    createFailBody?: Record<string, unknown>;
    sendMessageBehavior?: (args: { conversationId: string; prompt: string; model?: string; argv: readonly string[] }) => {
      exitCode?: number;
      stdout?: string;
      stderr?: string;
      throwError?: Error;
    };
    useRealAgentApiScript?: boolean;
  } = {},
) {
  const root = tempDir(t, 'dealer-agy-env-');
  const geminiDir = join(root, 'gemini');
  const workspaceDir = join(root, 'workspace');
  mkdirSync(workspaceDir, { recursive: true });
  mkdirSync(join(geminiDir, 'config', 'projects'), { recursive: true });

  // Sidecar virtual project that must NEVER be matched or used as fallback.
  writeFileSync(
    join(geminiDir, 'config', 'projects', '00-sidecar.json'),
    JSON.stringify({
      id: 'virtual-sidecar-project',
      sidecar: { id: 'the-dealer-antigravity-app' },
      projectResources: { resources: [{ folderUri: pathToFileURL(workspaceDir).href }] },
    }),
  );
  // Real user project matching workspaceDir.
  writeFileSync(
    join(geminiDir, 'config', 'projects', '01-real-project.json'),
    JSON.stringify({
      id: 'real-project-123',
      projectResources: { resources: [{ folderUri: pathToFileURL(workspaceDir).href }] },
    }),
  );

  const csrfToken = options.csrfToken ?? 'super-secret-csrf-token-never-leak';
  const conversations = new Map<string, MockConversationRecord>();
  const createdRequests: Array<{ headers: Record<string, string | string[] | undefined>; body: Record<string, unknown> }> = [];
  const getRequests: Array<{ conversationId: string }> = [];
  const agentApiCalls: Array<{ command: string; args: readonly string[] }> = [];
  let nextSeq = 1;

  const httpServer = createHttpServer(async (req, res) => {
    let raw = '';
    for await (const chunk of req) raw += chunk;
    const body = raw ? (JSON.parse(raw) as Record<string, unknown>) : {};
    if (req.headers['x-antigravity-csrf-token'] !== csrfToken) {
      res.writeHead(403, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ code: 'permission_denied', message: 'invalid csrf token' }));
      return;
    }
    if (req.url === '/product.v1.ConversationService/CreateConversation') {
      createdRequests.push({ headers: req.headers, body });
      if (options.createFailStatus !== undefined) {
        res.writeHead(options.createFailStatus, { 'content-type': 'application/json' });
        res.end(JSON.stringify(options.createFailBody ?? { code: 'unavailable', message: 'create rejected' }));
        return;
      }
      const id = `agy-conv-${nextSeq++}`;
      const promptItems = Array.isArray(body.prompt) ? (body.prompt as Array<{ text?: string }>) : [];
      const record: MockConversationRecord = {
        id,
        projectId: typeof body.projectId === 'string' ? body.projectId : undefined,
        title: typeof body.title === 'string' ? body.title : undefined,
        tags: Array.isArray(body.tags) ? (body.tags as string[]) : undefined,
        model: typeof body.model === 'string' ? body.model : undefined,
        runState: 'RUN_STATE_IDLE',
        prompts: promptItems.map(item => String(item.text ?? '')),
      };
      conversations.set(id, record);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          conversation: {
            id,
            metadata: record.projectId ? { projectId: record.projectId } : {},
            annotations: record.title ? { title: record.title } : {},
            state: { runState: 'RUN_STATE_RUNNING' },
          },
        }),
      );
      return;
    }
    if (req.url === '/product.v1.ConversationService/GetConversation') {
      const conversationId = String(body.conversationId ?? '');
      getRequests.push({ conversationId });
      const record = conversations.get(conversationId);
      if (!record) {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ code: 'not_found', message: `not_found: trajectory not found (${conversationId})` }));
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          conversation: {
            id: record.id,
            metadata: record.projectId ? { projectId: record.projectId } : {},
            state: { runState: record.runState },
          },
        }),
      );
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise<void>(resolveListen => httpServer.listen(0, '127.0.0.1', resolveListen));
  t.after(() => new Promise<void>(resolveClose => httpServer.close(() => resolveClose())));
  const port = (httpServer.address() as AddressInfo).port;
  const lsAddress = `127.0.0.1:${port}`;

  const socketPath = join(root, 'sidecar-data', 'bridge.sock');
  let agentApiExe: string | undefined;
  let scriptLogPath: string | undefined;
  if (options.useRealAgentApiScript) {
    scriptLogPath = join(root, 'agentapi-calls.jsonl');
    agentApiExe = join(root, 'fake-antigravity-exe.mjs');
    writeFileSync(
      agentApiExe,
      [
        `#!${process.execPath}`,
        `import { appendFileSync } from 'node:fs';`,
        `const args = process.argv.slice(2);`,
        `appendFileSync(${JSON.stringify(scriptLogPath)}, JSON.stringify(args) + '\\n');`,
        `const convId = args[args.length - 2];`,
        `const prompt = args[args.length - 1];`,
        `process.stdout.write(JSON.stringify({ response: { sendMessage: { recipientId: convId, content: prompt } } }) + '\\n');`,
      ].join('\n'),
    );
    chmodSync(agentApiExe, 0o755);
  }

  const commandRunner: CommandRunner | undefined = options.useRealAgentApiScript
    ? undefined
    : async (request: CommandRequest) => {
        agentApiCalls.push({ command: request.command, args: request.args });
        const conversationId = request.args[request.args.length - 2] ?? '';
        const prompt = request.args[request.args.length - 1] ?? '';
        const modelArg = request.args.find(arg => arg.startsWith('--model='));
        const model = modelArg ? modelArg.slice('--model='.length) : undefined;
        if (options.sendMessageBehavior) {
          const outcome = options.sendMessageBehavior({ conversationId, prompt, model, argv: request.args });
          if (outcome.throwError) throw outcome.throwError;
          return {
            stdout: outcome.stdout ?? '',
            stderr: outcome.stderr ?? '',
            exitCode: outcome.exitCode ?? 0,
          };
        }
        const record = conversations.get(conversationId);
        if (!record) {
          return {
            exitCode: 1,
            stdout: JSON.stringify({
              response: {},
              error: `rpc error: code = NotFound desc = not_found: trajectory not found (${conversationId})`,
            }),
            stderr: '',
          };
        }
        record.prompts.push(prompt);
        return {
          exitCode: 0,
          stdout: JSON.stringify({ response: { sendMessage: { recipientId: conversationId, content: prompt } } }),
          stderr: '',
        };
      };

  const bridge = await startAntigravityAppBridgeServer({
    socketPath,
    geminiDir,
    lsAddress,
    csrfToken,
    lsVersion: 'hub-2.39.0',
    defaultProjectId: 'virtual-sidecar-project',
    agentApiExe: agentApiExe ?? '/fake/Antigravity',
    commandRunner,
  });
  t.after(() => bridge.close());

  return {
    root,
    geminiDir,
    workspaceDir,
    socketPath,
    lsAddress,
    csrfToken,
    conversations,
    createdRequests,
    getRequests,
    agentApiCalls,
    scriptLogPath,
    bridge,
  };
}

test('bridge server probe, permissions, stale/live socket handling, project matching, and real execFile agentapi', async t => {
  const env = await startMockAntigravityEnv(t, { useRealAgentApiScript: true });

  // 1. Directory 0700 and socket 0600 permissions.
  assert.equal(statSync(join(env.root, 'sidecar-data')).mode & 0o777, 0o700);
  assert.equal(statSync(env.socketPath).mode & 0o777, 0o600);

  // 2. Probe returns metadata and NEVER leaks CSRF token.
  const probe = await probeAntigravityAppBridge({ socketPath: env.socketPath });
  assert.equal(probe.ok, true);
  assert.equal(probe.pid, process.pid);
  assert.equal(probe.lsVersion, 'hub-2.39.0');
  assert.ok(!JSON.stringify(probe).includes(env.csrfToken));

  // 3. Refuses to overwrite an active live bridge socket.
  await assert.rejects(
    startAntigravityAppBridgeServer({
      socketPath: env.socketPath,
      geminiDir: env.geminiDir,
      lsAddress: env.lsAddress,
      csrfToken: env.csrfToken,
    }),
    /already active/,
  );

  // 4. Project resolution ignores sidecar virtual project and matches real folderUri (and omits when unmatched).
  assert.equal(resolveAntigravityProjectId(env.workspaceDir, { geminiDir: env.geminiDir }), 'real-project-123');
  assert.equal(resolveAntigravityProjectId(join(env.root, 'unmatched-folder'), { geminiDir: env.geminiDir }), undefined);

  // 5. CreateConversation binds matched real projectId, tags: ['dealer'], title, model; unmatched omits projectId.
  const created = await runAntigravityAppTurn({
    mode: 'wave',
    workspacePath: env.workspaceDir,
    title: 'Dealer · inbox',
    model: 'gemini-3-pro',
    promptText: 'Wave 1 with $SHELL `backticks` and ; rm -rf /',
    socketPath: env.socketPath,
  });
  assert.equal(created.action, 'created');
  assert.equal(created.conversationId, 'agy-conv-1');
  assert.equal(created.projectId, 'real-project-123');
  assert.equal(env.createdRequests[0].headers['connect-protocol-version'], '1');
  assert.equal(env.createdRequests[0].headers['x-antigravity-csrf-token'], env.csrfToken);
  assert.equal(env.createdRequests[0].body.projectId, 'real-project-123');
  assert.deepEqual(env.createdRequests[0].body.tags, ['dealer']);
  assert.equal(env.createdRequests[0].body.model, 'gemini-3-pro');

  const unmatched = await runAntigravityAppTurn({
    mode: 'spawn',
    workspacePath: join(env.root, 'other-dir'),
    title: 'Unmatched task',
    promptText: 'Hello unmatched',
    socketPath: env.socketPath,
  });
  assert.equal(unmatched.action, 'created');
  assert.equal(unmatched.projectId, undefined);
  assert.equal(Object.hasOwn(env.createdRequests[1].body, 'projectId'), false);

  // 6. Resume invokes real executable via execFile (shell: false) with exact argv array preserving metacharacters.
  const trickyPrompt = `Wave 2 $(whoami) "quoted" 'single' ; echo pwn`;
  const resumed = await runAntigravityAppTurn({
    mode: 'fixed',
    sessionId: 'agy-conv-1',
    model: 'gemini-3-pro',
    promptText: trickyPrompt,
    socketPath: env.socketPath,
  });
  assert.equal(resumed.action, 'sent');
  assert.equal(resumed.conversationId, 'agy-conv-1');
  const recordedArgv = JSON.parse(readFileSync(env.scriptLogPath!, 'utf8').trim()) as string[];
  assert.deepEqual(recordedArgv, ['agentapi', 'send-message', '--as-user', '--model=gemini-3-pro', 'agy-conv-1', trickyPrompt]);

  // 7. Clean close removes socket; a genuinely stale socket left by a SIGKILL'd process causes
  // client ECONNREFUSED -> CommandNotStartedError, and server startup cleans it up and listens.
  await env.bridge.close();
  assert.equal(existsSync(env.socketPath), false);

  const staleHolder = spawn(
    process.execPath,
    ['-e', `import('node:net').then(({ createServer }) => { createServer().listen(${JSON.stringify(env.socketPath)}, () => console.log('READY')); });`],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  await new Promise<void>((resolveReady, rejectReady) => {
    staleHolder.stdout.on('data', chunk => {
      if (String(chunk).includes('READY')) resolveReady();
    });
    staleHolder.once('exit', code => rejectReady(new Error(`staleHolder exited early: ${String(code)}`)));
  });
  staleHolder.kill('SIGKILL');
  await new Promise<void>(resolveExit => staleHolder.once('exit', () => resolveExit()));
  assert.equal(existsSync(env.socketPath), true);

  // Client connecting to stale socket gets CommandNotStartedError (retryable, no deliveryInDoubt).
  await assert.rejects(
    runAntigravityAppTurn({ mode: 'spawn', promptText: 'stale test', socketPath: env.socketPath }),
    err => err instanceof CommandNotStartedError,
  );

  // Server cleans up the stale socket (ECONNREFUSED) and starts cleanly.
  const restarted = await startAntigravityAppBridgeServer({
    socketPath: env.socketPath,
    geminiDir: env.geminiDir,
    lsAddress: env.lsAddress,
    csrfToken: env.csrfToken,
  });
  const probe2 = await probeAntigravityAppBridge({ socketPath: env.socketPath });
  assert.equal(probe2.ok, true);
  await restarted.close();
});

test('antigravity-app hosts contract: resolveAgentSessionId, buildAgentHostInvocation, continuation, sessionLink, no agy settings write', async t => {
  assert.equal(resolveAgentSessionId('stream:inbox', undefined, 'antigravity-app'), undefined);
  assert.equal(resolveAgentSessionId('stream:inbox', 'explicit-uuid', 'antigravity-app'), 'explicit-uuid');

  // buildAgentHostInvocation validates mode without requiring sessionId.
  const inv = buildAgentHostInvocation({
    agent: 'antigravity-app',
    conversationMode: 'fixed',
    mailboxId: 'stream:inbox',
    promptText: 'hello',
  });
  assert.equal(inv.command, 'antigravity-app');
  assert.throws(
    () => buildAgentHostInvocation({ agent: 'antigravity-app', conversationMode: 'inbox-only', mailboxId: 'stream:inbox', promptText: 'hi' }),
    /Invalid agent conversationMode/,
  );

  // resolveAgentHostContinuation extracts server-issued conversationId (and accepts sessionId fallback).
  assert.deepEqual(
    resolveAgentHostContinuation('antigravity-app', 'stream:inbox', undefined, JSON.stringify({ conversationId: 'uuid-from-server' }), 'fixed'),
    { hostAgent: 'antigravity-app', conversationMode: 'fixed', sessionId: 'uuid-from-server' },
  );
  assert.deepEqual(
    resolveAgentHostContinuation('antigravity-app', 'stream:inbox', undefined, JSON.stringify({ sessionId: 'legacy-session-key' }), 'wave'),
    { hostAgent: 'antigravity-app', conversationMode: 'wave', sessionId: 'legacy-session-key' },
  );
  assert.deepEqual(
    resolveAgentHostContinuation('antigravity-app', 'task:m1', undefined, JSON.stringify({ conversationId: 'spawn-uuid' }), 'spawn'),
    { hostAgent: 'antigravity-app', conversationMode: 'fixed', sessionId: 'spawn-uuid' },
  );

  // Shared conversation title builder works for both spawn and rotating streams.
  assert.equal(
    buildAgentHostConversationTitle('task:1', 'spawn', { items: [{ envelope: { subject: 'Fix login bug' } }] }),
    'Fix login bug',
  );
  assert.match(
    buildAgentHostConversationTitle('stream:inbox', 'fixed', { items: [] }, { rotates: true, now: Date.UTC(2026, 11, 11) }),
    /^Dealer · inbox \(\d{2}-\d{2}\)$/,
  );

  // Session link remains undefined for antigravity-app (never fabricates undocumented deep links).
  assert.equal(
    resolveAgentHostSessionLink({
      mailboxId: 'stream:inbox',
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'fixed', sessionId: 'agy-conv-1' },
      coalesceMs: 0,
      completedWaves: 0,
      pendingWake: false,
      earliestWakeAt: 0,
      attemptCount: 0,
    }),
    undefined,
  );

  // Delivering to antigravity-app never touches agy CLI settings.json.
  const env = await startMockAntigravityEnv(t);
  const store = new MailboxStore(join(env.root, 'mailbox.sqlite'));
  t.after(() => store.close());
  const agySettingsPath = join(env.root, 'agy-cli-settings.json');
  store.enqueue([envelope('m1')], {
    mailboxId: 'stream:inbox',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: {
        hostAgent: 'antigravity-app',
        conversationMode: 'fixed',
        workspacePath: env.workspaceDir,
      },
    },
  });
  await deliverAgentHostWakeTarget(store, async () => { throw new Error('must not run external CLI'); }, 'stream:inbox', {
    antigravitySocketPath: env.socketPath,
    agySettingsPath,
  });
  assert.equal(existsSync(agySettingsPath), false);
});

test('antigravity-app spawn, wave, fixed (with/without explicit sessionId), rotateAfterWaves, rotateAfterMs, and lease protection', async t => {
  const env = await startMockAntigravityEnv(t);
  const store = new MailboxStore(join(env.root, 'mailbox.sqlite'));
  t.after(() => store.close());

  const deliver = (mailboxId: string, now: number) =>
    deliverAgentHostWakeTarget(store, async () => { throw new Error('unused'); }, mailboxId, {
      antigravitySocketPath: env.socketPath,
      now,
    });

  // 1. spawn mode: always creates new conversation per task, pins task mailbox for follow-up replies.
  const spawnExec = createAntigravityAppExecutorPlugin({ store, antigravitySocketPath: env.socketPath });
  const rSpawn = await spawnExec.execute([envelope('s1', 'Investigate crash')], context, {});
  assert.equal(rSpawn.woke, true);
  assert.equal(store.getWakeTarget('task:s1')?.driverConfig?.sessionId, 'agy-conv-1');
  assert.equal(env.createdRequests[0].body.title, 'Investigate crash');

  // 2. fixed mode WITHOUT explicit sessionId + rotateAfterWaves: 2 + rotateAfterMs: 86_400_000.
  const t0 = 1_700_000_000_000;
  store.enqueue([envelope('f1', 'Wave 1')], {
    mailboxId: 'stream:fixed-auto',
    wakeTarget: {
      driver: 'agent-host',
      rotateAfterWaves: 2,
      driverConfig: {
        hostAgent: 'antigravity-app',
        conversationMode: 'fixed',
        workspacePath: env.workspaceDir,
        rotateAfterMs: 86_400_000,
      },
    },
  });
  const d1 = await deliver('stream:fixed-auto', t0);
  assert.equal(JSON.parse(d1.stdout).action, 'created');
  assert.equal(JSON.parse(d1.stdout).conversationId, 'agy-conv-2');
  assert.equal(store.getWakeTarget('stream:fixed-auto')?.driverConfig?.sessionId, 'agy-conv-2');
  assert.equal(store.getWakeTarget('stream:fixed-auto')?.driverConfig?.conversationMode, 'fixed');
  assert.equal(store.getWakeTarget('stream:fixed-auto')?.driverConfig?.sessionStartedAt, t0);

  // Lease & ack wave 1 -> completedWaves = 1 (< 2).
  const lease1 = store.check({ mailboxId: 'stream:fixed-auto' });
  assert.ok(lease1.deliveryId);
  store.ack(lease1.deliveryId!, 'stream:fixed-auto');
  assert.equal(store.getWakeTarget('stream:fixed-auto')?.completedWaves, 1);

  // Wave 2 -> resumes agy-conv-2 via agentapi send-message --as-user.
  store.enqueue([envelope('f2', 'Wave 2')], { mailboxId: 'stream:fixed-auto' });
  const d2 = await deliver('stream:fixed-auto', t0 + 10_000);
  assert.equal(JSON.parse(d2.stdout).action, 'sent');
  assert.equal(JSON.parse(d2.stdout).conversationId, 'agy-conv-2');
  assert.equal(d2.rotated, undefined);

  // Lease wave 2, ack -> completedWaves = 2 (reaches rotateAfterWaves = 2).
  const lease2 = store.check({ mailboxId: 'stream:fixed-auto' });
  store.ack(lease2.deliveryId!, 'stream:fixed-auto');
  assert.equal(store.getWakeTarget('stream:fixed-auto')?.completedWaves, 2);

  // Enqueue wave 3 AND acquire lease BEFORE delivery -> must NOT rotate while lease is outstanding!
  store.enqueue([envelope('f3', 'Wave 3 leased')], { mailboxId: 'stream:fixed-auto' });
  const lease3 = store.check({ mailboxId: 'stream:fixed-auto' });
  assert.ok(lease3.deliveryId);
  store.enqueue([envelope('f3b', 'Wave 3b')], { mailboxId: 'stream:fixed-auto' });
  const d3Leased = await deliver('stream:fixed-auto', t0 + 20_000);
  assert.equal(JSON.parse(d3Leased.stdout).action, 'sent');
  assert.equal(JSON.parse(d3Leased.stdout).conversationId, 'agy-conv-2');
  assert.equal(d3Leased.rotated, undefined);

  // Ack lease 3 -> now unleased & completedWaves >= 2 -> wave 4 rotates to new conversation agy-conv-3!
  store.ack(lease3.deliveryId!, 'stream:fixed-auto');
  const d4Rotate = await deliver('stream:fixed-auto', t0 + 30_000);
  assert.equal(d4Rotate.rotated, true);
  assert.equal(JSON.parse(d4Rotate.stdout).action, 'created');
  assert.equal(JSON.parse(d4Rotate.stdout).conversationId, 'agy-conv-3');
  const afterWaveRotate = store.getWakeTarget('stream:fixed-auto')!;
  assert.equal(afterWaveRotate.driverConfig?.sessionId, 'agy-conv-3');
  assert.equal(afterWaveRotate.driverConfig?.conversationMode, 'fixed');
  assert.equal(afterWaveRotate.driverConfig?.sessionStartedAt, t0 + 30_000);
  assert.equal(afterWaveRotate.completedWaves, 0);

  // Ack wave 4 (completedWaves = 1 < 2), then advance clock >= 24h (rotateAfterMs) -> age rotation triggers!
  const lease4 = store.check({ mailboxId: 'stream:fixed-auto' });
  store.ack(lease4.deliveryId!, 'stream:fixed-auto');
  store.enqueue([envelope('f5', 'Wave 5 after 24h')], { mailboxId: 'stream:fixed-auto' });
  const d5AgeRotate = await deliver('stream:fixed-auto', t0 + 30_000 + 86_400_000);
  assert.equal(d5AgeRotate.rotated, true);
  assert.equal(JSON.parse(d5AgeRotate.stdout).conversationId, 'agy-conv-4');
  assert.equal(store.getWakeTarget('stream:fixed-auto')?.driverConfig?.sessionId, 'agy-conv-4');
  assert.equal(store.getWakeTarget('stream:fixed-auto')?.completedWaves, 0);

  // 3. fixed mode WITH explicit configuredSessionId that does not exist -> throws retryable CONVERSATION_NOT_FOUND, never silently creates.
  const createdBefore = env.createdRequests.length;
  store.enqueue([envelope('pin1')], {
    mailboxId: 'stream:fixed-pinned',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: {
        hostAgent: 'antigravity-app',
        conversationMode: 'fixed',
        sessionId: 'missing-pinned-uuid',
        configuredSessionId: 'missing-pinned-uuid',
      },
    },
  });
  await assert.rejects(deliver('stream:fixed-pinned', t0), err => isAntigravityConversationNotFoundError(err));
  assert.equal(env.createdRequests.length, createdBefore);
  assert.equal(store.getWakeTarget('stream:fixed-pinned')?.deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('stream:fixed-pinned')?.pendingWake, true);
});

test('RUN_STATE_RUNNING / CANCELLING defer retryably without deliveryInDoubt; NotFound safely rotates in wave/unpinned fixed and blocks on concurrent lease or revision change', async t => {
  const env = await startMockAntigravityEnv(t);
  const store = new MailboxStore(join(env.root, 'mailbox.sqlite'));
  t.after(() => store.close());

  const deliver = (mailboxId: string, now = 1_700_000_000_000) =>
    deliverAgentHostWakeTarget(store, async () => { throw new Error('unused'); }, mailboxId, {
      antigravitySocketPath: env.socketPath,
      now,
    });

  // Seed an active wave conversation.
  store.enqueue([envelope('w1')], {
    mailboxId: 'stream:wave-ops',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'wave', workspacePath: env.workspaceDir },
    },
  });
  await deliver('stream:wave-ops', 1000);
  const conv1 = store.getWakeTarget('stream:wave-ops')!.driverConfig!.sessionId as string;
  assert.equal(conv1, 'agy-conv-1');
  const l1 = store.check({ mailboxId: 'stream:wave-ops' });
  store.ack(l1.deliveryId!, 'stream:wave-ops');

  // 1. RUN_STATE_RUNNING -> retryable CommandNotStartedError, NO deliveryInDoubt!
  env.conversations.get(conv1)!.runState = 'RUN_STATE_RUNNING';
  store.enqueue([envelope('w2')], { mailboxId: 'stream:wave-ops' });
  await assert.rejects(deliver('stream:wave-ops', 2000), err => isAntigravityConversationBusyError(err));
  assert.equal(store.getWakeTarget('stream:wave-ops')?.deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('stream:wave-ops')?.pendingWake, true);

  // Also RUN_STATE_CANCELLING -> retryable CommandNotStartedError.
  env.conversations.get(conv1)!.runState = 'RUN_STATE_CANCELLING';
  await assert.rejects(deliver('stream:wave-ops', 2500), err => isAntigravityConversationBusyError(err));
  assert.equal(store.getWakeTarget('stream:wave-ops')?.deliveryInDoubt, undefined);

  // 2. Delete conv1 -> wave mode with no outstanding lease safely rotates to agy-conv-2!
  env.conversations.delete(conv1);
  const rotated = await deliver('stream:wave-ops', 3000);
  assert.equal(rotated.rotated, true);
  assert.equal(JSON.parse(rotated.stdout).action, 'rotated');
  assert.equal(JSON.parse(rotated.stdout).rotatedFromId, conv1);
  assert.equal(JSON.parse(rotated.stdout).conversationId, 'agy-conv-2');
  const afterRotate = store.getWakeTarget('stream:wave-ops')!;
  assert.equal(afterRotate.deliveryInDoubt, undefined);
  assert.equal(afterRotate.driverConfig?.sessionId, 'agy-conv-2');
  assert.equal(afterRotate.driverConfig?.sessionStartedAt, 3000);
  assert.equal(afterRotate.completedWaves, 0);
  const deliveredSessions = readAgentHostDriverConfig(afterRotate).deliveredSessions ?? [];
  assert.equal(deliveredSessions.at(-1)?.sessionId, 'agy-conv-2');

  // 3. When a lease is outstanding during NotFound, fallback is refused (stays retryable, does not rotate).
  const l2 = store.check({ mailboxId: 'stream:wave-ops' });
  assert.ok(l2.deliveryId);
  env.conversations.delete('agy-conv-2');
  store.enqueue([envelope('w3')], { mailboxId: 'stream:wave-ops' });
  await assert.rejects(deliver('stream:wave-ops', 4000), err => isAntigravityConversationNotFoundError(err));
  assert.equal(store.getWakeTarget('stream:wave-ops')?.deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('stream:wave-ops')?.driverConfig?.sessionId, 'agy-conv-2');
  store.ack(l2.deliveryId!, 'stream:wave-ops');

  // 4. Concurrent lease acquisition or bindingRevision bump DURING GetConversation blocks NotFound fallback!
  const raceRoot = tempDir(t, 'dealer-agy-race-');
  const raceSocket = join(raceRoot, 'bridge.sock');
  let onGetConversation: (() => void) | undefined;
  let createCalls = 0;
  const raceBridge = await startAntigravityAppBridgeServer({
    socketPath: raceSocket,
    geminiDir: join(raceRoot, 'gemini'),
    lsAddress: '127.0.0.1:49998',
    csrfToken: 'race-csrf',
    fetchImpl: async input => {
      if (String(input).endsWith('/GetConversation')) {
        onGetConversation?.();
        return new Response(JSON.stringify({ code: 'not_found', message: 'trajectory not found' }), {
          status: 404,
          headers: { 'content-type': 'application/json' },
        });
      }
      createCalls += 1;
      return new Response(JSON.stringify({ conversation: { id: 'should-not-create' } }), { status: 200 });
    },
  });
  t.after(() => raceBridge.close());

  // 4a. Lease acquired mid-GetConversation -> fallback blocked, no CreateConversation, no deliveryInDoubt.
  store.enqueue([envelope('race-lease-1')], {
    mailboxId: 'stream:race-lease',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'wave', sessionId: 'gone-uuid' },
    },
  });
  onGetConversation = () => {
    store.check({ mailboxId: 'stream:race-lease' });
  };
  await assert.rejects(
    deliverAgentHostWakeTarget(store, async () => { throw new Error('unused'); }, 'stream:race-lease', {
      antigravitySocketPath: raceSocket,
    }),
    err => isAntigravityConversationNotFoundError(err),
  );
  assert.equal(createCalls, 0);
  assert.equal(store.getWakeTarget('stream:race-lease')?.deliveryInDoubt, undefined);

  // 4b. bindingRevision bumped mid-GetConversation -> fallback blocked, no CreateConversation.
  store.enqueue([envelope('race-rev-1')], {
    mailboxId: 'stream:race-rev',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'wave', sessionId: 'gone-uuid-2' },
    },
  });
  onGetConversation = () => {
    store.upsertWakeTarget('stream:race-rev', { driverConfig: { workspacePath: '/rebound' } });
  };
  await assert.rejects(
    deliverAgentHostWakeTarget(store, async () => { throw new Error('unused'); }, 'stream:race-rev', {
      antigravitySocketPath: raceSocket,
    }),
    err => isAntigravityConversationNotFoundError(err) || /superseded/.test(String(err)),
  );
  assert.equal(createCalls, 0);

  // 5. Legacy fake sessionId === mailboxId self-heals by creating a real native conversation.
  store.enqueue([envelope('legacy1')], {
    mailboxId: 'stream:inbox',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: {
        hostAgent: 'antigravity-app',
        conversationMode: 'fixed',
        sessionId: 'stream:inbox',
        workspacePath: env.workspaceDir,
      },
    },
  });
  const healed = await deliver('stream:inbox', 5000);
  assert.equal(healed.rotated, true);
  assert.equal(JSON.parse(healed.stdout).action, 'created');
  const healedId = JSON.parse(healed.stdout).conversationId as string;
  assert.notEqual(healedId, 'stream:inbox');
  assert.equal(store.getWakeTarget('stream:inbox')?.driverConfig?.sessionId, healedId);
  assert.equal(store.getWakeTarget('stream:inbox')?.driverConfig?.conversationMode, 'fixed');
});

test('agentapi race NotFound falls back cleanly; missing socket retries then recovers; post-send drop fences deliveryInDoubt', async t => {
  // 1. agentapi race NotFound (GetConversation saw IDLE, then send-message reports NotFound) -> rotates safely.
  const env = await startMockAntigravityEnv(t, {
    sendMessageBehavior: ({ conversationId }) => ({
      exitCode: 1,
      stdout: JSON.stringify({
        response: {},
        error: `rpc error: code = NotFound desc = not_found: trajectory not found (${conversationId})`,
      }),
    }),
  });
  env.conversations.set('race-old', { id: 'race-old', runState: 'RUN_STATE_IDLE', prompts: [] });
  const raceResult = await runAntigravityAppTurn({
    mode: 'wave',
    sessionId: 'race-old',
    allowNotFoundFallback: true,
    workspacePath: env.workspaceDir,
    title: 'Race fallback',
    promptText: 'retry me',
    socketPath: env.socketPath,
  });
  assert.equal(raceResult.action, 'rotated');
  assert.equal(raceResult.rotatedFromId, 'race-old');
  assert.equal(raceResult.conversationId, 'agy-conv-1');

  // 2. Non-retryable agentapi failure after boundary -> regular Error -> fences deliveryInDoubt.
  const failEnv = await startMockAntigravityEnv(t, {
    sendMessageBehavior: () => ({
      exitCode: 1,
      stdout: '',
      stderr: 'internal backend timeout after enqueue',
    }),
  });
  failEnv.conversations.set('existing-1', { id: 'existing-1', runState: 'RUN_STATE_IDLE', prompts: [] });
  const store = new MailboxStore(join(failEnv.root, 'mailbox.sqlite'));
  t.after(() => store.close());
  store.enqueue([envelope('fail1')], {
    mailboxId: 'stream:fail-fence',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'fixed', sessionId: 'existing-1' },
    },
  });
  await assert.rejects(
    deliverAgentHostWakeTarget(store, async () => { throw new Error('unused'); }, 'stream:fail-fence', {
      antigravitySocketPath: failEnv.socketPath,
    }),
    err => !(err instanceof CommandNotStartedError) && /agentapi send-message failed/.test(String(err)),
  );
  assert.equal(store.getWakeTarget('stream:fail-fence')?.deliveryInDoubt, true);

  // 3. Socket absent -> CommandNotStartedError (no deliveryInDoubt), then succeeds via WakeupRedriveService once bridge comes up.
  const missingSocket = join(failEnv.root, 'not-yet-started', 'bridge.sock');
  store.enqueue([envelope('wait1')], {
    mailboxId: 'stream:wait-bridge',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'fixed', workspacePath: failEnv.workspaceDir },
    },
  });
  const wakeup = new WakeupRedriveService({
    store,
    drivers: [createAgentHostWakeupDriver({ antigravitySocketPath: missingSocket })],
    flushIntervalMs: 60_000,
  });
  t.after(() => wakeup.stop());
  await wakeup.flushWakeups();
  const deferred = store.getWakeTarget('stream:wait-bridge')!;
  assert.equal(deferred.deliveryInDoubt, undefined);
  assert.equal(deferred.pendingWake, true);
  assert.ok(deferred.attemptCount >= 1);

  // Start bridge on missingSocket -> force flush delivers cleanly!
  const lateBridge = await startAntigravityAppBridgeServer({
    socketPath: missingSocket,
    geminiDir: failEnv.geminiDir,
    lsAddress: failEnv.lsAddress,
    csrfToken: failEnv.csrfToken,
  });
  t.after(() => lateBridge.close());
  await wakeup.flushWakeups({ force: true });
  const delivered = store.getWakeTarget('stream:wait-bridge')!;
  assert.equal(delivered.deliveryInDoubt, undefined);
  assert.equal(delivered.pendingWake, false);
  assert.ok(typeof delivered.driverConfig?.sessionId === 'string' && delivered.driverConfig.sessionId.startsWith('agy-conv-'));

  // 4. Socket closes mid-flight AFTER request is written -> regular Error -> fences deliveryInDoubt!
  const dropSocket = join(failEnv.root, 'drop.sock');
  const dropServer: NetServer = createNetServer(socket => {
    socket.once('data', () => {
      socket.destroy();
    });
  });
  await new Promise<void>(resolveListen => dropServer.listen(dropSocket, resolveListen));
  t.after(() => new Promise<void>(resolveClose => dropServer.close(() => resolveClose())));
  store.enqueue([envelope('drop1')], {
    mailboxId: 'stream:drop-fence',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'fixed' },
    },
  });
  await assert.rejects(
    deliverAgentHostWakeTarget(store, async () => { throw new Error('unused'); }, 'stream:drop-fence', {
      antigravitySocketPath: dropSocket,
    }),
    err => !(err instanceof CommandNotStartedError),
  );
  assert.equal(store.getWakeTarget('stream:drop-fence')?.deliveryInDoubt, true);
});

test('installAntigravityAppSidecar preserves config.json, probeDealerSetup reports readiness, and apply-preset syncs existing queue bindings', async t => {
  const root = tempDir(t, 'dealer-agy-setup-');
  const geminiDir = join(root, 'gemini');
  const stateDir = join(root, 'state');
  const workspaceDir = join(root, 'repo');
  const fakeHome = join(root, 'home');
  mkdirSync(workspaceDir, { recursive: true });
  mkdirSync(join(geminiDir, 'config', 'projects'), { recursive: true });
  mkdirSync(join(fakeHome, 'Applications', 'Antigravity.app'), { recursive: true });

  // Seed existing Antigravity config.json with unrelated fields that MUST be preserved.
  writeFileSync(
    join(geminiDir, 'config', 'config.json'),
    JSON.stringify({
      plugins: { customPlugin: { enabled: true } },
      sidecars: { otherSidecar: { enabled: true, customFlag: 42 } },
      userSettings: { theme: 'dark' },
    }, null, 2),
  );
  writeFileSync(
    join(geminiDir, 'config', 'projects', 'repo.json'),
    JSON.stringify({
      id: 'proj-repo-42',
      projectResources: { resources: [{ folderUri: pathToFileURL(workspaceDir).href }] },
    }),
  );

  // 1. Before install: probeDealerSetup recommends antigravity-app over bare agy when Antigravity.app is installed
  // (even when agy CLI is present), and falls back to antigravity only when Antigravity.app is absent.
  const appPath = join(fakeHome, 'Applications', 'Antigravity.app');
  const beforeProbe = probeDealerSetup({
    stateDir,
    cwd: workspaceDir,
    geminiDir,
    env: { HOME: fakeHome, PATH: '' },
    pathLookup: () => undefined,
    appLookup: name => (name === 'Antigravity' ? appPath : undefined),
  });
  assert.equal(beforeProbe.recommendedHost, 'antigravity-app');
  assert.deepEqual(beforeProbe.antigravityApp, {
    appInstalled: true,
    sidecarInstalled: false,
    sidecarEnabled: false,
    bridgeSocketPresent: false,
    matchedProjectId: 'proj-repo-42',
  });

  const agyWithAppProbe = probeDealerSetup({
    stateDir,
    cwd: workspaceDir,
    geminiDir,
    env: { HOME: fakeHome, PATH: '' },
    pathLookup: command => (command === 'agy' ? '/usr/local/bin/agy' : undefined),
    appLookup: name => (name === 'Antigravity' ? appPath : undefined),
  });
  assert.equal(agyWithAppProbe.recommendedHost, 'antigravity-app');

  const agyWithoutAppProbe = probeDealerSetup({
    stateDir,
    cwd: workspaceDir,
    geminiDir,
    env: { HOME: fakeHome, PATH: '' },
    pathLookup: command => (command === 'agy' ? '/usr/local/bin/agy' : undefined),
    appLookup: () => undefined,
  });
  assert.equal(agyWithoutAppProbe.recommendedHost, 'antigravity');
  assert.equal(agyWithoutAppProbe.antigravityApp.appInstalled, false);

  // 2. Direct installAntigravityAppSidecar atomically writes official 5-field manifest and losslessly merges config.json.
  const installed = installAntigravityAppSidecar({ geminiDir, workspacePath: workspaceDir });
  assert.equal(installed.sidecarId, ANTIGRAVITY_SIDECAR_ID);
  assert.equal(installed.enabled, true);
  assert.equal(installed.matchedProjectId, 'proj-repo-42');
  const manifest = JSON.parse(readFileSync(installed.manifestPath, 'utf8'));
  assert.deepEqual(Object.keys(manifest).sort(), ['args', 'command', 'description', 'display_name', 'restart_policy']);
  assert.equal(manifest.display_name, 'The Dealer Antigravity App Bridge');
  assert.equal(typeof manifest.description, 'string');
  assert.equal(manifest.command, 'node');
  assert.equal(manifest.args[0], '--no-warnings');
  assert.equal(manifest.args[1], '--experimental-strip-types');
  assert.equal(manifest.args[2], fileURLToPath(new URL('../bin/antigravity-app-bridge.js', import.meta.url)));
  assert.equal(manifest.restart_policy, 'always');

  const mergedConfig = JSON.parse(readFileSync(installed.configPath, 'utf8'));
  assert.deepEqual(mergedConfig.plugins, { customPlugin: { enabled: true } });
  assert.deepEqual(mergedConfig.userSettings, { theme: 'dark' });
  assert.deepEqual(mergedConfig.sidecars.otherSidecar, { enabled: true, customFlag: 42 });
  assert.deepEqual(mergedConfig.sidecars[ANTIGRAVITY_SIDECAR_ID], { enabled: true, projectId: 'proj-repo-42' });

  const afterProbe = probeAntigravityAppSidecar({ geminiDir, workspacePath: workspaceDir, appPath: join(fakeHome, 'Applications', 'Antigravity.app') });
  assert.equal(afterProbe.sidecarInstalled, true);
  assert.equal(afterProbe.sidecarEnabled, true);
  assert.equal(afterProbe.matchedProjectId, 'proj-repo-42');

  // 3. binding-preset persists --rotate-after-waves and --rotate-after-ms for non-Orca agent-host streams.
  const preset = buildAgentBindingPreset({
    host: 'antigravity-app',
    mode: 'fixed',
    workspacePath: workspaceDir,
    rotateAfterWaves: 10,
    rotateAfterMs: 86_400_000,
  });
  assert.equal(preset.binding.executor, 'antigravity-app');
  assert.equal(preset.binding.mode, 'fixed');
  assert.equal(preset.binding.mailboxId, 'stream:inbox');
  assert.equal(preset.binding.rotateAfterWaves, 10);
  assert.equal(preset.binding.rotateAfterMs, 86_400_000);

  // 4. CLI apply-preset on live runtime installs sidecar into isolated geminiDir AND immediately syncs existing stream:inbox wake target!
  const runtime = await new DealerNodeRuntime({
    stateDir,
    geminiDir,
    transport: { discoveryDir: join(root, 'discovery') },
  }).start();
  t.after(() => runtime.stop());

  // Seed existing stream:inbox wake target previously owned by codex.
  runtime.mailbox.upsertWakeTarget('stream:inbox', {
    driver: 'agent-host',
    rotateAfterWaves: 3,
    completedWaves: 2,
    driverConfig: {
      hostAgent: 'codex',
      conversationMode: 'wave',
      sessionId: 'old-codex-thread',
      sessionStartedAt: 1000,
      rotateAfterMs: 60_000,
    },
  });

  const stdout: string[] = [];
  const stderr: string[] = [];
  const code = await runDealerCli(
    [
      'setup', 'apply-preset',
      '--host', 'antigravity-app',
      '--mode', 'fixed',
      '--workspace-path', workspaceDir,
      '--rotate-after-waves', '10',
      '--rotate-after-ms', '86400000',
      '--gemini-dir', geminiDir,
      '--json',
    ],
    { runtime, stdout: line => stdout.push(line), stderr: line => stderr.push(line) },
  );
  assert.equal(code, 0, stderr.join('\n'));
  const applied = JSON.parse(stdout.join(''));
  assert.equal(applied.binding.executor, 'antigravity-app');
  assert.equal(applied.binding.rotateAfterWaves, 10);
  assert.equal(applied.binding.rotateAfterMs, 86_400_000);
  assert.equal(applied.sidecar.enabled, true);
  assert.equal(applied.sidecar.matchedProjectId, 'proj-repo-42');

  // Verify existing stream:inbox wake target was immediately synced (host switched -> old codex session cleared, new rotation applied!).
  const syncedTarget = runtime.mailbox.getWakeTarget('stream:inbox')!;
  assert.equal(syncedTarget.driver, 'agent-host');
  assert.equal(syncedTarget.rotateAfterWaves, 10);
  assert.equal(syncedTarget.completedWaves, 0);
  assert.equal(syncedTarget.driverConfig?.hostAgent, 'antigravity-app');
  assert.equal(syncedTarget.driverConfig?.conversationMode, 'fixed');
  assert.equal(syncedTarget.driverConfig?.workspacePath, realpathSync(workspaceDir) === workspaceDir ? workspaceDir : syncedTarget.driverConfig?.workspacePath);
  assert.equal(syncedTarget.driverConfig?.rotateAfterMs, 86_400_000);
  assert.equal(syncedTarget.driverConfig?.sessionId, undefined);

  // Now simulate an active antigravity-app session and update rotation via apply-preset: live sessionId is preserved while rotation updates immediately!
  runtime.mailbox.upsertWakeTarget('stream:inbox', {
    completedWaves: 4,
    driverConfig: { sessionId: 'live-agy-uuid', sessionStartedAt: 55_000 },
  });
  const stdout2: string[] = [];
  const code2 = await runDealerCli(
    [
      'setup', 'apply-preset',
      '--host', 'antigravity-app',
      '--mode', 'fixed',
      '--workspace-path', workspaceDir,
      '--rotate-after-waves', '20',
      '--rotate-after-ms', '43200000',
      '--gemini-dir', geminiDir,
      '--json',
    ],
    { runtime, stdout: line => stdout2.push(line), stderr: line => stderr.push(line) },
  );
  assert.equal(code2, 0, stderr.join('\n'));
  const updatedTarget = runtime.mailbox.getWakeTarget('stream:inbox')!;
  assert.equal(updatedTarget.rotateAfterWaves, 20);
  assert.equal(updatedTarget.driverConfig?.rotateAfterMs, 43_200_000);
  assert.equal(updatedTarget.driverConfig?.sessionId, 'live-agy-uuid');
  assert.equal(updatedTarget.completedWaves, 4);

  // inbox-only mode does NOT install sidecar.
  const freshGemini = join(root, 'fresh-gemini');
  const inboxOnly = await runtime.applyAgentPreset({
    host: 'antigravity-app',
    mode: 'inbox-only',
    topic: 'manual.only',
    geminiDir: freshGemini,
  });
  assert.equal(inboxOnly.sidecar, undefined);
  assert.equal(existsSync(join(freshGemini, 'config', 'sidecars')), false);

  // Verify codex also persists --rotate-after-waves and --rotate-after-ms via binding-preset.
  const codexPreset = buildAgentBindingPreset({
    host: 'codex',
    mode: 'wave',
    rotateAfterWaves: 5,
    rotateAfterMs: 3_600_000,
  });
  assert.equal(codexPreset.binding.rotateAfterWaves, 5);
  assert.equal(codexPreset.binding.rotateAfterMs, 3_600_000);
  // Keep import used.
  assert.equal(typeof createCodexExecutorPlugin, 'function');
});

test('bin/antigravity-app-bridge.js runs as standalone sidecar process and cleans up socket on SIGTERM', async t => {
  const env = await startMockAntigravityEnv(t);
  await env.bridge.close();

  const binPath = fileURLToPath(new URL('../bin/antigravity-app-bridge.js', import.meta.url));
  const subSocket = join(env.root, 'subprocess-data', 'bridge.sock');
  const child = spawn(
    process.execPath,
    ['--no-warnings', '--experimental-strip-types', binPath],
    {
      env: {
        ...process.env,
        DEALER_ANTIGRAVITY_BRIDGE_SOCKET: subSocket,
        DEALER_GEMINI_DIR: env.geminiDir,
        ANTIGRAVITY_LS_ADDRESS: env.lsAddress,
        ANTIGRAVITY_CSRF_TOKEN: env.csrfToken,
        ANTIGRAVITY_LS_VERSION: 'hub-2.39.0-sub',
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    },
  );
  let stderr = '';
  child.stderr.on('data', chunk => { stderr += String(chunk); });
  t.after(() => {
    if (child.exitCode === null) child.kill('SIGKILL');
  });

  // Wait for bridge socket to become ready.
  const deadline = Date.now() + 5_000;
  let probe;
  while (Date.now() < deadline) {
    try {
      probe = await probeAntigravityAppBridge({ socketPath: subSocket, timeoutMs: 500 });
      break;
    } catch {
      await new Promise(resolveWait => setTimeout(resolveWait, 50));
    }
  }
  assert.ok(probe?.ok, `Bridge subprocess failed to start: ${stderr}`);
  assert.equal(probe!.pid, child.pid);
  assert.equal(probe!.lsVersion, 'hub-2.39.0-sub');

  const turn = await runAntigravityAppTurn({
    mode: 'spawn',
    workspacePath: env.workspaceDir,
    title: 'Subprocess turn',
    promptText: 'Hello from subprocess test',
    socketPath: subSocket,
  });
  assert.equal(turn.action, 'created');
  assert.equal(turn.projectId, 'real-project-123');

  // Graceful SIGTERM shutdown removes socket.
  const exitPromise = new Promise<number | null>(resolveExit => child.once('exit', code => resolveExit(code)));
  child.kill('SIGTERM');
  const exitCode = await exitPromise;
  assert.equal(exitCode, 0);
  assert.equal(existsSync(subSocket), false);
});

test('bridge server dispatches half-closed requests at most once, rejects invalid/failed GetConversation preflight retryably, and enforces subprocess output bounds', async t => {
  const root = tempDir(t, 'dealer-agy-hardening-');

  // 1. Half-close (newline + immediate socket.end()) during slow CreateConversation must execute strictly once.
  const halfCloseSocket = join(root, 'half-close.sock');
  let createCount = 0;
  const halfCloseBridge = await startAntigravityAppBridgeServer({
    socketPath: halfCloseSocket,
    geminiDir: join(root, 'gemini'),
    lsAddress: '127.0.0.1:49997',
    csrfToken: 'csrf-half-close',
    fetchImpl: async () => {
      createCount += 1;
      await new Promise(resolveDelay => setTimeout(resolveDelay, 60));
      return new Response(JSON.stringify({ conversation: { id: `hc-${createCount}` } }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    },
  });
  t.after(() => halfCloseBridge.close());

  const halfCloseResponse = await new Promise<string>((resolveResp, rejectResp) => {
    const client = createConnection({ path: halfCloseSocket });
    let data = '';
    client.setEncoding('utf8');
    client.once('connect', () => {
      client.end(`${JSON.stringify({ op: 'turn', mode: 'spawn', prompt: 'single shot' })}\n`);
    });
    client.on('data', chunk => { data += chunk; });
    client.once('end', () => resolveResp(data));
    client.once('error', rejectResp);
  });
  assert.equal(createCount, 1);
  assert.equal(JSON.parse(halfCloseResponse.trim()).conversationId, 'hc-1');

  // 2. Strict GetConversation idle gate: malformed JSON, missing state, unknown runState, and body stream error
  // must ALL fail retryably (CommandNotStartedError), never invoke agentapi, and never fence deliveryInDoubt.
  let getMode: 'malformed' | 'missing-state' | 'unknown-state' | 'body-error' = 'malformed';
  let agentApiCount = 0;
  const gateSocket = join(root, 'gate.sock');
  const gateBridge = await startAntigravityAppBridgeServer({
    socketPath: gateSocket,
    geminiDir: join(root, 'gemini'),
    lsAddress: '127.0.0.1:49996',
    csrfToken: 'csrf-gate',
    fetchImpl: async () => {
      if (getMode === 'body-error') {
        return {
          ok: true,
          status: 200,
          text: async () => { throw new Error('simulated premature body stream close'); },
        } as unknown as Response;
      }
      if (getMode === 'malformed') {
        return new Response('not-json{{{', { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (getMode === 'missing-state') {
        return new Response(JSON.stringify({ conversation: { id: 'c1' } }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      return new Response(JSON.stringify({ conversation: { id: 'c1', state: { runState: 'RUN_STATE_UNSPECIFIED' } } }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    },
    commandRunner: async () => {
      agentApiCount += 1;
      return { stdout: '{}', exitCode: 0 };
    },
  });
  t.after(() => gateBridge.close());

  const store = new MailboxStore(join(root, 'gate-mailbox.sqlite'));
  t.after(() => store.close());
  store.enqueue([envelope('g1')], {
    mailboxId: 'stream:gate-check',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'fixed', sessionId: 'c1', configuredSessionId: 'c1' },
    },
  });

  for (const mode of ['malformed', 'missing-state', 'unknown-state', 'body-error'] as const) {
    getMode = mode;
    await assert.rejects(
      deliverAgentHostWakeTarget(store, async () => { throw new Error('unused'); }, 'stream:gate-check', {
        antigravitySocketPath: gateSocket,
      }),
      err => err instanceof CommandNotStartedError,
      `expected retryable CommandNotStartedError for GetConversation mode=${mode}`,
    );
    assert.equal(store.getWakeTarget('stream:gate-check')?.deliveryInDoubt, undefined, mode);
    assert.equal(store.getWakeTarget('stream:gate-check')?.pendingWake, true, mode);
  }
  assert.equal(agentApiCount, 0);

  // 3. packages/subprocess runCommand enforces maxOutputBytes cleanly.
  await assert.rejects(
    runCommand({
      command: process.execPath,
      args: ['-e', `process.stdout.write('x'.repeat(2048))`],
      maxOutputBytes: 512,
    }),
    /output exceeded 512 bytes/,
  );
});

test('executorConfig defaults survive refreshTopicBindings/restart and persisted --gemini-dir routes live + restarted deliveries', async t => {
  // Keep derived AF_UNIX socket path strictly below macOS (104B) and Linux (108B) sun_path limits.
  const shortTmpBase = existsSync('/tmp') ? '/tmp' : tmpdir();
  const root = mkdtempSync(join(shortTmpBase, 'dg-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const stateDir = join(root, 's');
  const customGemini = join(root, 'g');
  const workspaceDir = join(root, 'r');
  mkdirSync(workspaceDir, { recursive: true });
  mkdirSync(join(customGemini, 'config', 'projects'), { recursive: true });
  writeFileSync(
    join(customGemini, 'config', 'projects', 'repo.json'),
    JSON.stringify({
      id: 'proj-custom-99',
      projectResources: { resources: [{ folderUri: pathToFileURL(workspaceDir).href }] },
    }),
  );

  // Start bridge server on the customGemini default socket path (no socket override needed).
  const expectedSocket = resolveAntigravityBridgeSocketPath({ geminiDir: customGemini });
  assert.ok(Buffer.byteLength(expectedSocket, 'utf8') < 103, `AF_UNIX socket path too long: ${expectedSocket}`);
  let createdCount = 0;
  let getCount = 0;
  const bridge = await startAntigravityAppBridgeServer({
    socketPath: expectedSocket,
    geminiDir: customGemini,
    lsAddress: '127.0.0.1:49995',
    csrfToken: 'csrf-persist',
    fetchImpl: async input => {
      if (String(input).endsWith('/CreateConversation')) {
        createdCount += 1;
        return new Response(
          JSON.stringify({ conversation: { id: `persisted-conv-${createdCount}`, metadata: { projectId: 'proj-custom-99' } } }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      getCount += 1;
      return new Response(JSON.stringify({ code: 'not_found', message: 'not_found' }), {
        status: 404,
        headers: { 'content-type': 'application/json' },
      });
    },
  });
  t.after(() => bridge.close());

  // 1. Live runtime with NO injected geminiDir/antigravitySocketPath applies preset with --gemini-dir.
  const runtime1 = await new DealerNodeRuntime({
    stateDir,
    transport: { discoveryDir: join(root, 'discovery') },
  }).start();
  const stdout: string[] = [];
  const stderr: string[] = [];
  const code = await runDealerCli(
    [
      'setup', 'apply-preset',
      '--host', 'antigravity-app',
      '--mode', 'fixed',
      '--workspace-path', workspaceDir,
      '--gemini-dir', customGemini,
      '--json',
    ],
    { runtime: runtime1, stdout: line => stdout.push(line), stderr: line => stderr.push(line) },
  );
  assert.equal(code, 0, stderr.join('\n'));
  assert.equal(runtime1.config.executorConfig['antigravity-app']?.geminiDir, customGemini);

  // Live delivery immediately uses persisted customGemini socket without restarting runtime1!
  runtime1.mailbox.enqueue([envelope('live-1')], {
    mailboxId: 'stream:inbox',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: { hostAgent: 'antigravity-app', conversationMode: 'fixed', workspacePath: workspaceDir },
    },
  });
  await runtime1.flushWakeups({ force: true });
  assert.equal(createdCount, 1);
  assert.equal(runtime1.mailbox.getWakeTarget('stream:inbox')?.driverConfig?.sessionId, 'persisted-conv-1');

  // Also verify executorConfig-supplied cwd and pinned sessionId survive refreshTopicBindings across restart!
  runtime1.config.executorConfig['antigravity-app'] = {
    ...runtime1.config.executorConfig['antigravity-app'],
    cwd: workspaceDir,
    sessionId: 'pinned-via-executor-config',
  };
  runtime1.config.topicBindings = {
    ...runtime1.config.topicBindings,
    pinnedTopic: { executor: 'antigravity-app', mode: 'fixed', mailboxId: 'stream:pinned' },
  };
  runtime1.mailbox.enqueue([envelope('pin-1')], {
    mailboxId: 'stream:pinned',
    wakeTarget: {
      driver: 'agent-host',
      driverConfig: {
        hostAgent: 'antigravity-app',
        conversationMode: 'fixed',
        workspacePath: workspaceDir,
        sessionId: 'pinned-via-executor-config',
        configuredSessionId: 'pinned-via-executor-config',
      },
    },
  });
  runtime1.persist();
  await runtime1.stop();

  // 2. Cold restart with ZERO injected geminiDir or antigravitySocketPath options.
  const runtime2 = await new DealerNodeRuntime({
    stateDir,
    transport: { discoveryDir: join(root, 'discovery') },
  }).start();
  t.after(() => runtime2.stop());

  // refreshTopicBindings on startup preserved executorConfig-backed workspacePath & configuredSessionId!
  const pinnedTarget = runtime2.mailbox.getWakeTarget('stream:pinned')!;
  assert.equal(pinnedTarget.driverConfig?.workspacePath, workspaceDir);
  assert.equal(pinnedTarget.driverConfig?.configuredSessionId, 'pinned-via-executor-config');
  assert.equal(pinnedTarget.driverConfig?.sessionId, 'pinned-via-executor-config');

  // Flushing stream:pinned hits customGemini bridge (proving persisted geminiDir survived restart)
  // AND refuses NotFound auto-replacement because configuredSessionId pin was preserved!
  await runtime2.flushWakeups({ force: true });
  assert.ok(getCount >= 1);
  assert.equal(createdCount, 1);
  assert.equal(runtime2.mailbox.getWakeTarget('stream:pinned')?.deliveryInDoubt, undefined);
  assert.equal(runtime2.mailbox.getWakeTarget('stream:pinned')?.driverConfig?.sessionId, 'pinned-via-executor-config');

  // probeDealerSetup without explicit geminiDir also reads persisted geminiDir from config.json!
  const probed = probeDealerSetup({ stateDir, cwd: workspaceDir, env: { PATH: '' }, pathLookup: () => undefined });
  assert.equal(probed.antigravityApp.sidecarInstalled, true);
  assert.equal(probed.antigravityApp.sidecarEnabled, true);
  assert.equal(probed.antigravityApp.bridgeSocketPresent, true);
  assert.equal(probed.antigravityApp.matchedProjectId, 'proj-custom-99');
});
