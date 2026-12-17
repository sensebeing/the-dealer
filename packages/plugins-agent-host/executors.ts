import { randomUUID } from 'node:crypto';
import type { ExecutorPlugin, MessageEnvelope } from '../core-types/index.ts';
import { normalizeConversationModeInput } from '../core-types/index.ts';
import {
  buildAgentHostInvocation,
  resolveAgentSessionId,
  usesAgentHostInvocation,
  normalizeAgentHost,
  trustAntigravityWorkspace,
  parseAgentHost,
  defaultAgentCommandArgs,
} from './hosts.ts';
import type { SupportedAgentHost, AgentConversationMode, ActiveConversationMode } from './hosts.ts';
import { canInheritThreadMailbox, groupThreadBatch, hasExplicitExecutor, resolveBoundMailboxId, resolveMailboxId, resolveSessionOrThreadMailbox, resolveSpawnMailboxId, resolveTopicAddress } from '../mailbox/index.ts';
import type { MailboxStore, MailboxTopicBinding, WakeTargetState, WakeupRedriveService } from '../mailbox/index.ts';
import { checkedCommand, singleLine, runCommand } from '../subprocess/index.ts';
import type { CommandRequest, CommandRunner, StdioProcessSpawner } from '../subprocess/index.ts';
import { runCodexAppServerTurn } from './codex-app-server.ts';
import { runAntigravityAppTurn } from './antigravity-app.ts';
import {
  prepareInboxDeliveries,
  executeDeliveryGroups,
  serializeThreadDeliveries,
  createRawCommandExecutorPlugin,
  renderWave,
  beforeExternalEffect,
  prepareExternalEffect,
  rethrowBeforeCommandStart,
} from '../plugins-executor/index.ts';
import {
  buildAgentHostConversationTitle,
  deliverAgentHostWakeTarget,
  readAgentHostDriverConfig,
  serializeAgentHostDriverConfig,
} from './wakeup.ts';

export interface AgentHostTopicBinding extends MailboxTopicBinding {
  executor?: string;
  agent?: SupportedAgentHost;
  workspacePath?: string;
  repoRoot?: string;
  interactiveCommand?: string;
  agentProfile?: string;
  targetBot?: string;
  sessionId?: string;
  wakeupPrefix?: string;
  coalesceMs?: number;
  rotateAfterWaves?: number;
  rotateAfterMs?: number;
}

export interface AgentOptions {
  wakeup?: WakeupRedriveService;
  store?: MailboxStore;
  resolveTopicBinding?: (kind: string, streamKey?: string) => AgentHostTopicBinding | undefined;
  agent?: SupportedAgentHost;
  mode?: AgentConversationMode;
  conversationMode?: AgentConversationMode;
  agentProfile?: string;
  targetBot?: string;
  sessionId?: string;
  rotateAfterMs?: number;
  command?: string;
  args?: readonly string[];
  cwd?: string;
  commandRunner?: CommandRunner;
  stdioSpawner?: StdioProcessSpawner;
  antigravitySocketPath?: string | (() => string | undefined);
  antigravityBridgeTimeoutMs?: number;
  geminiDir?: string | (() => string | undefined);
}

export function createAgentPtyExecutorPlugin(options: AgentOptions = {}): ExecutorPlugin {
  return createAgentExecutorPlugin('agent-pty', options);
}

export function createCodexExecutorPlugin(options: Omit<AgentOptions, 'agent'> = {}): ExecutorPlugin {
  return createNamedHostExecutorPlugin('codex', 'codex', options);
}

export function createClaudeCodeExecutorPlugin(options: Omit<AgentOptions, 'agent'> = {}): ExecutorPlugin {
  return createNamedHostExecutorPlugin('claude-code', 'claude-code', options);
}

export function createAntigravityExecutorPlugin(
  options: Omit<AgentOptions, 'agent'> & { agySettingsPath?: string } = {},
): ExecutorPlugin {
  return createNamedHostExecutorPlugin('antigravity', 'antigravity', options);
}

export function createCodexCliExecutorPlugin(options: Omit<AgentOptions, 'agent'> = {}): ExecutorPlugin {
  return createNamedHostExecutorPlugin('codex-cli', 'codex-cli', options);
}
export function createClaudeAppExecutorPlugin(options: Omit<AgentOptions, 'agent'> = {}): ExecutorPlugin {
  return createNamedHostExecutorPlugin('claude-app', 'claude-app', options);
}
export function createChatgptAppExecutorPlugin(options: Omit<AgentOptions, 'agent'> = {}): ExecutorPlugin {
  return createNamedHostExecutorPlugin('chatgpt-app', 'chatgpt-app', options);
}
export function createAntigravityCliExecutorPlugin(
  options: Omit<AgentOptions, 'agent'> = {},
): ExecutorPlugin {
  return createNamedHostExecutorPlugin('antigravity-cli', 'antigravity-cli', options);
}
export function createAntigravityAppExecutorPlugin(
  options: Omit<AgentOptions, 'agent'> = {},
): ExecutorPlugin {
  return createNamedHostExecutorPlugin('antigravity-app', 'antigravity-app', options);
}

export function createNamedHostExecutorPlugin(
  name: string,
  host: SupportedAgentHost,
  options: AgentOptions,
): ExecutorPlugin {
  return createAgentExecutorPlugin(
    name,
    options,
    host,
    (options as AgentOptions & { agySettingsPath?: string }).agySettingsPath,
  );
}

type HostDelivery = {
  type: 'host';
  host: SupportedAgentHost;
  mode: ActiveConversationMode;
  mailboxId: string;
  promptText: string;
  sessionId?: string;
  agentProfile?: string;
  command?: string;
  cwd?: string;
  request: CommandRequest;
  buildWakeTargetPatch: (lockedCurrent: WakeTargetState | undefined) => Partial<WakeTargetState>;
  trustWorkspace?: string;
};

function buildAgentHostWakeTargetPatch(
  lockedCurrent: WakeTargetState | undefined,
  desired: {
    hostAgent: SupportedAgentHost;
    conversationMode: ActiveConversationMode;
    configuredSessionId?: string;
    workspacePath?: string;
    interactiveCommand?: string;
    agentProfile?: string;
    targetBot?: string;
    rotateAfterMs?: number;
    wakeupPrefix?: string;
    coalesceMs?: number;
    rotateAfterWaves?: number;
  },
): Partial<WakeTargetState> {
  const existingDriverConfig = lockedCurrent?.driver === 'agent-host'
    ? readAgentHostDriverConfig(lockedCurrent)
    : undefined;
  const prevCanonicalHost = existingDriverConfig?.hostAgent
    ? normalizeAgentHost(existingDriverConfig.hostAgent)
    : undefined;
  const nextCanonicalHost = normalizeAgentHost(desired.hostAgent);
  const hostChanged = prevCanonicalHost !== undefined && prevCanonicalHost !== nextCanonicalHost;
  const prevConfigured = hostChanged ? undefined : existingDriverConfig?.configuredSessionId;
  const prevLive = hostChanged ? undefined : existingDriverConfig?.sessionId;
  const { configuredSessionId } = desired;
  const isSameConfigured = configuredSessionId !== undefined && prevConfigured === configuredSessionId;
  const isLegacyMatch =
    configuredSessionId !== undefined && prevConfigured === undefined && prevLive === configuredSessionId;
  const shouldSeedSession =
    configuredSessionId !== undefined && (!isSameConfigured || !prevLive) && !isLegacyMatch;
  const sessionRebound = hostChanged || (shouldSeedSession && Boolean(prevLive));
  const driverConfig: Record<string, unknown> = serializeAgentHostDriverConfig({
    hostAgent: desired.hostAgent,
    conversationMode: desired.conversationMode,
    ...(shouldSeedSession ? { sessionId: configuredSessionId } : {}),
    ...(configuredSessionId !== undefined ? { configuredSessionId } : {}),
    ...(desired.workspacePath ? { workspacePath: desired.workspacePath } : {}),
    ...(desired.interactiveCommand ? { interactiveCommand: desired.interactiveCommand } : {}),
    ...(desired.agentProfile ? { agentProfile: desired.agentProfile } : {}),
    ...(desired.targetBot ? { targetBot: desired.targetBot } : {}),
    ...(desired.rotateAfterMs !== undefined ? { rotateAfterMs: desired.rotateAfterMs } : {}),
  });
  if (hostChanged) {
    if (configuredSessionId === undefined) {
      driverConfig.sessionId = undefined;
    }
    driverConfig.deliveredSessions = undefined;
  }
  if (sessionRebound) {
    driverConfig.sessionStartedAt = undefined;
  }
  if (configuredSessionId === undefined && existingDriverConfig?.configuredSessionId !== undefined) {
    driverConfig.configuredSessionId = undefined;
  }
  return {
    driver: 'agent-host',
    driverConfig,
    ...(sessionRebound ? { completedWaves: 0 } : {}),
    ...(desired.wakeupPrefix !== undefined ? { wakeupPrefix: desired.wakeupPrefix } : {}),
    ...(desired.coalesceMs !== undefined ? { coalesceMs: desired.coalesceMs } : {}),
    ...(desired.rotateAfterWaves !== undefined ? { rotateAfterWaves: desired.rotateAfterWaves } : {}),
  };
}

function resolveDynamicString(value: string | (() => string | undefined) | undefined): string | undefined {
  return typeof value === 'function' ? value() : value;
}

/**
 * Single authoritative effective-config resolver shared by `prepareAgentDelivery` and
 * `syncAgentHostTopicWakeTarget`, combining payload, topic binding, executorConfig defaults,
 * plugin options, and receiver projectRoot consistently across enqueue, refresh, and restart.
 */
function resolveEffectiveAgentHostConfig(input: {
  payload?: Record<string, unknown>;
  binding?: AgentHostTopicBinding;
  executorConfig?: Partial<AgentOptions>;
  options?: Partial<AgentOptions>;
  projectRoot?: string;
}) {
  const { payload, binding, executorConfig, options, projectRoot } = input;
  const workspacePath = optionalHostString(
    binding?.workspacePath ?? binding?.repoRoot ?? projectRoot ?? executorConfig?.cwd ?? options?.cwd,
    'workspacePath',
  );
  const interactiveCommand = optionalHostString(
    binding?.interactiveCommand ?? executorConfig?.command ?? options?.command,
    'interactiveCommand',
  );
  const agentProfile = optionalHostString(
    payload?.agentProfile ?? binding?.agentProfile ?? executorConfig?.agentProfile ?? options?.agentProfile,
    'agentProfile',
  );
  const targetBot = optionalHostString(
    payload?.targetBot ?? binding?.targetBot ?? executorConfig?.targetBot ?? options?.targetBot,
    'targetBot',
  );
  const explicitSessionId = optionalHostString(
    payload?.sessionId ?? binding?.sessionId ?? executorConfig?.sessionId ?? options?.sessionId,
    'sessionId',
  );
  const configuredSessionId = explicitSessionId?.trim() ? explicitSessionId : undefined;
  const rotateAfterMs = optionalPositiveInteger(
    binding?.rotateAfterMs ?? executorConfig?.rotateAfterMs ?? options?.rotateAfterMs,
    'rotateAfterMs',
  );
  const rotateAfterWaves = optionalPositiveInteger(binding?.rotateAfterWaves, 'rotateAfterWaves');
  return {
    workspacePath,
    interactiveCommand,
    agentProfile,
    targetBot,
    explicitSessionId,
    configuredSessionId,
    rotateAfterMs,
    rotateAfterWaves,
    wakeupPrefix: binding?.wakeupPrefix,
    coalesceMs: binding?.coalesceMs,
  };
}

/**
 * Sync an existing stream wake target when a named `agent-host` topic binding changes
 * (for example after `apply-preset` updates rotation thresholds, workspacePath, or switches host).
 * Uses the same effective configuration resolver as `prepareAgentDelivery` so executorConfig
 * defaults (such as `cwd` or pinned `sessionId`) are preserved across restart and binding refresh.
 */
export function syncAgentHostTopicWakeTarget(ctx: {
  kind: string;
  mailboxId: string;
  binding: AgentHostTopicBinding;
  projectRoot?: string;
  executorConfig?: Partial<AgentOptions>;
  store: MailboxStore;
  addressing?: MailboxTopicBinding;
  hostAgent?: SupportedAgentHost;
}): void {
  const { binding, mailboxId, projectRoot, executorConfig, store } = ctx;
  const effectiveMode = ctx.addressing?.mode ?? normalizeConversationModeInput(binding) ?? 'spawn';
  if (effectiveMode !== 'wave' && effectiveMode !== 'fixed') return;
  if (binding.mailboxId === undefined && binding.streamKey === undefined && effectiveMode !== 'wave') return;
  const resolvedMailboxId = resolveBoundMailboxId(
    ctx.kind,
    ctx.addressing ?? {
      ...(binding.mailboxId !== undefined ? { mailboxId: binding.mailboxId } : {}),
      ...(binding.streamKey !== undefined ? { streamKey: binding.streamKey } : {}),
      mode: effectiveMode,
    },
  );
  if (resolvedMailboxId !== mailboxId) return;
  const current = store.getWakeTarget(mailboxId);
  if (!current) return;
  const rawHost = ctx.hostAgent ?? binding.agent ?? binding.executor;
  if (!rawHost) return;
  let hostAgent: SupportedAgentHost;
  try {
    hostAgent = parseAgentHost(rawHost);
  } catch {
    return;
  }
  const effective = resolveEffectiveAgentHostConfig({ binding, executorConfig, projectRoot });
  const patch = buildAgentHostWakeTargetPatch(current, {
    hostAgent,
    conversationMode: effectiveMode,
    configuredSessionId: effective.configuredSessionId,
    workspacePath: effective.workspacePath,
    interactiveCommand: effective.interactiveCommand,
    agentProfile: effective.agentProfile,
    targetBot: effective.targetBot,
    rotateAfterMs: effective.rotateAfterMs,
    wakeupPrefix: effective.wakeupPrefix,
    coalesceMs: effective.coalesceMs,
    rotateAfterWaves: effective.rotateAfterWaves,
  });
  const driverConfig: Record<string, unknown> = { ...(patch.driverConfig ?? {}) };
  if (effective.workspacePath === undefined) driverConfig.workspacePath = undefined;
  if (effective.agentProfile === undefined) driverConfig.agentProfile = undefined;
  if (effective.rotateAfterMs === undefined) driverConfig.rotateAfterMs = undefined;
  store.upsertWakeTarget(mailboxId, {
    ...patch,
    driverConfig,
    rotateAfterWaves: effective.rotateAfterWaves,
  });
}

function prepareAgentDelivery(
  envelope: MessageEnvelope,
  promptBatch: readonly MessageEnvelope[],
  options: AgentOptions,
  config: Partial<AgentOptions>,
  store: MailboxStore | undefined,
  host: SupportedAgentHost | undefined,
): HostDelivery | { type: 'inbox'; mailboxId: string } | { type: 'raw' } {
  const payload = envelope.payload ?? {};
  const streamKey = typeof payload.streamKey === 'string' ? payload.streamKey : undefined;
  const binding = (options.resolveTopicBinding ?? config.resolveTopicBinding)?.(envelope.kind, streamKey);
  const agentInput = host ?? payload.agent ?? binding?.agent ?? config.agent ?? options.agent;
  const agent = agentInput === undefined ? undefined : parseAgentHost(agentInput);
  let rawMode: AgentConversationMode | undefined;
  try {
    rawMode = normalizeConversationModeInput(payload) ?? normalizeConversationModeInput(binding) ??
      normalizeConversationModeInput(config) ?? normalizeConversationModeInput(options) ?? (host ? 'spawn' : undefined);
  } catch {
    throw new Error('Invalid agent conversationMode');
  }
  const usesHost = usesAgentHostInvocation(agent, rawMode, Boolean(host));
  const localThread = store?.resolveLocalThread(envelope.semantic?.threadId, envelope.networkId, {
    excludeInboundMessageId: envelope.id,
  });
  const threadLocalMailbox = localThread?.localMailbox;
  const addressing: MailboxTopicBinding = {
    mailboxId: binding?.mailboxId,
    streamKey: binding?.streamKey,
    stream: binding?.stream,
    ...(binding?.fallback ? { fallback: true } : {}),
    mode: rawMode ?? 'spawn',
  };
  const boundMailboxId = resolveBoundMailboxId(resolveTopicAddress(envelope.kind, streamKey).kind, addressing, rawMode);
  if (store && !hasExplicitExecutor(envelope)) {
    const sessionMailbox = resolveSessionOrThreadMailbox(envelope, threadLocalMailbox);
    if (sessionMailbox !== undefined && (sessionMailbox !== boundMailboxId || !usesHost)) {
      return { type: 'inbox', mailboxId: sessionMailbox };
    }
  }
  if (!usesHost) return { type: 'raw' };
  if (rawMode === 'inbox-only') {
    if (store && binding?.mode === 'inbox-only') {
      return {
        type: 'inbox',
        mailboxId: resolveMailboxId(envelope, binding, threadLocalMailbox, undefined, localThread?.hasLocalThread),
      };
    }
    throw new Error('Invalid agent conversationMode');
  }
  const conversationMode: ActiveConversationMode = rawMode ?? 'spawn';
  const mailboxId = conversationMode === 'spawn'
    ? addressing.mailboxId !== undefined ? boundMailboxId : resolveSpawnMailboxId(envelope.id)
    : resolveMailboxId(envelope, addressing, threadLocalMailbox, 'inbox-only', localThread?.hasLocalThread);
  const effective = resolveEffectiveAgentHostConfig({
    payload,
    binding,
    executorConfig: config,
    options,
  });
  const cwd = effective.workspacePath;
  const command = effective.interactiveCommand;
  const agentProfile = effective.agentProfile;
  const targetBot = effective.targetBot;
  const explicitSessionId = effective.explicitSessionId;
  const configuredSessionId = effective.configuredSessionId;
  const sessionId = resolveAgentSessionId(mailboxId, explicitSessionId, agent ?? 'codex');
  const rotateAfterMs = effective.rotateAfterMs;
  const terminalPrompt = typeof payload.terminalPrompt === 'string' ? payload.terminalPrompt.trim() : undefined;
  const hostAgent = agent ?? 'codex';
  const promptText = singleLine(terminalPrompt || renderWave(promptBatch));
  const invocation = buildAgentHostInvocation({
    agent: hostAgent, conversationMode, mailboxId,
    promptText,
    cwd, command, agentProfile, targetBot, sessionId,
  });
  const canonicalHost = normalizeAgentHost(hostAgent);
  const desiredWakeTarget = {
    hostAgent,
    conversationMode,
    configuredSessionId,
    workspacePath: cwd,
    interactiveCommand: command,
    agentProfile,
    targetBot,
    rotateAfterMs,
    wakeupPrefix: effective.wakeupPrefix,
    coalesceMs: effective.coalesceMs,
    rotateAfterWaves: effective.rotateAfterWaves,
  };
  return {
    type: 'host',
    host: hostAgent,
    mode: conversationMode,
    mailboxId,
    promptText,
    sessionId,
    agentProfile,
    command,
    cwd,
    request: { ...invocation, cwd },
    buildWakeTargetPatch: lockedCurrent => buildAgentHostWakeTargetPatch(lockedCurrent, desiredWakeTarget),
    ...(canonicalHost === 'antigravity' ? { trustWorkspace: cwd } : {}),
  };
}

function commandOutput(output: { stdout: string; stderr?: string }) {
  let result: unknown;
  try {
    result = JSON.parse(output.stdout);
  } catch {
    result = output.stdout;
  }
  return { output: result, stderr: output.stderr ?? '' };
}

function createAgentExecutorPlugin(
  name: string,
  options: AgentOptions,
  host?: SupportedAgentHost,
  agySettingsPath?: string,
): ExecutorPlugin {
  const runner = options.commandRunner ?? runCommand;
  const mayTrustWorkspace = agySettingsPath !== undefined || runner === runCommand;
  const rawCommand = options.command ?? 'codex';
  const rawExecutor = createRawCommandExecutorPlugin({
    ...options, command: rawCommand, args: options.args ?? defaultAgentCommandArgs(rawCommand),
  });
  const trustWorkspace = (delivery: HostDelivery) => {
    if (mayTrustWorkspace && delivery.trustWorkspace) trustAntigravityWorkspace(delivery.trustWorkspace, agySettingsPath);
  };
  return {
    name,
    async execute(batch, context, runtimeConfig) {
      const first = batch[0];
      if (!first) throw beforeExternalEffect(new Error('Empty agent batch'));
      const config = (runtimeConfig ?? {}) as Partial<AgentOptions>;
      const store = options.store ?? config.store;
      const wakeup = options.wakeup ?? config.wakeup;
      return serializeThreadDeliveries(store, batch, context, async commit => {
        const threadGroups = store ? prepareExternalEffect(() => groupThreadBatch(batch, store)) : batch.map(envelope => [envelope]);
        const deliveries = threadGroups.map((envelopes, index) => ({
          envelopes,
          delivery: prepareExternalEffect(() =>
            prepareAgentDelivery(envelopes[0], !store && index === 0 ? batch : envelopes, options, config, store, host),
          ),
        }));
        if (!store) {
          const { envelopes, delivery } = deliveries[0];
          if (delivery.type === 'raw') return rawExecutor.execute(batch, context, runtimeConfig);
          if (delivery.type !== 'host') throw beforeExternalEffect(new Error('Inbox delivery requires a mailbox store'));
          trustWorkspace(delivery);
          const stdioSpawner = options.stdioSpawner ?? config.stdioSpawner;
          const canonicalHost = normalizeAgentHost(delivery.host);
          const conversationTitle = delivery.mode === 'spawn' && envelopes[0]?.subject?.trim()
            ? buildAgentHostConversationTitle(delivery.mailboxId, 'spawn', { items: [{ envelope: envelopes[0] }] })
            : undefined;
          const output = canonicalHost === 'codex'
            ? await runCodexAppServerTurn({
                command: delivery.command ?? delivery.request.command,
                cwd: delivery.cwd,
                mode: delivery.mode,
                sessionId: delivery.sessionId,
                threadName: conversationTitle,
                promptText: delivery.promptText,
                agentProfile: delivery.agentProfile,
                signal: context.signal,
                stdioSpawner,
              }).catch(rethrowBeforeCommandStart)
            : canonicalHost === 'antigravity-app'
              ? await runAntigravityAppTurn({
                  mode: delivery.mode,
                  sessionId: delivery.sessionId,
                  workspacePath: delivery.cwd,
                  title: conversationTitle,
                  model: delivery.agentProfile,
                  promptText: delivery.promptText,
                  socketPath: resolveDynamicString(config.antigravitySocketPath) ?? resolveDynamicString(options.antigravitySocketPath),
                  geminiDir: resolveDynamicString(config.geminiDir) ?? resolveDynamicString(options.geminiDir),
                  timeoutMs: config.antigravityBridgeTimeoutMs ?? options.antigravityBridgeTimeoutMs,
                  signal: context.signal,
                }).catch(rethrowBeforeCommandStart)
              : await checkedCommand(runner, { ...delivery.request, signal: context.signal }).catch(rethrowBeforeCommandStart);
          return { executor: name, executionId: randomUUID(), ...commandOutput(output) };
        }

        const inboxGroups = new Map<string, MessageEnvelope[]>();
        const hostGroups = new Map<string, { delivery: HostDelivery; envelopes: MessageEnvelope[] }>();
        const spawnGroups: { delivery: HostDelivery; envelopes: MessageEnvelope[] }[] = [];
        const rawBatch: MessageEnvelope[] = [];
        for (const { envelopes, delivery } of deliveries) {
          switch (delivery.type) {
            case 'raw':
              rawBatch.push(...envelopes);
              break;
            case 'inbox': {
              const group = inboxGroups.get(delivery.mailboxId) ?? [];
              group.push(...envelopes);
              inboxGroups.set(delivery.mailboxId, group);
              break;
            }
            case 'host': {
              if (delivery.mode === 'spawn') {
                spawnGroups.push({ delivery, envelopes });
                break;
              }
              const group = hostGroups.get(delivery.mailboxId) ?? { delivery, envelopes: [] };
              group.envelopes.push(...envelopes);
              hostGroups.set(delivery.mailboxId, group);
              break;
            }
          }
        }
        const groups = await prepareInboxDeliveries(store, wakeup, inboxGroups, context);
        const stdioSpawner = options.stdioSpawner ?? config.stdioSpawner;
        for (const { delivery, envelopes } of [...hostGroups.values(), ...spawnGroups]) {
          const proposedSpawn = delivery.mode === 'spawn' && canInheritThreadMailbox(envelopes[0]);
          groups.push({ envelopes, async deliver(committed) {
            const { mailboxId } = delivery;
            if (wakeup) {
              const result = store.enqueue(envelopes, {
                signedEnvelopes: context?.signedEnvelopes, mailboxId, proposedSpawn,
                wakeTarget: delivery.buildWakeTargetPatch,
              });
              committed();
              const receipt = { ...result, executor: name, executionId: randomUUID(),
                ...(result.mailboxIds.length === 1 ? { mailboxId: result.mailboxIds[0] } : {}) };
              for (const actualMailbox of result.mailboxIds) {
                wakeup.notifyMailbox(actualMailbox);
              }
              return { ...receipt, woke: false, reason: 'Queued for background wakeup' };
            }
            let woke = false;
            const result = store.enqueue(envelopes, {
              signedEnvelopes: context?.signedEnvelopes, mailboxId, proposedSpawn,
              wakeTarget: delivery.buildWakeTargetPatch,
            });
            committed();
            const receipt = { ...result, executor: name, executionId: randomUUID(),
              ...(result.mailboxIds.length === 1 ? { mailboxId: result.mailboxIds[0] } : {}) };
            if (result.claimedSpawn === false || !result.mailboxIds.includes(mailboxId)) return receipt;
            try {
              const response = await deliverAgentHostWakeTarget(store, runner, mailboxId, {
                signal: context.signal,
                stdioSpawner,
                agySettingsPath,
                antigravitySocketPath: resolveDynamicString(config.antigravitySocketPath) ?? resolveDynamicString(options.antigravitySocketPath),
                antigravityBridgeTimeoutMs: config.antigravityBridgeTimeoutMs ?? options.antigravityBridgeTimeoutMs,
                geminiDir: resolveDynamicString(config.geminiDir) ?? resolveDynamicString(options.geminiDir),
              });
              woke = true;
              return { ...receipt, woke, ...commandOutput(response) };
            } catch (error) {
              return { ...receipt, woke, reason: String(error) };
            }
          } });
        }
        if (rawBatch.length) groups.push({ envelopes: rawBatch, deliver: () => rawExecutor.execute(rawBatch, context, runtimeConfig) });
        return executeDeliveryGroups(name, batch, groups, commit);
      });
    },
  };
}

function optionalHostString(value: unknown, name: string): string | undefined {
  if (value !== undefined && typeof value !== 'string')
    throw new Error(`Invalid host configuration: ${name}`);
  return value as string | undefined;
}

function optionalPositiveInteger(value: unknown, name: string): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1)
    throw new Error(`Invalid host configuration: ${name}`);
  return value;
}
