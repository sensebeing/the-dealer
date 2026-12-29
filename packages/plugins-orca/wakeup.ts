import { existsSync, realpathSync } from 'node:fs';
import { resolve } from 'node:path';
import {
  OrcaTerminalCloseRejectedError,
  OrcaTerminalLaunchRejectedError,
  OrcaTerminalSendRefusedError,
  OrcaWorktreeBindingMismatchError,
  OrcaWorktreeSelectorAmbiguousError,
  assertOrcaWorktreeBindingMatches,
  buildOrcaWorktreeSelector,
  canUseNativeOrcaAgentLaunch,
  launchNativeOrcaAgentTerminal,
  matchesOrcaAgentIdentity,
  normalizeOrcaWorkspaceDisplayName,
  normalizeOrcaWorktreeId,
  readOrcaTerminal,
  readOrcaWorkspaceSnapshot,
  sameCanonicalOrcaWorkspacePath,
  sameOrcaWorktreeId,
  checkOrcaWorkspaceIdle,
  closeOrcaWorkspaceTerminal,
  ensureOrcaWorkspace,
  inspectOrcaWorkspaceTerminal,
  listOrcaWorkspaces,
  planOrcaWorkspaceTerminal,
  sendOrcaOrchestrationWakeup,
  sendOrcaTerminalText,
  setOrcaWorkspaceMetadata,
  spawnOrcaWorkspaceTerminal,
  findOrcaWorktreeByName,
  tryFastForwardCleanWorktree,
} from './workspace.ts';
import {
  checkOrcaChatWorkspaceIdle,
  launchNativeOrcaAgentChat,
  listOrcaWorkspaceChats,
  normalizeOrcaSessionId,
  orcaChatMailboxId,
  planOrcaWorkspaceChat,
  probeOrcaChatIdle,
  readOrcaAgentShow,
  sendOrcaChatMessage,
  waitOrcaChatTurn,
  workspacePathFromOrcaWorktreeId,
} from './chat.ts';
import type { OrcaSurface } from './chat.ts';
import { OrcaBotNotFoundError, buildOrcaBotChatTitle, closeOrcaBotChat, isPermanentBotChatCloseRefusal, listAllOrcaBotChats, openOrcaBotChat, renameOrcaChat, resolveOrcaBot } from './bot.ts';
import type { ResolvedOrcaBot } from './bot.ts';
import type { OrcaIdleResult, SupportedOrcaAgent } from './workspace.ts';
import { buildOrcaAgentLaunchCommand, isOrcaLaunchConfigCompatible } from './workspace.ts';
import { checkedCommand, CommandNotStartedError, isCommandNotFoundError, runCommand } from '../subprocess/index.ts';
import type { CommandRunner } from '../subprocess/index.ts';
import { readAgentHostDriverConfig } from '../plugins-agent-host/wakeup.ts';
import type { AgentConversationMode } from '../core-types/index.ts';
import type { MailboxCheckResult, MailboxStore, WakeTargetState } from '../mailbox/store.ts';
import { baseStreamKeyOf, normalizeMailboxId } from '../mailbox/store.ts';
import {
  buildWakeupPointer,
  maxPreviewSequence,
  settleWakeDeliveryFailure,
  SettledWakeLaunchError,
} from '../mailbox/wakeup.ts';
import type { SlotProbeResult, WakeupDriver, WakeupDriverContext, WakeupDriverOutcome, WakeupProbeContext } from '../mailbox/wakeup.ts';

export interface OrcaTerminalDriverConfig {
  orcaCommand?: string;
  agent?: SupportedOrcaAgent;
  surface?: OrcaSurface;
  targetBot?: string;
  interactiveCommand?: string;
  sessionId?: string;
  orcaSessionId?: string;
  paneKey?: string;
  resumeCommand?: string;
  configuredSessionId?: string;
  configuredTerminalHandle?: string;
  retiredSessionId?: string;
  /** Chat session replaced by the current binding; closed via `bot chats close` for targetBot bindings. */
  retiredOrcaSessionId?: string;
  /** Terminal replaced by the current binding; persisted until its close is confirmed. */
  retiredTerminalHandle?: string;
  /** Most recent accepted `orca agent send` request ID for event-driven chat turn readiness. */
  lastSendRequestId?: string;
  worktreeId?: string;
  workspacePath?: string;
  terminalHandle?: string;
  repoRoot?: string;
  autoCreateWorkspace?: boolean;
  workspaceComment?: string;
  workspaceDisplayName?: string;
}
export interface OrcaRunDriverConfig extends OrcaTerminalDriverConfig {
  runId?: string;
  dedicatedSpawn?: boolean;
}

type OrcaWakeTarget = WakeTargetState & OrcaRunDriverConfig;

export function effectiveOrcaSurface(config?: Pick<OrcaTerminalDriverConfig, 'surface'>): OrcaSurface {
  return config?.surface === 'chat' ? 'chat' : 'terminal';
}

function isPinnedOrcaChat(target: OrcaWakeTarget): boolean {
  return Boolean(normalizeOrcaSessionId(target.configuredSessionId)) || target.mailboxId.startsWith('chat:');
}

function pinnedOrcaChatSessionId(target: OrcaWakeTarget): string | undefined {
  const configured = normalizeOrcaSessionId(target.configuredSessionId);
  if (configured) return configured;
  if (target.mailboxId.startsWith('chat:')) {
    return normalizeOrcaSessionId(target.orcaSessionId) ?? normalizeOrcaSessionId(target.mailboxId.slice(5));
  }
  return undefined;
}

export function readOrcaDriverConfig(target: Pick<WakeTargetState, 'driverConfig'>): OrcaRunDriverConfig {
  const config = target.driverConfig ?? {};
  for (const field of [
    'orcaCommand',
    'targetBot',
    'interactiveCommand', 'sessionId', 'orcaSessionId', 'paneKey', 'resumeCommand', 'configuredSessionId', 'configuredTerminalHandle', 'retiredSessionId',
    'retiredOrcaSessionId',
    'retiredTerminalHandle',
    'lastSendRequestId',
    'worktreeId',
    'workspacePath',
    'terminalHandle',
    'repoRoot',
    'workspaceComment',
    'workspaceDisplayName',
    'runId',
  ]) {
    if (config[field] !== undefined && typeof config[field] !== 'string')
      throw new Error(`Invalid Orca driver configuration: ${field}`);
  }
  if (config.agent !== undefined && !['antigravity', 'claude', 'codex'].includes(config.agent as string))
    throw new Error('Invalid Orca driver agent');
  if (config.surface !== undefined && config.surface !== 'terminal' && config.surface !== 'chat')
    throw new Error('Invalid Orca driver surface');
  if (config.autoCreateWorkspace !== undefined && typeof config.autoCreateWorkspace !== 'boolean')
    throw new Error('Invalid Orca workspace creation policy');
  if (config.dedicatedSpawn !== undefined && typeof config.dedicatedSpawn !== 'boolean')
    throw new Error('Invalid Orca dedicated spawn policy');
  return config as OrcaRunDriverConfig;
}

export function serializeOrcaDriverConfig(config: OrcaRunDriverConfig): Record<string, unknown> {
  const value = Object.fromEntries(Object.entries(config).filter(([, entry]) => entry !== undefined));
  readOrcaDriverConfig({ driverConfig: value });
  return value;
}

function readOrcaWakeTarget(target: WakeTargetState): OrcaWakeTarget {
  return { ...readOrcaDriverConfig(target), ...target };
}

function isDedicatedSpawn(target: OrcaWakeTarget): boolean {
  return target.dedicatedSpawn === true || target.mailboxId.startsWith('task:');
}

export interface OrcaWakeupDriverOptions {
  commandRunner?: CommandRunner;
  orcaCommand?: string;
  /** Authoritative probe supplied by an embedded host or test harness. */
  idleCheck?: () => Promise<OrcaIdleResult>;
  enableReadinessSubscription?: boolean;
}

function orcaReadinessSubscription(options: OrcaWakeupDriverOptions): WakeupDriver['subscribeReadiness'] {
  const runner = options.commandRunner ?? runCommand;
  const enabled = options.enableReadinessSubscription ?? runner === runCommand;
  if (options.idleCheck || !enabled) return undefined;

  return ({ target, onSettled }, onReady) => {
    const config = readOrcaDriverConfig(target);
    if (effectiveOrcaSurface(config) !== 'chat') return undefined;
    const requestId = config.lastSendRequestId?.trim();
    if (!requestId) return undefined;
    const command = config.orcaCommand ?? options.orcaCommand ?? 'orca';
    const controller = new AbortController();
    void waitOrcaChatTurn(runner, command, requestId, config.workspacePath, 60, controller.signal).then(result => {
      if (controller.signal.aborted) return;
      if (result.status === 'done') onReady();
      else onSettled?.();
    }, () => {
      if (!controller.signal.aborted) onSettled?.();
    });
    return { dispose: () => controller.abort() };
  };
}

/** Fixed Orca workspaces open one independent session tab per wave unless configured otherwise. */
export const DEFAULT_ORCA_WORKSPACE_ROTATE_AFTER_WAVES = 1;

export interface OrcaWaveRotateAfterWavesInput {
  mode?: AgentConversationMode;
  /** Threshold configured on the resolved topic binding. */
  bindingRotateAfterWaves?: number;
  /** Threshold configured once for the whole wave executor/host. */
  waveRotateAfterWaves?: number;
  /** Threshold supplied by a deployment whose receiver configured no local target. */
  fallbackRotateAfterWaves?: number;
  /** Whether the receiver manages a fixed Orca workspace that can host session tabs. */
  managesWorkspace: boolean;
  /** An Orca Run owns its coordinator session, so it never rotates tabs. */
  runId?: string;
  /** An explicitly pinned terminal keeps its conversation instead of rotating. */
  pinnedTerminalHandle?: string;
  /** An Orca Bot target rotates in wave mode (default 1) and never rotates in fixed mode. */
  targetBot?: string;
}

/**
 * The single owner of the managed Orca fixed-workspace rotation policy. Preset generation,
 * binding refresh, and wave enqueue all resolve their effective threshold here so the rule can
 * never diverge between entry paths.
 */
export function resolveOrcaWaveRotateAfterWaves(input: OrcaWaveRotateAfterWavesInput): number | undefined {
  if (input.bindingRotateAfterWaves !== undefined) return input.bindingRotateAfterWaves;
  if (input.mode === 'fixed' && input.targetBot) return undefined;
  const explicit = input.waveRotateAfterWaves ?? input.fallbackRotateAfterWaves;
  if (explicit !== undefined) return explicit;
  if (input.mode === 'fixed') return undefined;
  return input.managesWorkspace && !input.runId && !input.pinnedTerminalHandle
    ? DEFAULT_ORCA_WORKSPACE_ROTATE_AFTER_WAVES
    : undefined;
}

export interface OrcaManagedAutoCreateWorkspaceInput {
  /** A receiver-local binding decision always wins over the managed default. */
  explicitAutoCreate?: boolean;
  /** Whether the receiver manages a standing Orca workspace it can provision. */
  managesWorkspace: boolean;
  /** Provisioning needs a receiver-local repository root; sender payloads never supply one. */
  hasRepoRoot: boolean;
  /** An Orca Run owns its workspace lifecycle. */
  runId?: string;
  /** An explicitly pinned terminal must already exist. */
  pinnedTerminalHandle?: string;
  /** An Orca Bot workspace is managed by Orca Bots, never created via `worktree create`. */
  targetBot?: string;
}

/**
 * The single owner of the managed standing-workspace provisioning policy. Preset generation,
 * topic binding refresh, and wave enqueue all resolve their effective default here so a
 * receiver-managed `fixed`/`wave` workspace can never diverge between entry paths, while a
 * sender-supplied payload (no receiver repo root) can never trigger workspace creation.
 */
export function resolveOrcaManagedAutoCreateWorkspace(
  input: OrcaManagedAutoCreateWorkspaceInput,
): boolean | undefined {
  if (input.targetBot) return undefined;
  if (input.explicitAutoCreate !== undefined) return input.explicitAutoCreate;
  return input.managesWorkspace && input.hasRepoRoot && !input.runId && !input.pinnedTerminalHandle
    ? true
    : undefined;
}

/** Single-conversation pinning fields that preclude concurrent wave slot pooling. */
export function hasPinnedOrcaTarget(target: {
  runId?: unknown;
  terminalHandle?: unknown;
  sessionId?: unknown;
}): boolean {
  return [target.runId, target.terminalHandle, target.sessionId].some(
    value => typeof value === 'string' && value.trim().length > 0,
  );
}

/**
 * A completed wave (or rotation window) without an outstanding lease is the single rotation
 * trigger: the next wakeup must open its own session tab instead of reusing the retained one.
 */
function needsSessionRotation(
  target: Pick<WakeTargetState, 'driver' | 'rotateAfterWaves' | 'completedWaves'>,
  preview: Pick<MailboxCheckResult, 'deliveryId'>,
): boolean {
  return (
    !preview.deliveryId &&
    target.driver === 'orca-terminal' &&
    target.rotateAfterWaves !== undefined &&
    target.completedWaves >= target.rotateAfterWaves
  );
}

function orcaWakeTargetPatch(patch: Partial<OrcaWakeTarget>): Partial<WakeTargetState> {
  const { driver, completedWaves, ...driverConfig } = patch;
  return { ...(driver !== undefined ? { driver } : {}), ...(completedWaves !== undefined ? { completedWaves } : {}), driverConfig };
}

export function buildLaunchedOrcaWakeTargetPatch(
  _mailboxId: string,
  current: WakeTargetState,
  options: {
    handle?: string;
    orcaSessionId?: string;
    paneKey?: string;
    worktreeId?: string;
    workspacePath?: string;
    resetCompletedWaves?: boolean;
    retiredCompletedWaves?: number;
  },
): Partial<WakeTargetState> {
  const binding = readOrcaDriverConfig(current);
  const completedWaves = options.resetCompletedWaves
    ? Math.max(0, current.completedWaves - (options.retiredCompletedWaves ?? current.completedWaves))
    : undefined;
  const chatSessionId = normalizeOrcaSessionId(options.orcaSessionId);
  if (chatSessionId) {
    return orcaWakeTargetPatch({
      surface: 'chat',
      orcaSessionId: chatSessionId,
      terminalHandle: undefined,
      paneKey: options.paneKey,
      ...(options.worktreeId ? { worktreeId: options.worktreeId } : {}),
      ...(options.workspacePath ? { workspacePath: options.workspacePath } : {}),
      lastSendRequestId: undefined,
      retiredTerminalHandle: undefined,
      ...(options.resetCompletedWaves ? {
        completedWaves,
        sessionId: undefined,
        retiredSessionId: binding.sessionId ?? binding.configuredSessionId ?? binding.retiredSessionId,
        retiredOrcaSessionId: binding.orcaSessionId && binding.orcaSessionId !== chatSessionId
          ? binding.orcaSessionId
          : binding.retiredOrcaSessionId,
      } : {}),
    });
  }
  return orcaWakeTargetPatch({
    terminalHandle: options.handle, paneKey: undefined,
    ...(options.resetCompletedWaves ? {
      completedWaves, sessionId: undefined,
      retiredSessionId: binding.sessionId ?? binding.configuredSessionId ?? binding.retiredSessionId,
      // Rotation commits the replacement and the tab it replaces together, so a failed close can be
      // retried from durable state instead of leaking a second live terminal into the slot.
      retiredTerminalHandle: binding.terminalHandle && binding.terminalHandle !== options.handle
        ? binding.terminalHandle
        : binding.retiredTerminalHandle,
    } : {}),
  });
}

export interface CallerOrcaIdentity {
  mailboxId: string;
  workspacePath?: string;
  worktreeId?: string;
  terminalHandle?: string;
  orcaSessionId?: string;
  paneKey?: string;
  agent?: SupportedOrcaAgent;
  sessionId?: string;
}

function sameCallerWorkspace(a?: string, b?: string): boolean {
  if (!a || !b || resolve(a) === resolve(b)) return true;
  try { return realpathSync(a) === realpathSync(b); } catch { return false; }
}

/**
 * Handles and chat session IDs no other mailbox may select. A retired terminal stays reserved until
 * its owner confirms the close, so a sibling flush cannot bind a tab that is about to disappear; the
 * close boundary re-reads the same ledger without retirements to decide whether the tab is still ours.
 */
function claimedOrcaTerminals(
  store: MailboxStore,
  mailboxId: string,
  bound: OrcaTerminalDriverConfig,
  options: { includeRetired?: boolean } = {},
): { handles: Set<string>; chatSessionIds: Set<string>; paneClaimed: boolean } {
  const includeRetired = options.includeRetired !== false;
  const handles = new Set<string>();
  const chatSessionIds = new Set<string>();
  let paneClaimed = false;
  const boundChatSessionId = normalizeOrcaSessionId(bound.orcaSessionId);
  for (const item of store.listWakeTargets()) {
    if (
      item.mailboxId === mailboxId ||
      item.mailboxId.startsWith('terminal:') ||
      item.mailboxId.startsWith('chat:') ||
      item.driver !== 'orca-terminal'
    ) {
      continue;
    }
    const { terminalHandle, retiredTerminalHandle, orcaSessionId, retiredOrcaSessionId, workspacePath, paneKey } =
      readOrcaDriverConfig(item);
    if (includeRetired && retiredTerminalHandle) handles.add(retiredTerminalHandle);
    const normalizedRetiredChat = includeRetired ? normalizeOrcaSessionId(retiredOrcaSessionId) : undefined;
    if (normalizedRetiredChat) chatSessionIds.add(normalizedRetiredChat);
    const normalizedChat = normalizeOrcaSessionId(orcaSessionId);
    if (!terminalHandle && !normalizedChat) continue;
    const isSessionAlias =
      mailboxId.startsWith('terminal:') ||
      mailboxId.startsWith('chat:') ||
      mailboxId.startsWith('worktree:') ||
      item.mailboxId.startsWith('worktree:');
    // A recorded pane retains its session identity when Orca replaces the terminal handle.
    const sameTab =
      (Boolean(terminalHandle) && terminalHandle === bound.terminalHandle) ||
      (Boolean(normalizedChat) && normalizedChat === boundChatSessionId) ||
      Boolean(paneKey && paneKey === bound.paneKey);
    if (isSessionAlias && sameTab && sameCallerWorkspace(bound.workspacePath, workspacePath)) continue;
    if (terminalHandle) handles.add(terminalHandle);
    if (normalizedChat) chatSessionIds.add(normalizedChat);
    if (paneKey && paneKey === bound.paneKey && sameCallerWorkspace(bound.workspacePath, workspacePath)) paneClaimed = true;
  }
  return { handles, chatSessionIds, paneClaimed };
}

function settleOrcaWakeDeliveryFailure(
  store: MailboxStore, mailboxId: string, error: unknown, now: number, expectedRevision: number, deliveryToken?: string,
): boolean {
  if (
    error instanceof OrcaTerminalSendRefusedError ||
    error instanceof OrcaTerminalLaunchRejectedError ||
    error instanceof OrcaWorktreeSelectorAmbiguousError
  ) {
    return store.deferWakeAttempt(mailboxId, expectedRevision, error, now, {}, undefined, deliveryToken).superseded;
  }
  return settleWakeDeliveryFailure(store, mailboxId, error, now, expectedRevision, deliveryToken);
}

function callerOwnsExplicitOrcaWakeTarget(
  id: string, existing: WakeTargetState | undefined, caller: CallerOrcaIdentity, store?: MailboxStore,
): boolean {
  if (id === caller.mailboxId) return true;
  const callerChatId = normalizeOrcaSessionId(caller.orcaSessionId);
  if (caller.terminalHandle && id === `terminal:${caller.terminalHandle}`) {
    return !existing || existing.driver === 'passive' || sameCallerWorkspace(readOrcaDriverConfig(existing).workspacePath, caller.workspacePath);
  }
  if (callerChatId && id === orcaChatMailboxId(callerChatId)) {
    return !existing || existing.driver === 'passive' || sameCallerWorkspace(readOrcaDriverConfig(existing).workspacePath, caller.workspacePath);
  }
  if (existing?.driver !== 'orca-terminal') return false;
  const bound = readOrcaDriverConfig(existing);
  if (!sameCallerWorkspace(bound.workspacePath, caller.workspacePath)) return false;
  const callerWorktreeId = normalizeOrcaWorktreeId(caller.worktreeId);
  const boundWorktreeId = normalizeOrcaWorktreeId(bound.worktreeId);
  if (callerWorktreeId && boundWorktreeId && callerWorktreeId !== boundWorktreeId) return false;
  if (store) {
    const claimed = claimedOrcaTerminals(store, id, bound);
    if (caller.terminalHandle && claimed.handles.has(caller.terminalHandle)) return false;
    if (callerChatId && claimed.chatSessionIds.has(callerChatId)) return false;
  }
  const boundChatId = normalizeOrcaSessionId(bound.orcaSessionId);
  return Boolean(
    (caller.terminalHandle && bound.terminalHandle === caller.terminalHandle) ||
    (callerChatId && boundChatId === callerChatId) ||
    (caller.paneKey && bound.paneKey === caller.paneKey),
  );
}

export function reconcileCallerOrcaWakeTarget(
  store: MailboxStore, mailboxId: string, caller: CallerOrcaIdentity | undefined,
  options: { requireBoundOwner?: boolean } = {},
): WakeTargetState | undefined {
  if (!caller) return undefined;
  const id = normalizeMailboxId(mailboxId);
  const existing = store.getWakeTarget(id);
  if (existing?.driver === 'orca-run' || existing?.driver === 'agent-host') return undefined;
  if (options.requireBoundOwner && !callerOwnsExplicitOrcaWakeTarget(id, existing, caller, store)) return undefined;
  const bound = existing?.driver === 'orca-terminal' ? readOrcaDriverConfig(existing) : undefined;
  const callerChatId = normalizeOrcaSessionId(caller.orcaSessionId);
  const boundChatId = normalizeOrcaSessionId(bound?.orcaSessionId);
  const preserveDelivery = bound && !isCallerOrcaIdentitySwitch(bound, caller) &&
    sameCallerWorkspace(bound.workspacePath, caller.workspacePath) &&
    Boolean(
      (caller.terminalHandle && bound.terminalHandle === caller.terminalHandle) ||
      (callerChatId && boundChatId === callerChatId) ||
      (caller.paneKey && bound.paneKey === caller.paneKey),
    );
  const updated = store.upsertWakeTarget(id, resolveCallerOrcaWakeTargetPatch(existing, caller),
    preserveDelivery ? { preservePendingDeliveryFromRevision: existing?.bindingRevision ?? 0 } : undefined);
  const updatedConfig = readOrcaDriverConfig(updated);
  if (updated.rotateAfterWaves !== undefined) {
    if (effectiveOrcaSurface(updatedConfig) === 'chat' && updatedConfig.orcaSessionId) {
      pinOrcaTerminalSessionMailbox(store, id, undefined, { orcaSessionId: updatedConfig.orcaSessionId });
    } else if (updatedConfig.terminalHandle) {
      pinOrcaTerminalSessionMailbox(store, id, updatedConfig.terminalHandle);
    }
  }
  return updated;
}

function isCallerOrcaIdentitySwitch(
  existing: OrcaTerminalDriverConfig | undefined, caller: Omit<CallerOrcaIdentity, 'mailboxId'>,
): boolean {
  const callerWorktreeId = normalizeOrcaWorktreeId(caller.worktreeId);
  const existingWorktreeId = normalizeOrcaWorktreeId(existing?.worktreeId);
  const callerChatId = normalizeOrcaSessionId(caller.orcaSessionId);
  const existingChatId = normalizeOrcaSessionId(existing?.orcaSessionId);
  const callerIsChat = Boolean(callerChatId && !caller.terminalHandle);
  const existingIsChat = effectiveOrcaSurface(existing) === 'chat';
  return Boolean(
    (caller.workspacePath && existing?.workspacePath && !sameCanonicalOrcaWorkspacePath(existing.workspacePath, caller.workspacePath)) ||
    (callerWorktreeId && existingWorktreeId && callerWorktreeId !== existingWorktreeId) ||
    (caller.sessionId && existing?.sessionId && caller.sessionId !== existing.sessionId) ||
    (callerChatId && existingChatId && callerChatId !== existingChatId) ||
    (callerIsChat && existing?.terminalHandle && !existingIsChat) ||
    (caller.terminalHandle && existingIsChat) ||
    (caller.paneKey && existing?.paneKey && caller.paneKey !== existing.paneKey) ||
    (caller.agent && existing?.agent && caller.agent !== existing.agent) ||
    (caller.terminalHandle && existing?.terminalHandle && caller.terminalHandle !== existing.terminalHandle &&
      (!caller.paneKey || !existing.paneKey || caller.paneKey !== existing.paneKey) &&
      (!caller.sessionId || !existing.sessionId || caller.sessionId !== existing.sessionId)),
  );
}

function preserveEquivalentOrcaWorktreeId(existing?: string, candidate?: string): string | undefined {
  const canonical = normalizeOrcaWorktreeId(candidate);
  if (!canonical) return undefined;
  return existing !== undefined && sameOrcaWorktreeId(existing, canonical) ? existing : canonical;
}

/** Single owner of caller-driven Orca conversation identity transitions. */
export function resolveCallerOrcaWakeTargetPatch(
  snapshot: WakeTargetState | undefined,
  caller: Omit<CallerOrcaIdentity, 'mailboxId'>,
): Partial<WakeTargetState> {
  const existing = snapshot && readOrcaWakeTarget(snapshot);
  const callerWorktreeId = normalizeOrcaWorktreeId(caller.worktreeId);
  const existingWorktreeId = normalizeOrcaWorktreeId(existing?.worktreeId);
  const callerChatId = normalizeOrcaSessionId(caller.orcaSessionId);
  const callerIsChat = Boolean(callerChatId && !caller.terminalHandle);
  const workspaceChanged = Boolean(
    caller.workspacePath && existing?.workspacePath && !sameCanonicalOrcaWorkspacePath(existing.workspacePath, caller.workspacePath),
  );
  const worktreeChanged = Boolean(
    callerWorktreeId && existingWorktreeId && callerWorktreeId !== existingWorktreeId,
  );
  const persistedWorktreeId = workspaceChanged
    ? callerWorktreeId
    : preserveEquivalentOrcaWorktreeId(existing?.worktreeId, callerWorktreeId);
  const switchedIdentity = isCallerOrcaIdentitySwitch(existing, caller);
  const nextAgent = switchedIdentity ? caller.agent : (caller.agent ?? existing?.agent);
  const clearLaunchConfig = (existing?.interactiveCommand !== undefined || existing?.resumeCommand !== undefined) &&
    !isOrcaLaunchConfigCompatible({ agent: nextAgent, previousAgent: existing?.agent,
      interactiveCommand: existing?.interactiveCommand, resumeCommand: existing?.resumeCommand });
  return orcaWakeTargetPatch({
    driver: 'orca-terminal',
    ...(callerIsChat ? { surface: 'chat' } : caller.terminalHandle ? { surface: undefined } : {}),
    ...(caller.workspacePath
      ? { workspacePath: caller.workspacePath }
      : worktreeChanged
        ? { workspacePath: undefined }
        : {}),
    ...(workspaceChanged
      ? { worktreeId: persistedWorktreeId }
      : persistedWorktreeId !== undefined
        ? { worktreeId: persistedWorktreeId }
        : {}),
    ...(clearLaunchConfig || callerIsChat ? { interactiveCommand: undefined, resumeCommand: undefined } : {}),
    ...(switchedIdentity ? {
      completedWaves: 0,
      terminalHandle: callerIsChat ? undefined : caller.terminalHandle,
      orcaSessionId: callerIsChat ? callerChatId : undefined,
      paneKey: caller.paneKey,
      sessionId: caller.sessionId,
      agent: caller.agent,
      retiredTerminalHandle: undefined,
      lastSendRequestId: undefined,
    } : {
      ...(caller.terminalHandle ? { terminalHandle: caller.terminalHandle } : {}),
      ...(callerIsChat ? { orcaSessionId: callerChatId, terminalHandle: undefined } : {}),
      ...(caller.paneKey ? { paneKey: caller.paneKey } : {}),
      ...(caller.sessionId ? { sessionId: caller.sessionId } : {}),
      ...(caller.agent ? { agent: caller.agent } : {}),
    }),
  });
}

/** Apply configuration once; rotation retires the runtime session without erasing its provenance. */
export function resolveConfiguredOrcaWakeTargetPatch(
  snapshot: WakeTargetState | undefined,
  input: {
    mailboxId?: string; runId?: string; workspacePath?: string; worktreeId?: string; targetBot?: string; configuredTerminalHandle?: string;
    configuredAgent?: SupportedOrcaAgent; configuredSurface?: OrcaSurface; configuredSessionId?: string;
    configuredInteractiveCommand?: string; configuredResumeCommand?: string; hasTopicBinding: boolean; authoritativeConfig: boolean;
  },
): Partial<WakeTargetState> {
  const existing = snapshot && readOrcaWakeTarget(snapshot);
  const nextWorktreeId = normalizeOrcaWorktreeId(input.worktreeId);
  const existingWorktreeId = normalizeOrcaWorktreeId(existing?.worktreeId);
  const nextTargetBot = input.targetBot?.trim() || undefined;
  const commandPatch = input.authoritativeConfig || input.configuredInteractiveCommand !== undefined
    ? { interactiveCommand: input.configuredInteractiveCommand } : {};
  const resumeCommandPatch = input.authoritativeConfig || input.configuredResumeCommand !== undefined
    ? { resumeCommand: input.configuredResumeCommand } : {};
  const nextConfiguredHandle = input.configuredTerminalHandle?.trim() || undefined;
  if (input.runId) return orcaWakeTargetPatch({
    driver: 'orca-run', completedWaves: 0, surface: undefined, targetBot: undefined, orcaSessionId: undefined,
    retiredOrcaSessionId: undefined, lastSendRequestId: undefined,
    retiredSessionId: undefined, terminalHandle: nextConfiguredHandle, paneKey: undefined,
    sessionId: undefined, configuredSessionId: undefined, configuredTerminalHandle: undefined,
    retiredTerminalHandle: undefined,
    worktreeId: input.workspacePath
      ? preserveEquivalentOrcaWorktreeId(existing?.worktreeId, nextWorktreeId)
      : undefined,
    ...(input.hasTopicBinding || input.configuredAgent !== undefined ? { agent: input.configuredAgent } : {}),
    ...commandPatch, ...resumeCommandPatch,
  });
  const nextSurface: OrcaSurface =
    input.configuredSurface ??
    (nextTargetBot ? 'chat' : (input.hasTopicBinding || input.authoritativeConfig ? 'terminal' : effectiveOrcaSurface(existing)));
  const isChat = nextSurface === 'chat';
  const rawConfiguredSession = input.configuredSessionId?.trim() || undefined;
  const nextConfiguredSession = isChat
    ? (rawConfiguredSession ? normalizeOrcaSessionId(rawConfiguredSession) : undefined)
    : rawConfiguredSession;
  const prevConfiguredSession = existing?.configuredSessionId;
  const sameTargetBot = nextTargetBot === existing?.targetBot;
  const effectiveWorkspacePath = nextTargetBot
    ? (sameTargetBot ? existing?.workspacePath : undefined)
    : (input.authoritativeConfig ? input.workspacePath : (input.workspacePath ?? existing?.workspacePath));
  const sameWorkspacePath = existing?.driver === 'orca-terminal' && (
    nextTargetBot ? sameTargetBot
      : (existing.workspacePath === effectiveWorkspacePath || Boolean(existing.workspacePath && effectiveWorkspacePath && sameCanonicalOrcaWorkspacePath(existing.workspacePath, effectiveWorkspacePath)))
  );
  const effectiveWorktreeId = nextTargetBot ? (sameTargetBot ? existingWorktreeId : undefined) : (nextWorktreeId ?? (sameWorkspacePath ? existingWorktreeId : undefined));
  const sameWorkspace = sameWorkspacePath && effectiveWorktreeId === existingWorktreeId;
  const persistedWorktreeId = nextTargetBot
    ? (sameTargetBot ? existing?.worktreeId : undefined)
    : (sameWorkspacePath ? preserveEquivalentOrcaWorktreeId(existing?.worktreeId, effectiveWorktreeId) : effectiveWorktreeId);
  const handleUnchangedSinceConfig = nextConfiguredHandle !== undefined && nextConfiguredHandle === existing?.configuredTerminalHandle;
  const samePinnedHandle = nextConfiguredHandle === undefined || nextConfiguredHandle === existing?.terminalHandle || handleUnchangedSinceConfig;
  const sameAgent = input.configuredAgent === undefined || existing?.agent === undefined || input.configuredAgent === existing.agent;
  const sameSurface = existing === undefined || effectiveOrcaSurface(existing) === nextSurface;
  const compatible = sameWorkspace && sameTargetBot && samePinnedHandle && sameAgent && sameSurface;
  const alreadyRetired = compatible && nextConfiguredSession !== undefined && (
    nextConfiguredSession === existing?.retiredSessionId ||
    (isChat && nextConfiguredSession === existing?.retiredOrcaSessionId)
  );
  const unchangedConfigured = nextConfiguredSession !== undefined && (nextConfiguredSession === prevConfiguredSession || alreadyRetired);
  const addedOrChanged = input.hasTopicBinding && nextConfiguredSession !== undefined && !unchangedConfigured;
  const removed = input.hasTopicBinding && nextConfiguredSession === undefined && prevConfiguredSession !== undefined;
  const preserved: Partial<OrcaWakeTarget> = isChat
    ? {
        surface: 'chat',
        orcaSessionId: existing?.orcaSessionId,
        retiredOrcaSessionId: existing?.retiredOrcaSessionId,
        lastSendRequestId: existing?.lastSendRequestId,
        terminalHandle: undefined,
        paneKey: existing?.paneKey,
        sessionId: existing?.sessionId,
        agent: input.configuredAgent ?? existing?.agent,
        retiredTerminalHandle: undefined,
      }
    : {
        terminalHandle: handleUnchangedSinceConfig ? existing?.terminalHandle : (nextConfiguredHandle ?? existing?.terminalHandle),
        paneKey: existing?.paneKey, sessionId: existing?.sessionId,
        agent: input.configuredAgent ?? existing?.agent,
        retiredTerminalHandle: existing?.retiredTerminalHandle,
      };
  const resetIdentity = (sessionValue: string | undefined, agentValue: SupportedOrcaAgent | undefined, terminalValue?: string): Partial<OrcaWakeTarget> => ({
    completedWaves: 0,
    surface: isChat ? 'chat' : undefined,
    orcaSessionId: isChat ? sessionValue : undefined,
    retiredOrcaSessionId: undefined,
    lastSendRequestId: undefined,
    retiredSessionId: undefined,
    terminalHandle: isChat ? undefined : terminalValue,
    paneKey: undefined,
    sessionId: sessionValue,
    agent: agentValue,
    retiredTerminalHandle: undefined,
  });
  let identity: Partial<OrcaWakeTarget>;
  if (addedOrChanged) {
    const handleBelongsToPrevious = nextConfiguredHandle !== undefined &&
      (nextConfiguredHandle === existing?.terminalHandle || handleUnchangedSinceConfig);
    const sameExistingSession = isChat
      ? existing?.orcaSessionId === nextConfiguredSession
      : existing?.sessionId === nextConfiguredSession;
    identity = compatible && sameExistingSession
      ? preserved
      : resetIdentity(
          nextConfiguredSession,
          input.configuredAgent ?? (sameWorkspace && sameAgent && sameSurface ? existing?.agent : undefined),
          handleBelongsToPrevious ? undefined : nextConfiguredHandle,
        );
    identity = { ...identity, configuredSessionId: nextConfiguredSession };
  } else if (removed) {
    const matchesPrevSession = isChat
      ? existing?.orcaSessionId === prevConfiguredSession
      : existing?.sessionId === prevConfiguredSession;
    identity = matchesPrevSession || !compatible
      ? resetIdentity(undefined, input.configuredAgent ?? (compatible ? existing?.agent : undefined), nextConfiguredHandle)
      : preserved;
    identity = { ...identity, configuredSessionId: undefined, retiredSessionId: undefined };
  } else if (unchangedConfigured) {
    identity = compatible
      ? { ...preserved, retiredSessionId: existing?.retiredSessionId }
      : resetIdentity(nextConfiguredSession, input.configuredAgent, nextConfiguredHandle);
    identity = { ...identity, configuredSessionId: nextConfiguredSession };
  } else {
    identity = compatible
      ? { ...preserved, configuredSessionId: input.hasTopicBinding ? undefined : existing?.configuredSessionId }
      : { ...resetIdentity(undefined, input.configuredAgent, nextConfiguredHandle), configuredSessionId: undefined };
  }
  const clearLaunchConfig = !input.authoritativeConfig && input.configuredInteractiveCommand === undefined && input.configuredResumeCommand === undefined &&
    (existing?.interactiveCommand !== undefined || existing?.resumeCommand !== undefined) &&
    !isOrcaLaunchConfigCompatible({ agent: identity.agent, previousAgent: existing?.agent,
      interactiveCommand: existing?.interactiveCommand, resumeCommand: existing?.resumeCommand });
  return orcaWakeTargetPatch({
    driver: 'orca-terminal', ...identity,
    targetBot: nextTargetBot,
    ...(nextTargetBot ? { workspacePath: sameTargetBot ? existing?.workspacePath : undefined } : {}),
    worktreeId: persistedWorktreeId,
    configuredTerminalHandle: isChat
      ? undefined
      : (input.hasTopicBinding || nextConfiguredHandle !== undefined ? nextConfiguredHandle : existing?.configuredTerminalHandle),
    ...(isChat ? { interactiveCommand: undefined, resumeCommand: undefined } : { ...commandPatch, ...resumeCommandPatch }),
    ...(clearLaunchConfig ? { interactiveCommand: undefined, resumeCommand: undefined } : {}),
  });
}

/** Persist custody before any terminal/chat creation or shell bootstrap, including their unknown outcomes. */
export async function launchFencedOrcaWorkspaceTerminal(
  store: MailboxStore,
  runner: CommandRunner,
  mailboxId: string,
  options: {
    command: string;
    workspacePath: string;
    worktreeId?: string;
    persistResolvedWorkspace?: boolean;
    agent?: WakeTargetState['agent'];
    surface?: OrcaSurface;
    interactiveCommand?: string;
    resumeCommand?: string;
    sessionId?: string;
    signal?: AbortSignal;
    now?: number;
    resetCompletedWaves?: boolean;
    expectedRevision?: number;
    shellTerminalHandle?: string;
  },
) {
  const isChat = options.surface === 'chat';
  const resumeSessionId = options.resetCompletedWaves ? undefined : options.sessionId;
  const expectedRevision = options.expectedRevision ?? store.getWakeTarget(mailboxId)?.bindingRevision ?? 0;
  let launchFenced = false;
  let deliveryToken: string | undefined;
  try {
    const useNativeLaunch = !isChat && !options.shellTerminalHandle && canUseNativeOrcaAgentLaunch({
      agent: options.agent, interactiveCommand: options.interactiveCommand, resumeCommand: options.resumeCommand, sessionId: resumeSessionId,
    });
    const launchCommand = isChat || useNativeLaunch
      ? undefined
      : buildOrcaAgentLaunchCommand({ ...options, sessionId: resumeSessionId });
    const fence = store.tryBeginWakeDelivery(mailboxId, expectedRevision);
    if (fence.kind !== 'fenced') {
      return {
        committed: false as const, handle: '', orcaSessionId: undefined as string | undefined,
        paneKey: undefined as string | undefined, raw: undefined, target: readOrcaWakeTarget(store.getWakeTarget(mailboxId)!),
      };
    }
    const fenced = fence.target;
    deliveryToken = fence.deliveryToken;
    launchFenced = true;
    const retiredCompletedWaves = fenced.completedWaves;
    let handle = '';
    let orcaSessionId: string | undefined;
    let paneKey: string | undefined;
    let raw: unknown;
    if (isChat) {
      const launched = await launchNativeOrcaAgentChat(runner, options.command, options.workspacePath, options.signal, {
        agent: options.agent, worktreeId: options.worktreeId,
      });
      orcaSessionId = launched.orcaSessionId;
      paneKey = launched.paneKey;
      raw = launched.raw;
    } else if (options.shellTerminalHandle) {
      await sendOrcaTerminalText(runner, options.command, options.shellTerminalHandle, launchCommand!, {
        cwd: options.workspacePath, signal: options.signal,
      });
      handle = options.shellTerminalHandle;
    } else if (useNativeLaunch) {
      ({ handle, raw } = await launchNativeOrcaAgentTerminal(runner, options.command, options.workspacePath, options.signal, {
        agent: options.agent, worktreeId: options.worktreeId,
      }));
    } else {
      ({ handle, raw } = await spawnOrcaWorkspaceTerminal(runner, options.command, options.workspacePath, options.signal, {
        ...options, sessionId: resumeSessionId,
      }));
    }
    const settled = store.commitWakeLaunch(mailboxId, fenced.bindingRevision ?? 0, current =>
      buildLaunchedOrcaWakeTargetPatch(mailboxId, current, {
        ...(isChat
          ? { orcaSessionId, paneKey, ...(options.persistResolvedWorkspace ? { worktreeId: options.worktreeId, workspacePath: options.workspacePath } : {}) }
          : { handle }),
        resetCompletedWaves: options.resetCompletedWaves,
        retiredCompletedWaves,
      }));
    return { handle, orcaSessionId, paneKey, raw, ...settled, target: readOrcaWakeTarget(settled.target) };
  } catch (error) {
    if (launchFenced) {
      const current = store.getWakeTarget(mailboxId);
      if (!current?.deliveryInDoubt) {
        throw new SettledWakeLaunchError(
          (current?.bindingRevision ?? 0) === expectedRevision
            ? 'Wake fence already cleared'
            : 'Wake launch superseded by a newer binding',
        );
      }
    }
    if (error instanceof OrcaWorktreeSelectorAmbiguousError) {
      const deferred = store.deferWakeAttempt(mailboxId, expectedRevision, error, options.now, {}, undefined, deliveryToken);
      if (deferred.superseded) throw new SettledWakeLaunchError('Wake launch superseded by a newer binding');
      throw error;
    }
    if (
      error instanceof CommandNotStartedError ||
      error instanceof OrcaTerminalLaunchRejectedError ||
      error instanceof OrcaTerminalSendRefusedError
    ) {
      const deferred = store.deferWakeAttempt(mailboxId, expectedRevision, error, options.now, {}, undefined, deliveryToken);
      if (deferred.superseded) throw new SettledWakeLaunchError('Wake launch superseded by a newer binding');
    } else {
      store.parkWakeDelivery(mailboxId, error, deliveryToken);
    }
    throw new SettledWakeLaunchError(String(error), { cause: error });
  }
}

function retirePendingOrcaDisplayName(
  store: MailboxStore,
  mailboxId: string,
  current: WakeTargetState | undefined,
  expectedDisplayName: string | undefined,
): void {
  if (!current || expectedDisplayName === undefined || current.driver !== 'orca-terminal') return;
  if (readOrcaDriverConfig(current).workspaceDisplayName !== expectedDisplayName) return;
  store.updateWakeDriverConfigIfCurrent(mailboxId, current.bindingRevision ?? 0, {
    workspaceDisplayName: undefined,
  });
}

/**
 * Single pre-pointer owner for worktree metadata (`--display-name` and/or `--comment`) and
 * CAS-clearing one-shot `workspaceDisplayName` before the first pointer reaches the agent.
 */
export async function applyOrcaWorkspaceMetadata(
  store: MailboxStore,
  runner: CommandRunner,
  mailboxId: string,
  expectedRevision: number,
  options: {
    command: string;
    workspacePath?: string;
    worktreeId?: string;
    comment?: string;
    displayName?: string;
    cwd?: string;
    signal?: AbortSignal;
  },
): Promise<{ superseded: boolean; revision: number; target?: WakeTargetState; warning?: string; error?: unknown }> {
  const displayName = normalizeOrcaWorkspaceDisplayName(options.displayName);
  const comment = options.comment;
  if (!displayName && !comment) return { superseded: false, revision: expectedRevision };
  try {
    await setOrcaWorkspaceMetadata(
      runner,
      options.command,
      options.workspacePath,
      { comment, displayName },
      { cwd: options.cwd ?? options.workspacePath, worktreeId: options.worktreeId, signal: options.signal },
    );
  } catch (error) {
    return { superseded: false, revision: expectedRevision, warning: String(error), error };
  }
  if (!displayName) return { superseded: false, revision: expectedRevision };
  const updated = store.updateWakeDriverConfigIfCurrent(mailboxId, expectedRevision, { workspaceDisplayName: undefined });
  return { superseded: updated.superseded, revision: updated.target.bindingRevision ?? expectedRevision, target: updated.target };
}

/**
 * Single owner for the spawned session's initial queued wake. Immediately delegates queueing to
 * Orca (`orca agent send` for chat, `orca orchestration send --from dealer --delivery queue` for
 * terminals). Only the send crosses the external boundary and can create an unknown-outcome fence.
 */
export async function deliverSpawnedOrcaTerminalWakeup(
  store: MailboxStore,
  runner: CommandRunner,
  mailboxId: string,
  options: { signal?: AbortSignal; now?: number } = {},
): Promise<{ pointer?: string; terminalHandle?: string; orcaSessionId?: string; sent: boolean }> {
  const now = options.now ?? Date.now();
  let deliveryBegun = false;
  let deliveryToken: string | undefined;
  let expectedRevision = 0;
  let terminalHandle: string | undefined;
  let orcaSessionId: string | undefined;
  let pendingDisplayName: string | undefined;
  try {
    const state = store.getWakeTarget(mailboxId);
    expectedRevision = state?.bindingRevision ?? 0;
    const target = state ? readOrcaWakeTarget(state) : undefined;
    pendingDisplayName = target?.workspaceDisplayName;
    const isChat = effectiveOrcaSurface(target) === 'chat';
    if (isChat) {
      orcaSessionId = normalizeOrcaSessionId(target?.orcaSessionId);
      if (!target || !orcaSessionId) throw new Error(`Orca chat wake target missing orcaSessionId: ${mailboxId}`);
    } else {
      if (!target?.terminalHandle) throw new Error(`Orca terminal wake target missing handle: ${mailboxId}`);
      terminalHandle = target.terminalHandle;
    }
    const targetRef = isChat ? { orcaSessionId } : { terminalHandle };
    const command = target.orcaCommand ?? 'orca';
    const preview = store.check({ mailboxId, peek: true });
    const pointer = buildWakeupPointer(mailboxId, target, preview);
    if (!pointer) {
      store.completeWakeDelivery(mailboxId, maxPreviewSequence(preview), {}, undefined, expectedRevision);
      return { ...targetRef, sent: false };
    }
    const deliveredSequence = maxPreviewSequence(preview);
    const pinnedSession = pinnedOrcaDeliverySession(target, terminalHandle, orcaSessionId);
    const fence = store.tryBeginWakeDelivery(mailboxId, expectedRevision, { deliveredSequence, pinnedSession });
    if (fence.kind !== 'fenced') return { ...targetRef, sent: false };
    deliveryBegun = true;
    deliveryToken = fence.deliveryToken;
    let sentRequestId: string | undefined;
    if (isChat) {
      const sent = await sendOrcaChatMessage(runner, command, orcaSessionId!, pointer, {
        cwd: target.workspacePath, worktreeId: target.worktreeId, signal: options.signal,
      });
      sentRequestId = sent.requestId;
    } else {
      await sendOrcaOrchestrationWakeup(runner, command, terminalHandle!, `Dealer wakeup (${mailboxId})`, pointer, {
        cwd: target.workspacePath, worktreeId: target.worktreeId, signal: options.signal,
      });
    }
    const patchDriverConfig: Partial<OrcaTerminalDriverConfig> = {
      ...(sentRequestId ? { lastSendRequestId: sentRequestId } : {}),
      ...(target.workspaceDisplayName !== undefined ? { workspaceDisplayName: undefined } : {}),
    };
    const completed = store.completeWakeDelivery(
      mailboxId,
      deliveredSequence,
      Object.keys(patchDriverConfig).length > 0 ? { driverConfig: patchDriverConfig } : {},
      pinnedSession,
      expectedRevision,
    );
    return { pointer, ...targetRef, sent: !completed.superseded };
  } catch (error) {
    const current = store.getWakeTarget(mailboxId);
    if (deliveryBegun && !current?.deliveryInDoubt) {
      const currentCfg = current?.driver === 'orca-terminal' ? readOrcaDriverConfig(current) : undefined;
      const sameTarget = orcaSessionId
        ? normalizeOrcaSessionId(currentCfg?.orcaSessionId) === orcaSessionId
        : currentCfg?.terminalHandle === terminalHandle;
      const confirmed = current?.bindingRevision === expectedRevision || sameTarget;
      if (confirmed) retirePendingOrcaDisplayName(store, mailboxId, current, pendingDisplayName);
      return {
        ...(terminalHandle ? { terminalHandle } : {}),
        ...(orcaSessionId ? { orcaSessionId } : {}),
        sent: confirmed,
      };
    }
    if (deliveryBegun) {
      settleOrcaWakeDeliveryFailure(store, mailboxId, error, now, expectedRevision, deliveryToken);
    } else if (!current?.deliveryInDoubt) {
      store.deferWakeAttempt(mailboxId, expectedRevision, error, now);
    }
    throw error;
  }
}

function pinnedOrcaDeliverySession(target: OrcaWakeTarget, terminalHandle?: string, orcaSessionId?: string) {
  if (target.rotateAfterWaves === undefined) return undefined;
  if (effectiveOrcaSurface(target) === 'chat') {
    const sid = normalizeOrcaSessionId(orcaSessionId ?? target.orcaSessionId);
    if (!sid) return undefined;
    const sameSession = !target.orcaSessionId || normalizeOrcaSessionId(target.orcaSessionId) === sid;
    return {
      sessionMailboxId: orcaChatMailboxId(sid),
      driver: 'orca-terminal',
      driverConfig: { surface: 'chat', orcaSessionId: sid },
      ...(!sameSession && { omitSourceDriverConfig: ['sessionId', 'paneKey', 'lastSendRequestId'] }),
      unsetDriverConfig: ['configuredSessionId', 'configuredTerminalHandle', 'retiredSessionId', 'retiredTerminalHandle', 'retiredOrcaSessionId', 'terminalHandle'],
    };
  }
  if (!terminalHandle) return undefined;
  const sameHandle = !target.terminalHandle || target.terminalHandle === terminalHandle;
  return {
    sessionMailboxId: `terminal:${terminalHandle}`,
    driver: 'orca-terminal',
    driverConfig: { terminalHandle },
    ...(!sameHandle && { omitSourceDriverConfig: ['sessionId', 'paneKey'] }),
    unsetDriverConfig: ['configuredSessionId', 'configuredTerminalHandle', 'retiredSessionId', 'retiredTerminalHandle'],
  };
}

export function pinOrcaTerminalSessionMailbox(
  store: MailboxStore,
  mailboxId: string,
  terminalHandle?: string,
  options: { inferredCallerMailboxId?: string; orcaSessionId?: string } = {},
): string {
  const id = normalizeMailboxId(mailboxId);
  const chatSessionId = normalizeOrcaSessionId(options.orcaSessionId);
  const handle = terminalHandle?.trim();
  if (!handle && !chatSessionId) return id;
  const target = store.getWakeTarget(id);
  let rotatingOwner = target?.driver === 'orca-terminal' && target.rotateAfterWaves !== undefined ? target : undefined;
  if (!rotatingOwner && chatSessionId && (id === options.inferredCallerMailboxId || id === orcaChatMailboxId(chatSessionId) || id.startsWith('worktree:'))) {
    rotatingOwner = store.listWakeTargets().find(item => {
      if (item.driver !== 'orca-terminal' || item.rotateAfterWaves === undefined) return false;
      const cfg = readOrcaDriverConfig(item);
      return effectiveOrcaSurface(cfg) === 'chat' && normalizeOrcaSessionId(cfg.orcaSessionId) === chatSessionId;
    });
  } else if (!rotatingOwner && handle && id === options.inferredCallerMailboxId && id.startsWith('worktree:')) {
    rotatingOwner = store.listWakeTargets().find(item => item.driver === 'orca-terminal' && item.rotateAfterWaves !== undefined
      && readOrcaDriverConfig(item).terminalHandle === handle);
  }
  const pinnedSession = rotatingOwner && pinnedOrcaDeliverySession(
    readOrcaWakeTarget(rotatingOwner),
    handle,
    chatSessionId,
  );
  if (!pinnedSession || !rotatingOwner) return id;
  // The live target can be advertised as a reply address. Wake completion pins committed routes.
  return store.pinSessionMailbox(rotatingOwner.mailboxId, pinnedSession.sessionMailboxId, pinnedSession);
}

export function orcaSessionMailboxIdFor(target: WakeTargetState): string | undefined {
  if (target.rotateAfterWaves === undefined) return undefined;
  const cfg = readOrcaDriverConfig(target);
  if (effectiveOrcaSurface(cfg) === 'chat') {
    const sid = normalizeOrcaSessionId(cfg.orcaSessionId);
    return sid ? orcaChatMailboxId(sid) : undefined;
  }
  const handle = cfg.terminalHandle?.trim();
  return handle ? `terminal:${handle}` : undefined;
}

class OrcaWakeDelivery {
  private readonly store: MailboxStore;
  private readonly runner: CommandRunner;
  private readonly command: string;
  private readonly idleCheck?: () => Promise<OrcaIdleResult>;
  private readonly now: () => number;
  private readonly report: (error: unknown) => void;

  constructor(context: Pick<WakeupDriverContext, 'store' | 'now' | 'reportError'>, options: OrcaWakeupDriverOptions) {
    this.store = context.store;
    this.now = context.now;
    this.report = context.reportError;
    this.runner = options.commandRunner ?? runCommand;
    this.command = options.orcaCommand ?? 'orca';
    this.idleCheck = options.idleCheck;
  }

  private isFixedBotTarget(target: OrcaWakeTarget): boolean {
    return Boolean(target.targetBot?.trim()) && target.rotateAfterWaves === undefined && !isPinnedOrcaChat(target);
  }

  private applyBotWorkspace(target: OrcaWakeTarget, bot?: ResolvedOrcaBot): OrcaWakeTarget {
    return bot ? { ...target, surface: 'chat', worktreeId: bot.worktreeId, workspacePath: bot.workspacePath, agent: target.agent ?? bot.agent } : target;
  }

  private async resolveBotScope(
    target: OrcaWakeTarget, excludedChatSessionIds: Set<string>, advisory: boolean, signal?: AbortSignal,
  ) {
    const bot = await resolveOrcaBot(this.runner, target.orcaCommand ?? this.command, target.targetBot!.trim(), { advisory, signal });
    if (bot.paused) return { target, bot, pausedReason: `Orca bot ${bot.name} is paused` };
    const nextTarget = this.applyBotWorkspace(target, bot);
    if (bot.homeChatId && !this.isFixedBotTarget(nextTarget) && !isPinnedOrcaChat(nextTarget)) {
      excludedChatSessionIds.add(bot.homeChatId);
    }
    return { target: nextTarget, bot, pausedReason: undefined as string | undefined };
  }

  private async probeTerminalWithoutWorkspace(
    command: string, terminalHandle: string, agent: SupportedOrcaAgent | undefined, excludedHandles: ReadonlySet<string>,
  ): Promise<OrcaIdleResult & { gone?: true }> {
    const terminal = await readOrcaTerminal(this.runner, command, terminalHandle);
    if (!terminal) return { idle: true };
    const worktreePath = typeof terminal.worktreePath === 'string' ? terminal.worktreePath.trim() : undefined;
    if (worktreePath) {
      const worktreeId = typeof terminal.worktreeId === 'string' ? normalizeOrcaWorktreeId(terminal.worktreeId) : undefined;
      return checkOrcaWorkspaceIdle(this.runner, command, worktreePath, undefined, {
        worktreeId, targetTerminalHandle: terminalHandle, agent, excludedHandles, advisory: true, throwOnProbeError: true,
      });
    }
    if (terminal.connected !== true || terminal.writable === false) {
      return { idle: false, reason: 'Terminal is disconnected or not writable' };
    }
    return { idle: true };
  }

  async probe(context: WakeupProbeContext): Promise<SlotProbeResult> {
    const { mailboxId, hasPendingWave } = context;
    try {
      const preview: MailboxCheckResult = { mailboxId, deliveryId: null, redelivered: false, newerQueuedCount: 0, items: [] };
      let { target, excludedHandles, excludedChatSessionIds, dedicatedTab } = this.scopeWakeTarget(
        mailboxId, readOrcaWakeTarget(context.target), hasPendingWave ? undefined : preview,
      );
      let bot: ResolvedOrcaBot | undefined;
      if (target.targetBot?.trim() && !this.idleCheck) {
        const resolved = await this.resolveBotScope(target, excludedChatSessionIds, true);
        if (resolved.pausedReason) return { busy: true, ready: false, reason: resolved.pausedReason };
        target = resolved.target;
        bot = resolved.bot;
      }
      if (hasPendingWave) return await this.probeLeasedWave(target, excludedHandles, excludedChatSessionIds, bot);

      const command = target.orcaCommand ?? this.command;
      const retired = effectiveOrcaSurface(target) === 'chat' ? undefined : target.retiredTerminalHandle?.trim();
      if (needsSessionRotation(target, preview) && retired && retired !== target.terminalHandle?.trim() &&
        target.workspacePath && !this.idleCheck) {
        const activeClaims = claimedOrcaTerminals(this.store, mailboxId, target, { includeRetired: false }).handles;
        if (!activeClaims.has(retired)) {
          const retiredIdle = await checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
            worktreeId: target.worktreeId, targetTerminalHandle: null, retiringTerminalHandle: retired, agent: target.agent, excludedHandles,
            advisory: true, throwOnProbeError: true,
          });
          if (!retiredIdle.idle) return { busy: true, ready: false, reason: retiredIdle.reason ?? 'Retired terminal is busy' };
        }
      }

      const idle = !this.idleCheck && target.driver === 'orca-run'
        ? await this.probeOrcaRunActivity(target, command, excludedHandles)
        : await this.probeSlotIdle(target, preview, dedicatedTab, excludedHandles, excludedChatSessionIds, bot);
      if (!idle.idle && idle.reason === 'Workspace not found' && !this.idleCheck &&
        target.driver === 'orca-terminal' && target.autoCreateWorkspace === true) {
        if (!target.repoRoot?.trim()) throw new Error('Creating a fixed Orca workspace requires a receiver-local repoRoot');
        if (await this.canProvisionMissingWorkspace(target, command)) return { busy: false, ready: true };
      }
      return idle.idle ? { busy: false, ready: true } : { busy: true, ready: false, reason: idle.reason };
    } catch (error) {
      if (error instanceof OrcaWorktreeSelectorAmbiguousError || error instanceof OrcaWorktreeBindingMismatchError || error instanceof OrcaBotNotFoundError) {
        return { busy: true, ready: false, reason: error.message };
      }
      this.report(error);
      return { busy: true, ready: false, reason: String(error) };
    }
  }

  private async probeSlotIdle(
    target: OrcaWakeTarget,
    preview: MailboxCheckResult,
    dedicatedTab: boolean,
    excludedHandles: ReadonlySet<string>,
    excludedChatSessionIds: ReadonlySet<string>,
    resolvedBot?: ResolvedOrcaBot,
  ): Promise<OrcaIdleResult> {
    if (this.idleCheck) return this.idleCheck();
    const command = target.orcaCommand ?? this.command;
    const isChat = target.driver === 'orca-terminal' && effectiveOrcaSurface(target) === 'chat';
    if (resolvedBot && isChat) {
      const fixedBot = this.isFixedBotTarget(target);
      if (fixedBot || isPinnedOrcaChat(target)) {
        const botChatId = fixedBot ? resolvedBot.homeChatId : pinnedOrcaChatSessionId(target);
        if (!botChatId) {
          return { idle: false, reason: fixedBot ? `Orca bot ${resolvedBot.name} has no open Home Chat` : 'Invalid pinned Orca bot chat session ID' };
        }
        if (excludedChatSessionIds.has(botChatId)) return { idle: false, reason: `Chat session ${botChatId} is claimed by another mailbox` };
        const chats = await listOrcaWorkspaceChats(this.runner, command, resolvedBot.workspacePath, resolvedBot.workspacePath, undefined, true, resolvedBot.worktreeId);
        const mounted = chats.some(chat => chat.orcaSessionId === botChatId);
        if (!mounted && !fixedBot && !resolvedBot.openChats.some(chat => chat.id === botChatId)) {
          const allChats = await listAllOrcaBotChats(this.runner, command, resolvedBot.name, { cwd: resolvedBot.workspacePath, advisory: true });
          if (!allChats.some(chat => chat.id === botChatId)) return { idle: false, reason: `Orca bot chat ${botChatId} not found` };
        }
        const samePane = botChatId === normalizeOrcaSessionId(target.orcaSessionId) ? target.paneKey : undefined;
        return checkOrcaChatWorkspaceIdle(this.runner, command, resolvedBot.workspacePath, undefined, {
          worktreeId: resolvedBot.worktreeId,
          targetSessionId: mounted ? botChatId : null,
          ...(mounted ? { targetPaneKey: samePane, pinnedConfiguredSession: true } : { retiringSessionId: botChatId, retiringPaneKey: samePane }),
          agent: target.agent, excludedSessionIds: excludedChatSessionIds, excludedHandles, advisory: true, throwOnProbeError: true,
        });
      }
    }
    if (target.workspacePath && target.worktreeId) {
      await assertOrcaWorktreeBindingMatches(this.runner, command, target.workspacePath, target.worktreeId, undefined, true);
    }
    const rotating = needsSessionRotation(target, preview);
    if (isChat) {
      const pinnedChat = isPinnedOrcaChat(target);
      const activeChatId = pinnedOrcaChatSessionId(target) ?? normalizeOrcaSessionId(target.orcaSessionId);
      if (!target.workspacePath) {
        return activeChatId
          ? probeOrcaChatIdle(this.runner, command, activeChatId, undefined, undefined, { throwOnProbeError: true })
          : { idle: false, reason: 'Authoritative chat idle check required' };
      }
      let opensTab = rotating || (!pinnedChat && !activeChatId && dedicatedTab);
      let verifyAbsentForRecovery = false;
      if (!opensTab && !pinnedChat && activeChatId) {
        if (excludedChatSessionIds.has(activeChatId)) return { idle: false, reason: `Chat session ${activeChatId} is claimed by another mailbox` };
        const chats = await listOrcaWorkspaceChats(this.runner, command, target.workspacePath, target.workspacePath, undefined, true, target.worktreeId).catch(() => undefined);
        if (chats && !chats.some(chat => chat.orcaSessionId === activeChatId)) {
          if (resolvedBot && resolvedBot.openChats.some(chat => chat.id === activeChatId)) {
            opensTab = true;
          } else {
            const hasReplacement = !dedicatedTab && chats.some(
              chat => !excludedChatSessionIds.has(chat.orcaSessionId) && (!target.agent || !chat.agent || matchesOrcaAgentIdentity(chat.agent, target.agent)),
            );
            if (dedicatedTab || !hasReplacement) { opensTab = true; verifyAbsentForRecovery = true; }
          }
        }
      }
      return checkOrcaChatWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
        worktreeId: target.worktreeId,
        targetSessionId: opensTab ? null : activeChatId,
        targetPaneKey: opensTab ? undefined : target.paneKey,
        pinnedConfiguredSession: pinnedChat,
        retiringSessionId: opensTab ? activeChatId : undefined,
        retiringPaneKey: opensTab ? target.paneKey : undefined,
        verifyAbsentForRecovery,
        agent: target.agent,
        excludedSessionIds: excludedChatSessionIds,
        excludedHandles,
        advisory: true,
        throwOnProbeError: true,
      });
    }
    if (!target.workspacePath) {
      return target.terminalHandle
        ? this.probeTerminalWithoutWorkspace(command, target.terminalHandle, target.agent, excludedHandles)
        : { idle: false, reason: 'Authoritative terminal idle check required' };
    }
    const exclusive = dedicatedTab || Boolean(target.sessionId?.trim());
    let opensTab = rotating || (!target.terminalHandle && !target.paneKey && exclusive);
    let verifyAbsentForRecovery = !rotating && !target.terminalHandle && !target.paneKey && Boolean(target.sessionId?.trim());
    if (!opensTab && (target.terminalHandle || target.paneKey)) {
      const claimedHandle = target.terminalHandle && excludedHandles.has(target.terminalHandle) ? target.terminalHandle : undefined;
      if (claimedHandle) {
        const presence = await inspectOrcaWorkspaceTerminal(this.runner, command, target.workspacePath, claimedHandle, undefined, undefined, true, target.worktreeId);
        if (presence === 'live') return { idle: false, reason: 'Bound terminal is still live' };
        if (presence === 'unusable') return { idle: false, reason: 'Terminal is disconnected or not writable' };
      }
      const unclaimedHandle = claimedHandle ? undefined : target.terminalHandle;
      if (unclaimedHandle || target.paneKey) {
        const presence = await inspectOrcaWorkspaceTerminal(this.runner, command, target.workspacePath, unclaimedHandle, undefined, target.paneKey, true, target.worktreeId)
          .catch(() => 'absent' as const);
        if (presence === 'unusable') return { idle: false, reason: 'Terminal is disconnected or not writable' };
        if (presence === 'absent' && exclusive) { opensTab = true; verifyAbsentForRecovery = true; }
      } else if (exclusive) {
        opensTab = true; verifyAbsentForRecovery = true;
      }
    }
    return checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
      worktreeId: target.worktreeId,
      targetTerminalHandle: opensTab ? null : target.terminalHandle,
      targetPaneKey: opensTab ? undefined : target.paneKey,
      retiringTerminalHandle: opensTab ? target.terminalHandle : undefined,
      retiringPaneKey: opensTab ? target.paneKey : undefined,
      verifyAbsentForRecovery,
      agent: target.agent,
      excludedHandles,
      advisory: true,
      throwOnProbeError: true,
    });
  }

  private async probeLeasedWave(
    target: OrcaWakeTarget,
    excludedHandles: ReadonlySet<string>,
    excludedChatSessionIds: ReadonlySet<string>,
    resolvedBot?: ResolvedOrcaBot,
  ): Promise<SlotProbeResult> {
    const quiescent = { busy: false, ready: false, reason: 'quiescent_leased_wave' };
    const unbound = { busy: false, ready: false, reason: 'unbound_leased_wave' };
    const waveActivity = (idle: OrcaIdleResult): SlotProbeResult => ({
      busy: !idle.idle, ready: false, reason: idle.reason ?? (idle.idle ? quiescent.reason : undefined),
    });
    if (this.idleCheck) return waveActivity(await this.idleCheck());
    const command = target.orcaCommand ?? this.command;
    const { workspacePath, worktreeId, terminalHandle, paneKey, agent } = target;
    if (target.driver === 'orca-run') {
      return waveActivity(await this.probeOrcaRunActivity(target, command, excludedHandles));
    }
    if (effectiveOrcaSurface(target) === 'chat') {
      const chatSessionId = normalizeOrcaSessionId(
        target.orcaSessionId ?? target.configuredSessionId ?? (this.isFixedBotTarget(target) ? resolvedBot?.homeChatId : undefined),
      );
      if (!workspacePath) {
        return chatSessionId
          ? waveActivity(await probeOrcaChatIdle(this.runner, command, chatSessionId, undefined, undefined, { throwOnProbeError: true }))
          : unbound;
      }
      if (!chatSessionId && !paneKey) return unbound;
      if (worktreeId) await assertOrcaWorktreeBindingMatches(this.runner, command, workspacePath, worktreeId, undefined, true);
      const chats = await listOrcaWorkspaceChats(this.runner, command, workspacePath, workspacePath, undefined, true, worktreeId);
      const liveChat = chatSessionId ? chats.find(chat => chat.orcaSessionId === chatSessionId) : undefined;
      const idle = await checkOrcaChatWorkspaceIdle(this.runner, command, workspacePath, undefined, {
        worktreeId,
        targetSessionId: liveChat ? chatSessionId : null,
        ...(liveChat
          ? { targetPaneKey: paneKey ?? liveChat.paneKey, pinnedConfiguredSession: isPinnedOrcaChat(target) }
          : { retiringSessionId: chatSessionId, retiringPaneKey: paneKey }),
        agent, excludedSessionIds: excludedChatSessionIds, excludedHandles, advisory: true, throwOnProbeError: true,
      });
      return liveChat ? waveActivity(idle) : { busy: !idle.idle, ready: false, reason: idle.idle ? 'chat_gone' : idle.reason };
    }
    if (!workspacePath) {
      if (!terminalHandle) return unbound;
      return waveActivity(await this.probeTerminalWithoutWorkspace(command, terminalHandle, agent, excludedHandles));
    }
    if (!terminalHandle && !paneKey) return unbound;
    if (worktreeId) await assertOrcaWorktreeBindingMatches(this.runner, command, workspacePath, worktreeId, undefined, true);
    const presence = await inspectOrcaWorkspaceTerminal(this.runner, command, workspacePath, terminalHandle, undefined, paneKey, true, worktreeId);
    if (presence === 'unusable') return { busy: true, ready: false, reason: 'Terminal is disconnected or not writable' };
    const idle = await checkOrcaWorkspaceIdle(this.runner, command, workspacePath, undefined, {
      worktreeId,
      targetTerminalHandle: presence === 'live' ? terminalHandle : null,
      ...(presence === 'live' ? { targetPaneKey: paneKey } : { retiringTerminalHandle: terminalHandle, retiringPaneKey: paneKey }),
      agent, excludedHandles, advisory: true, throwOnProbeError: true,
    });
    return presence === 'live' ? waveActivity(idle) : { busy: !idle.idle, ready: false, reason: idle.idle ? 'terminal_gone' : idle.reason };
  }

  private async probeOrcaRunActivity(
    target: OrcaWakeTarget,
    command: string,
    excludedHandles: ReadonlySet<string>,
  ): Promise<OrcaIdleResult> {
    const { workspacePath, worktreeId, terminalHandle, paneKey, agent } = target;
    if (workspacePath) {
      const workspace = await checkOrcaWorkspaceIdle(this.runner, command, workspacePath, undefined, {
        worktreeId, targetTerminalHandle: terminalHandle, targetPaneKey: paneKey, agent, excludedHandles, advisory: true, throwOnProbeError: true,
      });
      if (!workspace.idle) return workspace;
    }
    const runId = target.runId?.trim();
    if (!runId) return { idle: false, reason: 'orca-run target requires runId' };

    const settledStates = new Set(['succeeded', 'failed', 'cancelled', 'abandoned']);
    const seenCursors = new Set<string>();
    let cursor: string | undefined;
    do {
      const listed = await checkedCommand(this.runner, {
        command,
        args: ['orchestration', 'worker-list', '--run', runId, ...(cursor ? ['--cursor', cursor] : []), '--json'],
        cwd: workspacePath && (this.runner !== runCommand || existsSync(workspacePath)) ? workspacePath : undefined,
      });
      const inventory = JSON.parse(listed.stdout);
      if (inventory?.ok !== true || !Array.isArray(inventory.result?.workers)) {
        throw new Error('Invalid Orca run worker inventory');
      }
      const workers: { outcome?: unknown; state?: unknown }[] = inventory.result.workers;
      if (workers.some(worker => worker.outcome === 'in_progress' || !settledStates.has(String(worker.state ?? '')))) {
        return { idle: false, reason: 'Orca run has active workers' };
      }
      cursor = inventory.result.nextCursor;
      if (cursor !== undefined) {
        if (typeof cursor !== 'string' || !cursor || seenCursors.has(cursor)) {
          throw new Error('Invalid Orca run worker inventory cursor');
        }
        seenCursors.add(cursor);
      }
    } while (cursor);

    if (workspacePath) return { idle: true };
    let coordinatorHandle = terminalHandle?.trim();
    if (!coordinatorHandle) {
      const shown = await checkedCommand(this.runner, {
        command, args: ['orchestration', 'run-show', '--id', runId, '--full', '--json'],
      });
      const metadata = JSON.parse(shown.stdout);
      if (metadata?.ok !== true) throw new Error('Invalid Orca run metadata');
      const handle = metadata.result?.run?.coordinator_handle;
      coordinatorHandle = typeof handle === 'string' ? handle.trim() : undefined;
    }
    if (!coordinatorHandle) return { idle: false, reason: 'Orca run coordinator activity is unobservable' };
    return this.probeTerminalWithoutWorkspace(command, coordinatorHandle, agent, excludedHandles);
  }

  private async canProvisionMissingWorkspace(target: OrcaWakeTarget, command: string): Promise<boolean> {
    const repoRoot = target.repoRoot;
    if (target.driver !== 'orca-terminal' || !target.workspacePath?.trim() ||
      target.autoCreateWorkspace !== true || !repoRoot?.trim()) return false;
    if (this.runner === runCommand && !existsSync(repoRoot)) return false;
    const rows = await listOrcaWorkspaces(this.runner, command, repoRoot);
    const matching = rows.filter(
      row => typeof row?.path === 'string' && sameCanonicalOrcaWorkspacePath(row.path, target.workspacePath!),
    );
    if (matching.length > 1) {
      throw new OrcaWorktreeSelectorAmbiguousError(buildOrcaWorktreeSelector(target.workspacePath));
    }
    return true;
  }

  private scopeWakeTarget(mailboxId: string, target: OrcaWakeTarget, preview?: MailboxCheckResult) {
    if (target.driver !== 'orca-terminal') {
      return { target, excludedHandles: new Set<string>(), excludedChatSessionIds: new Set<string>(), dedicatedTab: false };
    }
    const dedicatedTab = this.needsDedicatedTab(mailboxId, target);
    const { handles: excludedHandles, chatSessionIds: excludedChatSessionIds, paneClaimed } =
      claimedOrcaTerminals(this.store, mailboxId, target);
    if (effectiveOrcaSurface(target) === 'chat') {
      const boundChatId = normalizeOrcaSessionId(target.orcaSessionId);
      const pinnedChat = isPinnedOrcaChat(target);
      const claimedChat = Boolean(boundChatId && excludedChatSessionIds.has(boundChatId));
      if (claimedChat && (!pinnedChat || (preview && needsSessionRotation(target, preview)))) {
        return {
          target: { ...target, orcaSessionId: undefined, paneKey: undefined },
          excludedHandles,
          excludedChatSessionIds,
          dedicatedTab,
        };
      }
      return { target, excludedHandles, excludedChatSessionIds, dedicatedTab };
    }
    const hasSession = Boolean(target.sessionId?.trim());
    const claimedHandle = target.terminalHandle && excludedHandles.has(target.terminalHandle);
    if ((claimedHandle && (!hasSession || (preview && needsSessionRotation(target, preview)))) ||
      (!target.terminalHandle && !hasSession && paneClaimed)) {
      return {
        target: { ...target, terminalHandle: undefined, paneKey: undefined },
        excludedHandles,
        excludedChatSessionIds,
        dedicatedTab,
      };
    }
    return { target, excludedHandles, excludedChatSessionIds, dedicatedTab };
  }

  private needsDedicatedTab(mailboxId: string, target: OrcaWakeTarget): boolean {
    const explicitPane = effectiveOrcaSurface(target) === 'chat' ? false : Boolean(target.paneKey?.trim());
    if (explicitPane || isDedicatedSpawn(target) || target.rotateAfterWaves !== undefined) return true;
    if (!mailboxId.startsWith('stream:')) return false;
    return baseStreamKeyOf(mailboxId.slice('stream:'.length)) !== undefined ||
      this.store.listWakeTargets().some(item => baseStreamKeyOf(item.mailboxId) === mailboxId);
  }

  private defer(
    _mailboxId: string,
    target: OrcaWakeTarget,
    reason: string,
  ): Extract<WakeupDriverOutcome, { kind: 'defer' }> {
    return { kind: 'defer', reason, expectedRevision: target.bindingRevision ?? 0 };
  }

  private async retireReplacedTerminal(
    mailboxId: string,
    target: OrcaWakeTarget,
    terminalHandle: string | undefined,
    command: string,
    revision: number,
    currentChatId?: string,
    resolvedBot?: ResolvedOrcaBot,
  ): Promise<{
    warning?: string;
    revision: number;
    target?: OrcaWakeTarget;
    parked?: OrcaTerminalCloseRejectedError;
  }> {
    const clearField = (field: 'retiredOrcaSessionId' | 'retiredTerminalHandle'): { revision: number; target?: OrcaWakeTarget } => {
      const updated = this.store.updateWakeDriverConfigIfCurrent(mailboxId, revision, { [field]: undefined });
      if (updated.superseded) return { revision };
      const next = readOrcaWakeTarget(updated.target);
      return { revision: next.bindingRevision ?? revision, target: next };
    };
    if (effectiveOrcaSurface(target) === 'chat') {
      const botName = target.targetBot?.trim();
      const retiredChatId = botName ? normalizeOrcaSessionId(target.retiredOrcaSessionId) : undefined;
      if (!botName || !retiredChatId) return { revision };
      const otherChatClaims = () => claimedOrcaTerminals(this.store, mailboxId, target, { includeRetired: false }).chatSessionIds;
      if (retiredChatId === normalizeOrcaSessionId(currentChatId) || retiredChatId === resolvedBot?.homeChatId || otherChatClaims().has(retiredChatId) || (resolvedBot && !resolvedBot.openChats.some(chat => chat.id === retiredChatId))) {
        return clearField('retiredOrcaSessionId');
      }
      try {
        if (!this.idleCheck) {
          const workspacePath = resolvedBot?.workspacePath ?? target.workspacePath;
          const worktreeId = resolvedBot?.worktreeId ?? target.worktreeId;
          const otherHandles = claimedOrcaTerminals(this.store, mailboxId, target, { includeRetired: false }).handles;
          const idle = workspacePath
            ? await checkOrcaChatWorkspaceIdle(this.runner, command, workspacePath, undefined, {
                worktreeId, targetSessionId: null, retiringSessionId: retiredChatId, agent: target.agent,
                excludedSessionIds: otherChatClaims(), excludedHandles: otherHandles,
              })
            : await probeOrcaChatIdle(this.runner, command, retiredChatId);
          if (!idle.idle) return { revision, warning: idle.reason ?? 'Retired bot chat is busy' };
        }
        if (this.store.getWakeTarget(mailboxId)?.bindingRevision !== revision) return { revision };
        if (otherChatClaims().has(retiredChatId)) return clearField('retiredOrcaSessionId');
        const closed = await closeOrcaBotChat(this.runner, command, botName, retiredChatId, { cwd: resolvedBot?.workspacePath ?? target.workspacePath, worktreeId: resolvedBot?.worktreeId ?? target.worktreeId });
        if (closed.status === 'closed' || closed.status === 'already-closed') return clearField('retiredOrcaSessionId');
        if (isPermanentBotChatCloseRefusal(closed.reason)) return { ...clearField('retiredOrcaSessionId'), warning: `Retired bot chat ${retiredChatId} not closed (${closed.reason ?? 'refused'})` };
        return { revision, warning: `Retired bot chat ${retiredChatId} left open (${closed.reason ?? 'refused'})` };
      } catch (error) {
        this.report(error);
        return { revision, warning: `Retired bot chat close failed (${retiredChatId}): ${error instanceof Error ? error.message : String(error)}` };
      }
    }
    const retiredHandle = target.retiredTerminalHandle?.trim();
    if (!retiredHandle) return { revision };
    const otherClaims = () => claimedOrcaTerminals(this.store, mailboxId, target, { includeRetired: false }).handles;
    if (retiredHandle === terminalHandle?.trim() || otherClaims().has(retiredHandle)) return clearField('retiredTerminalHandle');
    try {
      if (!this.idleCheck) {
        const idle = target.workspacePath
          ? await checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
              worktreeId: target.worktreeId, targetTerminalHandle: null, retiringTerminalHandle: retiredHandle, agent: target.agent,
              excludedHandles: otherClaims(),
            })
          : await this.probeTerminalWithoutWorkspace(command, retiredHandle, target.agent, otherClaims());
        if (!idle.idle) return { revision, warning: idle.reason ?? 'Retired terminal is busy' };
      }
      if (this.store.getWakeTarget(mailboxId)?.bindingRevision !== revision) return { revision };
      if (otherClaims().has(retiredHandle)) return clearField('retiredTerminalHandle');
      await closeOrcaWorkspaceTerminal(this.runner, command, target.workspacePath ?? '', retiredHandle, undefined, target.worktreeId);
      return clearField('retiredTerminalHandle');
    } catch (error) {
      if (error instanceof OrcaTerminalCloseRejectedError) {
        this.store.parkWakeDelivery(mailboxId, error);
        return { parked: error, revision };
      }
      this.report(error);
      return {
        warning: `Retired terminal close failed (${retiredHandle}): ${error instanceof Error ? error.message : String(error)}`,
        revision,
      };
    }
  }

  /** Git changes affect the whole checkout, including sessions outside this slot's wake scope. */
  private async canSyncStandingWorktree(
    mailboxId: string, target: OrcaWakeTarget, command: string, workspacePath: string, revision: number,
    ownHandle?: string,
    ownChatSessionId?: string,
  ): Promise<boolean> {
    const effectiveHandle = ownHandle ?? target.terminalHandle;
    const effectiveChatId = normalizeOrcaSessionId(ownChatSessionId ?? target.orcaSessionId);
    const ownsWorkspace = () => {
      if (this.store.getWakeTarget(mailboxId)?.bindingRevision !== revision) return false;
      const hasObligations = (binding: WakeTargetState, sessionMailboxId?: string): boolean => {
        const obligations = this.store.inspectSlotObligations(binding.mailboxId, { sessionMailboxId });
        return Boolean(obligations.hasPendingWave || obligations.immediateBusyReason);
      };
      return !this.store.listWakeTargets().some(binding => {
        if (binding.mailboxId === mailboxId || binding.driver === 'passive') return false;
        if (binding.driver === 'agent-host') {
          const { workspacePath: path } = readAgentHostDriverConfig(binding);
          return path ? sameCallerWorkspace(workspacePath, path) : hasObligations(binding);
        }
        if (binding.driver !== 'orca-terminal' && binding.driver !== 'orca-run') return hasObligations(binding);
        const { workspacePath: path, terminalHandle, retiredTerminalHandle, orcaSessionId, paneKey } =
          readOrcaDriverConfig(binding);
        if (path && !sameCallerWorkspace(workspacePath, path)) return false;
        const bindingChatId = normalizeOrcaSessionId(orcaSessionId);
        const sharesTab = Boolean(terminalHandle && terminalHandle === effectiveHandle) ||
          Boolean(bindingChatId && bindingChatId === effectiveChatId) ||
          Boolean(paneKey && paneKey === target.paneKey);
        if (!path && !sharesTab && (terminalHandle || bindingChatId || paneKey)) return false;
        const sessionMailboxId = binding.driver === 'orca-terminal' ? orcaSessionMailboxIdFor(binding) : undefined;
        return hasObligations(binding, sessionMailboxId) || Boolean(retiredTerminalHandle?.trim());
      });
    };
    const isChat = effectiveOrcaSurface(target) === 'chat';
    const workspaceIdle = isChat
      ? (await checkOrcaChatWorkspaceIdle(this.runner, command, workspacePath, undefined, {
          worktreeId: target.worktreeId,
          exclusiveChat: true,
          throwOnProbeError: true,
        })).idle
      : (await checkOrcaWorkspaceIdle(this.runner, command, workspacePath, undefined, {
          worktreeId: target.worktreeId,
          exclusiveTerminal: { handle: effectiveHandle, paneKey: target.paneKey },
          throwOnProbeError: true,
        })).idle;
    return ownsWorkspace() && workspaceIdle && ownsWorkspace();
  }

  private async syncStandingWorktree(
    mailboxId: string, target: OrcaWakeTarget, command: string, workspacePath: string, revision: number,
    ownHandle?: string,
    ownChatSessionId?: string,
  ): Promise<void> {
    try {
      await tryFastForwardCleanWorktree(this.runner, workspacePath,
        () => this.canSyncStandingWorktree(mailboxId, target, command, workspacePath, revision, ownHandle, ownChatSessionId));
    } catch (error) {
      this.report(error);
    }
  }

  async run(context: WakeupDriverContext): Promise<WakeupDriverOutcome> {
    const { mailboxId, preview } = context;
    let activeRevision = context.target.bindingRevision ?? 0;
    let deliveryBegun = false;
    let deliveryToken: string | undefined;
    let lastDeliveredSequence: number | undefined;
    let deliveredPendingDisplayName: string | undefined;
    let deliveredTarget: { terminalHandle?: string; orcaSessionId?: string } | undefined;
    try {
      let { target, excludedHandles, excludedChatSessionIds, dedicatedTab } = this.scopeWakeTarget(
        mailboxId, readOrcaWakeTarget(context.target), preview,
      );
      activeRevision = target.bindingRevision ?? 0;
      const command = target.orcaCommand ?? this.command;
      if (this.idleCheck) {
        const idle = await this.idleCheck();
        if (!idle.idle) return this.defer(mailboxId, target, idle.reason ?? 'Workspace is busy');
      }
      let resolvedBot: ResolvedOrcaBot | undefined;
      if (target.targetBot?.trim() && !this.idleCheck) {
        const resolved = await this.resolveBotScope(target, excludedChatSessionIds, false, context.signal);
        if (resolved.pausedReason) return this.defer(mailboxId, target, resolved.pausedReason);
        target = resolved.target;
        resolvedBot = resolved.bot;
      }

      const isChat = target.driver === 'orca-terminal' && effectiveOrcaSurface(target) === 'chat';
      const pinnedChat = isChat && isPinnedOrcaChat(target);
      const fixedBot = Boolean(resolvedBot) && isChat && this.isFixedBotTarget(target);
      const pinnedChatId = isChat ? pinnedOrcaChatSessionId(target) : undefined;
      let warning: string | undefined;
      const appendWarning = (message: string): void => {
        warning = warning === undefined ? message : `${warning}; ${message}`;
      };
      let retirementAttempted = false;
      let worktreeSynced = false;
      let rotated = false;

      const canSyncWorktree = (workspacePath: string | undefined): workspacePath is string =>
        !worktreeSynced && Boolean(workspacePath) && target.driver === 'orca-terminal' &&
        !target.targetBot && !target.worktreeId?.startsWith('folder:') &&
        target.rotateAfterWaves !== undefined && !this.idleCheck;

      const attemptRetirement = async (currentHandle?: string, currentChatId?: string): Promise<{ parked?: OrcaTerminalCloseRejectedError }> => {
        retirementAttempted = true;
        const retirement = await this.retireReplacedTerminal(
          mailboxId, target, currentHandle, command, activeRevision, currentChatId, resolvedBot,
        );
        if (retirement.warning !== undefined) appendWarning(retirement.warning);
        if (retirement.target) target = this.applyBotWorkspace(retirement.target, resolvedBot);
        activeRevision = retirement.revision;
        return { parked: retirement.parked };
      };

      const provisionMissingWorkspace = async (): Promise<WakeupDriverOutcome | undefined> => {
        if (!target.workspacePath) return undefined;
        if (target.autoCreateWorkspace === true) {
          const workspace = await ensureOrcaWorkspace(this.runner, command, {
            workspacePath: target.workspacePath,
            worktreeId: target.worktreeId,
            repoRoot: target.repoRoot,
            comment: target.workspaceComment,
          });
          const workspacePatch: Partial<OrcaRunDriverConfig> = {};
          if (workspace.workspacePath !== target.workspacePath) workspacePatch.workspacePath = workspace.workspacePath;
          const resolvedWorktreeId = normalizeOrcaWorktreeId(workspace.worktreeId);
          if (resolvedWorktreeId && !sameOrcaWorktreeId(resolvedWorktreeId, target.worktreeId)) {
            workspacePatch.worktreeId = resolvedWorktreeId;
          }
          if (Object.keys(workspacePatch).length > 0) {
            const updated = this.store.updateWakeDriverConfigIfCurrent(mailboxId, activeRevision, workspacePatch);
            if (updated.superseded) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
            target = readOrcaWakeTarget(updated.target);
            activeRevision = target.bindingRevision ?? 0;
            ({ target, excludedHandles, excludedChatSessionIds, dedicatedTab } = this.scopeWakeTarget(mailboxId, target, preview));
          }
          return undefined;
        }
        if (!existsSync(target.workspacePath)) {
          return { kind: 'disarm', reason: 'Workspace not found', expectedRevision: activeRevision };
        }
        return this.defer(mailboxId, target, 'Workspace not found');
      };

      const ensureWorkspaceExists = async (): Promise<WakeupDriverOutcome | undefined> => {
        if (this.idleCheck || !target.workspacePath) return undefined;
        if (this.runner === runCommand && !existsSync(target.workspacePath)) {
          return provisionMissingWorkspace();
        }
        const snapshot = await readOrcaWorkspaceSnapshot(this.runner, command, target.workspacePath, context.signal, {
          worktreeId: target.worktreeId,
        });
        if (snapshot.ok) return undefined;
        if (snapshot.idle.reason === 'Workspace not found') return provisionMissingWorkspace();
        return this.defer(mailboxId, target, snapshot.idle.reason ?? 'Workspace is busy');
      };

      const checkLifecycleIdle = async (check: () => Promise<OrcaIdleResult>): Promise<WakeupDriverOutcome | undefined> => {
        if (this.idleCheck) return undefined;
        let idle = await check();
        if (!idle.idle && idle.reason === 'Workspace not found') {
          const missing = await provisionMissingWorkspace();
          if (missing) return missing;
          idle = await check();
        }
        if (!idle.idle) return this.defer(mailboxId, target, idle.reason ?? 'Workspace is busy');
        return undefined;
      };

      const sendPointer = async (dest: {
        terminalHandle?: string;
        orcaSessionId?: string;
        observedPaneKey?: string;
        rebound?: boolean;
      }): Promise<WakeupDriverOutcome> => {
        const { terminalHandle, orcaSessionId, observedPaneKey } = dest;
        let { rebound = false } = dest;
        const storedTarget = this.store.getWakeTarget(mailboxId);
        const storedCfg = storedTarget ? readOrcaDriverConfig(storedTarget) : undefined;
        if (resolvedBot && (storedCfg?.worktreeId !== resolvedBot.worktreeId || storedCfg?.workspacePath !== resolvedBot.workspacePath)) {
          rebound = true;
        }
        if (!retirementAttempted) {
          const pending = await attemptRetirement(terminalHandle, orcaSessionId);
          if (pending.parked) return { kind: 'noop', reason: pending.parked.message };
        }
        const pointer = buildWakeupPointer(mailboxId, target, preview);
        if (!pointer) {
          const completed = this.store.completeWakeDelivery(mailboxId, maxPreviewSequence(preview), {}, undefined, activeRevision);
          if (completed.superseded) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
          return { kind: 'noop', reason: 'Nothing new to deliver' };
        }
        if (!preview.deliveryId && canSyncWorktree(target.workspacePath)) {
          worktreeSynced = true;
          await this.syncStandingWorktree(mailboxId, target, command, target.workspacePath, activeRevision, terminalHandle, orcaSessionId);
        }
        if (target.driver === 'orca-run' && !target.runId) throw new Error('orca-run wake target requires runId');
        if (isChat && !orcaSessionId) throw new Error('orca-terminal chat wake target requires orcaSessionId or workspacePath');
        if (target.driver === 'orca-terminal' && !isChat && !terminalHandle) {
          throw new Error('orca-terminal wake target requires terminalHandle or workspacePath');
        }
        const liveClaims = claimedOrcaTerminals(this.store, mailboxId, target);
        if (isChat && orcaSessionId && liveClaims.chatSessionIds.has(orcaSessionId)) {
          return this.defer(mailboxId, target, 'Orca chat session ownership changed before delivery');
        }
        if (!isChat && target.driver === 'orca-terminal' && terminalHandle && liveClaims.handles.has(terminalHandle)) {
          return this.defer(mailboxId, target, 'Orca terminal ownership changed before delivery');
        }
        if (rebound) {
          const updated = this.store.updateWakeDriverConfigIfCurrent(
            mailboxId,
            activeRevision,
            isChat
              ? { surface: 'chat', orcaSessionId, paneKey: observedPaneKey, ...(resolvedBot ? { worktreeId: resolvedBot.worktreeId, workspacePath: resolvedBot.workspacePath } : {}) }
              : { terminalHandle, paneKey: target.paneKey },
          );
          if (updated.superseded) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
          target = this.applyBotWorkspace(readOrcaWakeTarget(updated.target), resolvedBot);
          activeRevision = updated.target.bindingRevision ?? 0;
        }
        const resolvedComment =
          target.workspaceComment ??
          (!target.targetBot && mailboxId.startsWith('stream:') ? `Dealer: ${mailboxId} pending` : undefined);
        let metadataInitializedBeforePointer = false;
        const pendingDisplayName = target.completedWaves === 0 && !preview.deliveryId
          ? normalizeOrcaWorkspaceDisplayName(target.workspaceDisplayName)
          : undefined;
        if (pendingDisplayName !== undefined) {
          const init = await applyOrcaWorkspaceMetadata(this.store, this.runner, mailboxId, activeRevision, {
            command, workspacePath: target.workspacePath, worktreeId: target.worktreeId,
            comment: resolvedComment, displayName: pendingDisplayName, cwd: target.workspacePath, signal: context.signal,
          });
          if (init.superseded) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
          if (init.warning !== undefined) {
            appendWarning(init.warning);
            this.report(init.error ?? new Error(init.warning));
          }
          if (init.target) target = this.applyBotWorkspace(readOrcaWakeTarget(init.target), resolvedBot);
          activeRevision = init.revision;
          metadataInitializedBeforePointer = true;
        }
        const deliveredSequence = maxPreviewSequence(preview);
        const pinnedSession = pinnedOrcaDeliverySession(target, terminalHandle, orcaSessionId);
        const fence = this.store.tryBeginWakeDelivery(mailboxId, activeRevision, { deliveredSequence, pinnedSession });
        if (fence.kind !== 'fenced') return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
        deliveryBegun = true;
        deliveryToken = fence.deliveryToken;
        lastDeliveredSequence = deliveredSequence;
        deliveredPendingDisplayName = target.workspaceDisplayName;
        deliveredTarget = { terminalHandle, orcaSessionId };
        let sentRequestId: string | undefined;
        if (isChat) {
          const sent = await sendOrcaChatMessage(this.runner, command, orcaSessionId!, pointer, {
            cwd: target.workspacePath, worktreeId: target.worktreeId, signal: context.signal,
          });
          sentRequestId = sent.requestId;
        } else {
          const recipient = target.driver === 'orca-run' ? `run:${target.runId}` : terminalHandle!;
          const sendCwd = target.driver === 'orca-run' && this.runner === runCommand && target.workspacePath && !existsSync(target.workspacePath)
            ? undefined
            : target.workspacePath;
          await sendOrcaOrchestrationWakeup(this.runner, command, recipient, `Dealer wakeup (${mailboxId})`, pointer, {
            cwd: sendCwd, worktreeId: target.worktreeId, signal: context.signal,
          });
        }
        if (!metadataInitializedBeforePointer && resolvedComment !== undefined) {
          try {
            await setOrcaWorkspaceMetadata(this.runner, command, target.workspacePath, { comment: resolvedComment }, {
              worktreeId: target.worktreeId,
            });
          } catch (error) {
            appendWarning(String(error));
            this.report(error);
          }
        }
        const completionDriverPatch: Partial<OrcaTerminalDriverConfig> = {
          ...(isChat
            ? {
                ...(sentRequestId ? { lastSendRequestId: sentRequestId } : {}),
                ...(observedPaneKey && observedPaneKey !== target.paneKey ? { paneKey: observedPaneKey } : {}),
              }
            : {}),
          ...(target.workspaceDisplayName !== undefined ? { workspaceDisplayName: undefined } : {}),
        };
        const completed = this.store.completeWakeDelivery(
          mailboxId,
          deliveredSequence,
          Object.keys(completionDriverPatch).length > 0 ? { driverConfig: completionDriverPatch } : {},
          pinnedSession,
          activeRevision,
        );
        if (completed.superseded) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
        return { kind: 'delivered', pointer, rotated, ...(warning !== undefined ? { warning } : {}) };
      };

      const launchAndSend = async (options: { resetCompletedWaves?: boolean; shellTerminalHandle?: string } = {}): Promise<WakeupDriverOutcome> => {
        const workspacePath = target.workspacePath!;
        if (canSyncWorktree(workspacePath)) {
          worktreeSynced = true;
          await this.syncStandingWorktree(mailboxId, target, command, workspacePath, activeRevision, target.terminalHandle, target.orcaSessionId);
        }
        const spawned = await launchFencedOrcaWorkspaceTerminal(this.store, this.runner, mailboxId, {
          ...(isChat ? { surface: 'chat' as const, persistResolvedWorkspace: Boolean(resolvedBot) } : {
            interactiveCommand: target.interactiveCommand, resumeCommand: target.resumeCommand,
            sessionId: target.sessionId, shellTerminalHandle: options.shellTerminalHandle,
          }),
          command, workspacePath, worktreeId: target.worktreeId, agent: target.agent,
          expectedRevision: activeRevision, signal: context.signal, now: this.now(),
          resetCompletedWaves: options.resetCompletedWaves,
        });
        if (!spawned.committed) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
        target = this.applyBotWorkspace(spawned.target, resolvedBot);
        activeRevision = target.bindingRevision ?? 0;
        if (options.resetCompletedWaves) rotated = true;
        if (isChat && resolvedBot && spawned.orcaSessionId) {
          try {
            await renameOrcaChat(this.runner, command, spawned.orcaSessionId, buildOrcaBotChatTitle(mailboxId, preview), {
              cwd: workspacePath, worktreeId: resolvedBot.worktreeId, signal: context.signal,
            });
          } catch (error) {
            appendWarning(`Orca chat rename failed (${spawned.orcaSessionId}): ${error instanceof Error ? error.message : String(error)}`);
          }
        }
        if (isChat && !target.targetBot) {
          retirementAttempted = true;
        } else {
          const retirement = await attemptRetirement(spawned.handle || undefined, spawned.orcaSessionId);
          if (retirement.parked) return { kind: 'noop', reason: retirement.parked.message };
        }
        if (options.shellTerminalHandle) {
          return this.defer(mailboxId, target, 'Terminal spawned; waiting for agent startup before wakeup');
        }
        return isChat
          ? sendPointer({ orcaSessionId: spawned.orcaSessionId, observedPaneKey: spawned.paneKey })
          : sendPointer({ terminalHandle: spawned.handle });
      };

      const planWithProvision = async <T>(runPlan: () => Promise<T>): Promise<{ outcome?: WakeupDriverOutcome; plan?: T }> => {
        try {
          return { plan: await runPlan() };
        } catch (planError) {
          if (planError instanceof OrcaWorktreeSelectorAmbiguousError || planError instanceof OrcaWorktreeBindingMismatchError) throw planError;
          const missing = await ensureWorkspaceExists();
          if (missing) return { outcome: missing };
          return { plan: await runPlan() };
        }
      };

      const releaseRejectedFence = (): WakeupDriverOutcome | undefined => {
        if (lastDeliveredSequence === undefined || !deliveryToken) {
          deliveryBegun = false;
          deliveryToken = undefined;
          return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
        }
        const released = this.store.releaseRejectedWakeDelivery(mailboxId, activeRevision, lastDeliveredSequence, deliveryToken);
        deliveryBegun = false;
        deliveryToken = undefined;
        lastDeliveredSequence = undefined;
        if (!released.released) {
          return {
            kind: 'noop',
            reason: released.reason === 'settled' ? 'Wake delivery already confirmed by consumer' : 'Wake launch superseded by a newer binding',
          };
        }
        target = this.applyBotWorkspace(readOrcaWakeTarget(released.target), resolvedBot);
        activeRevision = released.revision;
        return undefined;
      };

      // Path 1: Orca Run — direct queued delivery via unified sendOrcaOrchestrationWakeup.
      if (target.driver === 'orca-run') {
        return await sendPointer({});
      }

      // Guard deleted workspace paths before running direct subprocess commands against a nonexistent cwd.
      if (!this.idleCheck && this.runner === runCommand && target.workspacePath && !existsSync(target.workspacePath)) {
        const missing = await ensureWorkspaceExists();
        if (missing) return missing;
      }

      // Path 2: Destructive session rotation — enforce retiring quiescence, launch replacement, close old, then queue send.
      if (needsSessionRotation(target, preview)) {
        if (!target.workspacePath) throw new Error(`Orca session rotation requires a workspacePath: ${mailboxId}`);
        if (!this.idleCheck && target.worktreeId) {
          await assertOrcaWorktreeBindingMatches(this.runner, command, target.workspacePath, target.worktreeId, context.signal, false);
        }
        if (isChat) {
          const retiringSessionId = pinnedChatId ?? normalizeOrcaSessionId(target.orcaSessionId);
          const blocked = await checkLifecycleIdle(() =>
            checkOrcaChatWorkspaceIdle(this.runner, command, target.workspacePath!, context.signal, {
              worktreeId: target.worktreeId, targetSessionId: null, retiringSessionId, retiringPaneKey: target.paneKey,
              agent: target.agent, excludedSessionIds: excludedChatSessionIds, excludedHandles,
            }),
          );
          if (blocked) return blocked;
          if (target.targetBot && target.retiredOrcaSessionId) await attemptRetirement(undefined, retiringSessionId);
          return await launchAndSend({ resetCompletedWaves: true });
        }
        const blocked = await checkLifecycleIdle(() =>
          checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath!, context.signal, {
            worktreeId: target.worktreeId, targetTerminalHandle: null,
            retiringTerminalHandle: target.terminalHandle, retiringPaneKey: target.paneKey,
            agent: target.agent, excludedHandles,
          }),
        );
        if (blocked) return blocked;
        if (target.retiredTerminalHandle) {
          const prior = await this.retireReplacedTerminal(mailboxId, target, target.terminalHandle, command, activeRevision);
          if (prior.parked) return { kind: 'noop', reason: prior.parked.message };
          if (this.store.getWakeTarget(mailboxId)?.bindingRevision !== prior.revision) {
            return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
          }
          if (prior.target) target = prior.target;
          activeRevision = prior.revision;
          if (target.retiredTerminalHandle) {
            return this.defer(mailboxId, target, prior.warning ?? 'Retired terminal close pending before next rotation');
          }
        }
        return await launchAndSend({ resetCompletedWaves: true });
      }

      // Path 3: Structured Chat (non-rotating) — O(1) direct send when bound, active selection when unbound.
      if (isChat) {
        const recoverAbsentChat = async (staleChatId: string, stalePaneKey?: string): Promise<WakeupDriverOutcome> => {
          if (!this.idleCheck && target.worktreeId) {
            await assertOrcaWorktreeBindingMatches(this.runner, command, target.workspacePath!, target.worktreeId, context.signal, false);
          }
          const blocked = await checkLifecycleIdle(() =>
            checkOrcaChatWorkspaceIdle(this.runner, command, target.workspacePath!, context.signal, {
              worktreeId: target.worktreeId, targetSessionId: null, retiringSessionId: staleChatId,
              retiringPaneKey: stalePaneKey, verifyAbsentForRecovery: true,
              agent: target.agent, excludedSessionIds: excludedChatSessionIds, excludedHandles,
            }),
          );
          if (blocked) return blocked;
          if (!dedicatedTab) {
            const chatPlan = await planOrcaWorkspaceChat(this.runner, command, target.workspacePath!, context.signal, {
              worktreeId: target.worktreeId, agent: target.agent, excludedSessionIds: excludedChatSessionIds,
            });
            if (chatPlan.kind === 'existing' && !claimedOrcaTerminals(this.store, mailboxId, target).chatSessionIds.has(chatPlan.orcaSessionId)) {
              return sendPointer({ orcaSessionId: chatPlan.orcaSessionId, observedPaneKey: chatPlan.paneKey, rebound: true });
            }
          }
          return launchAndSend();
        };

        let orcaSessionId = fixedBot ? resolvedBot!.homeChatId : (pinnedChatId ?? normalizeOrcaSessionId(target.orcaSessionId));
        let observedPaneKey = fixedBot && orcaSessionId !== normalizeOrcaSessionId(target.orcaSessionId) ? undefined : target.paneKey;
        const reboundBotHome = Boolean(fixedBot && orcaSessionId && orcaSessionId !== normalizeOrcaSessionId(target.orcaSessionId));
        if (fixedBot && !orcaSessionId) {
          return this.defer(mailboxId, target, `Orca bot ${resolvedBot!.name} has no open Home Chat`);
        }
        if (orcaSessionId) {
          if (excludedChatSessionIds.has(orcaSessionId)) {
            return this.defer(mailboxId, target, `Chat session ${orcaSessionId} is claimed by another mailbox`);
          }
          if (resolvedBot && !resolvedBot.openChats.some(chat => chat.id === orcaSessionId)) {
            if (fixedBot || pinnedChat) {
              const allChats = await listAllOrcaBotChats(this.runner, command, resolvedBot.name, { cwd: resolvedBot.workspacePath, signal: context.signal });
              if (!allChats.some(chat => chat.id === orcaSessionId)) {
                return this.defer(mailboxId, target, `Orca bot chat ${orcaSessionId} not found`);
              }
              await openOrcaBotChat(this.runner, command, resolvedBot.name, orcaSessionId, {
                cwd: resolvedBot.workspacePath, worktreeId: resolvedBot.worktreeId, signal: context.signal,
              });
            } else {
              return await recoverAbsentChat(orcaSessionId, observedPaneKey);
            }
          }
          try {
            return await sendPointer({ orcaSessionId, observedPaneKey, rebound: reboundBotHome });
          } catch (sendError) {
            const missingDir = sendError instanceof CommandNotStartedError && Boolean(target.workspacePath) && !existsSync(target.workspacePath!);
            const missingChat = sendError instanceof OrcaTerminalSendRefusedError &&
              (sendError.refusedReason === 'agent_unknown' || sendError.refusedReason === 'session_closed' || sendError.refusedReason === 'chat_not_found');
            if ((!missingDir && !missingChat) || this.idleCheck || (!missingDir && !resolvedBot && (pinnedChat || !target.workspacePath))) throw sendError;
            const rejectedOutcome = releaseRejectedFence();
            if (rejectedOutcome) return rejectedOutcome;
            if (missingDir) {
              const missing = await ensureWorkspaceExists();
              if (missing) return missing;
              return await sendPointer({ orcaSessionId, observedPaneKey, rebound: reboundBotHome });
            }
            if (resolvedBot) {
              await openOrcaBotChat(this.runner, command, resolvedBot.name, orcaSessionId, {
                cwd: resolvedBot.workspacePath, worktreeId: resolvedBot.worktreeId, signal: context.signal,
              });
              return await sendPointer({ orcaSessionId, observedPaneKey, rebound: reboundBotHome });
            }
            return await recoverAbsentChat(orcaSessionId, observedPaneKey);
          }
        }
        if (!target.workspacePath) throw new Error('orca-terminal chat wake target requires orcaSessionId or workspacePath');
        if (!this.idleCheck && target.worktreeId) {
          await assertOrcaWorktreeBindingMatches(this.runner, command, target.workspacePath, target.worktreeId, context.signal, false);
        }
        if (dedicatedTab) {
          const missing = await ensureWorkspaceExists();
          if (missing) return missing;
          return await launchAndSend();
        }
        const plannedChat = await planWithProvision(() => planOrcaWorkspaceChat(this.runner, command, target.workspacePath!, context.signal, {
          worktreeId: target.worktreeId, agent: target.agent, excludedSessionIds: excludedChatSessionIds,
        }));
        if (plannedChat.outcome) return plannedChat.outcome;
        const chatPlan = plannedChat.plan!;
        if (chatPlan.kind === 'existing') {
          if (claimedOrcaTerminals(this.store, mailboxId, target).chatSessionIds.has(chatPlan.orcaSessionId) || this.needsDedicatedTab(mailboxId, target)) {
            return this.defer(mailboxId, target, 'Orca chat session ownership changed during selection');
          }
          return await sendPointer({ orcaSessionId: chatPlan.orcaSessionId, observedPaneKey: chatPlan.paneKey, rebound: true });
        }
        const missing = await ensureWorkspaceExists();
        if (missing) return missing;
        return await launchAndSend();
      }

      // Path 4: Terminal (non-rotating) — O(1) direct queued send when bound, active selection when unbound.
      const verifyAbsentForRecovery = (staleHandle?: string, stalePaneKey?: string) =>
        checkLifecycleIdle(() =>
          checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath!, context.signal, {
            worktreeId: target.worktreeId, targetTerminalHandle: null,
            retiringTerminalHandle: staleHandle, retiringPaneKey: stalePaneKey,
            verifyAbsentForRecovery: true, agent: target.agent, excludedHandles,
          }),
        );

      const recoverAbsentTerminal = async (staleHandle?: string, stalePaneKey?: string): Promise<WakeupDriverOutcome> => {
        if (!this.idleCheck && target.worktreeId) {
          await assertOrcaWorktreeBindingMatches(this.runner, command, target.workspacePath!, target.worktreeId, context.signal, false);
        }
        let plan: Awaited<ReturnType<typeof planOrcaWorkspaceTerminal>> | undefined;
        if ((!dedicatedTab && !target.sessionId?.trim()) || stalePaneKey) {
          try {
            plan = await planOrcaWorkspaceTerminal(this.runner, command, target.workspacePath!, context.signal, {
              worktreeId: target.worktreeId, agent: target.agent, preferredPaneKey: stalePaneKey,
              sessionId: target.sessionId, dedicatedTab, excludedHandles,
            });
          } catch (planError) {
            if (planError instanceof OrcaWorktreeSelectorAmbiguousError || planError instanceof OrcaWorktreeBindingMismatchError) throw planError;
            // Fall through to lifecycle check which handles missing workspace / auto-create / disarm.
          }
        }
        if (plan?.kind === 'unusable') return this.defer(mailboxId, target, 'Terminal is disconnected or not writable');
        if (plan?.kind === 'existing') {
          if (claimedOrcaTerminals(this.store, mailboxId, target).handles.has(plan.handle)) {
            return this.defer(mailboxId, target, 'Orca terminal ownership changed during selection');
          }
          return await sendPointer({ terminalHandle: plan.handle, rebound: true });
        }
        const blocked = await verifyAbsentForRecovery(staleHandle, stalePaneKey);
        if (blocked) return blocked;
        return await launchAndSend(plan?.kind === 'shell' ? { shellTerminalHandle: plan.handle } : {});
      };

      const sendOrRecoverTerminal = async (handle: string, rebound = false): Promise<WakeupDriverOutcome> => {
        try {
          return await sendPointer({ terminalHandle: handle, rebound });
        } catch (sendError) {
          const missingDir = sendError instanceof CommandNotStartedError && Boolean(target.workspacePath) && !existsSync(target.workspacePath!);
          const terminalGone = sendError instanceof OrcaTerminalSendRefusedError && sendError.refusedReason === 'terminal_not_found';
          if ((!missingDir && !terminalGone) || !target.workspacePath || this.idleCheck) throw sendError;
          const rejectedOutcome = releaseRejectedFence();
          if (rejectedOutcome) return rejectedOutcome;
          if (missingDir) {
            const missing = await ensureWorkspaceExists();
            if (missing) return missing;
          }
          return await recoverAbsentTerminal(handle, target.paneKey);
        }
      };

      if (target.terminalHandle) {
        const boundHandle = target.terminalHandle;
        if (excludedHandles.has(boundHandle)) {
          if (!target.workspacePath) return this.defer(mailboxId, target, 'Orca terminal ownership changed before delivery');
          const presence = await inspectOrcaWorkspaceTerminal(this.runner, command, target.workspacePath, boundHandle, context.signal, undefined, false, target.worktreeId);
          if (presence === 'live') return this.defer(mailboxId, target, 'Bound terminal is still live');
          if (presence === 'unusable') return this.defer(mailboxId, target, 'Terminal is disconnected or not writable');
          const cleared = this.store.updateWakeDriverConfigIfCurrent(mailboxId, activeRevision, { terminalHandle: undefined });
          if (cleared.superseded) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
          target = readOrcaWakeTarget(cleared.target);
          activeRevision = target.bindingRevision ?? 0;
          return await recoverAbsentTerminal(boundHandle, target.paneKey);
        }
        return await sendOrRecoverTerminal(boundHandle);
      }

      if (!target.workspacePath) throw new Error('orca-terminal wake target requires terminalHandle or workspacePath');
      if (!this.idleCheck && target.worktreeId) {
        await assertOrcaWorktreeBindingMatches(this.runner, command, target.workspacePath, target.worktreeId, context.signal, false);
      }
      const exclusive = dedicatedTab || Boolean(target.sessionId?.trim());
      if (exclusive && !target.paneKey) {
        const blocked = target.sessionId?.trim() ? await verifyAbsentForRecovery() : await ensureWorkspaceExists();
        if (blocked) return blocked;
        return await launchAndSend();
      }
      const plannedTerm = await planWithProvision(() => planOrcaWorkspaceTerminal(this.runner, command, target.workspacePath!, context.signal, {
        worktreeId: target.worktreeId, agent: target.agent, preferredPaneKey: target.paneKey,
        sessionId: target.sessionId, dedicatedTab, excludedHandles,
      }));
      if (plannedTerm.outcome) return plannedTerm.outcome;
      const plan = plannedTerm.plan!;
      if (plan.kind === 'unusable') return this.defer(mailboxId, target, 'Terminal is disconnected or not writable');
      if (plan.kind === 'existing') {
        if (
          claimedOrcaTerminals(this.store, mailboxId, target).handles.has(plan.handle) ||
          (!dedicatedTab && this.needsDedicatedTab(mailboxId, target))
        ) {
          return this.defer(mailboxId, target, 'Orca terminal ownership changed during selection');
        }
        return await sendOrRecoverTerminal(plan.handle, true);
      }
      const blocked = plan.kind === 'create' && (target.paneKey || target.sessionId?.trim())
        ? await verifyAbsentForRecovery(undefined, target.paneKey)
        : await ensureWorkspaceExists();
      if (blocked) return blocked;
      return await launchAndSend(plan.kind === 'shell' ? { shellTerminalHandle: plan.handle } : {});
    } catch (error) {
      if (error instanceof SettledWakeLaunchError) throw error;
      if (
        (error instanceof OrcaWorktreeSelectorAmbiguousError ||
          error instanceof OrcaWorktreeBindingMismatchError ||
          error instanceof OrcaBotNotFoundError) &&
        !this.store.getWakeTarget(mailboxId)?.deliveryInDoubt
      ) {
        return { kind: 'disarm', reason: error.message, expectedRevision: activeRevision };
      }
      const current = this.store.getWakeTarget(mailboxId);
      const fenced = current?.deliveryInDoubt === true;
      if (deliveryBegun && !fenced) {
        const currentCfg = current?.driver === 'orca-terminal' ? readOrcaDriverConfig(current) : undefined;
        const sameTarget = deliveredTarget?.orcaSessionId
          ? normalizeOrcaSessionId(currentCfg?.orcaSessionId) === deliveredTarget.orcaSessionId
          : Boolean(deliveredTarget?.terminalHandle && currentCfg?.terminalHandle === deliveredTarget.terminalHandle);
        if (current?.bindingRevision === activeRevision || sameTarget) {
          retirePendingOrcaDisplayName(this.store, mailboxId, current, deliveredPendingDisplayName);
        }
        return { kind: 'noop', reason: current?.bindingRevision === activeRevision
          ? 'Wake delivery already confirmed by consumer' : 'Wake launch superseded by a newer binding' };
      }
      if (fenced) {
        const superseded = deliveryBegun && settleOrcaWakeDeliveryFailure(this.store, mailboxId, error, this.now(), activeRevision, deliveryToken);
        return { kind: 'noop', reason: superseded ? 'Wake launch superseded by a newer binding' : String(error) };
      }
      return { kind: 'defer', reason: String(error), expectedRevision: activeRevision };
    }
  }
}

export function createOrcaTerminalWakeupDriver(options: OrcaWakeupDriverOptions = {}): WakeupDriver {
  return {
    name: 'orca-terminal',
    subscribeReadiness: orcaReadinessSubscription(options),
    deliver: (context) => new OrcaWakeDelivery(context, options).run(context),
    probeSlot: (context) => new OrcaWakeDelivery(context, options).probe(context),
    /**
     * An uninitialized secondary slot observes the same standing workspace as its base stream
     * without persisting a copy. Slot-private conversation identity is stripped so the inherited
     * projection can never point a probe or a wakeup at a sibling's retained tab.
     */
    inheritSlotTarget(mailboxId, baseTarget) {
      const base = readOrcaWakeTarget(baseTarget);
      if (
        baseTarget.driver !== 'orca-terminal' ||
        (!base.workspacePath?.trim() && !base.targetBot?.trim()) ||
        base.configuredTerminalHandle?.trim() ||
        base.configuredSessionId?.trim() ||
        base.runId?.trim()
      ) {
        return undefined;
      }
      return {
        mailboxId,
        driver: 'orca-terminal',
        coalesceMs: baseTarget.coalesceMs,
        rotateAfterWaves: baseTarget.rotateAfterWaves,
        wakeupPrefix: baseTarget.wakeupPrefix,
        completedWaves: 0,
        pendingWake: false,
        earliestWakeAt: 0,
        attemptCount: 0,
        bindingRevision: 0,
        driverConfig: serializeOrcaDriverConfig({
          orcaCommand: base.orcaCommand,
          agent: base.agent,
          surface: base.surface,
          targetBot: base.targetBot,
          workspacePath: base.workspacePath,
          worktreeId: normalizeOrcaWorktreeId(base.worktreeId),
          repoRoot: base.repoRoot,
          autoCreateWorkspace: base.autoCreateWorkspace,
          interactiveCommand: base.interactiveCommand,
          resumeCommand: base.resumeCommand,
        }),
      };
    },
    sessionMailboxIdFor: orcaSessionMailboxIdFor,
    async resolveSessionTarget(mailboxId) {
      if (mailboxId.startsWith('chat:') && mailboxId.length > 5) {
        const orcaSessionId = normalizeOrcaSessionId(mailboxId.slice(5));
        if (!orcaSessionId) return undefined;
        let workspacePath: string | undefined;
        let worktreeId: string | undefined;
        let paneKey: string | undefined;
        let agent: SupportedOrcaAgent | undefined;
        try {
          const shown = await readOrcaAgentShow(
            options.commandRunner ?? runCommand,
            options.orcaCommand ?? 'orca',
            orcaSessionId,
          );
          const place = shown?.places.find(entry => !entry.kind || entry.kind === 'chat') ?? shown?.places[0];
          if (place?.worktreeId) {
            worktreeId = normalizeOrcaWorktreeId(place.worktreeId);
            workspacePath = place.workspacePath ?? workspacePathFromOrcaWorktreeId(worktreeId);
          } else if (place?.workspacePath) {
            workspacePath = place.workspacePath;
          }
          if (place?.paneKey) paneKey = place.paneKey;
          if (place?.agent === 'antigravity' || place?.agent === 'claude' || place?.agent === 'codex') {
            agent = place.agent;
          } else if (place?.agent === 'claude-code') {
            agent = 'claude';
          }
        } catch (error) {
          if (isCommandNotFoundError(error)) return undefined;
          if (error instanceof CommandNotStartedError) throw error;
          // Optional address enrichment only: the delivery-time chat probe still fails closed.
        }
        return {
          driver: 'orca-terminal',
          driverConfig: {
            surface: 'chat',
            orcaSessionId,
            orcaCommand: options.orcaCommand ?? 'orca',
            ...(workspacePath ? { workspacePath } : {}),
            ...(worktreeId ? { worktreeId } : {}),
            ...(paneKey ? { paneKey } : {}),
            ...(agent ? { agent } : {}),
          },
        };
      }
      if (mailboxId.startsWith('terminal:') && mailboxId.length > 9) {
        let workspacePath: string | undefined;
        let worktreeId: string | undefined;
        try {
          const terminal = await readOrcaTerminal(
            options.commandRunner ?? runCommand,
            options.orcaCommand ?? 'orca',
            mailboxId.slice(9),
          );
          if (typeof terminal?.worktreePath === 'string' && terminal.worktreePath.trim())
            workspacePath = terminal.worktreePath;
          if (typeof terminal?.worktreeId === 'string')
            worktreeId = normalizeOrcaWorktreeId(terminal.worktreeId);
        } catch (error) {
          // Orca executable is absent on this node: do not create a broken orca-terminal wake target.
          if (isCommandNotFoundError(error)) return undefined;
          // Other launch failures (e.g. EACCES/EAGAIN) must surface diagnostics instead of being masked.
          if (error instanceof CommandNotStartedError) throw error;
          // Optional address enrichment only: the delivery-time terminal probe still fails closed.
        }
        return {
          driver: 'orca-terminal',
          driverConfig: {
            terminalHandle: mailboxId.slice(9),
            orcaCommand: options.orcaCommand ?? 'orca',
            ...(workspacePath ? { workspacePath } : {}),
            ...(worktreeId ? { worktreeId } : {}),
          },
        };
      }
      if (mailboxId.startsWith('worktree:') && mailboxId.length > 9) {
        let found: { workspacePath: string; worktreeId: string } | undefined;
        try {
          found = await findOrcaWorktreeByName(
            options.commandRunner ?? runCommand,
            options.orcaCommand ?? 'orca',
            mailboxId.slice(9),
          );
        } catch (error) {
          if (isCommandNotFoundError(error)) return undefined;
          throw error;
        }
        if (found)
          return {
            driver: 'orca-terminal',
            driverConfig: {
              ...found,
              orcaCommand: options.orcaCommand ?? 'orca',
            },
          };
      }
      return undefined;
    },
  };
}

export function createOrcaRunWakeupDriver(options: OrcaWakeupDriverOptions = {}): WakeupDriver {
  return {
    name: 'orca-run',
    deliver: (context) => new OrcaWakeDelivery(context, options).run(context),
    probeSlot: (context) => new OrcaWakeDelivery(context, options).probe(context),
  };
}

export function createOrcaWakeupDrivers(options: OrcaWakeupDriverOptions = {}): readonly WakeupDriver[] {
  return [createOrcaTerminalWakeupDriver(options), createOrcaRunWakeupDriver(options)];
}
