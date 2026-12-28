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
  sameCanonicalOrcaWorkspacePath,
  sameOrcaWorktreeId,
  checkOrcaWorkspaceIdle,
  closeOrcaWorkspaceTerminal,
  ensureOrcaWorkspace,
  inspectOrcaWorkspaceTerminal,
  listOrcaWorkspaces,
  planOrcaWorkspaceTerminal,
  probeOrcaTerminalIdle,
  sendOrcaTerminalText,
  setOrcaWorkspaceMetadata,
  spawnOrcaWorkspaceTerminal,
  waitOrcaTerminalIdle,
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
import { orcaMutationRunner } from './inventories.ts';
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

export const DEFAULT_ORCA_WAIT_SUBMIT_SECONDS = 15;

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
  freshTabIdleTimeoutMs?: number;
  readScreen?: boolean;
}

function orcaReadinessSubscription(options: OrcaWakeupDriverOptions): WakeupDriver['subscribeReadiness'] {
  const runner = options.commandRunner ?? runCommand;
  const enabled = options.enableReadinessSubscription ?? runner === runCommand;
  if (options.idleCheck || !enabled) return undefined;

  return ({ target, onSettled }, onReady) => {
    const config = readOrcaDriverConfig(target);
    const command = config.orcaCommand ?? options.orcaCommand ?? 'orca';
    if (effectiveOrcaSurface(config) === 'chat') {
      const requestId = config.lastSendRequestId?.trim();
      if (!requestId) return undefined;
      const controller = new AbortController();
      void waitOrcaChatTurn(runner, command, requestId, config.workspacePath, 60, controller.signal).then(result => {
        if (controller.signal.aborted) return;
        if (result.status === 'done') onReady();
        else onSettled?.();
      }, () => {
        if (!controller.signal.aborted) onSettled?.();
      });
      return { dispose: () => controller.abort() };
    }
    const { terminalHandle, workspacePath } = config;
    if (!terminalHandle) return undefined;
    const controller = new AbortController();
    void waitOrcaTerminalIdle(runner, command, terminalHandle,
      workspacePath, 60_000, controller.signal).then(result => {
      if (controller.signal.aborted) return;
      if (result.timedOut) onSettled?.();
      else onReady();
    });
    return { dispose: () => controller.abort() };
  };
}

type OrcaWakePlan =
  | { kind: 'rotate' }
  | { kind: 'spawn-unbound' }
  | { kind: 'recover-absent' }
  | { kind: 'defer'; reason: string }
  | { kind: 'reuse'; needsOpen?: boolean };

interface WakeupIdleDecision extends OrcaIdleResult {
  plan: OrcaWakePlan;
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

function checkOrcaPointerIdle(
  runner: CommandRunner, command: string, target: OrcaWakeTarget, terminalHandle: string,
  { excludedHandles, signal, readScreen }: { excludedHandles?: ReadonlySet<string>; signal?: AbortSignal; readScreen?: boolean },
): Promise<OrcaIdleResult> {
  return target.workspacePath
    ? checkOrcaWorkspaceIdle(runner, command, target.workspacePath, signal, {
        worktreeId: target.worktreeId, targetTerminalHandle: terminalHandle, requireTarget: true, agent: target.agent, excludedHandles, readScreen,
      })
    : probeOrcaTerminalIdle(runner, command, terminalHandle, undefined, signal, {
        verifyComposerLast: true, expectedAgent: target.agent, readScreen,
      });
}

async function waitFreshOrcaTabIdle(
  runner: CommandRunner, command: string, target: OrcaWakeTarget, terminalHandle: string,
  options: { excludedHandles?: ReadonlySet<string>; signal?: AbortSignal; timeoutMs?: number; readScreen?: boolean },
): Promise<OrcaIdleResult> {
  const { signal, timeoutMs = 25_000 } = options;
  const ready = await waitOrcaTerminalIdle(runner, command, terminalHandle, target.workspacePath, timeoutMs, signal);
  return ready.idle
    ? checkOrcaPointerIdle(runner, command, target, terminalHandle, options)
    : ready;
}

function settleOrcaWakeDeliveryFailure(
  store: MailboxStore, mailboxId: string, error: unknown, now: number, expectedRevision: number,
): boolean {
  if (
    error instanceof OrcaTerminalSendRefusedError ||
    error instanceof OrcaTerminalLaunchRejectedError ||
    error instanceof OrcaWorktreeSelectorAmbiguousError
  ) {
    return store.deferWakeAttempt(mailboxId, expectedRevision, error, now).superseded;
  }
  return settleWakeDeliveryFailure(store, mailboxId, error, now, expectedRevision);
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
  const resumeSessionId = options.resetCompletedWaves ? undefined : options.sessionId;
  const expectedRevision = options.expectedRevision ?? store.getWakeTarget(mailboxId)?.bindingRevision ?? 0;
  let launchFenced = false;
  try {
    if (options.surface === 'chat') {
      const fenced = store.beginWakeDelivery(mailboxId, expectedRevision);
      if (!fenced) {
        return {
          committed: false as const,
          handle: '',
          orcaSessionId: undefined as string | undefined,
          paneKey: undefined as string | undefined,
          raw: undefined,
          target: readOrcaWakeTarget(store.getWakeTarget(mailboxId)!),
        };
      }
      launchFenced = true;
      const retiredCompletedWaves = fenced.completedWaves;
      const launched = await launchNativeOrcaAgentChat(runner, options.command, options.workspacePath, options.signal, {
        agent: options.agent,
        worktreeId: options.worktreeId,
      });
      const settled = store.commitWakeLaunch(mailboxId, fenced.bindingRevision ?? 0, current =>
        buildLaunchedOrcaWakeTargetPatch(mailboxId, current, {
          orcaSessionId: launched.orcaSessionId,
          paneKey: launched.paneKey,
          ...(options.persistResolvedWorkspace ? { worktreeId: options.worktreeId, workspacePath: options.workspacePath } : {}),
          resetCompletedWaves: options.resetCompletedWaves,
          retiredCompletedWaves,
        }));
      return {
        handle: '',
        orcaSessionId: launched.orcaSessionId,
        paneKey: launched.paneKey,
        raw: launched.raw,
        ...settled,
        target: readOrcaWakeTarget(settled.target),
      };
    }
    const useNativeLaunch =
      !options.shellTerminalHandle &&
      canUseNativeOrcaAgentLaunch({
        agent: options.agent,
        interactiveCommand: options.interactiveCommand,
        resumeCommand: options.resumeCommand,
        sessionId: resumeSessionId,
      });
    const launchCommand = useNativeLaunch
      ? undefined
      : buildOrcaAgentLaunchCommand({ ...options, sessionId: resumeSessionId });
    const fenced = store.beginWakeDelivery(mailboxId, expectedRevision);
    if (!fenced) {
      return {
        committed: false as const,
        handle: '',
        orcaSessionId: undefined as string | undefined,
        paneKey: undefined as string | undefined,
        raw: undefined,
        target: readOrcaWakeTarget(store.getWakeTarget(mailboxId)!),
      };
    }
    launchFenced = true;
    const retiredCompletedWaves = fenced.completedWaves;
    let launched: { handle: string; raw: unknown };
    if (options.shellTerminalHandle) {
      await sendOrcaTerminalText(runner, options.command, options.shellTerminalHandle,
        launchCommand!,
        { cwd: options.workspacePath, signal: options.signal });
      launched = { handle: options.shellTerminalHandle, raw: undefined };
    } else if (useNativeLaunch) {
      launched = await launchNativeOrcaAgentTerminal(runner, options.command, options.workspacePath, options.signal, {
        agent: options.agent,
        worktreeId: options.worktreeId,
      });
    } else {
      launched = await spawnOrcaWorkspaceTerminal(runner, options.command, options.workspacePath, options.signal, { ...options, sessionId: resumeSessionId });
    }
    const settled = store.commitWakeLaunch(mailboxId, fenced.bindingRevision ?? 0, current =>
      buildLaunchedOrcaWakeTargetPatch(mailboxId, current, {
        handle: launched.handle,
        resetCompletedWaves: options.resetCompletedWaves,
        retiredCompletedWaves,
      }));
    return {
      ...launched,
      orcaSessionId: undefined as string | undefined,
      paneKey: undefined as string | undefined,
      ...settled,
      target: readOrcaWakeTarget(settled.target),
    };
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
      const deferred = store.deferWakeAttempt(mailboxId, expectedRevision, error, options.now);
      if (deferred.superseded) throw new SettledWakeLaunchError('Wake launch superseded by a newer binding');
      throw error;
    }
    if (
      error instanceof CommandNotStartedError ||
      error instanceof OrcaTerminalLaunchRejectedError ||
      error instanceof OrcaTerminalSendRefusedError
    ) {
      const deferred = store.deferWakeAttempt(mailboxId, expectedRevision, error, options.now);
      if (deferred.superseded) throw new SettledWakeLaunchError('Wake launch superseded by a newer binding');
    } else {
      store.parkWakeDelivery(mailboxId, error);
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
 * Single owner for the spawned session's initial wake. A busy or unverifiable session is never
 * injected; it keeps `pendingWake` and the persisted handle/sessionId so the redrive service resumes it.
 * Only the send crosses the external boundary and can create an unknown-outcome fence.
 */
export async function deliverSpawnedOrcaTerminalWakeup(
  store: MailboxStore,
  runner: CommandRunner,
  mailboxId: string,
  options: { signal?: AbortSignal; now?: number } = {},
): Promise<{ pointer?: string; terminalHandle?: string; orcaSessionId?: string; sent: boolean }> {
  const now = options.now ?? Date.now();
  let deliveryBegun = false;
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
      const command = target.orcaCommand ?? 'orca';
      const preview = store.check({ mailboxId, peek: true });
      const idle = await probeOrcaChatIdle(runner, command, orcaSessionId, target.workspacePath, options.signal, {
        allowEmptyFreshLaunch: true,
      });
      if (!idle.idle) {
        store.retainPendingWakeIfCurrent(mailboxId, expectedRevision);
        return { orcaSessionId, sent: false };
      }
      const pointer = buildWakeupPointer(mailboxId, target, preview);
      if (!pointer) {
        store.completeWakeDelivery(mailboxId, maxPreviewSequence(preview), {}, undefined, expectedRevision);
        return { orcaSessionId, sent: false };
      }
      const deliveredSequence = maxPreviewSequence(preview);
      const pinnedSession = pinnedOrcaDeliverySession(target, undefined, orcaSessionId);
      const fenced = store.beginWakeDelivery(mailboxId, expectedRevision, { deliveredSequence, pinnedSession });
      if (!fenced) return { orcaSessionId, sent: false };
      deliveryBegun = true;
      const sent = await sendOrcaChatMessage(runner, command, orcaSessionId, pointer, {
        cwd: target.workspacePath,
        worktreeId: target.worktreeId,
        signal: options.signal,
      });
      const patchDriverConfig: Partial<OrcaTerminalDriverConfig> = {
        ...(sent.requestId ? { lastSendRequestId: sent.requestId } : {}),
        ...(idle.paneKey && idle.paneKey !== target.paneKey ? { paneKey: idle.paneKey } : {}),
        ...(target.workspaceDisplayName !== undefined ? { workspaceDisplayName: undefined } : {}),
      };
      const completed = store.completeWakeDelivery(
        mailboxId,
        deliveredSequence,
        Object.keys(patchDriverConfig).length > 0 ? { driverConfig: patchDriverConfig } : {},
        pinnedSession,
        expectedRevision,
      );
      if (completed.superseded) return { pointer, orcaSessionId, sent: false };
      return { pointer, orcaSessionId, sent: true };
    }
    if (!target?.terminalHandle) throw new Error(`Orca terminal wake target missing handle: ${mailboxId}`);
    terminalHandle = target.terminalHandle;
    const command = target.orcaCommand ?? 'orca';
    const preview = store.check({ mailboxId, peek: true });
    const idle = await waitFreshOrcaTabIdle(runner, command, target, target.terminalHandle, options);
    if (!idle.idle) {
      store.retainPendingWakeIfCurrent(mailboxId, expectedRevision);
      return { terminalHandle: target.terminalHandle, sent: false };
    }
    const pointer = buildWakeupPointer(mailboxId, target, preview);
    if (!pointer) {
      store.completeWakeDelivery(mailboxId, maxPreviewSequence(preview), {}, undefined, expectedRevision);
      return { terminalHandle: target.terminalHandle, sent: false };
    }
    const deliveredSequence = maxPreviewSequence(preview);
    const pinnedSession = pinnedOrcaDeliverySession(target, terminalHandle);
    const fenced = store.beginWakeDelivery(mailboxId, expectedRevision, { deliveredSequence, pinnedSession });
    if (!fenced) return { terminalHandle: target.terminalHandle, sent: false };
    deliveryBegun = true;
    await sendOrcaTerminalText(runner, command, target.terminalHandle, pointer, {
      cwd: target.workspacePath,
      signal: options.signal,
      waitSubmit: DEFAULT_ORCA_WAIT_SUBMIT_SECONDS,
      expectedAgent: target.agent,
    });
    const completed = store.completeWakeDelivery(
      mailboxId,
      deliveredSequence,
      target.workspaceDisplayName !== undefined ? { driverConfig: { workspaceDisplayName: undefined } } : {},
      pinnedSession,
      expectedRevision,
    );
    if (completed.superseded) return { pointer, terminalHandle: target.terminalHandle, sent: false };
    return { pointer, terminalHandle: target.terminalHandle, sent: true };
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
      settleOrcaWakeDeliveryFailure(store, mailboxId, error, now, expectedRevision);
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
  private readonly freshTabIdleTimeoutMs?: number;
  private readonly readScreen?: boolean;
  private readonly now: () => number;
  private readonly report: (error: unknown) => void;

  constructor(context: Pick<WakeupDriverContext, 'store' | 'now' | 'reportError'>, options: OrcaWakeupDriverOptions) {
    this.store = context.store;
    this.now = context.now;
    this.report = context.reportError;
    this.runner = options.commandRunner ?? runCommand;
    this.command = options.orcaCommand ?? 'orca';
    this.idleCheck = options.idleCheck;
    this.freshTabIdleTimeoutMs = options.freshTabIdleTimeoutMs;
    this.readScreen = options.readScreen;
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

  private async checkUnmountedBotChatIdle(
    target: OrcaWakeTarget, bot: ResolvedOrcaBot, command: string, chatId: string,
    excludedHandles: ReadonlySet<string>, excludedChatSessionIds: ReadonlySet<string>, advisory: boolean,
  ): Promise<OrcaIdleResult> {
    if (excludedChatSessionIds.has(chatId)) return { idle: false, reason: `Chat session ${chatId} is claimed by another mailbox` };
    return checkOrcaChatWorkspaceIdle(this.runner, command, bot.workspacePath, undefined, {
      worktreeId: bot.worktreeId, targetSessionId: null, retiringSessionId: chatId,
      retiringPaneKey: chatId === normalizeOrcaSessionId(target.orcaSessionId) ? target.paneKey : undefined,
      agent: target.agent, excludedSessionIds: excludedChatSessionIds, excludedHandles, advisory, throwOnProbeError: advisory,
    });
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
        : await this.authoritativeIdle(target, preview, dedicatedTab, excludedHandles, excludedChatSessionIds, true, bot);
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
    if (this.idleCheck) {
      return waveActivity(await this.idleCheck());
    }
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
        if (!chatSessionId) return unbound;
        return waveActivity(await probeOrcaChatIdle(this.runner, command, chatSessionId, undefined, undefined, {
          throwOnProbeError: true,
        }));
      }
      if (!chatSessionId && !paneKey) return unbound;
      if (worktreeId) {
        await assertOrcaWorktreeBindingMatches(this.runner, command, workspacePath, worktreeId, undefined, true);
      }
      const chats = await listOrcaWorkspaceChats(this.runner, command, workspacePath, workspacePath, undefined, true, worktreeId);
      const liveChat = chatSessionId ? chats.find(chat => chat.orcaSessionId === chatSessionId) : undefined;
      if (liveChat) {
        return waveActivity(await checkOrcaChatWorkspaceIdle(this.runner, command, workspacePath, undefined, {
          worktreeId,
          targetSessionId: chatSessionId,
          targetPaneKey: paneKey ?? liveChat.paneKey,
          pinnedConfiguredSession: isPinnedOrcaChat(target),
          agent,
          excludedSessionIds: excludedChatSessionIds,
          excludedHandles,
          advisory: true,
          throwOnProbeError: true,
        }));
      }
      const idle = await checkOrcaChatWorkspaceIdle(this.runner, command, workspacePath, undefined, {
        worktreeId,
        targetSessionId: null,
        retiringSessionId: chatSessionId,
        retiringPaneKey: paneKey,
        agent,
        excludedSessionIds: excludedChatSessionIds,
        excludedHandles,
        advisory: true,
        throwOnProbeError: true,
      });
      return { busy: !idle.idle, ready: false, reason: idle.idle ? 'chat_gone' : idle.reason };
    }
    if (!workspacePath) {
      if (!terminalHandle) return unbound;
      return waveActivity(await probeOrcaTerminalIdle(this.runner, command, terminalHandle, undefined, undefined, {
        throwOnProbeError: true,
      }));
    }
    if (!terminalHandle && !paneKey) return unbound;
    if (worktreeId) {
      await assertOrcaWorktreeBindingMatches(this.runner, command, workspacePath, worktreeId, undefined, true);
    }

    const presence = await inspectOrcaWorkspaceTerminal(this.runner, command, workspacePath, terminalHandle, undefined, paneKey, true, worktreeId);
    if (presence === 'unusable') {
      return { busy: true, ready: false, reason: 'Terminal is disconnected or not writable' };
    }
    if (presence === 'live') {
      return waveActivity(await checkOrcaWorkspaceIdle(this.runner, command, workspacePath, undefined, {
        worktreeId, targetTerminalHandle: terminalHandle, targetPaneKey: paneKey, agent, excludedHandles,
        advisory: true, throwOnProbeError: true,
      }));
    }
    const idle = await checkOrcaWorkspaceIdle(this.runner, command, workspacePath, undefined, {
      worktreeId, targetTerminalHandle: null, retiringTerminalHandle: terminalHandle, retiringPaneKey: paneKey, agent, excludedHandles,
      advisory: true, throwOnProbeError: true,
    });
    return { busy: !idle.idle, ready: false, reason: idle.idle ? 'terminal_gone' : idle.reason };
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
        cwd: workspacePath,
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

    const terminal = await readOrcaTerminal(this.runner, command, coordinatorHandle);
    const coordinatorWorkspace = typeof terminal?.worktreePath === 'string' ? terminal.worktreePath.trim() : undefined;
    const coordinatorWorktreeId = typeof terminal?.worktreeId === 'string' && terminal.worktreeId.trim()
      ? terminal.worktreeId.trim()
      : worktreeId;
    if (coordinatorWorkspace) {
      return await checkOrcaWorkspaceIdle(this.runner, command, coordinatorWorkspace, undefined, {
        worktreeId: coordinatorWorktreeId, targetTerminalHandle: coordinatorHandle, agent, excludedHandles, advisory: true, throwOnProbeError: true,
      });
    }
    return await probeOrcaTerminalIdle(this.runner, command, coordinatorHandle, undefined, undefined, {
      throwOnProbeError: true,
    });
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
    // Keep the original identity as recovery evidence when another slot owns the terminal.
    // Rotation opens a different conversation, and pane-only slots can take an independent tab.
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

  async run(context: WakeupDriverContext): Promise<WakeupDriverOutcome> {
    const { mailboxId, preview } = context;
    let activeRevision = context.target.bindingRevision ?? 0;
    let deliveryBegun = false;
    let deliveredPendingDisplayName: string | undefined;
    let deliveredTarget: { terminalHandle?: string; orcaSessionId?: string } | undefined;
    try {
      let { target, excludedHandles, excludedChatSessionIds, dedicatedTab } = this.scopeWakeTarget(
        mailboxId, readOrcaWakeTarget(context.target), preview,
      );
      activeRevision = target.bindingRevision ?? 0;
      let resolvedBot: ResolvedOrcaBot | undefined;
      if (target.targetBot?.trim() && !this.idleCheck) {
        const resolved = await this.resolveBotScope(target, excludedChatSessionIds, false, context.signal);
        if (resolved.pausedReason) return this.defer(mailboxId, target, resolved.pausedReason);
        target = resolved.target;
        resolvedBot = resolved.bot;
      }
      let idle = await this.authoritativeIdle(target, preview, dedicatedTab, excludedHandles, excludedChatSessionIds, false, resolvedBot);
      // A standing receiver-managed workspace is provisioned only when the authoritative probe
      // proves it missing; a healthy workspace never pays for an inventory subprocess.
      if (
        !this.idleCheck &&
        !idle.idle &&
        idle.reason === 'Workspace not found' &&
        target.driver === 'orca-terminal' &&
        target.workspacePath &&
        target.autoCreateWorkspace === true
      ) {
        const workspace = await ensureOrcaWorkspace(this.runner, target.orcaCommand ?? this.command, {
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
          const updated = this.store.updateWakeDriverConfigIfCurrent(mailboxId, target.bindingRevision ?? 0, workspacePatch);
          if (updated.superseded) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
          target = readOrcaWakeTarget(updated.target);
          activeRevision = target.bindingRevision ?? 0;
          ({ target, excludedHandles, excludedChatSessionIds, dedicatedTab } = this.scopeWakeTarget(mailboxId, target, preview));
        }
        idle = await this.authoritativeIdle(target, preview, dedicatedTab, excludedHandles, excludedChatSessionIds);
      }
      if (!idle.idle || idle.plan.kind === 'defer') {
        // A workspace whose directory is gone can never become idle again; retrying it forever
        // would only inflate the backoff ledger. The mail stays queued for a human or a rebind.
        if (
          !this.idleCheck &&
          idle.reason === 'Workspace not found' &&
          target.autoCreateWorkspace !== true &&
          target.workspacePath &&
          !existsSync(target.workspacePath)
        ) {
          return { kind: 'disarm', reason: 'Workspace not found', expectedRevision: target.bindingRevision ?? 0 };
        }
        return this.defer(mailboxId, target, idle.reason ?? 'Workspace is busy');
      }
      return await this.deliver(mailboxId, target, preview, {
        plan: idle.plan, dedicatedTab, excludedHandles, excludedChatSessionIds, signal: context.signal, resolvedBot,
        onDeliveryBegun: (pendingDisplayName, targetRef) => {
          deliveryBegun = true;
          deliveredPendingDisplayName = pendingDisplayName;
          deliveredTarget = targetRef;
        },
      }, revision => { activeRevision = revision; });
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
        const superseded = deliveryBegun && settleOrcaWakeDeliveryFailure(this.store, mailboxId, error, this.now(), activeRevision);
        return { kind: 'noop', reason: superseded ? 'Wake launch superseded by a newer binding' : String(error) };
      }
      return { kind: 'defer', reason: String(error), expectedRevision: activeRevision };
    }
  }

  private needsDedicatedTab(mailboxId: string, target: OrcaWakeTarget): boolean {
    const explicitPane = effectiveOrcaSurface(target) === 'chat' ? false : Boolean(target.paneKey?.trim());
    if (explicitPane || isDedicatedSpawn(target) || target.rotateAfterWaves !== undefined) return true;
    if (!mailboxId.startsWith('stream:')) return false;
    return baseStreamKeyOf(mailboxId.slice('stream:'.length)) !== undefined ||
      this.store.listWakeTargets().some(item => baseStreamKeyOf(item.mailboxId) === mailboxId);
  }

  private async resolveSessionPlan(
    target: OrcaWakeTarget,
    preview: MailboxCheckResult,
    command: string,
    dedicatedTab: boolean,
    excludedHandles: ReadonlySet<string>,
    excludedChatSessionIds: ReadonlySet<string>,
    advisory: boolean,
    resolvedBot?: ResolvedOrcaBot,
  ): Promise<OrcaWakePlan> {
    if (target.driver !== 'orca-terminal') return { kind: 'reuse' };
    const workspacePath = target.workspacePath;
    // Only the real runner consults the filesystem here; an injected runner or authoritative idle
    // check owns that decision. This mirrors `checkOrcaWorkspaceIdle`'s exact invariant, so a
    // missing workspace still falls through to the probe that disarms it.
    if (workspacePath && this.runner === runCommand && !this.idleCheck && !existsSync(workspacePath)) {
      return { kind: 'reuse' };
    }
    if (needsSessionRotation(target, preview)) return { kind: 'rotate' };
    if (!workspacePath) return { kind: 'reuse' };
    if (effectiveOrcaSurface(target) === 'chat') {
      if (isPinnedOrcaChat(target)) {
        // An explicitly pinned chat session or `chat:<id>` mailbox never opens an unrelated replacement.
        return { kind: 'reuse' };
      }
      const boundChatId = normalizeOrcaSessionId(target.orcaSessionId);
      if (!boundChatId) {
        return dedicatedTab ? { kind: 'spawn-unbound' } : { kind: 'reuse' };
      }
      if (excludedChatSessionIds.has(boundChatId)) {
        return { kind: 'defer', reason: `Chat session ${boundChatId} is claimed by another mailbox` };
      }
      if (this.idleCheck) return { kind: 'reuse' };
      const chats = await listOrcaWorkspaceChats(this.runner, command, workspacePath, workspacePath, undefined, advisory, target.worktreeId);
      const present = chats.some(chat => chat.orcaSessionId === boundChatId);
      if (present) return { kind: 'reuse' };
      if (resolvedBot && resolvedBot.openChats.some(chat => chat.id === boundChatId)) {
        return { kind: 'reuse', needsOpen: true };
      }
      const hasEligibleReplacement =
        !dedicatedTab &&
        chats.some(
          chat =>
            !excludedChatSessionIds.has(chat.orcaSessionId) &&
            (!target.agent || !chat.agent || matchesOrcaAgentIdentity(chat.agent, target.agent)),
        );
      return dedicatedTab || !hasEligibleReplacement ? { kind: 'recover-absent' } : { kind: 'reuse' };
    }
    const { terminalHandle, paneKey } = target;
    const exclusive = dedicatedTab || Boolean(target.sessionId?.trim());
    if (!terminalHandle && !paneKey) {
      return exclusive ? { kind: 'spawn-unbound' } : { kind: 'reuse' };
    }
    const claimedHandle = terminalHandle && excludedHandles.has(terminalHandle) ? terminalHandle : undefined;
    if (claimedHandle) {
      const reason = await this.retainedHandleBlockReason(command, workspacePath, claimedHandle, advisory, target.worktreeId);
      if (reason) return { kind: 'defer', reason };
    }
    if (this.idleCheck) return { kind: 'reuse' };
    const unclaimedHandle = claimedHandle ? undefined : terminalHandle;
    const presence = unclaimedHandle || paneKey
      ? await inspectOrcaWorkspaceTerminal(this.runner, command, workspacePath, unclaimedHandle, undefined, paneKey, advisory, target.worktreeId)
      : 'absent';
    if (presence === 'unusable') {
      return { kind: 'defer', reason: 'Terminal is disconnected or not writable' };
    }
    return presence === 'absent' && exclusive ? { kind: 'recover-absent' } : { kind: 'reuse' };
  }

  private async authoritativeIdle(
    target: OrcaWakeTarget,
    preview: MailboxCheckResult,
    dedicatedTab: boolean,
    excludedHandles: ReadonlySet<string>,
    excludedChatSessionIds: ReadonlySet<string>,
    advisory = false,
    resolvedBot?: ResolvedOrcaBot,
  ): Promise<WakeupIdleDecision> {
    const command = target.orcaCommand ?? this.command;
    const isChat = target.driver === 'orca-terminal' && effectiveOrcaSurface(target) === 'chat';
    if (resolvedBot && isChat && !this.idleCheck) {
      const fixedBot = this.isFixedBotTarget(target);
      if (fixedBot || isPinnedOrcaChat(target)) {
        const botChatId = fixedBot ? resolvedBot.homeChatId : pinnedOrcaChatSessionId(target);
        if (!botChatId) {
          const reason = fixedBot ? `Orca bot ${resolvedBot.name} has no open Home Chat` : 'Invalid pinned Orca bot chat session ID';
          return { idle: false, reason, plan: { kind: 'defer', reason } };
        }
        const chats = await listOrcaWorkspaceChats(this.runner, command, resolvedBot.workspacePath, resolvedBot.workspacePath, undefined, advisory, resolvedBot.worktreeId);
        if (chats.some(chat => chat.orcaSessionId === botChatId)) {
          return {
            ...(await checkOrcaChatWorkspaceIdle(this.runner, command, resolvedBot.workspacePath, undefined, {
              worktreeId: resolvedBot.worktreeId, targetSessionId: botChatId,
              targetPaneKey: botChatId === normalizeOrcaSessionId(target.orcaSessionId) ? target.paneKey : undefined,
              pinnedConfiguredSession: true, agent: target.agent, excludedSessionIds: excludedChatSessionIds, excludedHandles, advisory, throwOnProbeError: advisory,
            })),
            plan: { kind: 'reuse' },
          };
        }
        if (!fixedBot && !resolvedBot.openChats.some(chat => chat.id === botChatId)) {
          const allChats = await listAllOrcaBotChats(this.runner, command, resolvedBot.name, { cwd: resolvedBot.workspacePath, advisory });
          if (!allChats.some(chat => chat.id === botChatId)) {
            const reason = `Orca bot chat ${botChatId} not found`;
            return { idle: false, reason, plan: { kind: 'defer', reason } };
          }
        }
        const unmounted = await this.checkUnmountedBotChatIdle(target, resolvedBot, command, botChatId, excludedHandles, excludedChatSessionIds, advisory);
        return { ...unmounted, plan: { kind: 'reuse', ...(unmounted.idle ? { needsOpen: true } : {}) } };
      }
    }
    if (!this.idleCheck && target.workspacePath && target.worktreeId) {
      await assertOrcaWorktreeBindingMatches(this.runner, command, target.workspacePath, target.worktreeId, undefined, advisory);
    }
    let plan: OrcaWakePlan;
    try {
      plan = await this.resolveSessionPlan(target, preview, command, dedicatedTab, excludedHandles, excludedChatSessionIds, advisory, resolvedBot);
    } catch (error) {
      if (
        error instanceof OrcaWorktreeSelectorAmbiguousError ||
        error instanceof OrcaWorktreeBindingMismatchError ||
        !target.workspacePath
      ) throw error;
      // The workspace census can still prove absence when the terminal/agent inventory fails.
      const workspace = isChat
        ? await checkOrcaChatWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
            worktreeId: target.worktreeId, targetSessionId: null, advisory, throwOnProbeError: advisory,
          })
        : await checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
            worktreeId: target.worktreeId, targetTerminalHandle: null, advisory, throwOnProbeError: advisory,
          });
      if (workspace.reason !== 'Workspace not found') throw error;
      return { ...workspace, plan: { kind: 'reuse' } };
    }
    const withPlan = (idle: OrcaIdleResult): WakeupIdleDecision => ({ ...idle, plan });
    if (plan.kind === 'defer') return withPlan({ idle: false, reason: plan.reason });
    if (this.idleCheck) {
      return withPlan(await this.idleCheck());
    }
    if (resolvedBot && isChat && plan.kind === 'reuse' && plan.needsOpen) {
      const boundChatId = normalizeOrcaSessionId(target.orcaSessionId);
      if (boundChatId) {
        return withPlan(await this.checkUnmountedBotChatIdle(target, resolvedBot, command, boundChatId, excludedHandles, excludedChatSessionIds, advisory));
      }
    }
    if (target.driver === 'orca-run') {
      if (target.workspacePath) {
        return withPlan(await checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
          worktreeId: target.worktreeId, advisory, throwOnProbeError: advisory,
        }));
      }
      // Orchestration mail queues without touching a TUI composer, so no keystroke race exists.
      return withPlan({ idle: true });
    }
    if (isChat) {
      const pinnedChat = isPinnedOrcaChat(target);
      const activeChatId = pinnedOrcaChatSessionId(target) ?? normalizeOrcaSessionId(target.orcaSessionId);
      if (target.workspacePath) {
        const opensTab = plan.kind !== 'reuse';
        return withPlan(
          await checkOrcaChatWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
            worktreeId: target.worktreeId,
            targetSessionId: opensTab ? null : activeChatId,
            targetPaneKey: opensTab ? undefined : target.paneKey,
            pinnedConfiguredSession: pinnedChat,
            retiringSessionId: opensTab ? activeChatId : undefined,
            retiringPaneKey: opensTab ? target.paneKey : undefined,
            verifyAbsentForRecovery: plan.kind === 'recover-absent',
            agent: target.agent,
            excludedSessionIds: excludedChatSessionIds,
            excludedHandles,
            advisory,
            throwOnProbeError: advisory,
          }),
        );
      }
      if (activeChatId) {
        return withPlan(
          await probeOrcaChatIdle(this.runner, command, activeChatId, undefined, undefined, {
            throwOnProbeError: advisory,
          }),
        );
      }
      return withPlan({
        idle: false,
        reason: 'Authoritative chat idle check required',
      });
    }
    if (target.workspacePath) {
      const opensTab = plan.kind !== 'reuse';
      const verifyAbsentForRecovery = plan.kind === 'recover-absent' ||
        (plan.kind === 'spawn-unbound' && Boolean(target.sessionId?.trim()));
      // A fresh tab is created empty, so its retained siblings must not block the wakeup; a bound
      // tab is the only composer that can receive the pointer. A rotation additionally waits for
      // the slot it replaces to finish, because that tab is closed after the launch commits.
      return withPlan(
        await checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
          worktreeId: target.worktreeId,
          targetTerminalHandle: opensTab ? null : target.terminalHandle,
          targetPaneKey: opensTab ? undefined : target.paneKey,
          retiringTerminalHandle: opensTab ? target.terminalHandle : undefined,
          retiringPaneKey: opensTab ? target.paneKey : undefined,
          verifyAbsentForRecovery,
          agent: target.agent,
          excludedHandles,
          advisory, throwOnProbeError: advisory, readScreen: this.readScreen,
        }),
      );
    }
    if (target.terminalHandle) {
      return withPlan(
        await probeOrcaTerminalIdle(this.runner, command, target.terminalHandle, target.workspacePath, undefined, {
          throwOnProbeError: advisory, readScreen: this.readScreen,
        }),
      );
    }
    return withPlan({
      idle: false,
      reason: 'Authoritative terminal idle check required',
    });
  }

  private defer(
    mailboxId: string,
    target: OrcaWakeTarget,
    reason: string,
  ): Extract<WakeupDriverOutcome, { kind: 'defer' }> {
    return { kind: 'defer', reason, expectedRevision: target.bindingRevision ?? 0 };
  }

  /**
   * Wait for a freshly opened tab to become the only composer this wakeup may write into. The
   * workspace probe ignores retained tabs (including an unsent human draft) and confirms the new
   * tab itself is idle before the pointer is written.
   */
  private waitFreshTabIdle(
    target: OrcaWakeTarget,
    terminalHandle: string,
    command: string,
    excludedHandles: ReadonlySet<string>,
    signal?: AbortSignal,
  ): Promise<OrcaIdleResult> {
    if (this.idleCheck) {
      return this.idleCheck();
    }
    return waitFreshOrcaTabIdle(this.runner, command, target, terminalHandle, {
      excludedHandles, signal, timeoutMs: this.freshTabIdleTimeoutMs, readScreen: this.readScreen,
    });
  }

  /**
   * Retire one replaced terminal, retrying a close that failed on an earlier wakeup. The retired
   * handle is durable only while the close is unconfirmed: a tab another mailbox actively claimed
   * since the launch is cleared without touching it, a transient failure reports and stays
   * retryable, and a deterministic Orca refusal parks the target for an operator.
   */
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
    if (effectiveOrcaSurface(target) === 'chat') {
      const botName = target.targetBot?.trim();
      const retiredChatId = botName ? normalizeOrcaSessionId(target.retiredOrcaSessionId) : undefined;
      if (!botName || !retiredChatId) return { revision };
      const clearBotRetirement = (): { revision: number; target?: OrcaWakeTarget } => {
        const updated = this.store.updateWakeDriverConfigIfCurrent(mailboxId, revision, { retiredOrcaSessionId: undefined });
        if (updated.superseded) return { revision };
        const next = readOrcaWakeTarget(updated.target);
        return { revision: next.bindingRevision ?? revision, target: next };
      };
      const otherChatClaims = () => claimedOrcaTerminals(this.store, mailboxId, target, { includeRetired: false }).chatSessionIds;
      if (retiredChatId === normalizeOrcaSessionId(currentChatId) || retiredChatId === resolvedBot?.homeChatId || otherChatClaims().has(retiredChatId) || (resolvedBot && !resolvedBot.openChats.some(chat => chat.id === retiredChatId))) {
        return clearBotRetirement();
      }
      try {
        if (this.store.getWakeTarget(mailboxId)?.bindingRevision !== revision) return { revision };
        if (otherChatClaims().has(retiredChatId)) return clearBotRetirement();
        const closed = await closeOrcaBotChat(this.runner, command, botName, retiredChatId, { cwd: resolvedBot?.workspacePath ?? target.workspacePath, worktreeId: resolvedBot?.worktreeId ?? target.worktreeId });
        if (closed.status === 'closed' || closed.status === 'already-closed') return clearBotRetirement();
        if (isPermanentBotChatCloseRefusal(closed.reason)) return { ...clearBotRetirement(), warning: `Retired bot chat ${retiredChatId} not closed (${closed.reason ?? 'refused'})` };
        return { revision, warning: `Retired bot chat ${retiredChatId} left open (${closed.reason ?? 'refused'})` };
      } catch (error) {
        this.report(error);
        return { revision, warning: `Retired bot chat close failed (${retiredChatId}): ${error instanceof Error ? error.message : String(error)}` };
      }
    }
    const retiredHandle = target.retiredTerminalHandle?.trim();
    if (!retiredHandle) return { revision };
    const clearRetirement = (): { revision: number; target?: OrcaWakeTarget } => {
      const updated = this.store.updateWakeDriverConfigIfCurrent(mailboxId, revision, { retiredTerminalHandle: undefined });
      if (updated.superseded) return { revision };
      const next = readOrcaWakeTarget(updated.target);
      return { revision: next.bindingRevision ?? revision, target: next };
    };
    // Ownership is re-read at the destructive boundary: the launch was authorized from an earlier
    // snapshot, but a sibling may have bound this tab since. Only active claims block the close.
    const otherClaims = () => claimedOrcaTerminals(this.store, mailboxId, target, { includeRetired: false }).handles;
    if (retiredHandle === terminalHandle?.trim() || otherClaims().has(retiredHandle)) return clearRetirement();
    try {
      if (!this.idleCheck) {
        const idle = target.workspacePath
          ? await checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
              worktreeId: target.worktreeId, targetTerminalHandle: null, retiringTerminalHandle: retiredHandle, agent: target.agent,
              excludedHandles: otherClaims(),
            })
          : await probeOrcaTerminalIdle(this.runner, command, retiredHandle);
        if (!idle.idle) return { revision, warning: idle.reason ?? 'Retired terminal is busy' };
      }
      if (this.store.getWakeTarget(mailboxId)?.bindingRevision !== revision) return { revision };
      if (otherClaims().has(retiredHandle)) return clearRetirement();
      await closeOrcaWorkspaceTerminal(this.runner, command, target.workspacePath ?? '', retiredHandle, undefined, target.worktreeId);
      return clearRetirement();
    } catch (error) {
      if (error instanceof OrcaTerminalCloseRejectedError) {
        // Retrying a deterministic refusal would loop forever on the 10s backoff.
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

  /** A restored pane can move to a new handle only after its original handle disappears. */
  private async retainedHandleBlockReason(
    command: string,
    workspacePath: string,
    terminalHandle: string,
    advisory = false,
    worktreeId?: string,
  ): Promise<string | undefined> {
    const presence = await inspectOrcaWorkspaceTerminal(
      this.runner, command, workspacePath, terminalHandle, undefined, undefined, advisory, worktreeId,
    );
    if (presence === 'live') return 'Bound terminal is still live';
    if (presence === 'unusable') return 'Terminal is disconnected or not writable';
    return undefined;
  }

  private async boundTerminalReappeared(
    target: OrcaWakeTarget,
    command: string,
    workspacePath: string,
  ): Promise<boolean> {
    if (this.idleCheck || (!target.terminalHandle && !target.paneKey)) return false;
    return (await inspectOrcaWorkspaceTerminal(
      this.runner, command, workspacePath, target.terminalHandle, undefined, target.paneKey, false, target.worktreeId,
    )) !== 'absent';
  }

  private async deliver(
    mailboxId: string,
    target: OrcaWakeTarget,
    preview: MailboxCheckResult,
    options: {
      plan: Exclude<OrcaWakePlan, { kind: 'defer' }>;
      dedicatedTab: boolean;
      excludedHandles: ReadonlySet<string>;
      excludedChatSessionIds: ReadonlySet<string>;
      signal?: AbortSignal;
      resolvedBot?: ResolvedOrcaBot;
      onDeliveryBegun: (pendingDisplayName?: string, targetRef?: { terminalHandle?: string; orcaSessionId?: string }) => void;
    },
    setActiveRevision: (revision: number) => void,
  ): Promise<WakeupDriverOutcome> {
    const command = target.orcaCommand ?? this.command;
    const resolvedBot = options.resolvedBot;
    const isChat = target.driver === 'orca-terminal' && effectiveOrcaSurface(target) === 'chat';
    const pinnedChat = isChat && isPinnedOrcaChat(target);
    const fixedBot = Boolean(resolvedBot) && isChat && this.isFixedBotTarget(target);
    const pinnedChatId = isChat ? pinnedOrcaChatSessionId(target) : undefined;
    let activeRevision = target.bindingRevision ?? 0;
    let rebound = false;
    let checkedTerminal = false;
    let terminalHandle = target.terminalHandle;
    let orcaSessionId = isChat ? (pinnedChatId ?? normalizeOrcaSessionId(target.orcaSessionId)) : undefined;
    let observedPaneKey = target.paneKey;
    if (resolvedBot && fixedBot) {
      if (!resolvedBot.homeChatId) return this.defer(mailboxId, target, `Orca bot ${resolvedBot.name} has no open Home Chat`);
      if (orcaSessionId !== resolvedBot.homeChatId) {
        orcaSessionId = resolvedBot.homeChatId;
        observedPaneKey = undefined;
        rebound = true;
      }
    }
    const storedTarget = this.store.getWakeTarget(mailboxId);
    const storedCfg = storedTarget ? readOrcaDriverConfig(storedTarget) : undefined;
    if (resolvedBot && (storedCfg?.worktreeId !== resolvedBot.worktreeId || storedCfg?.workspacePath !== resolvedBot.workspacePath)) {
      rebound = true;
    }
    let warning: string | undefined;
    const appendWarning = (message: string): void => {
      warning = warning === undefined ? message : `${warning}; ${message}`;
    };
    let retirementAttempted = false;
    const attemptRetirement = async (): Promise<{ parked?: OrcaTerminalCloseRejectedError }> => {
      retirementAttempted = true;
      const retirement = await this.retireReplacedTerminal(
        mailboxId, target, terminalHandle, command, activeRevision, orcaSessionId, resolvedBot,
      );
      if (retirement.warning !== undefined) appendWarning(retirement.warning);
      // Clearing the durable retirement bumps the binding revision; later CAS steps must see it.
      if (retirement.target) target = this.applyBotWorkspace(retirement.target, resolvedBot);
      activeRevision = retirement.revision;
      setActiveRevision(activeRevision);
      return { parked: retirement.parked };
    };
    const needsRotation = options.plan.kind === 'rotate';
    let rotated = false;
    let worktreeSynced = false;
    const canSyncWorktree = (workspacePath: string | undefined): workspacePath is string =>
      !worktreeSynced && Boolean(workspacePath) && target.driver === 'orca-terminal' &&
      !target.targetBot && !target.worktreeId?.startsWith('folder:') &&
      target.rotateAfterWaves !== undefined && !this.idleCheck;
    const resolvedComment =
      target.workspaceComment ??
      (!target.targetBot && mailboxId.startsWith('stream:') ? `Dealer: ${mailboxId} pending` : undefined);
    const updateWorkspaceComment = async (): Promise<void> => {
      if (resolvedComment === undefined) return;
      try {
        await setOrcaWorkspaceMetadata(this.runner, command, target.workspacePath, { comment: resolvedComment }, {
          worktreeId: target.worktreeId,
        });
      } catch (error) {
        // The pointer is already delivered; retrying it would duplicate a wakeup.
        appendWarning(String(error));
        this.report(error);
      }
    };

    if (options.plan.kind !== 'reuse') {
      // Rotation opens a new session tab and retires the replaced tab after launch commits.
      if (!target.workspacePath) {
        throw new Error(`Orca session rotation requires a workspacePath: ${mailboxId}`);
      }
      const workspacePath = target.workspacePath;
      if (isChat) {
        if (needsRotation && target.targetBot && target.retiredOrcaSessionId) {
          // Retry any prior refused bot chat close lazily before overwriting retiredOrcaSessionId;
          // never block or park the new wave if the user is still viewing the old chat.
          await attemptRetirement();
        }
        if (canSyncWorktree(workspacePath)) {
          worktreeSynced = true;
          await this.syncStandingWorktree(mailboxId, target, command, workspacePath, activeRevision, undefined, orcaSessionId);
        }
        if (options.plan.kind === 'recover-absent' && !this.idleCheck && orcaSessionId) {
          const liveChats = await listOrcaWorkspaceChats(this.runner, command, workspacePath, workspacePath, options.signal, false, target.worktreeId);
          if (liveChats.some(chat => chat.orcaSessionId === orcaSessionId)) {
            return this.defer(mailboxId, target, 'Bound Orca chat session reappeared before replacement launch');
          }
        }
        const spawned = await launchFencedOrcaWorkspaceTerminal(this.store, this.runner, mailboxId, {
          surface: 'chat',
          command,
          workspacePath,
          worktreeId: target.worktreeId,
          persistResolvedWorkspace: Boolean(resolvedBot),
          agent: target.agent,
          expectedRevision: activeRevision,
          signal: options.signal,
          now: this.now(),
          resetCompletedWaves: needsRotation,
        });
        if (!spawned.committed) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
        orcaSessionId = spawned.orcaSessionId;
        observedPaneKey = spawned.paneKey;
        target = this.applyBotWorkspace(spawned.target, resolvedBot);
        activeRevision = target.bindingRevision ?? 0;
        setActiveRevision(activeRevision);
        rotated = needsRotation;
        if (resolvedBot && orcaSessionId) {
          rebound = false;
          try {
            await renameOrcaChat(this.runner, command, orcaSessionId, buildOrcaBotChatTitle(mailboxId, preview), {
              cwd: workspacePath, worktreeId: resolvedBot.worktreeId, signal: options.signal,
            });
          } catch (error) {
            appendWarning(`Orca chat rename failed (${orcaSessionId}): ${error instanceof Error ? error.message : String(error)}`);
          }
        }
        if (target.targetBot) {
          await attemptRetirement();
        } else {
          retirementAttempted = true;
        }
        if (!this.idleCheck && orcaSessionId) {
          const ready = await probeOrcaChatIdle(this.runner, command, orcaSessionId, workspacePath, options.signal, {
            allowEmptyFreshLaunch: true,
          });
          if (!ready.idle) {
            const deferred = this.defer(
              mailboxId,
              target,
              ready.reason ?? (needsRotation
                ? 'Chat session rotated; waiting for chat readiness before wakeup'
                : 'Chat session launched; waiting for chat readiness before wakeup'),
            );
            return needsRotation ? { ...deferred, rotated: true } : deferred;
          }
          if (ready.paneKey) observedPaneKey = ready.paneKey;
        }
        checkedTerminal = true;
      } else {
        // A previous rotation's close may still be unconfirmed. Retry it before this launch, because
        // the launch patch would overwrite the persisted retired handle; until it closes, the next
        // rotation is deferred so a slot never loses track of a live retired terminal.
        if (needsRotation && target.retiredTerminalHandle) {
          const prior = await this.retireReplacedTerminal(mailboxId, target, terminalHandle, command, activeRevision);
          if (prior.parked) return { kind: 'noop', reason: prior.parked.message };
          if (this.store.getWakeTarget(mailboxId)?.bindingRevision !== prior.revision) {
            return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
          }
          if (prior.target) target = prior.target;
          activeRevision = prior.revision;
          setActiveRevision(activeRevision);
          if (target.retiredTerminalHandle) {
            return this.defer(mailboxId, target, prior.warning ?? 'Retired terminal close pending before next rotation');
          }
        }
        if (canSyncWorktree(workspacePath)) {
          worktreeSynced = true;
          await this.syncStandingWorktree(mailboxId, target, command, workspacePath, activeRevision, target.terminalHandle);
        }
        if (options.plan.kind === 'recover-absent' && await this.boundTerminalReappeared(target, command, workspacePath)) {
          return this.defer(mailboxId, target, 'Bound Orca terminal reappeared before replacement launch');
        }
        const spawned = await launchFencedOrcaWorkspaceTerminal(this.store, this.runner, mailboxId, {
          command,
          workspacePath,
          worktreeId: target.worktreeId,
          agent: target.agent,
          interactiveCommand: target.interactiveCommand, resumeCommand: target.resumeCommand, sessionId: target.sessionId, expectedRevision: activeRevision,
          signal: options.signal,
          now: this.now(),
          resetCompletedWaves: needsRotation,
        });
        if (!spawned.committed) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
        terminalHandle = spawned.handle;
        target = spawned.target;
        activeRevision = target.bindingRevision ?? 0;
        setActiveRevision(activeRevision);
        rotated = needsRotation;
        // One slot keeps at most one live terminal: the replacement is committed, so the retired
        // tab is closed before the pointer is written. A deterministic refusal parks the target.
        const retirement = await attemptRetirement();
        if (retirement.parked) return { kind: 'noop', reason: retirement.parked.message };
        const idle = await this.waitFreshTabIdle(target, terminalHandle, command, options.excludedHandles, options.signal);
        if (!idle.idle) {
          const deferred = this.defer(
            mailboxId,
            target,
            idle.reason ?? (needsRotation
              ? 'Session rotated; waiting for tui-idle before wakeup'
              : 'Terminal spawned; waiting for tui-idle before wakeup'),
          );
          return needsRotation ? { ...deferred, rotated: true } : deferred;
        }
        checkedTerminal = true;
      }
    } else if (isChat && resolvedBot && options.plan.needsOpen && orcaSessionId) {
      await openOrcaBotChat(this.runner, command, resolvedBot.name, orcaSessionId, { cwd: resolvedBot.workspacePath, worktreeId: resolvedBot.worktreeId, signal: options.signal });
      const ready = await probeOrcaChatIdle(this.runner, command, orcaSessionId, resolvedBot.workspacePath, options.signal);
      if (!ready.idle) return this.defer(mailboxId, target, ready.reason ?? 'Bot chat opened; waiting for chat readiness before wakeup');
      if (ready.paneKey && ready.paneKey !== observedPaneKey) { observedPaneKey = ready.paneKey; rebound = true; }
      // Leave checkedTerminal=false so the shared pre-send checkOrcaChatWorkspaceIdle verifies
      // live chat state, root agents, and descendant worktree quiescence before sending.
    } else if (isChat && resolvedBot && (fixedBot || pinnedChat)) {
      // Authoritative Bot Home Chat or pinned Bot chat is already selected; pre-send idle check runs below.
    } else if (isChat && ((!orcaSessionId && !target.paneKey) || !this.idleCheck) && target.workspacePath) {
      const chatPlan = await planOrcaWorkspaceChat(this.runner, command, target.workspacePath, options.signal, {
        worktreeId: target.worktreeId,
        agent: target.agent,
        preferredSessionId: normalizeOrcaSessionId(target.orcaSessionId),
        configuredSessionId: pinnedChatId,
        dedicatedTab: options.dedicatedTab,
        excludedSessionIds: options.excludedChatSessionIds,
      });
      if (chatPlan.kind === 'absent-pinned' || chatPlan.kind === 'busy') {
        return this.defer(mailboxId, target, chatPlan.reason);
      }
      if (chatPlan.kind === 'existing') {
        const liveClaims = claimedOrcaTerminals(this.store, mailboxId, target);
        if (
          liveClaims.chatSessionIds.has(chatPlan.orcaSessionId) ||
          (!options.dedicatedTab && chatPlan.orcaSessionId !== normalizeOrcaSessionId(target.orcaSessionId) && this.needsDedicatedTab(mailboxId, target))
        ) {
          return this.defer(mailboxId, target, 'Orca chat session ownership changed during selection');
        }
        const sameSession = chatPlan.orcaSessionId === normalizeOrcaSessionId(target.orcaSessionId);
        orcaSessionId = chatPlan.orcaSessionId;
        observedPaneKey = sameSession ? (chatPlan.paneKey ?? target.paneKey) : chatPlan.paneKey;
        rebound = !sameSession || (observedPaneKey !== undefined && observedPaneKey !== target.paneKey);
      } else {
        if (target.orcaSessionId) {
          const idle = await checkOrcaChatWorkspaceIdle(this.runner, command, target.workspacePath, options.signal, {
            worktreeId: target.worktreeId,
            targetSessionId: null,
            retiringSessionId: target.orcaSessionId,
            retiringPaneKey: target.paneKey,
            agent: target.agent,
            excludedSessionIds: options.excludedChatSessionIds,
            excludedHandles: options.excludedHandles,
            verifyAbsentForRecovery: true,
          });
          if (!idle.idle) return this.defer(mailboxId, target, idle.reason ?? 'Workspace is busy');
        }
        if (canSyncWorktree(target.workspacePath)) {
          worktreeSynced = true;
          await this.syncStandingWorktree(mailboxId, target, command, target.workspacePath, activeRevision, undefined, orcaSessionId);
        }
        const launched = await launchFencedOrcaWorkspaceTerminal(this.store, this.runner, mailboxId, {
          surface: 'chat',
          command,
          workspacePath: target.workspacePath,
          worktreeId: target.worktreeId,
          agent: target.agent,
          expectedRevision: activeRevision,
          signal: options.signal,
          now: this.now(),
        });
        if (!launched.committed) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
        orcaSessionId = launched.orcaSessionId;
        observedPaneKey = launched.paneKey;
        target = launched.target;
        activeRevision = target.bindingRevision ?? 0;
        setActiveRevision(activeRevision);
        retirementAttempted = true;
        if (!this.idleCheck && orcaSessionId) {
          const ready = await probeOrcaChatIdle(this.runner, command, orcaSessionId, target.workspacePath, options.signal, {
            allowEmptyFreshLaunch: true,
          });
          if (!ready.idle) {
            return this.defer(mailboxId, target, ready.reason ?? 'Chat session launched; waiting for chat readiness before wakeup');
          }
          if (ready.paneKey) observedPaneKey = ready.paneKey;
        }
        checkedTerminal = true;
      }
    } else if (
      !isChat &&
      ((!terminalHandle && !target.paneKey) || !this.idleCheck) &&
      target.workspacePath &&
      target.driver === 'orca-terminal'
    ) {
      // Real Orca mode re-resolves before every send so a terminal closed since the last delivery
      // is rebound (or respawned) before the external boundary is crossed; `preferredHandle` keeps
      // a live binding without spawning a second terminal. Tests that inject an authoritative idle
      // check only resolve when no handle exists yet.
      const plan = await planOrcaWorkspaceTerminal(this.runner, command, target.workspacePath, undefined, {
        worktreeId: target.worktreeId,
        agent: target.agent,
        preferredHandle: target.terminalHandle, preferredPaneKey: target.paneKey, sessionId: target.sessionId,
        dedicatedTab: options.dedicatedTab,
        excludedHandles: options.excludedHandles,
      });
      if (plan.kind === 'unusable') return this.defer(mailboxId, target, 'Terminal is disconnected or not writable');
      // Another mailbox may have claimed a tab while Orca was listing the workspace.
      if (plan.kind !== 'create' && (
        claimedOrcaTerminals(this.store, mailboxId, target).handles.has(plan.handle) ||
        (!options.dedicatedTab && plan.handle !== target.terminalHandle && this.needsDedicatedTab(mailboxId, target))
      )) {
        return this.defer(mailboxId, target, 'Orca terminal ownership changed during selection');
      }
      if (plan.kind !== 'create' && target.terminalHandle && plan.handle !== target.terminalHandle) {
        const reason = await this.retainedHandleBlockReason(command, target.workspacePath, target.terminalHandle, false, target.worktreeId);
        if (reason) return this.defer(mailboxId, target, reason);
      }
      if (plan.kind === 'existing') {
        terminalHandle = plan.handle;
        rebound = plan.handle !== target.terminalHandle;
      } else {
        if (plan.kind === 'create' && (target.terminalHandle || target.paneKey || target.sessionId?.trim())) {
          const idle = await checkOrcaWorkspaceIdle(this.runner, command, target.workspacePath, undefined, {
            worktreeId: target.worktreeId,
            targetTerminalHandle: null,
            retiringTerminalHandle: target.terminalHandle,
            retiringPaneKey: target.paneKey,
            agent: target.agent,
            excludedHandles: options.excludedHandles,
            verifyAbsentForRecovery: true,
          });
          if (!idle.idle) return this.defer(mailboxId, target, idle.reason ?? 'Workspace is busy');
          if (await this.boundTerminalReappeared(target, command, target.workspacePath)) {
            return this.defer(mailboxId, target, 'Bound Orca terminal reappeared before replacement launch');
          }
        }
        if (canSyncWorktree(target.workspacePath)) {
          worktreeSynced = true;
          await this.syncStandingWorktree(mailboxId, target, command, target.workspacePath, activeRevision, target.terminalHandle);
        }
        const launched = await launchFencedOrcaWorkspaceTerminal(this.store, this.runner, mailboxId, {
          command,
          workspacePath: target.workspacePath,
          worktreeId: target.worktreeId,
          agent: target.agent,
          interactiveCommand: target.interactiveCommand, resumeCommand: target.resumeCommand, sessionId: target.sessionId, expectedRevision: activeRevision,
          signal: options.signal,
          now: this.now(),
          ...(plan.kind === 'shell' ? { shellTerminalHandle: plan.handle } : {}),
        });
        if (!launched.committed) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
        terminalHandle = launched.handle;
        target = launched.target;
        activeRevision = target.bindingRevision ?? 0;
        setActiveRevision(activeRevision);
        // A close from an earlier rotation may still be pending; retry it before the pointer.
        // A deterministic refusal parks the target instead of writing a pointer.
        const pending = await attemptRetirement();
        if (pending.parked) return { kind: 'noop', reason: pending.parked.message };
        if (plan.kind === 'shell') {
          return this.defer(mailboxId, target, 'Terminal spawned; waiting for tui-idle before wakeup');
        }
        const idle = await this.waitFreshTabIdle(target, terminalHandle, command, options.excludedHandles, options.signal);
        if (!idle.idle)
          return this.defer(mailboxId, target, idle.reason ?? 'Terminal spawned; waiting for tui-idle before wakeup');
        checkedTerminal = true;
      }
    }
    // A retired terminal whose close failed earlier is retried on every wakeup, even when this
    // flush reuses a live binding instead of launching a replacement.
    if (!retirementAttempted) {
      const pending = await attemptRetirement();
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
    if (isChat && !orcaSessionId) {
      throw new Error('orca-terminal chat wake target requires orcaSessionId or workspacePath');
    }
    if (target.driver === 'orca-terminal' && !isChat && !terminalHandle) {
      throw new Error('orca-terminal wake target requires terminalHandle or workspacePath');
    }
    if (isChat && orcaSessionId && !this.idleCheck && !checkedTerminal) {
      const liveClaims = claimedOrcaTerminals(this.store, mailboxId, target);
      const idle = target.workspacePath
        ? await checkOrcaChatWorkspaceIdle(this.runner, command, target.workspacePath, options.signal, {
            worktreeId: target.worktreeId,
            targetSessionId: orcaSessionId,
            targetPaneKey: observedPaneKey,
            pinnedConfiguredSession: pinnedChat || fixedBot,
            requireTarget: true,
            agent: target.agent,
            excludedSessionIds: liveClaims.chatSessionIds,
            excludedHandles: liveClaims.handles,
          })
        : await probeOrcaChatIdle(this.runner, command, orcaSessionId, undefined, options.signal);
      if (!idle.idle) return this.defer(mailboxId, target, idle.reason ?? 'Chat session is busy');
      if (idle.paneKey && idle.paneKey !== observedPaneKey) {
        observedPaneKey = idle.paneKey;
        rebound = true;
      }
    }
    if (!isChat && target.driver === 'orca-terminal' && terminalHandle && !this.idleCheck && !checkedTerminal) {
      const idle = await checkOrcaPointerIdle(this.runner, command, target, terminalHandle, {
        excludedHandles: claimedOrcaTerminals(this.store, mailboxId, target).handles,
        signal: options.signal, readScreen: this.readScreen,
      });
      if (!idle.idle) return this.defer(mailboxId, target, idle.reason ?? 'Terminal is busy');
    }
    if (isChat && orcaSessionId && claimedOrcaTerminals(this.store, mailboxId, target).chatSessionIds.has(orcaSessionId)) {
      return this.defer(mailboxId, target, 'Orca chat session ownership changed before delivery');
    }
    if (!isChat && target.driver === 'orca-terminal' && terminalHandle && claimedOrcaTerminals(this.store, mailboxId, target).handles.has(terminalHandle)) {
      return this.defer(mailboxId, target, 'Orca terminal ownership changed before delivery');
    }
    if (rebound) {
      // Publish the recovered handle/session before sending so a sibling cannot select it during the send.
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
      setActiveRevision(activeRevision);
    }
    let metadataInitializedBeforePointer = false;
    const pendingDisplayName = target.completedWaves === 0 && !preview.deliveryId
      ? normalizeOrcaWorkspaceDisplayName(target.workspaceDisplayName)
      : undefined;
    if (pendingDisplayName !== undefined) {
      const init = await applyOrcaWorkspaceMetadata(this.store, this.runner, mailboxId, activeRevision, {
        command,
        workspacePath: target.workspacePath,
        worktreeId: target.worktreeId,
        comment: resolvedComment,
        displayName: pendingDisplayName,
        cwd: target.workspacePath,
        signal: options.signal,
      });
      if (init.superseded) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
      if (init.warning !== undefined) {
        appendWarning(init.warning);
        this.report(init.error ?? new Error(init.warning));
      }
      if (init.target) target = this.applyBotWorkspace(readOrcaWakeTarget(init.target), resolvedBot);
      activeRevision = init.revision;
      setActiveRevision(activeRevision);
      metadataInitializedBeforePointer = true;
    }
    // The pointer is the only external effect left; fence it so a crash or an unconfirmed send
    // stays parked instead of being replayed by the next tick or restart.
    const deliveredSequence = maxPreviewSequence(preview);
    const pinnedSession = pinnedOrcaDeliverySession(target, terminalHandle, orcaSessionId);
    const fenced = this.store.beginWakeDelivery(mailboxId, activeRevision, { deliveredSequence, pinnedSession });
    if (!fenced) return { kind: 'noop', reason: 'Wake launch superseded by a newer binding' };
    options.onDeliveryBegun(target.workspaceDisplayName, { terminalHandle, orcaSessionId });
    let sentRequestId: string | undefined;
    if (target.driver === 'orca-run') {
      const output = await orcaMutationRunner(this.runner)({
        command,
        args: [
          'orchestration',
          'send',
          '--to',
          `run:${target.runId}`,
          '--subject',
          `Dealer wakeup (${mailboxId})`,
          '--body',
          pointer,
          '--json',
        ],
        cwd: target.workspacePath,
      });
      if (output.exitCode !== undefined && output.exitCode !== 0) {
        throw new Error(`Orca orchestration send exited ${output.exitCode}`);
      }
      if (JSON.parse(output.stdout).ok === false) {
        throw new Error('Orca wakeup delivery failed');
      }
    } else if (isChat) {
      const sent = await sendOrcaChatMessage(this.runner, command, orcaSessionId!, pointer, {
        cwd: target.workspacePath,
        worktreeId: target.worktreeId,
        signal: options.signal,
      });
      sentRequestId = sent.requestId;
    } else {
      await sendOrcaTerminalText(this.runner, command, terminalHandle!, pointer, {
        cwd: target.workspacePath,
        waitSubmit: DEFAULT_ORCA_WAIT_SUBMIT_SECONDS,
        expectedAgent: target.agent,
      });
    }

    if (!metadataInitializedBeforePointer) await updateWorkspaceComment();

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
    return {
      kind: 'delivered',
      pointer,
      rotated,
      ...(warning !== undefined ? { warning } : {}),
    };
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
    subscribeReadiness: orcaReadinessSubscription(options),
    deliver: (context) => new OrcaWakeDelivery(context, options).run(context),
    probeSlot: (context) => new OrcaWakeDelivery(context, options).probe(context),
  };
}

export function createOrcaWakeupDrivers(options: OrcaWakeupDriverOptions = {}): readonly WakeupDriver[] {
  return [createOrcaTerminalWakeupDriver(options), createOrcaRunWakeupDriver(options)];
}
