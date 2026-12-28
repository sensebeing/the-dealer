import type { OrcaTopicBinding } from './executors.ts';
import { normalizeOrcaSessionId, parseOrcaSurface } from './chat.ts';
import { orcaAgent } from './workspace.ts';
import { effectiveOrcaSurface, hasPinnedOrcaTarget, pinOrcaTerminalSessionMailbox, readOrcaDriverConfig, resolveConfiguredOrcaWakeTargetPatch, resolveOrcaManagedAutoCreateWorkspace, resolveOrcaWaveRotateAfterWaves } from './wakeup.ts';
import { baseStreamKeyOf, resolveTopicAddress } from '../mailbox/index.ts';
import type { MailboxStore, MailboxTopicBinding, WakeTargetState } from '../mailbox/index.ts';
import { normalizeConversationModeInput } from '../core-types/index.ts';

function hasNonEmptyString(value: unknown): boolean {
  return typeof value === 'string' && value.trim().length > 0;
}

/** Single owner of receiver-local Orca targetBot resolution across validation, sync, and enqueue. */
export function resolveEffectiveOrcaTargetBot(
  binding?: Pick<OrcaTopicBinding, 'targetBot'>,
  executorConfig?: Record<string, unknown>,
  optionsTargetBot?: string,
): string | undefined {
  for (const candidate of [binding?.targetBot, executorConfig?.targetBot, optionsTargetBot]) {
    if (typeof candidate === 'string' && candidate.trim()) return candidate.trim();
  }
  return undefined;
}

export function validateOrcaBinding(
  binding: OrcaTopicBinding,
  kind?: string,
  executorConfig?: Record<string, unknown>,
): void {
  if (binding.agent !== undefined) orcaAgent(binding.agent);
  const targetBot = resolveEffectiveOrcaTargetBot(binding, executorConfig);
  const bindingSurface = parseOrcaSurface(binding.surface);
  const configSurface = parseOrcaSurface(executorConfig?.surface);
  if (targetBot && (bindingSurface === 'terminal' || (bindingSurface === undefined && configSurface === 'terminal'))) {
    throw new Error('Orca targetBot requires chat surface');
  }
  const effectiveSurface = bindingSurface ?? configSurface ?? (targetBot ? 'chat' : 'terminal');
  const explicitMode = normalizeConversationModeInput(binding) ?? normalizeConversationModeInput(executorConfig);
  const effectiveMode = orcaMailboxBinding(binding, explicitMode).mode;
  if (targetBot) {
    if (binding.executor === 'orca-spawn' || effectiveMode === 'spawn') {
      throw new Error('Orca targetBot cannot be combined with orca-spawn or spawn mode');
    }
    if (
      hasNonEmptyString(binding.workspacePath) ||
      hasNonEmptyString(binding.worktreeId) ||
      hasNonEmptyString(binding.projectId) ||
      binding.autoCreateWorkspace === true ||
      hasNonEmptyString(binding.sessionId) ||
      (!hasNonEmptyString(binding.targetBot) && (hasNonEmptyString(executorConfig?.cwd) || hasNonEmptyString(executorConfig?.worktreeId)))
    ) {
      throw new Error('Orca targetBot cannot be combined with workspacePath, worktreeId, projectId, autoCreateWorkspace, or sessionId');
    }
    if (effectiveMode === 'fixed' && binding.rotateAfterWaves !== undefined) {
      throw new Error('Orca targetBot in fixed mode cannot set rotateAfterWaves');
    }
  }
  if (effectiveSurface === 'chat') {
    if (hasNonEmptyString(binding.terminalHandle ?? executorConfig?.terminalHandle)) {
      throw new Error('Orca chat surface cannot be combined with terminalHandle');
    }
    if (hasNonEmptyString(binding.runId ?? executorConfig?.runId)) {
      throw new Error('Orca chat surface cannot be combined with runId');
    }
    if (
      hasNonEmptyString(binding.interactiveCommand ?? executorConfig?.interactiveCommand) ||
      hasNonEmptyString(binding.resumeCommand ?? executorConfig?.resumeCommand)
    ) {
      throw new Error('Orca chat surface does not support custom terminal commands');
    }
    if (binding.executor === 'orca-spawn' && executorConfig?.interactive === false) {
      throw new Error('Orca chat surface requires interactive orca-spawn');
    }
    if (binding.sessionId !== undefined && !normalizeOrcaSessionId(binding.sessionId)) {
      throw new Error('Invalid Orca chat sessionId');
    }
  }
  if (binding.maxConcurrency !== undefined && binding.maxConcurrency > 1) {
    if (binding.executor === 'orca-spawn' || effectiveMode !== 'wave') {
      throw new Error('Orca maxConcurrency > 1 requires wave mode');
    }
    if (
      hasPinnedOrcaTarget({
        runId: binding.runId ?? executorConfig?.runId,
        terminalHandle: binding.terminalHandle ?? executorConfig?.terminalHandle,
        sessionId: binding.sessionId,
      })
    ) {
      throw new Error('Orca maxConcurrency > 1 cannot be combined with runId, terminalHandle, or sessionId');
    }
    if (
      binding.mailboxId !== undefined &&
      (!binding.mailboxId.startsWith('stream:') || baseStreamKeyOf(binding.mailboxId.slice('stream:'.length)) !== undefined)
    ) {
      throw new Error('Orca maxConcurrency > 1 requires an unslotted stream:* mailboxId');
    }
    if (binding.streamKey !== undefined && baseStreamKeyOf(binding.streamKey) !== undefined) {
      throw new Error('Orca maxConcurrency > 1 requires an unslotted streamKey');
    }
    if (binding.mailboxId === undefined && binding.streamKey === undefined && kind !== undefined) {
      const kindStreamKey = resolveTopicAddress(kind).streamKey;
      if (kindStreamKey !== undefined && baseStreamKeyOf(kindStreamKey) !== undefined) {
        throw new Error('Orca maxConcurrency > 1 requires an unslotted topic stream');
      }
    }
  }
}

export function orcaMailboxBinding(binding: OrcaTopicBinding, explicit?: MailboxTopicBinding['mode']): MailboxTopicBinding {
  const mode = explicit ?? (binding.executor === 'orca-wave' ||
    (binding.executor === 'orca' && (binding.rotateAfterWaves !== undefined || binding.streamKey !== undefined || binding.workspacePath !== undefined || binding.targetBot !== undefined || binding.runId !== undefined || binding.terminalHandle !== undefined)) ? 'wave' : 'spawn');
  return { mailboxId: binding.mailboxId, streamKey: binding.streamKey, mode,
    ...(binding.executor === 'orca-wave' || (binding.executor === 'orca' && (mode === 'wave' || mode === 'fixed')) ? { stream: true } : {}) };
}

export function syncOrcaTopicWakeTarget(ctx: {
  binding: OrcaTopicBinding; mailboxId: string; projectRoot?: string; executorConfig?: Record<string, unknown>; store: MailboxStore;
  wave?: { rotateAfterWaves?: number }; addressing?: MailboxTopicBinding;
}): void {
  const { binding, mailboxId, projectRoot, executorConfig, store } = ctx;
  const effectiveMode = ctx.addressing?.mode ?? orcaMailboxBinding(binding, normalizeConversationModeInput(binding)).mode;
  const targetBot = resolveEffectiveOrcaTargetBot(binding, executorConfig);
  if (!((binding.executor === 'orca-wave' || (binding.executor === 'orca' && effectiveMode !== 'spawn')) && (binding.workspacePath || targetBot || binding.runId || binding.terminalHandle))) return;
  const { workspacePath, worktreeId, runId, terminalHandle, autoCreateWorkspace, workspaceComment, wakeupPrefix, coalesceMs, rotateAfterWaves, interactiveCommand } = binding;
  const current = store.getWakeTarget(mailboxId);
  const resolvedRotateAfterWaves = resolveOrcaWaveRotateAfterWaves({
    mode: effectiveMode, bindingRotateAfterWaves: rotateAfterWaves,
    waveRotateAfterWaves: ctx.wave?.rotateAfterWaves, managesWorkspace: Boolean(workspacePath || targetBot), runId, pinnedTerminalHandle: terminalHandle, targetBot,
  });
  const resolvedAutoCreateWorkspace = resolveOrcaManagedAutoCreateWorkspace({
    explicitAutoCreate: autoCreateWorkspace, managesWorkspace: Boolean(workspacePath), hasRepoRoot: Boolean(projectRoot),
    runId, pinnedTerminalHandle: terminalHandle, targetBot,
  });
  const configuredAgentInput = binding.agent ?? executorConfig?.agent;
  const configuredSurface = binding.surface ?? parseOrcaSurface(executorConfig?.surface) ?? (targetBot ? 'chat' : undefined);
  const identityPatch = resolveConfiguredOrcaWakeTargetPatch(current, {
    mailboxId, runId, workspacePath, worktreeId, targetBot, configuredTerminalHandle: terminalHandle,
    configuredAgent: configuredAgentInput !== undefined ? orcaAgent(configuredAgentInput) : undefined,
    configuredSurface,
    configuredSessionId: binding.sessionId, configuredInteractiveCommand: interactiveCommand,
    configuredResumeCommand: binding.resumeCommand, hasTopicBinding: true, authoritativeConfig: true,
  });
  store.upsertWakeTarget(mailboxId, {
    ...identityPatch,
    wakeupPrefix, coalesceMs: coalesceMs ?? 0,
    rotateAfterWaves: resolvedRotateAfterWaves,
    driverConfig: {
      ...identityPatch.driverConfig,
      ...(targetBot ? { targetBot } : { workspacePath }),
      runId, repoRoot: targetBot ? undefined : projectRoot,
      autoCreateWorkspace: resolvedAutoCreateWorkspace, workspaceComment,
    },
  });
}

export function pinDeliveredOrcaMailbox(store: MailboxStore, mailboxId: string, target: WakeTargetState): string {
  if (target.pendingWake || target.driver !== 'orca-terminal') return mailboxId;
  const cfg = readOrcaDriverConfig(target);
  if (effectiveOrcaSurface(cfg) === 'chat') {
    return typeof cfg.orcaSessionId === 'string' && cfg.orcaSessionId.trim()
      ? pinOrcaTerminalSessionMailbox(store, mailboxId, undefined, { orcaSessionId: cfg.orcaSessionId })
      : mailboxId;
  }
  return typeof cfg.terminalHandle === 'string' && cfg.terminalHandle.trim()
    ? pinOrcaTerminalSessionMailbox(store, mailboxId, cfg.terminalHandle)
    : mailboxId;
}
