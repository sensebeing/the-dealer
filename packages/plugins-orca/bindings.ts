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

export function validateOrcaBinding(
  binding: OrcaTopicBinding,
  kind?: string,
  executorConfig?: Record<string, unknown>,
): void {
  if (binding.agent !== undefined) orcaAgent(binding.agent);
  const bindingSurface = parseOrcaSurface(binding.surface);
  const configSurface = parseOrcaSurface(executorConfig?.surface);
  const effectiveSurface = bindingSurface ?? configSurface ?? 'terminal';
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
    const explicitMode = normalizeConversationModeInput(binding) ?? normalizeConversationModeInput(executorConfig);
    const mode = orcaMailboxBinding(binding, explicitMode).mode;
    if (binding.executor === 'orca-spawn' || mode !== 'wave') {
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
    (binding.executor === 'orca' && (binding.rotateAfterWaves !== undefined || binding.streamKey !== undefined || binding.workspacePath !== undefined || binding.runId !== undefined || binding.terminalHandle !== undefined)) ? 'wave' : 'spawn');
  return { mailboxId: binding.mailboxId, streamKey: binding.streamKey, mode,
    ...(binding.executor === 'orca-wave' || (binding.executor === 'orca' && (mode === 'wave' || mode === 'fixed')) ? { stream: true } : {}) };
}

export function syncOrcaTopicWakeTarget(ctx: {
  binding: OrcaTopicBinding; mailboxId: string; projectRoot?: string; store: MailboxStore;
  wave?: { rotateAfterWaves?: number }; addressing?: MailboxTopicBinding;
}): void {
  const { binding, mailboxId, projectRoot, store } = ctx;
  const effectiveMode = ctx.addressing?.mode ?? orcaMailboxBinding(binding, normalizeConversationModeInput(binding)).mode;
  if (!((binding.executor === 'orca-wave' || (binding.executor === 'orca' && effectiveMode !== 'spawn')) && (binding.workspacePath || binding.runId || binding.terminalHandle))) return;
  const { workspacePath, worktreeId, runId, terminalHandle, autoCreateWorkspace, workspaceComment, wakeupPrefix, coalesceMs, rotateAfterWaves, interactiveCommand } = binding;
  const current = store.getWakeTarget(mailboxId);
  const resolvedRotateAfterWaves = resolveOrcaWaveRotateAfterWaves({
    mode: effectiveMode, bindingRotateAfterWaves: rotateAfterWaves,
    waveRotateAfterWaves: ctx.wave?.rotateAfterWaves, managesWorkspace: Boolean(workspacePath), runId, pinnedTerminalHandle: terminalHandle,
  });
  const resolvedAutoCreateWorkspace = resolveOrcaManagedAutoCreateWorkspace({
    explicitAutoCreate: autoCreateWorkspace, managesWorkspace: Boolean(workspacePath), hasRepoRoot: Boolean(projectRoot),
    runId, pinnedTerminalHandle: terminalHandle,
  });
  const identityPatch = resolveConfiguredOrcaWakeTargetPatch(current, {
    mailboxId, runId, workspacePath, worktreeId, configuredTerminalHandle: terminalHandle,
    configuredAgent: binding.agent ? orcaAgent(binding.agent) : undefined,
    configuredSurface: binding.surface,
    configuredSessionId: binding.sessionId, configuredInteractiveCommand: interactiveCommand,
    configuredResumeCommand: binding.resumeCommand, hasTopicBinding: true, authoritativeConfig: true,
  });
  store.upsertWakeTarget(mailboxId, {
    ...identityPatch,
    wakeupPrefix, coalesceMs: coalesceMs ?? 0,
    rotateAfterWaves: resolvedRotateAfterWaves,
    driverConfig: {
      ...identityPatch.driverConfig,
      workspacePath, runId, repoRoot: projectRoot,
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
