import { existsSync, realpathSync } from 'node:fs';
import { defaultAgentLaunchCommand, trustAntigravityWorkspace } from '../plugins-agent-host/hosts.ts';
import { beforeExternalEffect } from '../plugins-executor/index.ts';
import { execFileSync } from 'node:child_process';
import { randomInt } from 'node:crypto';
import { basename, dirname, join, resolve } from 'node:path';
import { homedir, tmpdir } from 'node:os';
import { CommandNotStartedError, runCommand, checkedCommand, singleLine } from '../subprocess/index.ts';
import type { CommandRequest, CommandRunner } from '../subprocess/index.ts';
import {
  buildOrcaWorktreeSelector,
  normalizeOrcaWorktreeId,
  OrcaWorktreeSelectorAmbiguousError,
  orcaMutationRunner,
  parseOrcaSelectorAmbiguousError,
  readOrcaTerminalList,
  readOrcaWorktreePs,
  sameOrcaWorktreeId,
} from './inventories.ts';

export {
  buildOrcaWorktreeSelector,
  normalizeOrcaWorktreeId,
  OrcaWorktreeSelectorAmbiguousError,
  parseOrcaSelectorAmbiguousError,
  sameOrcaWorktreeId,
};

export function canonicalOrcaWorkspacePath(path: string): string {
  const absolute = resolve(path);
  if (existsSync(absolute)) {
    try {
      return realpathSync(absolute);
    } catch {
      return absolute;
    }
  }
  const parent = dirname(absolute);
  return parent === absolute ? absolute : join(canonicalOrcaWorkspacePath(parent), basename(absolute));
}

export function sameCanonicalOrcaWorkspacePath(a: string, b: string): boolean {
  return canonicalOrcaWorkspacePath(a) === canonicalOrcaWorkspacePath(b);
}

export class OrcaWorktreeBindingMismatchError extends Error {
  readonly worktreeId: string;
  readonly expectedPath: string;
  readonly actualPath?: string;

  constructor(worktreeId: string, expectedPath: string, actualPath?: string) {
    super(
      actualPath
        ? `Orca worktreeId ${worktreeId} points to ${actualPath}, not ${expectedPath}`
        : `Orca worktreeId ${worktreeId} does not match ${expectedPath}`,
    );
    this.name = 'OrcaWorktreeBindingMismatchError';
    this.worktreeId = worktreeId;
    this.expectedPath = expectedPath;
    this.actualPath = actualPath;
  }
}

/** Verify an explicit worktreeId still refers to the bound workspace path before probing or launching. */
export async function assertOrcaWorktreeBindingMatches(
  runner: CommandRunner,
  command: string,
  workspacePath: string,
  worktreeId: string,
  signal?: AbortSignal,
  advisory = false,
): Promise<void> {
  const requested = normalizeOrcaWorktreeId(worktreeId);
  if (!requested) return;
  const inventoryCwd = runner === runCommand && !existsSync(workspacePath) ? undefined : workspacePath;
  const raw = JSON.parse(await readOrcaWorktreePs(runner, command, inventoryCwd, signal, advisory));
  const worktrees = raw?.ok === true && !raw.result?.truncated && Array.isArray(raw.result?.worktrees)
    ? raw.result.worktrees as Array<{ worktreeId?: unknown; path?: unknown }>
    : undefined;
  if (!worktrees) return;
  const row = worktrees.find(
    item => typeof item?.worktreeId === 'string' && sameOrcaWorktreeId(item.worktreeId, requested),
  );
  if (!row) return;
  if (typeof row.path !== 'string' || !sameCanonicalOrcaWorkspacePath(row.path, workspacePath)) {
    throw new OrcaWorktreeBindingMismatchError(
      requested,
      workspacePath,
      typeof row.path === 'string' ? row.path : undefined,
    );
  }
}

export async function findOrcaWorktreeByName(
  runner: CommandRunner,
  command: string,
  name: string,
  cwd?: string,
): Promise<{ workspacePath: string; worktreeId: string } | undefined> {
  const raw = JSON.parse(await readOrcaWorktreePs(runner, command, cwd || undefined));
  if (raw?.ok !== true) throw new Error('Orca worktree ps failed');
  if (!raw.result || raw.result.truncated || !Array.isArray(raw.result.worktrees)) {
    throw new Error('Incomplete Orca workspace inventory');
  }
  const row = raw.result.worktrees.find(
    (item: any) =>
      item &&
      item.isArchived !== true &&
      item.archived !== true &&
      ((typeof item.displayName === 'string' && item.displayName === name) ||
        (typeof item.path === 'string' && basename(item.path) === name)),
  );
  if (!row || typeof row.path !== 'string' || typeof row.worktreeId !== 'string') return undefined;
  return { workspacePath: row.path, worktreeId: row.worktreeId };
}

export type StandingWorktreeSyncResult =
  | { status: 'updated'; branch: string; beforeSha: string; afterSha: string }
  | { status: 'up_to_date'; branch: string; headSha: string }
  | { status: 'skipped'; reason: 'not_syncable' | 'detached_head' | 'dirty' | 'ahead' };

/** Synchronize a standing workspace only when its local history can fast-forward. */
export async function tryFastForwardCleanWorktree(
  runner: CommandRunner,
  workspacePath: string,
  canMerge: () => Promise<boolean>,
  options?: { fetchTimeoutMs?: number; mergeTimeoutMs?: number },
): Promise<StandingWorktreeSyncResult> {
  const fetchTimeoutMs = options?.fetchTimeoutMs ?? 20_000;
  const mergeTimeoutMs = options?.mergeTimeoutMs ?? 30_000;
  const gitArgs = (args: string[]) => ['-C', workspacePath, '-c', 'core.fsmonitor=false', ...args];
  const git = (args: string[], signal?: AbortSignal) => checkedCommand(runner, {
    command: 'git', args: gitArgs(args), signal,
  });
  const readSymbolicRef = async (ref: string): Promise<string | undefined> => {
    try {
      const result = await runner({ command: 'git', args: gitArgs(['symbolic-ref', '--quiet', '--short', ref]) });
      if (result.exitCode === 1) return undefined;
      if (result.exitCode !== undefined && result.exitCode !== 0) {
        throw new Error(`git exited ${result.exitCode}: ${(result.stderr || result.stdout).trim()}`);
      }
      return result.stdout.trim() || undefined;
    } catch (error) {
      if (isRecord(error) && error.exitCode === 1) return undefined;
      throw error;
    }
  };
  const isClean = async () => (await git(['status', '--porcelain', '--untracked-files=all'])).stdout.trim() === '';
  if (!(await canMerge())) return { status: 'skipped', reason: 'not_syncable' };
  const branch = await readSymbolicRef('HEAD');
  if (!branch) return { status: 'skipped', reason: 'detached_head' };
  if (!(await isClean())) return { status: 'skipped', reason: 'dirty' };
  const rawDefault = (await readSymbolicRef('refs/remotes/origin/HEAD'))?.replace(/^origin\//, '');
  const defaultBranch = rawDefault && !rawDefault.startsWith('-') && !/\s/.test(rawDefault) ? rawDefault : 'main';
  const remoteRef = `origin/${defaultBranch}`;
  await git(['fetch', '--quiet', 'origin', defaultBranch], AbortSignal.timeout(fetchTimeoutMs));
  if ((await git(['rev-list', '--count', `${remoteRef}..HEAD`])).stdout.trim() !== '0') {
    return { status: 'skipped', reason: 'ahead' };
  }
  const beforeSha = (await git(['rev-parse', '--short', 'HEAD'])).stdout.trim();
  if ((await git(['rev-list', '--count', `HEAD..${remoteRef}`])).stdout.trim() === '0') {
    return { status: 'up_to_date', branch, headSha: beforeSha };
  }
  // Fetch can take seconds, during which another slot or a local edit can appear.
  if (!(await isClean())) return { status: 'skipped', reason: 'dirty' };
  if (!(await canMerge())) return { status: 'skipped', reason: 'not_syncable' };
  await git(['merge', '--ff-only', '--quiet', remoteRef], AbortSignal.timeout(mergeTimeoutMs));
  const afterSha = (await git(['rev-parse', '--short', 'HEAD'])).stdout.trim();
  return { status: 'updated', branch, beforeSha, afterSha };
}

export interface OrcaIdleResult {
  idle: boolean;
  reason?: string;
}

export interface OrcaTerminalRow {
  worktreePath?: string;
  worktreeId?: string;
  handle: string;
  connected: boolean;
  writable?: boolean;
  orphaned?: boolean;
  preview?: unknown;
  agentIdentity?: unknown;
  lastOutputAt?: unknown;
  recordedPaneKey?: unknown;
  tabId?: string;
  leafId?: string;
}

interface OrcaProbeOptions {
  /** Slot probes report invalid observations through their caller. */
  throwOnProbeError?: boolean;
}

export interface OrcaWorkspaceIdleOptions extends OrcaProbeOptions {
  /** Cached inventories may inform readiness displays only. */
  advisory?: boolean;
  /** Explicit Orca worktree ID to disambiguate workspaces sharing a filesystem path. */
  worktreeId?: string;
  /** `null` scopes checks to a retiring slot or recovery; a handle scopes checks to that slot. */
  targetTerminalHandle?: string | null;
  targetPaneKey?: string;
  /** With a `null` target handle: the terminal being replaced or recovered. */
  retiringTerminalHandle?: string;
  retiringPaneKey?: string;
  /** Recover a binding only after the workspace inventory proves the original terminal is gone. */
  verifyAbsentForRecovery?: boolean;
  /** Preferred agent for rebinds. */
  agent?: SupportedOrcaAgent;
  excludedHandles?: ReadonlySet<string>;
  /** Workspace changes require unscoped activity checks and at most the slot's own tab. */
  exclusiveTerminal?: { handle?: string; paneKey?: string };
}

export function matchesOrcaAgentIdentity(agentIdentity: unknown, expectedAgent: SupportedOrcaAgent): boolean {
  return agentIdentity === expectedAgent || (expectedAgent === 'claude' && agentIdentity === 'claude-code');
}

export function isStructuredChatAgent(agent: OrcaAgentActivityRow): boolean {
  return (
    (typeof agent.address === 'string' && agent.address.startsWith('orca_session_id:')) ||
    (typeof agent.paneKey === 'string' && agent.paneKey.startsWith('structured-agent-session-'))
  );
}

export interface OrcaWorktreePsRow {
  path: string;
  worktreeId: string;
  displayName?: string;
  childWorktreeIds?: string[];
  liveTerminalCount?: number;
  unverifiableTerminalCount?: number;
  terminalVerdict?: string;
  agents?: OrcaAgentActivityRow[];
}

export function orcaWorktreeLabel(row: OrcaWorktreePsRow): string {
  return (typeof row.displayName === 'string' && row.displayName.trim()) ||
    (typeof row.path === 'string' && row.path.trim() ? basename(row.path.trim()) : '') ||
    row.worktreeId;
}

export type OrcaWorkspaceSnapshotResult =
  | { ok: true; rows: OrcaWorktreePsRow[]; rowsById: Map<string, OrcaWorktreePsRow>; root: OrcaWorktreePsRow }
  | { ok: false; idle: OrcaIdleResult };

export async function readOrcaWorkspaceSnapshot(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options?: { worktreeId?: string; advisory?: boolean; throwOnProbeError?: boolean },
): Promise<OrcaWorkspaceSnapshotResult> {
  // A removed workspace must be reported as "Workspace not found" from the global
  // inventory before another command can spawn inside it.
  const inventoryCwd = runner === runCommand && !existsSync(cwd) ? undefined : cwd;
  const raw = JSON.parse(await readOrcaWorktreePs(runner, command, inventoryCwd, signal, options?.advisory));
  const inventory = raw.result;
  if (raw.ok !== true || !inventory || inventory.truncated || !Array.isArray(inventory.worktrees)) {
    if (options?.throwOnProbeError) throw new Error('Incomplete workspace inventory');
    return { ok: false, idle: { idle: false, reason: 'Incomplete workspace inventory' } };
  }
  const rows: OrcaWorktreePsRow[] = inventory.worktrees;
  const rowsById = new Map(rows.map(row => [row.worktreeId, row]));
  const requestedWorktreeId = normalizeOrcaWorktreeId(options?.worktreeId);
  let root: OrcaWorktreePsRow | undefined;
  if (requestedWorktreeId) {
    root = rowsById.get(requestedWorktreeId) ??
      rows.find(row => sameOrcaWorktreeId(row.worktreeId, requestedWorktreeId));
    if (root && !sameCanonicalOrcaWorkspacePath(root.path, cwd)) {
      throw new OrcaWorktreeBindingMismatchError(requestedWorktreeId, cwd, root.path);
    }
  } else {
    const matching = rows.filter(row => typeof row.path === 'string' && sameCanonicalOrcaWorkspacePath(row.path, cwd));
    if (matching.length > 1) {
      throw new OrcaWorktreeSelectorAmbiguousError(buildOrcaWorktreeSelector(cwd));
    }
    root = matching[0];
  }
  if (!root) {
    return { ok: false, idle: { idle: false, reason: 'Workspace not found' } };
  }
  return { ok: true, rows, rowsById, root };
}

export function createOrcaWorktreeQuiescenceHelper(context: {
  runner: CommandRunner;
  command: string;
  cwd: string;
  signal?: AbortSignal;
  advisory?: boolean;
  throwOnProbeError?: boolean;
  rows: readonly OrcaWorktreePsRow[];
  rowsById: ReadonlyMap<string, OrcaWorktreePsRow>;
  root: OrcaWorktreePsRow;
}) {
  const { runner, command, cwd, signal, advisory, throwOnProbeError, rows, rowsById, root } = context;
  const notIdle = (reason: string): OrcaIdleResult => ({ idle: false, reason });
  const terminalInventories = new Map<string, Promise<OrcaTerminalRow[] | undefined>>();
  const terminalHandlesByWorktreeId = new Map<string, ReadonlySet<string>>();

  const fetchWorktreeTerminals = async (row: OrcaWorktreePsRow): Promise<OrcaTerminalRow[] | undefined> => {
    const terminals = JSON.parse(await readOrcaTerminalList(runner, command, row.path, cwd, signal, advisory, row.worktreeId));
    if (terminals.ok !== true || terminals.result?.truncated || !Array.isArray(terminals.result?.terminals)) {
      return undefined;
    }
    const handles: OrcaTerminalRow[] = terminals.result.terminals;
    terminalHandlesByWorktreeId.set(row.worktreeId, new Set(handles.map(terminal => String(terminal.handle))));
    return handles;
  };
  const readWorktreeTerminals = (row: OrcaWorktreePsRow): Promise<OrcaTerminalRow[] | undefined> => {
    let terminals = terminalInventories.get(row.worktreeId);
    if (!terminals) {
      terminals = fetchWorktreeTerminals(row);
      terminalInventories.set(row.worktreeId, terminals);
    }
    return terminals;
  };
  const readWorktreeTerminalHandles = async (node: OrcaWorktreePsRow): Promise<ReadonlySet<string>> => {
    await readWorktreeTerminals(node);
    const handles = terminalHandlesByWorktreeId.get(node.worktreeId);
    if (!handles) throw new Error('Incomplete Orca terminal inventory');
    return handles;
  };
  const descendantsOfRoot = (): OrcaWorktreePsRow[] => {
    const descendants: OrcaWorktreePsRow[] = [];
    const seen = new Set([root.worktreeId]);
    const visit = (row: OrcaWorktreePsRow): void => {
      for (const id of row.childWorktreeIds ?? []) {
        const child = rowsById.get(id);
        if (!child || seen.has(id)) continue;
        seen.add(id);
        descendants.push(child);
        visit(child);
      }
    };
    visit(root);
    return descendants;
  };
  const checkDescendantQuiescent = async (
    row: OrcaWorktreePsRow,
    visited: Set<string> = new Set([root.worktreeId]),
  ): Promise<OrcaIdleResult> => {
    const label = orcaWorktreeLabel(row);
    if (visited.has(row.worktreeId)) {
      return notIdle(`Child worktree ${label} lineage cycle detected`);
    }
    visited.add(row.worktreeId);
    const handles = await readWorktreeTerminals(row);
    if (!handles) {
      if (throwOnProbeError) throw new Error('Incomplete Orca terminal inventory');
      return notIdle(`Child worktree ${label} has incomplete terminal inventory`);
    }
    const agents = row.agents;
    if (!Array.isArray(agents)) {
      return notIdle(`Child worktree ${label} has incomplete agent inventory`);
    }
    if (row.unverifiableTerminalCount !== 0) {
      return notIdle(`Child worktree ${label} has unverifiable terminals (${row.unverifiableTerminalCount ?? 'unknown'})`);
    }
    for (const agent of agents) {
      const activity = classifyOrcaAgentActivity(agent);
      if (activity.busy) {
        return notIdle(`Child worktree ${label}: ${activity.reason}`);
      }
    }
    const terminalAgents = agents.filter(agent => !isStructuredChatAgent(agent));
    const observableHandles = handles.filter(t => t.orphaned !== true || t.connected);
    const connectedCount = observableHandles.filter(t => Boolean(t.connected)).length;
    if (connectedCount < terminalAgents.length) {
      return notIdle(`Child worktree ${label} lacks connected terminal coverage (${connectedCount}/${terminalAgents.length})`);
    }
    for (const id of row.childWorktreeIds ?? []) {
      const child = rowsById.get(id);
      if (!child) {
        return notIdle(`Child worktree ${id} missing from workspace inventory`);
      }
      const sub = await checkDescendantQuiescent(child, visited);
      if (!sub.idle) return sub;
    }
    return { idle: true };
  };

  const checkAllDescendantsQuiescent = async (childIds: readonly string[], labelPrefix = 'Child worktree'): Promise<OrcaIdleResult> => {
    for (const id of childIds) {
      const child = rowsById.get(id);
      if (!child) return notIdle(`${labelPrefix} ${id} missing from workspace inventory`);
      const descendant = await checkDescendantQuiescent(child);
      if (!descendant.idle) return descendant;
    }
    return { idle: true };
  };

  const checkSamePathSiblingsQuiescent = async (): Promise<OrcaIdleResult> => {
    // Checkout mutations (Git fetch/merge) affect every Orca workspace sharing the canonical
    // filesystem path, including manually opened sessions outside mailbox tracking.
    const samePathSiblings = rows.filter(
      row => row.worktreeId !== root.worktreeId && typeof row.path === 'string' && sameCanonicalOrcaWorkspacePath(row.path, root.path),
    );
    for (const sibling of samePathSiblings) {
      const siblingLabel = orcaWorktreeLabel(sibling);
      if (!Array.isArray(sibling.childWorktreeIds) || !Array.isArray(sibling.agents)) {
        return notIdle(`Same-path worktree ${siblingLabel} has incomplete inventory`);
      }
      if (sibling.unverifiableTerminalCount !== 0) {
        return notIdle(`Same-path worktree ${siblingLabel} has unverifiable terminals (${sibling.unverifiableTerminalCount ?? 'unknown'})`);
      }
      if (sibling.liveTerminalCount !== undefined && sibling.liveTerminalCount > 0) {
        return notIdle(`Same-path worktree ${siblingLabel} has live terminals (${sibling.liveTerminalCount})`);
      }
      for (const agent of sibling.agents) {
        const activity = classifyOrcaAgentActivity(agent);
        if (activity.busy) {
          return notIdle(`Same-path worktree ${siblingLabel}: ${activity.reason}`);
        }
        if (agent.hasLivePty === true) {
          return notIdle(`Same-path worktree ${siblingLabel} has an active agent PTY`);
        }
      }
      const siblingHandles = await readWorktreeTerminals(sibling);
      if (!siblingHandles) {
        if (throwOnProbeError) throw new Error('Incomplete Orca terminal inventory');
        return notIdle(`Same-path worktree ${siblingLabel} has incomplete terminal inventory`);
      }
      const siblingObservable = siblingHandles.filter(terminal => terminal.orphaned !== true || terminal.connected);
      if (siblingObservable.length > 0) {
        return notIdle(`Same-path worktree ${siblingLabel} has active terminals (${siblingObservable.length})`);
      }
      const childrenIdle = await checkAllDescendantsQuiescent(sibling.childWorktreeIds, `Same-path worktree ${siblingLabel} child`);
      if (!childrenIdle.idle) return childrenIdle;
    }
    return { idle: true };
  };

  const checkRootChildrenQuiescent = async (lineage?: {
    slotScoped: boolean;
    targetPaneKeys: ReadonlySet<string>;
    knownSiblingPaneKeys: ReadonlySet<string>;
    siblingHandles?: ReadonlySet<string>;
    ownHandle?: string;
    retiringHandle?: string;
    reuseHandles?: ReadonlySet<string>;
    excludedHandles?: ReadonlySet<string>;
    rootTerminalCount?: number;
  }): Promise<OrcaIdleResult> => {
    const slotScoped = lineage?.slotScoped === true;
    const targetPaneKeys = lineage?.targetPaneKeys ?? new Set<string>();
    const knownSiblingPaneKeys = lineage?.knownSiblingPaneKeys ?? new Set<string>();
    const siblingHandles = lineage?.siblingHandles ?? new Set<string>();
    const ownHandle = lineage?.ownHandle;
    const retiringHandle = lineage?.retiringHandle;
    const reuseHandles = lineage?.reuseHandles;
    const excludedHandles = lineage?.excludedHandles;
    const rootTerminalCount = lineage?.rootTerminalCount ?? 0;

    const allowedSiblingHandle = (handle: string | undefined): handle is string =>
      Boolean(handle && handle !== ownHandle && handle !== retiringHandle && !reuseHandles?.has(handle));
    const canExcludeByLineage = siblingHandles.size > 0 ||
      [...(excludedHandles ?? [])].some(allowedSiblingHandle);

    const siblingAttribution = (node: OrcaWorktreePsRow): 'pane' | 'creator' | undefined => {
      if (!Array.isArray(node.agents)) return undefined;
      let allAgentsExplicitlyAttributed = node.agents.length > 0;
      for (const agent of node.agents) {
        const pane = typeof agent.parentPaneKey === 'string' ? agent.parentPaneKey.trim() : '';
        if (!pane) {
          allAgentsExplicitlyAttributed = false;
          continue;
        }
        // Explicit dispatch provenance takes precedence over creator lineage.
        const siblingPane = targetPaneKeys.size > 0 ? !targetPaneKeys.has(pane) : knownSiblingPaneKeys.has(pane);
        if (!siblingPane) return undefined;
      }
      const paneAttributedWithSingleTerminal = allAgentsExplicitlyAttributed && targetPaneKeys.size > 0 && rootTerminalCount <= 1;
      if (!paneAttributedWithSingleTerminal && node.unverifiableTerminalCount !== 0) return undefined;
      return allAgentsExplicitlyAttributed ? 'pane' : 'creator';
    };
    const siblingLineageCandidates = (subtree: OrcaWorktreePsRow): OrcaWorktreePsRow[] | undefined => {
      const candidates: OrcaWorktreePsRow[] = [];
      const seen = new Set<string>();
      const visit = (node: OrcaWorktreePsRow): boolean => {
        if (seen.has(node.worktreeId)) return false;
        seen.add(node.worktreeId);
        const attribution = siblingAttribution(node);
        if (!attribution) return false;
        if (attribution === 'creator') candidates.push(node);
        for (const id of node.childWorktreeIds ?? []) {
          const descendant = rowsById.get(id);
          if (!descendant || !visit(descendant)) return false;
        }
        return true;
      };
      return visit(subtree) ? candidates : undefined;
    };
    let childCreators: Map<string, string> | undefined;
    let ownerByTerminalHandle: Promise<Map<string, OrcaWorktreePsRow | null>> | undefined;
    const siblingProofMemo = new Map<string, boolean>();
    const indexDescendantTerminalOwners = async (): Promise<Map<string, OrcaWorktreePsRow | null>> => {
      const owners = new Map<string, OrcaWorktreePsRow | null>();
      for (const descendant of descendantsOfRoot()) {
        if (!siblingAttribution(descendant)) continue;
        for (const handle of await readWorktreeTerminalHandles(descendant)) {
          owners.set(handle, owners.has(handle) ? null : descendant);
        }
      }
      return owners;
    };
    const isWorktreeProvenSibling = async (node: OrcaWorktreePsRow, visiting = new Set<string>()): Promise<boolean> => {
      const id = node.worktreeId;
      const cached = siblingProofMemo.get(id);
      if (cached !== undefined) return cached;
      const remember = (result: boolean): boolean => {
        siblingProofMemo.set(id, result);
        return result;
      };
      if (visiting.has(id)) return remember(false);
      const attribution = siblingAttribution(node);
      if (!attribution) return remember(false);
      if (attribution === 'pane') return remember(true);
      const creator = childCreators?.get(id);
      if (!allowedSiblingHandle(creator)) return remember(false);
      if (siblingHandles.has(creator) || excludedHandles?.has(creator)) return remember(true);
      const owners = await (ownerByTerminalHandle ??= indexDescendantTerminalOwners());
      const owner = owners.get(creator);
      if (!owner || owner.worktreeId === id) return remember(false);
      visiting.add(id);
      return remember(await isWorktreeProvenSibling(owner, visiting));
    };

    for (const id of root.childWorktreeIds ?? []) {
      const child = rowsById.get(id);
      if (!child) return notIdle(`Child worktree ${id} missing from workspace inventory`);
      const lineageCandidates = slotScoped ? siblingLineageCandidates(child) : undefined;
      if (lineageCandidates?.length === 0) continue;
      const descendant = await checkDescendantQuiescent(child);
      if (descendant.idle) continue;
      if (canExcludeByLineage && lineageCandidates) {
        try {
          childCreators ??= await readOrcaChildCreators(runner, command, cwd, signal);
          let proven = true;
          for (const candidate of lineageCandidates) {
            if (await isWorktreeProvenSibling(candidate)) continue;
            proven = false;
            break;
          }
          if (proven) continue;
        } catch (error) {
          if (throwOnProbeError) throw error;
          return notIdle(
            `Child worktree ${orcaWorktreeLabel(child)} lineage lookup failed: ${singleLine(String(error)).slice(0, 120)}`,
          );
        }
      }
      return descendant;
    }
    return { idle: true };
  };

  return {
    readWorktreeTerminals,
    readWorktreeTerminalHandles,
    checkAllDescendantsQuiescent,
    checkDescendantQuiescent,
    checkSamePathSiblingsQuiescent,
    checkRootChildrenQuiescent,
  };
}

const QUIESCENT_PROGRAM_STATUS_STATES = new Set(['idle', 'done', 'error']);
const STALE_BLOCKED_PROGRAM_STATUS_GRACE_MS = 5_000;

export interface OrcaAgentActivityRow {
  state?: string;
  stateStartedAt?: number;
  updatedAt?: number;
  programStatus?: { state?: string; kind?: string; observedAt?: number };
  paneKey?: string;
  parentPaneKey?: string | null;
  address?: string;
  hasLivePty?: boolean;
}

export type OrcaAgentActivity = { busy: false } | { busy: true; reason: string };

/**
 * Single authoritative classifier for Orca agent execution activity.
 * Ignores stale `programStatus` observations older than the agent's transition to `done`
 * (with a 5-second ordering guard for `blocked` and other non-`working` states), while
 * failing closed whenever timestamps are missing or `programStatus` is fresh.
 */
export function classifyOrcaAgentActivity(
  agent: Pick<OrcaAgentActivityRow, 'state' | 'stateStartedAt' | 'updatedAt' | 'programStatus'>,
): OrcaAgentActivity {
  if (agent.state !== 'done') {
    const state = typeof agent.state === 'string' && agent.state.trim() ? agent.state.trim() : 'unknown';
    return { busy: true, reason: `Agent busy (state=${state})` };
  }
  const programState = agent.programStatus?.state;
  if (typeof programState !== 'string' || QUIESCENT_PROGRAM_STATUS_STATES.has(programState)) {
    return { busy: false };
  }
  const doneAt =
    typeof agent.stateStartedAt === 'number' && Number.isFinite(agent.stateStartedAt)
      ? agent.stateStartedAt
      : typeof agent.updatedAt === 'number' && Number.isFinite(agent.updatedAt)
        ? agent.updatedAt
        : undefined;
  const obsAt =
    typeof agent.programStatus?.observedAt === 'number' && Number.isFinite(agent.programStatus.observedAt)
      ? agent.programStatus.observedAt
      : undefined;
  if (programState === 'working' && obsAt !== undefined && doneAt !== undefined && obsAt < doneAt) {
    return { busy: false };
  }
  if (
    programState !== 'working' &&
    obsAt !== undefined &&
    doneAt !== undefined &&
    obsAt < doneAt - STALE_BLOCKED_PROGRAM_STATUS_GRACE_MS
  ) {
    return { busy: false };
  }
  if (programState === 'blocked') {
    const kind =
      typeof agent.programStatus?.kind === 'string' && agent.programStatus.kind.trim()
        ? agent.programStatus.kind.trim()
        : undefined;
    return {
      busy: true,
      reason: kind ? `Agent blocked (programStatus=blocked:${kind})` : 'Agent blocked (programStatus=blocked)',
    };
  }
  return { busy: true, reason: `Agent busy (programStatus=${programState})` };
}

/** Select the same reuse candidates for workspace readiness and terminal resolution. */
function reusableTerminalCandidates(
  terminals: readonly OrcaTerminalRow[],
  agent?: SupportedOrcaAgent,
): { kind: 'existing' | 'shell'; terminals: OrcaTerminalRow[] } | undefined {
  const hasIdentity = (terminal: OrcaTerminalRow) =>
    typeof terminal.agentIdentity === 'string' && terminal.agentIdentity.trim().length > 0;
  const connected = terminals.filter(isUsableTerminal);
  const eligible = agent === undefined ? connected : connected.filter(terminal =>
    !hasIdentity(terminal) || matchesOrcaAgentIdentity(terminal.agentIdentity, agent));
  const nonOrphaned = eligible.filter(terminal => terminal.orphaned !== true);
  const pool = nonOrphaned.length > 0 ? nonOrphaned : eligible.filter(hasIdentity);
  const preferred = pool.filter(terminal => matchesOrcaAgentIdentity(terminal.agentIdentity, agent ?? 'antigravity'));
  if (preferred.length > 0) return { kind: 'existing', terminals: preferred };
  const recognized = pool.filter(hasIdentity);
  if (recognized.length > 0) return { kind: 'existing', terminals: recognized };
  const synthetic = pool.filter(terminal =>
    typeof terminal.preview !== 'string' && typeof terminal.agentIdentity !== 'string');
  if (synthetic.length > 0) return { kind: 'existing', terminals: synthetic };
  const shells = pool.filter(terminal => typeof terminal.preview === 'string' && !terminal.agentIdentity);
  return shells.length > 0 ? { kind: 'shell', terminals: shells } : undefined;
}

/**
 * Authoritative workspace quiescence check used exclusively for destructive lifecycle transitions
 * (tab rotation, standing worktree git sync, and absent-terminal recovery) and read-only slot probes.
 * Ordinary queued wakeup delivery bypasses this check and delegates queuing to Orca.
 */
export async function checkOrcaWorkspaceIdle(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options?: OrcaWorkspaceIdleOptions,
): Promise<OrcaIdleResult> {
  const snapshot = await readOrcaWorkspaceSnapshot(runner, command, cwd, signal, {
    worktreeId: options?.worktreeId,
    advisory: options?.advisory,
    throwOnProbeError: options?.throwOnProbeError,
  });
  if (!snapshot.ok) return snapshot.idle;
  const { rows, rowsById, root } = snapshot;
  // A fresh session tab needs quiescence only when retiring/recovering a bound terminal.
  const verifyAbsentForRecovery = options?.verifyAbsentForRecovery === true;
  if (options?.targetTerminalHandle === null && !verifyAbsentForRecovery) {
    if (!options.retiringTerminalHandle?.trim() && !options.retiringPaneKey?.trim()) {
      return { idle: true, reason: undefined };
    }
  }
  const slotScoped = options?.targetTerminalHandle !== undefined || Boolean(
    options?.targetPaneKey?.trim() || options?.retiringTerminalHandle?.trim() || options?.retiringPaneKey?.trim(),
  );
  const notIdle = (reason: string): OrcaIdleResult => ({ idle: false, reason });
  const quiescence = createOrcaWorktreeQuiescenceHelper({
    runner, command, cwd, signal, advisory: options?.advisory, throwOnProbeError: options?.throwOnProbeError,
    rows, rowsById, root,
  });

  const handles = await quiescence.readWorktreeTerminals(root);
  if (!handles) {
    if (options?.throwOnProbeError) throw new Error('Incomplete Orca terminal inventory');
    return notIdle('Incomplete Orca terminal inventory');
  }
  const canUse = (terminal: OrcaTerminalRow) => !options?.excludedHandles?.has(String(terminal.handle));
  const eligibleHandles = handles.filter(canUse);
  const opensTab = options?.targetTerminalHandle === null;
  const retiringHandle = options?.retiringTerminalHandle?.trim();
  const retiringPaneKey = options?.retiringPaneKey?.trim();
  const targetTerm = opensTab
    ? (retiringHandle
        ? eligibleHandles.find(t => String(t.handle) === retiringHandle)
        : undefined) ?? eligibleHandles.find(t => matchesPane(t, retiringPaneKey))
    : eligibleHandles.find(t => typeof options?.targetTerminalHandle === 'string' && String(t.handle) === options.targetTerminalHandle)
      ?? eligibleHandles.find(t => matchesPane(t, options?.targetPaneKey));
  const explicitTargetPaneKey = opensTab ? undefined : options?.targetPaneKey?.trim();
  const missingTargetPane = Boolean(explicitTargetPaneKey && !targetTerm);
  const targetPaneKeys = new Set(targetTerm ? terminalPaneKeys(targetTerm) : []);
  if (explicitTargetPaneKey) targetPaneKeys.add(explicitTargetPaneKey);
  if (opensTab && retiringPaneKey) targetPaneKeys.add(retiringPaneKey);
  const ownHandle = opensTab ? retiringHandle : targetTerm
    ? String(targetTerm.handle)
    : typeof options?.targetTerminalHandle === 'string' ? options.targetTerminalHandle.trim() : undefined;
  const observableHandles = handles.filter((t) => t.orphaned !== true || t.connected);
  const rootConnectedCount = observableHandles.filter((t) => Boolean(t.connected)).length;
  const agents = root.agents;
  if (!Array.isArray(agents)) return notIdle('Incomplete Orca agent inventory');
  const matchesRetiringAgent = (agent: OrcaAgentActivityRow): boolean => Boolean(
    (retiringPaneKey && agent.paneKey === retiringPaneKey) || (retiringHandle && agent.address === retiringHandle),
  );
  if (verifyAbsentForRecovery) {
    if (root.unverifiableTerminalCount !== 0) {
      return notIdle('Workspace has unverifiable terminals before session recovery');
    }
    if (typeof root.terminalVerdict === 'string' && root.terminalVerdict !== 'live' && root.terminalVerdict !== 'none') {
      return notIdle('Workspace terminal verdict is not settled');
    }
    const presence = classifyOrcaTerminalPresence(handles, retiringHandle, retiringPaneKey);
    if (presence === 'live') return notIdle('Bound terminal is still live');
    if (presence === 'unusable') return notIdle('Terminal is disconnected or not writable');
    if (agents.some(agent => agent.hasLivePty === true && matchesRetiringAgent(agent))) {
      return notIdle('Bound terminal agent is still active or reattaching');
    }
    const connectedCount = observableHandles.filter(terminal => terminal.connected === true).length;
    if ((root.liveTerminalCount !== undefined && connectedCount < root.liveTerminalCount) ||
      connectedCount < agents.filter(agent => agent.hasLivePty === true).length) {
      return notIdle('Workspace terminals are still reattaching');
    }
  }
  if (options?.exclusiveTerminal) {
    const { handle, paneKey } = options.exclusiveTerminal;
    if (!Array.isArray(root.childWorktreeIds)) {
      return notIdle('Workspace child inventory is incomplete before exclusive sync');
    }
    const exactConnectedCount = observableHandles.filter(terminal => terminal.connected === true).length;
    if (root.liveTerminalCount !== undefined && root.liveTerminalCount !== exactConnectedCount) {
      return notIdle(
        `Workspace live terminal count (${root.liveTerminalCount}) does not match connected terminals (${exactConnectedCount})`,
      );
    }
    if (
      observableHandles.length > 1 ||
      observableHandles.some(terminal => String(terminal.handle) !== handle && !matchesPane(terminal, paneKey))
    ) {
      return notIdle('Workspace has another active terminal outside this slot');
    }
    const siblingsIdle = await quiescence.checkSamePathSiblingsQuiescent();
    if (!siblingsIdle.idle) return siblingsIdle;
  }
  const eligibleObservableHandles = observableHandles.filter(canUse);
  const rootTarget = opensTab || missingTargetPane
    ? null
    : targetTerm ? String(targetTerm.handle) : options?.targetTerminalHandle;
  const targetPresent =
    typeof rootTarget === 'string' && eligibleObservableHandles.some((t) => String(t.handle) === rootTarget);
  const needsReuse = (typeof rootTarget === 'string' && !targetPresent) ||
    (rootTarget === undefined && options?.agent !== undefined);
  const reuseHandles = needsReuse
    ? new Set(reusableTerminalCandidates(eligibleObservableHandles, options?.agent)?.terminals.map(t => String(t.handle)))
    : undefined;
  const siblingTerminals = slotScoped
    ? handles.filter(terminal =>
      isUsableTerminal(terminal) && terminal !== targetTerm &&
      String(terminal.handle) !== ownHandle && String(terminal.handle) !== retiringHandle &&
      !reuseHandles?.has(String(terminal.handle)) &&
      !terminalPaneKeys(terminal).some(key => targetPaneKeys.has(key)),
    )
    : [];
  const siblingHandles = new Set(siblingTerminals.map(terminal => String(terminal.handle)));
  const knownSiblingPaneKeys = new Set(siblingTerminals.flatMap(terminalPaneKeys));
  // The recovery census already checks live PTYs for agents matching the retiring binding.
  const busyAgents = agents
    .filter(agent => !(verifyAbsentForRecovery && matchesRetiringAgent(agent)))
    .map(agent => ({ agent, activity: classifyOrcaAgentActivity(agent) }))
    .filter((entry): entry is { agent: OrcaAgentActivityRow; activity: { busy: true; reason: string } } => entry.activity.busy);
  if (targetPaneKeys.size > 0) {
    const ownedBusy = busyAgents.find(({ agent }) =>
      (typeof agent.paneKey === 'string' && targetPaneKeys.has(agent.paneKey)) ||
      (!agent.paneKey?.trim() && (opensTab || missingTargetPane || handles.length <= 1)),
    );
    if (ownedBusy) return notIdle(ownedBusy.activity.reason);
  } else if (opensTab) {
    const blockingBusy = targetTerm
      ? busyAgents[0]
      : busyAgents.find(({ agent }) => !(typeof agent.paneKey === 'string' && knownSiblingPaneKeys.has(agent.paneKey)));
    if (blockingBusy) {
      return notIdle(blockingBusy.activity.reason);
    }
  } else {
    if (root.unverifiableTerminalCount !== 0) {
      return notIdle(`Workspace has unverifiable terminals (${root.unverifiableTerminalCount ?? 'unknown'})`);
    }
    if (busyAgents.length > 0) {
      return notIdle(busyAgents[0].activity.reason);
    }
  }
  if (!opensTab && targetTerm && !isUsableTerminal(targetTerm)) {
    return notIdle('Terminal is disconnected or not writable');
  }
  if (
    !opensTab &&
    targetPaneKeys.size === 0 &&
    rootConnectedCount < agents.length
  ) {
    return notIdle(`Workspace lacks connected terminal coverage (${rootConnectedCount}/${agents.length})`);
  }

  const childrenIdle = await quiescence.checkRootChildrenQuiescent({
    slotScoped,
    targetPaneKeys,
    knownSiblingPaneKeys,
    siblingHandles,
    ownHandle,
    retiringHandle,
    reuseHandles,
    excludedHandles: options?.excludedHandles,
    rootTerminalCount: handles.length,
  });
  if (!childrenIdle.idle) return childrenIdle;
  if (verifyAbsentForRecovery && Array.isArray(root.childWorktreeIds) && root.childWorktreeIds.length > 0) {
    const presence = await inspectOrcaWorkspaceTerminal(
      runner, command, cwd, retiringHandle, signal, retiringPaneKey, options?.advisory, options?.worktreeId,
    );
    if (presence !== 'absent') {
      return notIdle('Bound Orca terminal reappeared before replacement launch');
    }
  }
  return { idle: true, reason: undefined };
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function tryParseOrcaJson(text?: string): unknown {
  if (typeof text !== 'string') return undefined;
  const trimmed = text.trim();
  if (!trimmed) return undefined;
  try {
    return JSON.parse(trimmed);
  } catch {
    return undefined;
  }
}

/** Read terminal metadata from Orca; older injected inventories may omit the terminal record. */
export async function readOrcaTerminal(
  runner: CommandRunner,
  command: string,
  terminalHandle: string,
  cwd?: string,
  signal?: AbortSignal,
): Promise<OrcaTerminalRow | undefined> {
  const shown = await checkedCommand(runner, {
    command,
    args: ['terminal', 'show', '--terminal', terminalHandle, '--json'],
    cwd,
    signal,
  });
  const parsed = JSON.parse(shown.stdout);
  if (parsed?.ok === false) throw new Error('Orca terminal show failed');
  const terminal = parsed?.result?.terminal;
  if (terminal && typeof terminal === 'object' && !Array.isArray(terminal)) return terminal;
  if (runner === runCommand) throw new Error('Orca terminal show returned no terminal');
  return undefined;
}

export type SupportedOrcaAgent = 'antigravity' | 'claude' | 'codex';

/** Parse a simple host command, or validate standalone placeholders in an explicit template. */
function continuationCommandTokens(command: string): string[] {
  const tokens: string[] = [];
  let token = '';
  let tokenStarted = false;
  let quote = '';
  let escaped = false;
  const reject = () => { throw new OrcaTerminalLaunchRejectedError(`Unsupported Orca session continuation command: ${command}`); };
  for (let i = 0; i < command.length; i++) {
    const char = command[i];
    if (/[\0\r\n]/.test(char)) reject();
    if ((!quote && /[#;|&$<>`]/.test(char)) || (quote === '"' && /[$`]/.test(char))) reject();
    if (command.startsWith('{sessionId}', i)) {
      if (quote || escaped || (i > 0 && !/\s/.test(command[i - 1])) ||
          (i + 11 < command.length && !/\s/.test(command[i + 11]))) reject();
      token += '{sessionId}';
      tokenStarted = true;
      i += 10;
      continue;
    }
    if (escaped) { token += char; escaped = false; continue; }
    if (char === '\\' && quote !== "'") {
      if (!quote) reject();
      escaped = true;
      continue;
    }
    if (quote) {
      if (char === quote) quote = '';
      else token += char;
    } else if (char === "'" || char === '"') { quote = char; tokenStarted = true; }
    else if (/\s/.test(char)) {
      if (tokenStarted) tokens.push(token);
      token = '';
      tokenStarted = false;
    } else { token += char; tokenStarted = true; }
  }
  if (quote || escaped) reject();
  if (tokenStarted) tokens.push(token);
  if (tokens.length === 0 || !tokens[0]) reject();
  return tokens;
}

function quoteOrcaCommandToken(token: string): string {
  return /^[A-Za-z0-9_./:=+-]+$/.test(token) ? token : "'" + token.replaceAll("'", "'\\''") + "'";
}

function knownOrcaHostForBinary(token: string): SupportedOrcaAgent | undefined {
  const binary = basename(token);
  return binary === 'agy' ? 'antigravity' : binary === 'claude' || binary === 'codex' ? binary : undefined;
}

function hasConflictingFreshHostArgs(host: SupportedOrcaAgent, args: readonly string[]): boolean {
  return host === 'antigravity'
    ? args.some(arg => ['run', '--conversation', '-c', '--continue', '-p', '--print', '--prompt', '--new-project', '--'].includes(arg) || arg.startsWith('--conversation=') || arg.startsWith('--prompt='))
    : host === 'claude'
      ? args.some(arg => ['-p', '--print', '-r', '--resume', '--session-id', '-c', '--continue', '--bg', '--background', '--'].includes(arg) || arg.startsWith('--resume=') || arg.startsWith('--session-id='))
      : args.some(arg => ['exec', 'resume', 'queue', 'login', 'mcp', 'completion', '--last', '--'].includes(arg));
}

export function buildOrcaAgentLaunchCommand(options?: {
  agent?: SupportedOrcaAgent; interactiveCommand?: string; resumeCommand?: string; sessionId?: string;
}): string {
  const sessionId = options?.sessionId;
  if (sessionId !== undefined && /[\0\r\n]/.test(sessionId)) throw new OrcaTerminalLaunchRejectedError('Invalid Orca conversation ID');
  const trimmedSession = sessionId?.trim() || undefined;
  const agent = options?.agent ?? 'antigravity';
  const binary = agent === 'antigravity' ? 'agy' : agent;
  const defaultCmd = defaultAgentLaunchCommand(agent);
  const customCmd = options?.interactiveCommand?.trim() || undefined;
  const resumeCmd = options?.resumeCommand?.trim() || undefined;
  if (customCmd?.includes('{sessionId}')) {
    throw new OrcaTerminalLaunchRejectedError('Orca interactiveCommand must be a fresh-session command without {sessionId}; configure resumeCommand for templated continuation');
  }
  const customTokens = customCmd ? continuationCommandTokens(customCmd) : undefined;
  const freshCmd = customTokens?.map(quoteOrcaCommandToken).join(' ');
  const resumeTokens = resumeCmd ? continuationCommandTokens(resumeCmd) : undefined;
  if (customTokens) {
    const customHost = knownOrcaHostForBinary(customTokens[0]);
    if (customHost !== undefined) {
      if (customHost !== agent) throw new OrcaTerminalLaunchRejectedError(`Orca interactiveCommand host ${customHost} does not match target agent ${agent}: ${customCmd}`);
      if (hasConflictingFreshHostArgs(customHost, customTokens.slice(1))) throw new OrcaTerminalLaunchRejectedError(`Orca interactiveCommand must be a fresh interactive launch command without embedded continuation or non-interactive flags: ${customCmd}`);
    }
  }
  if (resumeTokens) {
    if (!resumeTokens.includes('{sessionId}')) throw new OrcaTerminalLaunchRejectedError('Orca resumeCommand requires a standalone {sessionId} token');
    const resumeHost = knownOrcaHostForBinary(resumeTokens[0]);
    if (resumeHost !== undefined) {
      if (resumeHost !== agent) throw new OrcaTerminalLaunchRejectedError('Orca resumeCommand must match the target host');
      if (resumeTokens.slice(1).some(arg => ['run', 'exec', 'queue', '-p', '--print', '--prompt', '--bg', '--background', '-c', '--continue', '--last', '--'].includes(arg) || ['--prompt=', '--conversation=', '--resume=', '--session-id='].some(prefix => arg.startsWith(prefix)))) {
        throw new OrcaTerminalLaunchRejectedError('Orca resumeCommand contains conflicting continuation or non-interactive arguments');
      }
      if (customTokens && knownOrcaHostForBinary(customTokens[0]) !== agent) throw new OrcaTerminalLaunchRejectedError('Orca resumeCommand and interactiveCommand must use the same host');
    } else if (!customTokens || customTokens[0] !== resumeTokens[0]) {
      throw new OrcaTerminalLaunchRejectedError('Custom Orca resumeCommand requires a matching fresh-session interactiveCommand');
    }
  }
  if (!trimmedSession) return freshCmd ?? defaultCmd;
  const quoted = "'" + trimmedSession.replaceAll("'", "'\\''") + "'";
  if (resumeTokens) return resumeTokens.map(token => token === '{sessionId}' ? quoted : quoteOrcaCommandToken(token)).join(' ');
  let command = defaultCmd;
  if (customTokens && customCmd !== defaultCmd) {
    if (basename(customTokens[0]) !== binary) {
      throw new OrcaTerminalLaunchRejectedError(`Unsupported Orca session continuation command for ${agent}: ${customCmd}`);
    }
    command = freshCmd!;
  }
  return agent === 'codex' ? `${command} resume ${quoted}`
    : `${command} ${agent === 'claude' ? '--resume' : '--conversation'} ${quoted}`;
}

/** Both fresh launch and continuation must remain valid when retaining host configuration. */
export function isOrcaLaunchConfigCompatible(options: {
  agent?: SupportedOrcaAgent; previousAgent?: SupportedOrcaAgent; interactiveCommand?: string; resumeCommand?: string;
}): boolean {
  const interactiveCommand = options.interactiveCommand?.trim() || undefined;
  const resumeCommand = options.resumeCommand?.trim() || undefined;
  if (!interactiveCommand && !resumeCommand) return true;
  if (!options.agent) return options.previousAgent === undefined;
  try {
    buildOrcaAgentLaunchCommand({ ...options, sessionId: undefined });
    buildOrcaAgentLaunchCommand({ ...options, sessionId: 'probe-session' });
    const firstToken = continuationCommandTokens(interactiveCommand ?? resumeCommand!)[0];
    const binary = options.agent === 'antigravity' ? 'agy' : options.agent;
    return basename(firstToken) === binary ||
      (options.previousAgent !== undefined && options.previousAgent === options.agent);
  } catch (error) {
    if (error instanceof OrcaTerminalLaunchRejectedError) return false;
    throw error;
  }
}

/**
 * Create an independent agent terminal tab in an Orca workspace. Session rotation and first-wave
 * delivery both use this so a retained conversation tab is never reset or written into.
 */
export class OrcaTerminalLaunchRejectedError extends Error {}

export const NATIVE_ORCA_AGENTS: ReadonlySet<string> = new Set(['antigravity', 'claude', 'codex']);

/**
 * Single source of truth for deciding whether a fresh Orca agent launch can use native
 * `orca agent launch --surface terminal` (without `--prompt`) instead of `terminal create --command`.
 */
export function canUseNativeOrcaAgentLaunch(options?: {
  agent?: SupportedOrcaAgent;
  interactiveCommand?: string;
  resumeCommand?: string;
  sessionId?: string;
}): boolean {
  if (options?.sessionId?.trim()) return false;
  if (options?.resumeCommand?.trim()) return false;
  const agent = options?.agent ?? 'antigravity';
  if (!NATIVE_ORCA_AGENTS.has(agent)) return false;
  const customCmd = options?.interactiveCommand?.trim();
  if (!customCmd) return true;
  if (customCmd.includes('{sessionId}')) return false;
  try {
    const normalized = continuationCommandTokens(customCmd).map(quoteOrcaCommandToken).join(' ');
    return normalized === defaultAgentLaunchCommand(agent);
  } catch {
    return false;
  }
}

export function extractLaunchOperationId(parsed: Record<string, unknown>): string | undefined {
  const error = isRecord(parsed.error) ? parsed.error : undefined;
  const errorData = isRecord(error?.data) ? error.data : undefined;
  const result = isRecord(parsed.result) ? parsed.result : undefined;
  for (const value of [errorData?.operationId, error?.operationId, result?.operationId]) {
    if (typeof value === 'string' && value.trim().length > 0) return value.trim();
  }
  return undefined;
}

/**
 * Launch a fresh native Orca agent terminal tab (`orca agent launch --surface terminal --json`,
 * without `--prompt`). Validates `result.outcome.kind === 'terminal'` and a non-empty
 * `result.outcome.handle`, classifying pre-effect `ok: false` refusals without `operationId`
 * as `OrcaTerminalLaunchRejectedError` while leaving unknown outcomes to fence.
 * Never silently falls back to `terminal create`.
 */
export async function launchNativeOrcaAgentTerminal(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options: { agent?: SupportedOrcaAgent; worktreeId?: string } = {},
): Promise<{ handle: string; raw: unknown }> {
  const agent = options.agent ?? 'antigravity';
  if (!NATIVE_ORCA_AGENTS.has(agent)) {
    throw new OrcaTerminalLaunchRejectedError(`Unsupported native Orca agent: ${String(agent)}`);
  }
  const selector = buildOrcaWorktreeSelector(cwd, options.worktreeId);
  const parsed = await runRetryableOrcaJsonCommand({
    runner, command, cwd, worktreeId: options.worktreeId, signal,
    label: 'Orca agent launch', selector,
    buildArgs: () => ['agent', 'launch', '--agent', agent, '--worktree', selector, '--surface', 'terminal', '--json'],
    classifyError: (payload, detail) => {
      if (!isRecord(payload) || payload.ok !== false) return {};
      const operationId = extractLaunchOperationId(payload);
      return operationId
        ? { requestId: operationId }
        : { refusal: new OrcaTerminalLaunchRejectedError(`${command} rejected agent launch${detail ? `: ${detail}` : ''}`) };
    },
  });
  const outcome = isRecord(parsed.result) && isRecord(parsed.result.outcome) ? parsed.result.outcome : undefined;
  if (outcome?.kind !== 'terminal') {
    throw new Error(`Orca agent launch did not start a terminal (kind=${String(outcome?.kind ?? 'missing')})`);
  }
  const handle = outcome.handle;
  if (typeof handle !== 'string' || !handle.trim()) {
    throw new Error('Orca agent launch returned no terminal handle');
  }
  return { handle: handle.trim(), raw: parsed };
}

export async function spawnOrcaWorkspaceTerminal(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options: { agent?: SupportedOrcaAgent; interactiveCommand?: string; resumeCommand?: string; sessionId?: string; worktreeId?: string } = {},
): Promise<{ handle: string; raw: unknown }> {
  const launchCommand = buildOrcaAgentLaunchCommand(options);
  const selector = buildOrcaWorktreeSelector(cwd, options.worktreeId);
  const parsed = await runRetryableOrcaJsonCommand({
    runner, command, cwd, worktreeId: options.worktreeId, signal,
    label: 'Orca terminal create', selector, requireOkTrue: false,
    buildArgs: () => ['terminal', 'create', '--worktree', selector, '--command', launchCommand, '--json'],
    classifyError: (payload, detail) =>
      isRecord(payload) && payload.ok === false
        ? { refusal: new OrcaTerminalLaunchRejectedError(`${command} rejected terminal launch${detail ? `: ${detail}` : ''}`) }
        : {},
  });
  const result = isRecord(parsed.result) ? parsed.result : undefined;
  const terminal = isRecord(result?.terminal) ? result.terminal : undefined;
  const handle = terminal?.handle ?? result?.handle ?? parsed.handle;
  if (typeof handle !== 'string' || !handle.trim()) {
    throw new Error('Orca terminal create returned no handle');
  }
  return { handle: handle.trim(), raw: parsed };
}

function terminalPaneKeys(terminal: OrcaTerminalRow): string[] {
  const keys: string[] = [];
  if (typeof terminal.tabId === 'string' && terminal.tabId && typeof terminal.leafId === 'string' && terminal.leafId) {
    keys.push(`${terminal.tabId}:${terminal.leafId}`);
  }
  if (typeof terminal.recordedPaneKey === 'string' && terminal.recordedPaneKey) keys.push(terminal.recordedPaneKey);
  return keys;
}

function isUsableTerminal(terminal: OrcaTerminalRow): boolean {
  return terminal.connected === true && terminal.writable !== false;
}

function matchesPane(terminal: OrcaTerminalRow, paneKey?: string): boolean {
  return isUsableTerminal(terminal) && matchesTerminalBinding(terminal, undefined, paneKey);
}

function matchesTerminalBinding(terminal: OrcaTerminalRow, handle?: string, paneKey?: string): boolean {
  return (!!handle && String(terminal.handle) === handle) ||
    (!!paneKey && terminalPaneKeys(terminal).includes(paneKey));
}

export type OrcaTerminalPresence = 'live' | 'unusable' | 'absent';

function classifyOrcaTerminalPresence(
  terminals: readonly OrcaTerminalRow[],
  terminalHandle?: string,
  preferredPaneKey?: string,
): OrcaTerminalPresence {
  let presence: 'unusable' | 'absent' = 'absent';
  for (const row of terminals) {
    if (!row || !matchesTerminalBinding(row, terminalHandle, preferredPaneKey)) continue;
    if (isUsableTerminal(row)) return 'live';
    presence = 'unusable';
  }
  return presence;
}

export async function inspectOrcaWorkspaceTerminal(
  runner: CommandRunner,
  command: string,
  cwd: string,
  terminalHandle?: string,
  signal?: AbortSignal,
  preferredPaneKey?: string,
  advisory = false,
  worktreeId?: string,
): Promise<OrcaTerminalPresence> {
  const inventory = JSON.parse(await readOrcaTerminalList(runner, command, cwd, cwd, signal, advisory, worktreeId));
  if (inventory.ok !== true || inventory.result?.truncated || !Array.isArray(inventory.result?.terminals)) {
    throw new Error('Incomplete Orca terminal inventory');
  }
  return classifyOrcaTerminalPresence(inventory.result.terminals, terminalHandle, preferredPaneKey);
}

/** Read-only terminal selection: callers must fence the returned launch plan before executing it. */
export async function planOrcaWorkspaceTerminal(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options?: { agent?: SupportedOrcaAgent; interactiveCommand?: string; resumeCommand?: string; sessionId?: string; preferredHandle?: string; preferredPaneKey?: string; dedicatedTab?: boolean; excludedHandles?: ReadonlySet<string>; worktreeId?: string },
): Promise<{ kind: 'existing'; handle: string } | { kind: 'shell'; handle: string } | { kind: 'create' } | { kind: 'unusable'; handle: string }> {
  const inventory = JSON.parse(await readOrcaTerminalList(runner, command, cwd, cwd, signal, false, options?.worktreeId));
  if (inventory.ok !== true || inventory.result?.truncated || !Array.isArray(inventory.result?.terminals)) {
    throw new Error('Incomplete Orca terminal inventory');
  }
  const terminals = (inventory.result.terminals as OrcaTerminalRow[]).filter(
    terminal => terminal && !options?.excludedHandles?.has(String(terminal.handle)),
  );
  // A workspace already bound to a terminal reuses exactly that terminal: orphaned only means the
  // workspace registry lost track of it, not that its live TUI stopped accepting wakeups.
  const bound = terminals.filter(t => matchesTerminalBinding(t, options?.preferredHandle, options?.preferredPaneKey));
  const liveBound = bound.find(t => String(t.handle) === options?.preferredHandle && isUsableTerminal(t)) ??
    bound.find(isUsableTerminal);
  if (liveBound) return { kind: 'existing', handle: String(liveBound.handle) };
  const [unusableBound] = bound;
  const exclusive = options?.dedicatedTab || options?.sessionId?.trim() || options?.preferredPaneKey?.trim();
  const candidates = exclusive ? undefined : reusableTerminalCandidates(terminals, options?.agent);
  if (!candidates) return unusableBound ? { kind: 'unusable', handle: String(unusableBound.handle) } : { kind: 'create' };
  const [freshest] = candidates.terminals.sort(
    (a, b) => (Number(b.lastOutputAt) || 0) - (Number(a.lastOutputAt) || 0),
  );
  return { kind: candidates.kind, handle: String(freshest.handle) };
}

/** Resolve and launch for callers that do not own a durable mailbox obligation. */
export async function resolveOrSpawnOrcaWorkspaceTerminal(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options?: { agent?: SupportedOrcaAgent; interactiveCommand?: string; resumeCommand?: string; sessionId?: string; preferredHandle?: string; preferredPaneKey?: string; dedicatedTab?: boolean; worktreeId?: string },
): Promise<{ handle: string; spawned: boolean; shellBootstrapped?: boolean }> {
  const plan = await planOrcaWorkspaceTerminal(runner, command, cwd, signal, options);
  if (plan.kind === 'unusable') throw new Error('Terminal is disconnected or not writable');
  if (plan.kind === 'existing') return { handle: plan.handle, spawned: false };
  if (plan.kind === 'shell') {
    await sendOrcaTerminalText(
      runner,
      command,
      plan.handle,
      buildOrcaAgentLaunchCommand(options),
      { cwd, signal },
    );
    return { handle: plan.handle, spawned: true, shellBootstrapped: true };
  }
  const spawned = await spawnOrcaWorkspaceTerminal(runner, command, cwd, signal, options);
  return { handle: spawned.handle, spawned: true };
}

/** Orca refused the send before writing any bytes to the terminal. */
export class OrcaTerminalSendRefusedError extends Error {
  readonly refusedReason?: string;

  constructor(refusedReason?: string) {
    super(refusedReason ? `Orca terminal send refused: ${refusedReason}` : 'Orca terminal send refused');
    this.refusedReason = refusedReason;
  }
}

/** Minimal raw shell command writer for bare-shell agent bootstrap only; never sends Dealer wakeups. */
export async function sendOrcaTerminalText(
  runner: CommandRunner,
  command: string,
  terminalHandle: string,
  text: string,
  options: { cwd?: string; signal?: AbortSignal } = {},
): Promise<void> {
  const args = ['terminal', 'send', '--terminal', terminalHandle, '--text', singleLine(text), '--enter', '--json'];
  const mutationRunner = orcaMutationRunner(runner, options.cwd);
  const classifyFailure = (parsed: unknown, fallbackError: unknown, textDetail: string): boolean => {
    const send = isRecord(parsed) && isRecord(parsed.result) ? parsed.result.send : undefined;
    if (isRecord(send) && send.accepted === false) {
      const reason = typeof send.refusedReason === 'string' && send.refusedReason.trim() ? send.refusedReason.trim() : undefined;
      if (reason === 'no_active_sender_terminal') return true;
      throw new OrcaTerminalSendRefusedError(reason);
    }
    const err = isRecord(parsed) && parsed.ok === false && isRecord(parsed.error) ? parsed.error : undefined;
    const data = isRecord(err?.data) ? err.data : undefined;
    if (data?.effectsApplied === true) throw fallbackError;
    const code = typeof err?.code === 'string' && err.code.trim() ? err.code.trim() : undefined;
    if (code === 'no_active_sender_terminal' || (!parsed && !(fallbackError instanceof SyntaxError) && textDetail.includes('no_active_sender_terminal'))) {
      return true;
    }
    if (data?.effectsApplied === false) throw new OrcaTerminalSendRefusedError(code);
    throw fallbackError;
  };
  const sendOnce = async (request: CommandRequest): Promise<boolean> => {
    let output: Awaited<ReturnType<CommandRunner>>;
    try {
      output = await mutationRunner(request);
    } catch (error) {
      const failed = error as { stdout?: unknown; exitCode?: unknown } | null;
      const parsed = typeof failed?.stdout === 'string' && failed.exitCode !== null ? tryParseOrcaJson(failed.stdout) : undefined;
      return classifyFailure(parsed, error, String(error));
    }
    const parsed = tryParseOrcaJson(output.stdout);
    const failed = (output.exitCode !== undefined && output.exitCode !== 0)
      || !isRecord(parsed) || parsed.ok === false
      || (isRecord(parsed.result) && isRecord(parsed.result.send) && parsed.result.send.accepted === false);
    if (!failed) return false;
    const fallback = output.exitCode !== undefined && output.exitCode !== 0
      ? new Error(`${command} exited ${output.exitCode}: ${(output.stderr || output.stdout).trim()}`)
      : !isRecord(parsed) ? new SyntaxError('Orca terminal send returned invalid JSON') : new Error('Orca terminal send failed');
    return classifyFailure(parsed, fallback, `${output.stderr ?? ''}\n${output.stdout}`);
  };
  if (!(await sendOnce({ command, args, cwd: options.cwd, signal: options.signal }))) return;
  if (await sendOnce({
    command, args: [...args, '--allow-self'], cwd: options.cwd, signal: options.signal,
    env: { ...process.env, ORCA_TERMINAL_ID: terminalHandle },
  })) {
    throw new OrcaTerminalSendRefusedError('no_active_sender_terminal');
  }
}

/** Shared single-retry JSON command helper for Orca mutation primitives (`--retry-request` / `--retry-launch`). */
export async function runRetryableOrcaJsonCommand<TClassification extends {
  refusal?: Error;
  replayProvenPreEffect?: boolean;
  effectsAppliedTrue?: boolean;
  retryId?: string;
  requestId?: string;
}>(options: {
  runner: CommandRunner;
  command: string;
  buildArgs: (retryId?: string) => string[];
  cwd?: string;
  worktreeId?: string;
  signal?: AbortSignal;
  label: string;
  retryFlag?: string;
  selector?: string;
  requireOkTrue?: boolean;
  classifyError: (parsed: unknown, detail?: string) => TClassification;
  extractSuccessRequestId?: (parsed: Record<string, unknown>) => string | undefined;
}): Promise<Record<string, unknown>> {
  const mutationRunner = orcaMutationRunner(options.runner, options.cwd, options.worktreeId);
  const errorDetailOf = (parsed: unknown, stderr?: string): string => {
    const err = isRecord(parsed) && isRecord(parsed.error) ? parsed.error : undefined;
    const msg = typeof err?.message === 'string' && err.message.trim() ? err.message.trim() : undefined;
    return msg ?? (typeof stderr === 'string' && stderr.trim() ? stderr.trim() : '');
  };
  const throwIfAmbiguous = (source: unknown): void => {
    const ambiguous = options.selector ? parseOrcaSelectorAmbiguousError(source, options.selector) : undefined;
    if (ambiguous) throw ambiguous;
  };
  const runOnce = async (retryId?: string) => {
    let output: Awaited<ReturnType<CommandRunner>>;
    try {
      output = await mutationRunner({ command: options.command, args: options.buildArgs(retryId), cwd: options.cwd, signal: options.signal });
    } catch (error) {
      if (error instanceof CommandNotStartedError || error instanceof OrcaTerminalSendRefusedError || error instanceof OrcaTerminalLaunchRejectedError) {
        throw error;
      }
      throwIfAmbiguous(error);
      const failed = error as { stdout?: unknown; stderr?: unknown; exitCode?: unknown } | null;
      const parsed = typeof failed?.stdout === 'string' && failed.exitCode !== null ? tryParseOrcaJson(failed.stdout) : undefined;
      if (parsed === undefined && options.selector) throw error;
      const detail = errorDetailOf(parsed, typeof failed?.stderr === 'string' ? failed.stderr : undefined)
        || (error instanceof Error ? error.message : String(error));
      return { ok: false as const, ...options.classifyError(parsed, detail), detail, cause: error };
    }
    throwIfAmbiguous(output.stdout);
    const parsed = tryParseOrcaJson(output.stdout);
    const detail = errorDetailOf(parsed, output.stderr);
    const classified = options.classifyError(parsed, detail);
    if (classified.refusal) return { ok: false as const, ...classified, detail: classified.refusal.message };
    if (isRecord(parsed) && parsed.ok === false) {
      return { ok: false as const, ...classified, detail: detail || (output.stderr || output.stdout).trim() };
    }
    if (output.exitCode !== undefined && output.exitCode !== 0) {
      throw new Error(`${options.command} exited ${output.exitCode}: ${(output.stderr || output.stdout).trim()}`);
    }
    if (!isRecord(parsed) || (options.requireOkTrue !== false && parsed.ok !== true)) throw new Error(`${options.label} returned invalid JSON`);
    return { ok: true as const, parsed };
  };

  let attempt = await runOnce();
  if (!attempt.ok) {
    if (!attempt.effectsAppliedTrue && attempt.refusal) throw attempt.refusal;
    if (attempt.effectsAppliedTrue || !attempt.retryId) {
      const tag = attempt.requestId
        ? ` outcome is uncertain (${options.retryFlag ?? 'requestId'}=${attempt.requestId})`
        : attempt.effectsAppliedTrue ? ' outcome is uncertain' : ' failed';
      throw new Error(`${options.label}${tag}: ${attempt.detail}`, attempt.cause !== undefined ? { cause: attempt.cause } : undefined);
    }
    const firstId = attempt.retryId;
    const retry = await runOnce(firstId).catch(retryError => {
      throw new Error(`${options.label} retry failed (${options.retryFlag ?? 'requestId'}=${firstId}): ${retryError instanceof Error ? retryError.message : String(retryError)}`, { cause: retryError });
    });
    if (!retry.ok) {
      // Only surface a pre-effect refusal from replay when attempt 1 did not report effectsApplied:true,
      // replay proved effectsApplied:false, and any returned requestId matches firstId.
      if (retry.refusal && retry.replayProvenPreEffect === true && !retry.effectsAppliedTrue && (!retry.requestId || retry.requestId === firstId)) {
        throw retry.refusal;
      }
      throw new Error(`${options.label} outcome is uncertain (${options.retryFlag ?? 'requestId'}=${retry.requestId ?? firstId}): ${retry.detail}`, retry.cause !== undefined ? { cause: retry.cause } : undefined);
    }
    const receiptId = options.extractSuccessRequestId?.(retry.parsed);
    if (receiptId && receiptId !== firstId) {
      throw new Error(`${options.label} outcome is uncertain (${options.retryFlag ?? 'requestId'}=${firstId} != ${receiptId}): replay receipt ID mismatch`);
    }
    attempt = retry;
  }
  return attempt.parsed;
}

const PRE_EFFECT_ORCHESTRATION_SEND_CODES = new Set([
  'terminal_not_found',
  'chat_not_found',
  'no_active_sender_terminal',
]);

/**
 * Single queued wakeup delivery primitive for Orca terminals and Runs via native
 * `orca orchestration send --from dealer --to <recipient> --type handoff --delivery queue`.
 * Replays at most once with `--retry-request` on transient errors; never falls back to `terminal send`.
 */
export async function sendOrcaOrchestrationWakeup(
  runner: CommandRunner,
  command: string,
  recipient: string,
  subject: string,
  body: string,
  options: { cwd?: string; worktreeId?: string; signal?: AbortSignal } = {},
): Promise<{ messageId: string; raw: unknown }> {
  const parsed = await runRetryableOrcaJsonCommand({
    runner, command, cwd: options.cwd, worktreeId: options.worktreeId, signal: options.signal,
    label: 'Orca orchestration send',
    buildArgs: retryId => [
      'orchestration', 'send', '--from', 'dealer', '--to', recipient, '--type', 'handoff', '--delivery', 'queue',
      '--subject', singleLine(subject), '--body', singleLine(body),
      ...(retryId ? ['--retry-request', retryId] : []), '--json',
    ],
    classifyError: payload => {
      if (!isRecord(payload) || payload.ok !== false || !isRecord(payload.error)) return {};
      const code = typeof payload.error.code === 'string' && payload.error.code.trim() ? payload.error.code.trim() : undefined;
      const data = isRecord(payload.error.data) ? payload.error.data : undefined;
      const requestId = typeof data?.orchestrationRequestId === 'string' && data.orchestrationRequestId.trim()
        ? data.orchestrationRequestId.trim() : undefined;
      if (data?.effectsApplied === true) return { requestId, effectsAppliedTrue: true };
      if (data?.effectsApplied === false && code !== 'retry_not_replayable') {
        return { requestId, refusal: new OrcaTerminalSendRefusedError(code), replayProvenPreEffect: true };
      }
      if (code && PRE_EFFECT_ORCHESTRATION_SEND_CODES.has(code)) {
        return { requestId, refusal: new OrcaTerminalSendRefusedError(code) };
      }
      return { requestId, retryId: requestId && code !== 'retry_not_replayable' ? requestId : undefined };
    },
    extractSuccessRequestId: payload => {
      const res = isRecord(payload.result) ? payload.result : undefined;
      const receipt = isRecord(res?.receipt) ? res.receipt : undefined;
      const id = res?.orchestrationRequestId ?? receipt?.orchestrationRequestId ?? res?.requestId ?? receipt?.requestId;
      return typeof id === 'string' && id.trim() ? id.trim() : undefined;
    },
  });
  const messageId = isRecord(parsed.result) && typeof parsed.result.messageId === 'string'
    ? parsed.result.messageId.trim() : '';
  if (!messageId) throw new Error('Orca orchestration send receipt is missing messageId');
  return { messageId, raw: parsed };
}

/** A deterministic Orca refusal (for example a pinned tab), which retrying cannot resolve. */
export class OrcaTerminalCloseRejectedError extends Error {}

/**
 * Close a terminal whose replacement has already been committed. An already-absent terminal
 * settles the retirement; a deterministic refusal is typed so the caller can park instead of
 * retrying forever; an unverifiable failure propagates so the caller keeps the handle durable.
 */
export async function closeOrcaWorkspaceTerminal(
  runner: CommandRunner,
  command: string,
  cwd: string,
  terminalHandle: string,
  signal?: AbortSignal,
  worktreeId?: string,
): Promise<void> {
  const handle = terminalHandle.trim();
  if (!handle) return;
  let result: { stdout: string; stderr?: string; exitCode?: number } | undefined;
  let failure: unknown;
  try {
    result = await orcaMutationRunner(runner, cwd, worktreeId)({
      command,
      args: ['terminal', 'close', '--terminal', handle, '--json'],
      cwd,
      signal,
    });
  } catch (error) {
    failure = error;
  }
  let parsed: unknown;
  try {
    // `runCommand` rejects on a non-zero exit and attaches the captured output, so a refusal has
    // to be read from the thrown error exactly like a returned result.
    const rejected = failure as { stdout?: unknown; exitCode?: unknown } | null;
    const stdout = typeof rejected?.stdout === 'string' && rejected.exitCode !== null
      ? rejected.stdout.trim()
      : result?.stdout;
    parsed = stdout ? JSON.parse(stdout) : undefined;
  } catch {
    parsed = undefined;
  }
  const refused = Boolean(parsed) && typeof parsed === 'object' && !Array.isArray(parsed) &&
    (parsed as { ok?: unknown }).ok === false;
  if (
    failure === undefined &&
    result !== undefined &&
    (result.exitCode === undefined || result.exitCode === 0) &&
    !refused
  ) {
    return;
  }
  const closeError = failure ?? new Error(`Orca terminal close failed: ${handle}`);
  // The close did not confirm. A terminal already absent from the workspace inventory satisfies
  // the one-live-terminal invariant, so only a still-present terminal keeps the retirement open.
  let inventory: unknown;
  try {
    inventory = JSON.parse(await readOrcaTerminalList(runner, command, cwd, cwd, signal, false, worktreeId));
  } catch {
    throw closeError;
  }
  if (!inventory || typeof inventory !== 'object' || Array.isArray(inventory)) throw closeError;
  const parsedInventory = inventory as { ok?: unknown; result?: { truncated?: unknown; terminals?: unknown } };
  // A truncated inventory cannot prove absence: the missing handle may simply be cut off.
  if (parsedInventory.ok !== true || parsedInventory.result?.truncated || !Array.isArray(parsedInventory.result?.terminals)) throw closeError;
  const stillPresent = (parsedInventory.result.terminals as unknown[]).some(
    (row) => row !== null && typeof row === 'object' && String((row as { handle?: unknown }).handle) === handle,
  );
  if (!stillPresent) return;
  if (refused) {
    const detail = (parsed as { error?: unknown }).error;
    const code = detail && typeof detail === 'object' && !Array.isArray(detail)
      ? (detail as { code?: unknown }).code : undefined;
    throw new OrcaTerminalCloseRejectedError(
      `Orca refused to close terminal ${handle}${typeof code === 'string' && code ? ` (${code})` : ''}`,
    );
  }
  throw closeError;
}

const MAX_ORCA_WORKSPACE_DISPLAY_NAME_LENGTH = 80;

/** Normalize an optional Orca worktree sidebar display name to one line (<= 80 chars). */
export function normalizeOrcaWorkspaceDisplayName(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const cleaned = singleLine(value).slice(0, MAX_ORCA_WORKSPACE_DISPLAY_NAME_LENGTH).trim();
  return cleaned || undefined;
}

/** Set visible worktree card metadata (`--display-name` and/or `--comment`); `current` is used when no workspace path is known. */
export async function setOrcaWorkspaceMetadata(
  runner: CommandRunner,
  command: string,
  workspacePath: string | undefined,
  metadata: { comment?: string; displayName?: string },
  options: { cwd?: string; signal?: AbortSignal; worktreeId?: string } = {},
): Promise<void> {
  const cleanDisplayName = normalizeOrcaWorkspaceDisplayName(metadata.displayName);
  const cleanComment = typeof metadata.comment === 'string' ? singleLine(metadata.comment) || undefined : undefined;
  if (!cleanDisplayName && !cleanComment) return;
  const selector = workspacePath || normalizeOrcaWorktreeId(options.worktreeId)
    ? buildOrcaWorktreeSelector(workspacePath ?? '', options.worktreeId)
    : 'current';
  const args = [
    'worktree',
    'set',
    '--worktree',
    selector,
    ...(cleanDisplayName ? ['--display-name', cleanDisplayName] : []),
    ...(cleanComment ? ['--comment', cleanComment] : []),
    '--json',
  ];
  let output;
  try {
    output = await checkedCommand(orcaMutationRunner(runner, workspacePath, options.worktreeId), {
      command,
      args,
      cwd: options.cwd ?? workspacePath,
      signal: options.signal,
    });
  } catch (error) {
    throw parseOrcaSelectorAmbiguousError(error, selector) ?? error;
  }
  const ambiguous = parseOrcaSelectorAmbiguousError(output.stdout, selector);
  if (ambiguous) throw ambiguous;
  if (JSON.parse(output.stdout).ok === false) {
    throw new Error('Orca workspace metadata update failed');
  }
}

/** Set the visible worktree card comment; `current` is used when no workspace path is known. */
export async function setOrcaWorkspaceComment(
  runner: CommandRunner,
  command: string,
  workspacePath: string | undefined,
  comment: string,
  options: { cwd?: string; signal?: AbortSignal; worktreeId?: string } = {},
): Promise<void> {
  return setOrcaWorkspaceMetadata(runner, command, workspacePath, { comment }, options);
}

export async function listOrcaWorkspaces(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
): Promise<{ path?: unknown }[]> {
  return readOrcaWorkspaceList(runner, command, cwd, signal);
}

interface OrcaListedWorktree {
  path?: unknown;
  id?: unknown;
  worktreeId?: unknown;
  lineage?: { worktreeId?: unknown; createdByTerminalHandle?: unknown };
}

async function readOrcaWorkspaceList(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
): Promise<OrcaListedWorktree[]> {
  const listed = await checkedCommand(runner, {
    command,
    args: ['worktree', 'list', '--json'],
    cwd: existsSync(cwd) ? cwd : undefined,
    signal,
  });
  const raw = JSON.parse(listed.stdout);
  const rows = raw?.result?.worktrees ?? raw?.worktrees ?? (Array.isArray(raw?.result) ? raw.result : undefined);
  if (raw?.ok === false || raw?.result?.truncated || !Array.isArray(rows)) {
    throw new Error('Incomplete Orca workspace inventory from Orca worktree list');
  }
  return rows;
}

async function readOrcaChildCreators(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
): Promise<Map<string, string>> {
  const worktrees = await readOrcaWorkspaceList(runner, command, cwd, signal);
  const creators = new Map<string, string>();
  for (const worktree of worktrees) {
    const handle = worktree?.lineage?.createdByTerminalHandle;
    const creator = typeof handle === 'string' ? handle.trim() : '';
    if (!creator) continue;
    for (const id of [worktree.id, worktree.worktreeId, worktree.lineage?.worktreeId]) {
      if (typeof id === 'string' && id) creators.set(id, creator);
    }
  }
  return creators;
}

function extractOrcaWorktreeId(value: unknown): string | undefined {
  if (!isRecord(value)) return undefined;
  const worktree = isRecord(value.worktree) ? value.worktree : undefined;
  for (const candidate of [value.worktreeId, value.id, worktree?.worktreeId, worktree?.id]) {
    if (typeof candidate === 'string') {
      const normalized = normalizeOrcaWorktreeId(candidate);
      if (normalized) return normalized;
    }
  }
  return undefined;
}

export async function ensureOrcaWorkspace(
  runner: CommandRunner,
  command: string,
  options: {
    workspacePath: string;
    worktreeId?: string;
    repoRoot?: string;
    comment?: string;
    trustAntigravity?: boolean;
    agySettingsPath?: string;
    signal?: AbortSignal;
  },
): Promise<{ workspacePath: string; worktreeId?: string; created: boolean }> {
  const cwd = options.repoRoot ?? dirname(options.workspacePath);
  const rows = await readOrcaWorkspaceList(runner, command, cwd, options.signal);
  const targetCanonical = canonicalOrcaWorkspacePath(options.workspacePath);
  const expectedId = normalizeOrcaWorktreeId(options.worktreeId);
  const liveDir = (rowPath: string) => runner !== runCommand || existsSync(rowPath);
  if (expectedId) {
    const byId = rows.find(row => sameOrcaWorktreeId(extractOrcaWorktreeId(row), expectedId));
    if (byId) {
      if (typeof byId.path !== 'string' || canonicalOrcaWorkspacePath(byId.path) !== targetCanonical) {
        throw new OrcaWorktreeBindingMismatchError(
          expectedId,
          options.workspacePath,
          typeof byId.path === 'string' ? byId.path : undefined,
        );
      }
      if (liveDir(byId.path)) {
        const worktreeId = extractOrcaWorktreeId(byId);
        return { workspacePath: byId.path, ...(worktreeId ? { worktreeId } : {}), created: false };
      }
    }
  }
  const matching = rows.filter(
    (row): row is OrcaListedWorktree & { path: string } =>
      typeof row?.path === 'string' && canonicalOrcaWorkspacePath(row.path) === targetCanonical && liveDir(row.path),
  );
  if (matching.length > 1) {
    throw new OrcaWorktreeSelectorAmbiguousError(buildOrcaWorktreeSelector(options.workspacePath));
  }
  if (matching.length === 1) {
    const [found] = matching;
    const worktreeId = extractOrcaWorktreeId(found);
    return { workspacePath: found.path, ...(worktreeId ? { worktreeId } : {}), created: false };
  }
  if (!options.repoRoot)
    throw new Error('Creating a fixed Orca workspace requires a receiver-local repoRoot');
  const created = await checkedCommand(orcaMutationRunner(runner), {
    command,
    args: [
      'worktree',
      'create',
      '--no-parent',
      '--name',
      basename(options.workspacePath),
      ...(options.comment ? ['--comment', options.comment] : []),
      '--json',
    ],
    cwd: options.repoRoot,
    signal: options.signal,
  });
  const response = JSON.parse(created.stdout);
  const path = response.result?.path ?? response.result?.worktree?.path;
  if (response.ok === false || typeof path !== 'string' || !path.trim())
    throw new Error('Orca workspace creation returned no path');
  const worktreeId = extractOrcaWorktreeId(response.result ?? response);
  const settings = options.agySettingsPath ?? join(homedir(), '.gemini/antigravity-cli/settings.json');
  const temporaryRoot = tmpdir();
  const mayTrust =
    options.agySettingsPath !== undefined ||
    (runner === runCommand && (!temporaryRoot || !canonicalOrcaWorkspacePath(path).startsWith(canonicalOrcaWorkspacePath(temporaryRoot))));
  if (
    options.trustAntigravity !== false &&
    mayTrust &&
    (options.agySettingsPath !== undefined || existsSync(settings))
  ) {
    trustAntigravityWorkspace(path, settings);
  }
  return { workspacePath: path, ...(worktreeId ? { worktreeId } : {}), created: true };
}

export function orcaAgent(value: unknown): SupportedOrcaAgent {
  if (value === undefined) return 'antigravity';
  if (value === 'antigravity' || value === 'antigravity-cli') return 'antigravity';
  if (value === 'claude' || value === 'claude-code') return 'claude';
  if (value === 'codex' || value === 'codex-cli') return 'codex';
  throw beforeExternalEffect(new Error(`Unsupported Orca agent: ${String(value)}`));
}

/** Orca-compatible creature vocabulary for randomly suffixed worktree names. */
export const SEA_CREATURE_POOL = [
  'nautilus',
  'seahorse',
  'starfish',
  'dolphin',
  'octopus',
  'jellyfish',
  'stingray',
  'manatee',
  'narwhal',
  'walrus',
  'beluga',
  'dugong',
  'axolotl',
  'coral',
  'halibut',
  'lamprey',
  'mackerel',
  'oarfish',
  'pollock',
  'remora',
  'sardine',
  'triggerfish',
  'bonefish',
  'cuttlefish',
  'manta',
  'killifish',
  'lionfish',
  'mudskipper',
  'needlefish',
  'paddlefish',
  'triton',
  'rockfish',
  'sawfish',
  'tilefish',
  'weakfish',
  'yellowtail',
  'wahoo',
  'tautog',
  'sculpin',
  'pomfret',
  'coelacanth',
  'lumpfish',
  'hogfish',
  'porpoise',
  'dace',
  'blenny',
  'abalone',
  'barnacle',
  'cockle',
  'krill',
  'limpet',
  'mussel',
  'oyster',
  'scallop',
  'urchin',
  'whelk',
  'conch',
  'prawn',
  'hammerhead',
  'anemone',
  'wobbegong',
  'hydroid',
  'isopod',
  'nudibranch',
  'salp',
  'tunicate',
  'chimaera',
  'copepod',
  'amphipod',
  'anglerfish',
] as const;

export interface PickSeaCreatureNameOptions {
  runner: CommandRunner;
  command: string;
  cwd?: string;
  issuedNames?: Set<string>;
  signal?: AbortSignal;
  randomBelow?: (max: number) => number;
}

export async function pickSeaCreatureName(options: PickSeaCreatureNameOptions): Promise<string> {
  try {
    const { runner, command, cwd, issuedNames, signal, randomBelow = (max) => randomInt(max) } = options;
    const listed = await checkedCommand(runner, {
      command,
      args: ['worktree', 'list', '--json'],
      cwd,
      signal,
    });
    const raw = JSON.parse(listed.stdout) as {
      ok?: boolean;
      result?: { worktrees?: { path?: unknown; displayName?: unknown; branch?: unknown }[] };
    };
    if (raw.ok === false) {
      throw new Error('Orca worktree listing failed');
    }
    const existing = new Set<string>();
    for (const row of raw.result?.worktrees ?? []) {
      if (typeof row.path === 'string' && row.path) {
        existing.add(basename(row.path).trim().toLowerCase());
      }
      if (typeof row.displayName === 'string' && row.displayName) {
        existing.add(row.displayName.trim().toLowerCase());
      }
      // Branch refs such as refs/heads/ben.xu/seahorse collide once their basename matches a creature.
      if (typeof row.branch === 'string' && row.branch) {
        existing.add(basename(row.branch).trim().toLowerCase());
      }
    }
    // Local branches outlive removed worktrees; never reuse a creature whose branch still exists.
    if (typeof cwd === 'string' && existsSync(cwd)) {
      try {
        const branches = execFileSync(
          'git',
          ['-C', cwd, 'for-each-ref', '--format=%(refname:short)', 'refs/heads'],
          { encoding: 'utf8' },
        );
        for (const branch of branches.split('\n')) {
          if (branch.trim()) {
            existing.add(branch.trim().toLowerCase());
            existing.add(basename(branch.trim()).toLowerCase());
          }
        }
      } catch {
        // A non-git directory has no local branches to collide with.
      }
    }
    for (const name of issuedNames ?? []) {
      existing.add(name.trim().toLowerCase());
    }
    const checkedRandomBelow = (max: number): number => {
      const value = randomBelow(max);
      if (!Number.isInteger(value) || value < 0 || value >= max) {
        throw new RangeError(`randomBelow(${max}) must return an integer in [0, ${max})`);
      }
      return value;
    };
    for (let attempt = 0; attempt < 10_000; attempt += 1) {
      const creature = SEA_CREATURE_POOL[checkedRandomBelow(SEA_CREATURE_POOL.length)];
      const suffix = 100_000 + checkedRandomBelow(900_000);
      const candidate = `${creature}-${suffix}`;
      if (!existing.has(candidate)) {
        issuedNames?.add(candidate);
        return candidate;
      }
    }
    throw new Error('Sea-creature worktree names exhausted');
  } catch (error) {
    throw beforeExternalEffect(error instanceof Error ? error : new Error(String(error)));
  }
}

export { defaultAgentLaunchCommand, trustAntigravityWorkspace } from '../plugins-agent-host/hosts.ts';
