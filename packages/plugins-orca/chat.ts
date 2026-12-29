import { CommandNotStartedError, singleLine } from '../subprocess/index.ts';
import type { CommandRunner } from '../subprocess/index.ts';
import {
  buildOrcaWorktreeSelector,
  normalizeOrcaWorktreeId,
  readOrcaAgentList,
  sameOrcaWorktreeId,
} from './inventories.ts';
import {
  classifyOrcaAgentActivity,
  createOrcaWorktreeQuiescenceHelper,
  extractLaunchOperationId,
  matchesOrcaAgentIdentity,
  NATIVE_ORCA_AGENTS,
  OrcaTerminalLaunchRejectedError,
  OrcaTerminalSendRefusedError,
  readOrcaWorkspaceSnapshot,
  runRetryableOrcaJsonCommand,
} from './workspace.ts';
import type { OrcaAgentActivityRow, OrcaIdleResult, SupportedOrcaAgent } from './workspace.ts';

export type OrcaSurface = 'terminal' | 'chat';

export function isOrcaSurface(value: unknown): value is OrcaSurface {
  return value === 'terminal' || value === 'chat';
}

export function parseOrcaSurface(value: unknown): OrcaSurface | undefined {
  if (value === undefined) return undefined;
  if (isOrcaSurface(value)) return value;
  throw new Error(`Invalid Orca surface: ${String(value)} (expected 'terminal' or 'chat')`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

/** Single owner of canonical Orca chat session IDs (bare UUID/token without address or tab prefix). */
export function normalizeOrcaSessionId(raw?: string): string | undefined {
  if (typeof raw !== 'string') return undefined;
  let trimmed = raw.trim();
  if (!trimmed) return undefined;
  if (trimmed.startsWith('orca_session_id:')) {
    trimmed = trimmed.slice('orca_session_id:'.length).trim();
  } else if (trimmed.startsWith('structured-agent-session-')) {
    trimmed = trimmed.slice('structured-agent-session-'.length).trim();
  }
  if (!trimmed || /[\0-\x1f\x7f\s]/.test(trimmed)) return undefined;
  return trimmed;
}

export function formatOrcaSessionAddress(id: string): string {
  const canonical = normalizeOrcaSessionId(id);
  if (!canonical) throw new Error(`Invalid Orca session ID: ${id}`);
  return `orca_session_id:${canonical}`;
}

export function orcaChatMailboxId(id: string): string {
  const canonical = normalizeOrcaSessionId(id);
  if (!canonical) throw new Error(`Invalid Orca session ID: ${id}`);
  return `chat:${canonical}`;
}

export function extractOrcaSessionIdFromPaneKey(paneKey?: string): string | undefined {
  if (typeof paneKey !== 'string') return undefined;
  const trimmed = paneKey.trim();
  const prefix = 'structured-agent-session-';
  if (!trimmed.startsWith(prefix)) return undefined;
  const rest = trimmed.slice(prefix.length);
  const colon = rest.indexOf(':');
  return normalizeOrcaSessionId(colon === -1 ? rest : rest.slice(0, colon));
}

export function workspacePathFromOrcaWorktreeId(worktreeId?: string): string | undefined {
  const canonical = normalizeOrcaWorktreeId(worktreeId);
  if (!canonical || !canonical.includes('::')) return undefined;
  const path = canonical.slice(canonical.indexOf('::') + 2).trim();
  return path || undefined;
}

export interface OrcaChatAgentRow {
  orcaSessionId: string;
  kind?: string;
  agent?: string;
  state?: string;
  worktreeId?: string;
  workspace?: string;
  workspacePath?: string;
  paneKey?: string;
  updatedAt?: number;
}

export interface OrcaAgentShowResult {
  orcaSessionId: string;
  kind?: string;
  places: OrcaChatAgentRow[];
}

export interface OrcaChatIdleResult extends OrcaIdleResult {
  orcaSessionId?: string;
  paneKey?: string;
  worktreeId?: string;
}

function parseOrcaChatRow(value: unknown): OrcaChatAgentRow | undefined {
  if (!isRecord(value)) return undefined;
  const orcaSessionId = normalizeOrcaSessionId(
    typeof value.orcaSessionId === 'string'
      ? value.orcaSessionId
      : typeof value.sessionId === 'string'
        ? value.sessionId
        : undefined,
  );
  if (!orcaSessionId) return undefined;
  const worktreeId = typeof value.worktreeId === 'string' ? normalizeOrcaWorktreeId(value.worktreeId) : undefined;
  const workspacePath =
    (typeof value.workspacePath === 'string' && value.workspacePath.trim()) ||
    (typeof value.worktreePath === 'string' && value.worktreePath.trim()) ||
    workspacePathFromOrcaWorktreeId(worktreeId) ||
    undefined;
  return {
    orcaSessionId,
    ...(typeof value.kind === 'string' ? { kind: value.kind } : {}),
    ...(typeof value.agent === 'string' ? { agent: value.agent } : {}),
    ...(typeof value.state === 'string' ? { state: value.state } : {}),
    ...(worktreeId ? { worktreeId } : {}),
    ...(typeof value.workspace === 'string' ? { workspace: value.workspace } : {}),
    ...(workspacePath ? { workspacePath } : {}),
    ...(typeof value.paneKey === 'string' && value.paneKey.trim() ? { paneKey: value.paneKey.trim() } : {}),
    ...(typeof value.updatedAt === 'number' && Number.isFinite(value.updatedAt) ? { updatedAt: value.updatedAt } : {}),
  };
}

function tryParseJson(text?: string): unknown {
  if (typeof text !== 'string') return undefined;
  const trimmed = text.trim();
  if (!trimmed) return undefined;
  try {
    return JSON.parse(trimmed);
  } catch {
    return undefined;
  }
}

function extractCommandStdoutFromError(error: unknown): string | undefined {
  if (!isRecord(error)) return undefined;
  if (typeof error.stdout === 'string' && error.exitCode !== null) {
    return error.stdout;
  }
  return undefined;
}

/** Read structured chat session locations via `orca agent show`; returns `undefined` only for `agent_unknown`. */
export async function readOrcaAgentShow(
  runner: CommandRunner,
  command: string,
  orcaSessionId: string,
  cwd?: string,
  signal?: AbortSignal,
): Promise<OrcaAgentShowResult | undefined> {
  const requestedId = normalizeOrcaSessionId(orcaSessionId);
  if (!requestedId) throw new Error(`Invalid Orca session ID: ${orcaSessionId}`);
  const address = formatOrcaSessionAddress(requestedId);
  let output: { stdout: string; stderr?: string; exitCode?: number };
  try {
    output = await runner({
      command,
      args: ['agent', 'show', address, '--json'],
      cwd,
      signal,
    });
  } catch (error) {
    if (error instanceof CommandNotStartedError) throw error;
    const parsed = tryParseJson(extractCommandStdoutFromError(error));
    if (isRecord(parsed) && parsed.ok === false && isRecord(parsed.error) && parsed.error.code === 'agent_unknown') {
      return undefined;
    }
    throw error;
  }
  const parsed = tryParseJson(output.stdout);
  if (isRecord(parsed) && parsed.ok === false && isRecord(parsed.error) && parsed.error.code === 'agent_unknown') {
    return undefined;
  }
  if ((output.exitCode !== undefined && output.exitCode !== 0) || !isRecord(parsed) || parsed.ok !== true) {
    throw new Error(`Orca agent show failed for ${address}: ${(output.stderr || output.stdout).trim()}`);
  }
  const result = isRecord(parsed.result) ? parsed.result : undefined;
  if (!result || !Array.isArray(result.places)) {
    throw new Error(`Invalid Orca agent show response for ${address}`);
  }
  if (result.orcaSessionId !== undefined) {
    const reportedId = typeof result.orcaSessionId === 'string'
      ? normalizeOrcaSessionId(result.orcaSessionId)
      : undefined;
    if (!reportedId || reportedId !== requestedId) {
      throw new Error(`Orca agent show returned mismatched session ID for ${address}`);
    }
  }
  const places: OrcaChatAgentRow[] = [];
  for (const entry of result.places) {
    const parsedRow = parseOrcaChatRow(entry);
    if (!parsedRow || parsedRow.orcaSessionId !== requestedId) {
      throw new Error(`Invalid Orca agent show place entry for ${address}`);
    }
    places.push(parsedRow);
  }
  return {
    orcaSessionId: requestedId,
    ...(typeof result.kind === 'string' ? { kind: result.kind } : {}),
    places,
  };
}

/** List structured chat sessions in a workspace; fails closed on error, truncation, or malformed entries. */
export async function listOrcaWorkspaceChats(
  runner: CommandRunner,
  command: string,
  workspacePath: string,
  cwd: string,
  signal?: AbortSignal,
  advisory = false,
  worktreeId?: string,
): Promise<OrcaChatAgentRow[]> {
  const raw = tryParseJson(await readOrcaAgentList(runner, command, workspacePath, cwd, signal, advisory, worktreeId));
  if (
    !isRecord(raw) ||
    raw.ok !== true ||
    !isRecord(raw.result) ||
    raw.result.truncated === true ||
    !Array.isArray(raw.result.agents)
  ) {
    throw new Error('Incomplete Orca agent inventory');
  }
  const expectedWorktreeId = normalizeOrcaWorktreeId(worktreeId);
  const chats: OrcaChatAgentRow[] = [];
  for (const entry of raw.result.agents) {
    if (!isRecord(entry) || typeof entry.kind !== 'string' || !entry.kind.trim()) {
      throw new Error('Incomplete Orca agent inventory: malformed agent entry');
    }
    if (entry.kind !== 'chat') continue;
    const row = parseOrcaChatRow(entry);
    if (!row) {
      throw new Error('Incomplete Orca agent inventory: malformed chat entry');
    }
    if (expectedWorktreeId && row.worktreeId && !sameOrcaWorktreeId(row.worktreeId, expectedWorktreeId)) {
      continue;
    }
    chats.push(row);
  }
  return chats;
}

/**
 * Single authoritative classifier for Orca native chat session states.
 * Only `done` is idle; `working`, `blocked`, `waiting`, missing, and unknown states fail closed.
 */
export function classifyOrcaChatState(orcaSessionId: string, state: unknown): OrcaIdleResult {
  if (state === 'done') return { idle: true };
  if (state === 'working') {
    return { idle: false, reason: `Chat session ${orcaSessionId} is working` };
  }
  if (state === 'blocked' || state === 'waiting') {
    return { idle: false, reason: `Chat session ${orcaSessionId} is waiting for human input` };
  }
  return { idle: false, reason: `Chat session ${orcaSessionId} state is unknown` };
}

/**
 * Launch a fresh native Orca structured chat (`orca agent launch --surface chat --json`, without
 * `--prompt` or `--focus`). Fails closed if Orca falls back to a terminal (`outcome.kind !== 'structured'`).
 * Retries at most once in-stack with `--retry-launch <operationId>` when a transient failure returns
 * an `operationId`; pre-effect refusals without `operationId` throw `OrcaTerminalLaunchRejectedError`.
 */
export async function launchNativeOrcaAgentChat(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options: { agent?: SupportedOrcaAgent; worktreeId?: string } = {},
): Promise<{ orcaSessionId: string; paneKey?: string; raw: unknown }> {
  const agent = options.agent ?? 'antigravity';
  if (!NATIVE_ORCA_AGENTS.has(agent)) {
    throw new OrcaTerminalLaunchRejectedError(`Unsupported native Orca agent: ${String(agent)}`);
  }
  const selector = buildOrcaWorktreeSelector(cwd, options.worktreeId);
  const parsed = await runRetryableOrcaJsonCommand({
    runner, command, cwd, worktreeId: options.worktreeId, signal,
    label: 'Orca agent launch', retryFlag: 'operationId', selector,
    buildArgs: retryId => [
      'agent', 'launch', '--agent', agent, '--worktree', selector, '--surface', 'chat',
      ...(retryId ? ['--retry-launch', retryId] : []), '--json',
    ],
    classifyError: payload => {
      if (!isRecord(payload) || payload.ok !== false) return {};
      const operationId = extractLaunchOperationId(payload);
      if (!operationId) return { refusal: new OrcaTerminalLaunchRejectedError(`${command} rejected agent chat launch`) };
      return { requestId: operationId, retryId: operationId };
    },
  });
  const result = isRecord(parsed.result) ? parsed.result : undefined;
  const outcome = isRecord(result?.outcome) ? result.outcome : undefined;
  if (outcome?.kind !== 'structured') {
    throw new Error(`Orca agent launch did not start a structured chat (kind=${String(outcome?.kind ?? 'missing')})`);
  }
  const orcaSessionId =
    normalizeOrcaSessionId(typeof outcome.sessionId === 'string' ? outcome.sessionId : undefined) ??
    normalizeOrcaSessionId(typeof outcome.handle === 'string' ? outcome.handle : undefined) ??
    normalizeOrcaSessionId(typeof outcome.tabId === 'string' ? outcome.tabId : undefined);
  if (!orcaSessionId) throw new Error('Orca agent launch returned no structured chat session ID');
  const paneKey =
    (typeof outcome.paneKey === 'string' && outcome.paneKey.trim()) ||
    (typeof result?.paneKey === 'string' && result.paneKey.trim()) ||
    undefined;
  return { orcaSessionId, ...(paneKey ? { paneKey } : {}), raw: parsed };
}

/** Read-only probe of a single Orca chat session by ID (used by `probeSlot`). */
export async function probeOrcaChatIdle(
  runner: CommandRunner,
  command: string,
  orcaSessionId: string,
  cwd?: string,
  signal?: AbortSignal,
  options?: { throwOnProbeError?: boolean },
): Promise<OrcaChatIdleResult> {
  const canonicalId = normalizeOrcaSessionId(orcaSessionId);
  if (!canonicalId) return { idle: false, reason: `Invalid Orca chat session ID: ${orcaSessionId}` };
  try {
    const shown = await readOrcaAgentShow(runner, command, canonicalId, cwd, signal);
    if (!shown) return { idle: false, reason: `Orca chat session ${canonicalId} is not open` };
    if (shown.kind && shown.kind !== 'chat') {
      return { idle: false, reason: `Orca session ${canonicalId} is not a chat (kind=${shown.kind})` };
    }
    const chatPlaces = shown.places.filter(place => !place.kind || place.kind === 'chat');
    if (chatPlaces.length === 0) {
      return { idle: false, reason: `Orca chat session ${canonicalId} is not open` };
    }
    for (const place of chatPlaces) {
      const verdict = classifyOrcaChatState(canonicalId, place.state);
      if (!verdict.idle) return verdict;
    }
    const first = chatPlaces[0];
    return {
      idle: true,
      ...(first?.paneKey ? { paneKey: first.paneKey } : {}),
      ...(first?.worktreeId ? { worktreeId: first.worktreeId } : {}),
    };
  } catch (error) {
    if (options?.throwOnProbeError) throw error;
    return { idle: false, reason: `Chat idle probe failed: ${String(error)}` };
  }
}

export interface OrcaChatWorkspaceIdleOptions {
  advisory?: boolean;
  throwOnProbeError?: boolean;
  worktreeId?: string;
  /** `null` scopes checks to rotation or recovery; string targets a specific chat; `undefined` checks unbound fixed slots. */
  targetSessionId?: string | null;
  targetPaneKey?: string;
  /** True when the user explicitly pinned `sessionId` or mailbox is `chat:<id>`; absence fails closed. */
  pinnedConfiguredSession?: boolean;
  /** With `targetSessionId === null`: the chat session being rotated or recovered. */
  retiringSessionId?: string;
  retiringPaneKey?: string;
  verifyAbsentForRecovery?: boolean;
  agent?: SupportedOrcaAgent;
  excludedSessionIds?: ReadonlySet<string>;
  excludedHandles?: ReadonlySet<string>;
  /** Exclusive standing-worktree sync check before `git pull --ff-only`. */
  exclusiveChat?: boolean;
}

function matchesChatActivityRow(row: OrcaAgentActivityRow, sessionId?: string, paneKey?: string): boolean {
  if (paneKey && row.paneKey === paneKey) return true;
  if (!sessionId) return false;
  return (
    (typeof row.address === 'string' && normalizeOrcaSessionId(row.address) === sessionId) ||
    (typeof row.paneKey === 'string' && extractOrcaSessionIdFromPaneKey(row.paneKey) === sessionId)
  );
}

function firstBusyChatActivity(
  agents: readonly OrcaAgentActivityRow[],
  sessionId?: string,
  paneKey?: string,
): string | undefined {
  for (const row of agents) {
    if (!matchesChatActivityRow(row, sessionId, paneKey)) continue;
    const activity = classifyOrcaAgentActivity(row);
    if (activity.busy) return activity.reason;
  }
  return undefined;
}

/**
 * Authoritative workspace-level quiescence check for Orca native chat bindings, used exclusively
 * for destructive lifecycle transitions (rotation, exclusive standing git sync, absent-chat recovery)
 * and read-only slot probes (`probeSlot`). Ordinary queued delivery bypasses this check.
 */
export async function checkOrcaChatWorkspaceIdle(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options?: OrcaChatWorkspaceIdleOptions,
): Promise<OrcaChatIdleResult> {
  const snapshot = await readOrcaWorkspaceSnapshot(runner, command, cwd, signal, {
    worktreeId: options?.worktreeId,
    advisory: options?.advisory,
    throwOnProbeError: options?.throwOnProbeError,
  });
  if (!snapshot.ok) return snapshot.idle;
  const { rows, rowsById, root } = snapshot;
  const notIdle = (reason: string): OrcaChatIdleResult => ({ idle: false, reason });
  const quiescence = createOrcaWorktreeQuiescenceHelper({
    runner, command, cwd, signal, advisory: options?.advisory, throwOnProbeError: options?.throwOnProbeError,
    rows, rowsById, root,
  });

  if (options?.exclusiveChat) {
    if (!Array.isArray(root.childWorktreeIds) || !Array.isArray(root.agents)) {
      return notIdle('Workspace inventory is incomplete before exclusive sync');
    }
    if (root.unverifiableTerminalCount !== 0) {
      return notIdle(`Workspace has unverifiable terminals (${root.unverifiableTerminalCount ?? 'unknown'})`);
    }
    const handles = await quiescence.readWorktreeTerminals(root);
    if (!handles) {
      if (options.throwOnProbeError) throw new Error('Incomplete Orca terminal inventory');
      return notIdle('Incomplete Orca terminal inventory');
    }
    const observableHandles = handles.filter(terminal => terminal.orphaned !== true || terminal.connected);
    if (observableHandles.length > 0 || (root.liveTerminalCount !== undefined && root.liveTerminalCount > 0)) {
      return notIdle('Workspace has active terminals before exclusive chat sync');
    }
    for (const agent of root.agents) {
      const activity = classifyOrcaAgentActivity(agent);
      if (activity.busy) return notIdle(activity.reason);
    }
    const chats = await listOrcaWorkspaceChats(runner, command, root.path, cwd, signal, options.advisory, root.worktreeId);
    for (const chat of chats) {
      const verdict = classifyOrcaChatState(chat.orcaSessionId, chat.state);
      if (!verdict.idle) return verdict;
    }
    const siblingsIdle = await quiescence.checkSamePathSiblingsQuiescent();
    if (!siblingsIdle.idle) return siblingsIdle;
    return quiescence.checkAllDescendantsQuiescent(root.childWorktreeIds);
  }

  const verifyAbsentForRecovery = options?.verifyAbsentForRecovery === true;
  const retiringSessionId = normalizeOrcaSessionId(options?.retiringSessionId);
  const retiringPaneKey = options?.retiringPaneKey?.trim() || undefined;
  const opensTab = options?.targetSessionId === null;
  if (opensTab && !verifyAbsentForRecovery && !retiringSessionId && !retiringPaneKey) {
    return { idle: true };
  }

  const chats = await listOrcaWorkspaceChats(runner, command, root.path, cwd, signal, options?.advisory, root.worktreeId);
  const agents = root.agents;
  if (!Array.isArray(agents)) return notIdle('Incomplete Orca agent inventory');

  const targetSessionId = typeof options?.targetSessionId === 'string'
    ? normalizeOrcaSessionId(options.targetSessionId)
    : undefined;
  const targetPaneKey = opensTab ? undefined : options?.targetPaneKey?.trim() || undefined;
  const focusedSessionId = opensTab ? retiringSessionId : targetSessionId;
  const focusedChat = focusedSessionId ? chats.find(chat => chat.orcaSessionId === focusedSessionId) : undefined;

  const targetPaneKeys = new Set<string>();
  if (targetPaneKey) targetPaneKeys.add(targetPaneKey);
  if (opensTab && retiringPaneKey) targetPaneKeys.add(retiringPaneKey);
  if (focusedChat?.paneKey) targetPaneKeys.add(focusedChat.paneKey);
  if (focusedSessionId) {
    for (const row of agents) {
      if (row.paneKey && matchesChatActivityRow(row, focusedSessionId, targetPaneKey ?? retiringPaneKey)) {
        targetPaneKeys.add(row.paneKey);
      }
    }
  }

  const checkChildren = (slotScoped: boolean, paneKeys: ReadonlySet<string>, excludeSessionId?: string): Promise<OrcaIdleResult> => {
    const siblingPanes = new Set<string>();
    for (const chat of chats) {
      if (chat.orcaSessionId !== excludeSessionId && chat.paneKey && !paneKeys.has(chat.paneKey)) siblingPanes.add(chat.paneKey);
    }
    for (const row of agents) {
      if (row.paneKey && !paneKeys.has(row.paneKey) && !matchesChatActivityRow(row, excludeSessionId)) siblingPanes.add(row.paneKey);
    }
    return quiescence.checkRootChildrenQuiescent({
      slotScoped, targetPaneKeys: paneKeys, knownSiblingPaneKeys: siblingPanes,
      excludedHandles: options?.excludedHandles, rootTerminalCount: root.liveTerminalCount ?? 0,
    });
  };

  if (opensTab) {
    if (verifyAbsentForRecovery && focusedChat) {
      return notIdle(`Bound chat session ${focusedChat.orcaSessionId} is still open`);
    }
    if (!verifyAbsentForRecovery && retiringSessionId && focusedChat) {
      const stateVerdict = classifyOrcaChatState(focusedChat.orcaSessionId, focusedChat.state);
      if (!stateVerdict.idle) return stateVerdict;
    }
    const busyReason = firstBusyChatActivity(agents, retiringSessionId, retiringPaneKey);
    if (busyReason) return notIdle(busyReason);
    return checkChildren(Boolean(retiringSessionId || retiringPaneKey), targetPaneKeys, retiringSessionId);
  }

  if (targetSessionId) {
    if (options?.excludedSessionIds?.has(targetSessionId)) {
      return notIdle(`Chat session ${targetSessionId} is claimed by another mailbox`);
    }
    if (!focusedChat) {
      if (options?.pinnedConfiguredSession) {
        return notIdle(`Pinned Orca chat session ${targetSessionId} is not open`);
      }
      const busyClosed = firstBusyChatActivity(agents, targetSessionId, targetPaneKey);
      if (busyClosed) return notIdle(busyClosed);
      const closedChildrenIdle = await checkChildren(true, targetPaneKeys, targetSessionId);
      if (!closedChildrenIdle.idle) return closedChildrenIdle;
    } else {
      const stateVerdict = classifyOrcaChatState(focusedChat.orcaSessionId, focusedChat.state);
      if (!stateVerdict.idle) return stateVerdict;
      const busyReason = firstBusyChatActivity(agents, focusedChat.orcaSessionId, targetPaneKey ?? focusedChat.paneKey);
      if (busyReason) return notIdle(busyReason);
      const childrenIdle = await checkChildren(true, targetPaneKeys, targetSessionId);
      if (!childrenIdle.idle) return childrenIdle;
      return { idle: true, orcaSessionId: focusedChat.orcaSessionId, ...(focusedChat.paneKey ? { paneKey: focusedChat.paneKey } : {}) };
    }
  }

  // Unbound `fixed` mode (read-only slot probe): select an unclaimed quiescent chat, or idle if none exists.
  const eligible = chats.filter(
    chat =>
      !options?.excludedSessionIds?.has(chat.orcaSessionId) &&
      (!options?.agent || !chat.agent || matchesOrcaAgentIdentity(chat.agent, options.agent)),
  );
  if (eligible.length === 0) return { idle: true };
  const evaluated = eligible.map(chat => {
    const state = classifyOrcaChatState(chat.orcaSessionId, chat.state);
    const busy = state.idle ? firstBusyChatActivity(agents, chat.orcaSessionId, chat.paneKey) : undefined;
    return { chat, idle: state.idle && !busy, reason: state.reason ?? busy };
  });
  const quiescent = evaluated.filter(e => e.idle).sort((a, b) => (b.chat.updatedAt ?? 0) - (a.chat.updatedAt ?? 0));
  if (quiescent.length === 0) {
    return notIdle(evaluated[0].reason ?? `Chat session ${evaluated[0].chat.orcaSessionId} is busy`);
  }
  const chosen = quiescent[0].chat;
  const chosenPaneKeys = new Set<string>(chosen.paneKey ? [chosen.paneKey] : []);
  const childrenIdle = await checkChildren(chosenPaneKeys.size > 0, chosenPaneKeys, chosen.orcaSessionId);
  if (!childrenIdle.idle) return childrenIdle;
  return { idle: true, orcaSessionId: chosen.orcaSessionId, ...(chosen.paneKey ? { paneKey: chosen.paneKey } : {}) };
}

export type OrcaWorkspaceChatPlan =
  | { kind: 'existing'; orcaSessionId: string; paneKey?: string }
  | { kind: 'absent-pinned'; orcaSessionId: string; reason: string }
  | { kind: 'create' };

/**
 * Read-only chat session selection for direct queued wakeup delivery (`orca agent send` queues
 * behind active turns, so active chats are selected regardless of `working` state or child worktrees).
 */
export async function planOrcaWorkspaceChat(
  runner: CommandRunner,
  command: string,
  cwd: string,
  signal?: AbortSignal,
  options?: {
    worktreeId?: string;
    agent?: SupportedOrcaAgent;
    preferredSessionId?: string;
    configuredSessionId?: string;
    dedicatedTab?: boolean;
    excludedSessionIds?: ReadonlySet<string>;
  },
): Promise<OrcaWorkspaceChatPlan> {
  const chats = await listOrcaWorkspaceChats(runner, command, cwd, cwd, signal, false, options?.worktreeId);
  const eligible = chats.filter(chat => !options?.excludedSessionIds?.has(chat.orcaSessionId));
  const configuredSessionId = normalizeOrcaSessionId(options?.configuredSessionId);
  if (configuredSessionId) {
    const pinned = eligible.find(chat => chat.orcaSessionId === configuredSessionId);
    if (!pinned) {
      return { kind: 'absent-pinned', orcaSessionId: configuredSessionId, reason: `Pinned Orca chat session ${configuredSessionId} is not open` };
    }
    return { kind: 'existing', orcaSessionId: pinned.orcaSessionId, ...(pinned.paneKey ? { paneKey: pinned.paneKey } : {}) };
  }
  const preferredSessionId = normalizeOrcaSessionId(options?.preferredSessionId);
  if (preferredSessionId) {
    const bound = eligible.find(chat => chat.orcaSessionId === preferredSessionId);
    if (bound) {
      return { kind: 'existing', orcaSessionId: bound.orcaSessionId, ...(bound.paneKey ? { paneKey: bound.paneKey } : {}) };
    }
    if (options?.dedicatedTab) return { kind: 'create' };
  }
  if (options?.dedicatedTab) return { kind: 'create' };
  const candidates = eligible
    .filter(chat => !options?.agent || !chat.agent || matchesOrcaAgentIdentity(chat.agent, options.agent))
    .sort((a, b) => (b.updatedAt ?? 0) - (a.updatedAt ?? 0));
  return candidates[0]
    ? { kind: 'existing', orcaSessionId: candidates[0].orcaSessionId, ...(candidates[0].paneKey ? { paneKey: candidates[0].paneKey } : {}) }
    : { kind: 'create' };
}

const PRE_EFFECT_CHAT_SEND_CODES = new Set([
  'agent_unknown',
  'agent_terminal_unsupported',
  'agent_busy',
  'chat_not_found',
  'not_chat',
  'session_closed',
  'invalid_argument',
  'refused',
]);

function extractChatSendRequestId(parsed: unknown): string | undefined {
  if (!isRecord(parsed)) return undefined;
  const result = isRecord(parsed.result) ? parsed.result : undefined;
  const receipt = isRecord(result?.receipt) ? result.receipt : undefined;
  const mutation = isRecord(result?.mutation) ? result.mutation : undefined;
  const send = isRecord(result?.send) ? result.send : undefined;
  const error = isRecord(parsed.error) ? parsed.error : undefined;
  const errorData = isRecord(error?.data) ? error.data : undefined;
  for (const candidate of [
    receipt?.requestId,
    mutation?.requestId,
    result?.requestId,
    send?.requestId,
    errorData?.requestId,
    error?.requestId,
  ]) {
    if (typeof candidate === 'string' && candidate.trim()) return candidate.trim();
  }
  return undefined;
}

function classifyChatSendRefusal(parsed: unknown): OrcaTerminalSendRefusedError | undefined {
  if (!isRecord(parsed)) return undefined;
  const result = isRecord(parsed.result) ? parsed.result : undefined;
  const send = isRecord(result?.send) ? result.send : undefined;
  if (result?.accepted === false || result?.status === 'refused') {
    const reason =
      (typeof result.refusedReason === 'string' && result.refusedReason.trim()) ||
      (typeof result.reason === 'string' && result.reason.trim()) ||
      undefined;
    return new OrcaTerminalSendRefusedError(reason);
  }
  if (send?.accepted === false) {
    return new OrcaTerminalSendRefusedError(
      typeof send.refusedReason === 'string' ? send.refusedReason : undefined,
    );
  }
  if (parsed.ok === false && isRecord(parsed.error)) {
    const code = typeof parsed.error.code === 'string' && parsed.error.code.trim()
      ? parsed.error.code.trim()
      : undefined;
    const data = isRecord(parsed.error.data) ? parsed.error.data : undefined;
    if (data?.effectsApplied === false) {
      return new OrcaTerminalSendRefusedError(code);
    }
    if (data?.effectsApplied !== true && code && PRE_EFFECT_CHAT_SEND_CODES.has(code) && !extractChatSendRequestId(parsed)) {
      return new OrcaTerminalSendRefusedError(code);
    }
  }
  return undefined;
}

/**
 * Send one wakeup pointer line to an Orca native chat (`orca agent send`, never `--now`).
 * Retries at most once in-stack via `--retry-request <requestId>` when a transient failure returns
 * a replayable `requestId`; unknown outcomes propagate as normal errors to keep `deliveryInDoubt` fenced.
 */
export async function sendOrcaChatMessage(
  runner: CommandRunner,
  command: string,
  orcaSessionId: string,
  text: string,
  options: { cwd?: string; worktreeId?: string; signal?: AbortSignal } = {},
): Promise<{ requestId?: string; raw: unknown }> {
  const address = formatOrcaSessionAddress(orcaSessionId);
  const line = singleLine(text);
  const parsed = await runRetryableOrcaJsonCommand({
    runner, command, cwd: options.cwd, worktreeId: options.worktreeId, signal: options.signal,
    label: 'Orca agent send',
    buildArgs: retryId => ['agent', 'send', address, line, ...(retryId ? ['--retry-request', retryId] : []), '--json'],
    classifyError: payload => {
      const refusal = classifyChatSendRefusal(payload);
      if (refusal) return { refusal };
      const requestId = extractChatSendRequestId(payload);
      const code = isRecord(payload) && isRecord(payload.error) && typeof payload.error.code === 'string'
        ? payload.error.code : undefined;
      return { requestId, retryId: requestId && code !== 'retry_not_replayable' ? requestId : undefined };
    },
  });

  const result = isRecord(parsed.result) ? parsed.result : undefined;
  const send = isRecord(result?.send) ? result.send : undefined;
  const accepted =
    result?.status === 'accepted' ||
    result?.accepted === true ||
    send?.accepted === true;
  if (!accepted) {
    throw new Error('Orca agent send receipt did not verify message acceptance');
  }
  const requestId = extractChatSendRequestId(parsed);
  return { ...(requestId ? { requestId } : {}), raw: parsed };
}

/**
 * Event-driven readiness wait for an accepted `orca agent send` turn (`orca agent wait`).
 * Returns `done` only on exit 0 + `status === 'done'`, `timed_out` on exit 2 / `timed_out`,
 * and `settled` on any other terminal/error state so subscribers fall back to backoff probes.
 */
export async function waitOrcaChatTurn(
  runner: CommandRunner,
  command: string,
  requestId: string,
  cwd?: string,
  timeoutSeconds = 60,
  signal?: AbortSignal,
): Promise<{ status: 'done' | 'timed_out' | 'settled'; raw?: unknown }> {
  let waited: { stdout: string; stderr?: string; exitCode?: number };
  try {
    waited = await runner({
      command,
      args: ['agent', 'wait', requestId, '--timeout', String(timeoutSeconds), '--json'],
      cwd,
      signal,
    });
  } catch (error) {
    if (signal?.aborted) throw error;
    if (!isRecord(error) || typeof error.exitCode !== 'number' || typeof error.stdout !== 'string') {
      return { status: 'settled' };
    }
    waited = {
      stdout: error.stdout,
      stderr: typeof error.stderr === 'string' ? error.stderr : undefined,
      exitCode: error.exitCode,
    };
  }
  const parsed = tryParseJson(waited.stdout);
  const result = isRecord(parsed) && isRecord(parsed.result) ? parsed.result : undefined;
  const status = typeof result?.status === 'string' ? result.status : undefined;
  const successfulExit = waited.exitCode === undefined || waited.exitCode === 0;
  if (isRecord(parsed) && parsed.ok === true && status === 'done' && successfulExit) {
    return { status: 'done', raw: parsed };
  }
  if (status === 'timed_out' || waited.exitCode === 2) {
    return { status: 'timed_out', raw: parsed };
  }
  return { status: 'settled', raw: parsed };
}
