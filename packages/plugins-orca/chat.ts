import { CommandNotStartedError, singleLine } from '../subprocess/index.ts';
import type { CommandRequest, CommandRunner } from '../subprocess/index.ts';
import {
  buildOrcaWorktreeSelector,
  normalizeOrcaWorktreeId,
  orcaMutationRunner,
  parseOrcaSelectorAmbiguousError,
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
  const mutationRunner = orcaMutationRunner(runner, cwd, options.worktreeId);

  const runOnce = async (retryOperationId?: string): Promise<
    | { ok: true; parsed: Record<string, unknown> }
    | { ok: false; operationId?: string; preEffectRefusal: boolean; detail: string; cause?: unknown }
  > => {
    const args = [
      'agent',
      'launch',
      '--agent',
      agent,
      '--worktree',
      selector,
      '--surface',
      'chat',
      ...(retryOperationId ? ['--retry-launch', retryOperationId] : []),
      '--json',
    ];
    let launched: Awaited<ReturnType<CommandRunner>>;
    try {
      launched = await mutationRunner({ command, args, cwd, signal });
    } catch (error) {
      if (error instanceof CommandNotStartedError || error instanceof OrcaTerminalLaunchRejectedError) {
        throw error;
      }
      const ambiguous = parseOrcaSelectorAmbiguousError(error, selector);
      if (ambiguous) throw ambiguous;
      const stdout = extractCommandStdoutFromError(error);
      const parsed = tryParseJson(stdout);
      if (isRecord(parsed) && parsed.ok === false) {
        const operationId = extractLaunchOperationId(parsed);
        const detail = error instanceof Error ? error.message : String(error);
        return { ok: false, operationId, preEffectRefusal: !operationId, detail, cause: error };
      }
      throw error;
    }
    const ambiguousOutput = parseOrcaSelectorAmbiguousError(launched.stdout, selector);
    if (ambiguousOutput) throw ambiguousOutput;
    const parsed = tryParseJson(launched.stdout);
    if (isRecord(parsed) && parsed.ok === false) {
      const operationId = extractLaunchOperationId(parsed);
      const detail = (launched.stderr || launched.stdout).trim();
      return { ok: false, operationId, preEffectRefusal: !operationId, detail };
    }
    if (launched.exitCode !== undefined && launched.exitCode !== 0) {
      throw new Error(`${command} exited ${launched.exitCode}: ${(launched.stderr || launched.stdout).trim()}`);
    }
    if (!isRecord(parsed) || parsed.ok !== true) {
      throw new Error('Orca agent launch returned invalid JSON');
    }
    return { ok: true, parsed };
  };

  let attempt = await runOnce();
  if (!attempt.ok) {
    if (attempt.preEffectRefusal) {
      throw new OrcaTerminalLaunchRejectedError(
        `${command} rejected agent chat launch: ${attempt.detail}`,
        attempt.cause !== undefined ? { cause: attempt.cause } : undefined,
      );
    }
    const opId = attempt.operationId!;
    try {
      attempt = await runOnce(opId);
    } catch (retryError) {
      throw new Error(
        `${command} agent chat launch retry failed (operationId=${opId}): ${retryError instanceof Error ? retryError.message : String(retryError)}`,
        { cause: retryError },
      );
    }
    if (!attempt.ok) {
      throw new Error(
        `${command} agent chat launch outcome is uncertain (operationId=${attempt.operationId ?? opId}): ${attempt.detail}`,
        attempt.cause !== undefined ? { cause: attempt.cause } : undefined,
      );
    }
  }

  const parsed = attempt.parsed;
  const result = isRecord(parsed.result) ? parsed.result : undefined;
  const outcome = isRecord(result?.outcome) ? result.outcome : undefined;
  if (outcome?.kind !== 'structured') {
    throw new Error(`Orca agent launch did not start a structured chat (kind=${String(outcome?.kind ?? 'missing')})`);
  }
  const orcaSessionId =
    normalizeOrcaSessionId(typeof outcome.sessionId === 'string' ? outcome.sessionId : undefined) ??
    normalizeOrcaSessionId(typeof outcome.handle === 'string' ? outcome.handle : undefined) ??
    normalizeOrcaSessionId(typeof outcome.tabId === 'string' ? outcome.tabId : undefined);
  if (!orcaSessionId) {
    throw new Error('Orca agent launch returned no structured chat session ID');
  }
  const paneKey =
    (typeof outcome.paneKey === 'string' && outcome.paneKey.trim()) ||
    (typeof result?.paneKey === 'string' && result.paneKey.trim()) ||
    undefined;
  return { orcaSessionId, ...(paneKey ? { paneKey } : {}), raw: parsed };
}

/**
 * Probe a single Orca chat session by ID.
 * `allowEmptyFreshLaunch` may be set ONLY immediately after `launchNativeOrcaAgentChat`, because
 * Orca v1.4.313 reports `places: []` for a brand-new empty chat until the first `agent send`.
 */
export async function probeOrcaChatIdle(
  runner: CommandRunner,
  command: string,
  orcaSessionId: string,
  cwd?: string,
  signal?: AbortSignal,
  options?: { throwOnProbeError?: boolean; allowEmptyFreshLaunch?: boolean },
): Promise<OrcaChatIdleResult> {
  const canonicalId = normalizeOrcaSessionId(orcaSessionId);
  if (!canonicalId) {
    return { idle: false, reason: `Invalid Orca chat session ID: ${orcaSessionId}` };
  }
  try {
    const shown = await readOrcaAgentShow(runner, command, canonicalId, cwd, signal);
    if (!shown) {
      return { idle: false, reason: `Orca chat session ${canonicalId} is not open` };
    }
    if (shown.kind && shown.kind !== 'chat') {
      return { idle: false, reason: `Orca session ${canonicalId} is not a chat (kind=${shown.kind})` };
    }
    const chatPlaces = shown.places.filter(place => !place.kind || place.kind === 'chat');
    if (chatPlaces.length === 0) {
      if (options?.allowEmptyFreshLaunch === true && shown.places.length === 0) {
        return { idle: true };
      }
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
    return {
      idle: false,
      reason: `Chat idle probe failed: ${String(error)}`,
    };
  }
}

export interface OrcaChatWorkspaceIdleOptions {
  advisory?: boolean;
  throwOnProbeError?: boolean;
  worktreeId?: string;
  /** `null` opens a fresh chat tab; string targets a specific chat; `undefined` permits fixed reuse. */
  targetSessionId?: string | null;
  targetPaneKey?: string;
  /** True when the user explicitly pinned `sessionId` or mailbox is `chat:<id>`; absence fails closed. */
  pinnedConfiguredSession?: boolean;
  /** Delivery must still be addressing the exact, live target chat session it selected. */
  requireTarget?: boolean;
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

function matchesChatActivityRow(
  row: OrcaAgentActivityRow,
  sessionId?: string,
  paneKey?: string,
): boolean {
  if (paneKey && row.paneKey === paneKey) return true;
  if (!sessionId) return false;
  if (typeof row.address === 'string' && normalizeOrcaSessionId(row.address) === sessionId) return true;
  if (typeof row.paneKey === 'string' && extractOrcaSessionIdFromPaneKey(row.paneKey) === sessionId) return true;
  return false;
}

/** Single authoritative quiescence predicate combining structured chat state and worktree activity. */
function classifyWorkspaceChatQuiescence(
  chat: OrcaChatAgentRow,
  agents: readonly OrcaAgentActivityRow[],
  fallbackPaneKey?: string,
): OrcaIdleResult {
  const stateVerdict = classifyOrcaChatState(chat.orcaSessionId, chat.state);
  if (!stateVerdict.idle) return stateVerdict;
  const busyMatching = agents
    .filter(row => matchesChatActivityRow(row, chat.orcaSessionId, fallbackPaneKey ?? chat.paneKey))
    .map(row => classifyOrcaAgentActivity(row))
    .find(activity => activity.busy);
  if (busyMatching && busyMatching.busy) {
    return { idle: false, reason: busyMatching.reason };
  }
  return { idle: true };
}

type ReusableWorkspaceChatSelection =
  | { kind: 'none' }
  | { kind: 'selected'; chat: OrcaChatAgentRow }
  | { kind: 'busy'; chat: OrcaChatAgentRow; reason: string };

/**
 * Single executable owner for selecting an unclaimed reusable chat session in a workspace.
 * Both readiness (`checkOrcaChatWorkspaceIdle`) and delivery (`planOrcaWorkspaceChat`) consume
 * this exact predicate so they can never diverge on `programStatus` or candidate ordering.
 */
function selectReusableWorkspaceChat(
  chats: readonly OrcaChatAgentRow[],
  agents: readonly OrcaAgentActivityRow[],
  options?: { agent?: SupportedOrcaAgent; excludedSessionIds?: ReadonlySet<string> },
): ReusableWorkspaceChatSelection {
  const eligible = chats.filter(
    chat =>
      !options?.excludedSessionIds?.has(chat.orcaSessionId) &&
      (!options?.agent || !chat.agent || matchesOrcaAgentIdentity(chat.agent, options.agent)),
  );
  if (eligible.length === 0) return { kind: 'none' };
  const evaluated = eligible.map(chat => ({
    chat,
    verdict: classifyWorkspaceChatQuiescence(chat, agents),
  }));
  const quiescent = evaluated
    .filter(entry => entry.verdict.idle)
    .sort((a, b) => (b.chat.updatedAt ?? 0) - (a.chat.updatedAt ?? 0));
  if (quiescent.length > 0) {
    return { kind: 'selected', chat: quiescent[0].chat };
  }
  const first = evaluated[0];
  return {
    kind: 'busy',
    chat: first.chat,
    reason: first.verdict.reason ?? `Chat session ${first.chat.orcaSessionId} is busy`,
  };
}

/**
 * Authoritative workspace-level idle probe for Orca native chat bindings.
 * Reuses `workspace.ts` worktree snapshot, same-path sibling, and descendant quiescence helpers.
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
    runner,
    command,
    cwd,
    signal,
    advisory: options?.advisory,
    throwOnProbeError: options?.throwOnProbeError,
    rows,
    rowsById,
    root,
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
    for (const id of root.childWorktreeIds) {
      const child = rowsById.get(id);
      if (!child) return notIdle(`Child worktree ${id} missing from workspace inventory`);
      const descendant = await quiescence.checkDescendantQuiescent(child);
      if (!descendant.idle) return descendant;
    }
    return { idle: true };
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
  const focusedChat = focusedSessionId
    ? chats.find(chat => chat.orcaSessionId === focusedSessionId)
    : undefined;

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

  const collectSiblingPaneKeys = (excludePaneKeys: ReadonlySet<string>, excludeSessionId?: string): Set<string> => {
    const siblingPanes = new Set<string>();
    for (const chat of chats) {
      if (chat.orcaSessionId === excludeSessionId) continue;
      if (chat.paneKey && !excludePaneKeys.has(chat.paneKey)) siblingPanes.add(chat.paneKey);
    }
    for (const row of agents) {
      if (row.paneKey && !excludePaneKeys.has(row.paneKey) && !matchesChatActivityRow(row, excludeSessionId)) {
        siblingPanes.add(row.paneKey);
      }
    }
    return siblingPanes;
  };

  if (opensTab) {
    if (verifyAbsentForRecovery) {
      if (focusedChat) {
        return notIdle(`Bound chat session ${focusedChat.orcaSessionId} is still open`);
      }
      const busyMatching = agents
        .filter(row => matchesChatActivityRow(row, retiringSessionId, retiringPaneKey))
        .map(row => classifyOrcaAgentActivity(row))
        .find(activity => activity.busy);
      if (busyMatching && busyMatching.busy) {
        return notIdle(busyMatching.reason);
      }
    } else if (retiringSessionId) {
      if (focusedChat) {
        const stateVerdict = classifyOrcaChatState(focusedChat.orcaSessionId, focusedChat.state);
        if (!stateVerdict.idle) return stateVerdict;
      }
      const busyRetiring = agents
        .filter(row => matchesChatActivityRow(row, retiringSessionId, retiringPaneKey))
        .map(row => classifyOrcaAgentActivity(row))
        .find(activity => activity.busy);
      if (busyRetiring && busyRetiring.busy) {
        return notIdle(busyRetiring.reason);
      }
    }
    const childrenIdle = await quiescence.checkRootChildrenQuiescent({
      slotScoped: Boolean(retiringSessionId || retiringPaneKey),
      targetPaneKeys,
      knownSiblingPaneKeys: collectSiblingPaneKeys(targetPaneKeys, retiringSessionId),
      excludedHandles: options?.excludedHandles,
      rootTerminalCount: root.liveTerminalCount ?? 0,
    });
    if (!childrenIdle.idle) return childrenIdle;
    return { idle: true };
  }

  if (targetSessionId) {
    if (options?.excludedSessionIds?.has(targetSessionId)) {
      return notIdle(`Chat session ${targetSessionId} is claimed by another mailbox`);
    }
    if (!focusedChat) {
      if (options?.pinnedConfiguredSession || options?.requireTarget) {
        return notIdle(
          options?.pinnedConfiguredSession
            ? `Pinned Orca chat session ${targetSessionId} is not open`
            : `Orca chat session ${targetSessionId} is not open`,
        );
      }
      // Unpinned `fixed` binding whose prior chat closed: confirm the closed chat has no busy
      // activity or active child worktrees, then fall through to the unbound reuse check.
      const busyClosed = agents
        .filter(row => matchesChatActivityRow(row, targetSessionId, targetPaneKey))
        .map(row => classifyOrcaAgentActivity(row))
        .find(activity => activity.busy);
      if (busyClosed && busyClosed.busy) {
        return notIdle(busyClosed.reason);
      }
      const closedChildrenIdle = await quiescence.checkRootChildrenQuiescent({
        slotScoped: true,
        targetPaneKeys,
        knownSiblingPaneKeys: collectSiblingPaneKeys(targetPaneKeys, targetSessionId),
        excludedHandles: options?.excludedHandles,
        rootTerminalCount: root.liveTerminalCount ?? 0,
      });
      if (!closedChildrenIdle.idle) return closedChildrenIdle;
    } else {
      const chatVerdict = classifyWorkspaceChatQuiescence(focusedChat, agents, targetPaneKey);
      if (!chatVerdict.idle) return chatVerdict;
      const childrenIdle = await quiescence.checkRootChildrenQuiescent({
        slotScoped: true,
        targetPaneKeys,
        knownSiblingPaneKeys: collectSiblingPaneKeys(targetPaneKeys, targetSessionId),
        excludedHandles: options?.excludedHandles,
        rootTerminalCount: root.liveTerminalCount ?? 0,
      });
      if (!childrenIdle.idle) return childrenIdle;
      return {
        idle: true,
        orcaSessionId: focusedChat.orcaSessionId,
        ...(focusedChat.paneKey ? { paneKey: focusedChat.paneKey } : {}),
      };
    }
  }

  // Unbound `fixed` mode: reuse an unclaimed quiescent chat for the configured agent, or spawn if none exists.
  const selection = selectReusableWorkspaceChat(chats, agents, {
    agent: options?.agent,
    excludedSessionIds: options?.excludedSessionIds,
  });
  if (selection.kind === 'none') {
    return { idle: true };
  }
  if (selection.kind === 'busy') {
    return notIdle(selection.reason);
  }
  const chosen = selection.chat;
  const chosenPaneKeys = new Set<string>(chosen.paneKey ? [chosen.paneKey] : []);
  const childrenIdle = await quiescence.checkRootChildrenQuiescent({
    slotScoped: chosenPaneKeys.size > 0,
    targetPaneKeys: chosenPaneKeys,
    knownSiblingPaneKeys: collectSiblingPaneKeys(chosenPaneKeys, chosen.orcaSessionId),
    excludedHandles: options?.excludedHandles,
    rootTerminalCount: root.liveTerminalCount ?? 0,
  });
  if (!childrenIdle.idle) return childrenIdle;
  return {
    idle: true,
    orcaSessionId: chosen.orcaSessionId,
    ...(chosen.paneKey ? { paneKey: chosen.paneKey } : {}),
  };
}

export type OrcaWorkspaceChatPlan =
  | { kind: 'existing'; orcaSessionId: string; paneKey?: string }
  | { kind: 'busy'; orcaSessionId: string; reason: string }
  | { kind: 'absent-pinned'; orcaSessionId: string; reason: string }
  | { kind: 'create' };

/** Read-only chat session selection: callers must fence any `create` launch before invoking Orca. */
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
  const snapshot = await readOrcaWorkspaceSnapshot(runner, command, cwd, signal, {
    worktreeId: options?.worktreeId,
    throwOnProbeError: true,
  });
  if (!snapshot.ok) {
    throw new Error(snapshot.idle.reason ?? 'Workspace not found');
  }
  const agents = snapshot.root.agents;
  if (!Array.isArray(agents)) {
    throw new Error('Incomplete Orca agent inventory');
  }
  const chats = await listOrcaWorkspaceChats(
    runner,
    command,
    snapshot.root.path,
    cwd,
    signal,
    false,
    snapshot.root.worktreeId,
  );
  const eligible = chats.filter(chat => !options?.excludedSessionIds?.has(chat.orcaSessionId));
  const configuredSessionId = normalizeOrcaSessionId(options?.configuredSessionId);
  if (configuredSessionId) {
    const pinned = eligible.find(chat => chat.orcaSessionId === configuredSessionId);
    if (!pinned) {
      return {
        kind: 'absent-pinned',
        orcaSessionId: configuredSessionId,
        reason: `Pinned Orca chat session ${configuredSessionId} is not open`,
      };
    }
    const verdict = classifyWorkspaceChatQuiescence(pinned, agents);
    if (!verdict.idle) {
      return {
        kind: 'busy',
        orcaSessionId: pinned.orcaSessionId,
        reason: verdict.reason ?? `Chat session ${pinned.orcaSessionId} is busy`,
      };
    }
    return {
      kind: 'existing',
      orcaSessionId: pinned.orcaSessionId,
      ...(pinned.paneKey ? { paneKey: pinned.paneKey } : {}),
    };
  }

  const preferredSessionId = normalizeOrcaSessionId(options?.preferredSessionId);
  if (preferredSessionId) {
    const bound = eligible.find(chat => chat.orcaSessionId === preferredSessionId);
    if (bound) {
      const verdict = classifyWorkspaceChatQuiescence(bound, agents);
      if (!verdict.idle) {
        return {
          kind: 'busy',
          orcaSessionId: bound.orcaSessionId,
          reason: verdict.reason ?? `Chat session ${bound.orcaSessionId} is busy`,
        };
      }
      return {
        kind: 'existing',
        orcaSessionId: bound.orcaSessionId,
        ...(bound.paneKey ? { paneKey: bound.paneKey } : {}),
      };
    }
    if (options?.dedicatedTab) {
      return { kind: 'create' };
    }
  }

  if (options?.dedicatedTab) {
    return { kind: 'create' };
  }

  const selection = selectReusableWorkspaceChat(chats, agents, {
    agent: options?.agent,
    excludedSessionIds: options?.excludedSessionIds,
  });
  if (selection.kind === 'selected') {
    return {
      kind: 'existing',
      orcaSessionId: selection.chat.orcaSessionId,
      ...(selection.chat.paneKey ? { paneKey: selection.chat.paneKey } : {}),
    };
  }
  if (selection.kind === 'busy') {
    return {
      kind: 'busy',
      orcaSessionId: selection.chat.orcaSessionId,
      reason: selection.reason,
    };
  }
  return { kind: 'create' };
}

const PRE_EFFECT_CHAT_SEND_CODES = new Set([
  'agent_unknown',
  'agent_terminal_unsupported',
  'agent_busy',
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
  const mutationRunner = orcaMutationRunner(runner, options.cwd, options.worktreeId);

  const sendOnce = async (retryRequestId?: string): Promise<
    | { ok: true; parsed: Record<string, unknown> }
    | { ok: false; retryableRequestId?: string; requestId?: string; refusal?: OrcaTerminalSendRefusedError; detail: string; cause?: unknown }
  > => {
    const request: CommandRequest = {
      command,
      args: [
        'agent',
        'send',
        address,
        line,
        ...(retryRequestId ? ['--retry-request', retryRequestId] : []),
        '--json',
      ],
      cwd: options.cwd,
      signal: options.signal,
    };
    let output: Awaited<ReturnType<CommandRunner>>;
    try {
      output = await mutationRunner(request);
    } catch (error) {
      if (error instanceof CommandNotStartedError || error instanceof OrcaTerminalSendRefusedError) {
        throw error;
      }
      const parsed = tryParseJson(extractCommandStdoutFromError(error));
      const refusal = classifyChatSendRefusal(parsed);
      if (refusal) {
        return { ok: false, refusal, detail: refusal.message, cause: error };
      }
      const requestId = extractChatSendRequestId(parsed);
      const code = isRecord(parsed) && isRecord(parsed.error) && typeof parsed.error.code === 'string'
        ? parsed.error.code
        : undefined;
      const retryableRequestId =
        requestId && code !== 'retry_not_replayable' ? requestId : undefined;
      return {
        ok: false,
        requestId,
        retryableRequestId,
        detail: error instanceof Error ? error.message : String(error),
        cause: error,
      };
    }
    const parsed = tryParseJson(output.stdout);
    const refusal = classifyChatSendRefusal(parsed);
    if (refusal) {
      return { ok: false, refusal, detail: refusal.message };
    }
    if (isRecord(parsed) && parsed.ok === false) {
      const requestId = extractChatSendRequestId(parsed);
      const code = isRecord(parsed.error) && typeof parsed.error.code === 'string'
        ? parsed.error.code
        : undefined;
      return {
        ok: false,
        requestId,
        retryableRequestId: requestId && code !== 'retry_not_replayable' ? requestId : undefined,
        detail: (output.stderr || output.stdout).trim(),
      };
    }
    if (output.exitCode !== undefined && output.exitCode !== 0) {
      throw new Error(`${command} exited ${output.exitCode}: ${(output.stderr || output.stdout).trim()}`);
    }
    if (!isRecord(parsed) || parsed.ok !== true) {
      throw new Error('Orca agent send returned invalid JSON');
    }
    return { ok: true, parsed };
  };

  let attempt = await sendOnce();
  if (!attempt.ok) {
    if (attempt.refusal) throw attempt.refusal;
    if (attempt.retryableRequestId) {
      const firstRequestId = attempt.retryableRequestId;
      let retry: Awaited<ReturnType<typeof sendOnce>>;
      try {
        retry = await sendOnce(firstRequestId);
      } catch (retryError) {
        throw new Error(
          `Orca agent send retry failed (requestId=${firstRequestId}): ${retryError instanceof Error ? retryError.message : String(retryError)}`,
          { cause: retryError },
        );
      }
      if (!retry.ok) {
        // Attempt 1 had uncertain effects; never downgrade a failed retry into a pre-effect refusal.
        throw new Error(
          `Orca agent send outcome is uncertain (requestId=${retry.requestId ?? firstRequestId}): ${retry.detail}`,
          retry.cause !== undefined ? { cause: retry.cause } : undefined,
        );
      }
      attempt = retry;
    } else {
      throw new Error(
        attempt.requestId
          ? `Orca agent send failed (requestId=${attempt.requestId}): ${attempt.detail}`
          : `Orca agent send failed: ${attempt.detail}`,
        attempt.cause !== undefined ? { cause: attempt.cause } : undefined,
      );
    }
  }

  const parsed = attempt.parsed;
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
