import { checkedCommand, singleLine } from '../subprocess/index.ts';
import type { CommandRunner } from '../subprocess/index.ts';
import type { MailboxCheckResult } from '../mailbox/store.ts';
import { normalizeOrcaSessionId } from './chat.ts';
import { normalizeOrcaWorktreeId, orcaMutationRunner, readOrcaBotChats, readOrcaBotList, readOrcaWorktreePs } from './inventories.ts';
import type { SupportedOrcaAgent } from './workspace.ts';

const MAX_BOT_CHAT_TITLE_LENGTH = 64;
const PERMANENT_CLOSE_REFUSAL_RE = /home chat|group|slack|teammate|not found|unknown/i;

export class OrcaBotNotFoundError extends Error {
  readonly botName: string;
  constructor(botName: string) { super(`Orca bot not found: ${botName}`); this.name = 'OrcaBotNotFoundError'; this.botName = botName; }
}

export class OrcaBotPausedError extends Error {
  readonly botName: string;
  constructor(botName: string) { super(`Orca bot ${botName} is paused`); this.name = 'OrcaBotPausedError'; this.botName = botName; }
}

export interface OrcaBotRecord { id: string; name: string; agent?: SupportedOrcaAgent; paused: boolean }
export interface OrcaBotChatRecord { id: string; title?: string; lastActivityAt?: number; home: boolean; homeOf?: string; self?: boolean; closed: boolean }
export interface ResolvedOrcaBot extends OrcaBotRecord { worktreeId: string; workspacePath: string; openChats: OrcaBotChatRecord[]; homeChatId?: string }
export interface OrcaBotChatCloseResult { chatId: string; title?: string; status: 'closed' | 'already-closed' | 'refused'; reason?: string }
export interface OrcaBotChatOpenResult { bot: string; chatId: string; sessionId: string; title?: string; focused?: boolean }

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function parseOrcaJsonOk(stdout: string, label: string): Record<string, unknown> {
  let parsed: unknown;
  try { parsed = JSON.parse(stdout); } catch (error) {
    throw new Error(`${label} returned malformed JSON`, { cause: error });
  }
  if (!isRecord(parsed) || parsed.ok !== true || !isRecord(parsed.result)) {
    const errMsg = isRecord(parsed) && isRecord(parsed.error) && typeof parsed.error.message === 'string' ? parsed.error.message : undefined;
    throw new Error(errMsg ? `${label} failed: ${errMsg}` : `${label} failed`);
  }
  return parsed.result;
}

function normalizeOptionalBotAgent(value: unknown): SupportedOrcaAgent | undefined {
  if (value === 'antigravity' || value === 'claude' || value === 'codex') return value;
  return value === 'claude-code' ? 'claude' : undefined;
}

async function runBotMutation(
  runner: CommandRunner, command: string, args: readonly string[], label: string,
  options?: { cwd?: string; worktreeId?: string; signal?: AbortSignal },
): Promise<Record<string, unknown>> {
  const { stdout } = await checkedCommand(orcaMutationRunner(runner, options?.cwd, options?.worktreeId), {
    command, args, cwd: options?.cwd, signal: options?.signal,
  });
  return parseOrcaJsonOk(stdout, label);
}

export function parseOrcaBotList(stdout: string): OrcaBotRecord[] {
  const result = parseOrcaJsonOk(stdout, 'Orca bot list');
  if (!Array.isArray(result.bots)) throw new Error('Orca bot list returned invalid bots array');
  return result.bots.map(entry => {
    if (!isRecord(entry) || typeof entry.id !== 'string' || !entry.id.trim() || typeof entry.name !== 'string' || !entry.name.trim()) {
      throw new Error('Orca bot list returned malformed bot entry');
    }
    const agent = normalizeOptionalBotAgent(entry.agent);
    return { id: entry.id.trim(), name: entry.name.trim(), ...(agent ? { agent } : {}), paused: entry.paused === true };
  });
}

export function parseOrcaBotChats(stdout: string, expectedBot?: string): OrcaBotChatRecord[] {
  const result = parseOrcaJsonOk(stdout, 'Orca bot chats');
  if (expectedBot && typeof result.bot === 'string' && result.bot !== expectedBot) {
    throw new Error(`Orca bot chats returned mismatched bot ${result.bot} (expected ${expectedBot})`);
  }
  if (!Array.isArray(result.chats)) throw new Error('Orca bot chats returned invalid chats array');
  return result.chats.map(entry => {
    if (!isRecord(entry)) throw new Error('Orca bot chats returned malformed chat entry');
    const id = normalizeOrcaSessionId(typeof entry.id === 'string' ? entry.id : undefined);
    if (!id) throw new Error('Orca bot chats returned invalid chat ID');
    return {
      id, home: entry.home === true, closed: entry.closed === true,
      ...(typeof entry.title === 'string' ? { title: entry.title } : {}),
      ...(typeof entry.lastActivityAt === 'number' && Number.isFinite(entry.lastActivityAt) ? { lastActivityAt: entry.lastActivityAt } : {}),
      ...(typeof entry.homeOf === 'string' ? { homeOf: entry.homeOf } : {}),
      ...(typeof entry.self === 'boolean' ? { self: entry.self } : {}),
    };
  });
}

export async function listAllOrcaBotChats(
  runner: CommandRunner, command: string, botName: string,
  options?: { cwd?: string; signal?: AbortSignal; advisory?: boolean },
): Promise<OrcaBotChatRecord[]> {
  return parseOrcaBotChats(await readOrcaBotChats(runner, command, botName, { ...options, all: true }), botName);
}

/** Authoritative read-only resolution of an Orca Bot via `bot list`, `worktree ps`, and `bot chats`. */
export async function resolveOrcaBot(
  runner: CommandRunner, command: string, botName: string,
  options?: { cwd?: string; signal?: AbortSignal; advisory?: boolean },
): Promise<ResolvedOrcaBot> {
  const target = botName.trim();
  if (!target) throw new OrcaBotNotFoundError(botName);
  const chatsPromise = readOrcaBotChats(runner, command, target, options).then(
    stdout => ({ ok: true as const, stdout }),
    error => ({ ok: false as const, error }),
  );
  const [botListStdout, worktreePsStdout, chatsOutcome] = await Promise.all([
    readOrcaBotList(runner, command, options?.cwd, options?.signal, options?.advisory),
    readOrcaWorktreePs(runner, command, options?.cwd, options?.signal, options?.advisory),
    chatsPromise,
  ]);
  const bot = parseOrcaBotList(botListStdout).find(entry => entry.name === target);
  if (!bot) throw new OrcaBotNotFoundError(target);

  const psResult = parseOrcaJsonOk(worktreePsStdout, 'Orca worktree ps');
  if (psResult.truncated === true || !Array.isArray(psResult.worktrees)) {
    throw new Error(`Incomplete Orca workspace inventory while resolving bot ${target}`);
  }
  const matches = psResult.worktrees.filter(
    (row): row is Record<string, unknown> => isRecord(row) && row.bot === target && row.botHome === true,
  );
  if (matches.length !== 1) {
    throw new Error(matches.length === 0 ? `Orca bot ${target} has no home worktree in worktree ps` : `Ambiguous Orca home worktree for bot ${target}`);
  }
  const worktreeId = normalizeOrcaWorktreeId(typeof matches[0].worktreeId === 'string' ? matches[0].worktreeId : undefined);
  const workspacePath = typeof matches[0].path === 'string' ? matches[0].path.trim() : '';
  if (!worktreeId || !workspacePath) throw new Error(`Orca bot ${target} home worktree is missing worktreeId or path`);

  if (!chatsOutcome.ok) throw chatsOutcome.error;
  const openChats = parseOrcaBotChats(chatsOutcome.stdout, target);
  const homeChats = openChats.filter(c => c.home && !c.closed && (c.homeOf === undefined || c.homeOf === 'owner'));
  if (homeChats.length > 1) throw new Error(`Ambiguous open owner Home Chats for Orca bot ${target}`);
  return { ...bot, worktreeId, workspacePath, openChats, ...(homeChats[0] ? { homeChatId: homeChats[0].id } : {}) };
}

export async function closeOrcaBotChat(
  runner: CommandRunner, command: string, botName: string, chatId: string,
  options?: { cwd?: string; worktreeId?: string; signal?: AbortSignal },
): Promise<OrcaBotChatCloseResult> {
  const canonicalId = normalizeOrcaSessionId(chatId);
  if (!canonicalId) throw new Error(`Invalid Orca bot chat ID: ${chatId}`);
  const result = await runBotMutation(runner, command, ['bot', 'chats', 'close', canonicalId, '--bot', botName, '--json'], 'Orca bot chats close', options);
  if (!Array.isArray(result.chats)) throw new Error('Orca bot chats close returned invalid chats array');
  const entry = result.chats.find(
    (item): item is Record<string, unknown> => isRecord(item) && normalizeOrcaSessionId(typeof item.chatId === 'string' ? item.chatId : undefined) === canonicalId,
  );
  if (!entry || (entry.status !== 'closed' && entry.status !== 'already-closed' && entry.status !== 'refused')) {
    throw new Error(`Orca bot chats close returned invalid result for ${canonicalId}`);
  }
  return {
    chatId: canonicalId, status: entry.status,
    ...(typeof entry.title === 'string' ? { title: entry.title } : {}),
    ...(typeof entry.reason === 'string' && entry.reason.trim() ? { reason: entry.reason.trim() } : {}),
  };
}

export async function openOrcaBotChat(
  runner: CommandRunner, command: string, botName: string, chatId: string,
  options?: { cwd?: string; worktreeId?: string; signal?: AbortSignal },
): Promise<OrcaBotChatOpenResult> {
  const canonicalId = normalizeOrcaSessionId(chatId);
  if (!canonicalId) throw new Error(`Invalid Orca bot chat ID: ${chatId}`);
  const result = await runBotMutation(runner, command, ['bot', 'chats', 'open', canonicalId, '--bot', botName, '--json'], 'Orca bot chats open', options);
  const returnedChatId = normalizeOrcaSessionId(typeof result.chatId === 'string' ? result.chatId : undefined);
  const sessionId = normalizeOrcaSessionId(typeof result.sessionId === 'string' ? result.sessionId : undefined) ?? returnedChatId;
  if (!sessionId || (returnedChatId && returnedChatId !== canonicalId)) {
    throw new Error(`Orca bot chats open returned mismatched chat ID for ${canonicalId}`);
  }
  return {
    bot: typeof result.bot === 'string' ? result.bot : botName, chatId: canonicalId, sessionId,
    ...(typeof result.title === 'string' ? { title: result.title } : {}),
    ...(typeof result.focused === 'boolean' ? { focused: result.focused } : {}),
  };
}

export async function renameOrcaChat(
  runner: CommandRunner, command: string, sessionId: string, name: string,
  options?: { cwd?: string; worktreeId?: string; signal?: AbortSignal },
): Promise<{ name: string; applied: boolean }> {
  const canonicalId = normalizeOrcaSessionId(sessionId);
  if (!canonicalId) throw new Error(`Invalid Orca chat session ID: ${sessionId}`);
  const cleanName = singleLine(name);
  if (!cleanName) throw new Error('Orca chat name must be non-empty');
  const result = await runBotMutation(runner, command, ['chat', 'rename', '--session', canonicalId, '--name', cleanName, '--json'], 'Orca chat rename', options);
  return { name: typeof result.name === 'string' ? result.name : cleanName, applied: result.applied === true };
}

export function buildOrcaBotChatTitle(mailboxId: string, preview?: Pick<MailboxCheckResult, 'items'>): string {
  const subject = preview?.items?.find(item => typeof item.envelope?.subject === 'string' && item.envelope.subject.trim())?.envelope.subject;
  const clean = singleLine(subject || `Dealer: ${mailboxId}`);
  return clean.length <= MAX_BOT_CHAT_TITLE_LENGTH ? clean : `${clean.slice(0, MAX_BOT_CHAT_TITLE_LENGTH - 3).trimEnd()}...`;
}

export function isPermanentBotChatCloseRefusal(reason?: string): boolean {
  return Boolean(reason && PERMANENT_CLOSE_REFUSAL_RE.test(reason));
}
