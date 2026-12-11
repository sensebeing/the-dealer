import { chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { createConnection, createServer } from 'node:net';
import type { Server, Socket } from 'node:net';
import { homedir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { writeFileAtomically } from '../fs-atomic/index.ts';
import { CommandNotStartedError, runCommand } from '../subprocess/index.ts';
import type { CommandRunner } from '../subprocess/index.ts';
import type { ActiveConversationMode } from './hosts.ts';

export const ANTIGRAVITY_SIDECAR_ID = 'the-dealer-antigravity-app';
export const DEFAULT_ANTIGRAVITY_BRIDGE_TIMEOUT_MS = 30_000;
export const MAX_ANTIGRAVITY_BRIDGE_FRAME_BYTES = 256 * 1024;

const DEFAULT_AGENTAPI_MAX_BUFFER_BYTES = 4 * 1024 * 1024;
const PROBE_EXISTING_SOCKET_TIMEOUT_MS = 1_000;
const RETRYABLE_CONNECT_ERROR_CODES = new Set([
  'invalid_argument',
  'unauthenticated',
  'permission_denied',
  'not_found',
  'resource_exhausted',
  'failed_precondition',
  'unavailable',
]);
const RETRYABLE_CREATE_HTTP_STATUSES = new Set([400, 401, 403, 404, 409, 422, 429, 503]);

export interface AntigravityAppSidecarInstallResult {
  readonly sidecarId: string;
  readonly manifestPath: string;
  readonly configPath: string;
  readonly socketPath: string;
  readonly enabled: true;
  readonly bridgeSocketPresent: boolean;
  readonly matchedProjectId: string | null;
}

export interface AntigravityAppSidecarProbeResult {
  readonly appInstalled: boolean;
  readonly sidecarInstalled: boolean;
  readonly sidecarEnabled: boolean;
  readonly bridgeSocketPresent: boolean;
  readonly matchedProjectId: string | null;
}

export interface AntigravityAppBridgeProbeResponse {
  readonly ok: true;
  readonly pid: number;
  readonly lsVersion?: string;
  readonly defaultProjectId?: string;
}

export interface AntigravityAppBridgeTurnRequest {
  readonly op: 'turn';
  readonly mode: ActiveConversationMode;
  readonly sessionId?: string;
  readonly allowNotFoundFallback?: boolean;
  readonly workspacePath?: string;
  readonly title?: string;
  readonly model?: string;
  readonly prompt: string;
}

export type AntigravityAppBridgeTurnSuccess = {
  readonly ok: true;
  readonly action: 'created' | 'sent' | 'rotated';
  readonly conversationId: string;
  readonly rotatedFromId?: string;
  readonly projectId?: string;
};

export type AntigravityAppBridgeErrorResponse = {
  readonly ok: false;
  readonly retryable: boolean;
  readonly code?: string;
  readonly error: string;
};

export type AntigravityAppBridgeTurnResponse =
  | AntigravityAppBridgeTurnSuccess
  | AntigravityAppBridgeErrorResponse;

export interface AntigravityAppBridgeServerOptions {
  socketPath?: string;
  geminiDir?: string;
  env?: NodeJS.ProcessEnv;
  lsAddress?: string;
  csrfToken?: string;
  lsVersion?: string;
  defaultProjectId?: string;
  agentApiExe?: string;
  timeoutMs?: number;
  fetchImpl?: typeof globalThis.fetch;
  commandRunner?: CommandRunner;
}

export interface AntigravityAppBridgeServerHandle {
  readonly socketPath: string;
  close(): Promise<void>;
}

export interface AntigravityAppTurnOptions {
  mode: ActiveConversationMode;
  sessionId?: string;
  allowNotFoundFallback?: boolean | (() => boolean);
  workspacePath?: string;
  title?: string;
  model?: string;
  promptText: string;
  socketPath?: string;
  geminiDir?: string;
  env?: NodeJS.ProcessEnv;
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface AntigravityAppTurnResult {
  readonly action: 'created' | 'sent' | 'rotated';
  readonly conversationId: string;
  readonly rotatedFromId?: string;
  readonly projectId?: string;
  readonly stdout: string;
  readonly stderr: string;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function normalizeRealPath(targetPath: string): string {
  const absolute = resolve(targetPath);
  try {
    return realpathSync(absolute);
  } catch {
    return absolute;
  }
}

export function resolveGeminiDir(options: { geminiDir?: string; env?: NodeJS.ProcessEnv } = {}): string {
  const env = options.env ?? process.env;
  return resolve(options.geminiDir ?? env.DEALER_GEMINI_DIR ?? join(env.HOME ?? homedir(), '.gemini'));
}

export function resolveAntigravityBridgeSocketPath(
  options: {
    socketPath?: string;
    geminiDir?: string;
    env?: NodeJS.ProcessEnv;
    forSidecar?: boolean;
  } = {},
): string {
  const env = options.env ?? process.env;
  if (options.socketPath?.trim()) {
    return resolve(options.socketPath.trim());
  }
  if (env.DEALER_ANTIGRAVITY_BRIDGE_SOCKET?.trim()) {
    return resolve(env.DEALER_ANTIGRAVITY_BRIDGE_SOCKET.trim());
  }
  if (options.forSidecar && env.ANTIGRAVITY_EXECUTABLE_DATA_DIR?.trim()) {
    return resolve(join(env.ANTIGRAVITY_EXECUTABLE_DATA_DIR.trim(), 'bridge.sock'));
  }
  const geminiDir = resolveGeminiDir({ geminiDir: options.geminiDir, env });
  return join(geminiDir, 'antigravity', 'sidecar_data', ANTIGRAVITY_SIDECAR_ID, 'data', 'bridge.sock');
}

export function defaultAntigravityBridgeScriptPath(): string {
  return fileURLToPath(new URL('../../bin/antigravity-app-bridge.js', import.meta.url));
}

/**
 * Resolve an Antigravity App `projectId` by matching `<geminiDir>/config/projects/*.json`
 * against `workspacePath` (normalized via realpath). Virtual sidecar-only projects are ignored;
 * unmatched workspaces return `undefined` so callers never fall back to a restricted sidecar project.
 */
export function resolveAntigravityProjectId(
  workspacePath: string | undefined,
  options: { geminiDir?: string; env?: NodeJS.ProcessEnv } = {},
): string | undefined {
  if (!workspacePath?.trim()) return undefined;
  const geminiDir = resolveGeminiDir(options);
  const projectsDir = join(geminiDir, 'config', 'projects');
  if (!existsSync(projectsDir)) return undefined;
  let entries: string[];
  try {
    entries = readdirSync(projectsDir).filter(name => name.endsWith('.json')).sort();
  } catch {
    return undefined;
  }
  const targetRealPath = normalizeRealPath(workspacePath);
  for (const name of entries) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(readFileSync(join(projectsDir, name), 'utf8'));
    } catch {
      continue;
    }
    if (!isRecord(parsed)) continue;
    if (Object.hasOwn(parsed, 'sidecar') && parsed.sidecar !== undefined && parsed.sidecar !== null && parsed.sidecar !== false) {
      continue;
    }
    const id = typeof parsed.id === 'string' && parsed.id.trim().length > 0 ? parsed.id.trim() : undefined;
    if (!id) continue;
    const projectResources = isRecord(parsed.projectResources) ? parsed.projectResources : undefined;
    const resources = Array.isArray(projectResources?.resources) ? projectResources.resources : [];
    for (const resource of resources) {
      if (!isRecord(resource) || typeof resource.folderUri !== 'string') continue;
      if (!resource.folderUri.startsWith('file://')) continue;
      let folderPath: string;
      try {
        folderPath = fileURLToPath(resource.folderUri);
      } catch {
        continue;
      }
      if (normalizeRealPath(folderPath) === targetRealPath) {
        return id;
      }
    }
  }
  return undefined;
}

/**
 * Idempotently install and enable the Dealer Antigravity App sidecar under `<geminiDir>/config`.
 * Uses atomic writes and preserves every unrelated field in `<geminiDir>/config/config.json`.
 */
export function installAntigravityAppSidecar(
  options: {
    geminiDir?: string;
    env?: NodeJS.ProcessEnv;
    workspacePath?: string;
    bridgeScriptPath?: string;
    nodeCommand?: string;
    socketPath?: string;
  } = {},
): AntigravityAppSidecarInstallResult {
  const env = options.env ?? process.env;
  const geminiDir = resolveGeminiDir({ geminiDir: options.geminiDir, env });
  const bridgeScriptPath = resolve(options.bridgeScriptPath ?? defaultAntigravityBridgeScriptPath());
  const manifestPath = join(geminiDir, 'config', 'sidecars', ANTIGRAVITY_SIDECAR_ID, 'sidecar.json');
  const configPath = join(geminiDir, 'config', 'config.json');
  const socketPath = resolveAntigravityBridgeSocketPath({
    socketPath: options.socketPath,
    geminiDir,
    env,
  });
  const matchedProjectId = resolveAntigravityProjectId(options.workspacePath, { geminiDir, env });

  const manifest = {
    display_name: 'The Dealer Antigravity App Bridge',
    description: 'Local AF_UNIX bridge allowing the-dealer to create and resume Antigravity App conversations.',
    command: options.nodeCommand?.trim() || 'node',
    args: ['--no-warnings', '--experimental-strip-types', bridgeScriptPath],
    restart_policy: 'always',
  };

  let existingConfig: Record<string, unknown> = {};
  if (existsSync(configPath)) {
    const parsed: unknown = JSON.parse(readFileSync(configPath, 'utf8'));
    if (!isRecord(parsed)) {
      throw new Error(`Antigravity config at ${configPath} must be a JSON object`);
    }
    existingConfig = parsed;
  }

  const existingSidecarsRaw = existingConfig.sidecars;
  if (existingSidecarsRaw !== undefined && !isRecord(existingSidecarsRaw)) {
    throw new Error(`Antigravity config sidecars at ${configPath} must be a JSON object`);
  }
  const existingSidecars = existingSidecarsRaw ?? {};
  const existingEntryRaw = existingSidecars[ANTIGRAVITY_SIDECAR_ID];
  const existingEntry = isRecord(existingEntryRaw) ? existingEntryRaw : {};

  const nextConfig: Record<string, unknown> = {
    ...existingConfig,
    sidecars: {
      ...existingSidecars,
      [ANTIGRAVITY_SIDECAR_ID]: {
        ...existingEntry,
        enabled: true,
        ...(matchedProjectId ? { projectId: matchedProjectId } : {}),
      },
    },
  };

  writeFileAtomically(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`, 0o600);
  writeFileAtomically(configPath, `${JSON.stringify(nextConfig, null, 2)}\n`, 0o600);

  return {
    sidecarId: ANTIGRAVITY_SIDECAR_ID,
    manifestPath,
    configPath,
    socketPath,
    enabled: true,
    bridgeSocketPresent: existsSync(socketPath),
    matchedProjectId: matchedProjectId ?? null,
  };
}

export function probeAntigravityAppSidecar(
  options: {
    geminiDir?: string;
    env?: NodeJS.ProcessEnv;
    workspacePath?: string;
    socketPath?: string;
    appPath?: string | null;
  } = {},
): AntigravityAppSidecarProbeResult {
  const env = options.env ?? process.env;
  const geminiDir = resolveGeminiDir({ geminiDir: options.geminiDir, env });
  const manifestPath = join(geminiDir, 'config', 'sidecars', ANTIGRAVITY_SIDECAR_ID, 'sidecar.json');
  const configPath = join(geminiDir, 'config', 'config.json');
  const socketPath = resolveAntigravityBridgeSocketPath({
    socketPath: options.socketPath,
    geminiDir,
    env,
  });
  const appInstalled =
    options.appPath !== undefined
      ? Boolean(options.appPath)
      : [join('/Applications', 'Antigravity.app'), join(env.HOME ?? homedir(), 'Applications', 'Antigravity.app')].some(
          existsSync,
        );
  const sidecarInstalled = existsSync(manifestPath);
  let sidecarEnabled = false;
  if (existsSync(configPath)) {
    try {
      const parsed: unknown = JSON.parse(readFileSync(configPath, 'utf8'));
      const sidecars = isRecord(parsed) && isRecord(parsed.sidecars) ? parsed.sidecars : undefined;
      const entry = sidecars && isRecord(sidecars[ANTIGRAVITY_SIDECAR_ID]) ? sidecars[ANTIGRAVITY_SIDECAR_ID] : undefined;
      sidecarEnabled = entry?.enabled === true;
    } catch {
      sidecarEnabled = false;
    }
  }
  const matchedProjectId = resolveAntigravityProjectId(options.workspacePath, { geminiDir, env }) ?? null;
  return {
    appInstalled,
    sidecarInstalled,
    sidecarEnabled,
    bridgeSocketPresent: existsSync(socketPath),
    matchedProjectId,
  };
}

export function isAntigravityConversationBusyError(error: unknown): boolean {
  return (
    error instanceof CommandNotStartedError &&
    (error as CommandNotStartedError & { bridgeCode?: unknown }).bridgeCode === 'CONVERSATION_BUSY'
  );
}

export function isAntigravityConversationNotFoundError(error: unknown): boolean {
  return (
    error instanceof CommandNotStartedError &&
    (error as CommandNotStartedError & { bridgeCode?: unknown }).bridgeCode === 'CONVERSATION_NOT_FOUND'
  );
}

function normalizeLsBaseUrl(lsAddress: string): string {
  const trimmed = lsAddress.trim().replace(/\/+$/u, '');
  if (/^https?:\/\//i.test(trimmed)) return trimmed;
  return `http://${trimmed}`;
}

function extractErrorCode(error: unknown): string | undefined {
  if (!error || typeof error !== 'object') return undefined;
  const direct = (error as { code?: unknown }).code;
  if (typeof direct === 'string') return direct;
  const cause = (error as { cause?: unknown }).cause;
  if (cause && typeof cause === 'object') {
    const causeCode = (cause as { code?: unknown }).code;
    if (typeof causeCode === 'string') return causeCode;
  }
  return undefined;
}

function parseOptionalJson(text: string): unknown {
  if (!text.trim()) return undefined;
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

function isNotFoundDetail(status: number | undefined, parsed: unknown, rawText: string): boolean {
  if (status === 404) return true;
  if (isRecord(parsed)) {
    const code = typeof parsed.code === 'string' ? parsed.code.toLowerCase() : '';
    if (code === 'not_found') return true;
    const message = typeof parsed.message === 'string' ? parsed.message : '';
    const err = typeof parsed.error === 'string' ? parsed.error : '';
    if (/\bnot_found\b|code\s*=\s*NotFound|trajectory not found/i.test(`${message}\n${err}`)) {
      return true;
    }
  }
  return /\bnot_found\b|code\s*=\s*NotFound|trajectory not found/i.test(rawText);
}

function extractCreatedConversationId(parsed: unknown): string | undefined {
  if (!isRecord(parsed)) return undefined;
  const conversation = isRecord(parsed.conversation) ? parsed.conversation : undefined;
  const id = [conversation?.id, parsed.conversationId, parsed.id].find(
    (entry): entry is string => typeof entry === 'string' && entry.trim().length > 0,
  );
  return id?.trim();
}

function extractCreatedProjectId(parsed: unknown): string | undefined {
  if (!isRecord(parsed)) return undefined;
  const conversation = isRecord(parsed.conversation) ? parsed.conversation : undefined;
  const metadata = conversation && isRecord(conversation.metadata) ? conversation.metadata : undefined;
  if (typeof metadata?.projectId === 'string' && metadata.projectId.trim().length > 0) {
    return metadata.projectId.trim();
  }
  return undefined;
}

function extractRunState(parsed: unknown): string | undefined {
  if (!isRecord(parsed)) return undefined;
  const conversation = isRecord(parsed.conversation) ? parsed.conversation : undefined;
  const state = (conversation && isRecord(conversation.state) ? conversation.state : undefined)
    ?? (isRecord(parsed.state) ? parsed.state : undefined);
  return typeof state?.runState === 'string' && state.runState.trim().length > 0
    ? state.runState.trim()
    : undefined;
}

function probeExistingUnixSocket(socketPath: string): Promise<'active' | 'stale' | 'missing'> {
  if (!existsSync(socketPath)) return Promise.resolve('missing');
  return new Promise((resolvePromise, rejectPromise) => {
    let settled = false;
    const socket = createConnection({ path: socketPath });
    const finish = (outcome: 'active' | 'stale' | 'missing' | Error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      if (outcome instanceof Error) rejectPromise(outcome);
      else resolvePromise(outcome);
    };
    const timer = setTimeout(() => finish('active'), PROBE_EXISTING_SOCKET_TIMEOUT_MS);
    timer.unref();
    socket.once('connect', () => finish('active'));
    socket.once('error', error => {
      const code = (error as NodeJS.ErrnoException).code;
      if (code === 'ENOENT') finish('missing');
      else if (code === 'ECONNREFUSED') finish('stale');
      else finish(error);
    });
  });
}

/**
 * Start the local AF_UNIX bridge server inside an Antigravity App Sidecar process.
 * Keeps `ANTIGRAVITY_CSRF_TOKEN` strictly in-process (never transmitted over socket, persisted, or logged).
 */
export async function startAntigravityAppBridgeServer(
  options: AntigravityAppBridgeServerOptions = {},
): Promise<AntigravityAppBridgeServerHandle> {
  const env = options.env ?? process.env;
  const socketPath = resolveAntigravityBridgeSocketPath({
    socketPath: options.socketPath,
    geminiDir: options.geminiDir,
    env,
    forSidecar: true,
  });
  const geminiDir = resolveGeminiDir({ geminiDir: options.geminiDir, env });
  const timeoutMs = options.timeoutMs ?? DEFAULT_ANTIGRAVITY_BRIDGE_TIMEOUT_MS;
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const lsAddress = (options.lsAddress ?? env.ANTIGRAVITY_LS_ADDRESS)?.trim() || undefined;
  const csrfToken = (options.csrfToken ?? env.ANTIGRAVITY_CSRF_TOKEN)?.trim() || undefined;
  const lsVersion = (options.lsVersion ?? env.ANTIGRAVITY_LS_VERSION)?.trim() || undefined;
  const defaultProjectId = (options.defaultProjectId ?? env.ANTIGRAVITY_PROJECT_ID)?.trim() || undefined;
  const agentApiExe = (options.agentApiExe ?? env.ANTIGRAVITY_AGENTAPI_EXE)?.trim() || undefined;

  const socketDir = dirname(socketPath);
  mkdirSync(socketDir, { recursive: true, mode: 0o700 });
  chmodSync(socketDir, 0o700);

  const existingState = await probeExistingUnixSocket(socketPath);
  if (existingState === 'active') {
    throw new Error(`Antigravity App bridge socket is already active: ${socketPath}`);
  }
  if (existingState === 'stale') {
    rmSync(socketPath, { force: true });
  }

  const createConversation = async (request: {
    workspacePath?: string;
    title?: string;
    model?: string;
    prompt: string;
  }): Promise<{ ok: true; conversationId: string; projectId?: string } | AntigravityAppBridgeErrorResponse> => {
    const matchedProjectId = resolveAntigravityProjectId(request.workspacePath, { geminiDir, env });
    const url = `${normalizeLsBaseUrl(lsAddress!)}/product.v1.ConversationService/CreateConversation`;
    let response: Response;
    try {
      response = await fetchImpl(url, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'Connect-Protocol-Version': '1',
          'x-antigravity-csrf-token': csrfToken!,
        },
        body: JSON.stringify({
          ...(matchedProjectId ? { projectId: matchedProjectId } : {}),
          ...(request.title ? { title: request.title } : {}),
          tags: ['dealer'],
          ...(request.model ? { model: request.model } : {}),
          prompt: [{ text: request.prompt }],
        }),
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (error) {
      const code = extractErrorCode(error);
      const retryable = code === 'ECONNREFUSED' || code === 'ENOENT';
      return {
        ok: false,
        retryable,
        code: retryable ? 'LS_UNAVAILABLE' : 'CREATE_CONVERSATION_IN_DOUBT',
        error: `CreateConversation request failed: ${error instanceof Error ? error.message : String(error)}`,
      };
    }

    let rawBody: string;
    try {
      rawBody = await response.text();
    } catch (error) {
      return {
        ok: false,
        retryable: false,
        code: 'CREATE_CONVERSATION_IN_DOUBT',
        error: `CreateConversation response stream failed: ${error instanceof Error ? error.message : String(error)}`,
      };
    }
    const parsed = parseOptionalJson(rawBody);
    if (!response.ok) {
      const connectCode = isRecord(parsed) && typeof parsed.code === 'string' ? parsed.code.toLowerCase() : '';
      const retryable =
        RETRYABLE_CREATE_HTTP_STATUSES.has(response.status) || RETRYABLE_CONNECT_ERROR_CODES.has(connectCode);
      const detail = isRecord(parsed) && typeof parsed.message === 'string' && parsed.message.trim()
        ? parsed.message.trim()
        : rawBody.trim() || `HTTP ${response.status}`;
      return {
        ok: false,
        retryable,
        code: retryable ? 'CREATE_CONVERSATION_REJECTED' : 'CREATE_CONVERSATION_FAILED',
        error: `CreateConversation failed (HTTP ${response.status}): ${detail}`,
      };
    }

    const conversationId = extractCreatedConversationId(parsed);
    if (!conversationId) {
      return {
        ok: false,
        retryable: false,
        code: 'CREATE_CONVERSATION_INVALID_RESPONSE',
        error: 'CreateConversation succeeded without returning conversation.id',
      };
    }
    return {
      ok: true,
      conversationId,
      projectId: extractCreatedProjectId(parsed) ?? matchedProjectId,
    };
  };

  const handleTurn = async (
    request: AntigravityAppBridgeTurnRequest,
  ): Promise<AntigravityAppBridgeTurnResponse> => {
    if (!['spawn', 'wave', 'fixed'].includes(request.mode) || typeof request.prompt !== 'string' || !request.prompt.trim()) {
      return {
        ok: false,
        retryable: true,
        code: 'INVALID_REQUEST',
        error: 'Antigravity App bridge turn requires valid mode and non-empty prompt',
      };
    }
    if (!lsAddress || !csrfToken) {
      return {
        ok: false,
        retryable: true,
        code: 'LS_UNAVAILABLE',
        error: 'ANTIGRAVITY_LS_ADDRESS or ANTIGRAVITY_CSRF_TOKEN is not available in sidecar environment',
      };
    }

    const sessionId = typeof request.sessionId === 'string' && request.sessionId.trim()
      ? request.sessionId.trim()
      : undefined;
    const allowNotFoundFallback = request.allowNotFoundFallback === true;

    // Branch A: spawn mode or no sessionId -> create a new native conversation.
    if (request.mode === 'spawn' || !sessionId) {
      const created = await createConversation({
        workspacePath: request.workspacePath,
        title: request.title,
        model: request.model,
        prompt: request.prompt,
      });
      if (!created.ok) return created;
      return {
        ok: true,
        action: 'created',
        conversationId: created.conversationId,
        ...(created.projectId ? { projectId: created.projectId } : {}),
      };
    }

    // Branch B: resume existing sessionId -> read-only GetConversation gate first.
    const getUrl = `${normalizeLsBaseUrl(lsAddress)}/product.v1.ConversationService/GetConversation`;
    let getStatus: number;
    let getOk: boolean;
    let getRawBody: string;
    try {
      const getResponse = await fetchImpl(getUrl, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'Connect-Protocol-Version': '1',
          'x-antigravity-csrf-token': csrfToken,
        },
        body: JSON.stringify({ conversationId: sessionId }),
        signal: AbortSignal.timeout(timeoutMs),
      });
      getStatus = getResponse.status;
      getOk = getResponse.ok;
      getRawBody = await getResponse.text();
    } catch (error) {
      return {
        ok: false,
        retryable: true,
        code: 'GET_CONVERSATION_FAILED',
        error: `GetConversation failed: ${error instanceof Error ? error.message : String(error)}`,
      };
    }

    const getParsed = parseOptionalJson(getRawBody);
    if (!getOk) {
      if (isNotFoundDetail(getStatus, getParsed, getRawBody)) {
        if (allowNotFoundFallback) {
          const created = await createConversation({
            workspacePath: request.workspacePath,
            title: request.title,
            model: request.model,
            prompt: request.prompt,
          });
          if (!created.ok) return created;
          return {
            ok: true,
            action: 'rotated',
            conversationId: created.conversationId,
            rotatedFromId: sessionId,
            ...(created.projectId ? { projectId: created.projectId } : {}),
          };
        }
        return {
          ok: false,
          retryable: true,
          code: 'CONVERSATION_NOT_FOUND',
          error: `Antigravity conversation ${sessionId} not found`,
        };
      }
      return {
        ok: false,
        retryable: true,
        code: 'GET_CONVERSATION_FAILED',
        error: `GetConversation failed (HTTP ${getStatus}): ${getRawBody.trim() || 'unknown error'}`,
      };
    }

    const runState = extractRunState(getParsed);
    if (!runState) {
      return {
        ok: false,
        retryable: true,
        code: 'CONVERSATION_STATE_INVALID',
        error: `GetConversation returned missing or malformed state.runState for ${sessionId}`,
      };
    }
    if (runState === 'RUN_STATE_RUNNING' || runState === 'RUN_STATE_CANCELLING') {
      return {
        ok: false,
        retryable: true,
        code: 'CONVERSATION_BUSY',
        error: `Antigravity conversation ${sessionId} is currently running (${runState})`,
      };
    }
    if (runState !== 'RUN_STATE_IDLE') {
      return {
        ok: false,
        retryable: true,
        code: 'CONVERSATION_STATE_UNSUPPORTED',
        error: `Antigravity conversation ${sessionId} is not idle (state=${runState})`,
      };
    }

    // Idle: invoke official agentapi send-message --as-user through packages/subprocess (shell: false).
    const command = agentApiExe || 'agentapi';
    const args = [
      ...(agentApiExe ? ['agentapi'] : []),
      'send-message',
      '--as-user',
      ...(request.model ? [`--model=${request.model}`] : []),
      sessionId,
      request.prompt,
    ];
    const runner = options.commandRunner ?? runCommand;

    let execResult: { stdout: string; stderr?: string; exitCode?: number };
    try {
      execResult = await runner({
        command,
        args,
        env,
        signal: AbortSignal.timeout(timeoutMs),
        maxOutputBytes: DEFAULT_AGENTAPI_MAX_BUFFER_BYTES,
      });
    } catch (error) {
      if (error instanceof CommandNotStartedError) {
        return {
          ok: false,
          retryable: true,
          code: 'AGENTAPI_NOT_STARTED',
          error: error.message,
        };
      }
      const errRecord = error as { stdout?: unknown; stderr?: unknown; exitCode?: unknown };
      const errStdout = typeof errRecord?.stdout === 'string' ? errRecord.stdout : '';
      const errStderr = typeof errRecord?.stderr === 'string' ? errRecord.stderr : '';
      const errMessage = error instanceof Error ? error.message : String(error);
      const parsedErrStdout = parseOptionalJson(errStdout);
      const combinedErr = [errStderr.trim(), errStdout.trim(), errMessage].filter(Boolean).join(' ');
      if (isNotFoundDetail(undefined, parsedErrStdout, combinedErr)) {
        if (allowNotFoundFallback) {
          const created = await createConversation({
            workspacePath: request.workspacePath,
            title: request.title,
            model: request.model,
            prompt: request.prompt,
          });
          if (!created.ok) return created;
          return {
            ok: true,
            action: 'rotated',
            conversationId: created.conversationId,
            rotatedFromId: sessionId,
            ...(created.projectId ? { projectId: created.projectId } : {}),
          };
        }
        return {
          ok: false,
          retryable: true,
          code: 'CONVERSATION_NOT_FOUND',
          error: `Antigravity conversation ${sessionId} not found`,
        };
      }
      const exitSuffix = typeof errRecord?.exitCode === 'number' ? ` (exit ${errRecord.exitCode})` : '';
      return {
        ok: false,
        retryable: false,
        code: 'AGENTAPI_FAILED',
        error: `agentapi send-message failed${exitSuffix}: ${errMessage}`,
      };
    }

    const stdout = execResult.stdout ?? '';
    const stderr = execResult.stderr ?? '';
    const parsedStdout = parseOptionalJson(stdout);
    const jsonError = isRecord(parsedStdout) && typeof parsedStdout.error === 'string' && parsedStdout.error.trim()
      ? parsedStdout.error.trim()
      : undefined;
    const failed = (execResult.exitCode !== undefined && execResult.exitCode !== 0) || jsonError !== undefined;

    if (!failed) {
      return {
        ok: true,
        action: 'sent',
        conversationId: sessionId,
      };
    }

    const combinedDetail = [jsonError, stderr.trim(), stdout.trim()].filter(Boolean).join(' ');
    if (isNotFoundDetail(undefined, parsedStdout, combinedDetail)) {
      if (allowNotFoundFallback) {
        const created = await createConversation({
          workspacePath: request.workspacePath,
          title: request.title,
          model: request.model,
          prompt: request.prompt,
        });
        if (!created.ok) return created;
        return {
          ok: true,
          action: 'rotated',
          conversationId: created.conversationId,
          rotatedFromId: sessionId,
          ...(created.projectId ? { projectId: created.projectId } : {}),
        };
      }
      return {
        ok: false,
        retryable: true,
        code: 'CONVERSATION_NOT_FOUND',
        error: `Antigravity conversation ${sessionId} not found`,
      };
    }

    return {
      ok: false,
      retryable: false,
      code: 'AGENTAPI_FAILED',
      error: `agentapi send-message failed (exit ${String(execResult.exitCode ?? 1)}): ${combinedDetail || 'unknown error'}`,
    };
  };

  const handleRequestLine = async (
    line: string,
  ): Promise<AntigravityAppBridgeProbeResponse | AntigravityAppBridgeTurnResponse> => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      return {
        ok: false,
        retryable: true,
        code: 'INVALID_REQUEST',
        error: 'Invalid JSON request frame',
      };
    }
    if (!isRecord(parsed) || typeof parsed.op !== 'string') {
      return {
        ok: false,
        retryable: true,
        code: 'INVALID_REQUEST',
        error: 'Request frame must be a JSON object with string op',
      };
    }
    if (parsed.op === 'probe') {
      return {
        ok: true,
        pid: process.pid,
        ...(lsVersion ? { lsVersion } : {}),
        ...(defaultProjectId ? { defaultProjectId } : {}),
      };
    }
    if (parsed.op === 'turn') {
      return handleTurn(parsed as unknown as AntigravityAppBridgeTurnRequest);
    }
    return {
      ok: false,
      retryable: true,
      code: 'INVALID_REQUEST',
      error: `Unsupported bridge op: ${parsed.op}`,
    };
  };

  const activeSockets = new Set<Socket>();
  const server: Server = createServer({ allowHalfOpen: true }, socket => {
    activeSockets.add(socket);
    let dispatched = false;
    let settled = false;
    let totalBytes = 0;
    const chunks: Buffer[] = [];

    const respondAndClose = (payload: Record<string, unknown>) => {
      if (settled) return;
      settled = true;
      clearTimeout(idleTimer);
      if (!socket.destroyed && !socket.writableEnded) {
        socket.end(`${JSON.stringify(payload)}\n`);
      }
    };

    const idleTimer = setTimeout(() => {
      if (dispatched || settled) return;
      dispatched = true;
      respondAndClose({
        ok: false,
        retryable: true,
        code: 'REQUEST_TIMEOUT',
        error: `Bridge request read timed out after ${timeoutMs}ms`,
      });
    }, timeoutMs);
    idleTimer.unref();

    const processLine = (line: string) => {
      if (dispatched || settled) return;
      dispatched = true;
      clearTimeout(idleTimer);
      void handleRequestLine(line).then(
        response => respondAndClose(response),
        error =>
          respondAndClose({
            ok: false,
            retryable: false,
            code: 'INTERNAL_ERROR',
            error: error instanceof Error ? error.message : String(error),
          }),
      );
    };

    socket.on('data', chunk => {
      if (dispatched || settled) return;
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, 'utf8');
      totalBytes += buf.length;
      if (totalBytes > MAX_ANTIGRAVITY_BRIDGE_FRAME_BYTES) {
        dispatched = true;
        respondAndClose({
          ok: false,
          retryable: true,
          code: 'FRAME_TOO_LARGE',
          error: `Bridge frame exceeds ${MAX_ANTIGRAVITY_BRIDGE_FRAME_BYTES} bytes`,
        });
        return;
      }
      chunks.push(buf);
      const newlineIndex = buf.indexOf(0x0a);
      if (newlineIndex !== -1) {
        const full = Buffer.concat(chunks, totalBytes).toString('utf8');
        const firstLine = full.slice(0, full.indexOf('\n')).trim();
        processLine(firstLine);
      }
    });

    socket.on('end', () => {
      if (dispatched || settled) return;
      const full = Buffer.concat(chunks, totalBytes).toString('utf8').trim();
      if (full) {
        processLine(full);
      } else {
        dispatched = true;
        settled = true;
        clearTimeout(idleTimer);
        socket.end();
      }
    });

    socket.on('error', () => {
      settled = true;
      clearTimeout(idleTimer);
    });

    socket.on('close', () => {
      clearTimeout(idleTimer);
      activeSockets.delete(socket);
    });
  });

  await new Promise<void>((resolveListen, rejectListen) => {
    server.once('error', rejectListen);
    server.listen(socketPath, () => {
      server.off('error', rejectListen);
      resolveListen();
    });
  });
  chmodSync(socketPath, 0o600);

  let closed = false;
  return {
    socketPath,
    async close(): Promise<void> {
      if (closed) return;
      closed = true;
      for (const socket of activeSockets) {
        socket.destroy();
      }
      activeSockets.clear();
      await new Promise<void>((resolveClose, rejectClose) => {
        server.close(error => (error ? rejectClose(error) : resolveClose()));
      });
      rmSync(socketPath, { force: true });
    },
  };
}

export async function runAntigravityAppSidecarMain(
  options: AntigravityAppBridgeServerOptions = {},
): Promise<AntigravityAppBridgeServerHandle> {
  const handle = await startAntigravityAppBridgeServer(options);
  let stopping = false;
  const shutdown = () => {
    if (stopping) return;
    stopping = true;
    void handle.close().finally(() => {
      process.exit(0);
    });
  };
  process.once('SIGTERM', shutdown);
  process.once('SIGINT', shutdown);
  return handle;
}

function sendBridgeRequest(
  socketPath: string,
  payload: Record<string, unknown>,
  options: { timeoutMs: number; signal?: AbortSignal },
): Promise<Record<string, unknown>> {
  if (options.signal?.aborted) {
    return Promise.reject(
      new CommandNotStartedError(options.signal.reason ?? 'Aborted before connecting to Antigravity App bridge'),
    );
  }
  const serialized = `${JSON.stringify(payload)}\n`;
  if (Buffer.byteLength(serialized, 'utf8') > MAX_ANTIGRAVITY_BRIDGE_FRAME_BYTES) {
    return Promise.reject(
      new CommandNotStartedError(`Antigravity App bridge request exceeds ${MAX_ANTIGRAVITY_BRIDGE_FRAME_BYTES} bytes`),
    );
  }

  return new Promise((resolvePromise, rejectPromise) => {
    let settled = false;
    let requestWritten = false;
    let totalBytes = 0;
    const chunks: Buffer[] = [];
    const socket = createConnection({ path: socketPath });

    const makeBoundaryError = (message: string, cause?: unknown): Error =>
      requestWritten
        ? new Error(message, cause !== undefined ? { cause } : undefined)
        : new CommandNotStartedError(cause ?? message);

    const cleanup = () => {
      clearTimeout(timer);
      options.signal?.removeEventListener('abort', onAbort);
    };

    const fail = (error: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      rejectPromise(error);
    };

    const succeed = (response: Record<string, unknown>) => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.end();
      resolvePromise(response);
    };

    const onAbort = () => {
      fail(makeBoundaryError(`Antigravity App bridge request aborted: ${String(options.signal?.reason ?? 'aborted')}`));
    };
    options.signal?.addEventListener('abort', onAbort, { once: true });

    const timer = setTimeout(() => {
      fail(makeBoundaryError(`Antigravity App bridge request timed out after ${options.timeoutMs}ms`));
    }, options.timeoutMs);
    timer.unref();

    socket.once('connect', () => {
      if (settled) return;
      if (options.signal?.aborted) {
        onAbort();
        return;
      }
      requestWritten = true;
      socket.write(serialized);
    });

    socket.on('data', chunk => {
      if (settled) return;
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, 'utf8');
      totalBytes += buf.length;
      if (totalBytes > MAX_ANTIGRAVITY_BRIDGE_FRAME_BYTES) {
        fail(makeBoundaryError(`Antigravity App bridge response exceeds ${MAX_ANTIGRAVITY_BRIDGE_FRAME_BYTES} bytes`));
        return;
      }
      chunks.push(buf);
      if (buf.indexOf(0x0a) !== -1) {
        const text = Buffer.concat(chunks, totalBytes).toString('utf8');
        const line = text.slice(0, text.indexOf('\n')).trim();
        const parsed = parseOptionalJson(line);
        if (!isRecord(parsed)) {
          fail(makeBoundaryError('Antigravity App bridge returned malformed JSON response'));
          return;
        }
        succeed(parsed);
      }
    });

    socket.once('end', () => {
      if (settled) return;
      const text = Buffer.concat(chunks, totalBytes).toString('utf8').trim();
      if (text) {
        const parsed = parseOptionalJson(text);
        if (isRecord(parsed)) {
          succeed(parsed);
          return;
        }
      }
      fail(makeBoundaryError('Antigravity App bridge closed connection without a response'));
    });

    socket.once('close', () => {
      if (settled) return;
      fail(makeBoundaryError('Antigravity App bridge closed connection unexpectedly'));
    });

    socket.once('error', error => {
      fail(makeBoundaryError(`Antigravity App bridge socket error: ${error.message}`, error));
    });
  });
}

export async function probeAntigravityAppBridge(
  options: {
    socketPath?: string;
    geminiDir?: string;
    env?: NodeJS.ProcessEnv;
    timeoutMs?: number;
    signal?: AbortSignal;
  } = {},
): Promise<AntigravityAppBridgeProbeResponse> {
  const socketPath = resolveAntigravityBridgeSocketPath({
    socketPath: options.socketPath,
    geminiDir: options.geminiDir,
    env: options.env,
  });
  const response = await sendBridgeRequest(
    socketPath,
    { op: 'probe' },
    { timeoutMs: options.timeoutMs ?? DEFAULT_ANTIGRAVITY_BRIDGE_TIMEOUT_MS, signal: options.signal },
  );
  if (response.ok !== true || typeof response.pid !== 'number') {
    throw new CommandNotStartedError(
      typeof response.error === 'string' ? response.error : 'Antigravity App bridge probe failed',
    );
  }
  return response as unknown as AntigravityAppBridgeProbeResponse;
}

function formatTurnResult(
  response: Record<string, unknown>,
  forcedRotatedFromId?: string,
): AntigravityAppTurnResult {
  const conversationId =
    typeof response.conversationId === 'string' && response.conversationId.trim().length > 0
      ? response.conversationId.trim()
      : undefined;
  if (!conversationId) {
    throw new Error('Antigravity App bridge returned ok without conversationId');
  }
  const rotatedFromId =
    forcedRotatedFromId ??
    (typeof response.rotatedFromId === 'string' && response.rotatedFromId.trim().length > 0
      ? response.rotatedFromId.trim()
      : undefined);
  const rawAction = response.action;
  const action: 'created' | 'sent' | 'rotated' = rotatedFromId
    ? 'rotated'
    : rawAction === 'created' || rawAction === 'sent' || rawAction === 'rotated'
      ? rawAction
      : 'created';
  const projectId =
    typeof response.projectId === 'string' && response.projectId.trim().length > 0
      ? response.projectId.trim()
      : undefined;
  return {
    action,
    conversationId,
    ...(rotatedFromId ? { rotatedFromId } : {}),
    ...(projectId ? { projectId } : {}),
    stdout: JSON.stringify({
      conversationId,
      action,
      ...(rotatedFromId ? { rotatedFromId } : {}),
      ...(projectId ? { projectId } : {}),
    }),
    stderr: rotatedFromId
      ? `[dealer] antigravity-app conversation ${rotatedFromId} not found; rotated to ${conversationId}\n`
      : '',
  };
}

function throwBridgeFailure(response: Record<string, unknown>): never {
  const code = typeof response.code === 'string' ? response.code : undefined;
  const message =
    typeof response.error === 'string' && response.error.trim().length > 0
      ? response.error.trim()
      : code ?? 'Antigravity App bridge delivery failed';
  const error =
    response.retryable === true ? new CommandNotStartedError(message) : new Error(message);
  if (code) {
    (error as Error & { bridgeCode?: string }).bridgeCode = code;
  }
  throw error;
}

/**
 * Client-side owner for one Antigravity App turn over the local Sidecar AF_UNIX bridge.
 * Pre-send failures (missing/refused socket, abort before write) and explicit `retryable: true`
 * bridge responses throw `CommandNotStartedError` so `WakeupRedriveService` retries without
 * fencing `deliveryInDoubt`; post-send ambiguity or `retryable: false` throws a regular `Error`.
 */
export async function runAntigravityAppTurn(
  options: AntigravityAppTurnOptions,
): Promise<AntigravityAppTurnResult> {
  const socketPath = resolveAntigravityBridgeSocketPath({
    socketPath: options.socketPath,
    geminiDir: options.geminiDir,
    env: options.env,
  });
  const timeoutMs = options.timeoutMs ?? DEFAULT_ANTIGRAVITY_BRIDGE_TIMEOUT_MS;
  const sessionId = options.sessionId?.trim() || undefined;
  const fallbackCallback =
    typeof options.allowNotFoundFallback === 'function' ? options.allowNotFoundFallback : undefined;
  const serverAllowNotFoundFallback =
    typeof options.allowNotFoundFallback === 'boolean' ? options.allowNotFoundFallback : false;

  const response = await sendBridgeRequest(
    socketPath,
    {
      op: 'turn',
      mode: options.mode,
      ...(sessionId ? { sessionId } : {}),
      allowNotFoundFallback: serverAllowNotFoundFallback,
      ...(options.workspacePath ? { workspacePath: options.workspacePath } : {}),
      ...(options.title ? { title: options.title } : {}),
      ...(options.model ? { model: options.model } : {}),
      prompt: options.promptText,
    },
    { timeoutMs, signal: options.signal },
  );

  if (response.ok === true) {
    return formatTurnResult(response);
  }

  if (
    response.code === 'CONVERSATION_NOT_FOUND' &&
    fallbackCallback &&
    sessionId &&
    options.mode !== 'spawn'
  ) {
    let allowFallback = false;
    try {
      allowFallback = Boolean(fallbackCallback());
    } catch (guardError) {
      throw guardError instanceof CommandNotStartedError
        ? guardError
        : new CommandNotStartedError(guardError);
    }
    if (allowFallback) {
      const freshResponse = await sendBridgeRequest(
        socketPath,
        {
          op: 'turn',
          mode: 'wave',
          allowNotFoundFallback: false,
          ...(options.workspacePath ? { workspacePath: options.workspacePath } : {}),
          ...(options.title ? { title: options.title } : {}),
          ...(options.model ? { model: options.model } : {}),
          prompt: options.promptText,
        },
        { timeoutMs, signal: options.signal },
      );
      if (freshResponse.ok === true) {
        return formatTurnResult(freshResponse, sessionId);
      }
      throwBridgeFailure(freshResponse);
    }
  }

  throwBridgeFailure(response);
}
