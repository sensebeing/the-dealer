import {
  extractOrcaSessionIdFromPaneKey,
  normalizeOrcaSessionId,
  normalizeOrcaWorktreeId,
  orcaChatMailboxId,
  parseOrcaSurface,
  reconcileCallerOrcaWakeTarget,
  sameOrcaWorktreeId,
} from '../plugins-orca/index.ts';
import type { CallerOrcaIdentity } from '../plugins-orca/index.ts';
import { pinOrcaTerminalSessionMailbox } from '../plugins-orca/index.ts';
import { randomBytes } from 'node:crypto';
import { probeDealerSetup, buildOnboardingPrompts, resolveAgentBindingPreset, readAgentPresetContext } from './setup.ts';
import type { SupportedAgentHost } from '../plugins-agent-host/index.ts';
import type { AgentConversationMode } from '../core-types/index.ts';
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, readSync, rmSync, statSync, watch } from 'node:fs';
import { resolve, join, basename } from 'node:path';
import { fileURLToPath } from 'node:url';
import { request } from 'node:http';
import type { ClientRequest } from 'node:http';
import { spawn } from 'node:child_process';
import { parseArgs } from 'node:util';
import { MailboxMigrationRequiredError, MailboxStore, resolveBoundMailboxId, normalizeMailboxId, resolveTopicAddress } from '../mailbox/index.ts';
import { compactQueueSummary, openStateLedgers, openStateMailboxSnapshot } from './ledgers.ts';
import type { OutboxStore, OutboxItemStatus } from '../mailbox/index.ts';
import type { ResolvedReplyTarget } from '../mailbox/index.ts';
import type { DeliveryReceipt, Disposable, SettlementOutcome } from '../core-types/index.ts';
import {
  isConfirmedHandoffReceipt,
  isDurableOutboxReceipt,
  isTerminalDeliveryFailure,
} from '../core-types/index.ts';
import { DealerNodeRuntime, defaultStateDir, EXPECTED_INSTANCE_HEADER } from './runtime.ts';
import { parseTrustedSenderSelector, readTrustedSendersSnapshot } from '../gate/index.ts';
import { computeRuntimeFingerprint, DEALER_DETACHED_LAUNCH_ENV, liveDaemonFingerprint, liveDaemonOwner, resolveCanonicalCheckoutDir, selfUpdate, maybeTriggerBackgroundAutoUpdate } from './auto-update.ts';
import {
  disableDealerService,
  enableDealerService,
  inspectDealerService,
  repairDealerService,
  startManagedServiceIfPresent,
} from './service.ts';
import type { DealerServiceLifecycleHooks, DealerServiceOptions } from './service.ts';
import { defaultAdvertisedHost } from '../transport/index.ts';
import { admissionMode, readProjectManifest, readPatch, encodeNetworkInvite, decodeNetworkInvite, initProjectScaffold } from './config.ts';
import type { RuntimeConfig } from './config.ts';
import { processOwnerRecord } from '../process-lock/index.ts';

export * from './runtime.ts';
export * from './config.ts';
export * from './setup.ts';
export * from './auto-update.ts';
export * from './service.ts';

const booleanFlags = ['json', 'quiet', 'force', 'hold', 'auto-route', 'trust-sender', 'all', 'include-acked', 'help', 'peek', 'wait', 'notify-lark', 'set-default', 'unreachable', 'default-for-member'] as const;
const stringFlags = [
  'host', 'mode', 'surface', 'workspace-path', 'agent', 'agent-profile', 'target-bot', 'session-id', 'max-concurrency', 'peer-member',
  'thread', 'idempotency-key',
  'state',
  'limit',
  'root',
  'id',
  'node',
  'project',
  'user-patch',
  'module',
  'description',
  'profile',
  'patch',
  'member',
  'name',
  'skills',
  'port',
  'network',
  'passphrase',
  'role',
  'gate',
  'seed',
  'ttl',
  'skill',
  'status',
  'reason',
  'to',
  'topic',
  'body',
  'urgency',
  'Urgency',
  'type',
  'config',
  'command',
  'endpoint',
  'model',
  'url',
  'cwd',
  'args',
  'interval-ms',
  'token',
  'path',
  'mailbox',
  'ack',
  'lease',
  'timeout-ms',
  'outcome',
  'summary',
  'reply-to',
  'reply-mailbox',
  'target-mailbox',
  'terminal-handle', 'orca-session-id', 'caller-agent', 'caller-session-id', 'pane-key',
  'worktree-id',
  'subject',
  'bootstrap-peers',
  'advertised-host',
  'checkout-dir',
  'home-dir',
  'gemini-dir',
  'label',
  'rotate-after-waves',
  'rotate-after-ms',
] as const;

const QUEUE_USAGE = 'dealer queue <status|unfence> [--mailbox <id>] [--all] [--json]';
const SERVICE_USAGE = 'dealer service <enable|status|disable|repair> [--force] [--label <id>] [--checkout-dir <dir>] [--home-dir <dir>] [--advertised-host <host>] [--json]';

function parse(argv: string[]) {
  return parseArgs({
    args: argv,
    allowPositionals: true,
    strict: true,
    options: {
      ...Object.fromEntries(booleanFlags.map(k => [k, { type: 'boolean' as const }])) as Record<typeof booleanFlags[number], { type: 'boolean' }>,
      help: { type: 'boolean', short: 'h' },
      ...Object.fromEntries(stringFlags.map(k => [k, { type: 'string' as const }])) as Record<typeof stringFlags[number], { type: 'string' }>,
      attach: { type: 'string', multiple: true },
    },
  });
}

/**
 * Single source of truth for pure read-only control commands that never mutate daemon state
 * and therefore must not block `isIdleForRestart()` or `drainForStop()`.
 */
export function isReadOnlyControlCommand(argv: readonly string[]): boolean {
  let parsed: ReturnType<typeof parse>;
  try {
    parsed = parse([...argv]);
  } catch {
    return false;
  }
  const { values: v, positionals: p } = parsed;
  const [group, action] = p;
  if (v.help === true || group === 'help') {
    return true;
  }
  switch (group) {
    case 'node':
      return action === 'status' || action === 'card';
    case 'queue':
      return action === 'status';
    case 'inbox':
      return (
        action === undefined ||
        action === 'list' ||
        (action === 'check' && v.peek === true && v.wait !== true && v.ack === undefined)
      );
    case 'thread':
      return action === 'list' || action === 'show';
    case 'peers':
      return action === 'list' || action === 'resolve';
    case 'outbox':
      return action === 'list';
    case 'gate':
      return action === 'list' || action === 'trusted';
    case 'project':
      return action === 'list' || action === 'status';
    case 'plugin':
      return action === 'list';
    case 'network':
      return action === 'list' || (action === 'default' && p[2] !== undefined && p[3] === undefined);
    case 'source':
      return action === 'list';
    case 'service':
      return action === undefined || action === 'status';
    case 'setup':
      return action === 'probe' || action === 'binding-preset';
    default:
      return false;
  }
}

function required(value: unknown, name: string): string {
  if (typeof value !== 'string' || !value) {
    throw new Error(`Required: ${name}`);
  }
  return value;
}

function duration(value = '24h'): number {
  const match = /^(\d+)(ms|s|m|h|d)$/.exec(value);
  if (!match) {
    throw new Error('TTL must be a positive duration such as 30m or 24h');
  }
  const units: Record<string, number> = {
    ms: 1,
    s: 1000,
    m: 60000,
    h: 3600000,
    d: 86400000,
  };
  return Number(match[1]) * units[match[2]]!;
}

function runtimeOptions(values: Record<string, any>, stateDir: string) {
  return {
    stateDir,
    profile: values.profile,
    member: values.member,
    name: values.name,
    skills: values.skills?.split(',').filter(Boolean),
    port: values.port === undefined ? undefined : Number(values.port),
    patch: values.patch ? readPatch(values.patch) : undefined,
    gateMode: values.gate ? admissionMode(String(values.gate)) : undefined,
    ...(values['advertised-host'] !== undefined
      ? { transport: { advertisedHost: String(values['advertised-host']) } }
      : {}),
  };
}

export interface DealerCliOptions {
  stateDir?: string;
  runtime?: DealerNodeRuntime;
  /** Startup budget when self-update finds a live daemon without a ready listener. */
  daemonStartupTimeoutMs?: number;
  /** Supervisor respawn budget when self-update witnesses a supervised predecessor exit. */
  daemonSupervisorWaitMs?: number;
  stdout?: (line: string) => void;
  stderr?: (line: string) => void;
  /** Aborted when the calling control request disconnects, so long waits release listeners. */
  signal?: AbortSignal;
  /** Incarnation the requesting peer captured; a mismatched daemon must not act on the command. */
  expectedInstance?: string;
  env?: NodeJS.ProcessEnv;
}

export interface ControlRpcOptions {
  /** Inactivity window reset by every NDJSON line; defaults to 45000ms. */
  inactivityMs?: number;
  /** Absolute deadline never reset by keepalive lines; unbounded when omitted. */
  totalTimeoutMs?: number;
  /** Incarnation the caller believes serves this socket; the daemon rejects a mismatch. */
  expectedInstance?: string;
}

const DEFAULT_RPC_INACTIVITY_MS = 45_000;
const DEFAULT_RPC_TOTAL_TIMEOUT_MS = 60_000;
const LONG_RPC_TOTAL_TIMEOUT_MS = 180_000;
const WAIT_RPC_TIMEOUT_GRACE_MS = 30_000;

/**
 * Single deterministic owner of CLI control-socket total timeouts. Only an unbounded
 * `inbox check --wait` (no `--timeout-ms`) stays without a total deadline and relies on
 * keepalive + inactivityMs alone.
 */
export function controlRpcTotalTimeoutMs(
  group: string | undefined,
  action: string | undefined,
  v: Record<string, unknown>,
): number | undefined {
  if (group === 'inbox' && action === 'check' && v.wait === true) {
    const timeoutMs = positiveInteger(v['timeout-ms'], '--timeout-ms');
    if (timeoutMs === undefined) {
      return undefined;
    }
    const total = timeoutMs + WAIT_RPC_TIMEOUT_GRACE_MS;
    return Number.isSafeInteger(total) ? total : undefined;
  }
  if ((group === 'outbox' && action === 'flush') || (group === 'gate' && action === 'drain')) {
    return LONG_RPC_TOTAL_TIMEOUT_MS;
  }
  return DEFAULT_RPC_TOTAL_TIMEOUT_MS;
}

/**
 * One caller-facing next-step phrase for command results. A durable outbox receipt is a
 * complete durable handoff: the sender must not poll or hold its inbox lease open.
 */
export function summarizeNextStep(
  command: string,
  receipts: readonly DeliveryReceipt[],
): string | undefined {
  void command;
  const queued = receipts.filter(isDurableOutboxReceipt);
  if (queued.length === 0) {
    return undefined;
  }
  const delivered = receipts.filter(
    r => !isDurableOutboxReceipt(r) && isConfirmedHandoffReceipt(r, { allowQueued: true }),
  );
  if (delivered.length > 0) {
    return `Delivered to ${delivered.length} live peer(s); ${queued.length} additional target(s) are durably queued in outbox for retry. Do not treat this as a delivery failure for the live peer(s) — you may safely ack your current inbox lease now.`;
  }
  if (queued.every(r => r.executionReceipt?.inDoubt === true)) {
    return 'Delivery timed out before confirmation; message is durably queued in outbox pending reconciliation and will not duplicate if already received. You may safely ack your current inbox lease now.';
  }
  return 'Target peer is currently offline; message is durably queued in outbox (and spooled on relay seed if configured) and will auto-deliver when the peer reconnects. You may safely ack your current inbox lease now.';
}

/**
 * POST /cli-stream keeps normal commands fast while allowing long waits: the server emits an
 * NDJSON keepalive every 15s, and every line resets the client inactivity window.
 */
export async function rpc(
  socketPath: string,
  argv: string[],
  options: ControlRpcOptions = {},
): Promise<{ code: number; stdout: string[]; stderr: string[] }> {
  const inactivityMs = options.inactivityMs ?? DEFAULT_RPC_INACTIVITY_MS;
  if (!Number.isSafeInteger(inactivityMs) || inactivityMs <= 0) {
    throw new Error('Inactivity timeout must be a positive integer');
  }
  const totalTimeoutMs = options.totalTimeoutMs;
  if (totalTimeoutMs !== undefined && (!Number.isSafeInteger(totalTimeoutMs) || totalTimeoutMs <= 0)) {
    throw new Error('Total timeout must be a positive integer');
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    let buffer = '';
    let timer: ReturnType<typeof setTimeout> | undefined;
    let totalTimer: ReturnType<typeof setTimeout> | undefined;
    let req: ClientRequest | undefined;
    const finish = (
      error?: Error,
      value?: { code: number; stdout: string[]; stderr: string[] },
    ) => {
      if (settled) {
        return;
      }
      settled = true;
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      if (totalTimer !== undefined) {
        clearTimeout(totalTimer);
      }
      if (error) {
        req?.destroy();
        reject(error);
      } else {
        resolve(value!);
      }
    };
    const arm = () => {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      timer = setTimeout(
        () => finish(new Error('Daemon control request timed out')),
        inactivityMs,
      );
    };
    req = request(
      {
        socketPath,
        path: '/cli-stream',
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          ...(options.expectedInstance === undefined
            ? {}
            : { [EXPECTED_INSTANCE_HEADER]: options.expectedInstance }),
        },
      },
      res => {
        if (res.statusCode !== 200) {
          let body = '';
          res.setEncoding('utf8');
          res.on('data', chunk => {
            body += chunk;
          });
          res.on('end', () =>
            finish(Object.assign(
              new Error(body || `Daemon control HTTP ${res.statusCode}`),
              { statusCode: res.statusCode },
            )),
          );
          return;
        }
        res.setEncoding('utf8');
        arm();
        res.on('data', chunk => {
          arm();
          buffer += chunk;
          let newline = buffer.indexOf('\n');
          while (newline !== -1) {
            const line = buffer.slice(0, newline);
            buffer = buffer.slice(newline + 1);
            newline = buffer.indexOf('\n');
            if (!line.trim()) {
              continue;
            }
            let message: Record<string, unknown>;
            try {
              message = JSON.parse(line) as Record<string, unknown>;
            } catch {
              finish(new Error(`Invalid control stream line: ${line}`));
              return;
            }
            if (message.type === 'keepalive') {
              arm();
              continue;
            }
            if (message.type === 'result') {
              finish(
                undefined,
                message.result as { code: number; stdout: string[]; stderr: string[] },
              );
              return;
            }
            if (message.type === 'error') {
              finish(new Error(String(message.error)));
              return;
            }
            finish(new Error('Unexpected control stream message'));
            return;
          }
        });
        res.on('end', () =>
          finish(
            new Error(
              buffer.trim()
                ? `Incomplete control stream response: ${buffer.trim()}`
                : 'Daemon closed the control stream without a result',
            ),
          ),
        );
        res.on('error', error => finish(error));
      },
    );
    req.on('error', error => finish(error));
    if (totalTimeoutMs !== undefined) {
      totalTimer = setTimeout(
        () => finish(new Error(`Daemon control request timed out after ${totalTimeoutMs}ms`)),
        totalTimeoutMs,
      );
    }
    arm();
    req.end(JSON.stringify(argv));
  });
}

/** One startup budget for every path that waits on a daemon becoming usable. */
const DAEMON_STARTUP_TIMEOUT_MS = 30_000;

function daemonEntryPoint(checkoutDir?: string): string {
  return checkoutDir === undefined
    ? fileURLToPath(new URL('../../bin/dealerd.js', import.meta.url))
    : join(checkoutDir, 'bin', 'dealerd.js');
}

const DAEMON_EXIT_LOG_TAIL_BYTES = 4_096;

function readDaemonLogTail(logPath: string, startOffset: number, maxBytes = DAEMON_EXIT_LOG_TAIL_BYTES): string {
  try {
    const size = statSync(logPath).size;
    if (size <= startOffset) {
      return '';
    }
    const length = Math.min(size - startOffset, maxBytes);
    const offset = size - length;
    const buffer = Buffer.alloc(length);
    const fd = openSync(logPath, 'r');
    try {
      const bytesRead = readSync(fd, buffer, 0, length, offset);
      return buffer.subarray(0, bytesRead).toString('utf8').trim();
    } finally {
      closeSync(fd);
    }
  } catch {
    return '';
  }
}

async function launchDaemon(
  argv: string[],
  stateDir: string,
  checkoutDir?: string,
  timeoutMs = DAEMON_STARTUP_TIMEOUT_MS,
): Promise<unknown> {
  const logsDir = join(stateDir, 'logs');
  mkdirSync(logsDir, { recursive: true, mode: 0o700 });
  const logPath = join(logsDir, 'dealerd.log');
  let startOffset = 0;
  try {
    startOffset = statSync(logPath).size;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw error;
    }
  }
  let child: ReturnType<typeof spawn>;
  const logFd = openSync(logPath, 'a', 0o600);
  try {
    child = spawn(
      process.execPath,
      ['--no-warnings', '--experimental-strip-types', daemonEntryPoint(checkoutDir), ...argv],
      {
        detached: true,
        stdio: ['ignore', logFd, logFd],
        env: { ...process.env, DEALER_STATE_DIR: stateDir, [DEALER_DETACHED_LAUNCH_ENV]: '1' },
      },
    );
  } finally {
    closeSync(logFd);
  }

  let exited = false;
  let exitError: Error | undefined;
  const exitController = new AbortController();
  const onError = (error: Error) => {
    if (exited) return;
    exited = true;
    exitError = error;
    exitController.abort();
  };
  const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
    if (exited) return;
    exited = true;
    const tail = readDaemonLogTail(logPath, startOffset);
    exitError = new Error(`Daemon exited ${code ?? signal}: ${tail}`);
    exitController.abort();
  };
  child.once('error', onError);
  child.once('exit', onExit);

  const socket = join(stateDir, 'control.sock');
  const deadline = Date.now() + timeoutMs;
  try {
    while (!exited) {
      const owner = liveDaemonOwner(stateDir);
      if (
        child.pid !== undefined &&
        existsSync(socket) &&
        (owner === undefined || owner.pid === child.pid)
      ) {
        const remaining = deadline - Date.now();
        if (remaining <= 0) {
          break;
        }
        try {
          const result = await rpc(socket, ['node', 'status', '--json'], {
            inactivityMs: Math.min(2_000, remaining),
          });
          if (exited) {
            break;
          }
          if (result.code !== 0) {
            throw new Error(result.stderr.join('\n') || `Daemon status exited ${result.code}`);
          }
          const status = JSON.parse(result.stdout.join(''));
          const statusPid = (status as { pid?: unknown } | null)?.pid;
          const matchesChild = typeof statusPid === 'number'
            ? statusPid === child.pid
            : liveDaemonOwner(stateDir)?.pid === child.pid;
          if (matchesChild) {
            return status;
          }
        } catch (error) {
          if (exited) {
            break;
          }
          const { code, statusCode } = error as NodeJS.ErrnoException & { statusCode?: number };
          const transient = (typeof code === 'string' && TRANSIENT_CONTROL_SOCKET_CODES.has(code)) || statusCode === 503;
          if (!transient) {
            throw error;
          }
        }
      }
      if (exited) {
        break;
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        break;
      }
      await waitForDaemonStateChange(stateDir, Math.min(250, remaining), exitController.signal);
    }
    if (exited) {
      throw exitError!;
    }
    try {
      child.kill();
    } catch {
      // Child already exited.
    }
    throw new Error('Daemon startup timed out');
  } finally {
    child.off('error', onError);
    child.off('exit', onExit);
    child.unref();
  }
}

type DaemonProbe = 'live' | 'absent' | 'stale_recovered';

/**
 * A control socket file alone is not proof of a live daemon: a process killed without a
 * graceful shutdown leaves it behind. Probe the listener only while no lock owner is live,
 * and treat connection refusal as stale residue.
 */
async function probeDaemonState(stateDir: string): Promise<DaemonProbe> {
  if (liveDaemonOwner(stateDir)) {
    return 'live';
  }
  const socket = join(stateDir, 'control.sock');
  if (!existsSync(socket)) {
    return 'absent';
  }
  try {
    await rpc(socket, ['node', 'status', '--json'], { inactivityMs: 1_000 });
    return 'live';
  } catch {
    rmSync(socket, { force: true });
    return 'stale_recovered';
  }
}

/**
 * A supervisor such as `launchd` (`KeepAlive`) starts a replacement daemon the instant the
 * target exits, so a live listener is not proof that the shutdown is still pending. Track
 * the target incarnation by identity: the shutdown is complete once the listener is gone or
 * the lock owner is a different incarnation than the one asked to stop.
 */
async function waitForDaemonStopped(
  stateDir: string,
  targetInstanceId?: string,
  targetPid?: number,
  timeoutMs = 20_000,
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if ((await probeDaemonState(stateDir)) !== 'live') {
      return true;
    }
    const current = liveDaemonOwner(stateDir);
    const replaced = current !== undefined && (targetInstanceId
      ? current.instanceId !== targetInstanceId
      : targetPid !== undefined && current.pid !== targetPid);
    if (replaced) {
      return true;
    }
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  return false;
}

export async function stopDaemonIfRunning(
  stateDir: string,
  options: { force?: boolean; hold?: boolean } = {},
): Promise<{
  running: boolean;
  stopped: boolean;
  pid?: number;
  respawned?: boolean;
  deferred?: boolean;
  supervised?: boolean;
  held?: boolean;
  drainCommitted?: boolean;
  busy?: { dispatches: number; wakeups: number; controlRequests: number };
}> {
  const probe = await probeDaemonState(stateDir);
  if (probe === 'absent') {
    return { running: false, stopped: false };
  }
  if (probe === 'stale_recovered') {
    return { running: false, stopped: true };
  }
  // Capture the incarnation being shut down before asking it to stop; the RPC pid is only
  // a fallback witness when the lock owner could not be read.
  const targetOwner = liveDaemonOwner(stateDir);
  const targetInstanceId = targetOwner?.instanceId;
  let pid: number | undefined = targetOwner?.pid;
  // Custody only counts when the fingerprint record belongs to the same incarnation as the
  // lock owner; a stale record must never route the restart to a supervisor that is not there.
  const targetRecord = liveDaemonFingerprint(stateDir);
  let supervised = targetRecord?.supervised === true;
  let targetAlreadyStopped = false;
  let drainDeferred = false;
  let drainCommitted = false;
  let held = false;
  let busy: { dispatches: number; wakeups: number; controlRequests: number } | undefined;
  try {
    // The daemon answers only after its own drain decision, which can take several seconds;
    // /cli-stream keepalives reset this inactivity window while it drains.
    const downArgs = options.hold === true ? ['node', 'down', '--hold', '--json'] : ['node', 'down', '--json'];
    const result = await rpc(join(stateDir, 'control.sock'), downArgs, {
      inactivityMs: 20_000,
      totalTimeoutMs: DEFAULT_RPC_TOTAL_TIMEOUT_MS,
      ...(targetInstanceId ? { expectedInstance: targetInstanceId } : {}),
    });
    const parsed = JSON.parse(result.stdout.join('') || '{}');
    if (parsed.instanceMismatch === true) {
      // The socket is served by another incarnation, so the captured target already stopped
      // and the replacement must never honor this shutdown.
      targetAlreadyStopped = true;
    } else {
      if (typeof parsed.supervised === 'boolean') {
        supervised = parsed.supervised;
      }
      if (parsed.stopping === true) {
        drainCommitted = true;
      }
      if (parsed.deferred === true) {
        drainDeferred = true;
        if (parsed.busy && typeof parsed.busy === 'object') {
          busy = parsed.busy as { dispatches: number; wakeups: number; controlRequests: number };
        }
      }
      if (parsed.held === true) {
        held = true;
      }
      if (typeof parsed.pid === 'number') {
        pid = parsed.pid;
      }
    }
  } catch (error) {
    // A 503 ("Daemon is draining") proves the target incarnation already committed to draining;
    // socket disconnects or RPC timeouts leave drainCommitted false.
    if ((error as { statusCode?: number } | null)?.statusCode === 503) {
      drainCommitted = true;
    }
  }
  if (drainDeferred && !options.force) {
    // The daemon reported that its drain could not quiesce and it is still serving. Waiting
    // for a shutdown it never committed to only fabricates a deferral.
    return {
      running: true,
      stopped: false,
      ...(pid ? { pid } : {}),
      deferred: true,
      ...(busy ? { busy } : {}),
    };
  }
  // A deferred drain under --force never committed to a graceful stop: skip that wait and
  // escalate immediately against the verified incarnation.
  let stopped = targetAlreadyStopped || (!drainDeferred && await waitForDaemonStopped(
    stateDir,
    targetInstanceId,
    pid,
    DAEMON_STARTUP_TIMEOUT_MS,
  ));
  if (!stopped && options.force) {
    const owner = liveDaemonOwner(stateDir);
    // Escalate only against the exact incarnation captured before the shutdown request: a
    // live owner without that identity may be a supervisor-started replacement (or an
    // unreadable record), so force must leave it serving rather than guess by pid.
    if (owner && targetOwner && targetOwner.instanceId !== '' && owner.instanceId === targetOwner.instanceId) {
      try {
        process.kill(owner.pid, 'SIGTERM');
      } catch { /* exited */ }
      stopped = await waitForDaemonStopped(stateDir, targetOwner.instanceId, owner.pid, 5_000);
      if (!stopped) {
        // Re-verify the lock owner still matches the exact incarnation before escalating to
        // SIGKILL so a supervisor-respawned replacement or recycled PID can never be killed.
        const stillOwner = liveDaemonOwner(stateDir);
        if (stillOwner && stillOwner.instanceId === targetOwner.instanceId) {
          try {
            process.kill(stillOwner.pid, 'SIGKILL');
          } catch { /* exited */ }
          stopped = await waitForDaemonStopped(stateDir, targetOwner.instanceId, stillOwner.pid, 5_000);
        } else if (stillOwner !== undefined || (await probeDaemonState(stateDir)) !== 'live') {
          stopped = true;
        }
      }
    }
  }
  const stillRunning = stopped ? (await probeDaemonState(stateDir)) === 'live' : true;
  return {
    running: stillRunning,
    stopped,
    ...(pid ? { pid } : {}),
    ...(stopped && stillRunning ? { respawned: true } : {}),
    ...(supervised ? { supervised: true } : {}),
    ...(held && stopped && !stillRunning ? { held: true } : {}),
    ...(drainCommitted ? { drainCommitted: true } : {}),
  };
}

type DaemonStatusProbe =
  | { state: 'not-ready' }
  /** The socket answered, but as a runtime that does not match the expected fingerprint. */
  | { state: 'mismatch' }
  | { state: 'ready'; status: unknown };

/** Connection-level failures that only mean the control socket is not accepting requests yet. */
const TRANSIENT_CONTROL_SOCKET_CODES = new Set(['ENOENT', 'ECONNREFUSED', 'ECONNRESET', 'EPIPE']);

/**
 * A live lock owner is not yet a usable daemon: it loads plugins and mounts networks before it
 * starts serving `control.sock`. Only a status answer carrying the expected fingerprint proves
 * that cold start finished; a socket answered by another fingerprint is a draining predecessor,
 * not the daemon this caller is waiting for. A listener that is still coming up is the only
 * failure treated as not-ready: malformed responses and daemon-reported errors surface as-is.
 */
async function probeMatchingDaemonStatus(
  stateDir: string,
  expectedFingerprint: string,
): Promise<DaemonStatusProbe> {
  const socket = join(stateDir, 'control.sock');
  if (!existsSync(socket)) {
    return { state: 'not-ready' };
  }
  let result: { code: number; stdout: string[]; stderr: string[] };
  try {
    result = await rpc(socket, ['node', 'status', '--json'], { inactivityMs: 2_000 });
  } catch (error) {
    const { code, statusCode } = error as NodeJS.ErrnoException & { statusCode?: number };
    // A draining predecessor answers 503 (`Daemon is draining`) until it exits; that is a
    // readiness signal, not a failure. Every other daemon-reported status still surfaces.
    if ((typeof code === 'string' && TRANSIENT_CONTROL_SOCKET_CODES.has(code)) || statusCode === 503) {
      return { state: 'not-ready' };
    }
    throw error;
  }
  if (result.code !== 0) {
    throw new Error(result.stderr.join('\n') || `Daemon status exited ${result.code}`);
  }
  const status = JSON.parse(result.stdout.join(''));
  return status.runtimeFingerprint === expectedFingerprint
    ? { state: 'ready', status }
    : { state: 'mismatch' };
}

/**
 * The state directory is the authoritative source of startup events: the daemon creates
 * `control.sock` only once it is serving, and releases `runtime.lock` only when it stops. Wake
 * on either change instead of polling; the bounded fallback covers only a missed watch event.
 */
function waitForDaemonStateChange(stateDir: string, timeoutMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted || timeoutMs <= 0) {
    return Promise.resolve();
  }
  return new Promise(resolve => {
    let watcher: ReturnType<typeof watch> | undefined;
    let settled = false;
    const finish = () => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      watcher?.close();
      resolve();
    };
    const timer = setTimeout(finish, timeoutMs);
    signal?.addEventListener('abort', finish, { once: true });
    try {
      watcher = watch(stateDir, { persistent: false }, (event, filename) => {
        if (filename === null || filename === 'control.sock' || filename.startsWith('runtime.lock')) {
          finish();
        }
      });
      watcher.on('error', finish);
      watcher.unref();
    } catch {
      // Watching is unavailable; the bounded wake-up still releases the wait.
    }
  });
}

/**
 * Wait for the daemon that currently owns the state directory to finish starting. A supervisor
 * replacement claims the lock immediately but needs real time before the control socket
 * appears; spawning a second process in that window only collides with the owner. Give the live
 * owner the same budget as a fresh `launchDaemon`, and leave early when the owner dies.
 */
async function waitForOwnedDaemonReady(
  stateDir: string,
  expectedFingerprint: string,
  timeoutMs = DAEMON_STARTUP_TIMEOUT_MS,
): Promise<unknown | undefined> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline && liveDaemonOwner(stateDir)) {
    const probe = await probeMatchingDaemonStatus(stateDir, expectedFingerprint);
    if (probe.state === 'ready') {
      return probe.status;
    }
    if (probe.state === 'mismatch') {
      // The socket belongs to a different runtime; waiting cannot turn it into ours.
      return undefined;
    }
    await waitForDaemonStateChange(stateDir, Math.min(1_000, Math.max(0, deadline - Date.now())));
  }
  const final = await probeMatchingDaemonStatus(stateDir, expectedFingerprint);
  return final.state === 'ready' ? final.status : undefined;
}

/**
 * Wait out the ownerless gap a supervised cold respawn leaves behind, so the caller never
 * spawns a detached daemon that would steal the lock the supervisor is about to claim. A
 * replacement that already serves is adopted here; once a live lock owner appears (or the
 * bounded gap elapses) this returns `undefined`, and the single readiness wait in
 * `ensureDaemonRunning` owns the cold start without stacking a second startup budget.
 */
async function waitForSupervisorReplacement(
  stateDir: string,
  expectedFingerprint: string,
  supervisorWaitMs: number,
): Promise<unknown | undefined> {
  const deadline = Date.now() + supervisorWaitMs;
  while (!liveDaemonOwner(stateDir) && Date.now() < deadline) {
    // A replacement can serve before its lock record is visible; adopt a matching socket too.
    const probe = await probeMatchingDaemonStatus(stateDir, expectedFingerprint);
    if (probe.state === 'ready') {
      return probe.status;
    }
    if (probe.state === 'mismatch') {
      // Another runtime serves this socket; no supervisor replacement can turn it into ours.
      return undefined;
    }
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      break;
    }
    await waitForDaemonStateChange(stateDir, Math.min(1_000, remaining));
  }
  return undefined;
}

async function waitForSupervisedDaemonReady(
  stateDir: string,
  checkoutDir?: string,
  timeoutMs = DAEMON_STARTUP_TIMEOUT_MS,
): Promise<unknown | undefined> {
  const expectedFingerprint = computeRuntimeFingerprint(stateDir, resolveCanonicalCheckoutDir({ checkoutDir }));
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const probe = await probeMatchingDaemonStatus(stateDir, expectedFingerprint);
    if (probe.state === 'ready') {
      const status = probe.status as { supervised?: unknown } | null;
      if (status?.supervised === true) {
        return probe.status;
      }
    }
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      break;
    }
    await waitForDaemonStateChange(stateDir, Math.min(250, remaining));
  }
  const final = await probeMatchingDaemonStatus(stateDir, expectedFingerprint);
  if (final.state === 'ready' && (final.status as { supervised?: unknown } | null)?.supervised === true) {
    return final.status;
  }
  return undefined;
}

function defaultServiceHooks(): DealerServiceLifecycleHooks {
  return {
    stopDaemon: (dir, opts) => stopDaemonIfRunning(dir, opts),
    waitForStopped: (dir, timeoutMs) => waitForDaemonStopped(dir, undefined, undefined, timeoutMs),
    waitForReady: (dir, checkoutDir, timeoutMs) => waitForSupervisedDaemonReady(dir, checkoutDir, timeoutMs),
    cleanupStaleState: async dir => {
      await probeDaemonState(dir);
    },
    readLogTail: logPath => readDaemonLogTail(logPath, 0),
  };
}

export async function ensureDaemonRunning(
  stateDir: string,
  checkoutDir?: string,
  options: { supervisorWaitMs?: number; startupTimeoutMs?: number } = {},
): Promise<unknown> {
  // The fingerprint hashes the whole code tree; compute it once so the readiness wait never
  // re-reads it while a cold start is still loading plugins and mounting networks.
  const expectedFingerprint = computeRuntimeFingerprint(stateDir, checkoutDir);
  const startupTimeoutMs = options.startupTimeoutMs ?? DAEMON_STARTUP_TIMEOUT_MS;
  if (options.supervisorWaitMs !== undefined && options.supervisorWaitMs > 0) {
    const adopted = await waitForSupervisorReplacement(
      stateDir,
      expectedFingerprint,
      options.supervisorWaitMs,
    );
    if (adopted !== undefined) {
      return adopted;
    }
  }
  const ready = await waitForOwnedDaemonReady(stateDir, expectedFingerprint, startupTimeoutMs);
  if (ready) {
    return ready;
  }
  if (!liveDaemonOwner(stateDir)) {
    const managed = await startManagedServiceIfPresent(
      { stateDir, startupTimeoutMs },
      defaultServiceHooks(),
      { requestedCheckoutDir: checkoutDir },
    );
    if (managed.managed) {
      return managed.status;
    }
  }
  try {
    return await launchDaemon([], stateDir, checkoutDir, startupTimeoutMs);
  } catch (error) {
    // A supervisor such as launchd may have claimed the lock between the readiness check and
    // the spawn; wait for that live owner to finish serving instead of failing on the
    // duplicate process's `State directory already owned`.
    const concurrent = await waitForOwnedDaemonReady(stateDir, expectedFingerprint, startupTimeoutMs);
    if (concurrent) {
      return concurrent;
    }
    throw error;
  }
}

/** Covers `launchd`'s default 10s `ThrottleInterval` between a job's exit and its respawn. */
const SUPERVISOR_RESPAWN_TIMEOUT_MS = 12_000;

export async function restartDaemon(
  stateDir: string,
  options: { force?: boolean; checkoutDir?: string; supervisorWaitMs?: number; startupTimeoutMs?: number } = {},
): Promise<unknown> {
  if (options.checkoutDir !== undefined && !existsSync(daemonEntryPoint(options.checkoutDir))) {
    throw new Error(`Cannot restart daemon: missing ${daemonEntryPoint(options.checkoutDir)}`);
  }
  const stopped = await stopDaemonIfRunning(stateDir, options);
  if (!stopped.stopped && stopped.running) {
    // Only a drain the daemon itself deferred leaves it serving and is reported as deferred.
    if (stopped.deferred === true) {
      return { ...stopped, restarted: false, deferred: true };
    }
    if (options.force) {
      throw new Error('Forced daemon shutdown failed; daemon is still running');
    }
    if (stopped.drainCommitted) {
      throw new Error('Daemon shutdown timed out after drain completed');
    }
    throw new Error('Daemon shutdown failed before drain completed');
  }
  // A supervisor that already started a replacement counts as a completed stop, so confirm
  // that live instance instead of reporting a false deferral for the incarnation that exited.
  const supervisorWaitMs = stopped.supervised === true
    ? options.supervisorWaitMs ?? SUPERVISOR_RESPAWN_TIMEOUT_MS
    : 0;
  return ensureDaemonRunning(stateDir, options.checkoutDir, {
    supervisorWaitMs,
    ...(options.startupTimeoutMs !== undefined ? { startupTimeoutMs: options.startupTimeoutMs } : {}),
  });
}

function positiveInteger(value: unknown, flag: string): number | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== 'string' || !/^[1-9]\d*$/.test(value)) {
    throw new Error(`${flag} must be a positive integer`);
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) {
    throw new Error(`${flag} must be a positive integer`);
  }
  return parsed;
}

async function runInboxCommand(
  store: MailboxStore | undefined,
  action: string | undefined,
  target: string | undefined,
  v: Record<string, any>,
  signal?: AbortSignal,
) {
  const command = action ?? 'list';
  const caller = resolveCallerOrcaBinding(v);
  const mailboxId = (v.mailbox as string | undefined) ?? caller?.mailboxId;
  const checkOnlyFlags =
    v.ack !== undefined || v.peek === true || v.wait === true || v['timeout-ms'] !== undefined;
  if (command === 'check') {
    if (v.peek === true && v.ack !== undefined) throw new Error('--peek cannot be combined with --ack');
    const timeoutMs = positiveInteger(v['timeout-ms'], '--timeout-ms');
    if (timeoutMs !== undefined && v.wait !== true) throw new Error('--timeout-ms requires --wait');
    const targetMailbox = normalizeMailboxId(mailboxId ?? 'default');
    if (store && v.peek !== true && (v.ack === undefined || store.resolveLeaseMailbox(String(v.ack)) === targetMailbox)) {
      reconcileCallerOrcaWakeTarget(store, targetMailbox, caller, { requireBoundOwner: true });
    }
    const checkOptions = {
      ...(mailboxId !== undefined ? { mailboxId } : {}),
      ...(v.ack !== undefined ? { ackLeaseId: String(v.ack) } : {}),
      ...(v.peek === true ? { peek: true } : {}),
    };
    if (v.wait === true) {
      return MailboxStore.waitForMail(store, {
        ...checkOptions,
        ...(timeoutMs !== undefined ? { timeoutMs } : {}),
        ...(signal !== undefined ? { signal } : {}),
      });
    }
    return store?.check(checkOptions) ?? {
      mailboxId: targetMailbox, deliveryId: null, redelivered: false, newerQueuedCount: 0, items: [],
    };
  }
  if (command === 'ack') {
    if (!store) throw new Error('Mailbox is unavailable for acknowledgement');
    if (checkOnlyFlags) {
      throw new Error('--ack, --peek, --wait and --timeout-ms are only valid with inbox check');
    }
    if (v.all === true) {
      throw new Error('--all is only valid with inbox list');
    }
    const deliveryId = required(target ?? v.lease ?? v.ack, 'delivery-id');
    const explicitMailbox = v.mailbox as string | undefined;
    const leaseMailbox = store.resolveLeaseMailbox(deliveryId);
    const targetAckMailbox = explicitMailbox !== undefined ? normalizeMailboxId(explicitMailbox) : leaseMailbox;
    if (targetAckMailbox !== undefined && leaseMailbox === targetAckMailbox) {
      reconcileCallerOrcaWakeTarget(store, targetAckMailbox, caller, { requireBoundOwner: true });
    }
    return store.ack(deliveryId, explicitMailbox);
  }
  if (command === 'list') {
    if (checkOnlyFlags) {
      throw new Error('--ack, --peek, --wait and --timeout-ms are only valid with inbox check');
    }
    const limit = positiveInteger(v.limit, '--limit');
    return store?.list({
      ...(mailboxId !== undefined ? { mailboxId } : {}),
      ...(v.all === true || v['include-acked'] === true ? { includeAcked: true } : {}),
      ...(limit !== undefined ? { limit } : {}),
    }) ?? {
      ...(mailboxId !== undefined ? { mailboxId: normalizeMailboxId(mailboxId) } : {}),
      totalCount: 0, queuedCount: 0, leasedCount: 0, ackedCount: 0, items: [],
    };
  }
  throw new Error(`Unknown inbox command: ${String(action)}`);
}

function payloadFromBody(body: string): Record<string, unknown> {
  try {
    const parsed = JSON.parse(body);
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed
      : { value: parsed };
  } catch {
    return {};
  }
}

function readSavedConfig(stateDir: string): Partial<RuntimeConfig> {
  const file = join(stateDir, 'config.json');
  return existsSync(file) ? JSON.parse(readFileSync(file, 'utf8')) : {};
}

async function ledgersFor(options: DealerCliOptions, stateDir: string, readOnly: boolean, config?: Partial<RuntimeConfig>) {
  if (options.runtime) {
    await options.runtime.start();
    return { mailbox: options.runtime.mailbox, outbox: options.runtime.outbox };
  }
  const savedConfig = config ?? readSavedConfig(stateDir);
  const legacyInboxPath = savedConfig.executorConfig?.inbox?.inboxPath;
  return readOnly
    ? { mailbox: openStateMailboxSnapshot(stateDir, legacyInboxPath), outbox: undefined }
    : openStateLedgers(stateDir, legacyInboxPath, () => savedConfig.larkNotify);
}

function replyTargetOrThrow(
  store: MailboxStore,
  messageId: string,
  networkId?: string,
): ResolvedReplyTarget {
  const route = store.resolveReplyTarget(messageId, networkId);
  if (!route) {
    throw new Error(`Unknown message or thread: ${messageId}`);
  }
  if (!route.peerNodeId) {
    throw new Error(`No reply route for: ${messageId}`);
  }
  return route;
}

type CallerOrcaBinding = CallerOrcaIdentity;

function resolveCallerOrcaBinding(v: Record<string, any>): CallerOrcaBinding | undefined {
  const terminalHandle = typeof v['terminal-handle'] === 'string' && v['terminal-handle'].trim()
    ? v['terminal-handle'].trim() : undefined;
  const paneKey = v['pane-key']?.trim() || undefined;
  const orcaSessionId =
    normalizeOrcaSessionId(typeof v['orca-session-id'] === 'string' ? v['orca-session-id'] : undefined) ??
    extractOrcaSessionIdFromPaneKey(paneKey);
  const worktreeId = normalizeOrcaWorktreeId(typeof v['worktree-id'] === 'string' ? v['worktree-id'] : undefined);
  const explicitPath = typeof v['workspace-path'] === 'string' && v['workspace-path'].trim()
    ? resolve(v['workspace-path'].trim()) : undefined;
  const suffixPath = worktreeId?.includes('::') ? worktreeId.slice(worktreeId.indexOf('::') + 2) : undefined;
  const workspacePath = explicitPath ?? (suffixPath ? resolve(suffixPath) : undefined);
  if (!terminalHandle && !orcaSessionId && !worktreeId && !workspacePath) return undefined;
  const mailboxId = workspacePath ? `worktree:${basename(workspacePath)}`
    : worktreeId ? `worktree:${basename(worktreeId)}`
      : terminalHandle ? `terminal:${terminalHandle}` : orcaChatMailboxId(orcaSessionId!);
  const agent = v['caller-agent'];
  if (agent !== undefined && !['antigravity', 'claude', 'codex'].includes(agent)) throw new Error('Invalid caller agent');
  return {
    mailboxId, terminalHandle, orcaSessionId, worktreeId, workspacePath, agent,
    paneKey,
    sessionId: v['caller-session-id']?.trim() || undefined,
  };
}

function bindCallerWakeTarget(store: MailboxStore, mailboxId: string, caller: CallerOrcaBinding | undefined): void {
  reconcileCallerOrcaWakeTarget(store, mailboxId, caller);
}

function settlementOutcome(value: unknown): SettlementOutcome {
  if (value === 'succeeded' || value === 'failed' || value === 'cancelled') {
    return value;
  }
  throw new Error('Required: --outcome succeeded|failed|cancelled');
}

function runThreadCommand(
  store: MailboxStore | undefined,
  action: string | undefined,
  target: string | undefined,
  v: Record<string, any>,
  outbox?: OutboxStore,
) {
  if (action === 'list') {
    return store?.listThreads({ kind: v.topic, state: v.state, limit: v.limit === undefined ? undefined : Number(v.limit) }) ?? [];
  }
  if (action === 'prune') {
    const id = required(target, 'message-id');
    const existingOutbox = outbox?.get(id);
    // A queued or delivered obligation still owns the message: pruning its reverse route
    // would silently break redrive receipts and thread replay until an operator overrides.
    if (
      existingOutbox &&
      (existingOutbox.status === 'queued' || existingOutbox.status === 'delivered') &&
      v.force !== true
    ) {
      throw new Error(
        `Refusing to prune outbound thread record ${id} while outbox status is ${existingOutbox.status}; pass --force to override`,
      );
    }
    const pruned = store?.pruneOutboundThreadRecord(id);
    if (!pruned) {
      throw new Error(`Outbound thread record not found: ${id}`);
    }
    return { ok: true, ...pruned };
  }
  if (action !== 'show') {
    throw new Error('Unknown thread command; use thread show|list|prune');
  }
  const id = required(target, 'thread-id');
  if (!store) return null;
  const records = store.listThreadRecords(id);
  if (!records.length) {
    throw new Error(`Unknown thread: ${id}`);
  }
  const rank: Record<'open' | 'replied' | 'settled', number> = {
    open: 0,
    replied: 1,
    settled: 2,
  };
  let state: 'open' | 'replied' | 'settled' = 'open';
  for (const record of records) {
    if (rank[record.state] > rank[state]) {
      state = record.state;
    }
  }
  const settlement = records.filter(record => record.settlement !== undefined).at(-1)
    ?.settlement;
  return {
    threadId: records[0].threadId,
    state,
    ...(settlement ? { settlement } : {}),
    records,
    messages: records,
    envelopes: records.map(record => record.envelope).filter(Boolean),
  };
}

/**
 * Non-blocking session control: ask/reply/settle all return as soon as the signed envelope is
 * dispatched. Replies wake the caller's mailbox through the durable wake target, not a wait loop.
 */
async function runSessionCommand(
  runtime: DealerNodeRuntime,
  group: 'ask' | 'reply' | 'settle',
  positional: string | undefined,
  v: Record<string, any>,
  caller?: CallerOrcaBinding,
) {
  const store = runtime.mailbox;
  const callerMailboxFlag =
    typeof v.mailbox === 'string' && v.mailbox ? String(v.mailbox) : undefined;
  const pinReplyMailbox = (localMailbox = 'default'): string => pinOrcaTerminalSessionMailbox(
    store,
    callerMailboxFlag ?? (localMailbox !== 'default' ? localMailbox : caller?.mailboxId ?? 'default'),
    caller?.terminalHandle,
    {
      inferredCallerMailboxId: callerMailboxFlag === undefined ? caller?.mailboxId : undefined,
      orcaSessionId: caller?.orcaSessionId,
    },
  );
  const ackId = typeof v.ack === 'string' && v.ack ? String(v.ack) : undefined;
  // The caller's inbound lease is burned only after the outbound send actually committed
  // (a live handoff or a durable outbox obligation). A preflight rejects an unknown lease
  // before any byte is sent, and a throwing or terminally rejected send leaves the lease
  // intact so the caller can retry without losing the inbound batch.
  const assertAckLease = (): void => {
    if (ackId) {
      store.assertAckableLease(ackId, callerMailboxFlag);
    }
  };
  // The returned `acked` is the caller's observable lease outcome: absent when no lease was
  // passed, true only after the durable commit burned it, false when every receipt was a
  // terminal failure and the lease was deliberately preserved for a retry.
  const ackCommittedSend = (receipts: readonly DeliveryReceipt[]): boolean | undefined => {
    if (!ackId) {
      return undefined;
    }
    const committed =
      receipts.length === 0 ||
      receipts.some(
        receipt =>
          isConfirmedHandoffReceipt(receipt, { allowQueued: true }) ||
          !isTerminalDeliveryFailure(receipt),
      );
    if (!committed) {
      return false;
    }
    store.ack(ackId, callerMailboxFlag);
    return true;
  };

  if (group === 'ask') {
    const replyTo = typeof v['reply-to'] === 'string' && v['reply-to']
      ? String(v['reply-to'])
      : undefined;
    if (replyTo !== undefined) {
      const route = replyTargetOrThrow(
        store,
        replyTo,
        typeof v.network === 'string' && v.network ? String(v.network) : undefined,
      );
      const replyMailbox = pinReplyMailbox(route.localMailbox);
      bindCallerWakeTarget(store, replyMailbox, caller);
      assertAckLease();
      const body = required(v.body, '--body');
      const targetMailbox =
        typeof v['target-mailbox'] === 'string' && v['target-mailbox']
          ? String(v['target-mailbox'])
          : route.targetMailbox;
      const emitted = await runtime.emitter.emit({
        networkId: typeof v.network === 'string' && v.network ? String(v.network) : route.networkId,
        kind: typeof v.topic === 'string' && v.topic ? String(v.topic) : route.kind,
        subject:
          typeof v.subject === 'string' && v.subject
            ? String(v.subject)
            : `Question: ${route.subject}`,
        body,
        payload: {},
        replyToId: replyTo,
        traceId: route.traceId,
        routing: { mode: 'unicast', targets: [route.peerNodeId], topic: route.kind },
        semantic: {
          type: 'question',
          threadId: route.threadId,
          targetMailbox,
          replyMailbox,
        },
        filePaths: v.attach as string[] | undefined,
      });
      const acked = ackCommittedSend(emitted.receipts);
      return {
        questionId: emitted.messageId,
        threadId: route.threadId,
        targetNodeId: route.peerNodeId,
        targetMailbox,
        replyMailbox,
        receipts: emitted.receipts,
        next:
          summarizeNextStep('ask', emitted.receipts) ??
          'End your turn now; Dealer will wake this mailbox when the reply arrives.',
        ...(acked !== undefined ? { acked } : {}),
      };
    }
    const networkId = required(v.network, '--network');
    const topic = typeof v.topic === 'string' && v.topic ? v.topic : 'collab.question.v1';
    const body = required(v.body, '--body');
    if (Boolean(v.to) === Boolean(v['auto-route'])) {
      throw new Error('Choose exactly one of --to or --auto-route');
    }
    assertAckLease();
    const replyMailbox = pinReplyMailbox();
    bindCallerWakeTarget(store, replyMailbox, caller);
    const targetMailbox =
      typeof v['target-mailbox'] === 'string' && v['target-mailbox']
        ? String(v['target-mailbox'])
        : undefined;
    const emitted = await runtime.emitter.emit({
      networkId,
      kind: topic,
      subject:
        typeof v.subject === 'string' && v.subject ? String(v.subject) : `Question: ${topic}`,
      body,
      payload: {},
      routing: {
        mode: v['auto-route'] ? 'auto' : 'unicast',
        ...(v.to ? { targets: [String(v.to)] } : {}),
        topic,
      },
      semantic: {
        type: 'question',
        ...(targetMailbox ? { targetMailbox } : {}),
        ...(replyMailbox !== 'default' ? { replyMailbox } : {}),
      },
      filePaths: v.attach as string[] | undefined,
    });
    const acked = ackCommittedSend(emitted.receipts);
    const firstReceipt = emitted.receipts[0];
    return {
      questionId: emitted.messageId,
      threadId: emitted.messageId,
      // A queued offline receipt is signed by the local outbox, not the target; report the
      // resolved target when known, otherwise null until redrive resolves the selector.
      targetNodeId:
        isDurableOutboxReceipt(firstReceipt)
          ? ((firstReceipt.executionReceipt?.targetNodeId as string | undefined) ?? null)
          : firstReceipt?.fromNodeId,
      targetMailbox: targetMailbox ?? 'default',
      replyMailbox,
      receipts: emitted.receipts,
      next:
        summarizeNextStep('ask', emitted.receipts) ??
        'End your turn now; Dealer will wake this mailbox when the reply arrives.',
      ...(acked !== undefined ? { acked } : {}),
    };
  }

  const messageId = required(positional, 'message-id');
  const route = replyTargetOrThrow(store, messageId);
  const replyMailbox = pinReplyMailbox(route.localMailbox);
  bindCallerWakeTarget(store, replyMailbox, caller);
  assertAckLease();

  if (group === 'reply') {
    const body = required(v.body, '--body');
    const emitted = await runtime.emitter.emit({
      networkId: route.networkId,
      kind: route.kind,
      subject:
        typeof v.subject === 'string' && v.subject
          ? String(v.subject)
          : `Re: ${route.subject}`,
      body,
      payload: {},
      replyToId: messageId,
      traceId: route.traceId,
      routing: { mode: 'unicast', targets: [route.peerNodeId], topic: route.kind },
      semantic: {
        type: 'reply',
        threadId: route.threadId,
        targetMailbox: route.targetMailbox,
        replyMailbox,
      },
      filePaths: v.attach as string[] | undefined,
    });
    const acked = ackCommittedSend(emitted.receipts);
    const queuedNextStep = summarizeNextStep('reply', emitted.receipts);
    return {
      replyId: emitted.messageId,
      threadId: route.threadId,
      targetNodeId: route.peerNodeId,
      targetMailbox: route.targetMailbox,
      replyMailbox,
      receipts: emitted.receipts,
      ...(queuedNextStep !== undefined ? { next: queuedNextStep } : {}),
      ...(acked !== undefined ? { acked } : {}),
    };
  }

  const outcome = settlementOutcome(v.outcome);
  const summary = required(
    typeof v.summary === 'string' && v.summary ? v.summary : v.body,
    '--summary',
  );
  const emitted = await runtime.emitter.emit({
    networkId: route.networkId,
    kind: route.kind,
    subject:
      typeof v.subject === 'string' && v.subject
        ? String(v.subject)
        : `[${outcome}] ${route.subject}`,
    body: summary,
    payload: { summary, outcome, settledMessageId: messageId },
    replyToId: messageId,
    traceId: route.traceId,
    routing: { mode: 'unicast', targets: [route.peerNodeId], topic: route.kind },
    semantic: {
      type: 'settle',
      threadId: route.threadId,
      targetMailbox: route.targetMailbox,
      replyMailbox,
      outcome,
    },
    filePaths: v.attach as string[] | undefined,
  });
  const acked = ackCommittedSend(emitted.receipts);
  const queuedNextStep = summarizeNextStep('settle', emitted.receipts);
  return {
    settlementId: emitted.messageId,
    threadId: route.threadId,
    outcome,
    targetNodeId: route.peerNodeId,
    targetMailbox: route.targetMailbox,
    receipts: emitted.receipts,
    ...(queuedNextStep !== undefined ? { next: queuedNextStep } : {}),
    ...(acked !== undefined ? { acked } : {}),
  };
}

function checkForBackgroundUpdate(stateDir: string, stderr: (line: string) => void): void {
  try {
    maybeTriggerBackgroundAutoUpdate({ stateDir });
  } catch (error) {
    stderr(JSON.stringify({ warning: `Unable to check for a background self-update: ${String(error)}` }));
  }
}

export async function runDealerCli(argv: string[], options: DealerCliOptions = {}): Promise<number> {
  const stdout = options.stdout ?? console.log;
  const stderr = options.stderr ?? console.error;
  let owned: DealerNodeRuntime | undefined;
  let offlineMailbox: MailboxStore | undefined;
  let updateStateDir: string | undefined;
  // An ephemeral CLI runtime exits with this command; queued mail needs the daemon's
  // background redrive to survive that exit.
  let queuedForRedrive = false;
  try {
    const { values: v, positionals: p } = parse(argv);
    const [group, action] = p;
    if (v.help === true || group === 'help') {
      stdout(JSON.stringify({
        ok: true,
        usage: 'dealer <send|reply|ask|settle|inbox|queue|thread|outbox|peers|network|gate|worktree|node|service|project|setup|route|source> [options]',
        commands: {
          send: 'dealer send --network <id> --topic <topic> (--to <node> | --auto-route) --subject <text> --body <text> [--thread <id>] [--idempotency-key <key>] [--attach <path>] [--json]',
          reply: 'dealer reply <messageId> --body <text> [--ack <leaseId>] [--attach <path>] [--json]',
          ask: 'dealer ask <messageId> --body <text> [--ack <leaseId>] [--json]',
          settle: 'dealer settle <messageId> --outcome <succeeded|failed|cancelled> --summary <text> [--ack <leaseId>] [--json]',
          inbox: 'dealer inbox <check|ack|list> [--mailbox <id>] [--lease <leaseId>] [--include-acked] [--json]',
          queue: QUEUE_USAGE,
          service: SERVICE_USAGE,
          thread: 'dealer thread <show|list|prune> [<threadId>] [--force] [--json]',
          outbox: 'dealer outbox <list|flush|requeue|drop> [--network <id>] [--status queued|delivered|failed|all] [--id <messageId>] [--node <nodeId>] [--reason <text>] [--force] [--json]',
          peers: 'dealer peers <list|resolve|prune> [--network <id>] [--node <nodeId>] [--unreachable] [--json]',
          network: 'dealer network <mount|unmount|list|invite|default> [<networkId>] [on|off] [--default-for-member] [--json]',
          gate: 'dealer gate <mode|list|approve|reject|drain|trusted|trust|untrust> [<target>] [--network <id>] [--trust-sender] [--reason <text>] [--json]',
          source: 'dealer source <add|list|wake> [<name>] [--json]',
        },
      }, null, v.json ? undefined : 2));
      return 0;
    }
    const stateDir = resolve(options.stateDir ?? defaultStateDir());
    const readOnlyInbox = group === 'inbox' && (action === undefined || action === 'list' || (action === 'check' && v.peek === true));
    const readOnlyThread = group === 'thread' && (action === 'list' || action === 'show');
    const readOnlyGate = group === 'gate' && action === 'trusted';
    const observesMailbox = readOnlyInbox || readOnlyThread || (group === 'queue' && action === 'status') || (group === 'node' && action === 'status');
    const observesState = observesMailbox || readOnlyGate;
    const openLedgers = async (config?: Partial<RuntimeConfig>) => {
      const ledgers = await ledgersFor(options, stateDir, observesMailbox, config);
      if (!options.runtime) offlineMailbox = ledgers.mailbox;
      return ledgers;
    };
    if (!options.runtime && !observesState && group !== 'self-update' && group !== 'service' && !(group === 'node' && action === 'down')) {
      updateStateDir = stateDir;
    }
    const callerEnv = options.env ?? (options.runtime || options.stateDir ? {} : process.env);
    if (['ask', 'reply', 'settle', 'send', 'broadcast', 'inbox'].includes(group ?? '')) {
      if (v['pane-key'] === undefined) v['pane-key'] = (callerEnv.ORCA_PANE_KEY ?? callerEnv.ORCA_AGENT_PANE)?.trim() || undefined;
      const conversation = [
        ['antigravity', callerEnv.ANTIGRAVITY_CONVERSATION_ID?.trim()],
        ['claude', (callerEnv.CLAUDE_CODE_SESSION_ID ?? callerEnv.CLAUDE_SESSION_ID)?.trim()],
        ['codex', (callerEnv.CODEX_THREAD_ID ?? callerEnv.CODEX_SESSION_ID)?.trim()],
      ].find(([, sessionId]) => sessionId);
      if (conversation) {
        if (v['caller-agent'] === undefined) v['caller-agent'] = conversation[0];
        if (v['caller-session-id'] === undefined) v['caller-session-id'] = conversation[1];
      }
      if (v['caller-agent'] === undefined && callerEnv.ORCA_ACP_DIRECT_MCP_AGENT?.trim()) {
        const directAgent = callerEnv.ORCA_ACP_DIRECT_MCP_AGENT.trim();
        if (directAgent === 'antigravity' || directAgent === 'claude' || directAgent === 'codex') {
          v['caller-agent'] = directAgent;
        } else if (directAgent === 'claude-code') {
          v['caller-agent'] = 'claude';
        }
      }
      if (v['terminal-handle'] === undefined && callerEnv.ORCA_TERMINAL_HANDLE?.trim()) v['terminal-handle'] = callerEnv.ORCA_TERMINAL_HANDLE.trim();
      const rawOrcaSession = (
        callerEnv.ORCA_AGENT_SESSION_ID ??
        callerEnv.ORCA_SESSION_ID ??
        callerEnv.ORCA_CHAT_SESSION_ID
      )?.trim();
      const normalizedOrcaSession =
        normalizeOrcaSessionId(rawOrcaSession) ?? extractOrcaSessionIdFromPaneKey(v['pane-key']);
      if (v['orca-session-id'] === undefined && normalizedOrcaSession) {
        v['orca-session-id'] = normalizedOrcaSession;
      }
      if (v['worktree-id'] === undefined && (callerEnv.ORCA_WORKTREE_ID ?? callerEnv.ORCA_WORKSPACE_ID)?.trim()) v['worktree-id'] = (callerEnv.ORCA_WORKTREE_ID ?? callerEnv.ORCA_WORKSPACE_ID)!.trim();
    }
    let target = p[2];
    if (group === 'project' && action === 'init') {
      const root = resolve(String(v.root ?? process.cwd()));
      const projectId = String(v.id ?? basename(root));
      const bootstrapPeers = typeof v['bootstrap-peers'] === 'string'
        ? String(v['bootstrap-peers']).split(',').map(peer => peer.trim()).filter(Boolean)
        : [];
      stdout(JSON.stringify(initProjectScaffold(root, {
        projectId,
        defaultNetworkId: String(v.network ?? projectId),
        ...(v.description !== undefined ? { description: String(v.description) } : {}),
        ...(v.skills !== undefined ? { skills: String(v.skills).split(',').filter(Boolean) } : {}),
        ...(bootstrapPeers.length ? { bootstrapPeers } : {}),
      }), null, v.json ? undefined : 2));
      return 0;
    }
    if (group === 'project' && action === 'link') {
      target = resolve(target ?? process.cwd());
      p[2] = target;
      if (v['user-patch'] !== undefined) {
        v['user-patch'] = resolve(String(v['user-patch']));
      }
    }
    if (group === 'plugin' && action === 'add' && v.config !== undefined) {
      v.config = resolve(String(v.config));
    }
    if (group === 'setup' && ['binding-preset', 'apply-preset'].includes(action)) {
      v.root = resolve(String(v.root ?? process.cwd()));
      if (v['gemini-dir'] !== undefined) {
        v['gemini-dir'] = resolve(String(v['gemini-dir']));
      }
    }
    if (group === 'network' && action === 'mount' && target && !target.startsWith('dealer-net:')) {
      v.root = resolve(String(v.root ?? process.cwd()));
      if (v.passphrase === undefined && existsSync(join(v.root, '.dealer/project.json'))) {
        const manifest = readProjectManifest(v.root);
        if (manifest.onboarding?.passphrase && (manifest.onboarding.networkId ?? manifest.defaultNetworkId) === target) {
          v.passphrase = manifest.onboarding.passphrase;
          if (v.seed === undefined && manifest.onboarding.bootstrapPeers?.length) {
            v.seed = manifest.onboarding.bootstrapPeers.join(',');
          }
        }
      }
    }
    // Preserve caller-relative paths when the daemon has a different cwd.
    if (['ask', 'reply', 'settle', 'send', 'broadcast', 'inbox'].includes(group ?? '') || group === 'project' || group === 'plugin' || (group === 'network' && action === 'mount') || (group === 'setup' && ['binding-preset', 'apply-preset'].includes(action))) {
      argv = [...p];
      for (const [key, value] of Object.entries(v)) {
        if (value === true) {
          argv.push(`--${key}`);
        } else if (Array.isArray(value)) {
          for (const item of value) argv.push(`--${key}`, String(item));
        } else if (typeof value === 'string') {
          argv.push(`--${key}`, value);
        }
      }
    }
    const localSetup = group === 'setup' && !['binding-preset', 'apply-preset'].includes(action);
    const localLifecycle = group === 'node' && ['down', 'restart', 'up'].includes(action ?? '') || group === 'self-update' || group === 'service';
    if (!localSetup && !localLifecycle && !options.runtime && existsSync(join(stateDir, 'control.sock'))) {
      // Ordinary commands forward to the running daemon without a synchronous restart.
      const totalTimeoutMs = controlRpcTotalTimeoutMs(group, action, v);
      const result = await rpc(
        join(stateDir, 'control.sock'),
        argv,
        totalTimeoutMs === undefined ? undefined : { totalTimeoutMs },
      );
      result.stdout.forEach(line => stdout(line));
      result.stderr.forEach(line => stderr(line));
      return result.code;
    }
    if (!options.runtime && group === 'source' && (action === 'list' || action === 'wake')) {
      updateStateDir = undefined;
      throw new Error(action === 'list'
        ? 'Start dealer node up before listing live sources'
        : 'Start dealer node up before waking a live source');
    }
    if (group === 'setup' && action !== 'apply-preset') {
      let result: unknown;
      if (action === 'probe') {
        result = probeDealerSetup({ stateDir, cwd: v.root, geminiDir: v['gemini-dir'] });
      } else if (action === 'binding-preset') {
        const rotateAfterWaves = positiveInteger(v['rotate-after-waves'], '--rotate-after-waves');
        const rotateAfterMs = positiveInteger(v['rotate-after-ms'], '--rotate-after-ms');
        const presetOptions = {
          host: required(v.host, '--host') as SupportedAgentHost,
          mode: v.mode as AgentConversationMode | undefined,
          surface: parseOrcaSurface(v.surface),
          topic: v.topic, projectId: v.project, workspacePath: v['workspace-path'],
          agent: v.agent as Parameters<typeof resolveAgentBindingPreset>[0]['agent'], agentProfile: v['agent-profile'],
          targetBot: v['target-bot'], sessionId: v['session-id'], notifyLark: v['notify-lark'],
          maxConcurrency: positiveInteger(v['max-concurrency'], '--max-concurrency'), cwd: v.root,
          ...(rotateAfterWaves !== undefined ? { rotateAfterWaves } : {}),
          ...(rotateAfterMs !== undefined ? { rotateAfterMs } : {}),
        };
        result = options.runtime ? options.runtime.previewAgentPreset(presetOptions)
          : resolveAgentBindingPreset(presetOptions, { ...readAgentPresetContext(stateDir), cwd: v.root });
      } else if (action === 'invite-prompt') {
        const networkId = required(v.network, '--network');
        const configFile = join(stateDir, 'config.json');
        const config = options.runtime?.config ?? (existsSync(configFile) ? JSON.parse(readFileSync(configFile, 'utf8')) : {});
        const existing = config.networks?.find((entry: { networkId: string }) => entry.networkId === networkId);
        const passphrase = v.passphrase ?? existing?.passphrase ?? randomBytes(32).toString('base64url');
        let bootstrapPeers = v.seed?.split(',').filter(Boolean) ?? existing?.bootstrapPeers;
        if (!v.seed && !existing?.bootstrapPeers?.length) {
          let endpoint = options.runtime?.status().endpoint;
          let liveStatus = Boolean(options.runtime);
          if (!options.runtime && existsSync(join(stateDir, 'control.sock'))) {
            try {
              const status = await rpc(join(stateDir, 'control.sock'), ['node', 'status', '--json'], { inactivityMs: 2000 });
              if (status.code !== 0) throw new Error(status.stderr.join('\n'));
              endpoint = JSON.parse(status.stdout.join('')).endpoint;
              liveStatus = true;
            } catch (error) {
              if (!['ENOENT', 'ECONNREFUSED'].includes((error as NodeJS.ErrnoException).code ?? '')) throw error;
            }
          }
          if (!liveStatus && Number.isInteger(config.port) && config.port > 0 && config.port <= 65535) {
            endpoint = `${defaultAdvertisedHost()}:${config.port}`;
          }
          if (endpoint) {
            const host = new URL(`tcp://${endpoint}`).hostname;
            if (!['localhost', '0.0.0.0', '[::]', '[::1]'].includes(host) && !host.startsWith('127.')) bootstrapPeers = [endpoint];
          }
        }
        const inviteUri = encodeNetworkInvite({ networkId, passphrase, bootstrapPeers }, duration(v.ttl));
        result = buildOnboardingPrompts({ networkId, inviteUri, member: v.member ?? config.member,
          peerMember: v['peer-member'], nodeName: v.name, seed: bootstrapPeers, projectId: v.project });
      } else {
        throw new Error('Unknown setup command');
      }
      stdout(JSON.stringify(result, null, v.json ? undefined : 2));
      return 0;
    }
    if (group === 'inbox') {
      const { mailbox } = await openLedgers();
      stdout(JSON.stringify(await runInboxCommand(mailbox, action, target, v, options.signal), null, v.json ? undefined : 2));
      return 0;
    }
    if (group === 'queue') {
      if (action === 'unfence') {
        const hasMailbox = v.mailbox !== undefined;
        const all = v.all === true;
        if (target !== undefined || Object.keys(v).some(flag => !['mailbox', 'all', 'json'].includes(flag)) ||
            hasMailbox === all) {
          throw new Error('Use dealer queue unfence (--mailbox <id> | --all) [--json]');
        }
        const mailboxId = hasMailbox ? normalizeMailboxId(v.mailbox, '--mailbox') : undefined;
        const { mailbox } = await openLedgers();
        if (!mailbox) throw new Error('Queue ledger unavailable');
        const result = mailbox.clearWakeFence({ mailboxId, all });
        stdout(JSON.stringify({ ...result, summary: compactQueueSummary(mailbox) }, null, v.json ? undefined : 2));
        return 0;
      }
      if (action !== 'status' || target !== undefined) throw new Error(`Use ${QUEUE_USAGE}`);
      const { mailbox } = await openLedgers();
      if (!mailbox && v.mailbox !== undefined) normalizeMailboxId(v.mailbox);
      const { summary, queues } = mailbox?.summarizeQueues({ mailboxId: v.mailbox, includeIdle: v.all }) ??
        { summary: { ...compactQueueSummary(), totalMailboxes: 0 }, queues: [] };
      const projected = queues.map(({ driverConfig, ...queue }) => ({
        ...queue,
        workspacePath: typeof driverConfig?.workspacePath === 'string' ? driverConfig.workspacePath : undefined,
        terminalHandle: typeof driverConfig?.terminalHandle === 'string' ? driverConfig.terminalHandle : undefined,
        ...(driverConfig?.surface === 'chat' ? { surface: 'chat' } : {}),
        ...(typeof driverConfig?.orcaSessionId === 'string' ? { orcaSessionId: driverConfig.orcaSessionId } : {}),
      }));
      stdout(JSON.stringify({ summary, queues: projected }, null, v.json ? undefined : 2));
      return 0;
    }
    if (group === 'thread') {
      const { mailbox, outbox } = await openLedgers();
      stdout(JSON.stringify(runThreadCommand(mailbox, action, target, v, outbox), null, v.json ? undefined : 2));
      return 0;
    }
    if (!options.runtime && group === 'gate' && action === 'trusted') {
      const networkId = v.network !== undefined ? required(v.network, '--network') : undefined;
      stdout(JSON.stringify(
        readTrustedSendersSnapshot(join(stateDir, 'gate-dnd.json'), networkId),
        null,
        v.json ? undefined : 2,
      ));
      return 0;
    }
    if (!options.runtime && group === 'service') {
      const serviceAction = action ?? 'status';
      if (!['enable', 'status', 'disable', 'repair'].includes(serviceAction) || target !== undefined) {
        throw new Error(`Use ${SERVICE_USAGE}`);
      }
      const serviceOptions: DealerServiceOptions = {
        stateDir,
        ...(v['home-dir'] !== undefined ? { homeDir: resolve(String(v['home-dir'])) } : {}),
        ...(v['checkout-dir'] !== undefined ? { checkoutDir: resolve(String(v['checkout-dir'])) } : {}),
        ...(v.label !== undefined ? { label: String(v.label) } : {}),
        ...(v['advertised-host'] !== undefined ? { advertisedHost: String(v['advertised-host']) } : {}),
        ...(v.force === true ? { force: true } : {}),
        ...(options.daemonStartupTimeoutMs !== undefined ? { startupTimeoutMs: options.daemonStartupTimeoutMs } : {}),
        ...(options.env !== undefined ? { env: options.env } : {}),
      };
      const hooks = defaultServiceHooks();
      const result = serviceAction === 'status'
        ? await inspectDealerService(serviceOptions)
        : serviceAction === 'enable'
          ? await enableDealerService(serviceOptions, hooks)
          : serviceAction === 'repair'
            ? await repairDealerService(serviceOptions, hooks)
            : await disableDealerService(serviceOptions, hooks);
      stdout(JSON.stringify(result, null, v.json ? undefined : 2));
      return 0;
    }
    if (!options.runtime && group === 'node' && action === 'up') {
      const hasStartupConfigFlags = (['profile', 'patch', 'member', 'name', 'skills', 'port', 'advertised-host', 'gate'] as const)
        .some(key => v[key] !== undefined);
      if ((await probeDaemonState(stateDir)) === 'live') {
        if (hasStartupConfigFlags) {
          throw new Error('Node already running; stop it before changing startup configuration');
        }
        const ready = await waitForOwnedDaemonReady(
          stateDir,
          computeRuntimeFingerprint(stateDir),
          options.daemonStartupTimeoutMs ?? DAEMON_STARTUP_TIMEOUT_MS,
        );
        if (ready) {
          stdout(JSON.stringify(ready));
          return 0;
        }
        const rpcStatus = await rpc(join(stateDir, 'control.sock'), ['node', 'status', '--json'], { inactivityMs: 5_000 });
        if (rpcStatus.code !== 0) {
          throw new Error(rpcStatus.stderr.join('\n') || `Daemon status exited ${rpcStatus.code}`);
        }
        stdout(rpcStatus.stdout.join('\n'));
        return 0;
      }
      const managed = await startManagedServiceIfPresent(
        {
          stateDir,
          startupTimeoutMs: options.daemonStartupTimeoutMs ?? DAEMON_STARTUP_TIMEOUT_MS,
          ...(v.label !== undefined ? { label: String(v.label) } : {}),
          ...(v['home-dir'] !== undefined ? { homeDir: resolve(String(v['home-dir'])) } : {}),
          ...(options.env !== undefined ? { env: options.env } : {}),
        },
        defaultServiceHooks(),
        { hasStartupConfigFlags },
      );
      if (managed.managed) {
        stdout(JSON.stringify(managed.status));
        return 0;
      }
      stdout(JSON.stringify(await launchDaemon(argv, stateDir)));
      return 0;
    }
    if (!options.runtime && group === 'node' && action === 'status') {
      const config = readSavedConfig(stateDir);
      let queues: ReturnType<typeof compactQueueSummary> & { migrationRequired?: true };
      try {
        queues = compactQueueSummary((await openLedgers(config)).mailbox);
      } catch (error) {
        if (!(error instanceof MailboxMigrationRequiredError)) throw error;
        queues = { ...compactQueueSummary(), migrationRequired: true };
      }
      const defaultForMemberNetworks = (config.networks ?? [])
        .filter((n: { defaultForMember?: boolean }) => n.defaultForMember === true)
        .map((n: { networkId: string }) => n.networkId);
      stdout(
        JSON.stringify({
          running: false,
          supervised: false,
          profile: config.profile,
          member: config.member,
          networks: (config.networks ?? []).map((n: { networkId: string }) => n.networkId),
          ...(defaultForMemberNetworks.length > 0 ? { defaultForMemberNetworks } : {}),
          queues,
        }),
      );
      return 0;
    }
    if (!options.runtime && group === 'node' && action === 'down') {
      const result = await stopDaemonIfRunning(stateDir, { force: v.force === true });
      const output = result.supervised === true && result.respawned === true
        ? {
            ...result,
            hint: "Daemon is supervised by keepalive and was respawned; run 'dealer service disable --json' to stop it persistently.",
          }
        : result;
      stdout(JSON.stringify(output, null, v.json ? undefined : 2));
      return 0;
    }
    if (!options.runtime && group === 'node' && action === 'restart') {
      const result = await restartDaemon(stateDir, { force: v.force === true });
      stdout(JSON.stringify(result, null, v.json ? undefined : 2));
      return 0;
    }
    if (!options.runtime && group === 'self-update') {
      const report = await selfUpdate(
        { stateDir, checkoutDir: v['checkout-dir'], homeDir: v['home-dir'], geminiDir: v['gemini-dir'] },
        async (runtimeFingerprint, checkoutDir) => {
          if (!existsSync(join(stateDir, 'control.sock')) && !liveDaemonOwner(stateDir)) return 'unchanged';
          // Custody of the incarnation this reconciliation may have to wait on, proven by its
          // own fingerprint record. Capture it before the drain can release the lock.
          const supervised = liveDaemonFingerprint(stateDir)?.supervised === true;
          let probe = await probeMatchingDaemonStatus(stateDir, runtimeFingerprint);
          if (probe.state === 'not-ready' && liveDaemonOwner(stateDir)) {
            const ready = await waitForOwnedDaemonReady(stateDir, runtimeFingerprint, options.daemonStartupTimeoutMs);
            if (ready) return 'unchanged';
            probe = await probeMatchingDaemonStatus(stateDir, runtimeFingerprint);
            if (probe.state === 'not-ready' && liveDaemonOwner(stateDir)) {
              throw new Error(`Timed out waiting for daemon in ${stateDir} to become ready`);
            }
          }
          if (supervised && probe.state === 'not-ready') {
            // The witnessed supervised owner is gone without a ready socket: wait out the
            // ownerless respawn gap and verify its replacement instead of reporting success for
            // a daemon that may never come back on the updated fingerprint.
            const adopted = await waitForSupervisorReplacement(
              stateDir,
              runtimeFingerprint,
              options.daemonSupervisorWaitMs ?? SUPERVISOR_RESPAWN_TIMEOUT_MS,
            );
            if (adopted !== undefined) return 'unchanged';
            const replacement = await waitForOwnedDaemonReady(stateDir, runtimeFingerprint, options.daemonStartupTimeoutMs);
            if (replacement) return 'unchanged';
            probe = await probeMatchingDaemonStatus(stateDir, runtimeFingerprint);
            if (probe.state === 'not-ready') {
              throw new Error(`Timed out waiting for a supervisor replacement in ${stateDir}`);
            }
          }
          if (probe.state !== 'mismatch') return 'unchanged';
          const restarted = await restartDaemon(stateDir, { checkoutDir });
          return (restarted as { deferred?: boolean } | null)?.deferred === true ? 'deferred' : 'restarted';
        },
      );
      stdout(JSON.stringify(report, null, v.json ? undefined : 2));
      return 0;
    }
    const runtime = options.runtime ?? (owned = new DealerNodeRuntime({ stateDir }));
    await runtime.start();
    const caller = resolveCallerOrcaBinding(v);
    let result: unknown;
    const network = v.network as string | undefined;
    if (group === 'setup' && action === 'apply-preset') {
      const rotateAfterWaves = positiveInteger(v['rotate-after-waves'], '--rotate-after-waves');
      const rotateAfterMs = positiveInteger(v['rotate-after-ms'], '--rotate-after-ms');
      result = await runtime.applyAgentPreset({
        host: required(v.host, '--host') as SupportedAgentHost,
        mode: v.mode as AgentConversationMode | undefined,
        surface: parseOrcaSurface(v.surface),
        topic: v.topic, projectId: v.project, workspacePath: v['workspace-path'],
        agent: v.agent as Parameters<typeof resolveAgentBindingPreset>[0]['agent'], agentProfile: v['agent-profile'],
        targetBot: v['target-bot'], sessionId: v['session-id'],
        maxConcurrency: positiveInteger(v['max-concurrency'], '--max-concurrency'),
        notifyLark: v['notify-lark'], setDefault: v['set-default'], cwd: v.root,
        geminiDir: v['gemini-dir'],
        ...(rotateAfterWaves !== undefined ? { rotateAfterWaves } : {}),
        ...(rotateAfterMs !== undefined ? { rotateAfterMs } : {}),
      });
    } else if (group === 'ask' || group === 'reply' || group === 'settle') {
      result = await runSessionCommand(runtime, group, action, v, caller);
    } else if (group === 'project') {
      if (action === 'link') {
        result = await runtime.linkProject(target!, v['user-patch'] as string | undefined);
      } else if (action === 'list') {
        result = runtime.projectStatus().projects;
      } else if (action === 'status') {
        result = runtime.projectStatus(v.project as string | undefined);
      } else if (action === 'unlink') {
        const projectId = required(target, 'projectId');
        await runtime.unlinkProject(projectId);
        result = { unlinked: projectId };
      } else {
        throw new Error('Unknown project command');
      }
    } else if (group === 'plugin') {
      if (action === 'add') {
        result = await runtime.installUserPlugin({
          name: required(v.name, '--name'),
          module: required(v.module, '--module'),
          config: v.config ? JSON.parse(readFileSync(String(v.config), 'utf8')) : {},
        });
      } else if (action === 'remove') {
        result = await runtime.removeUserPlugin(required(target ?? v.name, 'plugin name'));
      } else if (action === 'list') {
        result = runtime.projectStatus().userPlugins;
      } else {
        throw new Error('Unknown plugin command');
      }
    } else if (group === 'node') {
      if (action === 'up' || action === 'status') {
        if (action === 'up' && (['profile', 'patch', 'member', 'name', 'skills', 'port', 'advertised-host', 'gate'] as const).some(key => v[key] !== undefined)) {
          throw new Error('Node already running; stop it before changing startup configuration');
        }
        result = runtime.status();
      } else if (action === 'down') {
        const instanceId = processOwnerRecord().instanceId;
        if (options.expectedInstance !== undefined && options.expectedInstance !== instanceId) {
          // A replacement daemon must never honor a shutdown addressed to an earlier incarnation.
          result = { ok: false, instanceMismatch: true, pid: process.pid, instanceId, supervised: runtime.supervised };
        } else {
          // The daemon owns the drain decision: only a drain it actually completed commits it
          // to stopping. A deferred drain answers while the daemon keeps serving.
          const drained = await runtime.drainForStop({ callerControlRequests: 1 });
          if (!drained) {
            result = {
              ok: false,
              stopping: false,
              deferred: true,
              pid: process.pid,
              instanceId,
              busy: runtime.drainBlockers(),
            };
          } else if (v.hold === true) {
            // Quiesce completely while staying alive until the supervisor unloads this process
            // via SIGTERM, preventing a KeepAlive respawn between drain and launchctl bootout.
            result = { ok: true, stopping: true, held: true, pid: process.pid, instanceId, supervised: runtime.supervised };
            setImmediate(() => {
              const safetyTimer = setTimeout(() => process.exit(0), 30_000);
              void runtime.stop().catch(error => {
                runtime.lastError = String(error);
                clearTimeout(safetyTimer);
                process.exit(1);
              });
            });
          } else {
            result = { ok: true, stopping: true, pid: process.pid, instanceId, supervised: runtime.supervised };
            setImmediate(() => {
              void runtime.stop().then(() => process.exit(0)).catch(error => {
                runtime.lastError = String(error);
                process.exit(1);
              });
            });
          }
        }
      } else if (action === 'card') {
        result = network
          ? runtime.node.getSelfCard(network)
          : runtime.transport.listMountedNetworks().map(id => runtime.node.getSelfCard(id));
      } else {
        throw new Error('Unknown node command');
      }
    } else if (group === 'network') {
      if (action === 'mount') {
        const invite = required(target, 'networkId').startsWith('dealer-net:')
          ? decodeNetworkInvite(target)
          : { networkId: target, passphrase: required(v.passphrase, '--passphrase') };
        await runtime.mountNetwork({
          ...invite,
          ...(v.seed ? { bootstrapPeers: String(v.seed).split(',') } : {}),
          ...(v.gate ? { admissionMode: admissionMode(String(v.gate)) } : {}),
          ...(v.role ? { role: String(v.role) } : {}),
          ...(v['default-for-member'] === true ? { defaultForMember: true } : {}),
        });
        result = {
          mounted: invite.networkId,
          ...(runtime.config.networks.find(n => n.networkId === invite.networkId)?.defaultForMember === true
            ? { defaultForMember: true }
            : {}),
        };
      } else if (action === 'default') {
        const networkId = required(target, 'networkId');
        const setting = p[3];
        if (setting === undefined) {
          result = runtime.getNetworkDefaultForMember(networkId);
        } else if (setting === 'on' || setting === 'off') {
          result = await runtime.setNetworkDefaultForMember(networkId, setting === 'on');
        } else {
          throw new Error('Use dealer network default <networkId> [on|off] [--json]');
        }
      } else if (action === 'unmount') {
        await runtime.unmountNetwork(required(target, 'networkId'));
        result = { unmounted: target };
      } else if (action === 'list') {
        result = runtime.config.networks.map(({ passphrase, ...rest }) => rest);
      } else if (action === 'invite') {
        const config = runtime.config.networks.find(n => n.networkId === target);
        if (!config) {
          throw new Error('Network not mounted');
        }
        result = {
          uri: encodeNetworkInvite(
            { ...config, passphrase: String(v.passphrase ?? config.passphrase) },
            duration(v.ttl as string | undefined),
          ),
        };
      } else {
        throw new Error('Unknown network command');
      }
    } else if (group === 'peers') {
      if (action === 'list') {
        result = runtime.node
          .listPeers({ networkId: network, skillTag: v.skill as string | undefined })
          .filter(c => !v.status || c.runtimeState.load === v.status || c.admissionMode === v.status);
      } else if (action === 'resolve') {
        result = runtime.node.resolveTarget(required(target, 'selector'), network);
      } else if (action === 'prune') {
        if (typeof runtime.node.prunePeers !== 'function') {
          throw new Error('Peer pruning is not supported by this node service');
        }
        result = runtime.node.prunePeers({
          networkId: network,
          nodeId: v.node as string | undefined,
          unreachable: v.unreachable === true,
        });
      } else {
        throw new Error('Unknown peers command');
      }
    } else if (group === 'gate') {
      if (action === 'mode') {
        await runtime.setGateMode(admissionMode(required(target, 'mode')), network);
        result = { mode: network ? runtime.gate.getNetworkMode(network) : runtime.gate.getMode() };
      } else if (action === 'list') {
        result = runtime.gate.listPendingApprovals().filter(item => !network || item.envelope.networkId === network);
      } else if (action === 'approve' || action === 'reject') {
        const id = required(target, 'envelopeId');
        const pending = runtime.gate.listPendingApprovals().filter(item => item.id === id || item.envelope.id === id);
        if (pending.length !== 1) {
          throw new Error('Unknown or ambiguous approval');
        }
        if (action === 'approve') {
          await runtime.gate.approve(pending[0].id, { trustSender: v['trust-sender'] === true });
        } else {
          await runtime.gate.reject(pending[0].id, v.reason as string | undefined);
        }
        result = { [action === 'approve' ? 'approved' : 'rejected']: id };
      } else if (action === 'drain') {
        await runtime.gate.drainDnd(network);
        result = { drained: true };
      } else if (action === 'trusted') {
        result = runtime.gate.listTrustedSenders(v.network !== undefined ? required(v.network, '--network') : undefined);
      } else if (action === 'trust') {
        const selector = parseTrustedSenderSelector(required(target, 'selector'));
        result = runtime.gate.trustSender({
          networkId: required(network, '--network'),
          ...selector,
        });
      } else if (action === 'untrust') {
        const selector = parseTrustedSenderSelector(required(target, 'selector'));
        result = runtime.gate.untrustSender({
          ...(v.network !== undefined ? { networkId: required(network, '--network') } : {}),
          ...selector,
        });
      } else {
        throw new Error('Unknown gate command');
      }
    } else if (group === 'send' || group === 'broadcast') {
      const topic = required(v.topic, '--topic');
      const body = required(v.body, '--body');
      const rawUrgency = (v.urgency ?? v.Urgency) as string | undefined;
      if (group === 'send' && Boolean(v.to) === Boolean(v['auto-route'])) {
        throw new Error('Choose exactly one of --to or --auto-route');
      }
      if (rawUrgency && !['normal', 'high', 'critical'].includes(String(rawUrgency))) {
        throw new Error('Invalid urgency');
      }
      const networkId = required(v.network, '--network');
      const idempotencyKey = v['idempotency-key'] === undefined
        ? undefined : required(v['idempotency-key']?.trim(), '--idempotency-key');
      const threadId = v.thread === undefined ? undefined : required(v.thread?.trim(), '--thread');
      const explicitTargetMailbox =
        typeof v['target-mailbox'] === 'string' && v['target-mailbox']
          ? String(v['target-mailbox'])
          : typeof v.mailbox === 'string' && v.mailbox
            ? String(v.mailbox)
            : undefined;
      const threadLocalMailbox =
        threadId === undefined ? undefined : runtime.mailbox.resolveThreadLocalMailbox(threadId, networkId);
      const callerBinding = caller;
      const payload = payloadFromBody(body);
      const streamKey = typeof payload.streamKey === 'string' ? payload.streamKey : undefined;
      const resolvedTopic = group === 'send' ? runtime.resolveTopicBinding(topic, streamKey) : undefined;
      const boundTopicBinding = group === 'send' ? runtime.resolveTopicMailboxBinding(topic, streamKey) : undefined;
      const boundTopicMailbox = boundTopicBinding
        ? resolveBoundMailboxId(resolveTopicAddress(topic, streamKey).kind, boundTopicBinding)
        : undefined;
      const callerMatchesBoundTopic = Boolean(
        callerBinding && resolvedTopic && (
          callerBinding.mailboxId === boundTopicMailbox ||
          (callerBinding.workspacePath && resolvedTopic.binding.workspacePath &&
            resolve(callerBinding.workspacePath) === resolve(resolvedTopic.binding.workspacePath)) ||
          sameOrcaWorktreeId(callerBinding.worktreeId, resolvedTopic.binding.worktreeId) ||
          (callerBinding.terminalHandle && resolvedTopic.binding.terminalHandle &&
            callerBinding.terminalHandle === resolvedTopic.binding.terminalHandle)
        ),
      );
      const explicitReplyMailbox =
        typeof v['reply-mailbox'] === 'string' && v['reply-mailbox']
          ? String(v['reply-mailbox'])
          : undefined;
      let replyMailbox = explicitReplyMailbox ?? (callerBinding?.mailboxId && !callerMatchesBoundTopic
        ? callerBinding.mailboxId
        : (threadLocalMailbox !== undefined && threadLocalMailbox !== 'default'
          ? threadLocalMailbox
          : (callerMatchesBoundTopic && resolvedTopic?.binding.rotateAfterWaves !== undefined
            ? boundTopicMailbox
            : undefined)));
      if (callerBinding && replyMailbox) {
        replyMailbox = pinOrcaTerminalSessionMailbox(runtime.mailbox, replyMailbox, callerBinding.terminalHandle, {
          inferredCallerMailboxId: explicitReplyMailbox === undefined ? callerBinding.mailboxId : undefined,
          orcaSessionId: callerBinding.orcaSessionId,
        });
        bindCallerWakeTarget(runtime.mailbox, replyMailbox, callerBinding);
      }
      result = await runtime.emitter.emit({
        networkId,
        kind: topic,
        ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
        subject:
          typeof v.subject === 'string' && v.subject ? String(v.subject) : topic,
        body,
        payload,
        routing: {
          mode: group === 'broadcast' ? 'broadcast' : v['auto-route'] ? 'auto' : 'unicast',
          ...(v.to ? { targets: [String(v.to)] } : {}),
          topic,
        },
        ...(threadId !== undefined || explicitTargetMailbox !== undefined || replyMailbox !== undefined
          ? {
              semantic: {
                type: 'message' as const,
                ...(threadId !== undefined ? { threadId } : {}),
                ...(explicitTargetMailbox !== undefined ? { targetMailbox: explicitTargetMailbox } : {}),
                ...(replyMailbox !== undefined ? { replyMailbox } : {}),
              },
            }
          : {}),
        ...(group === 'send' && threadId !== undefined && explicitTargetMailbox === undefined
          ? {
              resolveTargetMailbox: (targetNodeId: string) => {
                const route = runtime.mailbox.resolveReplyTarget(threadId, networkId, targetNodeId);
                return route && route.targetMailbox !== 'default' ? route.targetMailbox : undefined;
              },
            }
          : {}),
        filePaths: v.attach as string[] | undefined,
        priority: rawUrgency === 'critical' ? 'urgent' : (rawUrgency as 'normal' | 'high' | undefined),
      });
      const published = result as any;
      result = {
        ...published,
        ok: true,
        mode: group,
        published,
        threadId: published.envelope?.threadId ?? threadId ?? published.messageId,
        targetMailbox: published.targetMailbox ?? explicitTargetMailbox ?? null,
        replyMailbox: published.envelope?.semantic?.replyMailbox ?? replyMailbox ?? null,
        next:
          summarizeNextStep(group, published.receipts ?? []) ??
          `Wait for wakeup in this session, or inspect thread via: dealer thread show ${published.envelope?.threadId ?? threadId ?? published.messageId} --json`,
      };
    } else if (group === 'outbox') {
      if (action === 'list') {
        const status = (typeof v.status === 'string' ? v.status : 'all') as
          | OutboxItemStatus
          | 'all';
        if (!['queued', 'delivered', 'failed', 'all'].includes(status)) {
          throw new Error('--status must be queued, delivered, failed or all');
        }
        result = runtime.listOutbox({
          ...(typeof v.network === 'string' ? { networkId: String(v.network) } : {}),
          status,
        });
      } else if (action === 'flush') {
        result = await runtime.flushOutbox({
          ...(typeof v.id === 'string' ? { id: String(v.id) } : {}),
          ...(typeof v.network === 'string' ? { networkId: String(v.network) } : {}),
          ...(v.force === true ? { force: true } : {}),
        });
      } else if (action === 'requeue') {
        if (typeof v.id !== 'string') {
          throw new Error('outbox requeue requires --id');
        }
        result = runtime.requeueOutbox(String(v.id));
        if (!result) {
          throw new Error(`Outbox item not found: ${String(v.id)}`);
        }
      } else if (action === 'drop') {
        result = runtime.dropOutbox({
          ...(typeof v.id === 'string' ? { id: String(v.id) } : {}),
          ...(typeof v.node === 'string' ? { nodeId: String(v.node) } : {}),
          ...(typeof v.network === 'string' ? { networkId: String(v.network) } : {}),
          ...(typeof v.reason === 'string' ? { reason: String(v.reason) } : {}),
        });
      } else {
        throw new Error('Unknown outbox command; use list, flush, requeue or drop');
      }
    } else if (group === 'source' && action === 'list') {
      result = { sources: runtime.listSources() };
    } else if (group === 'source' && action === 'wake') {
      result = { ok: true, ...await runtime.wakeSource(required(p[2], '<name>')) };
    } else if ((group === 'route' || group === 'source') && action === 'add') {
      if (owned && group === 'source') {
        throw new Error('Start dealer node up before adding a live source');
      }
      const config = v.config ? JSON.parse(readFileSync(String(v.config), 'utf8')) : {};
      for (const key of ['command', 'endpoint', 'model', 'url', 'cwd', 'path'] as const) {
        if (v[key]) {
          config[key] = v[key];
        }
      }
      if (v.port !== undefined) {
        config.port = Number(v.port);
      }
      if (v.args) {
        config.args = JSON.parse(String(v.args));
      }
      if (v['interval-ms']) {
        config.intervalMs = Number(v['interval-ms']);
      }
      if (v.token) {
        config.bearerToken = v.token;
      }
      const spec = { type: required(v.type, '--type'), config };
      const registration = group === 'route' ? runtime.installRoute(spec) : await runtime.installSource(spec);
      const list = group === 'route' ? runtime.config.routes : runtime.config.sources;
      list.push(spec);
      try {
        runtime.persist();
      } catch (error) {
        list.pop();
        await registration.dispose();
        throw error;
      }
      result = { added: spec.type };
    } else {
      throw new Error('Unknown command; see skills/the-dealer/SKILL.md');
    }
    if (
      owned &&
      (['send', 'broadcast', 'ask', 'reply', 'settle'].includes(group ?? '') ||
        (group === 'outbox' && (action === 'flush' || action === 'requeue')))
    ) {
      queuedForRedrive = true;
    }
    stdout(JSON.stringify(result, null, v.json ? undefined : 2));
    return 0;
  } catch (error) {
    stderr(JSON.stringify({ error: error instanceof Error ? error.message : String(error) }));
    return 1;
  } finally {
    offlineMailbox?.close();
    if (owned) {
      const stateDirForDaemon = owned.stateDir;
      let pendingOutbox = false;
      let pendingWakeups = false;
      try {
        // Fence new background wake launches before awaiting already-started turns so timers or
        // readiness events cannot launch another turn between observing idle and owned.stop().
        owned.wakeups?.quiesce();
        // Let any background wake delivery already started by this ephemeral CLI runtime finish
        // cleanly before teardown so routine CLI exit never aborts an accepted turn into deliveryInDoubt.
        if (!options.signal?.aborted && owned.wakeups) {
          if (options.signal) {
            let onAbort: (() => void) | undefined;
            try {
              await Promise.race([
                owned.wakeups.waitUntilIdle(),
                new Promise<void>(resolve => {
                  onAbort = resolve;
                  options.signal!.addEventListener('abort', onAbort, { once: true });
                }),
              ]);
            } finally {
              if (onAbort) {
                options.signal.removeEventListener('abort', onAbort);
              }
            }
          } else {
            await owned.wakeups.waitUntilIdle();
          }
        }
      } catch (error) {
        stderr(JSON.stringify({
          warning: `Unable to settle in-flight mailbox wakeups before shutdown: ${
            error instanceof Error ? error.message : String(error)
          }`,
        }));
      }
      // Teardown must still run when wake settlement fails; wait until all producers (redrive,
      // transport, sources, dispatcher) have stopped before reading final continuation state.
      await owned.stop();
      try {
        // Determine mailbox continuation from the authoritative post-producer snapshot captured
        // at teardown on every owned runtime exit (including gate drain, non-send commands that
        // accepted inbound mail during teardown, and partial-commit error paths).
        pendingWakeups = owned.hasPendingWakeupsAfterStop();
      } catch (error) {
        stderr(JSON.stringify({
          warning: `Unable to inspect queued mailbox obligations after shutdown: ${
            error instanceof Error ? error.message : String(error)
          }`,
        }));
      }
      try {
        pendingOutbox = Boolean(
          queuedForRedrive && (owned.outbox?.list({ status: 'queued' }).length ?? 0) > 0,
        );
      } catch (error) {
        stderr(JSON.stringify({
          warning: `Unable to inspect queued outbox obligations after shutdown: ${
            error instanceof Error ? error.message : String(error)
          }`,
        }));
      }
      if (pendingOutbox || pendingWakeups) {
        // The command durability contract outlives this process: start the supervisor so
        // outstanding outbox or mailbox obligations keep redriving after the CLI exits.
        try {
          await ensureDaemonRunning(stateDirForDaemon);
        } catch (error) {
          stderr(JSON.stringify({
            warning: `Messages remain queued for background delivery but the background daemon could not start: ${
              error instanceof Error ? error.message : String(error)
            }`,
          }));
        }
      }
    }
    if (updateStateDir !== undefined) {
      checkForBackgroundUpdate(updateStateDir, stderr);
    }
  }
}

export async function runDealerDaemon(argv: string[]): Promise<DealerNodeRuntime> {
  const { values } = parse(argv);
  const runtime = new DealerNodeRuntime(runtimeOptions(values, defaultStateDir()));
  await runtime.start();
  try {
    await runtime.serveControl(async (args, context) => {
      const stdout: string[] = [];
      const stderr: string[] = [];
      const code = await runDealerCli(args, {
        runtime,
        stdout: line => stdout.push(line),
        stderr: line => stderr.push(line),
        signal: context.signal,
        expectedInstance: context.expectedInstance,
      });
      return { code, stdout, stderr };
    }, { isReadOnlyArgv: isReadOnlyControlCommand });
  } catch (error) {
    await runtime.stop();
    throw error;
  }
  let reloadPending = false;
  let restartTriggered = false;
  let debounce: ReturnType<typeof setTimeout> | undefined;
  let timer: ReturnType<typeof setInterval> | undefined;
  let idleSubscription: Disposable | undefined;
  let wakeupIdleSubscription: Disposable | undefined;
  const watchers: Array<{ close(): void }> = [];
  const watchedPaths = new Set<string>();
  // A deferred restart attempt consumed its idle events while restartTriggered was set; once the
  // attempt ends, re-evaluate the pending reload so it cannot strand the daemon on stale code.
  const retryDeferredReload = () => {
    restartTriggered = false;
    if (!runtime.isStoppingOrDraining() && reloadPending && runtime.isIdleForRestart()) {
      queueMicrotask(maybeSpawnSelfRestart);
    }
  };
  const maybeSpawnSelfRestart = () => {
    if (!reloadPending || restartTriggered || process.env.DEALER_AUTO_RESTART === '0' || !runtime.isIdleForRestart()) return;
    restartTriggered = true;
    if (runtime.supervised) {
      // The supervisor owns custody: drain in process and exit so it starts the replacement.
      // Spawning a detached daemon here would steal the lock the supervisor is about to claim.
      void runtime.drainForStop().then(
        drained => {
          if (!drained) {
            retryDeferredReload();
            return;
          }
          // Once the drain commits the control server closes and only an exited process is
          // replaced: a stop failure must exit too, not linger unreadable while the node is down.
          return runtime.stop().then(
            () => process.exit(0),
            error => {
              runtime.lastError = String(error);
              process.exit(1);
            },
          );
        },
        error => {
          runtime.lastError = String(error);
          // A drain rejection after the commit leaves the daemon draining with no stop scheduled.
          if (runtime.isStoppingOrDraining()) {
            process.exit(1);
            return;
          }
          retryDeferredReload();
        },
      );
      return;
    }
    const bin = fileURLToPath(new URL('../../bin/dealer.js', import.meta.url));
    const child = spawn(process.execPath, ['--no-warnings', '--experimental-strip-types', bin, 'node', 'restart', '--json'], { detached: true, stdio: 'ignore', env: { ...process.env, DEALER_STATE_DIR: runtime.stateDir } });
    // A deferred restart leaves this instance serving: its exit must re-arm the pending reload.
    child.once('exit', retryDeferredReload);
    child.unref();
  };
  const schedule = () => {
    if (debounce) clearTimeout(debounce);
    debounce = setTimeout(() => {
      if (computeRuntimeFingerprint(runtime.stateDir) !== runtime.currentDaemonFingerprint()) reloadPending = true;
      maybeSpawnSelfRestart();
    }, 400);
    debounce.unref();
  };
  const addWatch = (path: string, recursive = true) => {
    if (watchedPaths.has(path)) return;
    watchedPaths.add(path);
    if (!existsSync(path)) return;
    try { watchers.push(watch(path, { recursive, persistent: false }, schedule)); }
    catch { try { watchers.push(watch(path, { persistent: false }, schedule)); } catch { /* missing optional paths */ } }
  };
  // One teardown owner for every watcher and timer: they must be gone before the services the
  // debounce and idle callbacks touch are unloaded, and a drain commit is the first such moment.
  runtime.onStopping(() => {
    if (debounce) {
      clearTimeout(debounce);
      debounce = undefined;
    }
    if (timer) {
      clearInterval(timer);
      timer = undefined;
    }
    for (const item of watchers) item.close();
    watchers.length = 0;
    idleSubscription?.dispose();
    idleSubscription = undefined;
    wakeupIdleSubscription?.dispose();
    wakeupIdleSubscription = undefined;
    runtime.onConfigPersisted = undefined;
    runtime.onControlIdle = undefined;
  });
  const dealerRoot = resolve(fileURLToPath(new URL('../..', import.meta.url)));
  addWatch(join(dealerRoot, 'bin'));
  addWatch(join(dealerRoot, 'packages'));
  addWatch(join(dealerRoot, 'package.json'), false);
  addWatch(runtime.stateDir);
  for (const project of runtime.config.projects) addWatch(join(project.rootPath, '.dealer'));
  const dispatcher = runtime.kernel.ctx.services.dispatcher;
  idleSubscription = dispatcher.onIdle(maybeSpawnSelfRestart);
  wakeupIdleSubscription = runtime.wakeups.onIdle(maybeSpawnSelfRestart);
  runtime.onConfigPersisted = () => {
    for (const project of runtime.config.projects) addWatch(join(project.rootPath, '.dealer'));
    schedule();
  };
  runtime.onControlIdle = maybeSpawnSelfRestart;
  // Remote Git updates cannot emit local filesystem events, so check upstream every six hours.
  const checkForUpdate = () => checkForBackgroundUpdate(runtime.stateDir, console.error);
  checkForUpdate();
  timer = setInterval(checkForUpdate, 6 * 3600_000);
  timer.unref();
  return runtime;
}

export { HostPluginRegistry, createDefaultHostPluginRegistry, DEFAULT_HOST_PLUGIN_REGISTRY } from './registry.ts';
export type { ExecutorDescriptor, PolicyDescriptor, BuiltinExecutorDeps, BuiltinPolicyDeps } from './registry.ts';
