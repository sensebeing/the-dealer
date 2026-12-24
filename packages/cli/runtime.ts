import { createNotifyExecutorPlugin, createInboxExecutorPlugin, serializeThreadDeliveries } from '../plugins-executor/index.ts';
import { createOrcaWakeupDrivers } from '../plugins-orca/index.ts';
import { createAgentHostWakeupDriver, installAntigravityAppSidecar, resolveAgentHostSessionLink } from '../plugins-agent-host/index.ts';
import { createDefaultHostPluginRegistry } from './registry.ts';
import { existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, rmdirSync, chmodSync } from 'node:fs';
import { join, resolve, basename } from 'node:path';
import { pathToFileURL } from 'node:url';
import { homedir, hostname } from 'node:os';
import { createServer } from 'node:http';
import type { IncomingMessage, Server } from 'node:http';
import { DEFAULT_TOPIC_BINDING_KEY, generateNodeKeyPair, canonicalJson } from '../core-types/index.ts';
import type { AdmissionMode, Disposable, ExecutorPlugin, MessageEnvelope, NetworkMountConfig, SourceDescriptor, SourcePlugin } from '../core-types/index.ts';
import { Kernel } from '../kernel/index.ts';
import type { Plugin } from '../kernel/index.ts';
import { createTransportPlugin, P2PTransportService } from '../transport/index.ts';
import type { TransportPluginOptions } from '../transport/index.ts';
import { createNodePlugin, PeerDirectoryService } from '../node/index.ts';
import { createRouterPlugin } from '../router/index.ts';
import { createGatePlugin } from '../gate/index.ts';
import type { NetworkGateService } from '../gate/index.ts';
import { createDispatcherPlugin, DeliveryLedger } from '../dispatcher/index.ts';
import { createEmitterPlugin } from '../emitter/index.ts';
import { createDedupCasPolicyPlugin, DEDUP_CAS_DUPLICATE_DETAIL, DEDUP_CAS_AMBIGUOUS_DETAIL } from '../plugins-policy/index.ts';
import {
  isConfirmedHandoffReceipt,
  isDedupCasDuplicateReceipt,
  isDurableQueuedReceipt,
  isRetryablePreEffectReceipt,
  isSessionControlEnvelope,
  isUnattemptedOutboxItem,
  isValidMailboxId,
} from '../core-types/index.ts';
import { createOrcaSpawnExecutorPlugin, createOrcaExecutorPlugin, createOrcaWaveExecutorPlugin } from '../plugins-orca/index.ts';
import { createCodexExecutorPlugin, createCodexCliExecutorPlugin, createClaudeAppExecutorPlugin, createChatgptAppExecutorPlugin, createAntigravityCliExecutorPlugin, createAntigravityAppExecutorPlugin, createClaudeCodeExecutorPlugin, createAntigravityExecutorPlugin, createAgentPtyExecutorPlugin } from '../plugins-agent-host/index.ts';
import { createLarkMirrorPlugin } from '../plugins-lark-notifier/index.ts';
import type { LarkMailboxNotifierOptions } from '../plugins-lark-notifier/index.ts';
import { runCommand } from '../subprocess/index.ts';
import type { CommandRunner, StdioProcessSpawner } from '../subprocess/index.ts';
import { baseStreamKeyOf, OutboxRedriveService, normalizeMailboxId, resolveMailboxId, resolveBoundMailboxId, resolveSessionOrThreadMailbox, resolveTopicAddress, WakeupRedriveService } from '../mailbox/index.ts';
import type { MailboxStore, OutboxStore, SlotProbeResult } from '../mailbox/index.ts';
import { compactQueueSummary, openStateLedgers } from './ledgers.ts';
import type { OutboxDropFilter, OutboxDropResult, OutboxFlushOptions, OutboxFlushResult, OutboxItem, OutboxListFilter } from '../mailbox/index.ts';
import { holdOwnedDirectory, isDeadProcessOwner, processOwnerRecord, readProcessOwner, releaseOwnedDirectory } from '../process-lock/index.ts';
import { parseYaml, parseMarkdownFrontmatter, parseTeamRegistry, resolveTeamRegistryMembers, createTeamRegistryRouterPlugin, createLocalAgentRouterPlugin, createLlmApiRouterPlugin } from '../plugins-router/index.ts';
import { writeAtomicCursorFile, readJsonCursorFile, everyReceiptSettled, createWebhookSourcePlugin, createPollWatermarkSourcePlugin, createScriptSourcePlugin, formatSingleLineError } from '../plugins-source/index.ts';
import {
  composeRuntimeFingerprint,
  dealerCodeFingerprintEntries,
  isSupervisedDaemonEnv,
  projectFingerprintEntries,
  userPluginFingerprintEntries,
  writeDaemonFingerprint,
  removeDaemonFingerprint,
  readAutoUpdateStatus,
} from './auto-update.ts';
import type { FingerprintEntries } from './auto-update.ts';
import {
  getBuiltInProfile,
  saveJson,
  validateConfig,
  admissionMode,
  readProjectManifest,
  redactProjectManifest,
  readPatch,
  validatePluginRefs,
  validateTopicBindings,
} from './config.ts';
import { buildAgentBindingPreset, resolveAgentBindingPreset } from './setup.ts';
import type { RuntimeConfig, TopicBindingConfig, PluginSpec, DealerProjectPluginRef, DealerProjectManifest } from './config.ts';

export interface ExternalPluginContext {
  projectRoot?: string;
  stateDir: string;
  runtime: DealerNodeRuntime;
  userPatch?: Record<string, any>;
  api: {
    parseYaml: typeof parseYaml;
    parseMarkdownFrontmatter: typeof parseMarkdownFrontmatter;
    parseTeamRegistry: typeof parseTeamRegistry;
    resolveTeamRegistryMembers: typeof resolveTeamRegistryMembers;
    createTeamRegistryRouterPlugin: typeof createTeamRegistryRouterPlugin;
    writeAtomicCursorFile: typeof writeAtomicCursorFile;
    readJsonCursorFile: typeof readJsonCursorFile;
    everyReceiptSettled: typeof everyReceiptSettled;
    createWebhookSourcePlugin: typeof createWebhookSourcePlugin;
    createPollWatermarkSourcePlugin: typeof createPollWatermarkSourcePlugin;
    formatSingleLineError: typeof formatSingleLineError;
    createScriptSourcePlugin: typeof createScriptSourcePlugin;
    createDedupCasPolicyPlugin: typeof createDedupCasPolicyPlugin;
    DEDUP_CAS_DUPLICATE_DETAIL: typeof DEDUP_CAS_DUPLICATE_DETAIL;
    DEDUP_CAS_AMBIGUOUS_DETAIL: typeof DEDUP_CAS_AMBIGUOUS_DETAIL;
    isConfirmedHandoffReceipt: typeof isConfirmedHandoffReceipt;
    isRetryablePreEffectReceipt: typeof isRetryablePreEffectReceipt;
    isUnattemptedOutboxItem: typeof isUnattemptedOutboxItem;
    isDedupCasDuplicateReceipt: typeof isDedupCasDuplicateReceipt;
    isDurableQueuedReceipt: typeof isDurableQueuedReceipt;
    createOrcaSpawnExecutorPlugin: typeof createOrcaSpawnExecutorPlugin;
    createOrcaWaveExecutorPlugin: typeof createOrcaWaveExecutorPlugin;
    createCodexExecutorPlugin: typeof createCodexExecutorPlugin;
    createClaudeCodeExecutorPlugin: typeof createClaudeCodeExecutorPlugin;
    createAntigravityExecutorPlugin: typeof createAntigravityExecutorPlugin;
    createAgentPtyExecutorPlugin: typeof createAgentPtyExecutorPlugin;
    createNotifyExecutorPlugin: typeof createNotifyExecutorPlugin;
    createInboxExecutorPlugin: typeof createInboxExecutorPlugin;
    createLocalAgentRouterPlugin: typeof createLocalAgentRouterPlugin;
    createLlmApiRouterPlugin: typeof createLlmApiRouterPlugin;
  };
}

export type ExternalPluginFactory = (
  config: Record<string, any>,
  context: ExternalPluginContext,
) => Plugin | Promise<Plugin>;

interface LoadedExternalPlugin {
  plugin: Plugin;
  config: Record<string, any>;
}

export interface DealerRuntimeOptions {
  stateDir?: string;
  profile?: string;
  member?: string;
  name?: string;
  skills?: string[];
  port?: number;
  gateMode?: AdmissionMode;
  patch?: Partial<RuntimeConfig>;
  transport?: TransportPluginOptions;
  commandRunner?: CommandRunner;
  stdioSpawner?: StdioProcessSpawner;
  geminiDir?: string;
  antigravitySocketPath?: string;
  antigravityBridgeTimeoutMs?: number;
  executorOverrides?: ExecutorPlugin[];
  /** System-manager custody; defaults to probing this process's environment. */
  supervised?: boolean;
  /** Authoritative idle probe for wakeup redrive; defaults to the recursive Orca inventory. */
  wakeupIdleCheck?: () => Promise<{ idle: boolean; reason?: string }>;
}

export interface ControlRequestContext {
  signal: AbortSignal;
  /** Incarnation the caller captured for this command; absent when it has no witness. */
  expectedInstance?: string;
}

/** Request metadata, not a CLI flag: older daemons ignore it and still receive a plain command. */
export const EXPECTED_INSTANCE_HEADER = 'x-dealer-expected-instance';

export interface ControlServerOptions {
  /** NDJSON keepalive cadence for POST /cli-stream; defaults to 15000ms. */
  keepaliveMs?: number;
  /** Pure read-only commands that must not block `isIdleForRestart()` or `drainForStop()`. */
  isReadOnlyArgv?: (argv: readonly string[]) => boolean;
}

const CONTROL_BODY_LIMIT = 1_048_576;
const DEFAULT_KEEPALIVE_MS = 15_000;

async function readControlBody(request: IncomingMessage): Promise<string> {
  let body = '';
  for await (const chunk of request) {
    body += chunk;
    if (body.length > CONTROL_BODY_LIMIT) {
      throw new Error('Control request too large');
    }
  }
  return body;
}

function parseControlArgv(body: string): string[] {
  const argv = JSON.parse(body);
  if (!Array.isArray(argv) || argv.some(value => typeof value !== 'string')) {
    throw new Error('Expected argv array');
  }
  return argv;
}

function parseNumberedStreamSlot(slotStreamKey: string): { baseStream: string; slotIndex: number } | undefined {
  const match = /^(.+):([1-9]\d*)$/.exec(slotStreamKey);
  if (!match) return undefined;
  const slotIndex = Number(match[2]);
  if (!Number.isSafeInteger(slotIndex)) return undefined;
  return { baseStream: match[1], slotIndex };
}

export function defaultStateDir(): string {
  return resolve(process.env.DEALER_STATE_DIR ?? join(homedir(), '.dealer'));
}

export class DealerNodeRuntime {
  readonly stateDir: string;
  readonly supervised: boolean;
  readonly kernel = new Kernel();
  readonly options: DealerRuntimeOptions;
  config!: RuntimeConfig;
  mailbox!: MailboxStore;
  outbox!: OutboxStore;
  outboxRedrive!: OutboxRedriveService;
  wakeups!: WakeupRedriveService;
  readonly registry = createDefaultHostPluginRegistry();

  get larkNotifier() {
    return this.kernel.hasService('larkNotifier') ? this.kernel.getService('larkNotifier') : undefined;
  }
  private loadedProjects = new Map<string, { manifest: DealerProjectManifest; plugins: LoadedExternalPlugin[]; userPatch?: Partial<RuntimeConfig>; rootPath: string }>();
  private loadedUserPlugins = new Map<string, LoadedExternalPlugin>();
  private externalChanges: Promise<unknown> = Promise.resolve();
  private server?: Server;
  private registerConfiguredExecutor?: (name: string) => void;
  private started = false;
  private ownsLock = false;
  private activeMutatingControlRequests = 0;
  private draining = false;
  /** Drain waits woken by every control-request completion; the dispatcher wakes its own. */
  private drainWakeups = new Set<() => void>();
  /** One in-flight drain decision shared by every concurrent shutdown request. */
  private drainDecision?: Promise<boolean>;
  /** Sum of control-request slots held by every caller waiting on the shared drain decision. */
  private shutdownControlSlots = 0;
  /** One teardown owner: concurrent stop callers await the same stop. */
  private stopPromise?: Promise<void>;
  /** Authoritative post-producer pending wake check captured during finishStop() before closing the ledger. */
  private pendingWakeupsOnStop = false;
  private pendingWakeupsCheckError?: unknown;
  /** One-shot hooks run before any service the daemon serves is torn down. */
  private readonly stoppingListeners = new Set<() => void>();
  private daemonInstanceId?: string;
  private daemonFingerprint?: string;
  private daemonStartedAt?: string;
  /** Code entries frozen when this process started; never re-read from disk during persist(). */
  private loadedDealerEntries?: FingerprintEntries;
  /** Per-project entries frozen when linkProject actually loaded that project. */
  private loadedProjectEntries = new Map<string, FingerprintEntries>();
  /** User-plugin entries frozen whenever the loaded user-plugin set changes. */
  private loadedUserPluginEntries: FingerprintEntries = [];
  onConfigPersisted?: () => void;
  onControlIdle?: () => void;
  /** Per-process owner file: a gate contender never touches another process's file. */
  private readonly reclaimOwnerFile = `owner.${process.pid}.json`;
  lastError?: string;

  constructor(options: DealerRuntimeOptions = {}) {
    this.options = options;
    this.stateDir = resolve(options.stateDir ?? defaultStateDir());
    this.supervised = options.supervised ?? isSupervisedDaemonEnv(process.env);
  }

  isStoppingOrDraining(): boolean {
    return this.draining || this.stopPromise !== undefined;
  }

  /**
   * Authoritative post-producer pending wake obligation state captured during `stop()` after
   * transport, sources, dispatcher, and redrive have stopped and before closing `mailbox`.
   */
  hasPendingWakeupsAfterStop(): boolean {
    if (this.pendingWakeupsCheckError !== undefined) {
      throw this.pendingWakeupsCheckError;
    }
    return this.pendingWakeupsOnStop;
  }

  /**
   * Run `listener` once when the daemon commits to stopping: at the drain commit, before any
   * service is torn down, and also at the entry of a direct `stop()`. Late timers and idle
   * callbacks must be unsubscribed before the services they would touch disappear, so a
   * listener registered after that point runs immediately and its disposable is inert.
   */
  onStopping(listener: () => void): Disposable {
    if (this.isStoppingOrDraining()) {
      listener();
      return { dispose() {} };
    }
    this.stoppingListeners.add(listener);
    return { dispose: () => { this.stoppingListeners.delete(listener); } };
  }

  private fireStoppingListeners(): void {
    if (this.stoppingListeners.size === 0) {
      return;
    }
    const listeners = [...this.stoppingListeners];
    this.stoppingListeners.clear();
    for (const listener of listeners) {
      listener();
    }
  }

  get transport(): P2PTransportService {
    return this.kernel.getService('transport') as P2PTransportService;
  }

  get node(): PeerDirectoryService {
    return this.kernel.getService('node') as PeerDirectoryService;
  }

  get gate(): NetworkGateService {
    return this.kernel.getService('gate') as NetworkGateService;
  }

  get emitter() {
    return this.kernel.getService('emitter');
  }

  /** Single durable mailbox instance; the legacy accessor name remains as a convenience. */
  get inbox(): MailboxStore {
    return this.mailbox;
  }

  get socketPath(): string {
    return join(this.stateDir, 'control.sock');
  }

  persist(): void {
    validateConfig(this.config, { executorOverrides: this.options.executorOverrides, registry: this.registry });
    saveJson(join(this.stateDir, 'config.json'), this.config);
    this.writeDaemonFingerprintRecord();
    this.onConfigPersisted?.();
  }

  currentDaemonFingerprint(): string | undefined {
    return this.daemonFingerprint;
  }

  /**
   * Compose the fingerprint from what this process actually loaded. persist() must never
   * recompute it from disk: that would absorb external code edits the daemon never loaded.
   */
  private currentMemoryFingerprint(): string | undefined {
    if (!this.loadedDealerEntries) {
      return undefined;
    }
    return composeRuntimeFingerprint([
      this.loadedDealerEntries,
      this.loadedUserPluginEntries,
      ...[...this.loadedProjectEntries.values()],
    ]);
  }

  private writeDaemonFingerprintRecord(): void {
    if (!this.daemonInstanceId) {
      return;
    }
    const fingerprint = this.currentMemoryFingerprint();
    if (!fingerprint) {
      return;
    }
    this.daemonFingerprint = fingerprint;
    writeDaemonFingerprint(this.stateDir, {
      pid: process.pid,
      instanceId: this.daemonInstanceId,
      fingerprint,
      startedAt: this.daemonStartedAt ?? new Date().toISOString(),
      supervised: this.supervised,
    });
  }

  /** Claim dir for this process atomically, so it never exists without an owner. */
  private createLock(lockDir: string, ownerFile = 'owner.json'): void {
    const stageDir = `${lockDir}.stage.${process.pid}`;
    rmSync(stageDir, { recursive: true, force: true });
    mkdirSync(stageDir, { mode: 0o700 });
    try {
      saveJson(join(stageDir, ownerFile), processOwnerRecord());
      // The owner file is staged before the rename, so neither the lock nor its
      // reclaim gate is ever observable without a recorded owner; an existing
      // non-empty directory makes the rename fail instead of merging the claims.
      renameSync(stageDir, lockDir);
    } catch (error) {
      rmSync(stageDir, { recursive: true, force: true });
      throw error;
    }
  }

  /** True only when filePath records an owner that is proven to be gone. */
  private hasDeadOwnerFile(filePath: string): boolean {
    const owner = readProcessOwner(filePath);
    return owner !== undefined && isDeadProcessOwner(owner, this.stateDir);
  }

  /** True only when dir's owner.json records a valid pid that is proven gone. */
  private hasDeadOwner(dir: string): boolean {
    return this.hasDeadOwnerFile(join(dir, 'owner.json'));
  }

  /** Unlink a gate that only records dead owners; leave any live or unreadable entry. */
  private discardDeadGate(reclaimDir: string): boolean {
    let entries: string[];
    try {
      entries = readdirSync(reclaimDir);
    } catch {
      return false;
    }
    if (entries.some(entry => !this.hasDeadOwnerFile(join(reclaimDir, entry)))) {
      return false;
    }
    try {
      for (const entry of entries) {
        rmSync(join(reclaimDir, entry), { force: true });
      }
      return true;
    } catch {
      return false;
    }
  }

  /** Take the reclaim gate, replacing one whose reclaimer died before releasing it. */
  private acquireReclaimGate(reclaimDir: string): boolean {
    try {
      this.createLock(reclaimDir, this.reclaimOwnerFile);
      return true;
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== 'EEXIST' && code !== 'ENOTEMPTY') {
        return false;
      }
    }
    // Unlink only files proven to belong to dead processes: that can never remove a
    // concurrent winner's live owner file, and the staged rename only succeeds once
    // the gate holds no live owner.
    if (!this.discardDeadGate(reclaimDir)) {
      return false;
    }
    try {
      this.createLock(reclaimDir, this.reclaimOwnerFile);
      return true;
    } catch {
      return false;
    }
  }

  /** Release the reclaim gate once this process's owner file is gone. */
  private releaseReclaimGate(reclaimDir: string): void {
    rmSync(join(reclaimDir, this.reclaimOwnerFile), { force: true });
    try {
      rmdirSync(reclaimDir);
    } catch {
      // A concurrent reclaimer re-created the gate; its own owner file keeps it.
    }
  }

  /** Reclaim runtime.lock only while no live process owns the lock or its gate. */
  private reclaimStaleLock(lockDir: string): boolean {
    const reclaimDir = `${lockDir}.reclaim`;
    const staleDir = `${lockDir}.stale.${process.pid}`;
    if (!this.acquireReclaimGate(reclaimDir)) {
      return false;
    }
    try {
      // Re-read the lock owner while holding the gate: a competitor may have
      // claimed the lock after this process failed to create it.
      if (!this.hasDeadOwner(lockDir)) {
        return false;
      }
      // Move the stale lock out of the gate and claim the path before releasing the
      // gate, so no concurrent start can observe a missing or owner-less lock.
      rmSync(staleDir, { recursive: true, force: true });
      renameSync(lockDir, staleDir);
      this.createLock(lockDir);
      return true;
    } catch {
      return false;
    } finally {
      rmSync(staleDir, { recursive: true, force: true });
      this.releaseReclaimGate(reclaimDir);
    }
  }

  /** Release runtime.lock only while this process incarnation is its recorded owner. */
  private releaseLock(lockDir: string): void {
    const owner = readProcessOwner(join(lockDir, 'owner.json'));
    if (owner?.instanceId !== processOwnerRecord().instanceId) {
      return;
    }
    rmSync(lockDir, { recursive: true, force: true });
  }

  async start(): Promise<this> {
    if (this.started) {
      return this;
    }
    // A fresh lifecycle must not inherit a previous teardown decision.
    this.drainDecision = undefined;
    this.stopPromise = undefined;
    this.shutdownControlSlots = 0;
    this.pendingWakeupsOnStop = false;
    this.pendingWakeupsCheckError = undefined;
    mkdirSync(this.stateDir, { recursive: true, mode: 0o700 });
    chmodSync(this.stateDir, 0o700);
    const lockDir = join(this.stateDir, 'runtime.lock');
    const reclaimDir = `${lockDir}.reclaim`;
    try {
      this.createLock(lockDir);
      this.ownsLock = true;
      holdOwnedDirectory(this.stateDir);
      // A reclaimer killed inside its gate leaves a dead gate that blocks every
      // later reclaim; drop it once this process holds the lock on the fast path.
      if (existsSync(reclaimDir) && this.discardDeadGate(reclaimDir)) {
        try {
          rmdirSync(reclaimDir);
        } catch {
          // A concurrent reclaimer re-created the gate; its own owner file keeps it.
        }
      }
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== 'EEXIST' && code !== 'ENOTEMPTY') {
        throw error;
      }
      // A daemon killed inside its shutdown window leaves runtime.lock behind;
      // reclaim it only when the recorded owner is proven to be gone.
      if (!this.reclaimStaleLock(lockDir)) {
        throw new Error(
          'State directory already owned; use the running daemon (remove runtime.lock only after verifying its process stopped)',
        );
      }
      this.ownsLock = true;
      holdOwnedDirectory(this.stateDir);
    }
    let startupSourceHold: { release(options?: { start?: boolean }): void } | undefined;
    // Freeze the loaded code once. Subsequent config writes must not adopt disk edits.
    this.loadedDealerEntries = dealerCodeFingerprintEntries();
    try {
      const path = join(this.stateDir, 'config.json');
      const saved = existsSync(path) ? JSON.parse(readFileSync(path, 'utf8')) : {};
      const profile = getBuiltInProfile(this.options.profile ?? saved.profile ?? 'personal-dev');
      this.config = {
        profile: profile.name,
        member: process.env.USER ?? 'local',
        name: hostname(),
        skills: [],
        gateMode: profile.gateMode,
        networks: [],
        defaultExecutor: profile.defaultExecutor,
        executors: profile.executors,
        policies: profile.policies,
        executorConfig: {},
        projects: [],
        topicBindings: {},
        userPlugins: [],
        routes: [],
        sources: [],
        wave: {},
        ...saved,
        ...(this.options.profile
          ? {
              profile: profile.name,
              gateMode: profile.gateMode,
              defaultExecutor: profile.defaultExecutor,
              executors: profile.executors,
              policies: profile.policies,
            }
          : {}),
        ...Object.fromEntries(
          (['member', 'name', 'skills', 'port'] as const)
            .filter(k => this.options[k] !== undefined)
            .map(k => [k, this.options[k]]),
        ),
        ...this.options.patch,
      };
      if (this.options.gateMode !== undefined) this.config.gateMode = this.options.gateMode;
      if (Array.isArray(this.config.executors) && !this.config.executors.includes('inbox')) {
        this.config.executors = [...this.config.executors, 'inbox'];
      }
      if (this.config.profile !== 'headless-relay' && this.options.patch?.executors === undefined
        && Array.isArray(this.config.executors)
        && this.config.executors.every(name => profile.executors.includes(name))) {
        this.config.executors = [...new Set([...this.config.executors, ...profile.executors])];
      }
      // validateConfig also strips a pre-Phase-2 saved 'wave-coalescer' policy in place.
      validateConfig(this.config, { executorOverrides: this.options.executorOverrides, registry: this.registry });
      const { mailbox, outbox } = openStateLedgers(this.stateDir, this.config.executorConfig.inbox?.inboxPath, () => this.config.larkNotify);
      this.mailbox = mailbox;
      this.outbox = outbox;
      this.outbox.upgradeLegacyStore();
      this.mailbox.reconcileOutboxThreads(this.outbox);
      this.wakeups = new WakeupRedriveService({
        store: this.mailbox,
        drivers: [
          ...createOrcaWakeupDrivers({ commandRunner: this.options.commandRunner ?? runCommand, idleCheck: this.options.wakeupIdleCheck }),
          createAgentHostWakeupDriver({
            commandRunner: this.options.commandRunner ?? runCommand,
            stdioSpawner: this.options.stdioSpawner,
            geminiDir: () => this.resolveAntigravityGeminiDir(),
            antigravitySocketPath: () => this.resolveAntigravitySocketPath(),
            antigravityBridgeTimeoutMs: this.options.antigravityBridgeTimeoutMs,
          }),
        ],
        flushIntervalMs: this.config.wave?.flushIntervalMs ?? 1_000,
        onError: error => { this.lastError = String(error); },
        onTransition: event => {
          console.error(`[dealer:wakeup] ${JSON.stringify(event)}`);
          if (event.state === 'fenced' || event.state === 'unfenced') {
            this.larkNotifier?.notifyWakeTargetChange(event.mailboxId, event.state);
          }
        },
        canInheritSlotTarget: (mailboxId, baseMailboxId) => this.slotInheritsBaseWakeTarget(mailboxId, baseMailboxId),
      });
      const keyPath = join(this.stateDir, 'identity.json');
      const keyPair = existsSync(keyPath) ? JSON.parse(readFileSync(keyPath, 'utf8')) : generateNodeKeyPair();
      if (!existsSync(keyPath)) {
        saveJson(keyPath, keyPair);
      }
      const advertisedHost = this.options.transport?.advertisedHost ?? process.env.DEALER_ADVERTISED_HOST;
      const explicitSpoolDir = this.options.transport?.spoolDir;
      const spoolDir =
        explicitSpoolDir !== undefined
          ? (explicitSpoolDir || undefined)
          : join(this.stateDir, 'relay-spool');
      const acceptRelaySpool =
        this.options.transport?.acceptRelaySpool ??
        (Boolean(explicitSpoolDir) || this.config.profile === 'headless-relay');
      await this.kernel.use(
        createTransportPlugin({
          ...this.options.transport,
          ...(advertisedHost ? { advertisedHost } : {}),
          ...(spoolDir ? { spoolDir } : { spoolDir: undefined }),
          acceptRelaySpool,
          listenPort: this.config.port,
          localNodeId: keyPair.nodeId,
        }),
      );
      await this.kernel.use(
        createNodePlugin({
          keyPair,
          member: this.config.member,
          nodeName: this.config.name,
          admissionMode: this.config.gateMode,
          capabilities: {
            summary: this.config.name,
            skills: this.config.skills.map(id => ({ id, description: id })),
          },
          peersPath: join(this.stateDir, 'peers.json'),
        }),
      );
      await this.kernel.use(createRouterPlugin());
      await this.kernel.use(
        createGatePlugin({
          mode: this.config.gateMode,
          dndQueuePath: join(this.stateDir, 'gate-dnd.json'),
          localNodeId: keyPair.nodeId,
          hasLocalThread: envelope =>
            this.mailbox.hasLocalThread(envelope.semantic?.threadId, envelope.networkId, {
              excludeInboundMessageId: envelope.id,
            }),
          networkModes: Object.fromEntries(
            this.config.networks
              .filter(n => n.admissionMode)
              .map(n => [n.networkId, n.admissionMode!]),
          ),
        }),
      );
      await this.kernel.use(
        createDispatcherPlugin({
          requiredPolicies: () => this.config.policies,
          ledgerPath: join(this.stateDir, 'deliveries.json'),
          wrapExecutor: executor => this.wrapExecutorWithAttachments(executor),
          withExecutionScope: (batch, context, execute) =>
            serializeThreadDeliveries(this.mailbox, batch, context, (_commit, reservedContext) => execute(reservedContext)),
          resolveExecutor: envelope => this.resolveExecutorName(envelope),
          onError: (error, { stage, networkId, fromNodeId, messageId }) => {
            this.lastError = `${stage} failure for ${networkId}/${fromNodeId}/${messageId}: ${String(error)}`;
          },
        }),
      );
      await this.kernel.use(
        createEmitterPlugin({
          outbox: this.outbox,
          onSourceError: error => {
            this.lastError = String(error);
          },
        }),
      );
      startupSourceHold = this.emitter.holdSources?.();
      await this.kernel.use(this.integrationPlugin());
      this.outboxRedrive = new OutboxRedriveService({
        outbox: this.outbox,
        // Emitter owns routing, framing, transport send and receipt verification; the
        // mailbox only persists the resulting obligation state.
        deliver: (item, options) => {
          const redrive = this.emitter.redriveOutboxItem;
          if (!redrive) {
            throw new Error('Emitter does not support outbox redrive');
          }
          return redrive.call(this.emitter, item, options);
        },
        events: {
          on: (event, listener) => this.kernel.ctx.on(event, listener),
        },
        // Transport owns live reachability: a parked in-doubt target is only reconciled on
        // its normal schedule once a fresh beacon or its own tunnel proves it online.
        isPeerReachable: (networkId, nodeId) => this.transport.isPeerReachable(networkId, nodeId),
        onError: error => {
          this.lastError = String(error);
        },
        onTargetsResolved: (envelope, targetNodeIds, createdAt) => {
          this.mailbox.recordOutboundEnvelope(
            envelope,
            targetNodeIds,
            envelope.semantic?.replyMailbox ?? 'default',
            { createdAt, restore: true },
          );
        },
      });
      for (const route of this.config.routes) {
        this.installRoute(route);
      }
      for (const project of [...this.config.projects]) {
        await this.linkProject(project.rootPath, project.userPatchPath, { restore: true });
      }
      for (const ref of [...this.config.userPlugins]) {
        await this.installUserPlugin(ref);
      }
      this.assertConfiguredPluginsRegistered();
      for (const network of this.config.networks) {
        await this.transport.mountNetwork(network);
        if (network.admissionMode) {
          await this.node.updateNetworkAdmissionMode(network.networkId, network.admissionMode);
        }
      }
      startupSourceHold?.release({ start: true });
      for (const source of this.config.sources) {
        await this.installSource(source);
      }
      const gate = this.kernel.ctx.services.gate as NetworkGateService;
      for (const networkId of this.transport.listMountedNetworks()) {
        if (gate.getNetworkMode(networkId) !== 'open') continue;
        try {
          await gate.drainDnd(networkId);
        } catch (error) {
          // Failed items remain durable and ledger-fenced; keep the node available for recovery.
          this.lastError = String(error);
        }
      }
      await this.activateLarkNotifier();
      this.refreshTopicBindings();
      // Redrive starts only after networks are mounted: a queued obligation can address
      // them immediately, and the timer is unref'd so it never holds the process open.
      this.outboxRedrive.start();
      this.persist();
      this.started = true;
      return this;
    } catch (error) {
      startupSourceHold?.release({ start: false });
      await this.stop();
      throw error;
    }
  }

  private changeExternal<T>(change: () => Promise<T>): Promise<T> {
    const result = this.externalChanges.then(change);
    this.externalChanges = result.catch(() => {});
    return result;
  }

  // This is the sole dynamic import boundary for explicitly trusted local modules.
  private async loadExternalPlugin(
    ref: DealerProjectPluginRef,
    config: Record<string, any>,
    context: Omit<ExternalPluginContext, 'api'>,
  ): Promise<LoadedExternalPlugin> {
    const resolvedPath = resolve(context.projectRoot ?? this.stateDir, ref.module);
    const module = await import(pathToFileURL(resolvedPath).href);
    const exported = module.createPlugin ?? module.default;
    const factoryContext: ExternalPluginContext = {
      ...context,
      api: {
        parseYaml,
        parseMarkdownFrontmatter,
        parseTeamRegistry,
        resolveTeamRegistryMembers,
        createTeamRegistryRouterPlugin,
        writeAtomicCursorFile,
        readJsonCursorFile,
        everyReceiptSettled,
        createWebhookSourcePlugin,
        createPollWatermarkSourcePlugin,
        formatSingleLineError,
        createScriptSourcePlugin,
        createDedupCasPolicyPlugin,
        DEDUP_CAS_DUPLICATE_DETAIL,
        DEDUP_CAS_AMBIGUOUS_DETAIL,
        isConfirmedHandoffReceipt,
        isRetryablePreEffectReceipt,
        isUnattemptedOutboxItem,
        isDedupCasDuplicateReceipt,
        isDurableQueuedReceipt,
        createOrcaSpawnExecutorPlugin,
  createOrcaExecutorPlugin,
        createOrcaWaveExecutorPlugin,
        createCodexExecutorPlugin,
  createCodexCliExecutorPlugin,
  createClaudeAppExecutorPlugin,
  createChatgptAppExecutorPlugin,
  createAntigravityCliExecutorPlugin,
  createAntigravityAppExecutorPlugin,
        createClaudeCodeExecutorPlugin,
        createAntigravityExecutorPlugin,
        createAgentPtyExecutorPlugin,
        createNotifyExecutorPlugin,
        createInboxExecutorPlugin,
        createLocalAgentRouterPlugin,
        createLlmApiRouterPlugin,
      },
    };
    const candidate = typeof exported === 'function' ? await exported(config, factoryContext) : exported;
    if (!candidate || typeof candidate !== 'object' || typeof candidate.apply !== 'function') {
      throw new Error(`Invalid external plugin: ${ref.name}`);
    }
    const plugin = { ...candidate, name: candidate.name || ref.name };
    if (typeof plugin.name !== 'string' || !plugin.name.trim()) {
      throw new Error(`Invalid external plugin name: ${ref.name}`);
    }
    return { plugin, config };
  }

  private assertConfiguredPluginsRegistered(): void {
    const dispatcher = this.kernel.getService('dispatcher');
    for (const name of new Set([...this.config.executors, this.config.defaultExecutor])) {
      if (!dispatcher.hasExecutor(name)) throw new Error(`Unknown executor: ${name}`);
    }
    for (const name of this.config.policies) {
      if (!dispatcher.hasPolicy(name)) throw new Error(`Unknown policy: ${name}`);
    }
  }

  private async replaceExternal(
    previous: LoadedExternalPlugin[],
    next: LoadedExternalPlugin[],
    commit: () => Promise<void>,
  ): Promise<void> {
    const available = new Set(previous.map(entry => entry.plugin.name));
    const occupied = new Set(this.kernel.enabledPluginNames().filter(name => !available.has(name)));
    for (const entry of next) {
      if (occupied.has(entry.plugin.name)) {
        throw new Error(`Plugin name already owned: ${entry.plugin.name}`);
      }
      occupied.add(entry.plugin.name);
    }
    const config = structuredClone(this.config);
    const hold = this.emitter.holdSources?.();
    try {
      await this.kernel.applyPatch(previous.map(({ plugin }) => ({ name: plugin.name, enabled: false })));
      for (const entry of next) {
        await this.kernel.use(entry.plugin, entry.config);
      }
      await commit();
      if (this.started) this.assertConfiguredPluginsRegistered();
      this.persist();
    } catch (error) {
      this.config = config;
      try {
        await this.kernel.applyPatch([
          ...next.map(({ plugin }) => ({ name: plugin.name, plugin, enabled: false })),
          ...previous.map(entry => ({ ...entry, enabled: true })),
        ]);
        await this.publishSkills();
      } catch (rollbackError) {
        throw new AggregateError([error, rollbackError], 'External plugin change and rollback failed');
      }
      throw error;
    } finally {
      hold?.release({ start: !this.stopPromise });
    }
  }

  private async publishSkills(): Promise<void> {
    await this.node.updateSelfProfile({
      capabilities: {
        summary: this.config.name,
        skills: this.config.skills.map(id => ({ id, description: id })),
      },
    });
  }

  async linkProject(projectRoot: string, userPatchPath?: string, options: { restore?: boolean } = {}): Promise<{
    projectId: string;
    defaultNetworkId: string;
    loadedPlugins: string[];
    userPatchPath?: string;
  }> {
    return this.changeExternal(async () => {
      const rootPath = resolve(projectRoot);
      const manifest = readProjectManifest(rootPath);
      const onboardingNetworkId = manifest.onboarding?.networkId ?? manifest.defaultNetworkId;
      const onboardingPassphrase = manifest.onboarding?.passphrase;
      for (const [kind, topic] of Object.entries(manifest.topics ?? {})) {
        if (topic.defaultExecutor === undefined) {
          continue;
        }
        for (const [otherProjectId, other] of this.loadedProjects) {
          const existing = other.manifest.topics?.[kind]?.defaultExecutor;
          if (otherProjectId !== manifest.projectId && existing !== undefined && existing !== topic.defaultExecutor) {
            throw new Error(`Conflicting defaultExecutor for topic: ${kind}`);
          }
        }
      }
      const patchPath = resolve(userPatchPath ?? join(this.stateDir, 'projects', `${manifest.projectId}.patch.json`));
      const userPatch: Record<string, any> | undefined = existsSync(patchPath) ? readPatch(patchPath) : undefined;
      const bindings = userPatch?.topicBindings === undefined ? {} : userPatch.topicBindings;
      validateTopicBindings(bindings, this.config.executors, this.registry, this.config.executorConfig);
      for (const [kind, binding] of Object.entries(bindings)) {
        for (const [otherId, other] of this.loadedProjects) {
          const previous = other.userPatch?.topicBindings?.[kind];
          if (otherId !== manifest.projectId && previous !== undefined &&
              (canonicalJson(previous) !== canonicalJson(binding) || (!binding.projectId && other.rootPath !== rootPath))) {
            throw new Error(`Conflicting topicBindings for topic: ${kind}`);
          }
        }
      }
      if (userPatch?.skills !== undefined &&
          (!Array.isArray(userPatch.skills) || userPatch.skills.some((skill: unknown) => typeof skill !== 'string'))) {
        throw new Error('Invalid project user patch skills');
      }
      const overrides = userPatch?.pluginConfig;
      if (overrides !== undefined && (!overrides || typeof overrides !== 'object' || Array.isArray(overrides))) {
        throw new Error('Invalid project user patch pluginConfig');
      }
      const plugins: LoadedExternalPlugin[] = [];
      for (const ref of manifest.plugins ?? []) {
        const overlay = overrides && Object.hasOwn(overrides, ref.name) ? overrides[ref.name] : undefined;
        if (overlay !== undefined && (!overlay || typeof overlay !== 'object' || Array.isArray(overlay))) {
          throw new Error(`Invalid plugin configuration overlay: ${ref.name}`);
        }
        const config = { ...ref.config, ...overlay };
        plugins.push(await this.loadExternalPlugin(ref, config, {
          projectRoot: rootPath,
          stateDir: this.stateDir,
          runtime: this,
          userPatch,
        }));
      }
      // Retain explicit paths even before creation so the next start can discover the patch.
      const resolvedPatchPath = userPatchPath !== undefined || userPatch !== undefined ? patchPath : undefined;
      const linked = {
        projectId: manifest.projectId,
        rootPath,
        ...(resolvedPatchPath ? { userPatchPath: resolvedPatchPath } : {}),
      };
      const projectEntries = projectFingerprintEntries(manifest.projectId, rootPath, manifest, this.stateDir, resolvedPatchPath);
      const previousEntries = this.loadedProjectEntries.get(manifest.projectId);
      try {
        await this.replaceExternal(this.loadedProjects.get(manifest.projectId)?.plugins ?? [], plugins, async () => {
          this.config.skills = [...new Set([...this.config.skills, ...(manifest.skills ?? []), ...(userPatch?.skills ?? [])])];
          await this.publishSkills();
          this.config.projects = [...this.config.projects.filter(project => project.projectId !== manifest.projectId), linked];
          this.loadedProjectEntries.set(manifest.projectId, projectEntries);
          if (options.restore && onboardingPassphrase && manifest.onboarding?.bootstrapPeers?.length) {
            const network = this.config.networks.find(entry =>
              entry.networkId === onboardingNetworkId && entry.passphrase === onboardingPassphrase);
            if (network) {
              network.bootstrapPeers = [...new Set([...(network.bootstrapPeers ?? []), ...manifest.onboarding.bootstrapPeers])];
            }
          }
          if (onboardingPassphrase && !options.restore && !this.transport.listMountedNetworks().includes(onboardingNetworkId)) {
            await this.mountNetwork({
              networkId: onboardingNetworkId,
              passphrase: onboardingPassphrase,
              ...(manifest.onboarding?.bootstrapPeers?.length ? { bootstrapPeers: manifest.onboarding.bootstrapPeers } : {}),
            });
          } else if (onboardingPassphrase && this.transport.listMountedNetworks().includes(onboardingNetworkId) &&
                     manifest.onboarding?.bootstrapPeers?.length) {
            // Linking or restoring a project adds newly published project seeds to
            // an already-mounted network instead of requiring a manual remount.
            const current = this.config.networks.find(entry => entry.networkId === onboardingNetworkId)
              ?? this.transport.getNetworkConfig(onboardingNetworkId);
            const mergedSeeds = [...new Set([...(current?.bootstrapPeers ?? []), ...manifest.onboarding.bootstrapPeers])];
            if (current && current.passphrase === onboardingPassphrase && mergedSeeds.length > (current.bootstrapPeers?.length ?? 0)) {
              await this.mountNetwork({ ...current, bootstrapPeers: mergedSeeds });
            }
          }
        });
      } catch (error) {
        if (previousEntries) {
          this.loadedProjectEntries.set(manifest.projectId, previousEntries);
        } else {
          this.loadedProjectEntries.delete(manifest.projectId);
        }
        throw error;
      }
      this.loadedProjects.set(manifest.projectId, { manifest, plugins, userPatch, rootPath });
      this.refreshTopicBindings();
      return {
        projectId: manifest.projectId,
        defaultNetworkId: manifest.defaultNetworkId,
        loadedPlugins: plugins.map(entry => entry.plugin.name),
        ...(resolvedPatchPath ? { userPatchPath: resolvedPatchPath } : {}),
      };
    });
  }

  async unlinkProject(projectId: string): Promise<void> {
    return this.changeExternal(async () => {
      if (!this.config.projects.some(project => project.projectId === projectId)) {
        throw new Error(`Project not linked: ${projectId}`);
      }
      const previousEntries = this.loadedProjectEntries.get(projectId);
      try {
        await this.replaceExternal(this.loadedProjects.get(projectId)?.plugins ?? [], [], async () => {
          this.config.projects = this.config.projects.filter(project => project.projectId !== projectId);
          this.loadedProjectEntries.delete(projectId);
        });
      } catch (error) {
        if (previousEntries) {
          this.loadedProjectEntries.set(projectId, previousEntries);
        }
        throw error;
      }
      this.loadedProjects.delete(projectId);
      this.refreshTopicBindings();
    });
  }

  async installUserPlugin(ref: DealerProjectPluginRef): Promise<{ added: string }> {
    return this.changeExternal(async () => {
      validatePluginRefs([ref]);
      const loaded = await this.loadExternalPlugin(ref, ref.config ?? {}, { stateDir: this.stateDir, runtime: this });
      const previous = this.loadedUserPlugins.get(ref.name);
      const previousEntries = this.loadedUserPluginEntries;
      try {
        await this.replaceExternal(previous ? [previous] : [], [loaded], async () => {
          this.config.userPlugins = [...this.config.userPlugins.filter(plugin => plugin.name !== ref.name), structuredClone(ref)];
          this.loadedUserPluginEntries = userPluginFingerprintEntries(this.stateDir, this.config.userPlugins);
        });
      } catch (error) {
        this.loadedUserPluginEntries = previousEntries;
        throw error;
      }
      this.loadedUserPlugins.set(ref.name, loaded);
      return { added: ref.name };
    });
  }

  async removeUserPlugin(name: string): Promise<{ removed: string }> {
    return this.changeExternal(async () => {
      if (!this.config.userPlugins.some(plugin => plugin.name === name)) {
        throw new Error(`User plugin not installed: ${name}`);
      }
      const previous = this.loadedUserPlugins.get(name);
      const previousEntries = this.loadedUserPluginEntries;
      try {
        await this.replaceExternal(previous ? [previous] : [], [], async () => {
          this.config.userPlugins = this.config.userPlugins.filter(plugin => plugin.name !== name);
          this.loadedUserPluginEntries = userPluginFingerprintEntries(this.stateDir, this.config.userPlugins);
        });
      } catch (error) {
        this.loadedUserPluginEntries = previousEntries;
        throw error;
      }
      this.loadedUserPlugins.delete(name);
      return { removed: name };
    });
  }

  projectStatus(projectId?: string) {
    return {
      projects: this.config.projects.filter(project => !projectId || project.projectId === projectId).map(project => {
        const loaded = this.loadedProjects.get(project.projectId);
        return {
          ...project,
          manifest: loaded ? redactProjectManifest(loaded.manifest) : undefined,
          loadedPlugins: (loaded?.plugins ?? []).map(entry => entry.plugin.name),
        };
      }),
      userPlugins: this.config.userPlugins.filter(ref => this.loadedUserPlugins.has(ref.name)).map(ref => ({
        ...ref,
        loadedName: this.loadedUserPlugins.get(ref.name)!.plugin.name,
      })),
    };
  }

  resolveTopicBinding(kind: string, streamKey?: string): { binding: TopicBindingConfig; projectRoot?: string; fallback: boolean } | undefined {
    if (typeof kind !== 'string') return undefined;
    const { address, baseStream, match } = this.resolveTopicBindingMatch(kind, streamKey);
    if (!match) return undefined;
    const fallback = match.key === DEFAULT_TOPIC_BINDING_KEY;
    const { binding, projectRoot } = match;
    return {
      binding: !fallback && binding.mailboxId === undefined && binding.streamKey !== undefined && baseStream === binding.streamKey
        ? { ...binding, streamKey: address.streamKey }
        : binding,
      projectRoot,
      fallback,
    };
  }

  private resolveTopicBindingMatch(kind: string, streamKey?: string) {
    const address = resolveTopicAddress(kind, streamKey);
    const { topic } = address;
    const baseStream = address.streamKey === undefined ? undefined : baseStreamKeyOf(address.streamKey);
    const keys = [address.kind];
    if (baseStream !== undefined) keys.push(`${topic}:${baseStream}`);
    if (keys[0] !== topic) keys.push(topic);
    if (keys.at(-1) !== DEFAULT_TOPIC_BINDING_KEY) keys.push(DEFAULT_TOPIC_BINDING_KEY);

    const result = (key: string, binding: TopicBindingConfig, projectRoot?: string) => ({
      address, baseStream, match: { key, binding, projectRoot },
    });
    for (const key of keys) {
      for (const project of this.loadedProjects.values()) {
        const bindings = project.userPatch?.topicBindings;
        const binding = bindings && Object.hasOwn(bindings, key) ? bindings[key] : undefined;
        if (binding) return result(
          key, binding,
          binding.projectId ? this.config.projects.find(item => item.projectId === binding.projectId)?.rootPath : project.rootPath,
        );
      }
      const binding = this.config.topicBindings && Object.hasOwn(this.config.topicBindings, key) ? this.config.topicBindings[key] : undefined;
      if (binding) return result(key, binding, this.config.projects.find(item => item.projectId === binding.projectId)?.rootPath);
    }
    return { address, baseStream, match: undefined };
  }

  private collectTopicBindings(): [string, TopicBindingConfig][] {
    const bindings: [string, TopicBindingConfig][] = [];
    for (const project of this.loadedProjects.values()) {
      for (const entry of Object.entries(project.userPatch?.topicBindings ?? {})) bindings.push(entry);
    }
    for (const entry of Object.entries(this.config.topicBindings ?? {})) bindings.push(entry);
    return bindings;
  }

  private isSlotExplicitlyBound(
    mailboxId: string,
    slotStreamKey: string,
    bindings: readonly [string, TopicBindingConfig][] = this.collectTopicBindings(),
  ): boolean {
    return bindings.some(([key, binding]) =>
      binding.mailboxId === mailboxId ||
      binding.streamKey === slotStreamKey ||
      resolveTopicAddress(key).streamKey === slotStreamKey,
    );
  }

  /**
   * The composition root owns topic-binding precedence, so only it may decide whether an
   * uninitialized numbered slot actually inherits its base stream's binding. An explicit slot
   * binding (any executor, including one that never persists a wake target) suppresses
   * inheritance; otherwise the slot must belong to a pooled `maxConcurrency` wave binding or
   * resolve through `resolveTopicBindingMatch` to the same effective base binding that owns
   * `baseMailboxId`. A missing wake target is never evidence.
   */
  private slotInheritsBaseWakeTarget(mailboxId: string, baseMailboxId: string): boolean {
    if (!mailboxId.startsWith('stream:')) return false;
    const slotStreamKey = mailboxId.slice('stream:'.length);
    const parsed = parseNumberedStreamSlot(slotStreamKey);
    if (!parsed || baseMailboxId !== `stream:${parsed.baseStream}`) return false;
    const { baseStream, slotIndex } = parsed;
    const bindings = this.collectTopicBindings();
    if (this.isSlotExplicitlyBound(mailboxId, slotStreamKey, bindings)) return false;
    const seenKeys = new Set<string>();
    for (const [key] of bindings) {
      if (seenKeys.has(key)) continue;
      seenKeys.add(key);
      const effective = this.resolveTopicBinding(key)?.binding;
      if (!effective || effective.maxConcurrency === undefined || slotIndex < 2 || slotIndex > effective.maxConcurrency) {
        continue;
      }
      const addressing = this.registry.toMailboxBinding(effective, this.config.executorConfig);
      if (addressing.mode === 'wave' && resolveBoundMailboxId(key, addressing) === baseMailboxId) {
        return true;
      }
    }
    const topics = new Set<string>();
    for (const [key] of bindings) {
      if (key === DEFAULT_TOPIC_BINDING_KEY) continue;
      const { topic } = resolveTopicAddress(key);
      const { match } = this.resolveTopicBindingMatch(topic, baseStream);
      if (
        match !== undefined &&
        match.key !== DEFAULT_TOPIC_BINDING_KEY &&
        match.binding.mailboxId === undefined &&
        resolveBoundMailboxId(
          match.key,
          this.registry.toMailboxBinding(match.binding, this.config.executorConfig),
        ) === baseMailboxId
      ) {
        topics.add(topic);
      }
    }
    if (topics.size === 0) return false;
    for (const topic of topics) {
      const { address, match } = this.resolveTopicBindingMatch(topic, slotStreamKey);
      if (
        match === undefined ||
        match.key === DEFAULT_TOPIC_BINDING_KEY ||
        match.key === address.kind ||
        match.binding.mailboxId !== undefined ||
        resolveBoundMailboxId(
          match.key,
          this.registry.toMailboxBinding(match.binding, this.config.executorConfig),
        ) !== baseMailboxId
      ) {
        return false;
      }
    }
    return true;
  }

  private executorTopicBinding = (kind: string, streamKey?: string) => {
    const resolved = this.resolveTopicBinding(kind, streamKey);
    if (!resolved) return undefined;
    const { binding, projectRoot, fallback } = resolved;
    const addressing = this.registry.toMailboxBinding(binding, this.config.executorConfig);
    return {
      ...binding,
      defaultMode: addressing.mode,
      stream: addressing.stream,
      ...(fallback ? { fallback: true } : {}),
      repoRoot: projectRoot,
    };
  };

  resolveTopicMailboxBinding = (kind: string, streamKey?: string, payload?: Record<string, unknown>) => {
    const resolved = this.resolveTopicBinding(kind, streamKey);
    if (!resolved) return undefined;
    const addressing = this.registry.toMailboxBinding(resolved.binding, this.config.executorConfig, payload);
    return resolved.fallback ? { ...addressing, fallback: true } : addressing;
  };

  private resolveTopicLarkNotify(kind: string, streamKey?: string): { bound: boolean; notifyLark: boolean } {
    const { address, baseStream, match } = this.resolveTopicBindingMatch(kind, streamKey);
    const { topic } = address;
    const explicit = match?.binding.notifyLark;
    if (explicit !== undefined) return { bound: true, notifyLark: explicit };
    // An implicit numbered slot inherits a top-level binding's default only for its own stream.
    const inheritsBaseDefault = match?.key === topic && match.key !== DEFAULT_TOPIC_BINDING_KEY && baseStream !== undefined && match.binding.mailboxId === undefined &&
      resolveBoundMailboxId(topic, this.registry.toMailboxBinding(match.binding, this.config.executorConfig)) === `stream:${baseStream}`;
    const notifyLark = (address.kind === topic || inheritsBaseDefault) && ![...this.loadedProjects.values()].some(({ manifest }) =>
      this.registry.executor(manifest.topics?.[topic]?.defaultExecutor ?? '')?.interactiveAgent === true);
    return { bound: Boolean(match), notifyLark };
  }

  private async activateLarkNotifier(): Promise<void> {
    if (!this.config.larkNotify?.enabled) {
      if (this.larkNotifier) {
        await this.kernel.applyPatch([{ name: 'lark-mirror', enabled: false }]);
      }
      return;
    }
    const options: LarkMailboxNotifierOptions = {
      store: this.mailbox, config: this.config.larkNotify, stateDir: this.stateDir,
      localNodeId: this.transport.localNodeId, localMember: this.config.member,
      isWakeInFlight: id => this.wakeups?.isWakeInFlight(id) ?? false,
      acceptsDefaultItem: ({ envelope, mailboxId }) => {
        const streamKey = typeof envelope.payload?.streamKey === 'string' ? envelope.payload.streamKey : undefined;
        const { bound, notifyLark } = this.resolveTopicLarkNotify(envelope.kind, streamKey);
        if (!notifyLark) return false;
        return mailboxId === 'default' || bound || this.mailbox.resolveThreadLocalMailbox(envelope.semantic?.threadId ?? envelope.id, envelope.networkId, {
          excludeInboundMessageId: envelope.id,
        }) === mailboxId;
      },
      resolveSessionLink: (mailboxId, itemSequence) => {
        const target = this.mailbox.getWakeTarget(mailboxId);
        const preview = this.mailbox.check({ mailboxId, peek: true });
        return resolveAgentHostSessionLink(target, {
          hasOutstandingLease: Boolean(preview.deliveryId),
          itemSequence,
        });
      },
      commandRunner: this.options.commandRunner ?? runCommand,
      onError: (error: unknown) => { this.lastError = String(error); },
    };
    await this.kernel.use(createLarkMirrorPlugin(options));
  }

  previewAgentPreset(options: Parameters<typeof buildAgentBindingPreset>[0] & { cwd?: string }) {
    return resolveAgentBindingPreset(options, {
      projects: [...this.loadedProjects.values()].map(project => project.manifest),
      larkNotify: this.config.larkNotify, cwd: options.cwd,
    });
  }

  private resolveAntigravityGeminiDir(): string | undefined {
    const configured = this.config?.executorConfig?.['antigravity-app']?.geminiDir;
    if (configured !== undefined) {
      if (typeof configured !== 'string' || !configured.trim()) {
        throw new Error('Invalid executorConfig.antigravity-app.geminiDir');
      }
      return resolve(configured.trim());
    }
    return this.options.geminiDir ? resolve(this.options.geminiDir) : undefined;
  }

  private resolveAntigravitySocketPath(): string | undefined {
    const configured = this.config?.executorConfig?.['antigravity-app']?.antigravitySocketPath;
    if (configured !== undefined) {
      if (typeof configured !== 'string' || !configured.trim()) {
        throw new Error('Invalid executorConfig.antigravity-app.antigravitySocketPath');
      }
      return resolve(configured.trim());
    }
    return this.options.antigravitySocketPath ? resolve(this.options.antigravitySocketPath) : undefined;
  }

  async applyAgentPreset(
    options: Parameters<typeof buildAgentBindingPreset>[0] & {
      setDefault?: boolean;
      cwd?: string;
      geminiDir?: string;
    },
  ) {
    const preset = this.previewAgentPreset(options);
    const host = options.host === 'claude' ? 'claude-code' : options.host;
    const mode = options.mode ?? options.conversationMode ?? 'fixed';
    const sidecarWorkspacePath =
      preset.binding.workspacePath ??
      (preset.binding.projectId
        ? this.config.projects.find(project => project.projectId === preset.binding.projectId)?.rootPath
        : undefined) ??
      options.cwd;
    const explicitGeminiDir = options.geminiDir !== undefined ? resolve(options.geminiDir) : undefined;
    const effectiveGeminiDir = explicitGeminiDir ?? this.resolveAntigravityGeminiDir();
    const effectiveSocketPath = this.resolveAntigravitySocketPath();
    const executorConfig: Record<string, Record<string, unknown>> = {
      ...preset.executorConfig,
      ...(host === 'antigravity-app' && mode !== 'inbox-only' && explicitGeminiDir !== undefined
        ? { 'antigravity-app': { ...preset.executorConfig['antigravity-app'], geminiDir: explicitGeminiDir } }
        : {}),
    };
    const defaultExecutor = options.setDefault ? preset.defaultExecutor : this.config.defaultExecutor;
    const nextConfig: RuntimeConfig = {
      ...structuredClone(this.config),
      executors: [...new Set([...this.config.executors, preset.binding.executor, defaultExecutor])],
      topicBindings: { ...this.config.topicBindings, [preset.topic]: preset.binding },
      executorConfig: {
        ...structuredClone(this.config.executorConfig),
        ...Object.fromEntries(
          Object.entries(executorConfig).map(([name, config]) => [name, { ...this.config.executorConfig[name], ...config }]),
        ),
      },
      defaultExecutor,
      ...(preset.larkNotify ? { larkNotify: preset.larkNotify } : {}),
    };
    validateConfig(nextConfig, { executorOverrides: this.options.executorOverrides, registry: this.registry });
    const sidecar =
      host === 'antigravity-app' && mode !== 'inbox-only'
        ? installAntigravityAppSidecar({
            geminiDir: effectiveGeminiDir,
            workspacePath: sidecarWorkspacePath,
            socketPath: effectiveSocketPath,
          })
        : undefined;
    this.config = nextConfig;
    if (preset.larkNotify && this.started) {
      await this.activateLarkNotifier();
    }
    for (const name of this.config.executors) this.registerConfiguredExecutor?.(name);
    this.refreshTopicBindings();
    this.persist();
    return {
      applied: preset.topic,
      host,
      mode,
      defaultExecutor,
      binding: preset.binding,
      executorConfig,
      ...(preset.larkNotify ? { larkNotify: preset.larkNotify } : {}),
      ...(sidecar ? { sidecar } : {}),
    };
  }

  private refreshTopicBindings(): void {
    const bindings = this.collectTopicBindings();
    const kinds = new Set(bindings.map(([kind]) => kind));
    const wakeTargets = this.mailbox.listWakeTargets();
    const syncBinding = (
      kind: string,
      { binding, projectRoot }: { binding: TopicBindingConfig; projectRoot?: string },
      expectedMailboxId?: string,
    ) => {
      const addressing = this.registry.toMailboxBinding(binding, this.config.executorConfig);
      const mailboxId = resolveBoundMailboxId(kind, addressing);
      if (expectedMailboxId !== undefined && mailboxId !== expectedMailboxId) return;
      this.registry.executor(binding.executor)?.syncTopicWakeTarget?.({
        kind,
        mailboxId,
        binding,
        projectRoot,
        executorConfig: this.config.executorConfig[binding.executor],
        store: this.mailbox,
        wave: this.config.wave,
        addressing,
      });
      return mailboxId;
    };
    for (const kind of kinds) {
      const resolved = this.resolveTopicBinding(kind)!;
      const baseMailboxId = syncBinding(kind, resolved);
      if (!baseMailboxId?.startsWith('stream:')) continue;
      if (kind !== DEFAULT_TOPIC_BINDING_KEY && resolved.binding.mailboxId === undefined) {
        const { topic } = resolveTopicAddress(kind);
        for (const target of wakeTargets) {
          if (baseStreamKeyOf(target.mailboxId) !== baseMailboxId) continue;
          const slotStreamKey = target.mailboxId.slice('stream:'.length);
          const slotKind = `${topic}:${slotStreamKey}`;
          if (kinds.has(slotKind) || this.isSlotExplicitlyBound(target.mailboxId, slotStreamKey, bindings)) continue;
          const slot = this.resolveTopicBinding(topic, slotStreamKey);
          if (slot) syncBinding(slotKind, slot, target.mailboxId);
        }
        continue;
      }
      if ((resolved.binding.maxConcurrency ?? 1) <= 1) continue;
      const addressing = this.registry.toMailboxBinding(resolved.binding, this.config.executorConfig);
      if (addressing.mode !== 'wave') continue;
      for (const target of wakeTargets) {
        if (baseStreamKeyOf(target.mailboxId) !== baseMailboxId) continue;
        if (!this.slotInheritsBaseWakeTarget(target.mailboxId, baseMailboxId)) continue;
        this.registry.executor(resolved.binding.executor)?.syncTopicWakeTarget?.({
          kind,
          mailboxId: target.mailboxId,
          binding: resolved.binding,
          projectRoot: resolved.projectRoot,
          executorConfig: this.config.executorConfig[resolved.binding.executor],
          store: this.mailbox,
          wave: this.config.wave,
          addressing,
        });
      }
    }
  }

  resolveTopicDefaultExecutor(kind: string, streamKey?: string): string | undefined {
    const bound = this.resolveTopicBinding(kind, streamKey);
    if (bound) return bound.binding.executor;
    for (const { manifest } of this.loadedProjects.values()) {
      const executor = manifest.topics?.[kind]?.defaultExecutor;
      if (executor !== undefined) {
        return executor;
      }
    }
    return undefined;
  }

  resolveExecutorName(envelope: {
    id?: string;
    networkId?: string;
    replyToId?: string;
    kind: string;
    payload?: Record<string, any>;
    semantic?: { type?: string; threadId?: string; targetMailbox?: string };
  }): string {
    const localThread = this.mailbox?.resolveLocalThread(
      envelope.semantic?.threadId, envelope.networkId, { excludeInboundMessageId: envelope.id },
    );
    // Session control must land in the target mailbox, never in a new worktree.
    if (isSessionControlEnvelope(envelope, localThread?.hasLocalThread === true)) {
      return 'inbox';
    }
    const explicit = envelope.payload?.executor;
    if (typeof explicit === 'string' && explicit.trim().length > 0) {
      return explicit;
    }
    const streamKey = typeof envelope.payload?.streamKey === 'string' ? envelope.payload.streamKey : undefined;
    const targetMailbox = envelope.semantic?.targetMailbox;
    // The signed-header boundary rejects invalid targets. Keep direct selection side-effect-free too.
    if (targetMailbox !== undefined && !isValidMailboxId(targetMailbox)) return 'inbox';
    const sessionMailbox = resolveSessionOrThreadMailbox(envelope, localThread?.localMailbox);
    if (sessionMailbox !== undefined) {
      const resolved = this.resolveTopicBinding(envelope.kind, streamKey);
      const mailboxBinding = this.resolveTopicMailboxBinding(envelope.kind, streamKey, envelope.payload);
      const boundMailboxId = mailboxBinding ? resolveBoundMailboxId(
        resolveTopicAddress(envelope.kind, streamKey).kind,
        mailboxBinding,
      ) : 'default';
      if (sessionMailbox !== boundMailboxId) return 'inbox';
      if (resolved) return resolved.binding.executor;
    }
    return this.resolveTopicDefaultExecutor(envelope.kind, streamKey) ?? this.config.defaultExecutor;
  }

  /** Every registered executor receives the same attachment and receiver-config boundary. */
  private wrapExecutorWithAttachments(executor: ExecutorPlugin<any>): ExecutorPlugin<any> {
    return { ...executor, execute: async (batch, context, config) => {
      const local = [];
      const signedEnvelopes: Record<string, MessageEnvelope> = { ...(context.signedEnvelopes ?? {}) };
      try {
        for (const envelope of batch) {
          signedEnvelopes[envelope.id] ??= structuredClone(envelope);
          const directory = join(this.stateDir, 'attachments', encodeURIComponent(envelope.id));
          const files: string[] = [];
          for (const [index, attachment] of envelope.attachments.entries()) {
            mkdirSync(directory, { recursive: true, mode: 0o700 });
            const destination = join(directory, `${index}-${basename(attachment.name)}`);
            await this.transport.fetchBlobToPath(attachment.ticket, destination);
            files.push(destination);
          }
          const payload = envelope.payload && typeof envelope.payload === 'object' && !Array.isArray(envelope.payload) ? envelope.payload : {};
          local.push({ ...envelope, payload: { ...payload, localAttachments: files } });
        }
      } catch (error) {
        const failure = error instanceof Error ? error : new Error(String(error));
        throw Object.assign(failure, { beforeExternalEffect: true });
      }
      return executor.execute(local, { ...context, signedEnvelopes }, { ...config, ...this.config.executorConfig[executor.name] });
    } };
  }

  private describeInboundMailbox(envelope: MessageEnvelope): string {
    const streamKey = typeof envelope.payload?.streamKey === 'string' ? envelope.payload.streamKey : undefined;
    const binding = this.resolveTopicMailboxBinding(envelope.kind, streamKey, envelope.payload);
    const localThread = this.mailbox.resolveLocalThread(envelope.semantic?.threadId, envelope.networkId, {
      excludeInboundMessageId: envelope.id,
    });
    // The registry handles queued mode hints without validating execution prematurely.
    return resolveMailboxId(
      { ...envelope, payload: { ...envelope.payload, mode: undefined, conversationMode: undefined } },
      binding,
      localThread.localMailbox,
      this.registry.toMailboxBinding({ executor: this.resolveExecutorName(envelope) }, this.config.executorConfig, envelope.payload).mode,
      localThread.hasLocalThread,
    );
  }

  private integrationPlugin(): Plugin {
    return {
      name: 'runtime-plugins',
      inject: ['dispatcher', 'transport', 'emitter', 'router'],
      apply: ctx => {
        // The mailbox owns admitted delivery routes. The dispatcher also reports queued and
        // non-mailbox executions so their authenticated history is available for inspection.
        ctx.on('dispatcher/inbound', ({ envelope, receipt }) => {
          if (receipt.stage === 'rejected') {
            return;
          }
          try {
            const committed = this.mailbox.getInboundThreadRecord(envelope.id, envelope.networkId);
            if (committed && committed.mailboxCommitted !== false) {
              if (receipt.stage === 'dispatched') {
                const target = this.mailbox.getWakeTarget(committed.localMailbox);
                if (target) this.registry.pinDeliveredInboundMailbox(this.mailbox, committed.localMailbox, target);
              }
              return;
            }
            const execution = receipt.stage === 'dispatched' && receipt.executionReceipt;
            const envelopeMailboxes = execution ? execution.envelopeMailboxes : undefined;
            const reportedMailbox = envelopeMailboxes !== undefined
              ? Object.hasOwn(envelopeMailboxes, envelope.id) ? normalizeMailboxId(envelopeMailboxes[envelope.id]) : 'default'
              : execution && typeof execution.mailboxId === 'string' &&
                (!Array.isArray(execution.mailboxIds) || execution.mailboxIds.length === 1)
                ? normalizeMailboxId(execution.mailboxId) : undefined;
            const mailboxId = reportedMailbox ?? this.describeInboundMailbox(envelope);
            this.mailbox.recordInboundEnvelope(envelope, mailboxId, { committed: false });
          } catch (error) {
            this.lastError = String(error);
          }
        });
        ctx.on('emitter/prepare', (envelope, next) => {
          if (envelope.semantic?.replyMailbox !== undefined || typeof envelope.kind !== 'string') return next(envelope);
          const streamKey = typeof envelope.payload?.streamKey === 'string' ? envelope.payload.streamKey : undefined;
          const { match } = this.resolveTopicBindingMatch(envelope.kind, streamKey);
          if (!match || match.key === DEFAULT_TOPIC_BINDING_KEY) return next(envelope);
          const { kind: bindingKind } = resolveTopicAddress(envelope.kind, streamKey);
          const replyMailbox = resolveBoundMailboxId(bindingKind, this.registry.toMailboxBinding(match.binding, this.config.executorConfig));
          return next(replyMailbox === 'default' ? envelope : {
            ...envelope, semantic: { ...(envelope.semantic ?? { type: 'message' as const, threadId: envelope.id }), replyMailbox },
          });
        });
        ctx.on('emitter/sent', ({ envelope, targetNodeIds, createdAt }) => {
          try {
            this.mailbox.recordOutboundEnvelope(
              envelope,
              targetNodeIds,
              envelope.semantic?.replyMailbox ?? 'default',
              { createdAt },
            );
          } catch (error) {
            this.lastError = String(error);
          }
        });
        const runner = this.options.commandRunner ?? runCommand;
        const linkedProjectRoots = Object.fromEntries(
          this.config.projects.map(project => [project.projectId, project.rootPath]),
        );
        const overrides = new Map((this.options.executorOverrides ?? []).map(executor => [executor.name, executor]));
        this.registerConfiguredExecutor = name => {
          if (ctx.services.dispatcher.hasExecutor(name)) return;
          const descriptor = this.registry.executor(name);
          const override = overrides.get(name);
          if (!descriptor && !override) return; // External plugins register after the composition root.
          const created = descriptor?.create({
            stateDir: this.stateDir, config: this.config.executorConfig[name] ?? {},
            store: this.mailbox, wakeup: this.wakeups, wave: this.config.wave,
            projectRoots: linkedProjectRoots, commandRunner: runner,
            stdioSpawner: this.options.stdioSpawner,
            geminiDir: () => this.resolveAntigravityGeminiDir(),
            antigravitySocketPath: () => this.resolveAntigravitySocketPath(),
            antigravityBridgeTimeoutMs: this.options.antigravityBridgeTimeoutMs,
            resolveTopicBinding: this.executorTopicBinding, resolveMailboxBinding: this.resolveTopicMailboxBinding,
          });
          const registration = ctx.services.dispatcher.registerExecutor(
            override ?? created!.plugin, created?.runtimeConfig ?? this.config.executorConfig[name] ?? {},
          );
          ctx.effect(() => () => registration.dispose());
        };
        for (const name of new Set(this.config.executors)) this.registerConfiguredExecutor(name);
        for (const name of this.config.policies) {
          const descriptor = this.registry.policy(name);
          if (!descriptor) continue;
          let legacyLedger: DeliveryLedger | undefined;
          const registration = ctx.services.dispatcher.registerPolicy(
            descriptor.create({
              stateDir: this.stateDir,
              resolveLegacyWatermarkStatus: (key, revision) => {
                const parts: unknown = JSON.parse(key);
                if (!Array.isArray(parts) || parts.length !== 3 || parts.some(part => typeof part !== 'string')) {
                  return 'unknown';
                }
                const [networkId, senderNodeId, entityId] = parts;
                legacyLedger ??= new DeliveryLedger(join(this.stateDir, 'deliveries.json'));
                const receipt = legacyLedger.get(key);
                if (this.mailbox.hasConfirmedEnvelope(networkId, senderNodeId, entityId, revision) ||
                    receipt?.stage === 'dispatched' || receipt?.stage === 'settled') return 'settled';
                return 'unknown';
              },
            }),
          );
          ctx.effect(() => () => registration.dispose());
        }
      },
    };
  }

  /** Deterministic flush of pending durable wakeups (primary test/inspection hook). */
  async flushWakeups(): Promise<void> {
    await this.wakeups.waitUntilIdle();
    await this.wakeups.flushWakeups();
  }

  /** Read the slot's current activity and readiness without leasing or waking its mail. */
  probeSlot(mailboxId: string): Promise<SlotProbeResult> {
    if (!this.wakeups) {
      const pending = this.mailbox.check({ mailboxId, peek: true });
      const busy = Boolean(pending.deliveryId || pending.items.length > 0);
      return Promise.resolve({ busy, ready: !busy });
    }
    return this.wakeups.probeSlot(mailboxId, { outbox: this.outbox });
  }

  listOutbox(filter: OutboxListFilter = {}): OutboxItem[] {
    if (!this.outbox) {
      throw new Error('Outbox is not available before the runtime starts');
    }
    return this.outbox.list(filter);
  }

  /** Explicit operator retry for terminal local (not signed) outbox failures. */
  requeueOutbox(id: string): OutboxItem | undefined {
    if (!this.outbox) {
      throw new Error('Outbox is not available before the runtime starts');
    }
    return this.outbox.requeue(id);
  }

  /** Explicit operator drop of dead pending outbox targets or queued obligations. */
  dropOutbox(filter: OutboxDropFilter): OutboxDropResult {
    if (!this.outbox) {
      throw new Error('Outbox is not available before the runtime starts');
    }
    return this.outbox.drop(filter);
  }

  /** Operator/test flush of the durable outbox; redrive also runs on peer events and timers. */
  flushOutbox(options: OutboxFlushOptions = {}): Promise<OutboxFlushResult> {
    if (!this.outboxRedrive) {
      return Promise.reject(new Error('Outbox redrive is not running'));
    }
    return this.outboxRedrive.flush(options);
  }

  async mountNetwork(network: NetworkMountConfig & { role?: string }): Promise<void> {
    if (!network.networkId || !network.passphrase) {
      throw new Error('Network and passphrase required');
    }
    if (network.admissionMode) {
      admissionMode(network.admissionMode);
    }
    if (network.defaultForMember !== undefined && typeof network.defaultForMember !== 'boolean') {
      throw new Error('Network defaultForMember must be a boolean');
    }
    const existing = this.config.networks.find(n => n.networkId === network.networkId);
    const defaultForMember =
      network.defaultForMember !== undefined ? network.defaultForMember : existing?.defaultForMember;
    const { defaultForMember: _ignoredDefault, ...networkRest } = network;
    const resolved: NetworkMountConfig & { role?: string } = {
      ...networkRest,
      ...(network.admissionMode ?? existing?.admissionMode ? { admissionMode: network.admissionMode ?? existing?.admissionMode } : {}),
      ...(network.role ?? existing?.role ? { role: network.role ?? existing?.role } : {}),
      ...(defaultForMember === true ? { defaultForMember: true } : {}),
    };
    const previous = this.transport.getNetworkConfig(network.networkId);
    const previousDefaultForMember = existing
      ? existing.defaultForMember === true
      : previous
        ? this.node.getSelfCard(network.networkId).defaultForMember === true
        : false;
    const rollbackConfig = previous
      ? (() => {
          const { defaultForMember: _staleDefault, ...previousRest } = previous;
          return {
            ...previousRest,
            ...(previousDefaultForMember ? { defaultForMember: true } : {}),
          };
        })()
      : undefined;
    if (previous) await this.transport.unmountNetwork(network.networkId);
    try {
      await this.transport.mountNetwork(resolved);
    } catch (error) {
      if (rollbackConfig) {
        await this.transport.mountNetwork(rollbackConfig);
        await this.node.updateNetworkDefaultForMember(
          rollbackConfig.networkId,
          previousDefaultForMember,
        );
      }
      throw error;
    }
    if (resolved.admissionMode) {
      await this.gate.setNetworkMode(resolved.networkId, resolved.admissionMode);
      await this.node.updateNetworkAdmissionMode(resolved.networkId, resolved.admissionMode);
    }
    await this.node.updateNetworkDefaultForMember(
      resolved.networkId,
      resolved.defaultForMember === true,
    );
    this.config.networks = this.config.networks.filter(n => n.networkId !== resolved.networkId);
    this.config.networks.push(structuredClone(resolved));
    this.persist();
  }

  getNetworkDefaultForMember(networkId: string) {
    const network = this.config.networks.find(n => n.networkId === networkId);
    if (!network || !this.transport.listMountedNetworks().includes(networkId)) {
      throw new Error(`Network not mounted: ${networkId}`);
    }
    return this.node.getNetworkDefaultForMember(networkId);
  }

  async setNetworkDefaultForMember(networkId: string, enabled: boolean) {
    if (typeof enabled !== 'boolean') {
      throw new Error('defaultForMember must be a boolean');
    }
    const network = this.config.networks.find(n => n.networkId === networkId);
    if (!network || !this.transport.listMountedNetworks().includes(networkId)) {
      throw new Error(`Network not mounted: ${networkId}`);
    }
    await this.node.updateNetworkDefaultForMember(networkId, enabled);
    if (enabled) {
      network.defaultForMember = true;
    } else {
      delete network.defaultForMember;
    }
    this.persist();
    return this.getNetworkDefaultForMember(networkId);
  }

  async unmountNetwork(id: string): Promise<void> {
    await this.transport.unmountNetwork(id);
    this.config.networks = this.config.networks.filter(n => n.networkId !== id);
    this.persist();
  }

  async setGateMode(mode: AdmissionMode, networkId?: string): Promise<void> {
    admissionMode(mode);
    if (networkId) {
      const network = this.config.networks.find(n => n.networkId === networkId);
      if (!network) {
        throw new Error('Network not mounted');
      }
      await this.gate.setNetworkMode(networkId, mode);
      network.admissionMode = mode;
      await this.node.updateNetworkAdmissionMode(networkId, mode);
    } else {
      await this.gate.setMode(mode);
      this.config.gateMode = mode;
      for (const network of this.config.networks) {
        await this.node.updateNetworkAdmissionMode(network.networkId, this.gate.getNetworkMode(network.networkId));
      }
    }
    this.persist();
  }

  installRoute(spec: PluginSpec): Disposable {
    let judge;
    if (spec.type === 'local-agent') {
      judge = createLocalAgentRouterPlugin({ ...spec.config, commandRunner: this.options.commandRunner });
    } else if (spec.type === 'llm-api') {
      if (!spec.config.endpoint || !spec.config.model) {
        throw new Error('llm-api requires endpoint and model');
      }
      judge = createLlmApiRouterPlugin(spec.config as any);
    } else {
      throw new Error(`Unknown route type: ${spec.type}`);
    }
    const registration = this.kernel.getService('router').registerJudge(judge);
    this.kernel.ctx.effect(() => () => registration.dispose());
    return registration;
  }

  listSources(): SourceDescriptor[] {
    return this.emitter.listSources!();
  }

  wakeSource(name: string): Promise<{ name: string; woken: boolean }> {
    return this.emitter.wakeSource!(name);
  }

  async installSource(spec: PluginSpec): Promise<Disposable> {
    let source: SourcePlugin;
    if (spec.type === 'webhook') {
      source = createWebhookSourcePlugin(spec.config);
    } else if (spec.type === 'script') {
      if (!spec.config.command) {
        throw new Error('script requires command');
      }
      source = createScriptSourcePlugin({ ...spec.config, commandRunner: this.options.commandRunner } as any);
    } else if (spec.type === 'poll-watermark') {
      if (!spec.config.url) {
        throw new Error('poll-watermark requires url returning {items,cursor}');
      }
      const cursorPath = join(this.stateDir, `cursor-${encodeURIComponent(spec.config.name ?? spec.config.url)}.json`);
      source = createPollWatermarkSourcePlugin({
        name: spec.config.name,
        initialCursor: existsSync(cursorPath)
          ? JSON.parse(readFileSync(cursorPath, 'utf8'))
          : spec.config.initialCursor ?? null,
        intervalMs: spec.config.intervalMs ?? 10000,
        poll: async (cursor, signal) => {
          const url = new URL(spec.config.url);
          if (cursor !== null) {
            url.searchParams.set('cursor', JSON.stringify(cursor));
          }
          const response = await fetch(url, {
            signal: AbortSignal.any([signal, AbortSignal.timeout(30_000)]),
          });
          if (!response.ok) {
            throw new Error(`Poll HTTP ${response.status}`);
          }
          return response.json();
        },
        toInput: item => item as any,
        saveCursor: async cursor => saveJson(cursorPath, cursor),
        onError: error => {
          this.lastError = String(error);
        },
        onPollStatus: event => {
          console.error(`[dealer:source] ${JSON.stringify(event)}`);
        },
      });
    } else {
      throw new Error(`Unknown source type: ${spec.type}`);
    }
    const registration = this.emitter.registerSource(source);
    try {
      await registration.started;
      return registration;
    } catch (error) {
      try {
        await registration.dispose();
      } catch {
        // Ignore rollback disposal error
      }
      throw error;
    }
  }

  status() {
    const defaultForMemberNetworks = this.config.networks
      .filter(n => n.defaultForMember === true)
      .map(n => n.networkId);
    return {
      running: this.started,
      supervised: this.supervised,
      nodeId: this.transport.localNodeId,
      profile: this.config.profile,
      member: this.config.member,
      name: this.config.name,
      endpoint: this.transport.endpointAddr,
      networks: this.transport.listMountedNetworks(),
      ...(defaultForMemberNetworks.length > 0 ? { defaultForMemberNetworks } : {}),
      gateMode: this.gate.getMode(),
      lastError: this.lastError,
      outbox: { queuedCount: this.outbox ? this.outbox.queuedCount() : 0 },
      queues: compactQueueSummary(this.mailbox),
      runtimeFingerprint: this.currentDaemonFingerprint(),
      autoUpdate: readAutoUpdateStatus(this.stateDir),
    };
  }

  drainBlockers(): { dispatches: number; wakeups: number; controlRequests: number } {
    return {
      dispatches: this.kernel.hasService('dispatcher')
        ? this.kernel.ctx.services.dispatcher.activeCount()
        : 0,
      wakeups: this.wakeups?.activeCount() ?? 0,
      controlRequests: this.activeMutatingControlRequests,
    };
  }

  isIdleForRestart(): boolean {
    if (!this.started || this.isStoppingOrDraining() || !this.kernel.hasService('dispatcher')) {
      return false;
    }
    const { dispatches, wakeups, controlRequests } = this.drainBlockers();
    return dispatches === 0 && wakeups === 0 && controlRequests === 0;
  }

  /**
   * Wait for the daemon to quiesce without polling: the dispatcher's idle transition and every
   * control request's completion wake the wait. A timeout leaves the daemon fully serving,
   * including in-flight dispatches that still need control.sock to settle. Only a confirmed
   * drain synchronously fences new control requests and commits the daemon to stopping.
   *
   * The decision is single-flight. A concurrent shutdown request joins the running drain
   * instead of opening a second one, and the control slot it holds joins the allowance the
   * drain tolerates, so two `node down` callers can neither block each other nor commit twice.
   * A caller holding no control slot (`gracefulStop`) widens nothing: unrelated control work
   * still blocks the commit.
   */
  async drainForStop(
    options: { drainTimeoutMs?: number; callerControlRequests?: number } = {},
  ): Promise<boolean> {
    const callerControlRequests = options.callerControlRequests ?? 0;
    this.shutdownControlSlots += callerControlRequests;
    // The joined caller widens the allowance it is part of; re-evaluate now instead of leaving
    // the running drain to wait on the request that just joined it.
    this.wakeDrainWaiters();
    try {
      if (!this.drainDecision) {
        const decision = this.waitForDrain(
          options.drainTimeoutMs ?? 15_000,
          () =>
            this.kernel.ctx.services.dispatcher.activeCount() === 0 &&
            (this.wakeups?.activeCount() ?? 0) === 0 &&
            this.activeMutatingControlRequests <= this.shutdownControlSlots,
          () => {
            // Node.js runs this turn to completion before a new request or timer can be admitted,
            // so the control, outbox, and wakeup scheduling fences open atomically at the commit
            // point, never during a drain that may defer.
            this.draining = true;
            this.outboxRedrive?.quiesce();
            this.wakeups?.quiesce();
            this.fireStoppingListeners();
          },
        );
        this.drainDecision = decision.then(
          drained => {
            if (!drained) {
              // A deferred drain leaves no decision behind: a later shutdown may try again.
              this.drainDecision = undefined;
            }
            return drained;
          },
          error => {
            // A failed drain decision must not poison every later shutdown attempt.
            this.drainDecision = undefined;
            throw error;
          },
        );
      }
      return await this.drainDecision;
    } finally {
      this.shutdownControlSlots -= callerControlRequests;
    }
  }

  private async waitForDrain(
    timeoutMs: number,
    drained: () => boolean,
    onCommit: () => void,
  ): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    while (!drained()) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        break;
      }
      await this.waitForDrainWake(remaining);
    }
    if (!drained()) {
      return false;
    }
    onCommit();
    return true;
  }

  private wakeDrainWaiters(): void {
    for (const wake of [...this.drainWakeups]) {
      wake();
    }
  }

  private waitForDrainWake(timeoutMs: number): Promise<void> {
    const dispatcher = this.kernel.ctx.services.dispatcher;
    return new Promise<void>(resolve => {
      let settled = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      let idle: Disposable | undefined;
      let wakeupIdle: Disposable | undefined;
      const wake = () => {
        if (settled) {
          return;
        }
        settled = true;
        if (timer !== undefined) {
          clearTimeout(timer);
        }
        idle?.dispose();
        wakeupIdle?.dispose();
        this.drainWakeups.delete(wake);
        resolve();
      };
      // The bounded wait is real work; an unref'd timer would let the event loop exit
      // under a drain that is still pending.
      timer = setTimeout(wake, timeoutMs);
      this.drainWakeups.add(wake);
      idle = dispatcher.onIdle(wake);
      wakeupIdle = this.wakeups?.onIdle(wake);
    });
  }

  /** One owner for decrementing in-flight control work and waking drain waiters. */
  private controlRequestSettled(): void {
    this.activeMutatingControlRequests--;
    this.wakeDrainWaiters();
    if (this.activeMutatingControlRequests === 0 && !this.isStoppingOrDraining()) {
      this.onControlIdle?.();
    }
  }

  async gracefulStop(options: { drainTimeoutMs?: number } = {}): Promise<void> {
    if (!(await this.drainForStop(options))) {
      throw new Error('Daemon drain timed out with active work; restart deferred');
    }
    await this.stop();
  }

  async serveControl(
    handler: (
      argv: string[],
      context: ControlRequestContext,
    ) => Promise<{ code: number; stdout: string[]; stderr: string[] }>,
    options: ControlServerOptions = {},
  ): Promise<void> {
    if (this.server) {
      throw new Error('Control server already started');
    }
    const keepaliveMs = options.keepaliveMs ?? DEFAULT_KEEPALIVE_MS;
    if (!Number.isSafeInteger(keepaliveMs) || keepaliveMs <= 0) {
      throw new Error('Keepalive interval must be a positive integer');
    }
    // Only the stateDir lock owner may remove a stale socket.
    rmSync(this.socketPath, { force: true });
    const server = createServer(async (request, response) => {
      if (
        request.method !== 'POST' ||
        (request.url !== '/cli' && request.url !== '/cli-stream')
      ) {
        response.writeHead(404).end();
        return;
      }
      if (this.draining) {
        response.writeHead(503).end(JSON.stringify({ error: 'Daemon is draining' }));
        return;
      }
      const expectedInstance = request.headers[EXPECTED_INSTANCE_HEADER];
      const controlContext = {
        expectedInstance: typeof expectedInstance === 'string' ? expectedInstance : undefined,
      };
      if (request.url === '/cli') {
        let mutatingCounted = false;
        try {
          const argv = parseControlArgv(await readControlBody(request));
          if (this.draining) {
            if (!response.destroyed && !response.writableEnded) {
              response.writeHead(503).end(JSON.stringify({ error: 'Daemon is draining' }));
            }
            return;
          }
          if (options.isReadOnlyArgv?.(argv) !== true) {
            this.activeMutatingControlRequests++;
            mutatingCounted = true;
          }
          const result = await handler(argv, { ...controlContext, signal: new AbortController().signal });
          response
            .writeHead(200, { 'content-type': 'application/json' })
            .end(JSON.stringify(result));
        } catch (error) {
          if (!response.destroyed && !response.writableEnded) {
            response.writeHead(400).end(JSON.stringify({ error: String(error) }));
          }
        } finally {
          if (mutatingCounted) {
            this.controlRequestSettled();
          }
        }
        return;
      }
      const controller = new AbortController();
      let completed = false;
      let started = false;
      let mutatingCounted = false;
      let keepalive: ReturnType<typeof setInterval> | undefined;
      const clearKeepalive = () => {
        if (keepalive) {
          clearInterval(keepalive);
          keepalive = undefined;
        }
      };
      const abortIfActive = () => {
        clearKeepalive();
        if (!completed) {
          controller.abort();
        }
      };
      // A completed request body also emits 'close' on the request stream; only a premature
      // connection loss aborts the handler. The response stream reports disconnect reliably.
      request.on('close', () => {
        if (!request.complete) {
          abortIfActive();
        }
      });
      response.on('close', abortIfActive);
      response.on('error', abortIfActive);
      try {
        const argv = parseControlArgv(await readControlBody(request));
        if (this.draining) {
          if (!response.destroyed && !response.writableEnded) {
            response.writeHead(503).end(JSON.stringify({ error: 'Daemon is draining' }));
          }
          return;
        }
        if (options.isReadOnlyArgv?.(argv) !== true) {
          this.activeMutatingControlRequests++;
          mutatingCounted = true;
        }
        if (!response.destroyed && !response.writableEnded) {
          response.writeHead(200, { 'content-type': 'application/x-ndjson' });
          started = true;
          keepalive = setInterval(() => {
            if (!completed && !response.destroyed && !response.writableEnded) {
              response.write(`${JSON.stringify({ type: 'keepalive', ts: Date.now() })}\n`);
            }
          }, keepaliveMs);
          keepalive.unref();
        }
        let line: Record<string, unknown>;
        try {
          const result = await handler(argv, { ...controlContext, signal: controller.signal });
          line = { type: 'result', result };
        } catch (error) {
          line = {
            type: 'error',
            error: error instanceof Error ? error.message : String(error),
          };
        }
        completed = true;
        clearKeepalive();
        if (!response.destroyed && !response.writableEnded) {
          response.end(`${JSON.stringify(line)}\n`);
        }
      } catch (error) {
        completed = true;
        clearKeepalive();
        if (!response.destroyed && !response.writableEnded) {
          if (!started) {
            response.writeHead(400).end(JSON.stringify({ error: String(error) }));
          } else {
            response.end(`${JSON.stringify({ type: 'error', error: String(error) })}\n`);
          }
        }
      } finally {
        if (mutatingCounted) {
          this.controlRequestSettled();
        }
        completed = true;
        clearKeepalive();
      }
    });
    this.server = server;
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(this.socketPath, () => {
        server.off('error', reject);
        resolve();
      });
    });
    chmodSync(this.socketPath, 0o600);
    this.daemonInstanceId = processOwnerRecord().instanceId;
    this.daemonStartedAt = new Date().toISOString();
    this.writeDaemonFingerprintRecord();
  }

  /** Single owner of the irreversible teardown: every concurrent caller awaits one stop. */
  stop(): Promise<void> {
    this.stopPromise ??= this.finishStop();
    return this.stopPromise;
  }

  private async finishStop(): Promise<void> {
    // Synchronously fence new control requests, outbox redrives, and background wake launches
    // so a direct SIGTERM/stop() immediately answers 503 on control.sock and blocks new work.
    this.draining = true;
    this.outboxRedrive?.quiesce();
    this.wakeups?.quiesce();
    // A direct stop() skips drainForStop(), so this is the only place its listeners can learn
    // that the services they call are about to disappear.
    this.fireStoppingListeners();
    const hadServer = this.server !== undefined;
    try {
      await this.wakeups?.stop();
    } finally {
      try {
        // Dispose transport before kernel.stop() so hung outbound sockets in both
        // PeerDirectoryService heartbeats and OutboxRedriveService unblock immediately
        // instead of stalling node.dispose() for 4s per mounted network.
        if (this.kernel.hasService('transport')) {
          await this.transport.dispose();
        }
      } finally {
        try {
          await this.kernel.stop();
        } finally {
          try {
            await this.outboxRedrive?.stop();
          } finally {
            try {
              // Only the instance that created the control server may remove its socket.
              if (this.ownsLock && hadServer) {
                this.server?.closeAllConnections?.();
                if (this.server?.listening) {
                  await new Promise<void>((resolve, reject) => {
                    this.server!.close(error => (error ? reject(error) : resolve()));
                  });
                }
                this.server = undefined;
                rmSync(this.socketPath, { force: true });
              }
            } finally {
              try {
                // Capture the authoritative continuation snapshot only after wakeups, the kernel
                // (transport, sources, dispatcher, gate), and outbox redrive have all stopped,
                // before closing the mailbox ledger and releasing runtime.lock.
                try {
                  this.pendingWakeupsCheckError = undefined;
                  this.pendingWakeupsOnStop = Boolean(
                    this.mailbox
                      ?.listPendingWakeTargets(Number.MAX_SAFE_INTEGER)
                      .some(target => target.driver !== 'passive'),
                  );
                } catch (error) {
                  this.pendingWakeupsOnStop = false;
                  this.pendingWakeupsCheckError = error;
                } finally {
                  this.mailbox?.close();
                }
              } finally {
                if (this.ownsLock) {
                  this.releaseLock(join(this.stateDir, 'runtime.lock'));
                  if (this.daemonInstanceId) removeDaemonFingerprint(this.stateDir, this.daemonInstanceId);
                  this.ownsLock = false;
                  releaseOwnedDirectory(this.stateDir);
                }
                this.started = false;
                // Only once the control socket is gone may a stopped in-process runtime admit work again.
                this.draining = false;
              }
            }
          }
        }
      }
    }
  }
}
