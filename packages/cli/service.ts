import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { homedir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { writeFileAtomically } from '../fs-atomic/index.ts';
import { findExecutable, runCommand } from '../subprocess/index.ts';
import type { CommandRunner } from '../subprocess/index.ts';
import { liveDaemonFingerprint, liveDaemonOwner, resolveCanonicalCheckoutDir } from './auto-update.ts';

export const DEFAULT_LAUNCHD_LABEL = 'ai.sensebeing.the-dealer';
const LAUNCHD_LABEL_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const LAUNCHD_THROTTLE_INTERVAL_SECONDS = 2;
const LAUNCHD_EXIT_TIMEOUT_SECONDS = 20;
const LAUNCHD_BOOTSTRAP_RETRY_ATTEMPTS = 5;
const LAUNCHD_BOOTSTRAP_RETRY_DELAY_MS = 250;
const LAUNCHD_COMMAND_TIMEOUT_MS = 15_000;

export type DealerServiceBackend = 'launchd' | 'unsupported';

export type DealerServiceIssueCode =
  | 'unsupported_platform'
  | 'plist_missing'
  | 'plist_unreadable'
  | 'plist_drift'
  | 'job_disabled'
  | 'job_not_loaded'
  | 'job_not_running'
  | 'unsupervised_daemon_running'
  | 'pid_mismatch'
  | 'stale_lock_or_socket';

export interface DealerServiceIssue {
  code: DealerServiceIssueCode;
  message: string;
}

export interface DealerServiceGuidance {
  enable: string;
  status: string;
  disable: string;
  repair: string;
}

export interface DealerServiceStatus {
  platform: NodeJS.Platform;
  supported: boolean;
  backend: DealerServiceBackend;
  label: string;
  domainTarget: string | null;
  serviceTarget: string | null;
  plistPath: string | null;
  logPath: string;
  stateDir: string;
  checkoutDir: string;
  dealerdPath: string;
  nodePath: string;
  installed: boolean;
  enabled: boolean;
  loaded: boolean;
  running: boolean;
  supervised: boolean;
  healthy: boolean;
  daemonPid: number | null;
  launchdPid: number | null;
  launchdState: string | null;
  plistDrifted: boolean;
  issues: DealerServiceIssue[];
  guidance: DealerServiceGuidance;
}

export interface DealerServiceProbeSnapshot {
  platform: NodeJS.Platform;
  supported: boolean;
  backend: DealerServiceBackend;
  label: string;
  plistPath: string | null;
  installed: boolean;
  enabledInPlist: boolean;
  plistDrifted: boolean;
  running: boolean;
  supervised: boolean;
  commands: DealerServiceGuidance;
}

export interface DealerServiceOptions {
  stateDir: string;
  homeDir?: string;
  checkoutDir?: string;
  label?: string;
  nodePath?: string;
  advertisedHost?: string;
  platform?: NodeJS.Platform;
  uid?: number;
  env?: NodeJS.ProcessEnv;
  commandRunner?: CommandRunner;
  force?: boolean;
  startupTimeoutMs?: number;
}

export interface DealerServiceLifecycleHooks {
  stopDaemon(
    stateDir: string,
    options?: { force?: boolean; hold?: boolean },
  ): Promise<{ running: boolean; stopped: boolean; pid?: number; respawned?: boolean; deferred?: boolean; supervised?: boolean; held?: boolean }>;
  waitForStopped(stateDir: string, timeoutMs?: number): Promise<boolean>;
  waitForReady(stateDir: string, checkoutDir: string, timeoutMs?: number): Promise<unknown | undefined>;
  cleanupStaleState?(stateDir: string): Promise<void>;
  readLogTail?(logPath: string): string;
}

export interface DealerServiceMutationResult {
  action: 'enable' | 'disable' | 'repair';
  changed: boolean;
  disabled?: boolean;
  stopped?: boolean;
  deferred?: boolean;
  repairedIssues?: DealerServiceIssueCode[];
  status: DealerServiceStatus;
}

export type ManagedServiceStartResult =
  | { managed: false }
  | { managed: true; status: unknown };

export interface ManagedServiceDiscovery {
  managed: boolean;
  label?: string;
  plistPath?: string;
  serviceTarget?: string;
  checkoutDir?: string;
  installed?: boolean;
  loaded?: boolean;
}

interface ParsedLaunchAgentPlist {
  label?: string;
  programArguments: string[];
  workingDirectory?: string;
  runAtLoad?: boolean;
  keepAlive?: boolean;
  throttleInterval?: number;
  exitTimeOut?: number;
  standardOutPath?: string;
  standardErrorPath?: string;
  environmentVariables: Record<string, string>;
}

interface ResolvedServiceTarget {
  platform: NodeJS.Platform;
  supported: boolean;
  backend: DealerServiceBackend;
  homeDir: string;
  stateDir: string;
  checkoutDir: string;
  dealerdPath: string;
  nodePath: string;
  logPath: string;
  label: string;
  uid: number | null;
  domainTarget: string | null;
  serviceTarget: string | null;
  plistPath: string | null;
  env: NodeJS.ProcessEnv;
  advertisedHost?: string;
  disableAutoUpdate?: boolean;
  duplicatePlists: string[];
}

const SERVICE_GUIDANCE: DealerServiceGuidance = {
  enable: 'dealer service enable --json',
  status: 'dealer service status --json',
  disable: 'dealer service disable --json',
  repair: 'dealer service repair --json',
};

function normalizePathForIdentity(targetPath: string): string {
  let current = resolve(targetPath);
  const missingSegments: string[] = [];
  while (!existsSync(current)) {
    const parent = dirname(current);
    if (parent === current) {
      return resolve(targetPath);
    }
    missingSegments.unshift(basename(current));
    current = parent;
  }
  try {
    const realAncestor = realpathSync(current);
    return missingSegments.length > 0 ? join(realAncestor, ...missingSegments) : realAncestor;
  } catch {
    return resolve(targetPath);
  }
}

export function resolveServiceLabel(stateDir: string, homeDir: string, explicitLabel?: string): string {
  if (explicitLabel !== undefined) {
    const trimmed = explicitLabel.trim();
    if (!LAUNCHD_LABEL_PATTERN.test(trimmed)) {
      throw new Error(`Invalid service label ${JSON.stringify(explicitLabel)}; expected letters, digits, '.', '_' or '-'`);
    }
    return trimmed;
  }
  const defaultState = normalizePathForIdentity(join(homeDir, '.dealer'));
  const normalizedState = normalizePathForIdentity(stateDir);
  if (normalizedState === defaultState) {
    return DEFAULT_LAUNCHD_LABEL;
  }
  const suffix = createHash('sha256').update(normalizedState).digest('hex').slice(0, 12);
  return `${DEFAULT_LAUNCHD_LABEL}.${suffix}`;
}

export function resolveStableNodePath(
  execPath: string = process.execPath,
  env: NodeJS.ProcessEnv = process.env,
): string {
  const resolvedExec = resolve(execPath);
  let targetReal: string;
  try {
    targetReal = realpathSync(resolvedExec);
  } catch {
    return resolvedExec;
  }
  const candidates = [
    findExecutable('node', env, false),
    '/opt/homebrew/opt/node@22/bin/node',
    '/opt/homebrew/bin/node',
    '/usr/local/bin/node',
  ].filter((value): value is string => typeof value === 'string' && value.length > 0);
  for (const candidate of candidates) {
    if (!existsSync(candidate)) {
      continue;
    }
    try {
      if (realpathSync(candidate) === targetReal) {
        return candidate;
      }
    } catch {
      // Ignore unreadable candidate path.
    }
  }
  return resolvedExec;
}

export function buildLaunchdPath(
  env: NodeJS.ProcessEnv,
  homeDir: string,
  nodePath: string,
): string {
  const entries = [
    join(homeDir, '.local', 'bin'),
    dirname(nodePath),
    ...(env.PATH ? env.PATH.split(':') : []),
    '/opt/homebrew/bin',
    '/opt/homebrew/sbin',
    '/Applications/Orca.app/Contents/Resources/bin',
    '/usr/local/bin',
    '/usr/bin',
    '/bin',
    '/usr/sbin',
    '/sbin',
  ];
  const deduped: string[] = [];
  const seen = new Set<string>();
  for (const entry of entries) {
    const trimmed = entry.trim();
    if (!trimmed || seen.has(trimmed)) {
      continue;
    }
    seen.add(trimmed);
    deduped.push(trimmed);
  }
  return deduped.join(':');
}

function escapeXml(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;');
}

function unescapeXml(value: string): string {
  return value
    .replaceAll('&apos;', "'")
    .replaceAll('&quot;', '"')
    .replaceAll('&gt;', '>')
    .replaceAll('&lt;', '<')
    .replaceAll('&amp;', '&');
}

export function renderLaunchAgentPlist(spec: {
  label: string;
  nodePath: string;
  dealerdPath: string;
  stateDir: string;
  homeDir: string;
  logPath: string;
  pathEnv: string;
  advertisedHost?: string;
  disableAutoUpdate?: boolean;
}): string {
  const envEntries: Array<[string, string]> = [
    ['DEALER_STATE_DIR', spec.stateDir],
    ['DEALER_SUPERVISED', '1'],
    ['HOME', spec.homeDir],
    ['LARKSUITE_CLI_NO_SKILLS_NOTIFIER', '1'],
    ['LARKSUITE_CLI_NO_UPDATE_NOTIFIER', '1'],
    ['PATH', spec.pathEnv],
  ];
  if (spec.advertisedHost?.trim()) {
    envEntries.push(['DEALER_ADVERTISED_HOST', spec.advertisedHost.trim()]);
  }
  if (spec.disableAutoUpdate) {
    envEntries.push(['DEALER_DISABLE_AUTO_UPDATE', '1']);
  }
  envEntries.sort((a, b) => a[0].localeCompare(b[0]));
  const envXml = envEntries
    .map(([key, value]) => `\t\t<key>${escapeXml(key)}</key>\n\t\t<string>${escapeXml(value)}</string>`)
    .join('\n');
  const programArgs = [
    spec.nodePath,
    '--no-warnings',
    '--experimental-strip-types',
    spec.dealerdPath,
  ]
    .map(arg => `\t\t<string>${escapeXml(arg)}</string>`)
    .join('\n');
  return [
    '<?xml version="1.0" encoding="UTF-8"?>',
    '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">',
    '<plist version="1.0">',
    '<dict>',
    '\t<key>EnvironmentVariables</key>',
    '\t<dict>',
    envXml,
    '\t</dict>',
    '\t<key>ExitTimeOut</key>',
    `\t<integer>${LAUNCHD_EXIT_TIMEOUT_SECONDS}</integer>`,
    '\t<key>KeepAlive</key>',
    '\t<true/>',
    '\t<key>Label</key>',
    `\t<string>${escapeXml(spec.label)}</string>`,
    '\t<key>ProgramArguments</key>',
    '\t<array>',
    programArgs,
    '\t</array>',
    '\t<key>RunAtLoad</key>',
    '\t<true/>',
    '\t<key>StandardErrorPath</key>',
    `\t<string>${escapeXml(spec.logPath)}</string>`,
    '\t<key>StandardOutPath</key>',
    `\t<string>${escapeXml(spec.logPath)}</string>`,
    '\t<key>ThrottleInterval</key>',
    `\t<integer>${LAUNCHD_THROTTLE_INTERVAL_SECONDS}</integer>`,
    '\t<key>WorkingDirectory</key>',
    `\t<string>${escapeXml(spec.homeDir)}</string>`,
    '</dict>',
    '</plist>',
    '',
  ].join('\n');
}

function readPlistStringValue(xml: string, key: string): string | undefined {
  const escaped = key.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const match = new RegExp(`<key>${escaped}<\\/key>\\s*<string>([\\s\\S]*?)<\\/string>`).exec(xml);
  return match ? unescapeXml(match[1]!) : undefined;
}

function readPlistBoolValue(xml: string, key: string): boolean | undefined {
  const escaped = key.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const match = new RegExp(`<key>${escaped}<\\/key>\\s*<(true|false)\\s*\\/>`).exec(xml);
  if (!match) {
    return undefined;
  }
  return match[1] === 'true';
}

function readPlistIntValue(xml: string, key: string): number | undefined {
  const escaped = key.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const match = new RegExp(`<key>${escaped}<\\/key>\\s*<integer>(-?\\d+)<\\/integer>`).exec(xml);
  return match ? Number(match[1]) : undefined;
}

function readPlistStringArray(xml: string, key: string): string[] {
  const escaped = key.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const block = new RegExp(`<key>${escaped}<\\/key>\\s*<array>([\\s\\S]*?)<\\/array>`).exec(xml);
  if (!block) {
    return [];
  }
  const values: string[] = [];
  for (const item of block[1]!.matchAll(/<string>([\s\S]*?)<\/string>/g)) {
    values.push(unescapeXml(item[1]!));
  }
  return values;
}

function readPlistStringDict(xml: string, key: string): Record<string, string> {
  const escaped = key.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const block = new RegExp(`<key>${escaped}<\\/key>\\s*<dict>([\\s\\S]*?)<\\/dict>`).exec(xml);
  if (!block) {
    return {};
  }
  const result: Record<string, string> = {};
  for (const entry of block[1]!.matchAll(/<key>([\s\S]*?)<\/key>\s*<string>([\s\S]*?)<\/string>/g)) {
    result[unescapeXml(entry[1]!)] = unescapeXml(entry[2]!);
  }
  return result;
}

export function parseLaunchAgentPlist(xml: string): ParsedLaunchAgentPlist | undefined {
  if (!/<plist\b[\s\S]*<dict>[\s\S]*<\/dict>[\s\S]*<\/plist>/.test(xml)) {
    return undefined;
  }
  return {
    label: readPlistStringValue(xml, 'Label'),
    programArguments: readPlistStringArray(xml, 'ProgramArguments'),
    workingDirectory: readPlistStringValue(xml, 'WorkingDirectory'),
    runAtLoad: readPlistBoolValue(xml, 'RunAtLoad'),
    keepAlive: readPlistBoolValue(xml, 'KeepAlive'),
    throttleInterval: readPlistIntValue(xml, 'ThrottleInterval'),
    exitTimeOut: readPlistIntValue(xml, 'ExitTimeOut'),
    standardOutPath: readPlistStringValue(xml, 'StandardOutPath'),
    standardErrorPath: readPlistStringValue(xml, 'StandardErrorPath'),
    environmentVariables: readPlistStringDict(xml, 'EnvironmentVariables'),
  };
}

interface DiscoveredInstalledPlist {
  label: string;
  plistPath: string;
  parsed: ParsedLaunchAgentPlist;
  checkoutDir?: string;
}

function checkoutDirFromPlist(parsed: ParsedLaunchAgentPlist): string | undefined {
  const dealerdArg = parsed.programArguments.find(arg => arg.endsWith('/bin/dealerd.js'));
  if (!dealerdArg) {
    return undefined;
  }
  return dirname(dirname(dealerdArg));
}

function discoverInstalledPlistsForStateDir(homeDir: string, stateDir: string): DiscoveredInstalledPlist[] {
  const launchAgentsDir = join(homeDir, 'Library', 'LaunchAgents');
  let entries: string[];
  try {
    entries = readdirSync(launchAgentsDir).filter(name => name.endsWith('.plist')).sort();
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      return [];
    }
    throw new Error(
      `Unable to inspect LaunchAgents directory ${launchAgentsDir}: ${error instanceof Error ? error.message : String(error)}`,
      { cause: error },
    );
  }
  const normalizedTarget = normalizePathForIdentity(stateDir);
  const matches: DiscoveredInstalledPlist[] = [];
  for (const name of entries) {
    const plistPath = join(launchAgentsDir, name);
    let xml: string;
    try {
      xml = readFileSync(plistPath, 'utf8');
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        continue;
      }
      throw new Error(
        `Unable to read LaunchAgent plist ${plistPath}: ${error instanceof Error ? error.message : String(error)}`,
        { cause: error },
      );
    }
    const parsed = parseLaunchAgentPlist(xml);
    if (!parsed) {
      continue;
    }
    const plistStateDir = parsed.environmentVariables.DEALER_STATE_DIR;
    if (!plistStateDir || normalizePathForIdentity(plistStateDir) !== normalizedTarget) {
      continue;
    }
    const isDealerJob =
      parsed.programArguments.some(arg => arg.endsWith('dealerd.js') || arg.endsWith('/dealerd')) ||
      (typeof parsed.label === 'string' && parsed.label.startsWith(DEFAULT_LAUNCHD_LABEL));
    if (!isDealerJob) {
      continue;
    }
    const label = parsed.label?.trim() || name.slice(0, -'.plist'.length);
    if (!LAUNCHD_LABEL_PATTERN.test(label)) {
      continue;
    }
    matches.push({
      label,
      plistPath,
      parsed,
      checkoutDir: checkoutDirFromPlist(parsed),
    });
  }
  return matches;
}

function resolveServiceTarget(options: DealerServiceOptions): ResolvedServiceTarget {
  const env = options.env ?? process.env;
  const platform = options.platform ?? process.platform;
  const supported = platform === 'darwin';
  const backend: DealerServiceBackend = supported ? 'launchd' : 'unsupported';
  const homeDir = resolve(options.homeDir ?? env.HOME ?? homedir());
  const stateDir = resolve(options.stateDir);
  const checkoutDir = resolveCanonicalCheckoutDir({
    checkoutDir: options.checkoutDir,
    homeDir,
  });
  const dealerdPath = join(checkoutDir, 'bin', 'dealerd.js');
  const nodePath = options.nodePath ? resolve(options.nodePath) : resolveStableNodePath(process.execPath, env);
  const logPath = join(stateDir, 'logs', 'dealerd.log');
  let label = resolveServiceLabel(stateDir, homeDir, options.label);
  let plistPath = supported ? join(homeDir, 'Library', 'LaunchAgents', `${label}.plist`) : null;
  let duplicatePlists: string[] = [];
  if (supported && plistPath) {
    const discovered = discoverInstalledPlistsForStateDir(homeDir, stateDir);
    if (options.label === undefined && !existsSync(plistPath) && discovered.length > 0) {
      label = discovered[0]!.label;
      plistPath = discovered[0]!.plistPath;
    }
    duplicatePlists = discovered
      .map(entry => entry.plistPath)
      .filter(candidate => candidate !== plistPath);
  }
  const uid = supported
    ? (options.uid ?? (typeof process.getuid === 'function' ? process.getuid() : null))
    : null;
  const domainTarget = supported && uid !== null ? `gui/${uid}` : null;
  const serviceTarget = domainTarget ? `${domainTarget}/${label}` : null;
  const advertisedHost = options.advertisedHost ?? (env.DEALER_ADVERTISED_HOST?.trim() || undefined);
  const disableAutoUpdate = env.DEALER_DISABLE_AUTO_UPDATE === '1' || env.DEALER_AUTO_UPDATE === '0';
  return {
    platform,
    supported,
    backend,
    homeDir,
    stateDir,
    checkoutDir,
    dealerdPath,
    nodePath,
    logPath,
    label,
    uid,
    domainTarget,
    serviceTarget,
    plistPath,
    env,
    advertisedHost,
    disableAutoUpdate,
    duplicatePlists,
  };
}

function canonicalPlistForTarget(target: ResolvedServiceTarget): string {
  return renderLaunchAgentPlist({
    label: target.label,
    nodePath: target.nodePath,
    dealerdPath: target.dealerdPath,
    stateDir: target.stateDir,
    homeDir: target.homeDir,
    logPath: target.logPath,
    pathEnv: buildLaunchdPath(target.env, target.homeDir, target.nodePath),
    advertisedHost: target.advertisedHost,
    disableAutoUpdate: target.disableAutoUpdate,
  });
}

function inspectPlistOnDisk(target: ResolvedServiceTarget): {
  installed: boolean;
  enabledInPlist: boolean;
  plistDrifted: boolean;
  issues: DealerServiceIssue[];
} {
  if (!target.supported || !target.plistPath) {
    return {
      installed: false,
      enabledInPlist: false,
      plistDrifted: false,
      issues: [{
        code: 'unsupported_platform',
        message: `Automatic OS keepalive is currently built-in for macOS launchd only (current platform: ${target.platform}). Run dealerd in the foreground under systemd or another supervisor with DEALER_SUPERVISED=1.`,
      }],
    };
  }
  if (!existsSync(target.plistPath)) {
    return {
      installed: false,
      enabledInPlist: false,
      plistDrifted: false,
      issues: [{
        code: 'plist_missing',
        message: `LaunchAgent plist is not installed at ${target.plistPath}`,
      }],
    };
  }
  let xml: string;
  try {
    xml = readFileSync(target.plistPath, 'utf8');
  } catch (error) {
    return {
      installed: true,
      enabledInPlist: false,
      plistDrifted: true,
      issues: [{
        code: 'plist_unreadable',
        message: `Unable to read LaunchAgent plist ${target.plistPath}: ${error instanceof Error ? error.message : String(error)}`,
      }],
    };
  }
  const parsed = parseLaunchAgentPlist(xml);
  if (!parsed) {
    return {
      installed: true,
      enabledInPlist: false,
      plistDrifted: true,
      issues: [{
        code: 'plist_unreadable',
        message: `LaunchAgent plist ${target.plistPath} is malformed`,
      }],
    };
  }
  const driftReasons: string[] = [];
  if (parsed.label !== target.label) {
    driftReasons.push(`label is ${JSON.stringify(parsed.label ?? null)} instead of ${JSON.stringify(target.label)}`);
  }
  if (parsed.runAtLoad !== true) {
    driftReasons.push('RunAtLoad is not enabled');
  }
  if (parsed.keepAlive !== true) {
    driftReasons.push('KeepAlive is not enabled');
  }
  const plistStateDir = parsed.environmentVariables.DEALER_STATE_DIR;
  if (!plistStateDir || normalizePathForIdentity(plistStateDir) !== normalizePathForIdentity(target.stateDir)) {
    driftReasons.push(`DEALER_STATE_DIR is ${JSON.stringify(plistStateDir ?? null)} instead of ${JSON.stringify(target.stateDir)}`);
  }
  const [execArg, ...restArgs] = parsed.programArguments;
  const dealerdArg = restArgs.find(arg => arg.endsWith('dealerd.js') || arg.endsWith('/dealerd'));
  if (!execArg || !existsSync(execArg)) {
    driftReasons.push(`node executable ${JSON.stringify(execArg ?? null)} does not exist`);
  }
  if (!dealerdArg || !existsSync(dealerdArg)) {
    driftReasons.push(`dealerd entrypoint ${JSON.stringify(dealerdArg ?? null)} does not exist`);
  }
  const canonicalXml = canonicalPlistForTarget(target);
  const plistDrifted = driftReasons.length > 0 || xml.trim() !== canonicalXml.trim();
  const issues: DealerServiceIssue[] = driftReasons.length > 0
    ? [{ code: 'plist_drift', message: `LaunchAgent plist has configuration drift: ${driftReasons.join('; ')}` }]
    : [];
  if (target.duplicatePlists.length > 0) {
    issues.push({
      code: 'plist_drift',
      message: `Multiple LaunchAgent plists claim DEALER_STATE_DIR ${target.stateDir}: ${[target.plistPath, ...target.duplicatePlists].join(', ')}`,
    });
  }
  return {
    installed: true,
    enabledInPlist: parsed.runAtLoad === true && parsed.keepAlive === true && driftReasons.length === 0,
    plistDrifted,
    issues,
  };
}

/** Fast, synchronous read-only snapshot used by `dealer setup probe`. */
export function probeDealerServiceConfig(options: DealerServiceOptions): DealerServiceProbeSnapshot {
  const target = resolveServiceTarget(options);
  const plist = inspectPlistOnDisk(target);
  const owner = liveDaemonOwner(target.stateDir);
  const fingerprint = liveDaemonFingerprint(target.stateDir);
  return {
    platform: target.platform,
    supported: target.supported,
    backend: target.backend,
    label: target.label,
    plistPath: target.plistPath,
    installed: plist.installed,
    enabledInPlist: plist.enabledInPlist,
    plistDrifted: plist.plistDrifted,
    running: owner !== undefined,
    supervised: fingerprint?.supervised === true,
    commands: { ...SERVICE_GUIDANCE },
  };
}

function parseLaunchctlPrint(stdout: string): { state: string | null; pid: number | null } {
  const stateMatch = /^\s*state\s*=\s*(.+?)\s*$/m.exec(stdout);
  const pidMatch = /^\s*pid\s*=\s*(\d+)\s*$/m.exec(stdout);
  return {
    state: stateMatch ? stateMatch[1]!.trim() : null,
    pid: pidMatch ? Number(pidMatch[1]) : null,
  };
}

function parseLaunchctlDisabled(stdout: string, label: string): boolean {
  const escaped = label.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const match = new RegExp(`"${escaped}"\\s*=>\\s*(disabled|enabled|true|false)\\b`, 'i').exec(stdout);
  if (!match) {
    return false;
  }
  const value = match[1]!.toLowerCase();
  return value === 'disabled' || value === 'true';
}

interface LaunchctlResult {
  stdout: string;
  stderr: string;
  exitCode: number;
}

function isNotLoadedLaunchctlError(result: LaunchctlResult): boolean {
  const combined = `${result.stderr}\n${result.stdout}`;
  return (
    result.exitCode === 3 ||
    result.exitCode === 113 ||
    /could not find service|no such process|boot-out failed:\s*3\b|service not found/i.test(combined)
  );
}

function isAlreadyLoadedLaunchctlError(result: LaunchctlResult): boolean {
  const combined = `${result.stderr}\n${result.stdout}`;
  return result.exitCode === 37 || /service already loaded|bootstrap failed:\s*37\b/i.test(combined);
}

function isTransientBootstrapError(result: LaunchctlResult): boolean {
  const combined = `${result.stderr}\n${result.stdout}`;
  return result.exitCode === 5 || /bootstrap failed:\s*5\b|input\/output error/i.test(combined);
}

function formatCommandFailure(action: string, result: LaunchctlResult): string {
  const detail = (result.stderr || result.stdout || '').trim();
  return `${action} failed (exit ${result.exitCode})${detail ? `: ${detail}` : ''}`;
}

async function execLaunchctl(
  runner: CommandRunner,
  args: string[],
  env: NodeJS.ProcessEnv,
): Promise<LaunchctlResult> {
  try {
    const result = await runner({
      command: 'launchctl',
      args,
      env,
      signal: AbortSignal.timeout(LAUNCHD_COMMAND_TIMEOUT_MS),
    });
    return {
      stdout: result.stdout ?? '',
      stderr: result.stderr ?? '',
      exitCode: result.exitCode ?? 0,
    };
  } catch (error) {
    const exitError = error as { exitCode?: unknown; stdout?: unknown; stderr?: unknown };
    if (typeof exitError?.exitCode === 'number') {
      return {
        stdout: typeof exitError.stdout === 'string' ? exitError.stdout : '',
        stderr: typeof exitError.stderr === 'string' ? exitError.stderr : (error instanceof Error ? error.message : String(error)),
        exitCode: exitError.exitCode,
      };
    }
    throw error;
  }
}

export async function inspectDealerService(options: DealerServiceOptions): Promise<DealerServiceStatus> {
  const target = resolveServiceTarget(options);
  const runner = options.commandRunner ?? runCommand;
  const plist = inspectPlistOnDisk(target);
  const owner = liveDaemonOwner(target.stateDir);
  const fingerprint = liveDaemonFingerprint(target.stateDir);
  const daemonPid = owner?.pid ?? null;
  const running = owner !== undefined;
  const supervised = running && fingerprint?.supervised === true;
  const issues: DealerServiceIssue[] = [...plist.issues];

  if (!target.supported || !target.domainTarget || !target.serviceTarget) {
    return {
      platform: target.platform,
      supported: false,
      backend: target.backend,
      label: target.label,
      domainTarget: null,
      serviceTarget: null,
      plistPath: null,
      logPath: target.logPath,
      stateDir: target.stateDir,
      checkoutDir: target.checkoutDir,
      dealerdPath: target.dealerdPath,
      nodePath: target.nodePath,
      installed: false,
      enabled: false,
      loaded: false,
      running,
      supervised,
      healthy: false,
      daemonPid,
      launchdPid: null,
      launchdState: null,
      plistDrifted: false,
      issues,
      guidance: { ...SERVICE_GUIDANCE },
    };
  }

  let loaded = false;
  let launchdPid: number | null = null;
  let launchdState: string | null = null;
  let disabledOverride = false;

  const [printResult, disabledResult] = await Promise.all([
    execLaunchctl(runner, ['print', target.serviceTarget], target.env),
    execLaunchctl(runner, ['print-disabled', target.domainTarget], target.env),
  ]);

  if (printResult.exitCode === 0) {
    loaded = true;
    const parsedPrint = parseLaunchctlPrint(printResult.stdout);
    launchdPid = parsedPrint.pid;
    launchdState = parsedPrint.state;
  } else if (!isNotLoadedLaunchctlError(printResult)) {
    throw new Error(formatCommandFailure(`launchctl print ${target.serviceTarget}`, printResult));
  }

  if (disabledResult.exitCode === 0) {
    disabledOverride = parseLaunchctlDisabled(disabledResult.stdout, target.label);
  } else if (!isNotLoadedLaunchctlError(disabledResult)) {
    throw new Error(formatCommandFailure(`launchctl print-disabled ${target.domainTarget}`, disabledResult));
  }

  if (disabledOverride) {
    issues.push({
      code: 'job_disabled',
      message: `launchd disabled override is set for ${target.serviceTarget}; run '${SERVICE_GUIDANCE.repair}' or '${SERVICE_GUIDANCE.enable}' to clear it.`,
    });
  }
  if (plist.installed && !loaded) {
    issues.push({
      code: 'job_not_loaded',
      message: `LaunchAgent plist exists at ${target.plistPath} but is not loaded in ${target.domainTarget}.`,
    });
  }
  if (loaded && !running) {
    issues.push({
      code: 'job_not_running',
      message: `LaunchAgent ${target.serviceTarget} is loaded (state=${launchdState ?? 'unknown'}) but no live daemon owns ${target.stateDir}.`,
    });
  }
  if (running && !supervised) {
    issues.push({
      code: 'unsupervised_daemon_running',
      message: `A detached daemon (pid ${daemonPid}) owns ${target.stateDir} with supervised=false; run '${SERVICE_GUIDANCE.enable}' to hand custody over to launchd.`,
    });
  }
  if (loaded && running && launchdPid === null) {
    issues.push({
      code: 'pid_mismatch',
      message: `LaunchAgent ${target.serviceTarget} is not currently running (state=${launchdState ?? 'unknown'}) while ${target.stateDir} is owned by pid ${daemonPid}.`,
    });
  }
  if (launchdPid !== null && daemonPid !== null && launchdPid !== daemonPid) {
    issues.push({
      code: 'pid_mismatch',
      message: `launchd reports pid ${launchdPid} for ${target.serviceTarget} while ${target.stateDir} is owned by pid ${daemonPid}.`,
    });
  }
  if (!running && (existsSync(join(target.stateDir, 'control.sock')) || existsSync(join(target.stateDir, 'runtime.lock')))) {
    issues.push({
      code: 'stale_lock_or_socket',
      message: `Stale control.sock or runtime.lock remains in ${target.stateDir} with no live daemon.`,
    });
  }

  const enabled = plist.installed && plist.enabledInPlist && !disabledOverride;
  const healthy =
    target.supported &&
    plist.installed &&
    enabled &&
    loaded &&
    running &&
    supervised &&
    launchdPid !== null &&
    launchdPid === daemonPid &&
    issues.length === 0;

  return {
    platform: target.platform,
    supported: true,
    backend: 'launchd',
    label: target.label,
    domainTarget: target.domainTarget,
    serviceTarget: target.serviceTarget,
    plistPath: target.plistPath,
    logPath: target.logPath,
    stateDir: target.stateDir,
    checkoutDir: target.checkoutDir,
    dealerdPath: target.dealerdPath,
    nodePath: target.nodePath,
    installed: plist.installed,
    enabled,
    loaded,
    running,
    supervised,
    healthy,
    daemonPid,
    launchdPid,
    launchdState,
    plistDrifted: plist.plistDrifted,
    issues,
    guidance: { ...SERVICE_GUIDANCE },
  };
}

function assertSupportedTarget(target: ResolvedServiceTarget): asserts target is ResolvedServiceTarget & {
  domainTarget: string;
  serviceTarget: string;
  plistPath: string;
} {
  if (!target.supported || !target.domainTarget || !target.serviceTarget || !target.plistPath) {
    throw new Error(
      `Automatic OS keepalive is built-in for macOS launchd only (current platform: ${target.platform}). Supervise 'dealerd' under systemd or another service manager with DEALER_SUPERVISED=1.`,
    );
  }
}

async function bootoutIfLoaded(
  runner: CommandRunner,
  serviceTarget: string,
  env: NodeJS.ProcessEnv,
): Promise<boolean> {
  const result = await execLaunchctl(runner, ['bootout', serviceTarget], env);
  if (result.exitCode === 0) {
    return true;
  }
  if (isNotLoadedLaunchctlError(result)) {
    return false;
  }
  throw new Error(formatCommandFailure(`launchctl bootout ${serviceTarget}`, result));
}

async function bootstrapWithRetry(
  runner: CommandRunner,
  domainTarget: string,
  serviceTarget: string,
  plistPath: string,
  env: NodeJS.ProcessEnv,
): Promise<void> {
  let lastResult: LaunchctlResult | undefined;
  for (let attempt = 1; attempt <= LAUNCHD_BOOTSTRAP_RETRY_ATTEMPTS; attempt += 1) {
    const result = await execLaunchctl(runner, ['bootstrap', domainTarget, plistPath], env);
    if (result.exitCode === 0) {
      return;
    }
    if (isAlreadyLoadedLaunchctlError(result)) {
      await bootoutIfLoaded(runner, serviceTarget, env);
      await new Promise(resolve => setTimeout(resolve, LAUNCHD_BOOTSTRAP_RETRY_DELAY_MS));
      continue;
    }
    lastResult = result;
    if (isTransientBootstrapError(result) && attempt < LAUNCHD_BOOTSTRAP_RETRY_ATTEMPTS) {
      await new Promise(resolve => setTimeout(resolve, LAUNCHD_BOOTSTRAP_RETRY_DELAY_MS));
      continue;
    }
    throw new Error(formatCommandFailure(`launchctl bootstrap ${domainTarget} ${plistPath}`, result));
  }
  throw new Error(formatCommandFailure(`launchctl bootstrap ${domainTarget} ${plistPath}`, lastResult!));
}

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

async function waitForPidExit(pid: number, timeoutMs = 10_000): Promise<boolean> {
  if (pid === process.pid) {
    return true;
  }
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (!isProcessAlive(pid)) {
      return true;
    }
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  return !isProcessAlive(pid);
}

/**
 * Drain the live daemon before unloading or mutating its LaunchAgent. When unloading a loaded
 * KeepAlive job, passes `hold: true` so the drained, fully quiesced incarnation stays alive
 * until `launchctl bootout` unloads the job and delivers SIGTERM—preventing launchd from
 * spawning an unfenced successor between drain and unload. Also fences any replacement that
 * appears after `running: false` and before `bootout`, deferring rather than issuing unfenced
 * SIGTERM without `--force`.
 */
async function drainDaemonBeforeSupervisorUnload(
  stateDir: string,
  hooks: Pick<DealerServiceLifecycleHooks, 'stopDaemon'>,
  holdForUnload: boolean,
): Promise<{ ok: true; heldPid?: number } | { ok: false; deferred: true }> {
  const maxDrainAttempts = 2;
  for (let attempt = 1; attempt <= maxDrainAttempts; attempt += 1) {
    const stopped = await hooks.stopDaemon(stateDir, {
      force: false,
      ...(holdForUnload ? { hold: true } : {}),
    });
    if (stopped.deferred) {
      return { ok: false, deferred: true };
    }
    if (!stopped.running) {
      // Catch a replacement that claimed stateDir after the drain returned running:false.
      if (liveDaemonOwner(stateDir) !== undefined) {
        if (attempt < maxDrainAttempts) {
          continue;
        }
        return { ok: false, deferred: true };
      }
      return {
        ok: true,
        ...(stopped.held && typeof stopped.pid === 'number' ? { heldPid: stopped.pid } : {}),
      };
    }
    if (stopped.respawned && attempt < maxDrainAttempts) {
      continue;
    }
    if (stopped.respawned) {
      return { ok: false, deferred: true };
    }
    throw new Error(`Existing daemon in ${stateDir} did not stop; retry or pass --force`);
  }
  return { ok: false, deferred: true };
}

async function unloadLoadedServiceSafely(
  runner: CommandRunner,
  target: ResolvedServiceTarget & { serviceTarget: string },
  options: DealerServiceOptions,
  hooks: DealerServiceLifecycleHooks,
  alreadyDrained: boolean,
): Promise<{ ok: true; bootedOut: boolean } | { ok: false; deferred: true }> {
  let heldPid: number | undefined;
  if (!options.force) {
    if (alreadyDrained || liveDaemonOwner(target.stateDir) !== undefined) {
      const drain = await drainDaemonBeforeSupervisorUnload(target.stateDir, hooks, true);
      if (!drain.ok) {
        return { ok: false, deferred: true };
      }
      heldPid = drain.heldPid;
    }
    // Final fence immediately before bootout: if a successor appeared after running:false
    // (for example on a non-held exit or during ThrottleInterval), drain it once or defer
    // instead of terminating an unfenced serving daemon with SIGTERM.
    if (liveDaemonOwner(target.stateDir) !== undefined) {
      const secondDrain = await drainDaemonBeforeSupervisorUnload(target.stateDir, hooks, true);
      if (!secondDrain.ok || liveDaemonOwner(target.stateDir) !== undefined) {
        return { ok: false, deferred: true };
      }
      heldPid = secondDrain.heldPid ?? heldPid;
    }
  }
  const bootedOut = await bootoutIfLoaded(runner, target.serviceTarget, target.env);
  if (heldPid !== undefined) {
    await waitForPidExit(heldPid, 10_000);
  }
  if (bootedOut) {
    await hooks.waitForStopped(target.stateDir, 10_000);
  }
  return { ok: true, bootedOut };
}

async function convergeManagedService(
  action: 'enable' | 'repair',
  options: DealerServiceOptions,
  hooks: DealerServiceLifecycleHooks,
): Promise<DealerServiceMutationResult> {
  const target = resolveServiceTarget(options);
  assertSupportedTarget(target);
  if (options.label !== undefined && target.duplicatePlists.length > 0) {
    throw new Error(
      `State directory ${target.stateDir} is already claimed by another LaunchAgent plist (${target.duplicatePlists.join(', ')}); disable it before configuring --label ${target.label}.`,
    );
  }
  if (!existsSync(target.nodePath)) {
    throw new Error(`Cannot configure keepalive service: node executable not found at ${target.nodePath}`);
  }
  if (!existsSync(target.dealerdPath)) {
    throw new Error(`Cannot configure keepalive service: dealerd entrypoint not found at ${target.dealerdPath}`);
  }
  const runner = options.commandRunner ?? runCommand;
  const before = await inspectDealerService(options);

  if (
    action === 'enable' &&
    before.healthy &&
    !before.plistDrifted &&
    !options.force
  ) {
    return { action, changed: false, status: before };
  }

  if (before.loaded) {
    const unloaded = await unloadLoadedServiceSafely(runner, target, options, hooks, before.running);
    if (!unloaded.ok) {
      return {
        action,
        changed: false,
        deferred: true,
        status: await inspectDealerService(options),
      };
    }
  } else if (before.running && !options.force) {
    const drain = await drainDaemonBeforeSupervisorUnload(target.stateDir, hooks, false);
    if (!drain.ok) {
      return {
        action,
        changed: false,
        deferred: true,
        status: await inspectDealerService(options),
      };
    }
  }

  if (liveDaemonOwner(target.stateDir)) {
    const stopped = await hooks.stopDaemon(target.stateDir, { force: options.force });
    if (stopped.deferred && !options.force) {
      return {
        action,
        changed: false,
        deferred: true,
        status: await inspectDealerService(options),
      };
    }
    if (!stopped.stopped && stopped.running) {
      throw new Error(`Existing daemon in ${target.stateDir} is still running; retry or pass --force`);
    }
  }

  mkdirSync(target.stateDir, { recursive: true, mode: 0o700 });
  mkdirSync(dirname(target.logPath), { recursive: true, mode: 0o700 });
  mkdirSync(dirname(target.plistPath), { recursive: true });
  await hooks.cleanupStaleState?.(target.stateDir);

  writeFileAtomically(target.plistPath, canonicalPlistForTarget(target), 0o644);

  const enableResult = await execLaunchctl(runner, ['enable', target.serviceTarget], target.env);
  if (enableResult.exitCode !== 0 && !isNotLoadedLaunchctlError(enableResult)) {
    throw new Error(formatCommandFailure(`launchctl enable ${target.serviceTarget}`, enableResult));
  }

  await bootstrapWithRetry(runner, target.domainTarget, target.serviceTarget, target.plistPath, target.env);

  const kickstartResult = await execLaunchctl(runner, ['kickstart', target.serviceTarget], target.env);
  if (kickstartResult.exitCode !== 0) {
    throw new Error(formatCommandFailure(`launchctl kickstart ${target.serviceTarget}`, kickstartResult));
  }

  const ready = await hooks.waitForReady(target.stateDir, target.checkoutDir, options.startupTimeoutMs);
  const after = await inspectDealerService(options);
  if (!ready || !after.running || !after.supervised) {
    const logTail = hooks.readLogTail?.(target.logPath) ?? '';
    throw new Error(
      `LaunchAgent ${target.serviceTarget} did not become ready as a supervised daemon${logTail ? `: ${logTail}` : ''}`,
    );
  }

  return {
    action,
    changed: true,
    ...(action === 'repair' ? { repairedIssues: before.issues.map(issue => issue.code) } : {}),
    status: after,
  };
}

export async function enableDealerService(
  options: DealerServiceOptions,
  hooks: DealerServiceLifecycleHooks,
): Promise<DealerServiceMutationResult> {
  return convergeManagedService('enable', options, hooks);
}

export async function repairDealerService(
  options: DealerServiceOptions,
  hooks: DealerServiceLifecycleHooks,
): Promise<DealerServiceMutationResult> {
  return convergeManagedService('repair', options, hooks);
}

export async function disableDealerService(
  options: DealerServiceOptions,
  hooks: DealerServiceLifecycleHooks,
): Promise<DealerServiceMutationResult> {
  const target = resolveServiceTarget(options);
  assertSupportedTarget(target);
  const runner = options.commandRunner ?? runCommand;
  const before = await inspectDealerService(options);

  // Drain & hold any loaded supervised daemon BEFORE booting out (so KeepAlive cannot
  // respawn an unfenced successor before bootout), then disable and remove the plist.
  let bootedOut = false;
  if (before.loaded) {
    const unloaded = await unloadLoadedServiceSafely(runner, target, options, hooks, before.running);
    if (!unloaded.ok) {
      return {
        action: 'disable',
        changed: false,
        disabled: false,
        stopped: false,
        deferred: true,
        status: await inspectDealerService(options),
      };
    }
    bootedOut = unloaded.bootedOut;
  } else if (before.running && !options.force) {
    const drain = await drainDaemonBeforeSupervisorUnload(target.stateDir, hooks, false);
    if (!drain.ok) {
      return {
        action: 'disable',
        changed: false,
        disabled: false,
        stopped: false,
        deferred: true,
        status: await inspectDealerService(options),
      };
    }
  }

  const disableResult = await execLaunchctl(runner, ['disable', target.serviceTarget], target.env);
  if (disableResult.exitCode !== 0 && !isNotLoadedLaunchctlError(disableResult)) {
    throw new Error(formatCommandFailure(`launchctl disable ${target.serviceTarget}`, disableResult));
  }

  const hadPlist = existsSync(target.plistPath);
  if (hadPlist) {
    rmSync(target.plistPath, { force: true });
  }

  let deferred = false;
  if (liveDaemonOwner(target.stateDir) || existsSync(join(target.stateDir, 'control.sock'))) {
    const stopped = await hooks.stopDaemon(target.stateDir, { force: options.force });
    if (stopped.deferred && !options.force) {
      deferred = true;
    }
  }

  if (!deferred) {
    await hooks.cleanupStaleState?.(target.stateDir);
  }

  const after = await inspectDealerService(options);
  const changed = hadPlist || bootedOut || before.loaded || before.running || before.installed;
  return {
    action: 'disable',
    changed,
    disabled: true,
    stopped: !after.running,
    ...(deferred ? { deferred: true } : {}),
    status: after,
  };
}

/**
 * Authoritative supervisor custody lookup for a state directory. Distinguishes confirmed
 * unmanaged state (`managed: false`), managed custody (`managed: true`), and launchd errors
 * (which always throw instead of silently falling back to detached launches).
 */
export async function findManagedServiceForStateDir(
  options: DealerServiceOptions,
): Promise<ManagedServiceDiscovery> {
  const target = resolveServiceTarget(options);
  if (!target.supported || !target.plistPath || !target.serviceTarget) {
    return { managed: false };
  }
  const discovered = discoverInstalledPlistsForStateDir(target.homeDir, target.stateDir);
  if (discovered.length > 1) {
    throw new Error(
      `Multiple LaunchAgent plists claim DEALER_STATE_DIR ${target.stateDir}: ${discovered.map(entry => `${entry.label} (${entry.plistPath})`).join(', ')}.`,
    );
  }
  const existing = discovered[0];
  if (options.label !== undefined && existing && existing.label !== target.label) {
    throw new Error(
      `State directory ${target.stateDir} is already managed by LaunchAgent ${existing.label} (${existing.plistPath}), which conflicts with --label ${target.label}.`,
    );
  }
  const runner = options.commandRunner ?? runCommand;
  const defaultLabel = resolveServiceLabel(target.stateDir, target.homeDir);
  if (options.label !== undefined && !existing && target.label !== defaultLabel) {
    const defaultTarget = `${target.domainTarget}/${defaultLabel}`;
    const defaultPrint = await execLaunchctl(runner, ['print', defaultTarget], target.env);
    if (defaultPrint.exitCode === 0) {
      throw new Error(
        `State directory ${target.stateDir} is already managed by loaded LaunchAgent ${defaultLabel}, which conflicts with --label ${target.label}.`,
      );
    }
    if (!isNotLoadedLaunchctlError(defaultPrint)) {
      throw new Error(formatCommandFailure(`launchctl print ${defaultTarget}`, defaultPrint));
    }
  }
  const effectiveLabel = existing?.label ?? target.label;
  const effectivePlistPath = existing?.plistPath ?? target.plistPath;
  const effectiveServiceTarget = `${target.domainTarget}/${effectiveLabel}`;
  const installed = existing !== undefined || existsSync(effectivePlistPath);
  const printResult = await execLaunchctl(runner, ['print', effectiveServiceTarget], target.env);
  let loaded = false;
  if (printResult.exitCode === 0) {
    loaded = true;
  } else if (!isNotLoadedLaunchctlError(printResult)) {
    throw new Error(formatCommandFailure(`launchctl print ${effectiveServiceTarget}`, printResult));
  }
  if (!installed && !loaded) {
    return { managed: false };
  }
  let checkoutDir = existing?.checkoutDir;
  if (checkoutDir === undefined && installed) {
    const parsed = parseLaunchAgentPlist(readFileSync(effectivePlistPath, 'utf8'));
    checkoutDir = parsed ? checkoutDirFromPlist(parsed) : undefined;
  }
  return {
    managed: true,
    label: effectiveLabel,
    plistPath: effectivePlistPath,
    serviceTarget: effectiveServiceTarget,
    checkoutDir,
    installed,
    loaded,
  };
}

/**
 * Consult OS supervisor custody before any detached daemon spawn. Returns `{ managed: false }`
 * ONLY when absence of a LaunchAgent for `stateDir` has been positively verified. Never falls
 * back silently on launchctl errors, unloaded plists, incompatible flags/checkouts, or failed
 * supervised startup readiness.
 */
export async function startManagedServiceIfPresent(
  options: DealerServiceOptions,
  hooks: Pick<DealerServiceLifecycleHooks, 'waitForReady' | 'readLogTail'>,
  constraints: { hasStartupConfigFlags?: boolean; requestedCheckoutDir?: string } = {},
): Promise<ManagedServiceStartResult> {
  const target = resolveServiceTarget(options);
  const discovered = await findManagedServiceForStateDir(options);
  if (!discovered.managed || !discovered.serviceTarget || !discovered.label) {
    return { managed: false };
  }
  if (constraints.hasStartupConfigFlags) {
    throw new Error(
      `State directory ${target.stateDir} is managed by LaunchAgent ${discovered.label}; disable keepalive with '${SERVICE_GUIDANCE.disable}' before changing startup flags via 'node up', or update config.json and run 'dealer node restart --json'.`,
    );
  }
  if (
    constraints.requestedCheckoutDir !== undefined &&
    discovered.checkoutDir !== undefined &&
    normalizePathForIdentity(constraints.requestedCheckoutDir) !== normalizePathForIdentity(discovered.checkoutDir)
  ) {
    throw new Error(
      `State directory ${target.stateDir} is managed by LaunchAgent ${discovered.label} for checkout ${discovered.checkoutDir}, which conflicts with requested checkout ${constraints.requestedCheckoutDir}; run '${SERVICE_GUIDANCE.repair}' with --checkout-dir or '${SERVICE_GUIDANCE.disable}' first.`,
    );
  }
  if (!discovered.loaded) {
    throw new Error(
      `LaunchAgent ${discovered.label} is installed for ${target.stateDir} at ${discovered.plistPath} but is not loaded in launchd; run '${SERVICE_GUIDANCE.repair}' to reload it or '${SERVICE_GUIDANCE.disable}' before starting detached.`,
    );
  }
  const runner = options.commandRunner ?? runCommand;
  const kickstartResult = await execLaunchctl(runner, ['kickstart', discovered.serviceTarget], target.env);
  if (kickstartResult.exitCode !== 0) {
    throw new Error(formatCommandFailure(`launchctl kickstart ${discovered.serviceTarget}`, kickstartResult));
  }
  const ready = await hooks.waitForReady(
    target.stateDir,
    discovered.checkoutDir ?? target.checkoutDir,
    options.startupTimeoutMs,
  );
  if (!ready) {
    const logTail = hooks.readLogTail?.(target.logPath) ?? '';
    throw new Error(
      `LaunchAgent ${discovered.serviceTarget} did not become ready as a supervised daemon${logTail ? `: ${logTail}` : ''}`,
    );
  }
  return { managed: true, status: ready };
}
