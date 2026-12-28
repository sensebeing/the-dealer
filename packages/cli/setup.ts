import { DEFAULT_HOST_PLUGIN_REGISTRY } from './registry.ts';
import { existsSync, readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
import { redactProjectManifest, readProjectManifest, validateTopicBindings } from './config.ts';
import type { DealerProjectManifest, LarkNotifyConfig, LinkedProjectConfig, TopicBindingConfig } from './config.ts';
import { CONVERSATION_MODES } from '../mailbox/index.ts';
import { parseOrcaSurface, resolveOrcaManagedAutoCreateWorkspace, resolveOrcaWaveRotateAfterWaves } from '../plugins-orca/index.ts';
import type { OrcaSurface } from '../plugins-orca/index.ts';
import { findExecutable } from '../subprocess/index.ts';
import type { AgentConversationMode } from '../core-types/index.ts';
import type { SupportedAgentHost } from '../plugins-agent-host/index.ts';
import { assertValidCodexOptions, probeAntigravityAppSidecar } from '../plugins-agent-host/index.ts';
import { DEFAULT_TOPIC_BINDING_KEY, normalizeConversationModeInput } from '../core-types/index.ts';
import { probeDealerServiceConfig } from './service.ts';

export { AGENT_HOST_DESCRIPTORS as AGENT_HOST_CATALOG } from '../plugins-agent-host/hosts.ts';
import { AGENT_HOST_DESCRIPTORS as AGENT_HOST_CATALOG } from '../plugins-agent-host/hosts.ts';

function readOptionalJson(path: string): any {
  return existsSync(path) ? JSON.parse(readFileSync(path, 'utf8')) : undefined;
}

/** Read-only inventory: installed does not imply a bridge supports the required argv contract. */
export function probeDealerSetup(options: {
  stateDir?: string;
  cwd?: string;
  geminiDir?: string;
  antigravitySocketPath?: string;
  env?: NodeJS.ProcessEnv;
  pathLookup?: (command: string, env: NodeJS.ProcessEnv) => string | undefined;
  appLookup?: (name: string, env: NodeJS.ProcessEnv) => string | undefined;
} = {}) {
  const env = options.env ?? process.env;
  const cwd = resolve(options.cwd ?? process.cwd());
  const stateDir = resolve(options.stateDir ?? env.DEALER_STATE_DIR ?? join(env.HOME ?? homedir(), '.dealer'));
  const lookup = options.pathLookup ?? ((command, environment) => findExecutable(command, environment, !options.env));
  const lookupApp = options.appLookup ?? ((name, environment) =>
    [join('/Applications', `${name}.app`), join(environment.HOME ?? homedir(), 'Applications', `${name}.app`)].find(existsSync));
  const commands = [...new Set([...AGENT_HOST_CATALOG.map(entry => entry.command), 'lark-cli'])];
  const clis = Object.fromEntries(commands.map(command => [command, lookup(command, env) ?? null]));
  const config = readOptionalJson(join(stateDir, 'config.json'));
  const project = readOptionalJson(join(cwd, '.dealer/project.json'));
  const apps = Object.fromEntries(['Orca', 'Antigravity', 'Claude', 'Codex', 'ChatGPT', 'Grok'].map(name => [
    name,
    lookupApp(name, env) ?? null,
  ]));
  const configuredGeminiDir =
    typeof config?.executorConfig?.['antigravity-app']?.geminiDir === 'string' &&
    config.executorConfig['antigravity-app'].geminiDir.trim()
      ? config.executorConfig['antigravity-app'].geminiDir.trim()
      : undefined;
  const configuredSocketPath =
    typeof config?.executorConfig?.['antigravity-app']?.antigravitySocketPath === 'string' &&
    config.executorConfig['antigravity-app'].antigravitySocketPath.trim()
      ? config.executorConfig['antigravity-app'].antigravitySocketPath.trim()
      : undefined;
  const antigravityApp = probeAntigravityAppSidecar({
    geminiDir: options.geminiDir ?? configuredGeminiDir,
    env,
    workspacePath: cwd,
    socketPath: options.antigravitySocketPath ?? configuredSocketPath,
    appPath: apps.Antigravity,
  });
  const recommendedHost = clis.orca
    ? 'orca'
    : AGENT_HOST_CATALOG.find(host => host.surface === 'cli' && host.host !== 'antigravity' && host.host !== 'antigravity-cli' && clis[host.command])?.host
      ?? (apps.Antigravity
        ? 'antigravity-app'
        : clis.agy
          ? 'antigravity'
          : AGENT_HOST_CATALOG.find(host => host.surface === 'app' && host.app && apps[host.app] && clis[host.command])?.host ?? null);
  return {
    cwd, stateDir, clis, apps, antigravityApp, recommendedHost, agentCatalog: AGENT_HOST_CATALOG,
    service: probeDealerServiceConfig({ stateDir, env }),
    project: project ? redactProjectManifest(project) : project,
    onboarding: project ? {
      networkTopology: project.onboarding?.networkTopology ?? (typeof project.defaultNetworkId === 'string' && project.defaultNetworkId !== 'local' ? 'fixed' : 'selectable'),
      networkId: project.onboarding?.networkId ?? project.defaultNetworkId ?? 'local',
      hasNetworkPassphrase: Boolean(project.onboarding?.passphrase),
      ...(project.onboarding?.bootstrapPeers !== undefined ? { bootstrapPeers: project.onboarding.bootstrapPeers } : {}),
      requireLarkCli: Boolean(project.onboarding?.requireLarkCli),
      notifyLark: Boolean(project.onboarding?.notifyLark),
      defaultTopic: project.onboarding?.defaultTopic ?? DEFAULT_TOPIC_BINDING_KEY,
      defaultConversationMode: project.onboarding?.defaultConversationMode ?? 'fixed',
      ...(project.onboarding?.teamRegistryPath ? { teamRegistryPath: project.onboarding.teamRegistryPath } : {}),
    } : null,
    node: {
      configured: Boolean(config), controlSocketPresent: existsSync(join(stateDir, 'control.sock')),
      member: config?.member, name: config?.name, profile: config?.profile,
      networks: config?.networks?.map((network: { networkId: string }) => network.networkId) ?? [],
      projects: config?.projects ?? {},
      larkNotify: config?.larkNotify ? {
        enabled: Boolean(config.larkNotify.enabled),
        ...(config.larkNotify.command ? { command: config.larkNotify.command } : {}),
      } : null,
    },
  };
}

const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;

export function resolveHostExecutor(host: SupportedAgentHost): string {
  return DEFAULT_HOST_PLUGIN_REGISTRY.hostPreset(host).executor;
}

export function buildOnboardingPrompts(options: {
  networkId: string;
  inviteUri: string;
  member?: string;
  peerMember?: string;
  nodeName?: string;
  seed?: string | readonly string[];
  projectId?: string;
}) {
  const { networkId, inviteUri } = options;
  const member = options.member ?? 'me';
  const peerMember = options.peerMember ?? 'teammate';
  const nodeName = options.nodeName ?? 'other-machine';
  const seeds = Array.isArray(options.seed) ? options.seed.join(',') : options.seed;
  const mount = `dealer network mount ${quote(inviteUri)}${seeds ? ` --seed ${quote(String(seeds))}` : ''} --json`;
  const presetOptions = `--host <chosen-app> --mode <chosen-mode> --notify-lark${options.projectId ? ` --project ${quote(options.projectId)}` : ''}`;
  const common = (identity: string, teammate = false) => [
    'Set up the-dealer on this machine. Never overwrite ~/.dealer/identity.json or copy another machine’s private key. First check command -v dealer and node --version (Node >=22.15 required).',
    'If dealer is absent or not backed by a git checkout (required for dealer self-update and background autoUpdate), clone https://github.com/sensebeing/the-dealer.git into ~/the-dealer, or update an existing clean checkout with git -C ~/the-dealer pull --ff-only after checking for local changes; then symlink ~/the-dealer/bin/dealer.js and ~/the-dealer/bin/dealerd.js into ~/.local/bin/dealer and ~/.local/bin/dealerd (or run cd ~/the-dealer && npm link). Preserve existing installations and configuration.',
    "Install skills with npx skills add sensebeing/the-dealer --global --agent '*'. Preserve existing skill configuration.",
    'For checkout-based skill installation, create ~/.agents/skills/ and ~/.claude/skills/. Symlink ~/the-dealer/skills/the-dealer into both directories, and into ~/.gemini/config/skills/ if that directory exists. Preserve unrelated existing files and resolve conflicting skill links before changing them.',
    'Read the installed the-dealer/references/setup.md, then run dealer setup probe --json before configuring anything.',
    `Network topology is fixed to ${networkId}; do not ask to choose local or another network topology.`,
    'Before applying presets, check command -v lark-cli or ~/.local/bin/lark-cli. If missing, install with npx @larksuite/cli@latest install. Use the discovered executable for all subsequent lark-cli commands. Run LARKSUITE_CLI_NO_UPDATE_NOTIFIER=1 LARKSUITE_CLI_NO_SKILLS_NOTIFIER=1 lark-cli auth status --json --verify. If not_configured, run lark-cli config init --new. If not logged in or expired, run lark-cli auth login --recommend, then re-verify auth status with the same environment flags.',
    ...(teammate ? [`Ask for the teammate’s member handle before continuing; replace ${quote(peerMember)} below with their chosen handle. Ask for their Agent App (${AGENT_HOST_CATALOG.map(entry => entry.host).join(', ')}) and mode (${CONVERSATION_MODES.join(', ')}).`] : []),
    `dealer node up --member ${quote(identity)} --name ${quote(nodeName)} --json`,
    'On macOS, enable automatic launchd keepalive (login auto-start and crash recovery) with dealer service enable --json and verify supervised=true and healthy=true via dealer service status --json (to stop persistently later, use dealer service disable --json; to repair drift or backfill an existing install, use dealer service repair --json).',
    mount,
    ...(options.projectId ? [`Link this local repository using dealer project link . --json; verify its projectId is ${quote(options.projectId)}.`] : []),
    ...(teammate ? [`Generate dealer setup binding-preset ${presetOptions} --json (add --target-bot for grok-bot execution), then apply the reviewed preset with dealer setup apply-preset ${presetOptions} --json using the same options (add --set-default only to change the node default).`] : []),
    `dealer peers list --network ${quote(networkId)} --json`,
    `dealer send --network ${quote(networkId)} --to ${quote(`member:${member}`)} --topic setup.ping --body 'Please reply to verify connectivity' --json`,
    'Verify a reply in both directions; a dispatch receipt alone is not task completion. Built-in profiles default to the open gate; pass --gate approval_required to dealer node up / dealer network mount or run dealer gate mode approval_required when inbound approval is required.',
  ].join('\n');
  return { networkId, inviteUri,
    crossMachinePrompt: common(member),
    teammatePrompt: `${common(peerMember, true)}\nUse a durable inbox for collab.request.v4 with the chosen conversation mode: spawn (new conversation), wave (per-wave session tab in a shared stream), fixed (dedicated conversation), or inbox-only.`,
  };
}

export function buildAgentBindingPreset(options: {
  host: SupportedAgentHost;
  mode?: AgentConversationMode;
  conversationMode?: AgentConversationMode;
  topic?: string;
  projectId?: string;
  workspacePath?: string;
  agent?: 'antigravity' | 'antigravity-cli' | 'claude' | 'claude-code' | 'codex' | 'codex-cli';
  /** Orca UI surface (`terminal` default or native structured `chat`). */
  surface?: OrcaSurface;
  agentProfile?: string;
  targetBot?: string;
  sessionId?: string;
  notifyLark?: boolean;
  /** Session rotation threshold in acknowledged waves. */
  rotateAfterWaves?: number;
  /** Session rotation age threshold in milliseconds for non-Orca agent-host streams. */
  rotateAfterMs?: number;
  /** Bounded concurrent session-tab pool size for fixed Orca wave bindings (1..16). */
  maxConcurrency?: number;
}) {
  const host = options.host === 'claude' ? 'claude-code' : options.host;
  const entry = DEFAULT_HOST_PLUGIN_REGISTRY.hostPreset(host);
  if (!entry) throw new Error(`Unsupported agent host: ${host}`);
  const mode = normalizeConversationModeInput(options) ?? 'fixed';
  if (!(entry.modes as readonly string[]).includes(mode)) throw new Error(`Invalid conversation mode: ${mode}`);
  if (!['spawn', 'wave', 'fixed', 'inbox-only'].includes(mode)) throw new Error(`Invalid conversation mode: ${mode}`);
  if (entry.requiresTargetBot && mode !== 'inbox-only' && !options.targetBot?.trim()) throw new Error('grok-bot requires targetBot');
  if (entry.canonical === 'codex' && mode !== 'inbox-only' && options.agentProfile?.trim()) {
    assertValidCodexOptions({ agentProfile: options.agentProfile });
  }
  const managed = entry.managedWorkspace;
  const targetBot = options.targetBot?.trim() || undefined;
  const orcaBotTarget = managed && Boolean(targetBot);
  if (orcaBotTarget && mode !== 'fixed' && mode !== 'wave' && mode !== 'inbox-only') {
    throw new Error('Orca --target-bot requires fixed or wave mode');
  }
  const rawSurface = parseOrcaSurface(options.surface);
  if (rawSurface !== undefined && (!managed || mode === 'inbox-only')) {
    throw new Error('Orca --surface is only supported for --host orca in fixed, wave, or spawn mode');
  }
  if (orcaBotTarget && mode !== 'inbox-only' && rawSurface === 'terminal') {
    throw new Error('Orca --target-bot requires chat surface');
  }
  const surface = orcaBotTarget && mode !== 'inbox-only' ? 'chat' : rawSurface;
  const topic = options.topic ?? DEFAULT_TOPIC_BINDING_KEY;
  const defaultStreamName = topic === DEFAULT_TOPIC_BINDING_KEY ? 'inbox' : topic;
  const executor = mode === 'inbox-only' ? 'inbox' : resolveHostExecutor(host);
  const autoCreateWorkspace = resolveOrcaManagedAutoCreateWorkspace({
    explicitAutoCreate: undefined,
    managesWorkspace: Boolean(managed && !orcaBotTarget && (mode === 'fixed' || mode === 'wave')),
    hasRepoRoot: true,
    targetBot: orcaBotTarget ? targetBot : undefined,
  });
  const binding: TopicBindingConfig = {
    executor, mode,
    ...(orcaBotTarget && mode !== 'inbox-only'
      ? (options.agent ? { agent: options.agent } : {})
      : { agent: entry.acceptsBindingAgent ? options.agent ?? entry.defaultBindingAgent : entry.defaultBindingAgent }),
    ...(surface !== undefined ? { surface } : {}),
    ...(mode !== 'spawn' ? { mailboxId: `stream:${defaultStreamName}` } : {}),
    ...(options.projectId ? { projectId: options.projectId } : {}),
    ...(options.workspacePath ? { workspacePath: resolve(options.workspacePath) } : {}),
    ...(options.agentProfile ? { agentProfile: options.agentProfile } : {}),
    ...(targetBot ? { targetBot } : {}),
    ...(options.sessionId ? { sessionId: options.sessionId } : {}),
    ...(options.notifyLark !== undefined ? { notifyLark: options.notifyLark } : {}),
    ...(options.maxConcurrency !== undefined ? { maxConcurrency: options.maxConcurrency } : {}),
    ...(managed && (mode === 'fixed' || mode === 'wave')
      ? {
          ...(autoCreateWorkspace !== undefined ? { autoCreateWorkspace } : {}),
          ...(() => {
            const rotateAfterWaves = resolveOrcaWaveRotateAfterWaves({
              mode: orcaBotTarget ? (mode === 'fixed' ? 'fixed' : 'wave') : (options.mode === 'fixed' ? 'fixed' : 'wave'),
              bindingRotateAfterWaves: options.rotateAfterWaves,
              managesWorkspace: true,
              targetBot: orcaBotTarget ? targetBot : undefined,
            });
            return rotateAfterWaves === undefined ? {} : { rotateAfterWaves };
          })(),
        }
      : {}),
    ...(!managed && (mode === 'fixed' || mode === 'wave')
      ? {
          ...(options.rotateAfterWaves !== undefined ? { rotateAfterWaves: options.rotateAfterWaves } : {}),
          ...(options.rotateAfterMs !== undefined ? { rotateAfterMs: options.rotateAfterMs } : {}),
        }
      : {}),
  };
  validateTopicBindings({ [topic]: binding }, [executor]);
  const executorConfig = managed && mode === 'spawn'
    ? { [executor]: { agent: binding.agent, interactive: true, ...(binding.surface ? { surface: binding.surface } : {}), ...(binding.workspacePath ? { cwd: binding.workspacePath } : {}) } }
    : {};
  const summary = host === 'antigravity-app' && mode !== 'inbox-only'
    ? `${host}: ${mode} via ${executor}; apply-preset installs and enables the built-in Antigravity App Sidecar bridge.`
    : `${host}: ${mode} via ${executor}; configure receiver project roots and host CLI before enabling delivery.`;
  return { topic, binding, executorConfig, defaultExecutor: mode === 'inbox-only' ? 'inbox' : entry.defaultExecutor, summary };
}

/** Project defaults and node notification effects shared by preview and application. */
export function resolveAgentBindingPreset(
  options: Parameters<typeof buildAgentBindingPreset>[0],
  context: { projects?: DealerProjectManifest[]; larkNotify?: LarkNotifyConfig; cwd?: string } = {},
) {
  const projects = context.projects ?? [];
  let project = options.projectId ? projects.find(project => project.projectId === options.projectId) : undefined;
  if (!project) {
    const cwd = context.cwd ?? process.cwd();
    const localProject = existsSync(join(cwd, '.dealer/project.json')) ? readProjectManifest(cwd) : undefined;
    if (localProject && (!options.projectId || localProject.projectId === options.projectId)) {
      project = projects.find(project => project.projectId === localProject.projectId) ?? localProject;
    }
  }
  if (!project && !options.projectId && projects.length === 1) project = projects[0];
  const preset = buildAgentBindingPreset({ ...options,
    notifyLark: options.notifyLark ?? (project?.onboarding?.notifyLark === true ? true : undefined),
  });
  return { ...preset,
    ...(preset.binding.notifyLark === true ? { larkNotify: { ...context.larkNotify, enabled: true } } : {}),
  };
}

/** Offline previews read receiver-owned linked manifests without starting a node. */
export function readAgentPresetContext(stateDir: string) {
  const config = readOptionalJson(join(stateDir, 'config.json'));
  return {
    projects: (config?.projects ?? []).map((project: LinkedProjectConfig) => readProjectManifest(project.rootPath)),
    larkNotify: config?.larkNotify as LarkNotifyConfig | undefined,
  };
}
