import { existsSync, readFileSync } from 'node:fs';
import {
  AmbiguousDefaultMemberNodeError,
  generateNodeKeyPair,
  signNodeCard,
  verifyNodeCard,
} from '../core-types/index.ts';
import { writeFileAtomically } from '../fs-atomic/index.ts';
import type {
  AdmissionMode,
  DefaultMemberNodeEntry,
  Disposable,
  InboundFrameEvent,
  MessageEnvelope,
  NetworkDefaultForMemberStatus,
  NetworkMountConfig,
  NodeCard,
  NodeService,
  TransportService,
} from '../core-types/index.ts';
import type { Context, Plugin } from '../kernel/index.ts';

export interface NodePluginConfig {
  keyPair?: ReturnType<typeof generateNodeKeyPair>;
  member: string;
  nodeName: string;
  capabilities?: NodeCard['capabilities'];
  runtimeState?: NodeCard['runtimeState'];
  admissionMode?: AdmissionMode;
  networks?: readonly NetworkMountConfig[];
  exchangeIntervalMs?: number;
  /** Presence gossip budget per peer; ephemeral beacons never inherit the RPC socket timeout. */
  exchangeTimeoutMs?: number;
  /** Durable verified peer cards so member selectors resolve before the peer reconnects. */
  peersPath?: string;
}

const PEER_DIRECTORY_SCHEMA = 'the-dealer-peer-directory/v1';
const MAX_GOSSIPED_PEER_CARDS = 128;

type PeerCandidates = { newest: NodeCard; reachable?: NodeCard };
type PeerRecord =
  | { readonly state: 'active'; readonly card: NodeCard }
  | { readonly state: 'pruned'; readonly revision: number; readonly signature: string };
type PrunedPeerWitness = {
  readonly networkId: string;
  readonly nodeId: string;
  readonly revision: number;
  readonly signature: string;
};

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && Object.getPrototypeOf(value) === Object.prototype;
}

function peerIdentityKey(identity: NodeCard['identity']): string {
  return JSON.stringify([identity.member, identity.nodeName]);
}

function isNewerPeerCard(a: NodeCard, b: NodeCard): boolean {
  const aTime = Date.parse(a.updatedAt) || 0;
  const bTime = Date.parse(b.updatedAt) || 0;
  if (aTime !== bTime) return aTime > bTime;
  if (a.revision !== b.revision) return a.revision > b.revision;
  return a.nodeId > b.nodeId;
}

function parseScopedSelector(
  selector: string,
  defaultNetworkId?: string,
): { networkId?: string; selector: string } {
  const slash = selector.indexOf('/');
  if (slash >= 0) {
    return {
      networkId: selector.slice(0, slash),
      selector: selector.slice(slash + 1),
    };
  }
  return { networkId: defaultNetworkId, selector };
}

interface MemberDefaultClassification {
  readonly remote: readonly NodeCard[];
  readonly selfCard: NodeCard | undefined;
  readonly defaults: readonly NodeCard[];
  readonly conflict: boolean;
}

/**
 * Single authoritative member default-node classification within one network.
 * Enforces exact member matching before collecting and sorting `defaultForMember` claims.
 */
function classifyMemberDefaultsForNetwork(
  member: string,
  remote: readonly NodeCard[],
  selfCard: NodeCard | undefined,
): MemberDefaultClassification {
  const matchingSelf = selfCard?.identity.member === member ? selfCard : undefined;
  const matchingRemote = remote.filter(card => card.identity.member === member);
  const candidates = matchingSelf ? [matchingSelf, ...matchingRemote] : matchingRemote;
  const defaults = candidates
    .filter(card => card.defaultForMember === true)
    .sort((a, b) => a.identity.nodeName.localeCompare(b.identity.nodeName) || a.nodeId.localeCompare(b.nodeId));
  return {
    remote: matchingRemote,
    selfCard: matchingSelf,
    defaults,
    conflict: defaults.length > 1,
  };
}

/**
 * Single authoritative member default-node selector within one network:
 * - >1 nodes claiming `defaultForMember` throws `AmbiguousDefaultMemberNodeError`
 * - 1 node claiming `defaultForMember` returns it unconditionally (no reachability filter)
 * - 0 defaults keeps legacy local-first then reachability-preferred remote resolution
 */
function selectMemberCardsForNetwork(
  member: string,
  networkId: string,
  remote: readonly NodeCard[],
  selfCard: NodeCard | undefined,
  isPeerReachable?: (networkId: string, nodeId: string) => boolean,
): NodeCard[] {
  const { remote: matchingRemote, selfCard: matchingSelf, defaults, conflict } =
    classifyMemberDefaultsForNetwork(member, remote, selfCard);
  if (conflict) {
    throw new AmbiguousDefaultMemberNodeError(
      member,
      networkId,
      defaults.map(card => ({
        nodeId: card.nodeId,
        member: card.identity.member,
        nodeName: card.identity.nodeName,
      })),
    );
  }
  if (defaults.length === 1) {
    return [defaults[0]];
  }
  if (matchingSelf) {
    return [matchingSelf];
  }
  if (matchingRemote.length > 1 && typeof isPeerReachable === 'function') {
    const reachable = matchingRemote.filter(card => isPeerReachable(card.networkId, card.nodeId) === true);
    if (reachable.length > 0) {
      return reachable;
    }
  }
  return [...matchingRemote];
}

interface ObservableTransport extends TransportService {
  identityKeyPair?: ReturnType<typeof generateNodeKeyPair>;
  getNetworkConfig?(networkId: string): NetworkMountConfig | undefined;
  onNetworksChanged?(handler: () => void | Promise<void>): Disposable;
}

/** The directory owns signed presence; transport owns endpoints and network secrets. */
export class PeerDirectoryService implements NodeService {
  readonly privateKeyPem: string;
  private transport: ObservableTransport;
  private ctx: Context;
  private config: NodePluginConfig;
  private keyPair: ReturnType<typeof generateNodeKeyPair>;
  private self = new Map<string, NodeCard>();
  private peers = new Map<string, Map<string, PeerRecord>>();
  private revisions = new Map<string, number>();
  private modes = new Map<string, AdmissionMode>();
  private defaultForMember = new Map<string, boolean>();
  private timer: ReturnType<typeof setInterval>;
  private listeners: Disposable[] = [];
  private pending: Promise<void> = Promise.resolve();
  private disposed = false;
  private exchanging = false;
  private readonly peersPath?: string;
  /** Networks with a newly accepted direct peer; the next beacon carries known cards once. */
  private readonly gossipRequested = new Set<string>();

  constructor(ctx: Context, config: NodePluginConfig) {
    this.ctx = ctx;
    this.config = structuredClone(config);
    this.transport = ctx.services.transport;
    this.keyPair = config.keyPair ?? this.transport.identityKeyPair ?? generateNodeKeyPair();
    this.privateKeyPem = this.keyPair.privateKeyPem;
    if (this.keyPair.nodeId !== this.transport.localNodeId) {
      throw new Error('Node keyPair must match transport localNodeId');
    }
    this.peersPath = config.peersPath;
    this.loadPersistedPeers();
    const observe = this.transport.onNetworksChanged?.(() => this.publish());
    if (observe) {
      this.listeners.push(observe);
    }
    // Revision checks prevent duplicate delivery from rewriting the store.
    this.listeners.push(ctx.on('transport/inbound', event => this.accept(event)));
    const inbound = this.transport.onInboundFrame?.(event => this.accept(event));
    if (inbound) {
      this.listeners.push(inbound);
    }
    this.timer = setInterval(() => {
      if (this.exchanging) {
        return;
      }
      this.exchanging = true;
      void this.publish(false)
        .catch(() => {})
        .finally(() => {
          this.exchanging = false;
        });
    }, config.exchangeIntervalMs ?? 250);
    this.timer.unref();
    void this.publish().catch(() => {});
  }

  /** Load signed cards persisted by a previous incarnation; each card is verified again. */
  private loadPersistedPeers(): void {
    if (!this.peersPath || !existsSync(this.peersPath)) {
      return;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(readFileSync(this.peersPath, 'utf8'));
    } catch {
      throw new Error('Invalid peer directory store');
    }
    if (
      !isPlainObject(parsed) ||
      parsed.schema !== PEER_DIRECTORY_SCHEMA ||
      !Array.isArray(parsed.cards)
    ) {
      throw new Error('Invalid peer directory store');
    }
    const { cards, selfRevisions, prunedPeers } = parsed;
    if (selfRevisions !== undefined) {
      if (!isPlainObject(selfRevisions)) {
        throw new Error('Invalid peer directory store');
      }
      for (const [networkId, revision] of Object.entries(selfRevisions)) {
        if (
          !networkId ||
          typeof revision !== 'number' ||
          !Number.isSafeInteger(revision) ||
          revision < 0
        ) {
          throw new Error('Invalid peer directory store');
        }
        this.revisions.set(networkId, revision);
      }
    }
    let prunedInputCount = 0;
    if (prunedPeers !== undefined) {
      if (!Array.isArray(prunedPeers)) {
        throw new Error('Invalid peer directory store');
      }
      prunedInputCount = prunedPeers.length;
      for (const entry of prunedPeers) {
        if (
          !isPlainObject(entry) ||
          typeof entry.networkId !== 'string' ||
          !entry.networkId ||
          typeof entry.nodeId !== 'string' ||
          !entry.nodeId ||
          typeof entry.revision !== 'number' ||
          !Number.isSafeInteger(entry.revision) ||
          entry.revision < 1 ||
          typeof entry.signature !== 'string' ||
          !entry.signature
        ) {
          throw new Error('Invalid peer directory store');
        }
        if (entry.nodeId === this.keyPair.nodeId) {
          continue;
        }
        const directory = this.peers.get(entry.networkId) ?? new Map<string, PeerRecord>();
        const existing = directory.get(entry.nodeId);
        const existingRev = existing
          ? existing.state === 'active'
            ? existing.card.revision
            : existing.revision
          : 0;
        if (!existing || entry.revision > existingRev) {
          directory.set(entry.nodeId, {
            state: 'pruned',
            revision: entry.revision,
            signature: entry.signature,
          });
          this.peers.set(entry.networkId, directory);
        }
      }
    }
    for (const card of cards) {
      // Persisted cards carry durable identity, not live reachability: the peer may be
      // offline, and its last endpoint is owned by transport discovery, not this store.
      this.acceptCard(card, undefined, false, false);
    }
    let retainedActive = 0;
    let retainedPruned = 0;
    for (const directory of this.peers.values()) {
      for (const record of directory.values()) {
        if (record.state === 'active') retainedActive += 1;
        else retainedPruned += 1;
      }
    }
    if (retainedActive < cards.length || retainedPruned < prunedInputCount) {
      this.persistPeers();
    }
  }

  /** Persist each remote key's latest verified card, pruned replay witnesses, and last self revisions. */
  private persistPeers(): void {
    if (!this.peersPath) {
      return;
    }
    const cards: NodeCard[] = [];
    const prunedPeers: PrunedPeerWitness[] = [];
    for (const [networkId, directory] of this.peers) {
      for (const [nodeId, record] of directory) {
        if (nodeId === this.keyPair.nodeId) {
          continue;
        }
        if (record.state === 'active') {
          cards.push(record.card);
        } else {
          prunedPeers.push({
            networkId,
            nodeId,
            revision: record.revision,
            signature: record.signature,
          });
        }
      }
    }
    cards.sort((a, b) => a.networkId.localeCompare(b.networkId) || a.nodeId.localeCompare(b.nodeId));
    prunedPeers.sort((a, b) => a.networkId.localeCompare(b.networkId) || a.nodeId.localeCompare(b.nodeId));
    writeFileAtomically(
      this.peersPath,
      JSON.stringify({
        schema: PEER_DIRECTORY_SCHEMA,
        selfRevisions: Object.fromEntries(this.revisions),
        cards,
        ...(prunedPeers.length > 0 ? { prunedPeers } : {}),
      }),
    );
  }

  /** Project one active card per identity without changing the durable directory. */
  private activeNetworkCards(networkId: string, directory: Map<string, PeerRecord>): NodeCard[] {
    const groups = new Map<string, PeerCandidates>();
    for (const record of directory.values()) {
      if (record.state !== 'active') {
        continue;
      }
      const { card } = record;
      if (this.claimsLocalIdentity(card)) {
        continue;
      }
      const key = peerIdentityKey(card.identity);
      const group: PeerCandidates = groups.get(key) ?? { newest: card };
      if (isNewerPeerCard(card, group.newest)) {
        group.newest = card;
      }
      if (this.transport.isPeerReachable?.(networkId, card.nodeId) === true) {
        if (!group.reachable || isNewerPeerCard(card, group.reachable)) {
          group.reachable = card;
        }
      }
      groups.set(key, group);
    }
    return Array.from(groups.values(), ({ newest, reachable }) => reachable ?? newest);
  }

  private claimsLocalIdentity(card: NodeCard): boolean {
    return card.identity.member === this.config.member && card.identity.nodeName === this.config.nodeName;
  }

  /**
   * Record the newest verified revision for the signing key.
   * Only a card carried directly by its signing node may contribute an endpoint:
   * persisted and gossiped third-party cards prove identity, never live reachability.
   */
  private acceptCard(
    value: unknown,
    expectedNetworkId: string | undefined,
    registerEndpoint: boolean,
    emit: boolean,
  ): boolean {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
      return false;
    }
    const card = value as NodeCard;
    if (
      typeof card.nodeId !== 'string' ||
      typeof card.networkId !== 'string' ||
      !card.networkId ||
      (expectedNetworkId !== undefined && card.networkId !== expectedNetworkId) ||
      (card.defaultForMember !== undefined && typeof card.defaultForMember !== 'boolean')
    ) {
      return false;
    }
    if (!Number.isSafeInteger(card.revision) || card.revision < 1 || !verifyNodeCard(card)) {
      return false;
    }
    if (card.nodeId === this.keyPair.nodeId) {
      // A verified card carrying our own identity is our previously published state. Advance
      // the local revision past it so a restarted daemon's cards are accepted immediately.
      if (card.revision <= (this.revisions.get(card.networkId) ?? 0)) {
        return false;
      }
      this.revisions.set(card.networkId, card.revision);
      return true;
    }
    if (
      !card.identity ||
      typeof card.identity.member !== 'string' ||
      typeof card.identity.nodeName !== 'string' ||
      typeof card.updatedAt !== 'string' ||
      !Array.isArray(card.capabilities?.skills) ||
      !card.runtimeState
    ) {
      return false;
    }
    if (!['open', 'approval_required', 'dnd', 'closed'].includes(card.admissionMode)) {
      return false;
    }
    const directory = this.peers.get(card.networkId) ?? new Map<string, PeerRecord>();
    const existing = directory.get(card.nodeId);
    const floorRevision = existing
      ? existing.state === 'active'
        ? existing.card.revision
        : existing.revision
      : undefined;
    const floorSignature = existing
      ? existing.state === 'active'
        ? existing.card.signature
        : existing.signature
      : undefined;
    const unchanged = existing?.state === 'active' && existing.card.revision === card.revision;
    if (
      floorRevision !== undefined &&
      (floorRevision > card.revision ||
        (floorRevision === card.revision &&
          (existing!.state === 'pruned' || floorSignature !== card.signature)))
    ) {
      return false;
    }
    if (!unchanged) {
      directory.set(card.nodeId, { state: 'active', card: structuredClone(card) });
      this.peers.set(card.networkId, directory);
    }
    if (this.claimsLocalIdentity(card)) {
      // Keep the signed revision as the floor for this key, while excluding it from routing.
      return !unchanged;
    }
    if (!unchanged && emit && registerEndpoint) {
      // Share known cards once when a peer announces a new revision directly.
      this.gossipRequested.add(card.networkId);
    }
    if (registerEndpoint && card.endpointAddr) {
      try {
        this.transport.registerPeerEndpoint?.(card.networkId, card.nodeId, card.endpointAddr);
      } catch {
        // Endpoint registration is transport-owned reachability; a failed registration
        // never discards verified member identity.
      }
    }
    if (emit && !unchanged) {
      // `direct` distinguishes live reachability from identity-only gossip so retry
      // schedulers never treat a third-party card as proof the member reconnected.
      this.ctx.emit('node/peer-updated', structuredClone(card), {
        direct: registerEndpoint,
      });
    }
    return !unchanged;
  }

  private accept(event: InboundFrameEvent): void {
    const message = event.payload as
      | { type?: string; card?: NodeCard; knownCards?: unknown }
      | null;
    if (message?.type !== 'peer.card') {
      return;
    }
    if (!this.transport.listMountedNetworks().includes(event.networkId)) {
      return;
    }
    let changed = false;
    if (message.card) {
      const directSender = event.senderNodeId === message.card.nodeId;
      changed = this.acceptCard(message.card, event.networkId, directSender, true);
    }
    // Seed card gossip: a relay seed (or any member) shares the verified cards it knows,
    // so a restarted peer learns its team before the members themselves reconnect. Those
    // third-party entries never contribute endpoints: a gossiped NAT address is not proof
    // that the member is reachable from here.
    if (Array.isArray(message.knownCards)) {
      for (const knownCard of message.knownCards.slice(0, MAX_GOSSIPED_PEER_CARDS)) {
        changed = this.acceptCard(knownCard, event.networkId, false, true) || changed;
      }
    }
    if (changed) {
      this.persistPeers();
    }
  }

  private signSelfCard(networkId: string, revision: number, updatedAt = new Date().toISOString()): NodeCard {
    const mount =
      this.transport.getNetworkConfig?.(networkId) ??
      this.config.networks?.find(n => n.networkId === networkId);
    const isDefaultForMember =
      this.defaultForMember.get(networkId) ?? (mount?.defaultForMember === true);
    const capabilities = this.config.capabilities ?? { summary: '', skills: [] };
    return signNodeCard(
      {
        nodeId: this.keyPair.nodeId,
        networkId,
        revision,
        identity: { member: this.config.member, nodeName: this.config.nodeName },
        admissionMode:
          this.modes.get(networkId) ??
          mount?.admissionMode ??
          this.config.admissionMode ??
          'open',
        ...(isDefaultForMember ? { defaultForMember: true } : {}),
        capabilities: {
          ...capabilities,
          skills: capabilities.skills.filter(
            s => !mount?.exposedSkills || mount.exposedSkills.includes(s.id),
          ),
        },
        runtimeState: this.config.runtimeState ?? {
          load: 'idle',
          activeTasks: 0,
          availableAgents: [],
        },
        endpointAddr: this.transport.endpointAddr,
        updatedAt,
      },
      this.keyPair.privateKeyPem,
    );
  }

  private refreshSelfCards(refresh = true): void {
    const mounted = this.transport.listMountedNetworks();
    for (const id of this.self.keys()) {
      if (id !== 'local' && !mounted.includes(id)) {
        this.self.delete(id);
        this.defaultForMember.delete(id);
      }
    }
    let changed = false;
    for (const networkId of new Set(['local', ...mounted])) {
      const current = this.self.get(networkId);
      if (refresh || !current || current.endpointAddr !== this.transport.endpointAddr) {
        // The next self card must advance past any persisted or gossiped revision.
        const revision = Math.max((this.revisions.get(networkId) ?? 0) + 1, Date.now());
        this.revisions.set(networkId, revision);
        this.self.set(networkId, this.signSelfCard(networkId, revision));
        changed = true;
      }
    }
    if (changed) {
      this.persistPeers();
    }
  }

  private async publish(refresh = true): Promise<void> {
    if (this.disposed) {
      return;
    }
    this.refreshSelfCards(refresh);
    this.pending = this.pending.catch(() => {}).then(async () => {
      if (this.disposed) {
        return;
      }
      this.refreshSelfCards(false);
      for (const networkId of this.transport.listMountedNetworks()) {
        const selfCard = this.self.get(networkId);
        if (!selfCard) {
          continue;
        }
        // Card gossip is event-driven: startup/profile changes include the verified team
        // directory, and a newly accepted direct peer receives it once on the next beacon.
        // Steady-state 250ms presence heartbeats carry only the self card.
        const includeKnownCards = refresh || this.gossipRequested.delete(networkId);
        const directory = this.peers.get(networkId);
        const activeCards = includeKnownCards && directory
          ? this.activeNetworkCards(networkId, directory)
          : [];
        const knownCards = (
          typeof this.transport.isPeerReachable === 'function'
            ? activeCards.filter(card => this.transport.isPeerReachable!(networkId, card.nodeId) === true)
            : activeCards
        ).slice(0, MAX_GOSSIPED_PEER_CARDS);
        await this.transport.broadcast(
          networkId,
          'peer.card',
          Buffer.from(JSON.stringify({
            type: 'peer.card',
            card: selfCard,
            ...(includeKnownCards ? { knownCards } : {}),
          })),
          // Presence is best-effort: one direct fast-fail plus a few relay seeds still gets a
          // useful share of the budget, while a blackholed peer can never stall the node.
          { timeoutMs: this.config.exchangeTimeoutMs ?? 4_000 },
        );
      }
    });
    return this.pending;
  }

  getSelfCard(networkId: string): NodeCard {
    // The last local publication time keeps an unmounted projection stable across reads.
    const card = this.self.get(networkId) ?? this.signSelfCard(
      networkId,
      Math.max(this.revisions.get(networkId) ?? 1, 1),
      this.self.get('local')?.updatedAt,
    );
    return structuredClone(card);
  }

  async updateSelfProfile(
    patch: Partial<Pick<NodePluginConfig, 'member' | 'nodeName' | 'capabilities'>>,
  ): Promise<void> {
    Object.assign(this.config, structuredClone(patch));
    await this.publish();
  }

  async updateRuntimeState(state: Partial<NodeCard['runtimeState']>): Promise<void> {
    this.config.runtimeState = {
      load: 'idle',
      activeTasks: 0,
      availableAgents: [],
      ...this.config.runtimeState,
      ...structuredClone(state),
    };
    await this.publish();
  }

  async updateNetworkAdmissionMode(networkId: string, mode: AdmissionMode): Promise<void> {
    if (!this.transport.listMountedNetworks().includes(networkId)) {
      throw new Error(`Network not mounted: ${networkId}`);
    }
    this.modes.set(networkId, mode);
    await this.publish();
  }

  async updateNetworkDefaultForMember(networkId: string, enabled: boolean): Promise<void> {
    if (typeof enabled !== 'boolean') {
      throw new Error('defaultForMember must be a boolean');
    }
    if (!this.transport.listMountedNetworks().includes(networkId)) {
      throw new Error(`Network not mounted: ${networkId}`);
    }
    this.defaultForMember.set(networkId, enabled);
    await this.publish();
  }

  getNetworkDefaultForMember(networkId: string): NetworkDefaultForMemberStatus {
    if (!this.transport.listMountedNetworks().includes(networkId)) {
      throw new Error(`Network not mounted: ${networkId}`);
    }
    const selfCard = this.getSelfCard(networkId);
    const member = selfCard.identity.member;
    const remote = this.listPeers({ networkId, member });
    const { defaults, conflict } = classifyMemberDefaultsForNetwork(member, remote, selfCard);
    return {
      networkId,
      member,
      nodeId: selfCard.nodeId,
      nodeName: selfCard.identity.nodeName,
      defaultForMember: selfCard.defaultForMember === true,
      defaultNodes: defaults.map(card => ({
        nodeId: card.nodeId,
        member: card.identity.member,
        nodeName: card.identity.nodeName,
        self: card.nodeId === selfCard.nodeId,
      })),
      conflict,
    };
  }

  private mountedPeerDirectories(networkId?: string): [string, Map<string, PeerRecord>][] {
    const mounted = this.transport.listMountedNetworks();
    return [...this.peers].filter(([id]) => mounted.includes(id) && (!networkId || id === networkId));
  }

  isPeerReachable(networkId: string, nodeId: string): boolean {
    return this.transport.isPeerReachable?.(networkId, nodeId) === true;
  }

  listPeers(
    filter: {
      networkId?: string;
      member?: string;
      skillTag?: string;
      onlyAvailable?: boolean;
    } = {},
  ): readonly NodeCard[] {
    return this.mountedPeerDirectories(filter.networkId)
      .flatMap(([networkId, directory]) => this.activeNetworkCards(networkId, directory))
      .filter(
        card =>
          (filter.member === undefined || card.identity.member === filter.member) &&
          (!filter.skillTag ||
            card.capabilities.skills.some(
              s => s.id === filter.skillTag || s.tags?.includes(filter.skillTag!),
            )) &&
          (!filter.onlyAvailable ||
            (card.runtimeState.load === 'idle' && card.admissionMode === 'open')),
      )
      .map(card => structuredClone(card));
  }

  prunePeers(
    filter: {
      networkId?: string;
      nodeId?: string;
      unreachable?: boolean;
    } = {},
  ): { removedCount: number; removedNodeIds: string[] } {
    const targetNodeId = typeof filter.nodeId === 'string' ? filter.nodeId.trim() : '';
    const unreachableOnly = filter.unreachable === true;
    if (!targetNodeId && !unreachableOnly) {
      throw new Error('prunePeers requires nodeId or unreachable=true');
    }
    let removedCount = 0;
    const removedNodeIds = new Set<string>();
    const networkIds = filter.networkId ? [filter.networkId] : [...this.peers.keys()];
    for (const networkId of networkIds) {
      const directory = this.peers.get(networkId);
      if (!directory) {
        continue;
      }
      for (const [nodeId, record] of [...directory.entries()]) {
        if (nodeId === this.keyPair.nodeId || record.state !== 'active') {
          continue;
        }
        if (targetNodeId && nodeId !== targetNodeId) {
          continue;
        }
        if (unreachableOnly && this.transport.isPeerReachable?.(networkId, nodeId) === true) {
          continue;
        }
        // Preserve the revision/signature witness in the authoritative record so pruning
        // removes the routable projection without weakening rollback or equivocation checks.
        directory.set(nodeId, {
          state: 'pruned',
          revision: record.card.revision,
          signature: record.card.signature,
        });
        removedCount += 1;
        removedNodeIds.add(nodeId);
      }
    }
    if (removedCount > 0) {
      this.persistPeers();
    }
    return {
      removedCount,
      removedNodeIds: [...removedNodeIds].sort(),
    };
  }

  private matchSelector(card: NodeCard, selector: string): boolean {
    if (selector.startsWith('ed25519:')) {
      return card.nodeId === selector;
    }
    if (selector.startsWith('member:')) {
      return card.identity.member === selector.slice(7);
    }
    if (selector.startsWith('skill:')) {
      const term = selector.slice(6);
      return card.capabilities.skills.some(s => s.id === term || s.tags?.includes(term));
    }
    return `${card.identity.member}@${card.identity.nodeName}` === selector;
  }

  private resolveMemberTarget(member: string, networkId?: string): readonly NodeCard[] {
    if (!member.trim()) {
      return [];
    }
    const reachability =
      typeof this.transport.isPeerReachable === 'function'
        ? (netId: string, nodeId: string) => this.transport.isPeerReachable!(netId, nodeId) === true
        : undefined;
    if (networkId !== undefined) {
      const selfCard = this.getSelfCard(networkId);
      const matchingSelf = selfCard.identity.member === member ? selfCard : undefined;
      const remote = this.listPeers({ networkId, member });
      return selectMemberCardsForNetwork(member, networkId, remote, matchingSelf, reachability);
    }
    const remote = this.listPeers({ member });
    const mounted = this.transport.listMountedNetworks();
    const localSelf = this.getSelfCard('local');
    const selfMatches = localSelf.identity.member === member;
    const networkIds = new Set<string>(remote.map(card => card.networkId));
    if (selfMatches) {
      for (const mountedId of mounted) {
        networkIds.add(mountedId);
      }
    }
    let hasAnyDefault = false;
    const results: NodeCard[] = [];
    for (const netId of networkIds) {
      const netRemote = remote.filter(card => card.networkId === netId);
      const netSelf = selfMatches ? this.getSelfCard(netId) : undefined;
      const selected = selectMemberCardsForNetwork(member, netId, netRemote, netSelf, reachability);
      if (selected.length === 1 && selected[0].defaultForMember === true) {
        hasAnyDefault = true;
      }
      results.push(...selected);
    }
    if (selfMatches && !hasAnyDefault) {
      return [localSelf];
    }
    return results;
  }

  resolveRemoteDefaultMemberForInbound(
    envelope: Pick<MessageEnvelope, 'networkId' | 'from' | 'routing'>,
  ): DefaultMemberNodeEntry | undefined {
    const { networkId, from, routing } = envelope;
    if (networkId === 'local' || !this.transport.listMountedNetworks().includes(networkId)) {
      return undefined;
    }
    const selfCard = this.getSelfCard(networkId);
    if (from.nodeId === selfCard.nodeId || routing.mode === 'broadcast') {
      return undefined;
    }
    const { defaults, conflict } = classifyMemberDefaultsForNetwork(
      selfCard.identity.member,
      this.listPeers({ networkId, member: selfCard.identity.member }),
      selfCard,
    );
    if (selfCard.defaultForMember === true || conflict || defaults.length !== 1) {
      return undefined;
    }
    const sole = defaults[0];
    if (sole.nodeId === selfCard.nodeId) {
      return undefined;
    }
    let targetsSelfMember = false;
    for (const rawTarget of routing.targets ?? []) {
      const scoped = parseScopedSelector(rawTarget, networkId);
      if (scoped.networkId !== networkId) {
        continue;
      }
      if (scoped.selector.startsWith('member:')) {
        if (this.matchSelector(selfCard, scoped.selector)) {
          targetsSelfMember = true;
        }
        continue;
      }
      if (this.matchSelector(selfCard, scoped.selector)) {
        return undefined;
      }
    }
    if (!targetsSelfMember) {
      return undefined;
    }
    return {
      nodeId: sole.nodeId,
      member: sole.identity.member,
      nodeName: sole.identity.nodeName,
      self: false,
    };
  }

  resolveTarget(selector: string, defaultNetworkId?: string): readonly NodeCard[] {
    const { networkId, selector: normalized } = parseScopedSelector(selector, defaultNetworkId);
    if (normalized.startsWith('member:')) {
      return this.resolveMemberTarget(normalized.slice(7), networkId);
    }
    const selfCard = this.getSelfCard(networkId ?? 'local');
    if (!normalized.startsWith('skill:') && this.matchSelector(selfCard, normalized)) {
      return [selfCard];
    }
    if (normalized.startsWith('ed25519:')) {
      return this.mountedPeerDirectories(networkId)
        .map(([, directory]) => {
          const record = directory.get(normalized);
          return record?.state === 'active' ? record.card : undefined;
        })
        .filter((card): card is NodeCard => card !== undefined && !this.claimsLocalIdentity(card))
        .map(card => structuredClone(card));
    }
    const remote = this.listPeers({ networkId }).filter(card => this.matchSelector(card, normalized));
    if (remote.length > 0) {
      return remote;
    }
    return this.matchSelector(selfCard, normalized) ? [selfCard] : [];
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    clearInterval(this.timer);
    for (const listener of this.listeners) {
      await listener.dispose();
    }
    await this.pending.catch(() => {});
    this.persistPeers();
    this.peers.clear();
    this.self.clear();
  }
}

export function createNodePlugin(config: NodePluginConfig): Plugin<NodePluginConfig> {
  return {
    name: 'node',
    inject: ['transport'],
    apply(ctx, override) {
      const service = new PeerDirectoryService(ctx, { ...config, ...override });
      ctx.provide('node', service);
      return () => service.dispose();
    },
  };
}
