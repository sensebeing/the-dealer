import { toMailboxTopicBinding } from '../packages/cli/config.ts';
import test from 'node:test';
import assert from 'node:assert/strict';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import type { StatementSync } from 'node:sqlite';
import { withOwnedLock } from '../packages/fs-atomic/index.ts';
import {
  MailboxStore,
  DEDUP_CAS_DUPLICATE_DETAIL,
  OutboxStore,
  WakeupRedriveService,
  isUnattemptedOutboxItem,
  isUnknownEffectReceipt,
  normalizeMailboxId,
  resolveMailboxId,
  resolveBoundMailboxId,
} from '../packages/index.ts';
import type { DeliveryReceipt, MailboxItem, MessageEnvelope, WakeTargetState } from '../packages/index.ts';
import { netKey } from '../packages/mailbox/network-key.ts';

function envelope(id: string, patch: Partial<MessageEnvelope> = {}): MessageEnvelope {
  return {
    id,
    networkId: 'team',
    traceId: id,
    from: { nodeId: 'ed25519:' + 'a'.repeat(64), member: 'alice', nodeName: 'laptop' },
    routing: { mode: 'broadcast' },
    kind: 'triage',
    priority: 'normal',
    subject: id,
    body: 'body',
    payload: {},
    attachments: [],
    createdAt: new Date().toISOString(),
    signature: '',
    ...patch,
  };
}

function workspace(t: { after: (fn: () => void) => void }) {
  const root = mkdtempSync(join(tmpdir(), 'dealer-mailbox-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return { root, path: join(root, 'mailbox.json') };
}

function writeLegacyMailbox(path: string, state: Record<string, unknown>): void {
  writeFileSync(path, JSON.stringify({ schema: 'the-dealer-mailbox/v2', sequence: 0, items: [], ...state }));
}

function legacyItem(message: MessageEnvelope, sequence: number, mailboxId = 'default', patch: Partial<MailboxItem> = {}): MailboxItem {
  return { id: message.id, sequence, mailboxId, status: 'queued', envelope: message, receivedAt: message.createdAt, ...patch };
}

const waveSlot = 'stream:alert-wave:1';
const slotSession = 'terminal:term-wave';

test('SQLite migrates mailbox-scoped identities once and wake writes leave other rows alone', t => {
  const { path, root } = workspace(t);
  const message = envelope('shared-id');
  const source = JSON.stringify({
    schema: 'the-dealer-mailbox/v2',
    sequence: 8,
    items: ['default', 'task:other'].map((mailboxId, sequence) => ({
      id: message.id, mailboxId, sequence, status: 'queued', receivedAt: message.createdAt, envelope: message,
    })),
  });
  writeFileSync(path, source, { mode: 0o600 });
  const store = new MailboxStore(path);
  t.after(() => store.close());
  const databasePath = join(root, 'mailbox.sqlite');
  assert.equal(store.path, databasePath);
  assert.equal(existsSync(path), false);
  assert.equal(readFileSync(`${path}.v2-migrated`, 'utf8'), source);
  for (const suffix of ['', '-wal', '-shm']) {
    assert.equal(statSync(databasePath + suffix).mode & 0o777, 0o600);
  }
  assert.deepEqual(store.list().items.map(item => item.mailboxId).sort(), ['default', 'task:other']);
  store.enqueue([envelope('after')]);
  assert.equal(store.listItemsAfterSequence(7)[0].sequence, 8);
  const reopened = new MailboxStore(databasePath);
  t.after(() => reopened.close());
  assert.equal(reopened.list().totalCount, 3);

  const target = store.upsertWakeTarget('default', { driver: 'test', pendingWake: true });
  store.upsertWakeTarget('task:other', { pendingWake: true });
  const db = new DatabaseSync(databasePath);
  t.after(() => db.close());
  assert.equal(db.prepare('PRAGMA journal_mode').get()?.journal_mode, 'wal');
  assert.deepEqual(db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name").all().map(row => row.name),
    ['items', 'mailboxes', 'meta', 'threads', 'wake_targets']);
  db.exec('BEGIN IMMEDIATE');
  try {
    assert.equal(reopened.list().totalCount, 3, 'a WAL reader can proceed while a writer holds its transaction');
  } finally {
    db.exec('ROLLBACK');
  }
  for (const table of ['meta', 'mailboxes', 'items', 'threads', 'wake_targets']) {
    for (const operation of ['INSERT', 'UPDATE', 'DELETE']) {
      if (table === 'wake_targets' && operation !== 'DELETE') continue;
      db.exec(`CREATE TRIGGER block_${table}_${operation} BEFORE ${operation} ON ${table}
        BEGIN SELECT RAISE(ABORT, 'unrelated write'); END`);
    }
  }
  db.exec(`CREATE TRIGGER block_other_targets BEFORE UPDATE ON wake_targets WHEN OLD.mailbox_id <> 'default'
    BEGIN SELECT RAISE(ABORT, 'unrelated wake target'); END`);
  assert.equal(store.deferWakeAttempt('default', target.bindingRevision!, 'busy', 100).target.earliestWakeAt, 1100);
  const fenced = reopened.beginWakeDelivery('default', target.bindingRevision!);
  assert.equal(fenced?.deliveryInDoubt, true);
  assert.equal(store.completeWakeDelivery('default', 8, {}, undefined, target.bindingRevision!, fenced?.pendingDelivery?.deliveryToken).deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('task:other')?.attemptCount, 0);
});

test('new and reopened mailbox writers use FULL synchronization', t => {
  const { path } = workspace(t);
  const exec = t.mock.method(DatabaseSync.prototype, 'exec');
  const first = new MailboxStore(path);
  t.after(() => first.close());
  const second = new MailboxStore(first.path);
  t.after(() => second.close());

  const connections = new Set(exec.mock.calls.map(call => call.this as DatabaseSync));
  assert.equal(connections.size, 2);
  for (const db of connections) assert.equal(db.prepare('PRAGMA synchronous').get()?.synchronous, 2);
});

test('mailbox migration waits for the existing legacy writer lock', t => {
  const { path, root } = workspace(t);
  const sqlite = join(root, 'mailbox.sqlite');
  writeLegacyMailbox(path, { items: [legacyItem(envelope('before-legacy-write'), 0)] });
  withOwnedLock(`${path}.lock`, 'Test legacy writer', () => {
    assert.throws(() => new MailboxStore(sqlite), /Mailbox store is locked/);
    assert.equal(existsSync(path), true);
    assert.equal(existsSync(`${path}.v2-migrated`), false);
    writeLegacyMailbox(path, { items: [legacyItem(envelope('final-legacy-write'), 0)] });
  });

  const store = new MailboxStore(sqlite);
  t.after(() => store.close());
  assert.equal(store.list().items[0].id, 'final-legacy-write');
  assert.equal(statSync(`${path}.v2-migrated`).mode & 0o777, 0o400);
});

test('both open modes reject a legacy ledger recreated after cutover', t => {
  const { path } = workspace(t);
  writeLegacyMailbox(path, { items: [legacyItem(envelope('imported'), 0)] });
  const store = new MailboxStore(path);
  store.close();
  const recreated = 'unexpected stale ledger';
  writeFileSync(path, recreated);
  assert.throws(() => new MailboxStore(store.path), /Legacy mailbox.*reappeared/);
  assert.throws(() => MailboxStore.openReadOnly(store.path), /Legacy mailbox.*reappeared/);
  assert.equal(readFileSync(path, 'utf8'), recreated);
});

test('an interrupted legacy archive is retried after the import transaction commits', t => {
  const { path } = workspace(t);
  const backup = `${path}.v2-migrated`;
  writeLegacyMailbox(path, { items: [legacyItem(envelope('imported'), 0)] });
  mkdirSync(backup);
  assert.throws(() => new MailboxStore(path), { code: 'EISDIR' });
  assert.equal(existsSync(path), true);
  rmSync(backup, { recursive: true });
  withOwnedLock(`${path}.lock`, 'Test legacy writer', () => {
    assert.throws(() => new MailboxStore(path), /Mailbox store is locked/);
    assert.equal(existsSync(path), true);
    assert.equal(existsSync(backup), false);
  });
  const reopened = new MailboxStore(path);
  t.after(() => reopened.close());
  assert.equal(reopened.list().items[0].id, 'imported');
  assert.equal(existsSync(path), false);
  assert.equal(existsSync(backup), true);
});

test('an interrupted archive can recover when both legacy files are gone', t => {
  const { path } = workspace(t);
  const backup = `${path}.v2-migrated`;
  writeLegacyMailbox(path, { items: [legacyItem(envelope('imported'), 0)] });
  mkdirSync(backup);
  assert.throws(() => new MailboxStore(path), { code: 'EISDIR' });
  rmSync(path);
  rmSync(backup, { recursive: true });

  const reopened = new MailboxStore(path);
  t.after(() => reopened.close());
  assert.equal(reopened.list().items[0].id, 'imported');
});

test('an interrupted inbox archive can recover when its directory is gone', t => {
  const { path, root } = workspace(t);
  const legacyRoot = join(root, 'legacy');
  const legacyInboxPath = join(legacyRoot, 'inbox.json');
  mkdirSync(legacyRoot);
  writeFileSync(legacyInboxPath, JSON.stringify({ schema: 'the-dealer-inbox/v1', items: [] }));
  mkdirSync(`${legacyInboxPath}.migrated`);
  assert.throws(() => new MailboxStore(path, { legacyInboxPath }), { code: 'EISDIR' });
  rmSync(legacyRoot, { recursive: true });

  const reopened = new MailboxStore(path, { legacyInboxPath });
  t.after(() => reopened.close());
  assert.equal(reopened.list().totalCount, 0);
});

test('queue status uses a fixed query budget across mailboxes', t => {
  const { path } = workspace(t);
  writeLegacyMailbox(path, {
    items: [legacyItem(envelope('queued'), 0, 'items-only')],
    mailboxes: { 'lease-history': { mailboxId: 'lease-history', ackedLeaseIds: [] } },
  });
  const store = new MailboxStore(path);
  t.after(() => store.close());
  for (const id of ['wake-c', 'wake-a', 'wake-b']) store.upsertWakeTarget(id);

  const db = new DatabaseSync(':memory:');
  const statementPrototype = Object.getPrototypeOf(db.prepare('SELECT 1')) as StatementSync;
  db.close();
  const all = t.mock.method(statementPrototype, 'all');
  const get = t.mock.method(statementPrototype, 'get');

  const { queues } = store.summarizeQueues({ includeIdle: true });
  assert.deepEqual(queues.map(queue => queue.mailboxId), ['items-only', 'lease-history', 'wake-a', 'wake-b', 'wake-c']);
  assert.equal(queues[0].queuedCount, 1);
  const queries = all.mock.callCount() + get.mock.callCount();
  assert.ok(queries <= 3, `expected at most 3 queries, ran ${queries}`);
});

test('queue status projects active leases, pending wake backoff and fences without taking custody', t => {
  const store = new MailboxStore(workspace(t).path);
  t.after(() => store.close());
  store.enqueue([envelope('leased')]);
  const checked = store.check();
  store.enqueue([envelope('queued')]);
  const target = store.upsertWakeTarget('default', { driver: 'test' });
  store.deferWakeAttempt('default', target.bindingRevision!, 'busy', 100);
  store.parkWakeDelivery('fenced', 'unknown outcome');
  store.upsertWakeTarget('idle');
  const now = Date.now();
  const { summary, queues } = store.summarizeQueues({ now });
  assert.deepEqual(summary, {
    activeMailboxes: 2, totalMailboxes: 3, queuedItems: 1, leasedItems: 1, pendingWakes: 1, fencedTargets: 1,
  });
  assert.deepEqual(queues.map(queue => queue.mailboxId), ['default', 'fenced']);
  assert.equal(queues[0].activeLease?.leaseId, checked.deliveryId);
  assert.equal(queues[0].activeLease?.itemCount, 1);
  assert.equal(queues[0].activeLease?.ageMs, now - Date.parse(queues[0].activeLease!.createdAt));
  assert.equal(queues[0].attemptCount, 1);
  assert.equal(queues[0].lastWakeError, 'busy');
  assert.equal(store.summarizeQueues({ now: 500, mailboxId: 'default' }).queues[0].nextWakeInMs, 600);
  assert.equal(queues[1].deliveryInDoubt, true);
  assert.equal(store.summarizeQueues({ includeIdle: true, mailboxId: 'idle' }).queues.length, 1);
  assert.equal(store.check({ peek: true }).deliveryId, checked.deliveryId);
});

test('slot obligations prioritize fenced wakeups and then session replies', t => {
  const store = new MailboxStore(workspace(t).path);
  store.enqueue([envelope('session-reply')], { mailboxId: slotSession });
  store.upsertWakeTarget(waveSlot, { pendingWake: true });
  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession });

  assert.deepEqual(inspect(), {
    hasPendingWave: false,
    immediateBusyReason: 'wakeup_pending',
  });
  const fencedWave = store.beginWakeDelivery(waveSlot);
  assert.deepEqual(inspect(), {
    hasPendingWave: false,
    fenced: true,
    immediateBusyReason: 'wake_fenced',
  });
  // Queued mail arriving on an already-fenced slot sets pendingWake too, but deliveryInDoubt wins.
  store.enqueue([envelope('while-fenced')], { mailboxId: waveSlot });
  assert.deepEqual(inspect(), {
    hasPendingWave: true,
    fenced: true,
    immediateBusyReason: 'wake_fenced',
  });
  const fencedLease = store.check({ mailboxId: waveSlot });
  store.ack(fencedLease.deliveryId!, waveSlot);
  store.completeWakeDelivery(waveSlot, fencedLease.items[0].sequence, {}, undefined, undefined, fencedWave?.pendingDelivery?.deliveryToken);
  assert.deepEqual(inspect(), {
    hasPendingWave: false,
    immediateBusyReason: 'session_reply_pending',
  });
  store.ack(store.check({ mailboxId: slotSession }).deliveryId!, slotSession);
  store.beginWakeDelivery(slotSession);
  assert.deepEqual(inspect(), {
    hasPendingWave: false,
    fenced: true,
    immediateBusyReason: 'session_wake_fenced',
  });
  // Session pendingWake alongside deliveryInDoubt still reports session_wake_fenced.
  store.upsertWakeTarget(slotSession, { pendingWake: true });
  assert.deepEqual(inspect(), {
    hasPendingWave: false,
    fenced: true,
    immediateBusyReason: 'session_wake_fenced',
  });
});

test('slot obligations follow local downstream mail through acknowledgement', t => {
  const store = new MailboxStore(workspace(t).path);
  store.enqueue([envelope('wave')], { mailboxId: waveSlot });
  const releaseMailbox = 'stream:prod-release';
  const release = envelope('release', {
    kind: 'release.prod.v1',
    semantic: { type: 'message', threadId: 'release', replyMailbox: slotSession, targetMailbox: releaseMailbox },
  });
  store.recordOutboundEnvelope(release, [release.from.nodeId], slotSession);
  store.enqueue([release], { mailboxId: releaseMailbox });
  const lease = store.check({ mailboxId: releaseMailbox });
  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession });

  assert.deepEqual(inspect(), {
    hasPendingWave: true,
    immediateBusyReason: 'local_outbound_pending',
  });
  store.ack(lease.deliveryId!, releaseMailbox);
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
});

test('acknowledging the originating wave preserves queued and leased downstream custody', async t => {
  for (const replyMailbox of [slotSession, waveSlot]) {
    await t.test(replyMailbox, t => {
      const store = new MailboxStore(workspace(t).path);
      store.upsertWakeTarget(waveSlot, { rotateAfterWaves: 1 });
      store.enqueue([envelope('wave')], { mailboxId: waveSlot });
      const waveLease = store.check({ mailboxId: waveSlot });
      const downstream = 'stream:prod-release';
      const release = envelope('release', {
        kind: 'release.prod.v1',
        semantic: { type: 'message', threadId: 'release', replyMailbox, targetMailbox: downstream },
      });
      store.recordOutboundEnvelope(release, [release.from.nodeId], replyMailbox);
      store.enqueue([release], { mailboxId: downstream });
      store.ack(waveLease.deliveryId!, waveSlot);

      const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession });
      const pending = { hasPendingWave: false, immediateBusyReason: 'local_outbound_pending' };
      assert.deepEqual(inspect(), pending);
      const downstreamLease = store.check({ mailboxId: downstream });
      assert.deepEqual(inspect(), pending);
      store.ack(downstreamLease.deliveryId!, downstream);
      assert.deepEqual(inspect(), { hasPendingWave: false });
    });
  }
});

test('settling a thread preserves custody of its downstream message and other local mail on the thread', t => {
  const store = new MailboxStore(workspace(t).path);
  store.enqueue([envelope('wave')], { mailboxId: waveSlot });
  store.recordOutboundEnvelope(envelope('remote-question', {
    semantic: { type: 'question', threadId: 'remote-question', replyMailbox: slotSession },
  }), ['remote'], slotSession);
  const downstream = 'stream:prod-release';
  const followUpMailbox = 'stream:release-follow-up';
  const release = envelope('release', {
    kind: 'release.prod.v1',
    semantic: { type: 'message', threadId: 'release', replyMailbox: slotSession, targetMailbox: downstream },
  });
  store.recordOutboundEnvelope(release, [release.from.nodeId], slotSession);
  store.enqueue([release], { mailboxId: downstream });
  store.enqueue([envelope('follow-up', {
    semantic: { type: 'message', threadId: release.id, targetMailbox: followUpMailbox },
  })], { mailboxId: followUpMailbox });
  store.recordInboundEnvelope(envelope('settlement', {
    semantic: { type: 'settle', threadId: release.id, outcome: 'succeeded' },
  }), slotSession, { committed: false });

  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession });
  const pending = { hasPendingWave: true, immediateBusyReason: 'local_outbound_pending' };
  assert.deepEqual(inspect(), pending);
  const downstreamLease = store.check({ mailboxId: downstream });
  assert.deepEqual(inspect(), pending);
  store.ack(downstreamLease.deliveryId!, downstream);
  assert.deepEqual(inspect(), pending);
  const followUpLease = store.check({ mailboxId: followUpMailbox });
  assert.deepEqual(inspect(), pending);
  store.ack(followUpLease.deliveryId!, followUpMailbox);
  assert.deepEqual(inspect(), { hasPendingWave: true, immediateBusyReason: 'outbound_thread_open' });
});

test('slot obligations exclude replied, settled and failed outbound messages', t => {
  const { path, root } = workspace(t);
  const store = new MailboxStore(path);
  const outbox = new OutboxStore(join(root, 'outbox.json'), join(root, 'blobs'));
  store.enqueue([envelope('wave')], { mailboxId: waveSlot });
  const remote = (id: string) => envelope(id, {
    semantic: { type: 'message', threadId: id, replyMailbox: slotSession },
  });
  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession, outbox });

  store.recordOutboundEnvelope(remote('replied'), ['remote'], slotSession);
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  store.recordInboundEnvelope(envelope('reply', {
    semantic: { type: 'reply', threadId: 'replied' },
  }), slotSession, { committed: false });
  assert.equal(inspect().immediateBusyReason, undefined);

  store.recordOutboundEnvelope(remote('settled'), ['remote'], slotSession);
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  store.recordInboundEnvelope(envelope('settlement', {
    semantic: { type: 'settle', threadId: 'settled', outcome: 'succeeded' },
  }), slotSession, { committed: false });
  assert.equal(inspect().immediateBusyReason, undefined);

  const failed = remote('failed');
  store.recordOutboundEnvelope(failed, ['remote'], slotSession);
  outbox.enqueue({ envelope: failed, explicitTargets: [], pendingNodeIds: [] });
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  assert.equal(outbox.markFailed(failed.id, 'Local delivery failed')?.status, 'failed');
  assert.equal(inspect().immediateBusyReason, undefined);
});

test('slot obligations exclude the local wave after both thread legs are pinned to its session', t => {
  t.mock.timers.enable({ apis: ['Date'], now: 10_000 });
  const store = new MailboxStore(workspace(t).path);
  const wave = envelope('self-wave', {
    kind: 'wave.alert.v1',
    semantic: { type: 'message', threadId: 'self-wave', replyMailbox: waveSlot, targetMailbox: waveSlot },
  });
  store.enqueue([wave], { mailboxId: waveSlot, wakeTarget: { rotateAfterWaves: 1 } });
  store.recordOutboundEnvelope(wave, [wave.from.nodeId], waveSlot);
  const [item] = store.check({ mailboxId: waveSlot }).items;
  store.completeWakeDelivery(waveSlot, item.sequence, {}, { sessionMailboxId: slotSession });
  assert.deepEqual(store.listThreadRecords(wave.id).map(({ direction, localMailbox, state }) => ({
    direction, localMailbox, state,
  })).sort((a, b) => a.direction.localeCompare(b.direction)), [
    { direction: 'inbound', localMailbox: slotSession, state: 'open' },
    { direction: 'outbound', localMailbox: slotSession, state: 'open' },
  ]);
  const otherMailbox = 'stream:other';
  store.enqueue([envelope('wave-thread-other-mail', {
    semantic: { type: 'message', threadId: wave.id, targetMailbox: otherMailbox },
  })], { mailboxId: otherMailbox });
  assert.deepEqual(store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession }), {
    hasPendingWave: true,
  });
  store.ack(store.check({ mailboxId: otherMailbox }).deliveryId!, otherMailbox);

  store.recordOutboundEnvelope(envelope('wave-follow-up', {
    replyToId: wave.id,
    semantic: { type: 'question', threadId: wave.id, replyMailbox: slotSession },
  }), ['remote'], slotSession);
  assert.equal(store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession }).immediateBusyReason, 'outbound_thread_open');
});

test('an empty slot only waits remotely for questions addressed back to the session', t => {
  const store = new MailboxStore(workspace(t).path);
  store.upsertWakeTarget(waveSlot, { rotateAfterWaves: 1 });
  store.recordOutboundEnvelope(envelope('old-task', {
    semantic: { type: 'message', threadId: 'old-task', replyMailbox: slotSession },
  }), ['remote'], slotSession);
  store.recordOutboundEnvelope(envelope('old-slot-question', {
    semantic: { type: 'question', threadId: 'old-slot-question', replyMailbox: waveSlot },
  }), ['remote'], waveSlot);
  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession });
  assert.deepEqual(inspect(), { hasPendingWave: false });
  store.recordOutboundEnvelope(envelope('session-question', {
    semantic: { type: 'question', threadId: 'session-question', replyMailbox: slotSession },
  }), ['remote'], slotSession);
  assert.deepEqual(inspect(), { hasPendingWave: false, immediateBusyReason: 'outbound_thread_open' });
});

test('a reply to one question leaves the next question on the same thread open', t => {
  t.mock.timers.enable({ apis: ['Date'], now: 10_000 });
  const store = new MailboxStore(workspace(t).path);
  store.enqueue([envelope('wave')], { mailboxId: waveSlot });
  const ask = (id: string) => store.recordOutboundEnvelope(envelope(id, {
    semantic: { type: 'question', threadId: 'conversation', replyMailbox: slotSession },
  }), ['remote'], slotSession);
  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession });
  ask('q1');
  t.mock.timers.tick(1);
  store.recordInboundEnvelope(envelope('answer-1', {
    replyToId: 'q1', semantic: { type: 'reply', threadId: 'conversation' },
  }), slotSession, { committed: false });
  assert.equal(inspect().immediateBusyReason, undefined);
  t.mock.timers.tick(1);
  ask('q2');
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  t.mock.timers.tick(1);
  store.recordInboundEnvelope(envelope('root-progress', {
    replyToId: 'conversation', semantic: { type: 'reply', threadId: 'conversation' },
  }), slotSession, { committed: false });
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  store.recordInboundEnvelope(envelope('thread-answer', {
    semantic: { type: 'reply', threadId: 'conversation' },
  }), slotSession, { committed: false });
  assert.equal(inspect().immediateBusyReason, undefined);
  t.mock.timers.tick(1);
  ask('q3');
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
});

test('older unanswered questions survive newer leased mail on fixed and rotating slots', t => {
  t.mock.timers.enable({ apis: ['Date'], now: 10_000 });
  const store = new MailboxStore(workspace(t).path);
  for (const { mailboxId, sessionMailboxId } of [
    { mailboxId: 'stream:fixed', sessionMailboxId: undefined },
    { mailboxId: waveSlot, sessionMailboxId: slotSession },
  ]) {
    if (sessionMailboxId) store.upsertWakeTarget(mailboxId, { rotateAfterWaves: 1 });
    const questionId = `question-${mailboxId}`;
    const replyMailbox = sessionMailboxId ?? mailboxId;
    store.recordOutboundEnvelope(envelope(questionId, {
      semantic: { type: 'question', threadId: questionId, replyMailbox },
    }), ['remote'], replyMailbox);
    t.mock.timers.tick(1);
    store.enqueue([envelope(`new-wave-${mailboxId}`)], { mailboxId });
    store.check({ mailboxId });
    assert.deepEqual(store.inspectSlotObligations(mailboxId, { sessionMailboxId }), {
      hasPendingWave: true, immediateBusyReason: 'outbound_thread_open',
    });
  }
});

test('slot obligations only accept peer replies received by the slot or its session', t => {
  const store = new MailboxStore(workspace(t).path);
  const coordinator = 'stream:coordinator';
  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession });
  store.enqueue([envelope('root')], { mailboxId: waveSlot });
  store.recordOutboundEnvelope(envelope('child-question', {
    replyToId: 'root', semantic: { type: 'question', threadId: 'root', replyMailbox: slotSession },
  }), ['peer'], slotSession);
  const progress = envelope('progress', {
    replyToId: 'root',
    semantic: { type: 'reply', threadId: 'root', replyMailbox: slotSession, targetMailbox: coordinator },
  });
  store.recordOutboundEnvelope(progress, [progress.from.nodeId], slotSession);
  store.enqueue([progress], { mailboxId: coordinator });
  store.ack(store.check({ mailboxId: coordinator }).deliveryId!, coordinator);
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');

  store.recordInboundEnvelope(envelope('misrouted-answer', {
    replyToId: 'child-question', semantic: { type: 'reply', threadId: 'root' },
  }), coordinator);
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  const selfAnswer = envelope('self-answer', {
    replyToId: 'child-question', semantic: { type: 'reply', threadId: 'root', replyMailbox: slotSession },
  });
  store.recordOutboundEnvelope(selfAnswer, [selfAnswer.from.nodeId], slotSession);
  store.recordInboundEnvelope(selfAnswer, slotSession, { committed: false });
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  store.recordInboundEnvelope(envelope('delivered-answer', {
    replyToId: 'child-question', semantic: { type: 'reply', threadId: 'root' },
  }), slotSession, { committed: false });
  assert.equal(inspect().immediateBusyReason, undefined);
});

test('an answer cannot discharge unacknowledged custody of the downstream message itself', t => {
  const store = new MailboxStore(workspace(t).path);
  const downstream = 'stream:downstream';
  const question = envelope('local-question', {
    semantic: { type: 'question', threadId: 'local-question', replyMailbox: waveSlot, targetMailbox: downstream },
  });
  store.recordOutboundEnvelope(question, [question.from.nodeId], waveSlot);
  store.enqueue([question], { mailboxId: downstream });
  store.recordInboundEnvelope(envelope('early-answer', {
    replyToId: question.id, semantic: { type: 'reply', threadId: question.id },
  }), waveSlot, { committed: false });
  assert.equal(store.inspectSlotObligations(waveSlot).immediateBusyReason, 'local_outbound_pending');
  store.ack(store.check({ mailboxId: downstream }).deliveryId!, downstream);
  assert.equal(store.inspectSlotObligations(waveSlot).immediateBusyReason, undefined);
});

test('delimiter-containing network and message identities stay distinct in mailbox and outbox lookups', t => {
  const { path, root } = workspace(t);
  const store = new MailboxStore(path);
  const outbox = new OutboxStore(join(root, 'outbox.json'), join(root, 'blobs'));
  const first = envelope('b\0c', {
    networkId: 'a', semantic: { type: 'question', threadId: 'b\0c', replyMailbox: waveSlot },
  });
  const second = envelope('c', {
    networkId: 'a\0b', semantic: { type: 'question', threadId: 'c', replyMailbox: waveSlot },
  });
  outbox.enqueue({ envelope: first, explicitTargets: [], pendingNodeIds: [] });
  outbox.markFailed(first.id, 'No effect');
  store.recordOutboundEnvelope(second, ['remote'], waveSlot);
  assert.equal(store.inspectSlotObligations(waveSlot, { outbox }).immediateBusyReason, 'outbound_thread_open');
  assert.notEqual(netKey(first.networkId, first.id), netKey(second.networkId, second.id));
  assert.deepEqual([...outbox.readDefinitivelyFailedKeys()], [netKey(first.networkId, first.id)]);
});

test('answering and acknowledging a peer clarification leaves the original question open', t => {
  const store = new MailboxStore(workspace(t).path);
  store.upsertWakeTarget(waveSlot, { rotateAfterWaves: 1 });
  store.recordOutboundEnvelope(envelope('original-question', {
    semantic: { type: 'question', threadId: 'conversation', replyMailbox: slotSession },
  }), ['remote'], slotSession);
  store.enqueue([envelope('clarification', {
    replyToId: 'original-question',
    semantic: { type: 'question', threadId: 'conversation', targetMailbox: slotSession },
  })], { mailboxId: slotSession });
  const lease = store.check({ mailboxId: slotSession });
  store.recordOutboundEnvelope(envelope('clarification-answer', {
    replyToId: 'clarification',
    semantic: { type: 'reply', threadId: 'conversation', replyMailbox: slotSession },
  }), ['remote'], slotSession);
  store.ack(lease.deliveryId!, slotSession);

  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession });
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  store.recordInboundEnvelope(envelope('original-answer', {
    replyToId: 'original-question',
    semantic: { type: 'reply', threadId: 'conversation' },
  }), slotSession, { committed: false });
  assert.equal(inspect().immediateBusyReason, undefined);
});

test('slot thread custody and answers are scoped to each network', t => {
  const store = new MailboxStore(workspace(t).path);
  store.enqueue([envelope('wave')], { mailboxId: waveSlot });
  const threadId = 'shared-thread';
  store.recordOutboundEnvelope(envelope('team-question', {
    semantic: { type: 'question', threadId, replyMailbox: slotSession },
  }), ['remote'], slotSession);
  store.enqueue([envelope('other-network-local', {
    networkId: 'other', semantic: { type: 'message', threadId },
  })], { mailboxId: 'stream:other' });
  store.recordInboundEnvelope(envelope('other-network-settlement', {
    networkId: 'other', semantic: { type: 'settle', threadId, outcome: 'succeeded' },
  }), slotSession);
  assert.deepEqual(store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession }), {
    hasPendingWave: true,
    immediateBusyReason: 'outbound_thread_open',
  });
});

test('slot obligations read outbox once and retain custody with partial or uncertain delivery', t => {
  const { path, root } = workspace(t);
  const store = new MailboxStore(path);
  const outbox = new OutboxStore(join(root, 'outbox.json'), join(root, 'blobs'));
  const outboxReads = t.mock.method(outbox as unknown as { read(): unknown }, 'read');
  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession, outbox });
  store.enqueue([envelope('wave')], { mailboxId: waveSlot });
  assert.equal(inspect().immediateBusyReason, undefined);
  assert.equal(outboxReads.mock.callCount(), 1);

  const request = (id: string, targetMailbox?: string) => envelope(id, {
    semantic: { type: 'question', threadId: id, replyMailbox: slotSession, targetMailbox },
  });
  const partial = request('partial');
  const receipt: DeliveryReceipt = {
    messageId: partial.id, networkId: partial.networkId, fromNodeId: 'delivered',
    stage: 'dispatched', updatedAt: partial.createdAt, signature: 'receipt',
  };
  assert.equal(outbox.enqueue({
    envelope: partial, explicitTargets: [], pendingNodeIds: [],
    deliveredReceipts: { delivered: receipt }, failedNodeIds: ['rejected'],
  }).status, 'failed');
  store.recordOutboundEnvelope(partial, ['delivered', 'rejected'], slotSession);

  const local = request('definitively-failed-but-local', 'stream:downstream');
  outbox.enqueue({ envelope: local, explicitTargets: [], pendingNodeIds: [] });
  outbox.markFailed(local.id, 'No remote delivery');
  store.recordOutboundEnvelope(local, [local.from.nodeId], slotSession);
  store.enqueue([local], { mailboxId: 'stream:downstream' });
  outboxReads.mock.resetCalls();
  assert.equal(inspect().immediateBusyReason, 'local_outbound_pending');
  assert.equal(outboxReads.mock.callCount(), 1);
  store.ack(store.check({ mailboxId: 'stream:downstream' }).deliveryId!, 'stream:downstream');

  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  store.recordInboundEnvelope(envelope('partial-answer', {
    replyToId: partial.id, semantic: { type: 'reply', threadId: partial.id },
  }), slotSession, { committed: false });

  const uncertain = request('uncertain');
  outbox.enqueue({ envelope: uncertain, explicitTargets: [], pendingNodeIds: ['remote'], inDoubtNodeIds: ['remote'] });
  assert.deepEqual(outbox.markFailed(uncertain.id, 'Unknown effect')?.inDoubtNodeIds, ['remote']);
  store.recordOutboundEnvelope(uncertain, ['remote'], slotSession);
  outboxReads.mock.resetCalls();
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  assert.equal(outboxReads.mock.callCount(), 1);

  const failed = request('no-effect');
  outbox.enqueue({ envelope: failed, explicitTargets: [], pendingNodeIds: [] });
  outbox.markFailed(failed.id, 'No effect');
  store.recordOutboundEnvelope(failed, ['remote'], slotSession);
  outboxReads.mock.resetCalls();
  assert.equal(inspect().immediateBusyReason, 'outbound_thread_open');
  assert.equal(outboxReads.mock.callCount(), 1);
});

test('uncertified signed rejections keep the outbound thread open', t => {
  const { path, root } = workspace(t);
  const store = new MailboxStore(path);
  const outbox = new OutboxStore(join(root, 'outbox.json'), join(root, 'blobs'));
  for (const [id, evidence] of [
    ['unannotated', {}],
    ['nondurable-duplicate', {
      detail: DEDUP_CAS_DUPLICATE_DETAIL,
      executionReceipt: { executor: 'dedup-cas', executionId: 'duplicate', handoff: 'queued', durable: false },
    }],
    ['mismatched-signature', {
      executionReceipt: { executor: 'gate', executionId: 'rejection', handoff: 'unattempted', envelopeSignature: 'another-envelope' },
    }],
  ] as const) {
    const sessionMailboxId = `terminal:${id}`;
    const request = envelope(id, {
      signature: 'request-signature', semantic: { type: 'question', threadId: id, replyMailbox: sessionMailboxId },
    });
    const receipt: DeliveryReceipt = {
      messageId: id, networkId: request.networkId, fromNodeId: 'bob', stage: 'rejected',
      updatedAt: request.createdAt, signature: 'receipt-signature', ...evidence,
    };
    if (id !== 'mismatched-signature') assert.equal(isUnknownEffectReceipt(receipt), true);
    outbox.enqueue({ envelope: request, explicitTargets: ['bob'], pendingNodeIds: [], failedReceipts: { bob: receipt } });
    assert.equal(outbox.readDefinitivelyFailedKeys().has(netKey(request.networkId, id)), false);
    assert.equal(store.inspectSlotObligations(waveSlot, { sessionMailboxId, outbox }).immediateBusyReason, 'outbound_thread_open');
  }
});

test('replacement and slot readiness require the same positive outbox failure evidence', t => {
  const { path, root } = workspace(t);
  const store = new MailboxStore(path);
  const outbox = new OutboxStore(join(root, 'outbox.json'), join(root, 'blobs'));
  for (const scenario of ['targetless', 'unsigned', 'mixed', 'no-attempt', 'before-send', 'signed', 'superseded']) {
    const sessionMailboxId = `terminal:${scenario}`;
    const request = envelope(scenario, {
      idempotencyKey: scenario, signature: 'request-signature',
      semantic: { type: 'question', threadId: scenario, replyMailbox: sessionMailboxId },
    });
    const receipt: DeliveryReceipt = {
      messageId: request.id, networkId: request.networkId, fromNodeId: 'bob', stage: 'rejected',
      updatedAt: request.createdAt, signature: 'receipt-signature',
      executionReceipt: { executor: 'gate', executionId: request.id, handoff: 'unattempted', envelopeSignature: request.signature },
    };
    const signed = ['mixed', 'signed', 'superseded'].includes(scenario);
    outbox.enqueue({ envelope: request, explicitTargets: ['bob'], pendingNodeIds: [],
      ...(signed ? { failedReceipts: { bob: receipt } } : {}),
      ...(scenario === 'mixed' ? { failedNodeIds: ['bob', 'carol'] } : {}),
      ...(['unsigned', 'before-send'].includes(scenario) ? { failedNodeIds: ['bob'] } : {}),
      ...(scenario === 'before-send' ? { unattemptedNodeIds: ['bob'] } : {}),
    });
    store.recordOutboundEnvelope(request, ['bob'], sessionMailboxId);
    if (scenario === 'targetless') {
      outbox.recordAttempt(request.id, { failures: [{ error: 'Unknown outcome' }], nextAttemptAt: request.createdAt });
    } else if (scenario === 'no-attempt') {
      outbox.markFailed(request.id, 'No addressable target');
    } else if (scenario === 'superseded') {
      const replacement = envelope('replacement', { ...request, id: 'replacement', body: 'new intent',
        semantic: { type: 'question', threadId: 'replacement', replyMailbox: 'terminal:replacement' } });
      assert.equal(outbox.replaceUnattemptedIdempotency({ envelope: replacement, explicitTargets: ['carol'],
        plannedTargetNodeIds: ['carol'], expectedId: request.id })?.claimed, true);
      assert.equal(outbox.get(request.id)?.supersededById, replacement.id);
    }
    const proven = ['no-attempt', 'before-send', 'signed', 'superseded'].includes(scenario);
    assert.equal(isUnattemptedOutboxItem(outbox.get(request.id)), proven && scenario !== 'superseded', scenario);
    assert.equal(outbox.readDefinitivelyFailedKeys().has(netKey(request.networkId, request.id)), proven, scenario);
    assert.equal(store.inspectSlotObligations(waveSlot, { sessionMailboxId, outbox }).immediateBusyReason,
      proven ? undefined : 'outbound_thread_open', scenario);
  }
});

test('an interrupted keyed claim owns its slot before its outbound thread is restored', t => {
  t.mock.timers.enable({ apis: ['Date'], now: 10_000 });
  const { path, root } = workspace(t);
  const store = new MailboxStore(path);
  const outbox = new OutboxStore(join(root, 'outbox.json'), join(root, 'blobs'));
  const inspect = () => store.inspectSlotObligations(waveSlot, { sessionMailboxId: slotSession, outbox });
  const request = envelope('interrupted-wave', {
    idempotencyKey: 'interrupted-wave', routing: { mode: 'unicast', targets: ['bob'] },
    semantic: { type: 'message', threadId: 'interrupted-wave', replyMailbox: slotSession },
  });
  t.mock.timers.tick(10);
  store.enqueue([envelope('active-wave')], { mailboxId: waveSlot });
  t.mock.timers.tick(10);
  const { item } = outbox.claimIdempotency({
    envelope: request, explicitTargets: ['bob'], plannedTargetNodeIds: ['bob'],
  });
  assert.deepEqual(item.pendingNodeIds, ['bob']);
  assert.deepEqual(item.inDoubtNodeIds, ['bob']);
  assert.equal(store.getThread(request.id), undefined);
  assert.deepEqual(inspect(), { hasPendingWave: true, immediateBusyReason: 'outbound_thread_open' });
  assert.equal(store.getThread(request.id), undefined, 'probing projects the claim without writing a thread');

  t.mock.timers.tick(10);
  store.reconcileOutboxThreads(outbox);
  const recovered = new MailboxStore(path).getThread(request.id)!;
  assert.equal(recovered.createdAt, item.createdAt);
  assert.equal(recovered.localMailbox, slotSession);
  assert.deepEqual(recovered.peerNodeIds, ['bob']);
  const reply = envelope('interrupted-wave-reply', {
    replyToId: request.id, semantic: { type: 'reply', threadId: request.id },
  });
  store.enqueue([reply]);
  assert.equal(store.list({ mailboxId: slotSession }).items[0]?.id, reply.id);
  store.ack(store.check({ mailboxId: slotSession }).deliveryId!, slotSession);
  assert.deepEqual(inspect(), { hasPendingWave: true });
});

test('single outstanding lease never merges newer mail until acknowledged', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  assert.deepEqual(store.enqueue([envelope('a'), envelope('b')]).inserted, ['a', 'b']);
  const first = store.check();
  assert.match(first.deliveryId!, /^dlv_[0-9a-f]{12}$/);
  assert.equal(first.mailboxId, 'default');
  assert.equal(first.redelivered, false);
  assert.equal(first.newerQueuedCount, 0);
  assert.deepEqual(first.items.map(item => item.id), ['a', 'b']);
  assert.ok(first.items.every(item => item.status === 'leased'));

  const redelivered = store.check();
  assert.equal(redelivered.deliveryId, first.deliveryId);
  assert.equal(redelivered.redelivered, true);
  assert.deepEqual(redelivered.items.map(item => item.id), ['a', 'b']);

  store.enqueue([envelope('c')]);
  const pending = store.check();
  assert.equal(pending.deliveryId, first.deliveryId);
  assert.deepEqual(pending.items.map(item => item.id), ['a', 'b']);
  assert.equal(pending.newerQueuedCount, 1);
  const listed = store.list();
  assert.deepEqual(listed.items.map(item => item.id), ['c', 'b', 'a']);
  assert.equal(listed.queuedCount, 1);
  assert.equal(listed.leasedCount, 2);
  assert.equal(listed.items[0].status, 'queued');

  const next = store.check({ ackLeaseId: first.deliveryId! });
  assert.notEqual(next.deliveryId, first.deliveryId);
  assert.equal(next.redelivered, false);
  assert.deepEqual(next.items.map(item => item.id), ['c']);
  const archived = store.list({ includeAcked: true });
  assert.deepEqual(archived.items.map(item => item.id), ['c', 'b', 'a']);
  assert.equal(archived.ackedCount, 2);
  assert.equal(archived.queuedCount, 0);
  assert.equal(archived.leasedCount, 1);
});

test('ack is idempotent and rejects unknown or mismatched leases', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  store.enqueue([envelope('a')]);
  const lease = store.check();
  const acknowledged = store.ack(lease.deliveryId!);
  assert.equal(acknowledged.alreadyAcknowledged, false);
  assert.deepEqual(acknowledged.itemIds, ['a']);
  assert.equal(acknowledged.mailboxId, 'default');
  assert.equal(store.ack(lease.deliveryId!).alreadyAcknowledged, true);
  assert.throws(
    () => store.ack('dlv_ffffffffffff'),
    /Unknown or mismatched delivery lease/,
  );

  store.enqueue([envelope('x')], { mailboxId: 'task:x' });
  const taskLease = store.check({ mailboxId: 'task:x' });
  assert.throws(
    () => store.ack(taskLease.deliveryId!, 'default'),
    /Unknown or mismatched delivery lease/,
  );
  const inferred = store.ack(taskLease.deliveryId!);
  assert.equal(inferred.mailboxId, 'task:x');
  assert.equal(store.ack(taskLease.deliveryId!, 'task:x').alreadyAcknowledged, true);
});

test('check clears a pointer fence only when the lease contains the observed batch', t => {
  const store = new MailboxStore(workspace(t).path);
  t.after(() => store.close());
  store.enqueue([envelope('first')]);
  const [item] = store.check({ peek: true }).items;
  store.beginWakeDelivery('default', undefined, { deliveredSequence: item.sequence });
  store.parkWakeDelivery('empty', 'terminal_tab_pinned');
  const notifications: WakeTargetState[] = [];
  const subscription = store.onWakeTarget(id => notifications.push(store.getWakeTarget(id)!));
  t.after(() => subscription.dispose());

  assert.equal(store.check({ peek: true }).deliveryId, null);
  assert.equal(store.getWakeTarget('default')?.deliveryInDoubt, true);
  assert.equal(store.check({ mailboxId: 'empty' }).deliveryId, null);
  assert.equal(store.getWakeTarget('empty')?.lastWakeError, 'terminal_tab_pinned');
  assert.equal(store.getWakeTarget('empty')?.deliveryInDoubt, true);
  assert.deepEqual(notifications, []);

  const lease = store.check();
  assert.ok(lease.deliveryId);
  assert.equal(lease.redelivered, false);
  assert.equal(notifications.length, 1);
  assert.equal(notifications[0].deliveryInDoubt, undefined);
  assert.equal(notifications[0].lastWakeError, undefined);
  assert.equal(notifications[0].pendingWake, false);
  assert.equal(notifications[0].attemptCount, 0);
  assert.equal(notifications[0].earliestWakeAt, 0);

  store.enqueue([envelope('next')]);
  const newer = store.list().items.find(item => item.id === 'next')!;
  const rebound = store.upsertWakeTarget('default', { driverConfig: { destination: 'new' } });
  store.beginWakeDelivery('default', rebound.bindingRevision, { deliveredSequence: newer.sequence });
  const fenced = store.getWakeTarget('default');
  notifications.length = 0;
  assert.equal(store.check({ peek: true }).deliveryId, lease.deliveryId);
  assert.equal(store.getWakeTarget('default')?.deliveryInDoubt, true);
  assert.deepEqual(notifications, []);

  const redelivered = store.check();
  assert.equal(redelivered.deliveryId, lease.deliveryId);
  assert.equal(redelivered.redelivered, true);
  assert.equal(redelivered.newerQueuedCount, 1);
  assert.deepEqual(store.getWakeTarget('default'), fenced);
  assert.deepEqual(notifications, []);
  store.ack(lease.deliveryId!);
  assert.equal(store.getWakeTarget('default')?.deliveryInDoubt, true);
  assert.equal(store.getWakeTarget('default')?.pendingWake, false);
  assert.deepEqual(notifications, []);
  assert.deepEqual(store.check().items.map(item => item.id), ['next']);
  assert.equal(notifications.length, 1);
  assert.equal(notifications[0].deliveryInDoubt, undefined);
});

test('launch and retirement fences require operator reconciliation even after lease settlement', t => {
  const store = new MailboxStore(workspace(t).path);
  t.after(() => store.close());
  for (const mailboxId of ['launch', 'retirement']) {
    if (mailboxId === 'launch') store.beginWakeDelivery(mailboxId);
    else store.parkWakeDelivery(mailboxId, 'terminal_tab_pinned');
    store.enqueue([envelope(mailboxId)], { mailboxId });
    const lease = store.check({ mailboxId });
    assert.ok(lease.deliveryId);
    assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, true);
    if (mailboxId === 'launch') {
      assert.equal(store.getWakeTarget(mailboxId)?.pendingDelivery?.launch, true);
      assert.equal(store.getWakeTarget(mailboxId)?.pendingDelivery?.deliveredSequence, undefined);
    } else {
      assert.equal(store.getWakeTarget(mailboxId)?.pendingDelivery, undefined);
    }
    store.ack(lease.deliveryId, mailboxId);
    assert.equal(store.getWakeTarget(mailboxId)?.deliveryInDoubt, true);
    assert.equal(store.getWakeTarget(mailboxId)?.pendingWake, false);
    assert.deepEqual(store.clearWakeFence({ mailboxId }), { cleared: [mailboxId], woke: [] });
  }
});

test('SQLite v2 opens read-only without pending delivery metadata and upgrades on a writable open', t => {
  const initial = new MailboxStore(workspace(t).path);
  initial.enqueue([envelope('legacy')]);
  initial.parkWakeDelivery('default', 'legacy receipt unknown');
  initial.close();
  const raw = new DatabaseSync(initial.path);
  t.after(() => raw.close());
  raw.exec('ALTER TABLE wake_targets DROP COLUMN pending_delivery_json');
  const snapshot = MailboxStore.openReadOnly(initial.path)!;
  t.after(() => snapshot.close());
  assert.equal(snapshot.getWakeTarget('default')?.deliveryInDoubt, true);
  assert.equal(snapshot.getWakeTarget('default')?.pendingDelivery, undefined);
  const columns = () => raw.prepare("SELECT name FROM pragma_table_info('wake_targets')").all().map(row => row.name);
  assert.ok(!columns().includes('pending_delivery_json'));
  const store = new MailboxStore(initial.path);
  t.after(() => store.close());
  assert.ok(columns().includes('pending_delivery_json'));
  const checked = store.check();
  store.ack(checked.deliveryId!);
  assert.equal(store.getWakeTarget('default')?.lastWakeError, 'legacy receipt unknown');
  assert.deepEqual(store.clearWakeFence({ all: true }), { cleared: ['default'], woke: [] });
});

test('ack resets next-wave backoff and preserves fences unrelated to the acknowledged lease', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  t.after(() => store.close());
  const notifications: [string, number, number, number][] = [];
  const subscription = store.onWakeTarget(mailboxId => {
    const target = store.getWakeTarget(mailboxId)!;
    notifications.push([mailboxId, target.completedWaves, target.earliestWakeAt, target.attemptCount]);
  });
  t.after(() => subscription.dispose());

  for (const mailboxId of ['queued', 'pending', 'fenced', 'fenced-empty']) {
    store.enqueue([envelope(`${mailboxId}-first`)], { mailboxId });
    const lease = store.check({ mailboxId });
    if (mailboxId === 'queued' || mailboxId === 'fenced') store.enqueue([envelope(`${mailboxId}-next`)], { mailboxId });
    const before = store.upsertWakeTarget(mailboxId, {
      pendingWake: mailboxId === 'pending',
      earliestWakeAt: 30_000,
      attemptCount: 4,
      ...(mailboxId.startsWith('fenced') ? { deliveryInDoubt: true, lastWakeError: 'unconfirmed send' } : {}),
    });
    notifications.length = 0;
    store.ack(lease.deliveryId!, mailboxId);
    const next = store.getWakeTarget(mailboxId)!;
    if (before.deliveryInDoubt) {
      assert.deepEqual(next, { ...before, completedWaves: 1, pendingWake: false });
      assert.deepEqual(notifications, []);
    } else {
      assert.equal(next.completedWaves, 1);
      assert.equal(next.pendingWake, true);
      assert.deepEqual(notifications, [[mailboxId, 1, 0, 0]]);
    }

    if (mailboxId !== 'fenced') continue;
    const nextLease = store.check({ mailboxId });
    assert.ok(nextLease.deliveryId);
    store.parkWakeDelivery(mailboxId, 'unconfirmed next send');
    const nextWaveTarget = store.getWakeTarget(mailboxId);
    notifications.length = 0;
    assert.equal(store.ack(lease.deliveryId!, mailboxId).alreadyAcknowledged, true);
    assert.deepEqual(store.getWakeTarget(mailboxId), nextWaveTarget);
    assert.deepEqual(notifications, []);
  }
});

test('peek never mints a lease or mutates item state', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  store.enqueue([envelope('a')]);
  const peek = store.check({ peek: true });
  assert.equal(peek.deliveryId, null);
  assert.equal(peek.redelivered, false);
  assert.equal(peek.newerQueuedCount, 0);
  assert.deepEqual(peek.items.map(item => item.id), ['a']);
  assert.equal(peek.items[0].status, 'queued');
  const reopened = new MailboxStore(path);
  t.after(() => reopened.close());
  assert.equal(reopened.summarizeQueues().queues[0].activeLease, undefined);
  assert.equal(reopened.list().items[0].status, 'queued');

  const leased = store.check();
  const behind = store.check({ peek: true });
  assert.equal(behind.deliveryId, leased.deliveryId);
  assert.equal(behind.redelivered, true);
  store.enqueue([envelope('b')]);
  const withNewer = store.check({ peek: true });
  assert.deepEqual(withNewer.items.map(item => item.id), ['a']);
  assert.equal(withNewer.newerQueuedCount, 1);
  assert.equal(store.check().deliveryId, leased.deliveryId);
});

test('mailbox resolution is deterministic and logically isolated', t => {
  const { path } = workspace(t);
  const semantic = envelope('one', {
    semantic: {
      type: 'question',
      threadId: 'one',
      targetMailbox: 'stream:alerts',
      replyMailbox: 'worktree:main',
    },
  });
  assert.equal(resolveMailboxId(semantic, undefined, undefined, toMailboxTopicBinding({ executor: 'inbox' }).mode), 'stream:alerts');
  const payload = envelope('two', { payload: { mailbox: 'task:msg1' } });
  assert.equal(resolveMailboxId(payload), 'task:msg1');
  const both = envelope('three', {
    payload: { mailbox: 'payload:mailbox' },
    semantic: { type: 'message', threadId: 'three', targetMailbox: 'semantic:mailbox' },
  });
  assert.equal(resolveMailboxId(both), 'semantic:mailbox');
  assert.equal(
    resolveMailboxId(envelope('wave', { kind: 'alerts', payload: { streamKey: 'dev' } }), undefined, undefined, toMailboxTopicBinding({ executor: 'orca-wave' }).mode),
    'stream:dev',
  );
  assert.equal(resolveMailboxId(envelope('spawn'), undefined, undefined, toMailboxTopicBinding({ executor: 'orca-spawn' }).mode), 'task:spawn');
  assert.equal(resolveMailboxId(envelope('plain'), undefined, undefined, toMailboxTopicBinding({ executor: 'inbox' }).mode), 'default');
  assert.throws(
    () => resolveMailboxId(envelope('bad', { payload: { mailbox: 'bad\nid' } })),
    /Invalid payload mailbox/,
  );
  assert.throws(() => normalizeMailboxId('x'.repeat(257)), /Invalid mailbox id/);
  assert.throws(() => normalizeMailboxId(' padded '), /Invalid mailbox id/);

  const store = new MailboxStore(path);
  store.enqueue([envelope('shared')]);
  store.enqueue([envelope('shared')], { mailboxId: 'stream:alerts' });
  assert.equal(store.enqueue([envelope('shared')]).inserted.length, 0);
  assert.equal(store.check().items[0].mailboxId, 'default');
  assert.equal(store.check({ mailboxId: 'stream:alerts' }).items[0].mailboxId, 'stream:alerts');
  assert.equal(store.list({ mailboxId: 'stream:alerts' }).totalCount, 1);
  assert.equal(store.list({ mailboxId: 'default' }).totalCount, 1);
  assert.equal(store.list().totalCount, 2);
});

test('thread affinity outranks topic bindings while explicit session targets outrank both', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  store.recordOutboundEnvelope(
    envelope('origin-request', {
      semantic: { type: 'message', threadId: 'thread-affinity', replyMailbox: 'worktree:origin' },
    }),
    ['ed25519:' + 'b'.repeat(64)],
    'worktree:origin',
  );
  assert.equal(store.resolveThreadLocalMailbox('thread-affinity'), 'worktree:origin');
  assert.equal(store.resolveThreadLocalMailbox('thread-affinity', 'team'), 'worktree:origin');
  assert.equal(store.resolveThreadLocalMailbox('thread-affinity', 'other-network'), undefined);
  assert.equal(store.resolveThreadLocalMailbox('unknown-thread'), undefined);
  assert.equal(store.resolveThreadLocalMailbox(), undefined);
  const binding = { executor: 'orca-wave', mailboxId: 'stream:inbox' };
  // An explicit payload mailbox is a concrete destination and outranks the generic topic binding.
  assert.equal(
    resolveMailboxId(envelope('explicit-payload', { payload: { mailbox: 'task:custom' } }), toMailboxTopicBinding(binding), undefined, toMailboxTopicBinding({ executor: 'inbox' }).mode),
    'task:custom',
  );
  assert.equal(
    resolveMailboxId(envelope('thread-reply', { semantic: { type: 'message', threadId: 'thread-affinity' } }), toMailboxTopicBinding(binding), store.resolveThreadLocalMailbox('thread-affinity'), toMailboxTopicBinding({ executor: 'orca-wave' }).mode),
    'worktree:origin',
  );
  assert.equal(
    resolveMailboxId(envelope('control-reply', { semantic: { type: 'reply', threadId: 'thread-affinity' } }), toMailboxTopicBinding(binding), store.resolveThreadLocalMailbox('thread-affinity'), toMailboxTopicBinding({ executor: 'inbox' }).mode),
    'worktree:origin',
  );
  assert.equal(
    resolveMailboxId(envelope('explicit-session', {
        semantic: { type: 'message', threadId: 'thread-affinity', targetMailbox: 'worktree:explicit' },
      }), toMailboxTopicBinding(binding), 'worktree:origin', toMailboxTopicBinding({ executor: 'orca-wave' }).mode),
    'worktree:explicit',
  );
  assert.equal(
    resolveMailboxId(envelope('new-thread', {
        payload: { streamKey: 'inbox' },
        semantic: { type: 'question', threadId: 'new-thread', targetMailbox: 'default' },
      }), toMailboxTopicBinding(binding), undefined, toMailboxTopicBinding({ executor: 'inbox' }).mode),
    'stream:inbox',
  );
});

test('enqueue deduplicates per mailbox and sanitizes one-line wakeup hints', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  const first = store.enqueue([envelope('a')], { wakeupHint: '  line one\n\n  two   three  ' });
  assert.deepEqual(first, { inserted: ['a'], duplicateIds: [], mailboxIds: ['default'], envelopeMailboxes: { a: 'default' } });
  assert.deepEqual(store.enqueue([envelope('a')]), {
    inserted: [],
    duplicateIds: ['a'],
    mailboxIds: ['default'],
    envelopeMailboxes: { a: 'default' },
  });
  assert.deepEqual(store.enqueue([envelope('a')], { mailboxId: 'task:a' }).inserted, ['a']);
  assert.equal(
    store.list({ mailboxId: 'default' }).items[0].wakeupHint,
    'line one two three',
  );

  store.enqueue([envelope('long')], { wakeupHint: 'x'.repeat(500) });
  const long = store
    .list({ mailboxId: 'default' })
    .items.find(item => item.id === 'long')!;
  assert.equal(long.wakeupHint!.length, 120);

  const payloadHint = envelope('from-payload', { payload: { wakeupHint: 'payload\nhint' } });
  store.enqueue([payloadHint]);
  assert.equal(
    store
      .list({ mailboxId: 'default' })
      .items.find(item => item.id === 'from-payload')!.wakeupHint,
    'payload hint',
  );

  const subjectHint = envelope('from-subject', { subject: 'subject\nhint' });
  store.enqueue([subjectHint]);
  assert.equal(
    store
      .list({ mailboxId: 'default' })
      .items.find(item => item.id === 'from-subject')!.wakeupHint,
    'subject hint',
  );
});

test('check orders queued items by instant then insertion sequence', t => {
  const { path } = workspace(t);
  writeLegacyMailbox(path, {
    items: [
      legacyItem(envelope('older'), 0, 'default', { receivedAt: '2026-11-10T09:00:00+08:00' }),
      legacyItem(envelope('newer'), 1, 'default', { receivedAt: '2026-11-10T02:00:00Z' }),
      legacyItem(envelope('tie'), 2, 'default', { receivedAt: '2026-11-10T01:00:00Z' }),
    ],
  });
  const store = new MailboxStore(path);
  t.after(() => store.close());
  assert.deepEqual(
    store.check().items.map(item => item.id),
    ['older', 'tie', 'newer'],
  );
});

test('waitForMail resolves immediately, wakes on enqueue, times out and aborts', async t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  store.enqueue([envelope('ready')]);
  const immediate = await store.waitForMail({ timeoutMs: 1_000 });
  assert.equal(immediate.timedOut, false);
  assert.deepEqual(immediate.items.map(item => item.id), ['ready']);
  store.ack(immediate.deliveryId!);

  const waiter = store.waitForMail({ timeoutMs: 2_000 });
  setTimeout(() => store.enqueue([envelope('wake')]), 25);
  const woken = await waiter;
  assert.equal(woken.timedOut, false);
  assert.deepEqual(woken.items.map(item => item.id), ['wake']);
  store.ack(woken.deliveryId!);

  const empty = new MailboxStore(join(path, '..', 'empty-mailbox.json'));
  const timeout = await empty.waitForMail({ timeoutMs: 30 });
  assert.equal(timeout.timedOut, true);
  assert.equal(timeout.deliveryId, null);
  assert.deepEqual(timeout.items, []);

  const leaseStore = new MailboxStore(join(path, '..', 'abort-mailbox.json'));
  const controller = new AbortController();
  const aborted = leaseStore.waitForMail({ timeoutMs: 5_000, signal: controller.signal });
  setTimeout(() => controller.abort(), 15);
  await assert.rejects(aborted, error => error.name === 'AbortError' && /aborted/.test(error.message));
  leaseStore.enqueue([envelope('after-abort')]);
  assert.equal(leaseStore.check().items[0].id, 'after-abort');
});

test('peek wait reports queued mail without minting a lease', async t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  store.enqueue([envelope('peeked')]);
  const preview = await store.waitForMail({ peek: true, timeoutMs: 500 });
  assert.equal(preview.timedOut, false);
  assert.equal(preview.deliveryId, null);
  assert.deepEqual(preview.items.map(item => item.id), ['peeked']);
  assert.equal(store.list().items[0].status, 'queued');
});

test('wake targets coalesce, survive restarts, clear on lease and count completed waves', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  const created = store.upsertWakeTarget('default', { driver: 'orca-run', coalesceMs: 50, driverConfig: { runId: 'run_1' } });
  assert.equal(created.pendingWake, false);
  const before = Date.now();
  store.enqueue([envelope('a')], {
    wakeTarget: { driver: 'orca-terminal', driverConfig: { terminalHandle: 'term_1' } },
  });
  const pending = store.listPendingWakeTargets(before + 1_000);
  assert.equal(pending.length, 1);
  assert.equal(pending[0].driver, 'orca-terminal');
  assert.equal(pending[0].driverConfig?.runId, undefined); // Switching drivers clears incompatible config.
  assert.equal(pending[0].driverConfig?.terminalHandle, 'term_1');
  assert.equal(pending[0].pendingWake, true);
  assert.ok(pending[0].earliestWakeAt >= before + 50);
  assert.deepEqual(store.listPendingWakeTargets(before), []);

  const reopened = new MailboxStore(path);
  assert.equal(
    reopened.listPendingWakeTargets(Date.now() + 1_000)[0].driverConfig?.terminalHandle,
    'term_1',
  );

  const lease = reopened.check();
  assert.deepEqual(reopened.listPendingWakeTargets(Date.now() + 1_000), []);
  reopened.ack(lease.deliveryId!);
  assert.equal(reopened.upsertWakeTarget('default').completedWaves, 1);
  assert.equal(store.getWakeTarget('default')?.completedWaves, 1);
});

test('lowering coalescing releases pending wakes without shortening retry backoff', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  const before = Date.now();
  store.enqueue([envelope('initial')], { wakeTarget: { coalesceMs: 86_400_000 } });
  assert.ok(store.getWakeTarget('default')!.earliestWakeAt >= before + 86_400_000);
  assert.deepEqual(store.listPendingWakeTargets(Date.now()), []);
  store.upsertWakeTarget('default', { coalesceMs: 1000 });
  assert.ok(store.getWakeTarget('default')!.earliestWakeAt <= Date.now() + 1000);
  store.upsertWakeTarget('default', { coalesceMs: 0 });
  assert.equal(store.getWakeTarget('default')!.earliestWakeAt, 0);
  assert.equal(store.listPendingWakeTargets(Date.now()).length, 1);

  store.enqueue([envelope('large-window')], { wakeTarget: { coalesceMs: 86_400_000 } });
  assert.deepEqual(store.listPendingWakeTargets(Date.now()), []);
  store.enqueue([envelope('lower-window')], { wakeTarget: { coalesceMs: 0 } });
  assert.equal(store.listPendingWakeTargets(Date.now()).length, 1);

  const retryAt = Date.now() + 60_000;
  store.upsertWakeTarget('default', { attemptCount: 1, earliestWakeAt: retryAt, coalesceMs: 1000 });
  store.upsertWakeTarget('default', { coalesceMs: 0 });
  assert.equal(store.getWakeTarget('default')!.earliestWakeAt, retryAt);
  store.enqueue([envelope('retry-window')], { wakeTarget: { coalesceMs: 0 } });
  assert.equal(store.getWakeTarget('default')!.earliestWakeAt, retryAt);
  assert.deepEqual(store.listPendingWakeTargets(Date.now()), []);
  store.upsertWakeTarget('default', { attemptCount: 0, coalesceMs: 0, earliestWakeAt: retryAt });
  assert.equal(store.getWakeTarget('default')!.earliestWakeAt, retryAt);
});

test('thread routes reverse-route replies and track settlement on both directions', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  const question = envelope('msg_1', {
    semantic: {
      type: 'question',
      threadId: 'msg_1',
      targetMailbox: 'task:msg_1',
      replyMailbox: 'worktree:main',
    },
  });
  const inbound = store.recordInboundEnvelope(question, 'task:msg_1');
  assert.equal(inbound.direction, 'inbound');
  assert.equal(inbound.localMailbox, 'task:msg_1');
  assert.deepEqual(store.resolveReplyTarget('msg_1'), {
    threadId: 'msg_1',
    messageId: 'msg_1',
    peerNodeId: question.from.nodeId,
    networkId: 'team',
    targetMailbox: 'worktree:main',
    localMailbox: 'task:msg_1',
    traceId: 'msg_1',
    kind: 'triage',
    subject: 'msg_1',
  });

  const reply = envelope('msg_2', {
    semantic: { type: 'reply', threadId: 'msg_1', targetMailbox: 'worktree:main' },
  });
  store.recordInboundEnvelope(reply, 'worktree:main');
  assert.equal(store.getThread('msg_1')!.state, 'replied');
  assert.equal(store.getThread('msg_2')!.direction, 'inbound');

  const settle = envelope('msg_3', {
    semantic: { type: 'settle', threadId: 'msg_1', outcome: 'succeeded' },
    payload: { summary: 'verified and merged' },
  });
  store.recordInboundEnvelope(settle, 'worktree:main');
  const settledThread = store.getThread('msg_1')!;
  assert.equal(settledThread.state, 'settled');
  assert.equal(settledThread.settlement!.outcome, 'succeeded');
  assert.equal(settledThread.settlement!.summary, 'verified and merged');

  const outbound = envelope('out_1', {
    semantic: { type: 'question', threadId: 'out_1', replyMailbox: 'worktree:main' },
  });
  const recorded = store.recordOutboundEnvelope(
    outbound,
    ['ed25519:' + 'b'.repeat(64), 'ed25519:' + 'b'.repeat(64)],
    'stream:main',
  );
  assert.equal(recorded.direction, 'outbound');
  assert.deepEqual(recorded.peerNodeIds, ['ed25519:' + 'b'.repeat(64)]);
  assert.equal(store.getThread('out_1')!.state, 'open');
  store.recordInboundEnvelope(
    envelope('out_2', { semantic: { type: 'reply', threadId: 'out_1' } }),
    'stream:main',
  );
  assert.equal(store.getThread('out_1')!.state, 'replied');
  assert.equal(new MailboxStore(path).getThread('out_1')!.state, 'replied');
  assert.equal(store.getThread('missing'), undefined);
  assert.throws(() => store.getThread(''), /Invalid thread reference/);
});

test('pruneOutboundThreadRecord removes only orphan outbound legs and recomputes the thread', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  const question = envelope('msg_1', {
    semantic: { type: 'question', threadId: 'msg_1', replyMailbox: 'worktree:main' },
  });
  store.recordInboundEnvelope(question, 'task:msg_1');
  const reply = envelope('msg_2', {
    semantic: { type: 'reply', threadId: 'msg_1', replyMailbox: 'worktree:main' },
  });
  store.recordOutboundEnvelope(reply, ['ed25519:' + 'b'.repeat(64)], 'worktree:main');
  assert.equal(store.getThread('msg_1')!.state, 'replied');

  const pruned = store.pruneOutboundThreadRecord('msg_2')!;
  assert.equal(pruned.threadId, 'msg_1');
  assert.equal(pruned.remainingCount, 1);
  assert.equal(pruned.state, 'open');
  assert.equal(pruned.settlement, undefined);
  assert.equal(pruned.pruned.direction, 'outbound');
  assert.equal(pruned.pruned.messageId, 'msg_2');
  assert.equal(store.listThreadRecords('msg_1').length, 1);
  assert.equal(store.getThread('msg_1')!.state, 'open');
  assert.equal(store.getThread('msg_1')!.settlement, undefined);

  // Pruning an absent outbound leg is a no-op, but an inbound leg is never prunable.
  assert.equal(store.pruneOutboundThreadRecord('msg_2'), undefined);
  assert.throws(
    () => store.pruneOutboundThreadRecord('msg_1'),
    /Cannot prune inbound thread record/,
  );
  assert.throws(() => store.pruneOutboundThreadRecord(''), /Invalid message id/);
  assert.equal(
    store.getThread('msg_1')!.direction,
    'inbound',
    'a refused inbound prune leaves the record intact',
  );
});

test('pruneOutboundThreadRecord clears a stale settlement the removed leg introduced', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  store.recordInboundEnvelope(
    envelope('root', { semantic: { type: 'question', threadId: 'root' } }),
    'default',
  );
  store.recordOutboundEnvelope(
    envelope('done', {
      semantic: { type: 'settle', threadId: 'root', outcome: 'succeeded' },
      payload: { summary: 'settled before the send failed' },
    }),
    ['ed25519:' + 'b'.repeat(64)],
  );
  assert.equal(store.getThread('root')!.state, 'settled');
  assert.equal(store.getThread('root')!.settlement?.outcome, 'succeeded');

  const pruned = store.pruneOutboundThreadRecord('done')!;
  assert.equal(pruned.state, 'open');
  assert.equal(pruned.settlement, undefined);
  assert.equal(store.listThreadRecords('root').length, 1);
  const [remaining] = store.listThreadRecords('root');
  assert.equal(remaining.state, 'open');
  assert.equal(remaining.settlement, undefined);
  assert.equal(store.getThread('root')!.state, 'open');
  assert.equal(store.getThread('root')!.settlement, undefined);
});

test('legacy inbox migrates once into the default mailbox without data loss', t => {
  const { root, path } = workspace(t);
  const legacyPath = join(root, 'inbox.json');
  const readAt = '2026-11-10T09:00:00.000Z';
  writeFileSync(
    legacyPath,
    JSON.stringify({
      schema: 'the-dealer-inbox/v1',
      items: [
        {
          id: 'unread',
          networkId: 'team',
          topic: 'triage',
          priority: 'high',
          from: { nodeId: 'ed25519:' + 'a'.repeat(64), member: 'alice', nodeName: 'laptop' },
          subject: 'Needs triage',
          body: 'body',
          payload: { keep: true },
          attachments: [
            { name: 'report', mimeType: 'text/plain', sizeBytes: 4, blake3Hash: 'hash', localPath: '/verified/report' },
          ],
          createdAt: '2026-11-10T08:00:00.000Z',
          receivedAt: '2026-11-10T08:00:01.000Z',
          status: 'unread',
        },
        {
          id: 'read',
          networkId: 'team',
          topic: 'triage',
          priority: 'normal',
          from: { nodeId: 'ed25519:' + 'b'.repeat(64), member: 'bob', nodeName: 'desktop' },
          subject: 'Already read',
          body: 'body',
          payload: {},
          attachments: [],
          createdAt: '2026-11-10T07:00:00.000Z',
          receivedAt: '2026-11-10T07:00:01.000Z',
          status: 'read',
          readAt,
        },
      ],
    }),
  );
  const store = new MailboxStore(path, { legacyInboxPath: legacyPath });
  assert.equal(existsSync(legacyPath), false);
  assert.equal(existsSync(`${legacyPath}.migrated`), true);
  const all = store.list({ includeAcked: true });
  assert.equal(all.totalCount, 2);
  assert.equal(all.ackedCount, 1);
  assert.equal(all.queuedCount, 1);
  const queued = all.items.find(item => item.id === 'unread')!;
  assert.equal(queued.mailboxId, 'default');
  assert.equal(queued.status, 'queued');
  assert.equal(queued.wakeupHint, 'Needs triage');
  assert.deepEqual(queued.envelope.payload, {
    keep: true,
    localAttachments: ['/verified/report'],
  });
  assert.deepEqual(queued.envelope.attachments.map(attachment => attachment.name), ['report']);
  const acked = all.items.find(item => item.id === 'read')!;
  assert.equal(acked.status, 'acked');
  assert.equal(acked.ackedAt, readAt);
  assert.equal(statSync(store.path).mode & 0o777, 0o600);

  const second = new MailboxStore(path, { legacyInboxPath: legacyPath });
  assert.equal(second.list({ includeAcked: true }).totalCount, 2);
  assert.equal(existsSync(`${legacyPath}.migrated`), true);
});

test('invalid legacy and persisted provenance fails closed and a repaired import can be retried', t => {
  const { root, path } = workspace(t);
  for (const invalid of ['{', '{}', '{"schema":"the-dealer-mailbox/v1","items":[{}]}']) {
    writeFileSync(path, invalid);
    assert.throws(() => new MailboxStore(path), /Invalid mailbox store/);
    assert.equal(readFileSync(path, 'utf8'), invalid);
  }
  const original = envelope('signed');
  const projected = { ...original, body: 'execution projection' };
  for (const invalid of [{ ...envelope('signed'), payload: null }, envelope('wrong-id')]) {
    writeLegacyMailbox(path, { items: [legacyItem(projected, 0, 'default', { signedEnvelope: invalid })] });
    assert.throws(() => new MailboxStore(path), /Invalid mailbox store/);
  }
  writeLegacyMailbox(path, { schema: 'the-dealer-mailbox/v1' });
  const store = new MailboxStore(path);
  t.after(() => store.close());
  assert.equal(store.list().totalCount, 0);

  store.enqueue([projected], { signedEnvelopes: { signed: original } });
  original.body = 'changed after enqueue';
  const reopened = new MailboxStore(path);
  t.after(() => reopened.close());
  const valid = reopened.list();
  assert.equal(valid.items[0].signedEnvelope?.body, 'body');
  assert.throws(() => store.enqueue([envelope('other')], {
    signedEnvelopes: { other: envelope('mismatched') },
  }), /Invalid mailbox store/);
  assert.deepEqual(reopened.list(), valid, 'invalid provenance must not mutate the ledger');
  const db = new DatabaseSync(store.path);
  try {
    db.prepare('UPDATE items SET signed_envelope_json = ? WHERE id = ?').run('{', 'signed');
    assert.throws(() => store.list(), /Invalid mailbox store/);
  } finally {
    db.close();
  }

  const badLegacy = join(root, 'bad-inbox.json');
  writeFileSync(badLegacy, '{');
  assert.throws(
    () => new MailboxStore(join(root, 'fresh.json'), { legacyInboxPath: badLegacy }),
    /Invalid inbox store/,
  );
  assert.equal(existsSync(badLegacy), true);
});

test('spawn bindings resolve inbound task identity without changing outbound bound mailboxes', () => {
  // Thread reverse routes must name the same task mailbox the spawn executor commits.
  for (const executor of ['orca-spawn', 'orca', 'codex', 'codex-cli', 'claude-code', 'claude-app', 'chatgpt-app', 'antigravity', 'antigravity-cli', 'antigravity-app', 'agent-pty']) {
    const binding = { executor, mode: 'spawn' as const };
    const message = envelope('bound-spawn');
    assert.equal(resolveMailboxId(message, toMailboxTopicBinding(binding), undefined, toMailboxTopicBinding({ executor: executor }).mode), 'task:bound-spawn', executor);
    assert.equal(resolveBoundMailboxId(message.kind, toMailboxTopicBinding(binding)), 'default', 'outbound binding has no stream reply mailbox');
    assert.equal(resolveMailboxId(message, toMailboxTopicBinding({ ...binding, mailboxId: 'explicit' }), undefined, toMailboxTopicBinding({ executor: executor }).mode), 'explicit');
    assert.equal(resolveMailboxId(message, toMailboxTopicBinding(binding), 'task:existing', toMailboxTopicBinding({ executor: executor }).mode), 'task:existing');
  }
});

test('v1 wake targets, leases and threads migrate losslessly on first open', async t => {
  const { path, root } = workspace(t);
  const base = { coalesceMs: 12, completedWaves: 3, pendingWake: true, earliestWakeAt: 1234, attemptCount: 2, wakeupPrefix: 'prefix', lastWakeError: 'unconfirmed' };
  const legacy = {
    passive: { ...base, mailboxId: 'passive', mode: 'passive' },
    residual: { ...base, mailboxId: 'residual', mode: 'passive', workspacePath: '/tmp/ws', interactiveCommand: 'codex' },
    host: { ...base, mailboxId: 'host', mode: 'passive', hostAgent: 'claude-code', sessionId: 's', conversationMode: 'fixed' },
    terminal: { ...base, mailboxId: 'terminal', mode: 'orca-terminal', terminalHandle: 'h', workspacePath: '/workspace', agent: 'codex', rotateAfterWaves: 4, deliveryInDoubt: true },
    run: { ...base, mailboxId: 'run', mode: 'orca-run', runId: 'r', worktreeId: 'w', futureOption: { values: [1, null, true] } },
  };
  const seed = new MailboxStore(join(root, 'seed.db'));
  const message = envelope('preserved');
  seed.enqueue([message]);
  seed.recordInboundEnvelope(message, 'default');
  const lease = seed.check();
  const original = {
    items: lease.items,
    mailboxes: {
      default: {
        mailboxId: 'default', ackedLeaseIds: [],
        outstanding: {
          leaseId: lease.deliveryId, mailboxId: 'default', itemIds: [message.id],
          createdAt: lease.items[0].leasedAt, wakeCount: 0,
        },
      },
    },
    threads: { 'inbound:preserved': seed.getThread(message.id) },
  };
  seed.close();
  writeLegacyMailbox(path, { ...original, schema: 'the-dealer-mailbox/v1', wakeTargets: legacy });
  const source = readFileSync(path, 'utf8');
  const store = new MailboxStore(path);
  assert.equal(store.getWakeTarget('passive')?.driver, 'passive');
  assert.equal(store.getWakeTarget('passive')?.driverConfig, undefined);
  assert.equal(store.getWakeTarget('host')?.driver, 'agent-host');
  assert.deepEqual(store.getWakeTarget('host')?.driverConfig, { hostAgent: 'claude-code', sessionId: 's', conversationMode: 'fixed' });
  assert.deepEqual(store.getWakeTarget('terminal'), { ...base, mailboxId: 'terminal', driver: 'orca-terminal', rotateAfterWaves: 4, deliveryInDoubt: true, driverConfig: { terminalHandle: 'h', workspacePath: '/workspace', agent: 'codex' } });
  assert.deepEqual(store.getWakeTarget('run')?.driverConfig, { runId: 'r', worktreeId: 'w', futureOption: { values: [1, null, true] } });
  assert.equal(existsSync(path), false);
  assert.equal(readFileSync(`${path}.v2-migrated`, 'utf8'), source);
  assert.equal(statSync(`${path}.v2-migrated`).mode & 0o777, 0o400);
  assert.deepEqual(store.list().items, original.items);
  assert.equal(store.resolveLeaseMailbox(lease.deliveryId!), 'default');
  assert.deepEqual(store.getThread(message.id), original.threads['inbound:preserved']);
  assert.equal(store.getWakeTarget('residual')?.driver, 'passive');
  assert.deepEqual(store.getWakeTarget('residual')?.driverConfig, { workspacePath: '/tmp/ws', interactiveCommand: 'codex' });
  const wakeups = new WakeupRedriveService({ store, drivers: [{
    name: 'mock-session', deliver: async () => ({ kind: 'noop', reason: 'unused' }),
    resolveSessionTarget: id => id === 'residual' ? { driver: 'mock-session' } : undefined,
  }] });
  t.after(async () => { await wakeups.stop(); store.close(); });
  assert.equal((await wakeups.resolveSessionWakeTarget('residual'))?.driver, 'mock-session');
  assert.equal((await wakeups.flushMailbox('residual', { force: true })).woke, true);
  assert.equal(store.getWakeTarget('residual')?.pendingWake, false);
  store.upsertWakeTarget('passive', { pendingWake: false });
  const reopened = new MailboxStore(path);
  t.after(() => reopened.close());
  assert.equal(reopened.check({ peek: true }).deliveryId, lease.deliveryId);
  assert.deepEqual(reopened.getWakeTarget('terminal'), store.getWakeTarget('terminal'));
  assert.deepEqual(reopened.getWakeTarget('host'), store.getWakeTarget('host'));
  const badV2 = join(root, 'invalid-v2.json');
  writeLegacyMailbox(badV2, { wakeTargets: { run: { ...store.getWakeTarget('run'), unknown: 'reject' } } });
  assert.throws(() => new MailboxStore(badV2), /Invalid mailbox store/);
});

test('opaque driver configuration merges deletions, clears on driver switch, and rejects non-JSON values', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  const input = { nested: { keep: [true, null, 2] }, remove: 'value' };
  store.upsertWakeTarget('box', { driver: 'mock:one', driverConfig: input });
  input.nested.keep.push(false);
  store.upsertWakeTarget('box', { driverConfig: { remove: undefined, added: 'new' } });
  assert.deepEqual(new MailboxStore(path).getWakeTarget('box')?.driverConfig, { nested: { keep: [true, null, 2] }, added: 'new' });
  for (const value of [NaN, Infinity, { nested: undefined }, new Date(), () => {}]) {
    assert.throws(() => store.upsertWakeTarget('box', { driverConfig: { invalid: value } }));
  }
  for (const driver of ['', ' spaced', 'trailing ', 'a'.repeat(65), 'bad/driver']) {
    assert.throws(() => store.upsertWakeTarget('box', { driver }));
  }
  assert.throws(() => store.upsertWakeTarget('box', { staleField: true } as never));
  store.upsertWakeTarget('box', { driver: 'mock:two', driverConfig: { fresh: true } });
  assert.deepEqual(store.getWakeTarget('box')?.driverConfig, { fresh: true });
  store.upsertWakeTarget('box', { driver: 'mock:three' });
  assert.equal(store.getWakeTarget('box')?.driverConfig, undefined);
  store.upsertWakeTarget('box', { driverConfig: { fresh: true } });
  store.upsertWakeTarget('box', { driverConfig: undefined });
  assert.equal(store.getWakeTarget('box')?.driverConfig, undefined);
});

test('generic session pinning atomically binds delivered threads and preserves existing session fences', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  const first = envelope('first', { semantic: { type: 'message', threadId: 'first' } });
  const newer = envelope('newer', { semantic: { type: 'message', threadId: 'newer' } });
  const queued = envelope('queued', { semantic: { type: 'message', threadId: first.id } });
  store.enqueue([first], { mailboxId: 'stream:test', wakeTarget: { driver: 'mock', rotateAfterWaves: 2, wakeupPrefix: 'check --mailbox stream:test', driverConfig: { destination: 'next' } } });
  store.recordInboundEnvelope(first, 'stream:test');
  store.upsertWakeTarget('session:one', { driver: 'mock', completedWaves: 7, pendingWake: true, deliveryInDoubt: true, lastWakeError: 'unknown prior send' });
  const observed = store.check({ mailboxId: 'stream:test', peek: true }).items[0].sequence;
  const fenced = store.beginWakeDelivery('stream:test');
  assert.equal(store.pinSessionMailbox('stream:test', 'terminal:fresh'), 'terminal:fresh');
  assert.equal(store.getWakeTarget('terminal:fresh')?.deliveryInDoubt, undefined);
  assert.equal(store.getWakeTarget('terminal:fresh')?.lastWakeError, undefined);
  store.enqueue([newer], { mailboxId: 'stream:test' });
  store.recordInboundEnvelope(newer, 'stream:test');
  store.recordInboundEnvelope(queued, 'stream:test', { committed: false });
  store.completeWakeDelivery('stream:test', observed, {}, { sessionMailboxId: 'session:one', driverConfig: { destination: 'one' } }, undefined, fenced?.pendingDelivery?.deliveryToken);
  assert.equal(store.getWakeTarget('stream:test')?.pendingWake, true);
  assert.equal(store.resolveThreadLocalMailbox('first'), 'session:one');
  assert.equal(store.resolveThreadLocalMailbox('newer'), 'stream:test');
  assert.equal(store.getInboundThreadRecord(first.id, first.networkId)?.mailboxCommitted, true);
  assert.equal(store.getInboundThreadRecord(queued.id, queued.networkId)?.localMailbox, 'stream:test');
  assert.equal(store.getInboundThreadRecord(queued.id, queued.networkId)?.mailboxCommitted, false);
  const pinned = new MailboxStore(path).getWakeTarget('session:one')!;
  assert.equal(pinned.rotateAfterWaves, undefined);
  assert.equal(pinned.completedWaves, 7);
  assert.equal(pinned.deliveryInDoubt, true);
  assert.equal(pinned.pendingWake, true);
  assert.equal(pinned.lastWakeError, 'unknown prior send');
  assert.equal(pinned.wakeupPrefix, 'check --mailbox session:one');
  assert.equal(store.pinSessionMailbox('default', 'session:ignored'), 'default');
  assert.equal(store.getWakeTarget('session:ignored'), undefined);
});

test('a proposed spawn reuses a committed thread without changing its wake target', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  const root = envelope('root');
  const followup = envelope('followup', { semantic: { type: 'message', threadId: root.id } });
  const original = store.enqueue([root], { mailboxId: 'task:root', proposedSpawn: true, wakeTarget: { driver: 'owner' } });
  const concurrent = new MailboxStore(path).enqueue([followup], {
    mailboxId: 'task:followup', proposedSpawn: true, wakeTarget: { driver: 'redundant' },
  });
  assert.equal(original.claimedSpawn, true);
  assert.equal(concurrent.claimedSpawn, false);
  assert.deepEqual(concurrent.envelopeMailboxes, { followup: 'task:root' });
  assert.equal(store.getWakeTarget('task:root')?.driver, 'owner');
  assert.equal(store.getWakeTarget('task:followup'), undefined);
  const wave = envelope('wave', { semantic: { type: 'message', threadId: root.id, targetMailbox: 'default' } });
  assert.deepEqual(store.enqueue([wave], {
    mailboxId: 'stream:requests', wakeTarget: { driver: 'wave' },
  }).envelopeMailboxes, { wave: 'task:root' });
  assert.equal(store.getWakeTarget('stream:requests'), undefined);
  assert.equal(store.getWakeTarget('task:root')?.driver, 'owner');
});

test('legacy v2 inbound routes follow the stored delivery despite an unrelated wake target', t => {
  const { path, root } = workspace(t);
  const seed = new MailboxStore(join(root, 'seed.db'));
  const stale = envelope('stale');
  const history = envelope('history');
  const target = seed.upsertWakeTarget('stream:requests', { driver: 'local' });
  const oldLeg = seed.recordInboundEnvelope(stale, 'stream:requests');
  const historyLeg = seed.recordInboundEnvelope(history, 'history-hint');
  seed.close();
  writeLegacyMailbox(path, {
    items: [legacyItem(stale, 0, 'task:root', { status: 'acked' })],
    wakeTargets: { [target.mailboxId]: target },
    threads: {
      'inbound:stale': { ...oldLeg, mailboxCommitted: undefined },
      'inbound:history': { ...historyLeg, mailboxCommitted: undefined },
    },
  });

  const reloaded = new MailboxStore(path);
  t.after(() => reloaded.close());
  assert.equal(reloaded.resolveThreadLocalMailbox(stale.id, stale.networkId), 'task:root');
  assert.equal(reloaded.resolveThreadLocalMailbox(history.id, history.networkId), undefined);
  assert.equal(reloaded.getThread(history.id)?.localMailbox, 'history-hint');
  assert.equal(reloaded.getThread(history.id)?.mailboxCommitted, false);
});

for (const early of ['terminal:early', 'session:one']) test(`an upgraded legacy rotating thread retains ${early} through subsequent rotation`, t => {
  const { path, root } = workspace(t);
  const store = new MailboxStore(join(root, 'seed.db'));
  const stream = 'stream:requests';
  const first = envelope('first');
  store.enqueue([first], { mailboxId: stream, wakeTarget: { driver: 'orca-terminal', rotateAfterWaves: 1 } });
  const firstDelivery = store.check({ mailboxId: stream });
  store.completeWakeDelivery(stream, firstDelivery.items[0].sequence, {}, { sessionMailboxId: early });
  store.ack(firstDelivery.deliveryId!, stream);
  writeLegacyMailbox(path, {
    items: store.list({ includeAcked: true }).items,
    wakeTargets: Object.fromEntries(store.listWakeTargets().map(target => [target.mailboxId, target])),
    threads: { 'inbound:first': { ...store.getThread(first.id), mailboxCommitted: undefined } },
  });
  store.close();

  const upgraded = new MailboxStore(path);
  t.after(() => upgraded.close());
  assert.equal(upgraded.resolveThreadLocalMailbox(first.id, first.networkId), early);
  const next = envelope('next');
  upgraded.enqueue([next], { mailboxId: stream });
  const nextDelivery = upgraded.check({ mailboxId: stream });
  upgraded.completeWakeDelivery(stream, nextDelivery.items[0].sequence, {}, { sessionMailboxId: 'terminal:later' });
  assert.equal(upgraded.resolveThreadLocalMailbox(first.id, first.networkId), early);
  assert.equal(upgraded.resolveThreadLocalMailbox(next.id, next.networkId), 'terminal:later');
});

test('reply lookup trusts a stored outbound semantic address over a legacy mailbox hint', t => {
  const { path, root } = workspace(t);
  const seed = new MailboxStore(join(root, 'seed.db'));
  const explicit = envelope('explicit', { semantic: { type: 'message', threadId: 'explicit', targetMailbox: 'task:peer' } });
  const hint = envelope('hint', { payload: { mailbox: 'wrong-hint' } });
  const first = seed.recordOutboundEnvelope(explicit, [explicit.from.nodeId]);
  const second = seed.recordOutboundEnvelope(hint, [hint.from.nodeId]);
  seed.close();
  writeLegacyMailbox(path, {
    threads: {
      'outbound:explicit': { ...first, peerReplyMailbox: 'wrong-hint' },
      'outbound:hint': { ...second, peerReplyMailbox: 'wrong-hint' },
    },
  });
  const store = new MailboxStore(path);
  t.after(() => store.close());
  assert.equal(store.resolveReplyTarget(explicit.id, explicit.networkId)?.targetMailbox, 'task:peer');
  assert.equal(store.resolveReplyTarget(hint.id, hint.networkId)?.targetMailbox, 'default');
});

test('resolveReplyTarget isolates targetMailbox by peerNodeId and ignores multicast or unresolved outbound legs', t => {
  const { path } = workspace(t);
  const store = new MailboxStore(path);
  t.after(() => store.close());

  const peerA = { nodeId: `ed25519:${'1'.repeat(64)}`, member: 'fourier', nodeName: 'fourier-mac' };
  const peerB = { nodeId: `ed25519:${'2'.repeat(64)}`, member: 'alice', nodeName: 'alice-mac' };
  const peerC = { nodeId: `ed25519:${'3'.repeat(64)}`, member: 'homyang', nodeName: 'homyang-codex' };
  const threadId = 'thread-multi-peer';

  // M1 from peerA advertises worktree:fourier; M_stream from peerB advertises stream:collab.request.v4;
  // M2 from peerC carries no replyMailbox.
  store.recordInboundEnvelope(
    envelope('m1', {
      from: peerA,
      semantic: { type: 'message', threadId, replyMailbox: 'worktree:fourier' },
    }),
    'worktree:local',
  );
  store.recordInboundEnvelope(
    envelope('m_stream', {
      from: peerB,
      semantic: { type: 'message', threadId, replyMailbox: 'stream:collab.request.v4' },
    }),
    'worktree:local',
  );
  store.recordInboundEnvelope(
    envelope('m2', {
      from: peerC,
      semantic: { type: 'message', threadId },
    }),
    'worktree:local',
  );

  // Scoped lookups return each peer's own mailbox and never cross-borrow.
  assert.equal(store.resolveReplyTarget(threadId, 'team', peerA.nodeId)?.targetMailbox, 'worktree:fourier');
  assert.equal(store.resolveReplyTarget(threadId, 'team', peerA.nodeId)?.peerNodeId, peerA.nodeId);
  assert.equal(store.resolveReplyTarget(threadId, 'team', peerA.nodeId)?.localMailbox, 'worktree:local');

  assert.equal(store.resolveReplyTarget(threadId, 'team', peerB.nodeId)?.targetMailbox, 'stream:collab.request.v4');
  assert.equal(store.resolveReplyTarget(threadId, 'team', peerB.nodeId)?.peerNodeId, peerB.nodeId);

  assert.equal(store.resolveReplyTarget(threadId, 'team', peerC.nodeId)?.targetMailbox, 'default');
  assert.equal(store.resolveReplyTarget(threadId, 'team', peerC.nodeId)?.peerNodeId, peerC.nodeId);
  assert.equal(store.resolveReplyTarget(threadId, 'team', peerC.nodeId)?.localMailbox, 'worktree:local');

  // Replying directly to M2 (from peerC with no replyMailbox) must NOT borrow M1's worktree or M_stream's stream.
  const replyM2 = store.resolveReplyTarget('m2', 'team')!;
  assert.equal(replyM2.peerNodeId, peerC.nodeId);
  assert.equal(replyM2.targetMailbox, 'default');
  assert.equal(replyM2.localMailbox, 'worktree:local');

  // Multicast outbound record (peerNodeIds.length > 1) must never act as a single-peer mailbox route.
  const multiThread = 'thread-multicast-outbound';
  store.recordOutboundEnvelope(
    envelope('out-multi', {
      semantic: { type: 'message', threadId: multiThread, targetMailbox: 'worktree:leaked' },
    }),
    [peerA.nodeId, peerC.nodeId],
    'worktree:local',
  );
  assert.equal(store.resolveReplyTarget(multiThread, 'team', peerA.nodeId)?.targetMailbox, 'default');
  assert.equal(store.resolveReplyTarget(multiThread, 'team', peerC.nodeId)?.targetMailbox, 'default');
  assert.equal(store.resolveReplyTarget(multiThread, 'team')?.targetMailbox, 'default');

  // Unresolved outbound record (peerNodeIds = []) never supplies a targetMailbox for a concrete peer.
  const unresolvedThread = 'thread-unresolved-outbound';
  store.recordOutboundEnvelope(
    envelope('out-unresolved', {
      semantic: { type: 'message', threadId: unresolvedThread, targetMailbox: 'worktree:unresolved' },
    }),
    [],
    'worktree:local',
  );
  assert.equal(store.resolveReplyTarget(unresolvedThread, 'team', peerA.nodeId)?.targetMailbox, 'default');

  // Invalid peerNodeId throws.
  assert.throws(() => store.resolveReplyTarget(threadId, 'team', ''), /Invalid peer node id/);
});
