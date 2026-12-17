import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

const NOON = Date.UTC(2027, 0, 5, 12);
const MIDNIGHT = Date.UTC(2027, 0, 6);

// Queue with a recording publisher. `behavior` can throw or wait, per job.
function setup({ dailyLimit = 10, behavior = async () => {} } = {}) {
  const published = [];
  const queue = createQueue({
    dailyLimit,
    publish: async job => {
      published.push(job.requestId);
      await behavior(job);
    },
  });
  const add = (requestId, { workspaceId = 'a', scheduledAt = NOON, destination = 'channel' } = {}) =>
    queue.enqueue({ workspaceId, requestId, destination, scheduledAt });
  const row = requestId => queue.list().find(job => job.requestId === requestId);
  return { queue, published, add, row };
}

function gate() {
  let open;
  const opened = new Promise(resolve => {
    open = resolve;
  });
  return { open, opened };
}

test('two workspaces can reuse the same requestId', () => {
  const { queue, add } = setup();
  const a = add('r1', { workspaceId: 'a' });
  const b = add('r1', { workspaceId: 'b' });
  assert.notEqual(a.id, b.id);
  assert.equal(queue.list().length, 2);
});

test('a replay returns the original row, even after sent or cancelled', async () => {
  const { queue, published, add } = setup();
  const sent = add('sent');
  await queue.processDue(NOON);
  const cancelled = add('cancelled');
  queue.cancel(cancelled.id);

  const change = { destination: 'other', scheduledAt: NOON + 1 };
  for (const [original, status] of [[sent, 'sent'], [cancelled, 'cancelled']]) {
    const replay = add(original.requestId, change);
    assert.equal(replay.id, original.id);
    assert.equal(replay.status, status);
    assert.equal(replay.destination, 'channel');
    assert.equal(replay.scheduledAt, NOON);
  }
  await queue.processDue(NOON + 1);
  assert.deepEqual(published, ['sent']);
});

test('a job is due exactly at now, and not one millisecond earlier', async () => {
  const { queue, published, add } = setup();
  add('r1');
  await queue.processDue(NOON - 1);
  assert.deepEqual(published, []);
  await queue.processDue(NOON);
  assert.deepEqual(published, ['r1']);
});

test('jobs run by scheduled time, then enqueue order', async () => {
  const { queue, published, add } = setup();
  add('late');
  add('early-1', { scheduledAt: NOON - 5 });
  add('early-2', { scheduledAt: NOON - 5 });
  await queue.processDue(NOON);
  assert.deepEqual(published, ['early-1', 'early-2', 'late']);
});

test('a cancelled job never reaches the publisher', async () => {
  const { queue, published, add, row } = setup();
  assert.equal(queue.cancel(add('r1').id), true);
  // Past the due time, so only the cancellation can keep it from publishing.
  await queue.processDue(NOON + 1);
  assert.deepEqual(published, []);
  assert.equal(row('r1').status, 'cancelled');
});

test('the daily limit is per workspace, and a full one does not block others', async () => {
  const { queue, published, add, row } = setup({ dailyLimit: 1 });
  add('a1');
  add('a2');
  add('b1', { workspaceId: 'b' });
  await queue.processDue(NOON);
  assert.deepEqual(published, ['a1', 'b1']);
  assert.equal(row('a2').status, 'queued');
  assert.equal(row('a2').attempts, 0);
});

test('quota resets at UTC midnight, using now as the sent time', async () => {
  const { queue, published, add, row } = setup({ dailyLimit: 1 });
  add('r1');
  add('r2');
  await queue.processDue(MIDNIGHT - 1);
  assert.deepEqual(published, ['r1']);
  await queue.processDue(MIDNIGHT);
  assert.deepEqual(published, ['r1', 'r2']);
  assert.equal(row('r2').sentAt, MIDNIGHT);
});

test('a rejection does not stop the pass, reject the call or use quota', async () => {
  const { queue, published, add, row } = setup({
    dailyLimit: 1,
    behavior: async job => {
      if (job.requestId === 'bad') throw new Error('boom');
    },
  });
  add('bad');
  add('good');
  await queue.processDue(NOON);
  assert.deepEqual(published, ['bad', 'good']);
  assert.equal(row('bad').status, 'queued');
  assert.equal(row('bad').lastError, 'boom');
  assert.equal(row('good').status, 'sent');
});

test('a job fails terminally on its third rejection, one attempt per call', async () => {
  const { queue, published, add, row } = setup({
    behavior: async () => {
      throw new Error('boom');
    },
  });
  add('r1');
  const seen = [];
  for (let call = 0; call < 4; call += 1) {
    // Swallowed so this test is about the attempt count, not about the call rejecting.
    await queue.processDue(NOON).catch(() => {});
    seen.push([row('r1').status, row('r1').attempts]);
  }
  assert.deepEqual(seen, [['queued', 1], ['queued', 2], ['failed', 3], ['failed', 3]]);
  assert.equal(published.length, 3);
});

test('a later success clears the old error and counts every attempt', async () => {
  let calls = 0;
  const { queue, add, row } = setup({
    behavior: async () => {
      calls += 1;
      if (calls < 3) throw new Error('boom');
    },
  });
  add('r1');
  for (let call = 0; call < 3; call += 1) await queue.processDue(NOON).catch(() => {});
  assert.equal(row('r1').status, 'sent');
  assert.equal(row('r1').attempts, 3);
  assert.equal(row('r1').lastError, null);
});

test('overlapping calls publish once and share the daily limit', async () => {
  const { open, opened } = gate();
  const { queue, published, add, row } = setup({ dailyLimit: 1, behavior: () => opened });
  add('r1');
  add('r2');
  const calls = [queue.processDue(NOON), queue.processDue(NOON), queue.processDue(NOON)];
  open();
  await Promise.all(calls);
  assert.deepEqual(published, ['r1']);
  assert.equal(row('r1').attempts, 1);
  assert.equal(row('r2').status, 'queued');
});

test('an overlapping call does its own pass and may retry an earlier failure', async () => {
  const { open, opened } = gate();
  let calls = 0;
  const { queue, published, add, row } = setup({
    behavior: async () => {
      calls += 1;
      if (calls === 1) {
        await opened;
        throw new Error('boom');
      }
    },
  });
  add('now');
  add('later', { scheduledAt: NOON + 10 });
  const first = queue.processDue(NOON);
  const second = queue.processDue(NOON + 10);
  open();
  await Promise.all([first, second]);
  assert.deepEqual(published, ['now', 'now', 'later']);
  assert.equal(row('now').status, 'sent');
  assert.equal(row('later').status, 'sent');
});

test('cancel is refused once a job is with the publisher, allowed for one still waiting', async () => {
  const { open, opened } = gate();
  const { queue, published, add, row } = setup({ behavior: () => opened });
  const sending = add('sending');
  const waiting = add('waiting');
  const pass = queue.processDue(NOON);

  assert.equal(row('sending').status, 'sending');
  assert.equal(queue.cancel(sending.id), false);
  assert.equal(queue.cancel(waiting.id), true);
  open();
  await pass;

  assert.deepEqual(published, ['sending']);
  assert.equal(row('sending').status, 'sent');
  assert.equal(row('waiting').status, 'cancelled');
  assert.equal(queue.cancel(sending.id), false);
});

test('list returns detached snapshots in enqueue order', () => {
  const { queue, add } = setup();
  add('first', { scheduledAt: NOON + 1 });
  add('second');
  queue.list()[0].status = 'sent';
  assert.deepEqual(
    queue.list().map(job => [job.requestId, job.status]),
    [['first', 'queued'], ['second', 'queued']],
  );
});
