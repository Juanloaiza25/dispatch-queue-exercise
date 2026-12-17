import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

test('queues and publishes an ordinary message', async () => {
  const published = [];
  const queue = createQueue({ dailyLimit: 5, publish: async job => published.push(job.id) });
  const first = queue.enqueue({
    workspaceId: 'studio-a',
    requestId: 'first-post',
    destination: 'sample-channel',
    scheduledAt: Date.UTC(2027, 0, 5, 10),
  });

  await queue.processDue(Date.UTC(2027, 0, 5, 11));
  assert.deepEqual(published, [first.id]);
  assert.equal(queue.list()[0].status, 'sent');
});
