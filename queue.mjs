const MAX_ATTEMPTS = 3;
const MS_PER_DAY = 24 * 60 * 60 * 1000;

// Epoch milliseconds have no time zone, so whole days since the epoch are UTC days.
const utcDay = ms => Math.floor(ms / MS_PER_DAY);

export function createQueue({ dailyLimit, publish }) {
  const jobs = [];
  let nextId = 1;
  // Settles when the most recently requested pass ends; null while idle.
  let lastPass = null;

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobs.find(
      job => job.workspaceId === workspaceId && job.requestId === requestId,
    );
    if (existing) return { ...existing };

    const job = {
      id: String(nextId++),
      workspaceId,
      requestId,
      destination,
      scheduledAt,
      status: 'queued',
      attempts: 0,
      sentAt: null,
      lastError: null,
    };
    jobs.push(job);
    return { ...job };
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (job?.status !== 'queued') return false;
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(job => ({ ...job }));
  }

  function hasCapacity(workspaceId, now) {
    const sentToday = jobs.filter(
      job =>
        job.status === 'sent' &&
        job.workspaceId === workspaceId &&
        utcDay(job.sentAt) === utcDay(now),
    ).length;
    return sentToday < dailyLimit;
  }

  async function attempt(job, now) {
    // Set before calling the publisher, so cancel() is refused from here on.
    job.status = 'sending';
    job.attempts += 1;
    try {
      await publish({ ...job });
      job.status = 'sent';
      job.sentAt = now;
      job.lastError = null;
    } catch (error) {
      job.lastError = error instanceof Error ? error.message : String(error);
      job.status = job.attempts >= MAX_ATTEMPTS ? 'failed' : 'queued';
    }
  }

  async function runPass(now) {
    const due = jobs
      .filter(job => job.status === 'queued' && job.scheduledAt <= now)
      .sort((a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id));

    for (const job of due) {
      // The job may have been cancelled while an earlier one was publishing.
      if (job.status !== 'queued') continue;
      if (!hasCapacity(job.workspaceId, now)) continue;
      await attempt(job, now);
    }
  }

  // Overlapping calls run one after another, in call order. Each still does its own pass.
  async function processDue(now) {
    const previousPass = lastPass;
    const { promise: thisPass, resolve: finish } = Promise.withResolvers();
    lastPass = thisPass;

    // When idle, skip the await so publishing starts synchronously, as it did originally.
    if (previousPass) await previousPass;
    try {
      await runPass(now);
    } finally {
      if (lastPass === thisPass) lastPass = null;
      finish();
    }
  }

  return { enqueue, cancel, list, processDue };
}
