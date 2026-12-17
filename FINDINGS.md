# Findings

All fixes are in `queue.mjs`; the tests are in `test/queue.test.mjs`. Run `npm test` (Node 22+, no dependencies).

| # | How to reproduce | Expected | Observed in the starter | Change | Test that catches it, and why |
|---|---|---|---|---|---|
| 1 | Enqueue `r1` in workspaces `a` and `b` | Two jobs | The second call returns workspace `a`'s job | `enqueue` matches on `workspaceId` and `requestId` | `two workspaces can reuse the same requestId`: it requires two different ids and two rows, and the starter gives one |
| 2 | Process at exactly `scheduledAt` | Published | Skipped until a later call | `<` became `<=` in `runPass` | `a job is due exactly at now...`: it requires no publish one millisecond early and a publish at the exact time |
| 3 | Cancel a job, then process after `scheduledAt` | Never published | Published and marked sent | Only `queued` jobs are selected, and status is checked again before each attempt | `a cancelled job never reaches the publisher`: it processes past the due time, so only the cancellation can stop the publish |
| 4 | Limit 1, two workspaces or two UTC days | Separate quota for each | One quota shared by everyone, forever | `hasCapacity` counts sent jobs by workspace and UTC day of `sentAt` | `the daily limit is per workspace...`: with limit 1, `b1` publishes only if `a1` does not use its quota. `quota resets at UTC midnight...`: `r2` publishes only if the new day starts a new count |
| 5 | Workspace `a` is full, `b` has a due job | `b` still publishes | The whole pass stops | `return` became `continue` | `the daily limit is per workspace...`: `b1` comes after the blocked `a2`, so it publishes only if the pass continues |
| 6 | First job is rejected, second is fine | Error recorded, second job runs | `processDue` rejects and the second job is not tried | `attempt` records the error and does not rethrow | `a rejection does not stop the pass...`: it awaits the call without a catch, so a rethrow fails it, and it requires the second job to be sent |
| 7 | Reject the same job on every call | `failed` after 3 attempts | A fourth attempt is made | `>` became `>=` | `a job fails terminally on its third rejection...`: it makes four calls and requires exactly three publishes |
| 8 | Reject, then succeed | `lastError` is `null` | The old error stays on a sent job | Cleared on success | `a later success clears the old error...`: it rejects twice, then succeeds, and requires `lastError` to be `null` |
| 9 | Call `processDue` again while a publish is pending | One publish at a time, limit respected | Duplicate publishes, limit exceeded | Overlapping calls run one after another, each with its own full pass | `overlapping calls publish once...`: three calls overlap with limit 1 and only one publish is allowed. `an overlapping call does its own pass...`: the second call must retry the failed job and also publish one that only it can see as due |
| 10 | Cancel while the publisher is running | `false`, job ends as sent | `true`, then overwritten as sent | Status becomes `sending` before `publish` is called | `cancel is refused once a job is with the publisher...`: it cancels while the publisher is held open and requires `false` |

## How the tests were checked

The final suite passes. Each fix was then reverted on its own in a copy of the code, and at least one test failed every time. Run against the original `queue.mjs`, 13 of the 14 new tests fail. Many of those fail because of issue 2 alone, which is why the fixes were also reverted one by one.

## Tradeoffs and cases not covered

- **A slow publisher delays everyone.** Passes run in sequence, so one publish that never settles blocks all later calls. This is simple and makes the limit easy to reason about, but a production version would need a timeout or per-workspace concurrency.
- **The publisher must not await `processDue` on the same queue.** That call would wait for the pass it is running inside, and deadlock.
- **Overlapping calls with an earlier `now`.** The brief allows a retry for the same or a later logical time. An earlier one is not specified; here it is treated like any other call. There is no test for it.
- **Quota is counted by scanning all jobs.** There is no second counter to keep in sync, but it gets slow with a large history. A counter per workspace and day would be the next step.

## Tools used

Claude (AI) reviewed the starter, identified the issues above, and wrote the fixes, the tests and the first draft of this document. It ran the suite and the fix-by-fix reversal check described above.

My own review: I asked for a second review of the finished work, using Claude with the ponytail review plugin, and approved three changes from it. The cancelled-job test now processes after the due time, because the earlier version also passed on the starter. The table above now says why each test catches its issue. `processDue` uses `Promise.withResolvers()` instead of a hand-built promise. Claude made these edits and re-ran the suite and the reversal check. I then went through the design with Claude's explanation of each fix. I also reviewed the code and ran the suite myself, changed `<=` back to `<` in `runPass`, saw 10 tests fail, and restored it.
