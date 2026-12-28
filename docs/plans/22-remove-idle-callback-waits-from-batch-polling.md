---
id: 22
slug: remove-idle-callback-waits-from-batch-polling
title: "Remove idle callback waits from batch polling"
kind: exec-plan
created_at: 2026-12-27T23:03:18Z
intention: "intention_01mawvwjqte7gac34qwy5y4c2r"
provenance:
  created_by:
    model: "gpt-6.3-astra"
    harness: "codex-cli"
    at: 2026-12-27T23:03:18Z
  reviews:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T18:26:12Z
      verdict: "changes-requested"
      note: "Milestones 2 and 3 predate sliced record waits and worker-only counters. Specify a bounded bulk preload and observable callback exclusion and shutdown checks."
  revisions:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T18:26:19Z
      mode: "update"
      note: "Align the loop change with Plan 25, define a confirmed preload and timing control, and make callback and teardown tests observable."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T18:32:25Z
      mode: "implement"
      note: "Measure ready batches, move the idle delay outside the callback lock and verify exclusion, teardown and group progress."
---

# Remove idle callback waits from batch polling

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

When records are already waiting, an application should be able to read a full batch without waiting for the background thread to finish an idle poll. [BUG-2](../bug-reports/2-a-batch-poll-waits-a-fifth-of-a-second-for-the-callback-thread.md) measured a middle time of 213 ms for 100 ready records. The fix should bring that figure down to 50 ms or less in the new `batch-ready` test. Callbacks must still run when the application is idle and wait for any active batch read and cleanup to finish.

## Progress

- [x] 2026-12-28. All 8,000 deliveries were confirmed. With 7,999 queued, twenty full batches passed identity and ordering checks. Only latency failed at 209.817 ms.
- [x] 2026-12-28. Moving the delay outside the lock reduced the upper middle time to 2.290, 2.119 and 2.440 ms in fresh groups. The rollback reproduced the failure at 209.407 ms.
- [x] 2026-12-28. All six callback and batch cases passed, including exclusion in both directions and ordered teardown. All 78 unit tests, 799 integration tests and documentation checks passed.

## Surprises & Discoveries

On 2026-12-28, review found that [Plan 25](25-make-consumer-destruction-safe-during-record-polls.md) changed the batch path after this plan was written. `waitForRecords` can take the callback lock several times for an empty queue. A full first read still incurs both waits from BUG-2. The native counters added for destruction tests deliberately ignore the background thread.

## Decision Log

On 2026-12-27, keep a zero-time callback poll before each valid, positive-size async batch so ready rebalance events can run first. Move the background delay outside the lock. Removing one acquisition alone would leave an approximately 100 ms wait. A notification descriptor would add another resource to own during teardown.

On 2026-12-28, preserve the per-read lock and shutdown checks from Plan 25. Changing only the background schedule isolates the cause of the reported delay and keeps empty reads interruptible.

## Outcomes & Retrospective

The original loop took 205.547 / 209.817 / 212.750 ms (minimum / upper middle / maximum) with 7,999 queued, twenty full batches and no errors. An earlier baseline with the same depth and twenty full batches, checking the records after the last call, took 204.409 / 208.621 / 214.271 ms. Both failed only on latency.

Every comparison below returned twenty full batches with zero errors and contiguous offsets. The three times in each row are milliseconds.

```text
Schedule             Depth    Minimum    Upper middle    Maximum
First repair          5999      2.182           2.366      2.961
Blocking rollback     7999    203.218         209.407    213.263
Restored run 1        5999      2.027           2.290      3.510
Restored run 2        3999      2.041           2.119      3.216
Restored run 3        3999      2.242           2.440      3.594
```

All six `batch-ready` cases passed in a clean build. The idle consumer received an assignment without an application poll and made nine zero-time polls in 1,001.747 ms. A worker blocked behind the held assignment before either native read, then served one callback poll and delivered the record. In the reverse case no background poll entered during 250 ms of suspended copying. All three messages were released once and polling resumed. Both probes recorded zero overlap.

Destruction closed admission while the callback ran and released neither handle until it returned. The queue and then the client were released once each with no callback poll active and no further poll in 250 ms. During the group join the first member read 134 full batches before revoking all four partitions. It received partitions 0 and 1, the second received 2 and 3, and full reads continued on the first.

On 2026-12-28 the focused filters passed 146 destruction, 91 message, six fatal-error and 19 rebalance-error tests. The full run on the private Redpanda broker passed all 799 integration tests and measured 2.298 ms at the upper middle with 7,999 queued. All 78 unit tests, `just docs-check` and `git diff --check` passed. Mori reported an existing schema hash warning. There were no friction entries for this plan.

The rollback isolated the idle delay as the cause of BUG-2. [ADR-1](../adr/consumer-queue-and-teardown-ownership.md) records why the loop must recheck polling status after sleeping. The 50 ms target applies to a ready queue without a running callback. Poll timeouts, subscription routing and the public API are unchanged.

## Context and Orientation

A Kafka partition is an ordered stream of records. A consumer group assigns partitions to members and redistributes them in a rebalance. In the default asynchronous mode, the native library routes records to a separate message queue. A background thread polls the consumer queue for events such as assignment and revocation. [ADR-22](../adr/async-consumers-require-a-threaded-runtime.md) requires a threaded runtime for this mode. Synchronous consumers serve callbacks in application calls, preserve copied results under [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) and reject batch polling.

In `src/Kafka/Internal/Setup.hs`, `kcfgCallbackPollStatus` is an `MVar`, a single slot holding enabled or disabled status. Taking the slot locks out other users until it is returned. Before this change in `src/Kafka/Consumer.hs`, `newConsumer` started `runConsumerLoop` with a 100 ms timeout. `withCallbackPollEnabled` held the slot while `pollConsumerEvents'` waited in `rdKafkaConsumerPoll`. A positive-size async `pollMessageBatch` that passes validation takes the same slot for `pollConsumerEvents c Nothing` and again via `whileNoCallbackRunning` for each native read, copy and release. The background thread can reacquire the slot between those steps. Native `rd_kafka_q_serve_rkmessages` stops when its array fills.

[ADR-1](../adr/consumer-queue-and-teardown-ownership.md) requires `destroyConsumer` to stop admitting record polls, drain those already admitted, disable callback polling under the slot, release the queue and finalize the client. Serialize graceful `closeConsumer` with application polls. [ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) gives fatal errors priority on admitted calls. [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) keeps every native message owned until cleanup, including on cancellation. [ADR-19](../adr/rebalance-actions-check-and-release-native-errors.md) makes `RebalanceAssign` and `RebalanceRevoke` signals of successful native actions. [ADR-15](../adr/native-clients-own-persistent-haskell-callback-bridges.md) contains exceptions inside callbacks, so send observations to the test thread for assertions. Use the private broker from [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md).

## Plan of Work

### Milestone 1 — Measure a full queue

Add `batch-ready` under `public-contract` in `test-integration/Kafka/Integration/PublicConsumerContractTest.hs`. The group lives in `test-integration/Kafka/Integration/BatchReadyTest.hs`, registered in `rdkafka-hs.cabal`. Its `ready-latency` case should reproduce BUG-2 on the unchanged loop. `test-integration/Main.hs` runs this group serially outside the shared broker sequence with a 60-second limit per test.

Use `withTopic` and `makeGroupId` from `test-integration/Kafka/TestEnv.hs` for a fresh four-partition topic and group. Enqueue 2,000 records per partition using `SpecifiedPartition` and encode the partition and sequence number in each value. Use `produceMessage'` and one bounded `flushProducerTimeout` from `src/Kafka/Producer.hs`. Collect each matching `DeliverySuccess` in a separate slot and wait for all reports within a 15-second preload budget. Fail on rejection, flush error, missing or failed delivery. Avoid `sendMessages` for this volume because `sendAndConfirm` in `test-integration/Kafka/FixtureSupport.hs` flushes every record.

Bracket `newConsumer` with `releaseConsumer`. Use `brokersList (teBrokers env)`, the fresh group, `noAutoCommit` and `testSubscription topic` for earliest offsets. Leave callback mode at its async default and install no user callbacks. Allow ten seconds for `pollMessage` to yield the first record, retrying only timeouts. Keep that record for correctness checks. Following `test-integration/Kafka/Integration/QueueEventTest.hs`, use `withQueueTracking` from `test-integration/Kafka/ConsumerStateSupport.hs` for up to ten seconds. Refresh with `setConsumerQueueIOEvent consumer Nothing` before each `queueEventStat 1` and stop at a depth of at least 2,000. The wrapper in `test-integration/cbits/consumer_state.c` samples the queue inside the call. Retain only the count and end tracking before timing. Queue entries can include events, so check the actual results too.

Use `getMonotonicTimeNSec` immediately before and after each of twenty successive `pollMessageBatch` calls with `Timeout 1000` and `BatchSize 100`. Outside the timed region force and check each result. Require 100 successes and no errors per call. Including the first record, verify topic, partition, matching payload and contiguous offsets from zero separately per partition across batch boundaries. Allow arbitrary interleaving. Report the starting depth, full batch count, errors and shortest, upper middle and longest durations in milliseconds. Compare sorted duration at zero-based index 10 directly with 50,000,000 ns. Accept the baseline only if the timing assertion alone fails. Diagnose a short batch, setup error or unexpected fast baseline before proceeding.

### Milestone 2 — Move the idle delay out of the callback lock

In `src/Kafka/Consumer.hs` remove the timeout argument from private `runConsumerLoop` and its call in `newConsumer`. Keep the threaded guard and `forkIO`. Import `threadDelay` from `Control.Concurrent`. On each iteration call `withCallbackPollEnabled k (pollConsumerEvents' k Nothing)`. This passes zero to the native poll and retains message cleanup inside the lock. Once the helper returns, exit on `CallbackPollDisabled`. On `CallbackPollEnabled`, call `threadDelay 100000` (microseconds) and loop through the enabled check before touching the native client again. Never sleep inside the lock or reacquire it recursively. Explain the delay after each poll in the loop comment, the `CallbackPollModeAsync` documentation in `src/Kafka/Consumer/ConsumerProperties.hs` and the callback modes section of `README.md`. An event arriving during the sleep can wait until the next poll.

Leave explicit `pollConsumerEvents` timeouts and the batch path intact. Keep `withRecordPoll` around the entire call, then the fatal check, sync rejection, invalid size rejection and zero-size return in that order. `waitForRecords` starts the positive timeout budget inside the first read lock. Later lock waits count against that deadline. Zero requests one nonblocking read and negative timeouts retry indefinitely. Each native wait is at most 50 ms. Only empty successful reads retry after leaving the cleanup scope and lock. Return the first nonempty result, even a partial batch, or an acquisition error immediately.

Run `ready-latency` with the new loop. Temporarily restore only the original blocking loop and call site to confirm that the same test again exceeds the latency limit. Reapply the fix and require three passing runs with fresh groups. Keep this comparison separate from the callback tests below.

### Milestone 3 — Prove that callbacks still run safely

Add separate cases to `batch-ready`. Extend the existing `rd_kafka_consumer_poll` and `rd_kafka_consume_batch_queue` wrappers in `test-integration/cbits/message_ownership.c` with opt-in counters exposed by `test-integration/Kafka/MessageTestSupport.hs`. Count application calls only. Record entries, exits, nonzero callback timeouts and overlap in either direction. Protect updates with the existing mutex, release it before real calls and preserve `errno`. Keep these counts separate from `PollStat`, which follows marked worker threads, and from the eight-message fault array. Leave all observers off during timing.

For the idle case, subscribe with `newConsumer` and a `rebalanceCallback` that signals `RebalanceAssign`. Wait up to ten seconds without any application polling. In a one-second idle window after assignment, require at least two background polls, all with zero timeout, and at most 30 per second using actual monotonic elapsed time. Print the count and elapsed time. Scope observation to this consumer and disable it before normal cleanup.

For the following three cases use a fresh process with one consumer per case. Follow `runPollProbe` in `test-integration/Kafka/Integration/DestroyTest.hs`. Dispatch a new `--batch-ready-probe` argument in `test-integration/Main.hs` and launch it through `runChildProbe` in `test-integration/Kafka/CallbackTestSupport.hs`. Resolve the private broker, create a fresh `TestEnv` and call `beginPollProbe 0` before construction. This captures release events through `test-integration/cbits/callback_lifetime.c`. Use a bound worker (`forkOS` as in `worker` in the destroy tests) and wrap its batches in `observePoll (-1)` so the worker's zero-time callback poll is distinguishable from background calls. Fit each probe inside the helper's 15-second timeout. Use bounded waits and always open gates in `finally` before joining workers or destroying the consumer.

**Callback first.** Preload one record and hold the first real `RebalanceAssign` on a release signal. Use `newConsumer` directly because `mkConsumerFor` waits for that callback. Start a batch with `BatchSize 1` and `Timeout 3000` on the worker. Wait for `FatalCalls` to advance and `threadStatus` to show the worker blocked on the `MVar`. Require no worker `ClientReads` or `BatchReads` and no completed result. Release the callback and require one worker callback poll, native batch entry and successful delivery of a preloaded record. Record callback timeouts through a separate failure signal checked by the test thread.

**Batch first.** Wait for `queuedRecords` to reach three on a live consumer, then use `withMessageFault 3` and `awaitMessageBoundary` to hold the worker midway through copying a three-record batch. Snapshot background entries and require the count to stay fixed for at least two loop intervals. Release with `releaseMessageBoundary`, check the three values and `balanced 3`, and require background polling to resume. Both exclusion cases must report zero overlap. This reverse check covers the copy after the native batch wrapper has returned.

**Destroy during a callback.** Hold an assignment callback as above with no batch worker. Start `destroyConsumer` on another thread. Follow `awaitClosed` in the destroy tests, polling size zero until the singleton `RdKafkaRespErrState` error proves admission has closed. Require that destruction is pending and `QueueRelease` and `ClientRelease` are both zero. Release the callback, join the destroyer and require one queue release followed by one client release, with no active callback poll at either point. Keep counting all application consumer poll attempts in this single-consumer child for another 250 ms. Fail before forwarding any call after release, even though the old probe clears its captured pointer. Never dereference a released handle or call teardown from the callback.

Finally, exercise progress under load separately from the timing test. Start a batch worker on a populated four-partition topic. After a full batch, start a second async subscriber in the same group. Keep the worker polling small batches through the handoff. Pace reads or replenish the backlog so full batches continue while the join is pending. Within 30 seconds require a completed revocation on the first member, disjoint nonempty assignments covering all four partitions and another full batch on the first member. Capture events from `src/Kafka/Consumer/Callbacks.hs` with nonblocking signals. Allow empty or partial reads during reassignment and fail on poll errors. Stop and join the worker before graceful close.

## Concrete Steps

From the repository root enter `nix develop` if outside the development shell. It supplies the `redpanda-local-*` commands used by `just`. On Apple Silicon macOS start Apple Container if needed. `just test-it` starts the private Redpanda on `127.0.0.1:39092`. Use the default broker and check its initial status so cleanup preserves an existing instance.

```bash
container system status || container system start
just redpanda-status
unset RDKAFKA_TEST_BROKER
```

Run this command after adding the Milestone 1 fixture, after changing the loop and during the temporary rollback. Expect one selected test with twenty full batches each time. Only the original schedule should exceed the limit.

```bash
just test-it '--test-options=-p /ready-latency/'
```

With the fix restored, run the three independent measurements in a subshell. Stop on any failure. After adding Milestone 3 run the whole group and the existing regressions. Check that each filter selects tests. The `destroy` group includes empty, indefinite and interrupted reads and destruction during copying.

```bash
(
  set -e
  for run in 1 2 3
  do
    just test-it '--test-options=-p /ready-latency/'
  done
)
```

Run the remaining checks from the same shell.

```bash
just test-it '--test-options=-p /batch-ready/'
just test-it '--test-options=-p /destroy/'
just test-it '--test-options=-p /messages/'
just test-it '--test-options=-p /fatal/'
just test-it '--test-options=-p /rebalance-errors/'
just test
just test-it
just docs-check
git diff --check
```

## Validation and Acceptance

Record the original, rollback and three repaired timing distributions with queue depths and full batch counts in this plan. Each repaired run must deliver all 2,000 timed records in twenty full batches with the upper middle time at most 50 ms. This threshold applies only to a ready queue. Empty reads may wait for the configured timeout and a real callback can delay a batch.

Record the idle poll count and elapsed time, both exclusion results, release order and observed partition handoff. Require all focused and full suites and documentation checks to pass. A fast result cannot compensate for missing records, stalled or spinning callbacks, overlap or a poll after release.

## Idempotence and Recovery

Use fresh fixture names, bracket clients and reset observers after each case. On setup failure retain the delivery counts, last queue depth and first bad partition or offset. Inspect `just redpanda-logs` before retrying. Preserve failing samples. A handoff can replay uncommitted records, so keep the ordered delivery check in the stable single-member fixture. Restore only the temporary loop edits after the control run. Use `just redpanda-down` only for a private broker started for this work.

## Interfaces and Dependencies

Keep the public consumer API, queue notifications and dependencies unchanged. The native queue loop is in `mori://confluentinc/librdkafka`, project-relative `librdkafka/src/rdkafka_queue.c`. The timing parameters come from `mori://shinzui/rdkafka-hs-kenshou`, project-relative `kenshou-rdkafka/src/Kenshou/Suite/Rdkafka/Consumer/BatchPoll.hs` (source artifact URIs pending). Neither checkout is needed to run the local tests.

If [Plan 21](21-fence-transactional-offset-sends-across-consumer-rebalances.md) has factored out batch acquisition, exercise that shared path with its assignment checks intact. [Plan 23](23-route-partition-queues-before-rebalance-assignment.md) covers subscription routing and potential fetch stalls. Keep any failure to fill the queue distinct from BUG-2. Neither plan is a prerequisite.

Revision 2026-12-28 — Updated the lock and timeout description for Plan 25 and specified how to verify preload, callback exclusion and safe destruction independently of the latency measurement.
