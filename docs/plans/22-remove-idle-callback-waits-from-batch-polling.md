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
---

# Remove idle callback waits from batch polling

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

When a consumer already has a full batch, it should return it promptly. [BUG-2](../bug-reports/2-a-batch-poll-waits-a-fifth-of-a-second-for-the-callback-thread.md) measured a middle call of 213 ms for 100 ready records, even though no fetch was needed. Remove the two waits behind the idle callback thread. Keep callbacks working while the application is idle and keep real callbacks and batch reads mutually exclusive.

## Progress

- [ ] A preloaded four-partition test distinguishes time spent waiting for the callback thread from time spent fetching records.
- [ ] The async loop waits outside the shared lock and twenty full batch polls meet the reported scenario's 50 ms median limit.
- [ ] Callback progress, exclusion, teardown, message ownership and unchanged polling contracts pass under the new scheduling.

## Surprises & Discoveries

## Decision Log

On 2026-12-27, keep a zero-time callback poll before each valid batch so ready rebalance events still run first. Move the background idle delay outside the lock. Removing just one acquisition would leave an approximately 100 ms wait. A notification descriptor would add another resource to own during teardown.

## Outcomes & Retrospective

## Context and Orientation

`src/Kafka/Internal/Setup.hs` stores `kcfgCallbackPollStatus` in an `MVar`, a slot used here as a lock holding the enabled or disabled status. In `src/Kafka/Consumer.hs`, `newConsumer` starts `runConsumerLoop` with a 100 ms timeout. `withCallbackPollEnabled` holds the slot while `pollConsumerEvents'` waits in `rdKafkaConsumerPoll`. An async consumer routes records to a separate queue. `pollMessageBatch` takes that same slot once to serve events and again via `whileNoCallbackRunning` to fetch, copy and release records. Native `rd_kafka_consume_batch_queue` can finish as soon as it fills the requested array. The caller's timeout is a wait for records, separate from the two lock waits.

[ADR-22](../adr/async-consumers-require-a-threaded-runtime.md) keeps async polling on a threaded runtime and sync batches unsupported. [ADR-1](../adr/consumer-queue-and-teardown-ownership.md) requires shutdown to exclude any in-flight poll before releasing the queue. [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) requires cleanup of the entire batch even on cancellation. [ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) gives fatal errors precedence. [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) protects copied sync results. Use the private broker from [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md).

## Plan of Work

### Milestone 1 — Measure a full queue

In `test-integration/Kafka/Integration/PublicConsumerContractTest.hs` add a `batch-ready` group independent of the shared broker test sequence. Use `withTopic` and `makeGroupId` in `test-integration/Kafka/TestEnv.hs`. Preload 8,000 uniquely numbered records evenly over four partitions with confirmed delivery. Use the default subscriber, earliest reset, automatic commits off and no user callback work. Read one record and then establish that at least 2,000 more are waiting. Follow `test-integration/Kafka/Integration/QueueEventTest.hs` and `test-integration/Kafka/ConsumerStateSupport.hs`. Inside `withQueueTracking`, refresh with `setConsumerQueueIOEvent consumer Nothing` and read `queueEventStat 1` until the threshold or a bounded deadline. This samples the destination length during the call. Never keep the queue pointer. End tracking before timing.

Use `getMonotonicTimeNSec` to measure twenty successive `pollMessageBatch` calls with `Timeout 1000` and `BatchSize 100`. Force the returned list and count successes and failures for each sample. Check 100 successes each, no errors, no duplicate IDs and correct per-partition order. Print the shortest, upper middle (sorted index 10, counting from zero) and longest durations in milliseconds. Fail if the middle exceeds 50 ms. On the original code, establish a full queue and a failing middle time. Short batches or incomplete preload are separate test failures.

### Milestone 2 — Move the idle delay out of the callback lock

Change only the internal loop schedule in `src/Kafka/Consumer.hs`. Make the interval explicit in microseconds. Under `withCallbackPollEnabled` call `pollConsumerEvents' k Nothing`, which passes zero to the native poll. On `CallbackPollEnabled` return the slot, then sleep with `threadDelay 100000` before checking status again. Exit immediately on `CallbackPollDisabled`. Check enabled state before every access to the client after waking. Keep an actual delay on the idle path to prevent busy spinning.

Leave explicit `pollConsumerEvents` timeouts alone. Keep both short lock acquisitions in the batch path initially, including the current bracket around native acquisition, copying and destruction. Preserve the caller's timeout and the validation order. Do not call a locking helper recursively. Rerun `batch-ready` and confirm that restoring the original blocking poll breaks it. Update the comments describing the loop in `src/Kafka/Consumer.hs`.

### Milestone 3 — Prove that callbacks still run safely

In `test-integration/cbits/message_ownership.c` extend the existing native poll wrappers with a separate opt-in observer for the test consumer. Expose counters through `test-integration/Kafka/MessageTestSupport.hs`. Record requested poll timeouts, calls and overlap between background consumer polls and batch acquisition. Keep the observer separate from the eight-entry native message tracking array. Isolate a period with no application polls. Require repeated zero-time calls in a bounded interval, with a generous upper bound such as 30 calls per second to detect spinning.

In the new group, wait for assignment without an application poll. Hold a real rebalance callback on a test signal, start a batch read, and verify native batch entry stays blocked until release. In a separate case initiate shutdown during a held background poll and verify shutdown waits, then completes. After shutdown allow at least two loop intervals and verify no further native polls. Release signals in cleanup, never from a callback waiting for its own lock. Exercise a join and a revoke during a series of full batches to detect starvation. Keep the existing sync, fatal, invalid-size, timeout, cancellation and destroy tests active.

## Concrete Steps

From the repository root run `nix develop` if outside the development shell. Start Apple Container if needed. `just test-it` brings up the project-local Redpanda. Run the first command on the old loop and the replacement, then run the remaining checks.

```bash
just test-it '--test-options=-p /batch-ready/'
just test-it '--test-options=-p /messages/'
just test-it '--test-options=-p /fatal/'
just test-it '--test-options=-p /rebalance-errors/'
just test
just test-it
just docs-check
```

Expect the focused group to report its timing distribution and pass all selected cases after the repair. Record the old and new middle times, the number of full batches and the idle poll count in this plan.

## Validation and Acceptance

Repeat the ready-queue measurement three times with fresh groups. Each run must deliver all 2,000 timed records in twenty full batches, with a middle time at most 50 ms. This matches the scenario in the report. A passing time with no callbacks served, a spin loop, overlap, a dropped message or any post-destruction poll fails acceptance. Report the timing separately from normal fetch latency. A short batch on an empty topic can still wait for its configured timeout.

## Idempotence and Recovery

Use fresh fixture names and bracket the producer, consumer, counters and test gates. Time out and fail blocked waits. If preload fails, inspect `just redpanda-logs` and the per-partition fixture counts before retrying. Preserve failing samples. Only stop a private broker started for this work with `just redpanda-down`. Reverting the loop change alone should restore the old failure.

## Interfaces and Dependencies

Keep `Kafka.Consumer.pollMessageBatch`, `pollConsumerEvents`, `CallbackPollMode` and queue notification behavior public and unchanged. Use the existing threaded runtime and clock. Native queue behavior is in `mori://confluentinc/librdkafka`, project-relative `src/rdkafka_queue.c` (source artifact URI pending). If [ExecPlan 21](21-fence-transactional-offset-sends-across-consumer-rebalances.md) has already factored out batch acquisition, exercise that shared path, including its assignment checks. This work can run independently.
