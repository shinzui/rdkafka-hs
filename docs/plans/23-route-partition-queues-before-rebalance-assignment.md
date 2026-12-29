---
id: 23
slug: route-partition-queues-before-rebalance-assignment
title: "Route partition queues before rebalance assignment"
kind: exec-plan
created_at: 2026-12-27T23:03:18Z
intention: "intention_01mawvwnjxedrbh0gqn4y320pm"
provenance:
  created_by:
    model: "gpt-6.3-astra"
    harness: "codex-cli"
    at: 2026-12-27T23:03:18Z
  reviews:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T23:31:03Z
      verdict: "changes-requested"
      note: "A pre-route failure could skip mandatory assignment. Account for ADR-28, existing queue ownership and an executable stress and handoff check."
  revisions:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T23:31:03Z
      mode: "update"
      note: "Define checked routing and publication order, isolate partial lookup faults and specify reproducible assignment, handoff and stress tests."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T23:48:23Z
      mode: "implement"
      note: "Implement checked routing before assignment and verify ordering, failed lookups, handoffs and sustained delivery."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-29T00:54:36Z
      mode: "implement"
      note: "Verify queue release and assignment order, exercise group handoffs and record delivery evidence."
---

# Route partition queues before rebalance assignment

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

A group member assigned eight populated partitions must read all eight. [BUG-3](../bug-reports/3-an-assigned-partition-is-sometimes-never-read-in-the-default-callback-poll-mode.md) describes a consumer that received 17,501 of 20,000 records with no error and no progress on the eighth partition. Route each partition to the application's queue before fetching can start. Prove this works on first assignment and when a partition leaves and returns.

## Progress

- [x] 2026-12-28 — Both inherited async order tests failed. Each recorded native success, pause, eight forwards and resume. Both sync controls and all four 80-record drains passed. The traced baseline delivered 2,500 records on each partition for both strategies without a stall.
- [x] 2026-12-29 — Both protocols route before assignment without automatic pause or resume. All ten initial routing cases passed, including both second-lookup faults. Moving forwarding after assignment in a disposable copy failed both async order tests while both sync controls passed.
- [x] 2026-12-29 — All four handoffs passed, including verified commits, ordered delivery after return and explicit pause and resume. Eager and cooperative each passed 120 traced and one quiet async run.

## Surprises & Discoveries

On 2026-12-28, the callback at `5a423ad` already checks each route and brackets the temporary queue. The manual helper discards the same lookup result. Moving the callback's immediate throw ahead of assignment would skip the required native action. Using the manual helper unchanged would instead publish success after a missing route.

On 2026-12-29, both cooperative handoffs produced two empty additions on the first member. One followed revocation and another followed the rejoin. The first handoff assertion assumed only one. Check the empty addition immediately after revocation and validate the native calls for every callback separately.

## Decision Log

On 2026-12-27, use pre-assignment forwarding for both protocols. The report's eager trial completed 240 traced runs, but did not establish behavior under cooperative changes or repeated stop and start. Require deterministic ordering evidence and real reassignment tests before deciding whether the callback needs a second forward.

On 2026-12-28, defer a routing failure until the checked assignment and its corresponding buffer update have run. A native error takes precedence because it determines whether the assignment changed. Keep the existing callback failure channel and the manual caller's tolerance of missing queues.

On 2026-12-29, retain one subscription forwarding pass. In the eager async trace, partition 0 stopped before unassignment completed. Four partitions went to the first member, then all eight returned after the second member left. In the cooperative trace, partition 0 stopped before incremental unassignment completed, followed by two empty additions and the four returning partitions. Both traces showed one forward and release per returning partition before assignment. Partition 0 restarted at committed offset 20 in both cases. Manual replacement still needs its separate second pass. See [ADR-1](../adr/consumer-queue-and-teardown-ownership.md).

## Outcomes & Retrospective

The private Redpanda broker at `127.0.0.1:39092` was already running. Cabal built and ran the integration suite directly. The routing trace checks each partition's lookup, forward and release in order, allowing different partitions to appear in any order. The missing second queue left two balanced forwards, all three native members, a contained State error and no metadata capture or success event on either strategy.

The stress loop invoked a copy of the integration binary with a fresh fixture per run. The consumer code and stress workload stayed unchanged while the separate handoff tests were added. Each of the 242 strategy runs delivered 2,500 records on each of eight partitions with no replay or extra rebalance. These were serial trials on one broker. A separate build without the working tree's message-observer optimization passed the 33 routing and rebalance-error cases and one additional quiet run per strategy.

All 78 unit tests and 839 integration tests passed. `just docs-check` passed with a warning about the existing Mori schema hash. Fourmolu and `git diff --check` passed.

## Context and Orientation

A partition is an ordered stream within a topic. The consumer group assigns these streams to members. An eager rebalance replaces the full assignment. A cooperative rebalance adds or removes only the named partitions. Use the default eager strategy and `partition.assignment.strategy=cooperative-sticky` with the classic group protocol. See `mori://confluentinc/librdkafka/docs/configuration`.

In `src/Kafka/Consumer.hs`, `newConsumer` installs the rebalance handler in both modes. By default, `CallbackPollModeAsync` serves callbacks on a background thread that discards messages returned from the native consumer queue. Forwarding directs fetched records to the separate queue that `pollMessage` reads. In `CallbackPollModeSync` the application serves callbacks and reads the consumer queue itself. [ExecPlan 22](22-remove-idle-callback-waits-from-batch-polling.md) moved the async loop's 100 ms sleep outside the callback lock. A single read can overlap a callback, so wait for callback completion before inspecting its results.

In `src/Kafka/Consumer/Callbacks.hs`, `setRebalanceCallback` currently assigns, updates pending records, pauses, forwards and resumes. The native library numbers operations on two threads. The later number can enter the queue first, causing a fetch start or resume with an earlier number to be dropped. A successful pause or resume return cannot establish that fetching started.

The native sources below belong to `mori://confluentinc/librdkafka` in `mori://confluentinc/librdkafka/repos/librdkafka` (source artifact URIs pending). In version 2.15.0, `src/rdkafka_queue.c` creates a partition on lookup if needed and marks an application forward. In `src/rdkafka_partition.c`, fetch start honors that mark and fetch stop clears the destination. `src/rdkafka.h` requires the original cooperative addition list or a copy even when empty. The callback borrows that list only until it returns.

[ADR-1](../adr/consumer-queue-and-teardown-ownership.md) requires continuous routing and scoped queue references. Manual `assign` already forwards before assignment and restores routing after a native assignment query because a delayed fetch stop can clear it. [ADR-19](../adr/rebalance-actions-check-and-release-native-errors.md) and [ADR-15](../adr/native-clients-own-persistent-haskell-callback-bridges.md) keep callback exceptions inside Haskell, release owned errors and publish success only after checked actions. [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) protects buffered records outside a cooperative change. [ADR-20](../adr/consumer-partition-operations-report-member-errors.md) preserves application-requested pause and resume results. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) requires run-specific resources on the private broker.

[ExecPlan 21](21-fence-transactional-offset-sends-across-consumer-rebalances.md) implemented [ADR-28](../adr/transactional-offsets-use-the-read-membership.md). In `src/Kafka/Internal/Membership.hs`, `beginChange` invalidates the previous assignment before decoding a rebalance. Its ticket is an assignment number for an async subscriber. `publish` accepts only a still-current ticket, preventing stale reads from authorizing transactional offset sends. A manual-only or sync consumer has no ticket.

## Plan of Work

### Milestone 1 — Observe routing and delivery separately

Add `test-integration/Kafka/Integration/AssignmentRoutingTest.hs` to the integration suite's `other-modules` in `rdkafka-hs.cabal`. Register its `assignment-routing` group beside `rebalanceErrorTests` in `test-integration/Kafka/Integration/PublicConsumerContractTest.hs`. Start with one real default subscriber and a small populated topic. Then cover both strategies in async and sync modes. Keep the native order assertion separate from the delivery test so a stall cannot hide the call sequence.

Extend `test-integration/cbits/consumer_state.c` and `test-integration/Kafka/ConsumerStateSupport.hs` with a bracketed, opt-in trace. Reuse the client creation hook and assignment wrappers. Add wrappers for `rd_kafka_queue_forward`, `rd_kafka_pause_partitions` and `rd_kafka_resume_partitions`. Follow `queue_application_call` to exclude internal library calls. Feed successful lookups from `test-integration/cbits/partition_lists.c` and queue creation and destruction from the existing wrappers in `test-integration/cbits/admin_ownership.c`. Keep one wrapper per symbol and release observer locks before calling the real function.

Arm before consumer creation. Match each live partition wrapper to its client and copied topic and partition, check the destination against that client's message queue and remove the mapping before destruction. Retain only copied values and sequence numbers in the log. Fail on overflow, unmatched forwards or unreleased wrappers. Mark the before and after events from the user callback, store observations atomically and assert from the test thread since the bridge contains callback exceptions. Keep separate histories for different consumers and callback invocations.

For each successful async addition require one forward per listed partition before the single matching native assignment. Compare identities and multiplicity, including the native list, independently of partition order. Require no lookup or forward in sync mode and no application pause or resume in either callback. Use the following abbreviated sequences for a nonempty addition. The cooperative case substitutes incremental assignment.

```text
Inherited async    BeforeAssign -> assign -> pause -> forwards -> resume -> Assign
Corrected async    BeforeAssign -> forwards -> assign -> Assign
Sync               BeforeAssign -> assign -> Assign
```

For delivery, use `withTopic`, `makeGroupId`, `testSubscription` (earliest offsets) and `releaseConsumer` in `test-integration/Kafka/TestEnv.hs`. Create eight partitions. Send 10 records per partition in the normal suite and 2,500 per partition in the full case. Use `SpecifiedPartition` and encode partition and sequence in the payload. Adapt `withBacklog` in `test-integration/Kafka/Integration/BatchReadyTest.hs` to enqueue a batch, flush once and match each successful delivery report under a shared deadline. `sendMessages` flushes every record individually. Confirm the preload before creating a fresh subscriber with `noAutoCommit` and `noAutoOffsetStore`.

Record callback events and check `assignment` for exactly partitions 0 through 7. Drive sync callbacks with `pollMessage`, counting every result from the first poll. Allow 30 seconds for the initial assignment. Poll with `Timeout 200` until completion or 100 consecutive timeouts. Fail on any other error. Check the topic, partition, next offset starting at zero and payload immediately. After the last record require a further one-second poll to time out. Reject another rebalance before the drain ends. On failure print the event history, assignment, per-partition counts and first discrepancy.

In `test-integration/Main.hs` add an explicit `--assignment-stress traced` or `--assignment-stress quiet` dispatch using `withArgs` to consume these options before Tasty runs. Reuse `integrationMain`'s broker checks and fresh environment. Run only the two full async strategy cases serially, with `mkTimeout 180000000` per case. Set `debug=cgrp,topic,fetch` only for traced consumers. The normal suite retains the small cases. Finish this milestone when both inherited async traces expose the reversed order and the sync controls pass. Record the broker result even if the stall never occurs.

### Milestone 2 — Route before fetch starts

In `setRebalanceCallback` keep `Membership.beginChange`, the contained `RebalanceBeforeAssign` and protocol detection in place. Remove the callback's pause, redirect and resume block, including its member-error checks and now-unused imports. Leave explicit pause and resume, revocation and unexpected-error reset unchanged.

Factor a private routing helper in `src/Kafka/Consumer/Callbacks.hs` that attempts every listed partition and returns missing identities. With no message queue it does nothing. Preserve `redirectPartitionQueue`'s existing `withForeignPtr` and `bracket` around lookup, forward and finalization. Keep `forwardPartitionsToMessageQueue` as the manual wrapper that discards missing identities. Correct its comment and retain both manual passes in `src/Kafka/Consumer.hs`. Keep the new helper private because `src/Kafka/Consumer/ConsumerProperties.hs` re-exports callback definitions.

Inside `mask_`, which defers asynchronous interruption during the transition, save the routing result before calling either assignment API. Capture a thrown routing exception locally too so the required native action still runs. Use the borrowed `pls` exactly once with `checkRebalanceCode (rdKafkaAssign kptr pls)` or `checkRebalanceError (rdKafkaIncrementalAssign kptr pls)`. A failed native action leaves pending state unchanged and propagates its error through the outer callback boundary. Preserve cooperative error destruction even on a decoding exception.

On native success call `resetPendingMessages` for eager replacement or `forgetPendingPartitions` for only the cooperative additions, as defined in `src/Kafka/Internal/Setup.hs`. Then rethrow any saved exception or raise `KafkaResponseError RdKafkaRespErrState` for missing queues. Neither failure may reach metadata capture, `Membership.publish` or `RebalanceAssign`. Document on `rebalanceCallback` that native assignment may have succeeded, delivery is unsafe and the owner must retire the consumer outside the callback. Never destroy it from the callback.

On full success retain `captureGroupMetadata` and `Membership.publish` for the ticket before the contained `RebalanceAssign`. Preserve the existing handling of unavailable metadata. Empty cooperative additions still pass the non-null empty list, leave unrelated pending data alone and publish for the new ticket without queue operations.

Exercise partial failure for each strategy using a real async subscription on an empty three-partition topic. Follow `runRebalanceProbe` in `test-integration/Kafka/Integration/PublicConsumerContractTest.hs` for the isolated child and uncaught-exception handler. Use `newConsumer` with `testSubscription` because `newAssignedConsumer` cannot exercise membership. Dispatch a separate `--assignment-route-probe` in `test-integration/Main.hs` via `runChildProbe` from `test-integration/Kafka/CallbackTestSupport.hs`. Bound the child wait below the runner's 15-second deadline.

Add a separate lookup fault that returns NULL only for the second application lookup of the target client. Leave fault 8 and its two manual async attempts in `test-integration/Kafka/Integration/PartitionListContractTest.hs` unchanged. Require all three attempts, two forwards with balanced releases, one successful native action covering all three partitions, the contained State error and only the before-event up to teardown. After the error arrives, call `pollConsumerEvents` with `Just (Timeout 0)` from the test thread to pass through the callback lock before checking absences.

Use `withTxFault 0` and `txStat 11` from `test-integration/Kafka/TransactionTestSupport.hs` to check metadata capture in the isolated fixture. Require zero calls on route failure and one before the success event on a healthy first assignment. Keep the existing native failure and decoder probes green. If the callback edit changes a literal match in `scripts/test-mutations.hs`, adjust the affected rebalance mutation and verify it still fails its intended test.

Finish with green order, delivery, failure and transaction tests. In a disposable copy move the forwards after assignment while keeping pause and resume absent. The order assertion alone must reject this change. Return to the unmodified candidate for the remaining checks.

### Milestone 3 — Prove routing survives a handoff

For both strategies in both modes, run a fresh eight-partition group through one member, two members and back to the first. Start with all eight on the first member. Join the second in the same group, then gracefully close and destroy it after the shared wave. Allow 30 seconds per transition and a local 180-second case timeout. Adapt `awaitJoin` in `test-integration/Kafka/Integration/TransactionFenceTest.hs` to check completed callbacks, distinct members in the same newer group generation and disjoint nonempty assignments covering all eight. Use `withTxFault 0` for its `sampleAssignment` observations. On return require a new completed assignment and all eight on the first member. Keep polling both active members, including during sync transitions. Count every record and fail on unexpected replay.

In the cooperative join, require an empty addition on the member that retained partitions after revoking the others. Verify its before and after events, one non-null empty incremental call and no forwards. For async callbacks add a per-client trace marker to the existing `rd_kafka_consumer_group_metadata` wrapper in `test-integration/cbits/transaction_ownership.c`. Require one capture between successful assignment and the after-event, including this empty addition. The global counter alone cannot distinguish two active clients.

After each stable transition send ten new records per partition, continuing the sequence. Require the current owner to read each one exactly once in order. Check separately the partitions that stayed with the first member and those that moved and came back. Before each membership change use `commitPartitionsOffsets OffsetCommit` per owner and verify `committed` returns the next offset on every partition. After the return wave, pause one returned partition before sending new data to it and one other partition. Check both public operation results, observe the other partition advance with no paused delivery, then resume and drain the exact missing sequence. The explicit calls also prove the pause and resume observers work outside the callback.

For a returning partition on each strategy, correlate native debug logs with the callback trace. In the native sources identified above, `src/rdkafka_assignment.c` waits for `wait_stop_cnt` to reach zero before signaling assignment completion. In `src/rdkafka_cgrp.c` normal eager unassignment then rejoins and cooperative unassignment can dispatch the next addition. Record the stop, completion and next assignment order alongside delivery evidence. A manual replacement can schedule removal and addition together, so its second pass alone does not establish a need here.

If a delayed stop actually clears the new destination, keep the initial forward and add the manual `rdKafkaAssignment` round trip only for successful nonempty async additions. Check the query result, finalize its returned list with `bracket` and re-forward only the added partitions before publication. Apply the same failure rules and extend the trace to check this extra pass. Require completion within the real callback deadline and exact delivery. Otherwise retain the single pass. Record the supported rule in [ADR-1](../adr/consumer-queue-and-teardown-ownership.md), update its timestamp and add the corresponding log entry in `docs/adr/log.md` using `okf log add`.

## Concrete Steps

Run from the repository root inside `nix develop` with Apple Container available. `just test-it` starts the private Redpanda. Use its default `127.0.0.1:39092` and a fresh fixture prefix per process. The new group and stress arguments become available in Milestone 1. Run both commands before and after the fix. Require actual named cases in the output. A build error or zero selected tests supplies no evidence.

```bash
just test-it '--test-options=-p /assignment-routing/'
just test-it '--test-options=--assignment-stress traced'
```

After Milestone 2 check the existing failure, transaction, manual assignment, pending record and notification contracts. If a rebalance mutation needed adjustment, also run `just test-mutations rebalance`.

```bash
just test-it '--test-options=-p /rebalance-errors/'
just test-it '--test-options=-p /rebalance-fence/'
just test-it '--test-options=-p /public-contract/'
```

After adding the handoff cases rerun `assignment-routing`. Run the following on the final candidate. The loop stops on the first failure. Each invocation runs both strategies on separate topics and groups.

```bash
(
  set -e
  for run in $(seq 1 120); do
    echo "Assignment run $run"
    just test-it '--test-options=--assignment-stress traced'
  done
  just test-it '--test-options=--assignment-stress quiet'
)
```

After updating ADR-1, run the log command once for that revision. Then run the unit and normal integration suites and validate the documentation. `just docs-check` includes strict ADR profile and log enforcement.

```bash
okf log add docs/adr consumer-queue-and-teardown-ownership -m 'Document when subscription callbacks forward partition queues in ADR-1.'
just test
just test-it
just docs-check
git diff --check
```

## Validation and Acceptance

Require both corrected async traces, sync controls, the rejected order reversal and no automatic pause or resume. A partial lookup failure must report the error after the required action without capturing membership or signaling success. Both modes must pass the handoff and explicit pause checks on each strategy. Existing rebalance error, transaction, manual assignment, queue notification and buffered record checks must remain green.

For each async strategy record the completed traced and quiet run counts separately. Each run must deliver exactly 20,000 matching records, offsets 0 through 2,499 on each of eight partitions, with no duplicates, unexpected errors or rescue rebalance. The target is 120 traced runs and one quiet run per strategy. Report incomplete runs as outstanding. These serial trials supplement the ordering proof and differ from the report's twelve concurrent brokers.

## Idempotence and Recovery

Bracket consumers, producers, native tracing and topic fixtures. Restore the child exception handler and disable fault injection even on timeout. Keep logging scoped to each test. On a stall preserve counts and the affected partition's fetch-start and pause sequence before cleanup. Never rebalance to turn a stalled case green. Retry with a fresh group. Inspect `just redpanda-logs` for fixture failures and use `just redpanda-down` only for a private broker started for this work.

## Interfaces and Dependencies

Keep public `Kafka.Consumer` operations and `RebalanceEvent` constructors unchanged. Reuse the queue, assignment and metadata bindings in `src/Kafka/Internal/RdKafka.chs` and callback containment in `src/Kafka/Internal/CallbackOwner.hs`. Keep fault injection and call tracing inside the integration executable. No dependency changes are required.

## Revision Note

2026-12-28 — Updated the callback sequence for the existing membership and queue ownership rules, separated partial lookup failure from manual assignment and specified how to verify ordering, reassignment and the full workload independently.
