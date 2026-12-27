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
---

# Route partition queues before rebalance assignment

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

A group member assigned eight populated partitions must read all eight. [BUG-3](../bug-reports/3-an-assigned-partition-is-sometimes-never-read-in-the-default-callback-poll-mode.md) describes a consumer that received 17,501 of 20,000 records with no error and no progress on the eighth partition. Route each partition to the application's queue before fetching can start. Prove this works on first assignment and when a partition leaves and returns.

## Progress

- [ ] A native call trace exposes the assignment order and a broker test checks every record by partition.
- [ ] Both eager and cooperative callbacks forward before assigning, without automatic pause or resume, and preserve checked failure behavior.
- [ ] Repeated assignments, group handoffs and explicit pause and resume deliver complete ordered data in both callback modes.

## Surprises & Discoveries

## Decision Log

On 2026-12-27, use pre-assignment forwarding for both protocols. The report's eager trial completed 240 traced runs, but did not establish behavior under cooperative changes or repeated stop and start. Require deterministic ordering evidence and real reassignment tests before deciding whether the callback needs a second forward.

## Outcomes & Retrospective

## Context and Orientation

A partition is an ordered stream within a topic. The consumer group assigns these streams to members. An eager rebalance replaces the full assignment. A cooperative rebalance adds or removes only the named partitions. In async mode `src/Kafka/Consumer.hs` starts a callback thread that discards returned native messages. Records must therefore flow to a separate application queue. In sync mode the application reads the consumer queue itself.

In `src/Kafka/Consumer/Callbacks.hs`, `setRebalanceCallback` currently assigns, pauses, forwards, then resumes. The native library numbers operations on two threads. The later number can enter the queue first, causing a fetch start or resume with an earlier number to be dropped. A successful pause or resume return cannot establish that fetching started. Native queue lookup can create a partition before assignment, and fetch start respects an application-set destination. See `mori://confluentinc/librdkafka`, project-relative `src/rdkafka_queue.c` and `src/rdkafka_partition.c` (source artifact URIs pending).

[ADR-1](../adr/consumer-queue-and-teardown-ownership.md) requires continuous routing and scoped queue references. Manual `assign` already forwards before assignment and restores routing after a native assignment query because a delayed fetch stop can clear it. [ADR-19](../adr/rebalance-actions-check-and-release-native-errors.md) and [ADR-15](../adr/native-clients-own-persistent-haskell-callback-bridges.md) keep callback exceptions inside Haskell, release owned errors and publish success only after checked actions. [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) protects buffered records outside a cooperative change. [ADR-20](../adr/consumer-partition-operations-report-member-errors.md) preserves application-requested pause and resume results. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) requires run-specific resources on the private broker.

## Plan of Work

### Milestone 1 — Observe routing and delivery separately

Add an `assignment-routing` group to `test-integration/Kafka/Integration/PublicConsumerContractTest.hs` alongside `rebalanceErrorTests`. Extend `test-integration/cbits/consumer_state.c` and `test-integration/Kafka/ConsumerStateSupport.hs` with an opt-in ordered trace for application calls to queue forwarding, assignment, incremental assignment, pause and resume. Reuse the existing assignment wrappers and the partition lookup wrapper in `test-integration/cbits/partition_lists.c`. Keep only scalar observations after wrapper release. Distinguish application calls from librdkafka's own pause operations. Scope tracing to the test client and reset it between callbacks.

For default and `cooperative-sticky` strategies, prove that all added partitions are forwarded before the first native assign action, and that the binding never pauses or resumes in the callback. Sync mode should make zero forwarding calls. Run against the inherited code and record the reversed order and unwanted calls even if the scheduling race does not reproduce.

Use `withTopic` in `test-integration/Kafka/TestEnv.hs` to create eight partitions. Send 2,500 numbered payloads to each explicitly, in batches with confirmed delivery. Start a fresh default subscriber from the earliest offsets with `debug=cgrp,topic,fetch` and observe its actual assignment. Poll with `Timeout 200` until completion or 100 consecutive timeouts. Fail immediately on any other error. Require offsets 0 through 2,499 with matching payloads in order on each partition. Check for trailing records with a bounded drain. Print the assigned set, per-partition counts and first discrepancy on failure. Keep a small version in the normal suite and give the full case a distinct `assignment-stress` name and a bounded test timeout adequate for traced runs.

### Milestone 2 — Route before fetch starts

In the assign arm of `setRebalanceCallback`, retain `RebalanceBeforeAssign` and protocol detection. Inside the masked transition call `forwardPartitionsToMessageQueue k assignment` before either `rdKafkaAssign` or `rdKafkaIncrementalAssign`. The helper skips sync consumers automatically. Remove the later pause, redirect and resume block and its obsolete comment and imports. Correct the helper documentation to require forwarding first. Scope temporary queue references in `redirectPartitionQueue` through forwarding and release them on exceptions as well as success.

Preserve `checkRebalanceCode`, `checkRebalanceError` and their error destruction. Reset all pending state only after eager success. Forget only the named partitions after cooperative success. Emit `RebalanceAssign` last. Keep revocation, unexpected-error reset, public `pausePartitions` and `resumePartitions`, and manual assignment semantics intact.

Exercise missing-queue handling separately. The shared helper currently skips a missing queue. Return the missing partition identities internally so the subscription callback can report a routing failure through its contained exception path and suppress the success event. Still honor the required native rebalance action, including passing the supplied list to incremental assignment even when empty. Document that the caller must retire a consumer with a failed route. Keep the manual missing-queue contract in `test-integration/Kafka/Integration/PartitionListContractTest.hs`. Extend its fault 8 to cover a partial lookup failure.

Rerun the ordering test and the real broker case on each protocol. Restore the old ordering temporarily in a disposable test change to verify that the trace rejects it. Preserve the sync control, native failure probes and callback event order.

### Milestone 3 — Prove routing survives a handoff

For each strategy and callback mode, subscribe a second member to the same group and then close it. Use bounded waits for disjoint assignments covering all partitions, then for the first member to regain all eight. Drive sync callbacks by polling and retain every delivered result. Produce fresh numbered waves after each stable transition. Finish each wave and commit its next offsets before changing membership so legitimate replay cannot hide a routing failure. Verify retained and returned partitions separately. Explicitly pause one partition after assignment, show another advances and then resume and drain the missing sequence.

Observe queue routing through a revoke and reassignment of the same partition. If the delayed stop clears forwarding, mirror the `rdKafkaAssignment` round trip in `src/Kafka/Consumer.hs` after successful assignment, release its temporary list and re-forward only the added partitions before the after-event. Retain the initial forward in all cases. Verify the query completes inside the real callback without deadlock. If no second forward is needed, record the observed stop and reassignment order that explains why. Update [ADR-1](../adr/consumer-queue-and-teardown-ownership.md) with that evidence and the resulting rule.

## Concrete Steps

Run from the repository root in `nix develop` with Apple Container available. The integration recipe starts private Redpanda. Run the first command before and after the fix. Use the second for the 20,000-record workload on each strategy.

```bash
just test-it '--test-options=-p /assignment-routing/'
just test-it '--test-options=-p /assignment-stress/'
just test-it '--test-options=-p /rebalance-errors/'
just test-it '--test-options=-p /public-contract/'
just test
just test-it
just docs-check
```

For repeated evidence use this loop in the same shell. Give every invocation a fresh fixture prefix. The first failed run must stop the loop.

```bash
(
  set -e
  for run in $(seq 1 120); do
    echo "Assignment run $run"
    just test-it '--test-options=-p /assignment-stress/'
  done
)
```

## Validation and Acceptance

Require the corrected native order on both async strategies and no automatic pause or resume. A deliberately missing route must yield a reported failure without false success. In each successful stress case require exactly 20,000 correct records, all eight partitions represented, no duplicates, no unexpected errors and no rescue rebalance. Record the completed run count, strategy and trace setting. Repeat once with debug logging off. The serial repetitions supplement the ordering test and differ from the report's twelve concurrent brokers. Only claim the runs actually completed. Both modes must also pass the handoff, explicit pause, callback failure and existing manual assignment and queue notification tests.

## Idempotence and Recovery

Bracket consumers, producers, native tracing and topic fixtures. Keep logging scoped to each test. On a stall preserve counts and the affected partition's fetch-start and pause sequence before cleanup. Never rebalance to turn a stalled case green. Retry with a fresh group. Inspect `just redpanda-logs` for fixture failures and use `just redpanda-down` only for a private broker started for this work.

## Interfaces and Dependencies

Keep public `Kafka.Consumer` operations and `RebalanceEvent` constructors unchanged. Reuse the existing native queue and assignment bindings. If [ExecPlan 21](21-fence-transactional-offset-sends-across-consumer-rebalances.md) has added membership tracking, publish valid membership only after routing and assignment succeed. [ExecPlan 22](22-remove-idle-callback-waits-from-batch-polling.md) changes callback timing. The ordering assertion must hold on either schedule. Neither plan is a prerequisite.
