---
id: 21
slug: fence-transactional-offset-sends-across-consumer-rebalances
title: "Fence transactional offset sends across consumer rebalances"
kind: exec-plan
created_at: 2026-12-27T23:03:18Z
intention: "intention_01mawvwdzmevjv1xbsxa02hjn2"
provenance:
  created_by:
    model: "gpt-6.3-astra"
    harness: "codex-cli"
    at: 2026-12-27T23:03:18Z
---

# Fence transactional offset sends across consumer rebalances

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

A worker reads input, writes output and commits the next input offset in one Kafka transaction. When a second worker joins, Kafka can redistribute partitions while that transaction is still open. [BUG-1](../bug-reports/1-a-rebalance-during-an-open-transaction-commits-a-batch-twice.md) counted 2,400 committed outputs for 2,000 inputs because the first worker sent old offsets using its new membership. Make that send fail safely. The worker must be able to abort, read again from committed progress and finish with exactly one visible output per input.

## Progress

- [ ] A two-member broker test demonstrates the old send succeeding after a witnessed handoff and distinguishes it from an ordinary successful transaction.
- [ ] The existing send rejects ambiguous reads and a batch carrying its own membership can commit fresh reads after reassignment.
- [ ] Recovery produces exactly 2,000 distinct committed outputs, with correct source offsets and balanced native resources.

## Surprises & Discoveries

## Decision Log

On 2026-12-27, choose a conservative guard for existing async subscribers plus an explicit batch API for continuing on the same consumer. A public `ConsumerRecord` can be reconstructed or retained across arbitrarily many polls. Updating one “last poll” snapshot would authorize an old record again. Preserve the record constructor and document the trade-off that the old API can require a fresh consumer after a rebalance.

## Outcomes & Retrospective

## Context and Orientation

In `src/Kafka/Consumer.hs`, `newConsumer` starts a background thread in default async mode. `setRebalanceCallback` in `src/Kafka/Consumer/Callbacks.hs` replaces assignments in eager groups and changes only listed partitions in cooperative groups. A rebalance can return the same partition to the same worker under a new group generation, the broker's identifier for that round of membership. Seeing the partition in `assignment` proves too little.

`commitOffsetMessageTransaction` in `src/Kafka/Transaction.hs` converts the record to its offset plus one via `src/Kafka/Consumer/Convert.hs`. `rdKafkaSendOffsetsToTransaction` in `src/Kafka/Internal/RdKafka.chs` fetches live metadata just before sending. The seven fields in `src/Kafka/Consumer/Types.hs` carry no link to the reader. The broker can reject obsolete metadata only if it receives that metadata. A transaction error tells the caller whether to retry, abort the transaction, or retire the producer.

[ADR-16](../adr/transaction-errors-are-decoded-within-native-ownership.md) requires scoped native metadata, partition lists and fully decoded error flags. [ADR-19](../adr/rebalance-actions-check-and-release-native-errors.md) requires checked assignment and contained failures. [ADR-1](../adr/consumer-queue-and-teardown-ownership.md) and [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) require client lifetime through cleanup and release of every polled message. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) provides private broker fixtures.

## Plan of Work

### Milestone 1 — Hold a transaction across a real group change

Extend `atomicOffsets` coverage in `test-integration/Kafka/Integration/TransactionErrorTest.hs` with a separate `rebalance-fence` group. Use `withTopic`, `makeGroupId` and `releaseConsumer` from `test-integration/Kafka/TestEnv.hs`. Start with four populated partitions, a single default subscriber, automatic commit and offset storage disabled, and a producer with a unique transactional ID. Poll a batch, process one partition, flush its output and hold the offset send. Join a second member of the same group. Signal revocation and completed reassignment from callbacks using nonblocking writes to synchronization variables. Wait outside the callbacks for both members to own disjoint nonempty sets covering all four partitions. Fail on timeout.

Resume the old send. Record the wrong success on the inherited code and make the regression expect an abort-required failure. Include a control with no group change that commits normally. Extend `test-integration/cbits/transaction_ownership.c` and `test-integration/Kafka/TransactionTestSupport.hs` to count actual sends and observe their group generation and member identity without retaining borrowed pointers. The old path should demonstrate that the later generation reached the producer.

### Milestone 2 — Keep the read membership through the send

In `src/Kafka/Internal/Setup.hs` give each async subscriber a private identity and a generation of local assignment state. Start unassigned. Invalidate before any rebalance action, even on loss or error. Publish a fresh valid identity only after successful assignment, including cooperative changes. Invalidate on manual replacement, close and destruction. Keep this state independent of the callback lock so a callback never reacquires the lock that invoked it. Update positional `KafkaConf` matches throughout `src/` if its shape changes.

For the existing API, remember the first assignment that delivered records. Cover `pollMessage`, `pollMessageAttributed` and `pollMessageBatch`. Sample state on both sides of unlocked queue reads. A first poll can start before the first assignment. Allow that case when only the initial assignment could have supplied a record. Test it with the existing `atomicOffsets` case. Treat a successful read spanning two possible assignments as ambiguous. Update the delivery state atomically before returning the record. Once delivered records could belong to an earlier assignment, neither empty polls, fresh records nor reacquiring the same partition can clear the ambiguity.

For an async subscriber reject missing evidence or ambiguity before sending, using `KafkaBadSpecification` with recovery guidance in `TxError` (abort required, neither fatal nor retriable). Document the existing caller obligation to use the actual reading consumer. Leave sync callers responsible for serializing their polls and revocations and retain manual-only consumer behavior. Verify synthetic record tests with `newAssignedConsumer` still reach native code.

Capture immutable group metadata for the assignment while callbacks are excluded, before releasing its first batch to the worker. Use the same snapshot for eligible legacy sends. For unlocked single reads establish the snapshot at successful assignment before publishing valid state. In `src/Kafka/Internal/RdKafka.chs` bind `rd_kafka_consumer_group_metadata_write`, `rd_kafka_consumer_group_metadata_read` and `rd_kafka_mem_free`. Copy the serialized bytes into Haskell, free the buffer and destroy the original handle in exception-safe scopes. Fail closed on missing metadata or conversion failure without disabling ordinary consumption. These bytes are private to this process and library build. Never persist or log them.

In `src/Kafka/Transaction.hs` expose an opaque `TransactionRecord` containing a copied record, reader identity, assignment identity and shared snapshot. Add `pollTransactionBatch` with the same arguments and per-item errors as `pollMessageBatch`, a read-only `transactionRecord` accessor, and `commitTransactionRecordOffset` taking producer, consumer, wrapped record and timeout. Factor the batch acquisition into a private helper shared by both entry points so the snapshot and records are paired inside the same callback exclusion interval. Keep fatal, capacity, timeout and sync rejection behavior. Register any private module in `rdkafka-hs.cabal`.

Check reader and assignment identity, reconstruct a temporary metadata handle from the saved bytes, then use `rdKafkaSendOffsetsToTransaction'` with that exact handle. Never refresh metadata on retry. A rebalance between validation and native send must still leave the old metadata on the wire. Avoid holding the callback lock during broker I/O. Keep the temporary handle, error decoding and cleanup within their ownership scopes. Verify wrong-reader, old-after-new-poll, retained-partition and retry cases, including a test barrier immediately before the native send. Local rejection makes zero sends. At the barrier the broker must see the original membership or the call must fail locally.

### Milestone 3 — Show safe replay and document migration

Scale the case to 2,000 uniquely labelled inputs and transactions of 50 from one partition at a time. Hold the third transaction. Abort it on rejection, discard all old work, and resume each partition at its committed next offset, explicitly seeking retained partitions or recreating the legacy consumer. Exercise fresh wrapped records on the same reassigned consumer. Initialize a distinct transactional producer per worker. Use a fresh `read_committed` reader, which hides aborted writes, and drain through the end of the output, including a bounded check for trailing duplicates. Compare the complete frequency map and each group's source progress against the produced input. Document both recovery paths in `README.md`, the public function comments and `CHANGELOG.md`.

## Concrete Steps

From the repository root enter `nix develop` if the development shell is inactive. With Apple Container running, use the first focused test before the fix and after each milestone. The integration recipe starts the private broker.

```bash
just test-it '--test-options=-p /rebalance-fence/'
just bindings-inventory
just bindings-check
just test-it '--test-options=-p /transaction-errors/'
just test-it '--test-options=-p /consumer-properties/'
just test
just test-it
just docs-check
```

Keep the refreshed `docs/bindings.md`. The first run should fail on the stale success. The repaired run must actually select the new cases, pass them and leave the full suites green.

## Validation and Acceptance

Require the witnessed group change, rejection, successful abort, unchanged offsets and invisible aborted output before replay. Then require all 2,000 keys exactly once and zero input lag. A stable member still commits the next offset. Verify both eager and cooperative callbacks and an intervening poll. Check metadata, buffers, lists and errors balance on success, null results, decoding exceptions and cancellation using the existing native counters and a deliberately retained-object control. A change back to live metadata must fail the send-boundary test.

## Idempotence and Recovery

Use fresh run-prefixed topics, groups and transactional IDs. Bound waits, release test barriers in cleanup and abort open transactions before releasing producers. Never retry a stale record under fresh metadata. If assignment or broker startup times out, inspect `just redpanda-logs` and rerun with fresh fixtures. Stop only a broker started for this work with `just redpanda-down`.

## Interfaces and Dependencies

Keep `commitOffsetMessageTransaction` and its `Maybe TxError` result. The new send also advances one partition by one record. [IR-4](../improvement-requests/4-send-the-offsets-of-several-partitions-to-a-transaction-in-one-call.md) covers multi-partition sends separately. The native contract is in `mori://confluentinc/librdkafka`, project-relative `src/rdkafka.h` (source artifact URI pending). Preserve the existing toolchain. Coordinate edits to the batch critical section with [ExecPlan 22](22-remove-idle-callback-waits-from-batch-polling.md) and assignment publication with [ExecPlan 23](23-route-partition-queues-before-rebalance-assignment.md). Neither is a prerequisite.
