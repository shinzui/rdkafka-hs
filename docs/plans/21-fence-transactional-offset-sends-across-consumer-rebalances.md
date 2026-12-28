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
  reviews:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T19:31:45Z
      verdict: "changes-requested"
      note: "The metadata round trip rejects non-ASCII group IDs. Cover mixed poll APIs, pause before metadata selection, and verify replay through partition EOF."
  revisions:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T19:31:48Z
      mode: "update"
      note: "Use lossless membership snapshots, cover every delivery path and shutdown, and specify observable handoff, race and replay checks."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T22:19:17Z
      mode: "implement"
      note: "Implement and verify assignment fencing, transactional batches and replay after a handoff."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T23:12:34Z
      mode: "implement"
      note: "Complete replay for both reader APIs, challenge the send race with live metadata and verify the repair."
---

# Fence transactional offset sends across consumer rebalances

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

A worker reads input, writes output and commits the next input offset in one Kafka transaction. When a second worker joins, Kafka can redistribute partitions while that transaction is still open. [BUG-1](../bug-reports/1-a-rebalance-during-an-open-transaction-commits-a-batch-twice.md) counted 2,400 committed outputs for 2,000 inputs because the first worker sent old offsets using its new membership. Make that send fail safely. The worker must be able to abort, read again from committed progress and finish with exactly one visible output per input.

## Progress

- [x] 2026-12-28 — The stable control committed offset 1. Against inherited code, both witnessed handoffs failed the stale-send assertion. The observer matched the later membership, from generation 1 to 2 for range and 1 to 3 for cooperative-sticky.
- [x] 2026-12-28 — Both APIs rejected stale reads before native entry. Both paused sends used the original membership and required abort. Restoring live lookup in an isolated copy failed both race assertions with sent generation 2 and read generation 1. A fresh wrapped read committed after reassignment.
- [x] 2026-12-28 — Both recovery cases saw 100 committed outputs and unchanged source positions after abort. Reader recreation with range and rewind with cooperative-sticky each yielded 2,000 labels once through EOF, next offset 500 on all four partitions and 40 balanced reconstructed metadata owners.

## Surprises & Discoveries

On 2026-12-28 a C probe in the development shell constructed group metadata with generation 42, member `member` and no instance ID. The native writer succeeded for both names below. Its reader checks each byte for printability. Rebuilding from the four public getters preserved both names after destroying the original.

```text
version=2.15.0 locale=C.UTF-8
group=group read=OK
field copy=OK
group=grüppe read=Input buffer group id is not safe
field copy=OK
```

## Decision Log

On 2026-12-27, choose a conservative guard for existing async subscribers plus an explicit batch API for continuing on the same consumer. A public `ConsumerRecord` can be reconstructed or retained across arbitrarily many polls. Updating one “last poll” snapshot would authorize an old record again. Preserve the record constructor and document the trade-off that the old API can require a fresh consumer after a rebalance.

On 2026-12-28, use strict copies of the native membership fields to preserve group names across locales. Keep one snapshot per assignment and share it across records. Count successful wrapped reads in the existing API's history too, because the accessor exposes a plain record that a caller can keep.

On 2026-12-28, recheck local assignment after a successful native send. The observer sees the arguments passed to the library. Broker enforcement depends on the negotiated offset commit protocol, so a completed local handoff during the call must still tell the caller to abort. A send only stages offsets. The caller must honor that error and never commit the affected transaction.

## Outcomes & Retrospective

The 18 rebalance-fence cases distinguish a rejected send, a staged offset and a committed result. A separate simulated native success exercises the post-send check independently of broker rejection. The two real races check the membership passed to the native call. Both replay cases check committed input positions and read output to partition EOF. [ADR-28](../adr/transactional-offsets-use-the-read-membership.md) records the recovery contract and the limitation of plain records.

On 2026-12-28, the local Redpanda run passed all 825 integration tests and the unit suite passed all 78 tests. The transaction mutation control passed 70 tests and each of the 13 compiled changes failed its intended assertion. After expanding a private type alias in the public accessor signature, Haddock built and all 78 unit and 70 transaction tests passed again. The binding inventory and documentation checks passed. Mori reported the existing schema hash warning in `mori.dhall`.

## Context and Orientation

In `src/Kafka/Consumer.hs`, `newConsumer` starts a background thread in default async mode. `setRebalanceCallback` in `src/Kafka/Consumer/Callbacks.hs` replaces assignments in eager groups and changes only listed partitions in cooperative groups. A rebalance can return the same partition to the same worker under a new group generation, the broker's identifier for that round of membership. Seeing the partition in `assignment` proves too little.

`commitOffsetMessageTransaction` in `src/Kafka/Transaction.hs` converts the record to its offset plus one via `src/Kafka/Consumer/Convert.hs`. `rdKafkaSendOffsetsToTransaction` in `src/Kafka/Internal/RdKafka.chs` fetches live metadata just before sending. The seven fields in `src/Kafka/Consumer/Types.hs` carry no link to the reader. The broker can reject obsolete metadata only if it receives that metadata. A transaction error tells the caller whether to retry, abort the transaction, or retire the producer.

[ADR-16](../adr/transaction-errors-are-decoded-within-native-ownership.md) requires scoped native metadata, partition lists and fully decoded error flags. [ADR-19](../adr/rebalance-actions-check-and-release-native-errors.md) requires checked assignment and contained failures. [ADR-1](../adr/consumer-queue-and-teardown-ownership.md) and [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) require client lifetime through cleanup and release of every polled message. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) provides private broker fixtures.

[ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) gives an admitted poll's fatal error priority over validation. The polls in `src/Kafka/Consumer.hs` use `withRecordPoll` from `src/Kafka/Internal/Setup.hs` to admit a call before native access and let destruction wait for cleanup. `waitForRecords` retries empty reads in slices of at most 50 ms. Each batch slice holds the callback lock through copying and release. Single reads run unlocked. [ExecPlan 22](22-remove-idle-callback-waits-from-batch-polling.md) already moved the background delay outside that lock. Preserve these boundaries. [ADR-14](../adr/seek-reports-ordered-member-errors-and-preserves-initiation-semantics.md) explains why replay needs a positive seek timeout and stable ownership during rewind.

## Plan of Work

### Milestone 1 — Hold a transaction across a real group change

Extend `atomicOffsets` coverage in `test-integration/Kafka/Integration/TransactionErrorTest.hs` with a separate `rebalance-fence` group. Use `withTopic`, `makeGroupId` and `releaseConsumer` from `test-integration/Kafka/TestEnv.hs`. Start with four populated partitions, a single default async subscriber with `noAutoCommit`, `noAutoOffsetStore`, `Earliest` and `isolation.level=read_committed`, and an initialized producer with a unique transactional ID. Use a bounded loop around `pollMessageBatch` until there is a record from each partition. Keep those records for the moved and retained partition checks. Begin a transaction, process one partition, confirm output delivery and hold the offset send.

Join a second member of the same group. Run separate cases with `partition.assignment.strategy` set to `range` and `cooperative-sticky` on both members. Follow `handoff` in `test-integration/Kafka/Integration/BatchReadyTest.hs` for nonblocking event signals. Witness first-member revocation and subsequent successful assignment. Cooperative callbacks describe changes and may add zero partitions. Outside callbacks wait for full `assignment` results that are disjoint, nonempty and cover all four partitions. Require both members to report the same later generation in these classic groups. Bound the wait and fail with the events and assignments seen.

Extend `test-integration/cbits/transaction_ownership.c` and `test-integration/Kafka/TransactionTestSupport.hs` to count offset sends separately from other transaction calls. Copy generation and member ID using native getters while the metadata is valid. For independent samples, add an opt-in hook to the existing `rd_kafka_assignment` wrapper in `test-integration/cbits/seek_faults.c`. During explicit assignment queries before the join and after the handoff, acquire and release metadata using the real native functions within the call. Exclude test samples from application counts. Never retain a borrowed pointer. The send observer proves what reached librdkafka. Use the real transaction result, committed offsets and output visibility for broker evidence.

Resume the old send. On inherited code demonstrate success with the later generation, abort the test transaction in cleanup and record the failing assertion. The repaired case expects an abort-required local failure with zero sends. In a separate stable group require one send with the read membership and a successful commit of the next offset. A timeout, an unrelated error or zero selected tests cannot establish the regression.

### Milestone 2 — Keep the read membership through the send

Give each async subscriber a unique reader identity and a monotonically increasing local assignment number in `KafkaConf` in `src/Kafka/Internal/Setup.hs`. Set the mode in `newConsumer` from the effective poll mode and whether the topic set is empty, before installing the native client. Clearing a queue on close must never select the manual path. Keep the state in one atomic reference independent of the callback and lifecycle locks. Store only Haskell values, with no reference back to the client.

Start unassigned. At entry to `setRebalanceCallback`, invalidate the previous number before list decoding, user callbacks or native actions, including loss and arbitrary errors. Publish a fresh assignment only after the checked assign and queue routing succeed, before `RebalanceAssign`. This includes an empty cooperative addition with retained partitions. Leave failures and revocations invalid. Invalidate on manual replacement of a subscription, close and destruction. Prevent a late callback from republishing over shutdown. A callback must never reacquire the lock that invoked it.

Capture group metadata once inside that successful assignment before publication. In `src/Kafka/Internal/RdKafka.chs`, bind the public `rd_kafka_consumer_group_metadata_` functions ending in `group_id`, `generation_id`, `member_id`, `group_instance_id` and `new_with_genid`. Copy the borrowed strings as strict byte strings before destroying the original handle. Preserve an absent instance ID as a null pointer. Keep the signed 32-bit generation (member epoch for the consumer protocol). Treat a missing or empty group or member, a nonpositive generation or null metadata as missing evidence for a subscribed send. Never call a getter or the metadata destructor on null. Prove round-trip field equality first, including `grüppe`, absent and present instance IDs, then verify a real stable commit. Never log or persist the snapshot.

Track three states for plain records. Initially none have been delivered. After a successful read the history identifies one assignment or is permanently ambiguous. Update this atomically before returning any successful record from `pollMessage`, `pollMessageAttributed`, `pollMessageBatch` or `pollTransactionBatch`, including a mixed batch with errors. In `pollRecord` sample immediately around each unlocked queue read. Allow a read starting before first assignment only if exactly that initial assignment could have supplied it. Account for a record arriving during initial routing by marking that assignment in progress and associating the first read with its number. It cannot authorize a send until successful publication. Keep the existing `atomicOffsets` case green. A read spanning two possible assignments or a delivery followed by invalidation permanently disqualifies plain records on this consumer. Empty reads, errors, fresh polls and reacquiring the same partition cannot reset history.

Expose the interface below from `src/Kafka/Transaction.hs`. Put the shared batch worker and opaque record construction in a private module such as `src/Kafka/Internal/ConsumerBatch.hs` registered in `rdkafka-hs.cabal`. Move shared polling helpers there as needed to avoid an import cycle. Pair records with reader, assignment number and shared snapshot inside the successful slice. A missing snapshot leaves ordinary consumption working and any returned wrapper permanently ineligible to send. Reject manual-only use of the new poll with `KafkaBadSpecification` before consuming records. Preserve the existing manual and synchronous paths for `commitOffsetMessageTransaction`, including the `newAssignedConsumer` synthetic record tests. Document that sync callers serialize polls and discard revoked work.

Enter `withRecordPoll` exactly once per public batch call. Preserve the shutdown state error before any native access, fatal precedence, sync rejection, capacity checks, timeout budget, first partial batch and release of every message. Test destruction during an idle transactional poll and during copying, plus a post-destroy call with zero native reads, using `test-integration/Kafka/Integration/DestroyTest.hs`. Keep graceful close and sends serialized with teardown.

For a plain record require the original reading consumer and unambiguous history matching the active assignment. The caller must supply that consumer because plain records cannot prove their origin. For a wrapped record compare its own reader and assignment with current state independently of plain history. Missing evidence, mismatch or ambiguity returns `Just (TxError (KafkaBadSpecification guidance) False False True)` before allocating a list or sending. Tell callers to abort and rewind, and to recreate the consumer for further plain sends. Exercise a retained partition, a moved partition, a wrong reader, an intervening fresh poll, and an old wrapper projected to a plain record after a fresh poll. Assert all flags and zero sends for each rejection.

After validation allocate the singleton list, rebuild temporary metadata from the saved fields, then call `rdKafkaSendOffsetsToTransaction'` outside the callback lock. Bracket each owner through complete error decoding. On a native failure preserve its flags. An allowed retry uses identical offsets and membership, and rechecks eligibility. If the assignment changed during a successful native call, return the local abort-required error. Test a retriable error with and without a handoff before retry.

Force the race on each send path. Add a one-shot pause to the existing list allocation observer in `test-integration/cbits/partition_lists.c`. Arm it for the sender's first allocation after validation, before either reconstruction or a possible live lookup. Let other allocations proceed. Complete the handoff while paused, release the sender and require the native observer to see the original generation and member. A pause inside the send alone is too late to distinguish a live lookup. Require no success to escape, abort and verify unchanged progress. Temporarily substitute the live metadata helper after the pause and prove that the identity assertion fails, then restore the saved path.

### Milestone 3 — Show safe replay and document migration

Use four fresh input partitions with 500 confirmed records each, labelled by partition and sequence, and one output partition. Give each worker its own initialized transactional producer. Buffer partial batches by partition in offset order. Process 50 contiguous records from one partition per transaction, sending the last record's next offset once. After two commits save all four committed source positions, including any unset ones. Hold transaction three after all 50 deliveries and before the send. Join the second member as in Milestone 1 and keep both workers from committing until the stale send is rejected and the abort succeeds.

Require unchanged source positions and exactly the first 100 outputs visible before replay. Discard both workers' buffered work. For wrapped reads keep the original consumer, wait for stable ownership, and call `rewindConsumer` on each member with a positive timeout. Check every result and restart recovery if assignment changes during the lookup and seek. The first replayed record per partition must be at its committed next offset, or zero when unset. Confirm a fresh wrapped send on the original reassigned consumer succeeds. For the plain API exercise consumer recreation in a separate case with fresh fixtures. Rejoin the same group and wait for the resulting handoff before reading again.

At each visibility checkpoint pause writers after all transactions settle. Assign a fresh `read_committed` reader to the output from the beginning with `enable.partition.eof=true`. Follow `collectUntilEofs` in `test-integration/Kafka/Integration/AttributedErrorTest.hs` to read through the partition end marker and a bounded trailing check. Fail on timeout waiting for that marker. Count every visible record, including any beyond the expected total. Transaction control records can occupy offsets, so compare the complete map of labels to counts. At completion require all 2,000 labels once each and the group's committed next position 500 on each source partition. Document both recovery paths in `README.md`, the public function comments and `CHANGELOG.md`.

## Concrete Steps

From the repository root enter `nix develop` if the development shell is inactive. On Apple Silicon macOS with Apple Container running, check whether the private broker at `127.0.0.1:39092` is already up. A stopped broker is expected on a fresh checkout. The integration recipe starts it. After adding the Milestone 1 tests, run the focused group before the fix and after each milestone.

```bash
just redpanda-status
just test-it '--test-options=-p /rebalance-fence/'
```

Expect the stale send to succeed and fail the assertion on the inherited code. Check that the control passes. From Milestone 2 onward require the selected cases to run and pass. Refresh the inventory when changing native bindings, run the affected groups, then run the complete suites and documentation checks for the final candidate.

```bash
just bindings-inventory
just bindings-check
just test-it '--test-options=-p /transaction-errors/'
just test-it '--test-options=-p /consumer-properties/'
just test-it '--test-options=-p /batch-ready/'
just test-it '--test-options=-p /destroy/'
just test-it '--test-options=-p /messages/'
just test-it '--test-options=-p /fatal/'
just test-it '--test-options=-p /rebalance-errors/'
just test-mutations transaction
just test
just test-it
just docs-check
```

Keep the refreshed `docs/bindings.md`. Expect no inventory diff from `bindings-check`, no test failures and successful bundle and Mori validation. Verify this plan's Markdown links and language tags separately because `docs-check` does not inspect the plan body.

## Validation and Acceptance

Require the witnessed group change, rejection, successful abort, unchanged offsets and invisible aborted output before replay. Then require all 2,000 keys exactly once and zero input lag. A stable member still commits the next offset. Verify both eager and cooperative callbacks and an intervening poll. A change back to live metadata must fail the race test even if a later check rejects the transaction.

Count acquired and destroyed original and reconstructed metadata separately. Extend the existing destroy observer to match each owned pointer and reuse the list and error counters. Verify zero outstanding owners before garbage collection on success, missing metadata, copy or decoder exceptions and cancellation. Inject a null capture and verify ordinary polling still works, no null destructor runs and no subscribed send falls back to live metadata. A deliberately retained object must register as outstanding until explicitly released. Keep the manual tests' existing one-acquisition checks.

## Idempotence and Recovery

Use fresh run-prefixed topics, groups and transactional IDs. Bound waits, release test barriers in cleanup and abort open transactions before releasing producers. Never retry a stale record under fresh metadata. If assignment or broker startup times out, inspect `just redpanda-logs` and rerun with fresh fixtures. Stop only a broker started for this work with `just redpanda-down`.

## Interfaces and Dependencies

Keep `commitOffsetMessageTransaction` and its `Maybe TxError` result. Export `TransactionRecord` without its constructor or writable fields. The accessor returns the copied record. Only the wrapper proves which consumer and assignment delivered it. With `ByteString` from `Data.ByteString`, the new public signatures in `Kafka.Transaction` are

```haskell
pollTransactionBatch :: MonadIO m =>
  KafkaConsumer -> Timeout -> BatchSize ->
  m [Either KafkaError TransactionRecord]

transactionRecord :: TransactionRecord ->
  ConsumerRecord (Maybe ByteString) (Maybe ByteString)

commitTransactionRecordOffset :: MonadIO m =>
  KafkaProducer -> KafkaConsumer -> TransactionRecord -> Timeout ->
  m (Maybe TxError)
```

Each send stages one partition's next offset. [ExecPlan 24](24-send-offsets-for-multiple-partitions-in-one-transaction-call.md) covers [IR-4](../improvement-requests/4-send-the-offsets-of-several-partitions-to-a-transaction-in-one-call.md) separately. If its common sender is present, apply the same plain-record eligibility rules to bare positions. Coordinate assignment publication with [ExecPlan 23](23-route-partition-queues-before-rebalance-assignment.md). Neither plan is a prerequisite.

Keep the existing toolchain. See `mori://confluentinc/librdkafka`, project-relative `librdkafka/src/rdkafka.h` for the public functions, `librdkafka/src/rdkafka_cgrp.c` for metadata ownership and `librdkafka/src/rdkafka_txnmgr.c` for the offset commit request. Source artifact URIs are pending. That request includes membership fields starting at protocol version 3. Document this limit when explaining broker protection after the local check.

Revision 2026-12-28 — Replaced the lossy metadata round trip, covered mixed polling and destruction, and made the handoff, send race and complete replay independently observable.
