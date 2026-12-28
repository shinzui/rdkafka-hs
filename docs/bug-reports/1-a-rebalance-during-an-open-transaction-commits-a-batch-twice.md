---
type: Bug Report
title: A rebalance during an open transaction commits a batch twice
description: With a consumer in the default callback poll mode, commitOffsetMessageTransaction sends offsets under a group membership the records were not read under, so a consume-transform-produce transaction that is open across a rebalance commits, and its batch is committed a second time.
generated:
  by: claude-code/claude-fable-5-2
  at: "2026-12-26T06:45:00Z"
bugId: BUG-1
status: fixed
fixedVersion: unreleased
resolution: Async subscribers stage offsets with the read membership and reject stale work with an abort-required error. Both replay tests verified 2,000 distinct committed outputs and offset 500 on each of four partitions after abort and recovery.
severity: data-loss
origin: mori://shinzui/rdkafka-hs-kenshou/plans/5-verify-recovery-from-broker-network-and-process-faults
affects: mori://shinzui/rdkafka-hs
affectedVersion: "1.1.0.0"
environment: rdkafka-hs 1.1.0.0 from Hackage on GHC 9.12.4 with librdkafka 2.15.0, against one Redpanda v26.2.1 broker; aarch64 macOS. hw-kafka-client 5.3.0 behaves the same on the same librdkafka and broker.
observed: Two workers moved an input topic of 2,000 records to an output topic in transactions of 50 records that carried the offsets read. The second worker joined the group while the first had a transaction open. A reader at read_committed found 2,400 records in the output topic, 400 of them a second copy of an input record. Every call of both workers returned success, and no worker reported an error.
expected: A transaction that carries the offsets of the records it moved commits only while the consumer still holds the membership it read those records under. After a rebalance the send of the offsets or the commit fails, the application aborts, and each input record has exactly one committed output record.
reproduction:
  - Create an input topic with four partitions and write 2,000 records to it. Create an output topic.
  - Start a worker with newConsumer in the default callback poll mode, subscribed to the input topic with enable.auto.commit=false and isolation.level=read_committed, and a transactional producer. In a loop it calls pollMessageBatch, and for the records of each partition beginTransaction, produceMessage for each record, flushProducer, commitOffsetMessageTransaction for the last record, commitTransaction.
  - In the worker's third transaction, wait after flushProducer and before commitOffsetMessageTransaction.
  - Start a second worker of the same kind in the same group, with a transactional identifier of its own. Wait until the group is stable with two members, then let the first worker go on.
  - When the group's lag is zero, read the output topic at read_committed and count the records for each input record.
  - In mori://shinzui/rdkafka-hs-kenshou, `just scenario released rdkafka/transaction/concurrency/rebalance-during-transaction` does this and fails the checks one-output-per-input@rpk-committed/0 and one-output-per-input@client-committed/0; with `--set transform.rebalances=in-poll` the same scenario passes.
workaround: Create the consumer with callbackPollMode CallbackPollModeSync, so that a rebalance is served only inside the application's own polls, and read with pollMessage. Count the revocations in a rebalance callback, and when a poll served one, drop the records of earlier polls that are not yet in a committed transaction. pollMessageBatch is not available in that mode.
reviews:
  - kind: model
    reviewer: claude-code/claude-fable-5-2
    reviewed_at: "2026-12-26T06:45:00Z"
    document_timestamp: "2026-12-26T06:45:00Z"
    scope: technical-accuracy
    outcome: commented
    provider: Anthropic
    model: claude-fable-5-2
    effort: unspecified
    context: Author self-check against the v1.1.0.0 source of src/Kafka/Consumer.hs, src/Kafka/Consumer/Callbacks.hs, src/Kafka/Transaction.hs and src/Kafka/Internal/RdKafka.chs, against librdkafka 2.15.0's examples/transactions.c, and against runs of the rdkafka-hs-kenshou suite on Redpanda v26.2.1 with both clients; not an independent review. The suggested repairs are untested.
---

# A rebalance during an open transaction commits a batch twice

Implementation plan — [ExecPlan 21 · Fence transactional offset sends across consumer rebalances](../plans/21-fence-transactional-offset-sends-across-consumer-rebalances.md)

A worker that consumes, transforms and produces puts the offsets it has read into the
transaction that holds its output, so that the output and the progress commit together
or not at all. Kafka protects this against a worker that has lost its partitions: the
offsets go to the broker with the consumer's group membership, and a broker refuses
offsets from a membership that is no longer current. The protection works only if the
membership sent is the one the records were read under.

In rdkafka-hs 1.1.0.0 it is not. `commitOffsetMessageTransaction` in
`src/Kafka/Transaction.hs` calls `rdKafkaSendOffsetsToTransaction` in
`src/Kafka/Internal/RdKafka.chs`, which reads `rd_kafka_consumer_group_metadata` from
the consumer at the moment of the call. And in the default callback poll mode,
`CallbackPollModeAsync`, `newConsumer` starts `runConsumerLoop`
(`src/Kafka/Consumer.hs`), a thread that serves the consumer's events every 100 ms.
A rebalance is one of those events: the thread runs the rebalance callback, which
unassigns and assigns in `setRebalanceCallback` (`src/Kafka/Consumer/Callbacks.hs`),
and librdkafka then rejoins the group. All of this can happen while the application
is between its poll and its `commitOffsetMessageTransaction`. The call then sends the
offsets of records read under the old membership with the new one. The broker accepts
them and the transaction commits. Whoever holds the partition after the rebalance,
which may be the same worker, started at the last committed offset, before those
records, and moves them again.

Nothing in the API lets an application prevent this in the default mode. It cannot
take the group metadata when it polls and pass it later, and it is not told that a
rebalance was served unless it installs a rebalance callback and checks it before
every send of offsets, which still leaves the time between the check and the call.

## Evidence

`mori://shinzui/rdkafka-hs-kenshou` runs the reproduction above as the scenario
`rdkafka/transaction/concurrency/rebalance-during-transaction`. On rdkafka-hs 1.1.0.0
and on hw-kafka-client 5.3.0, with librdkafka 2.15.0 and Redpanda v26.2.1:

| Rebalances served | Group when the first worker goes on | Committed output records | Inputs with two outputs |
|-------------------|-------------------------------------|--------------------------|-------------------------|
| in the background (default) | `Stable`, two members | 2,400 | 400 |
| in the worker's polls | `PreparingRebalance`, two members | 2,000 | 0 |

The same happened without a second worker, during a broker fault. In a run of
`rdkafka/recovery/concurrency/transaction-through-leader-loss` that killed the group
coordinator, the consumer's log showed the session time out six seconds into an open
transaction, the revocation delegated to the application and `unassign()` called in
the same millisecond, the group rejoined nine seconds later, and the open
transaction's `send_offsets_to_transaction` accepted four seconds after that. The run
ended with 8,788 committed output records for 8,738 input records.

librdkafka's own example of this pattern, `examples/transactions.c`, relies on the
rebalance being served in the application's poll: its rebalance callback aborts or
commits the open transaction before it lets the partitions go.

## Suggested repair

Untested. Any of these would close it; the first is the one the Java client's API has.

1. Let the application take the consumer's group metadata when it polls, and pass it
   to the function that sends offsets, so that a broker refuses offsets from a
   membership that has since changed. This fits the function requested in
   `mori://shinzui/rdkafka-hs/okf/improvement-requests/concepts/IR-4`, which sends the
   offsets of several partitions in one call.
2. Make `pollMessageBatch` available in `CallbackPollModeSync`, and say in the
   documentation of `Kafka.Transaction` and of `CallbackPollMode` that a consumer
   whose offsets go into transactions must use that mode.
3. Refuse `commitOffsetMessageTransaction` for a consumer in `CallbackPollModeAsync`
   whose rebalance callback has run since the application's last poll.
