---
id: 24
slug: send-offsets-for-multiple-partitions-in-one-transaction-call
title: "Send offsets for multiple partitions in one transaction call"
kind: exec-plan
created_at: 2026-12-27T23:05:07Z
intention: "intention_01mawvzn72ehcb5qrst60cr53p"
provenance:
  created_by:
    model: "gpt-6.3-astra"
    harness: "codex-cli"
    at: 2026-12-27T23:05:07Z
---

# Send offsets for multiple partitions in one transaction call

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

[IR-4](../improvement-requests/4-send-the-offsets-of-several-partitions-to-a-transaction-in-one-call.md) describes a worker that reads two partitions, transforms the records and wants the output and both input positions committed together. Redpanda refused the second offset send in one transaction. Give the worker a single public call for all its positions. A committed reader should see the output and the group should advance on both partitions. Aborting should do neither.

## Progress

- [ ] One public call sends two distinct next positions once and proves commit and abort on the private broker.
- [ ] Validation, transaction errors, cleanup and the existing single-record API pass their regression checks.
- [ ] A published tag passes the broker suite and a released worker completes a real multi-partition transaction on Redpanda.

## Surprises & Discoveries

## Decision Log

On 2026-12-27, choose explicit next positions, matching `commitPartitionsOffsets`. This lets callers specify their processed boundary even when they have fetched further ahead. Only the record helper adds one.

## Outcomes & Retrospective

## Context and Orientation

An offset identifies a record within one topic partition. The group stores the position to resume from. `commitOffsetMessageTransaction` in `src/Kafka/Transaction.hs` calls `topicPartitionFromMessageForCommit` in `src/Kafka/Consumer/Convert.hs` to construct a singleton list. The native wrapper `rdKafkaSendOffsetsToTransaction` in `src/Kafka/Internal/RdKafka.chs` already takes a list and obtains the consumer's group metadata, the membership information used to commit on behalf of that group. The send stages offsets. Only `commitTransaction` makes them durable.

[ADR-16](../adr/transaction-errors-are-decoded-within-native-ownership.md) requires the list, metadata and native error to be released even on cancellation and all error flags copied first. [ADR-26](../adr/consumer-inputs-preserve-native-topic-and-partition-identity.md) requires rejecting a whole list before any unrepresentable name or partition can be truncated by C. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) reserves a private broker for tests. [ADR-2](../adr/release-validation-before-publication.md) separates candidate validation and remote release proof.

## Plan of Work

### Milestone 1 — Commit two positions atomically

Export the function below from `src/Kafka/Transaction.hs`. Follow `commitPartitionsOffsets` in `src/Kafka/Consumer.hs` for input validation. Factor the existing nested `bracket` calls into a private list sender. A bracket pairs acquisition with cleanup even if the body throws. Pass the entire list to `toNativeTopicPartitionList`, finalize it once, call `rdKafkaSendOffsetsToTransaction` once with the supplied timeout, then decode with `toTxError` before `rdKafkaErrorDestroy`. Preserve the single-record conversion and all existing membership checks.

Extend the `transaction-errors` group beside `atomicOffsets` in `test-integration/Kafka/Integration/TransactionErrorTest.hs`. Use `withTopic` from `test-integration/Kafka/TestEnv.hs`, unique group and transaction IDs, `noAutoCommit` and `noAutoOffsetStore`. Produce two inputs to partition 0 and one to partition 1. Collect all three with a deadline, checking identities without assuming order across partitions. Start a transaction, produce identifiable outputs and send positions 2 and 1 once. Abort and query `committed` for both keys, expecting the original `PartitionOffsetInvalid` values. Repeat with distinct outputs and commit. Require positions 2 and 1 and exactly the committed outputs under `read_committed`, which hides aborted writes. Run the focused command below first in sync mode, then in async mode.

### Milestone 2 — Prove one send and preserve failure handling

Extend the existing native call observer in `test-integration/cbits/transaction_ownership.c` and its reader in `test-integration/Kafka/TransactionTestSupport.hs`. Count actual calls and copy both members' topic, partition and offset while valid. Reset between operations and retain the existing singleton observation. Assert one call with both exact values, even on native error. Test a valid prefix followed by a topic containing NUL or an out-of-range partition. Use `validateTopicPartitions` from `src/Kafka/Internal/Shared.hs` before conversion. For a validation failure return `Just (TxError failure False False False)`. Here `failure` is the validator's `KafkaBadSpecification` and no native request occurred. Observe zero sends and zero metadata acquisitions. Keep the existing ordinary commit semantics for representable inputs. Document that callers supply one concrete next position per distinct key and that native code ignores logical offsets.

Exercise the existing null-success, error-flag, decoder exception and cancellation fixtures on the new path. Count balanced releases. Keep old tests and expectations. Adjust source anchors in `scripts/test-mutations.hs` for the extracted sender so its deliberate leak still compiles and fails the intended test. Document both functions in Haddock, the generated API reference, with a two-position example and the single-call restriction. Map the new public behavior to its tests in `docs/testing/coverage-matrix.json` and follow `docs/testing/coverage.md` to refresh affected evidence.

### Milestone 3 — Verify the worker and released package

In `mori://shinzui/rdkafka-hs-kenshou` (project-relative paths below, artifact URIs pending), a cohort is a build with fixed dependency sources. In `kenshou-rdkafka/src/Kenshou/Suite/Rdkafka/Roles.hs` the worker now loops over `last'`. Keep the shared exports of `kenshou-rdkafka/src/Kenshou/Rdkafka/Client.hs` unchanged. Add a private offset adapter under the existing `kenshou-rdkafka/client-rdkafka` and `kenshou-rdkafka/client-hw` source directories, selected by `kenshou-rdkafka/kenshou-rdkafka.cabal`. Use an explicit capability flag for the new API until a released version distinguishes it. Keep the old loop for older builds and the comparison client. Group by topic and partition, add one to the last processed offset per key, and make one watched call. Preserve abort and retry classification. Log partition count separately from actual `offsetCalls`. Adapt `scripts/transaction-check.sh` so the legacy two-send control remains available and the new path requires a successful mixed transaction.

Use a reachable candidate commit in `cohort/head.project` and `cohort/head.json`. After separately authorized publication, verify the remote tag resolves to the broker-tested commit and pin `cohort/released.project` and `cohort/released.json` to that published package with a suitable index date. Rebuild each cohort and check its identity before accepting runs. Record tag, commit, worker revision, run directory and verdict in IR-4. Leave release acceptance pending until this evidence exists.

## Concrete Steps

From this repository root enter `nix develop`. With Apple Container running, use the private Redpanda at `127.0.0.1:39092`. Run the focused test after milestone 1 and the remaining checks after milestone 2 and on the release candidate.

```bash
just test-it '--test-options=-p /transaction-errors/'
just test-mutations transaction
just test
just test-it
cabal haddock lib:rdkafka-hs
just docs-check
```

For milestone 3 enter the verification checkout's development shell from a fresh terminal. Run with `cohort=head` first and again with `cohort=released` after publication.

```bash
cd "$(mori path mori://shinzui/rdkafka-hs-kenshou)"
nix develop
cohort=head
just build-cohort "$cohort"
just scenario "$cohort" rdkafka/transaction/correctness/consume-transform-produce-exactly-once \
  --set transform.partitions-per-transaction=many --set transform.batch=70 --set transform.kills=0
```

## Validation and Acceptance

AC-1 requires the native count and exact broker positions on commit and abort. AC-2 requires both the local test and a Redpanda run printing `outcome=passed` with no worker failures, one visible output per input, zero lag on every partition and a logged transaction covering at least two partitions in one call. AC-3 requires the existing single-record tests to pass unchanged and both reference entries to explain offset arithmetic. AC-4 requires the same broker suite and worker proof for the published release. A run containing only single-partition transactions is inconclusive.

## Idempotence and Recovery

Use fresh fixture names per run. Abort unfinished transactions in cleanup and always release both clients. Preserve failed run directories. Repeat checks after changing a candidate and never move a published tag. If the worker still reports two calls, check the selected cohort and adapter before attributing a failure to Redpanda.

## Interfaces and Dependencies

```haskell
commitPartitionsOffsetsTransaction ::
  MonadIO m => KafkaProducer -> KafkaConsumer -> [TopicPartition] ->
  Timeout -> m (Maybe TxError)
```

Use `TopicPartition` from `src/Kafka/Consumer/Types.hs`. Success returns `Nothing`. Native failures retain fatal, retriable and abort-required flags. This API uses one consumer's group. Bare positions cannot prove which assignment produced them. Coordinate with [ExecPlan 21](21-fence-transactional-offset-sends-across-consumer-rebalances.md). If its assignment checks are present, reuse the same eligibility check and saved membership as the single-record helper. Reject ambiguous membership before making a native call. Preserve those protections for [BUG-1](../bug-reports/1-a-rebalance-during-an-open-transaction-commits-a-batch-twice.md) in the common send path and document that callers must discard work on lost assignment. The stable-group test here does not establish rebalance safety.
