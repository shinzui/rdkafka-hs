---
type: Improvement Request
title: Send the offsets of several partitions to a transaction in one call
description: Add a transaction function that takes the offsets of several partitions and passes them to librdkafka in one call, so a consume-transform-produce transaction over more than one input partition works on a broker that accepts one offsets call in a transaction.
generated:
  by: claude-code/claude-fable-5-2
  at: "2026-12-26T01:14:31Z"
timestamp: 2026-12-29T05:34:14Z
requestId: IR-4
status: completed
completedAt: "2026-12-29T05:34:14Z"
resolution: Released in v1.2.0.0 at 451060c91b57890566f196697fdf26e1cbbd651d. Both the Git and Hackage workers committed mixed batches with one offset call and zero lag on all four partitions.
origin: mori://shinzui/rdkafka-hs-kenshou/plans/3-verify-producer-delivery-and-transaction-contracts
targetPlan: docs/plans/24-send-offsets-for-multiple-partitions-in-one-transaction-call.md
acceptanceCriteria:
  - id: AC-1
    statement: A public function sends the offsets of several partitions of one consumer's group to the producer's current transaction in one native call, and returns the transaction error as commitOffsetMessageTransaction does.
    verification: In an integration test, a transaction holding records read from two partitions calls the function once. After the commit the group's committed offset of each partition is the one sent; after an abort neither has moved.
  - id: AC-2
    statement: A consume-transform-produce transaction over two input partitions commits on the project-local Redpanda broker.
    verification: The AC-1 test runs against the project-local Redpanda. The scenario rdkafka/transaction/correctness/consume-transform-produce-exactly-once of mori://shinzui/rdkafka-hs-kenshou, with transform.partitions-per-transaction=many and its worker using the new function, passes on Redpanda.
  - id: AC-3
    statement: commitOffsetMessageTransaction keeps its behaviour, and its documentation says that it sends one partition's offset and names the new function for a transaction over several partitions.
    verification: The existing transaction tests pass unchanged, and the Haddock of both functions states the difference.
  - id: AC-4
    statement: A published tagged release contains the function and its tests.
    verification: The release commit passes its broker integration tests, and the rdkafka-hs-kenshou released cohort, pinned to that release, passes the scenario of AC-2.
reviews:
  - kind: model
    reviewer: claude-code/claude-fable-5-2
    reviewed_at: "2026-12-26T01:14:31Z"
    document_timestamp: "2026-12-26T01:14:31Z"
    scope: technical-accuracy
    outcome: commented
    provider: Anthropic
    model: claude-fable-5-2
    effort: unspecified
    context: Author self-check against the v1.1.0.0 source and against runs of the rdkafka-hs-kenshou suite on Redpanda v26.2.1 and Apache Kafka 4.3.1 with librdkafka 2.15.0; not an independent review.
---

# Send the offsets of several partitions to a transaction in one call

[ExecPlan 24 — Send offsets for multiple partitions in one transaction call](../plans/24-send-offsets-for-multiple-partitions-in-one-transaction-call.md) tracks this request.

## Release verification

On 2026-12-29 UTC, the fetched tag `v1.2.0.0` resolved to the tested commit
`451060c91b57890566f196697fdf26e1cbbd651d`. The Hackage archive matched
the tested archive byte for byte. Both had SHA-256
`17247ae6f5dd6e2bea04a4c1a676a35c7f488da1324514a3b1025519c827bbb3`.
The checkout and the extracted archive each passed 78 unit and 859
integration tests, including the two-partition abort and commit cases.
The published Haddock explains both helpers and the offset arithmetic.

The verification checkout at `mori://shinzui/rdkafka-hs-kenshou` records
the two pins at `f6a8ae979a40f399348f0ac7312e870435b634e8` (revision and
run URIs pending). The worker used GHC 9.12.4, librdkafka 2.15.0 and
`+transaction-offset-list`. Both builds passed 230 examples, matched
all 539 public comparison signatures and passed the Nix identity checks.

- The GitHub checkout matched the release commit and archive.
  Run `runs/consume-transform-produce-exactly-once.qbOizt/01a2c043-5079-71b8-b7fc-0b58221f1e31` passed.
- The released build selected the Hackage archive above at index state
  `2026-12-29T05:27:01Z`.
  Run `runs/consume-transform-produce-exactly-once.XADXMx/01a2c049-a758-71a3-8279-caf13942e4fe` passed.

Both runs used private Redpanda with multiple partitions per transaction,
a batch size of 70 and no kills. The client and rpk each read 2,000 committed
outputs for 2,000 inputs. The workers reported zero problems and zero lag
on all four partitions. Each run committed 29 transactions. The commit events
for transactions 8, 15 and 22 each reported two partitions and one offset
call. This satisfies AC-4.

## Local candidate verification

On 2026-12-29 UTC, library commit `5643803a2aed90688a08e5e2076ac20aa46f8851`
passed the two-partition abort and commit checks in both callback modes.
Its development archive still declares 1.1.0.1. Its SHA-256 is
`f2ee3f44fa45c2050e45d662bbbcdedee2c2c31f0c700f6c9e61f487db050653`.
The existing Hackage release with that version predates this API.

The worker in `mori://shinzui/rdkafka-hs-kenshou` at
`c71f1769d01d3f653d5754a4be3e6efda20655b0` (revision and run URIs pending)
used a disposable local Git pin with `+transaction-offset-list`.
The resolved Git source and the cohort identity matched the candidate.
The worker archive matched the tested source distribution byte for byte. The build used GHC 9.12.4 and librdkafka 2.15.0. The shared
client surface matched all 539 comparison signatures.

In the worker checkout, run
`runs/consume-transform-produce-exactly-once.66bW17/01a2bf6b-bfd7-72ad-8468-c4fd47265396`
passed on private Redpanda with 70 records per batch and no kills. Both
readers counted exactly 2,000 committed outputs for 2,000 inputs. All four
lags were zero. The worker reported no problems and 29 commits, including
transactions 8, 15 and 22 with two partitions and one offset call each.
The legacy two-call control reproduced Redpanda's rejection and passed
on Apache Kafka.

## Reproduction and impact

The transaction scenarios of
[rdkafka-hs-kenshou plan 3](mori://shinzui/rdkafka-hs-kenshou/plans/3-verify-producer-delivery-and-transaction-contracts)
ran a consume-transform-produce worker on rdkafka-hs 1.1.0.0 (Hackage) with
librdkafka 2.15.0. The worker polls a batch, begins a transaction, produces one
output record for each input record, sends the offsets it read into the same
transaction, and commits.

In that release, `src/Kafka/Transaction.hs` offered one function for the offsets,
`commitOffsetMessageTransaction`. It builds a list of one partition from one
`ConsumerRecord` and passes it to `rd_kafka_send_offsets_to_transaction`. The native
call takes a list of any length. A batch that holds records of two partitions
therefore needs two calls in one transaction. `Kafka.Consumer` already has the
list-taking form for an ordinary commit, `commitPartitionsOffsets`; the transaction
module has no counterpart. A commented-out `commitAllOffsetsTransaction` in the same
file shows the gap was known upstream.

Apache Kafka 4.3.1 accepts the second call. Redpanda v26.2.1 refuses it. The broker
logs:

```text
tx - group.cc:1905 - begin tx request {… pid {producer_identity: id=2, epoch=10} tx_seq 10 …} failed - transaction is already ongoing and accepted offset commits
tx - tx_gateway_frontend.cc:1600 - error starting group transaction for pid: {producer_identity: id=2, epoch=10}, group: … - tx::errc::unknown_server_error
```

librdkafka logs `Failed to add offsets to transaction on broker TxnCoordinator/0:
Unknown broker error` and `Current transaction failed in state InTransaction`. The
second `commitOffsetMessageTransaction` returns `KafkaResponseError
RdKafkaRespErrUnknown`, and `kafkaErrorTxnRequiresAbort` is true of it. The client
behaves correctly here: the error is reported, the abort succeeds, and a reader of
committed records sees nothing of the transaction. Nothing is lost or repeated.

The impact is that a worker on Redpanda cannot put records of two partitions into one
transaction with this client. It must keep each transaction to one input partition,
which costs one transaction for each partition in a poll. The project's own
integration tests run against Redpanda, so the limit applies to the broker the project
treats as its reference. `hw-kafka-client` 5.3.0 has the same function and the same
limit.

To reproduce the original failure in `mori://shinzui/rdkafka-hs-kenshou`, use the historical 1.1.0.0 cohort with the list flag off. The current released cohort passes this command.

```bash
just scenario released rdkafka/transaction/correctness/consume-transform-produce-exactly-once \
  --set transform.partitions-per-transaction=many --set transform.batch=70 --set transform.kills=0
```

The original run failed with the labels `worker-problem`, `worker-unfinished` and `lag`: 490 of
2,000 input records were committed in seven transactions, the eighth read from two
partitions and was aborted, and the worker stopped. The first such run was
`01a2afe8-dfb1-7758-ad18-ee2f57d11096` with seed `3837521794451281`. The same
specification with the Apache Kafka backend passed. The two-call control now runs
on `hw-baseline`. The suite's `docs/known-limits.md` describes the limit
(`mori://shinzui/rdkafka-hs-kenshou`, project-relative `docs/known-limits.md`,
artifact-level URI pending).

## Requested change

Add a function to `Kafka.Transaction` that takes the positions of several partitions
and makes one `rd_kafka_send_offsets_to_transaction` call, for example

```haskell
commitPartitionsOffsetsTransaction ::
  (MonadIO m) =>
  KafkaProducer ->
  KafkaConsumer ->
  [TopicPartition] ->
  Timeout ->
  m (Maybe TxError)
```

with the same validation of the partition list as `commitPartitionsOffsets`. The name
and the exact argument are the maintainer's choice; a form that takes the records of
a batch and sends the offset after the last record of each partition would serve the
same callers. Keep `commitOffsetMessageTransaction` as it is.

Whether Redpanda should accept a second offsets call is a question for Redpanda, and
is not part of this request.
