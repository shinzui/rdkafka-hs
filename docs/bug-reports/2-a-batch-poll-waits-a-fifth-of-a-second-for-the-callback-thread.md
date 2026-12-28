---
type: Bug Report
title: A batch poll waits a fifth of a second for the callback thread
description: In the default callback poll mode pollMessageBatch takes, twice, the lock the consumer's callback thread holds for a tenth of a second at a time, so each call takes about 200 ms however many records are ready, and a consumer that reads in batches of 500 gets about 2,400 records a second.
generated:
  by: claude-code/claude-fable-5-2
  at: "2026-12-26T11:15:00Z"
bugId: BUG-2
status: fixed
fixedVersion: unreleased
resolution: The async thread now polls with zero timeout under the callback lock and sleeps outside it. With twenty full batches of 100 ready records per run, the upper middle time dropped from 209.817 ms to 2.119–2.440 ms.
severity: degraded
origin: mori://shinzui/rdkafka-hs-kenshou/plans/6-benchmark-rdkafka-hs-against-hw-kafka-client-and-set-regression-policies
affects: mori://shinzui/rdkafka-hs
affectedVersion: "1.1.0.0"
environment: rdkafka-hs 1.1.0.0 from Hackage on GHC 9.12.4 with librdkafka 2.15.0, against one Redpanda v26.2.1 broker; aarch64 macOS, four runtime capabilities. hw-kafka-client 5.3.0 behaves the same on the same librdkafka and broker.
observed: A consumer in the default callback poll mode had 8,000 records of a topic in its local queue. Twenty calls of pollMessageBatch with a timeout of one second and a batch size of 100 each returned 100 records, and took between 106 and 220 ms; the middle one took 213 ms. Reading 1,000,000 records of 1 KiB with batches of 500 took 420 seconds, 2,379 records a second, with the process at six percent of its processor time. The same consumer read the same topic with pollMessage at 474,516 records a second.
expected: A batch poll returns as soon as its batch is full, as rd_kafka_consume_batch_queue does and as the documentation of pollMessageBatch implies, so reading in batches is not slower than reading one record a call.
reproduction:
  - Create a topic with four partitions and write 8,000 records to it.
  - Create a consumer with newConsumer in the default callback poll mode, subscribed to the topic from its start. Call pollMessage until it returns a record, then wait two seconds, so that every record is in the consumer's local queue.
  - Call pollMessageBatch with Timeout 1000 and BatchSize 100 twenty times and time each call.
  - In mori://shinzui/rdkafka-hs-kenshou, `just scenario released rdkafka/consumer/concurrency/batch-poll-is-not-held-up` does this and fails the check batch-poll-held-up. `just scenario released rdkafka/consumer/benchmark/drain-throughput --set consumer.poll=batch --set bench.records=100000` reads a topic in batches and reports the records a second.
workaround: Read with pollMessage. Where a batch is wanted, ask for a large one. Each call costs about 200 ms whatever its size, so the records a second are about five times the batch size until the copying of the batch itself takes over; a batch size of 20,000 gave 62,561 records a second.
reviews:
  - kind: model
    reviewer: claude-code/claude-fable-5-2
    reviewed_at: "2026-12-26T11:15:00Z"
    document_timestamp: "2026-12-26T11:15:00Z"
    scope: technical-accuracy
    outcome: commented
    provider: Anthropic
    model: claude-fable-5-2
    effort: unspecified
    context: Author self-check against the v1.1.0.0 source of src/Kafka/Consumer.hs, against hw-kafka-client 5.3.0's src/Kafka/Consumer.hs, against rd_kafka_q_serve_rkmessages in librdkafka 2.15.0's src/rdkafka_queue.c, and against runs of the rdkafka-hs-kenshou scenarios named in the reproduction on both clients. The suggested repairs are untested.
---

# A batch poll waits a fifth of a second for the callback thread

Implementation plan — [ExecPlan 22 · Remove idle callback waits from batch polling](../plans/22-remove-idle-callback-waits-from-batch-polling.md)

The fix in `33abd8e` keeps the pre-batch callback poll and excludes callbacks
through native record cleanup. The `public-contract.batch-ready` integration
tests cover latency, callback progress, exclusion, destruction and rebalancing.
The observations below describe the affected release.

`pollMessageBatch` exists so that an application can take many records in one call.
In rdkafka-hs 1.1.0.0 each call costs about a fifth of a second before it looks at
the records, so the more often an application calls it, the slower it reads.

In the default callback poll mode, `CallbackPollModeAsync`, `newConsumer` starts
`runConsumerLoop kafka (Just (Timeout 100))` (`src/Kafka/Consumer.hs`). That thread
loops over `withCallbackPollEnabled k (pollConsumerEvents' k timeout)`:
`withCallbackPollEnabled` takes the consumer's status variable with `withMVar`, and
inside it `pollConsumerEvents'` calls `rdKafkaConsumerPoll` with the timeout of
100 ms. A consumer that has no callback to serve, which is nearly always, so holds
the variable for 100 ms, lets it go, and takes it again at once.

`pollMessageBatch` takes the same variable twice. It first calls
`pollConsumerEvents c Nothing`, which is `withCallbackPollEnabled` again, and then
runs `rdKafkaConsumeBatchQueue` inside `whileNoCallbackRunning`, which is another
`withMVar` on the variable. An `MVar` serves its waiters in the order they came, so
each of the two waits behind the callback thread's poll in progress: up to 100 ms,
and nearly the whole 100 ms once the two threads alternate. The native call that
follows returns at once, because `rd_kafka_q_serve_rkmessages` returns as soon as
the batch is full.

`pollMessage` does not take the variable, which is why reading one record a call is
two hundred times faster than reading five hundred a call.

## Evidence

All on rdkafka-hs 1.1.0.0 with librdkafka 2.15.0 and one Redpanda v26.2.1 broker, a
topic of four partitions, the consumer's `fetch.queue.backoff.ms` at 0 so that the
native library never stops fetching, and four runtime capabilities. Processor use
is the process's processor time over the four capabilities.

| Read with | Records | Records a second | Processor use |
| --- | --- | --- | --- |
| `pollMessage` | 1,000,000 of 1 KiB | 474,516 | 41% |
| `pollMessageBatch`, 500 a call | 1,000,000 of 1 KiB | 2,379 | 6% |
| `pollMessageBatch`, 500 a call | 100,000 of 1 KiB | 2,332 | 3% |
| `pollMessageBatch`, 20,000 a call | 400,000 of 1 KiB | 62,561 | 15% |

With 500 a call, the first hundred records of a batch were counted 25 µs after the
hundred before them at the median, and 218 ms after them at the 99th percentile:
the records of a batch arrive together, and the batches are a fifth of a second
apart.

With every record already in the consumer's local queue, twenty batch polls of 100
records took 106 ms at the least, 213 ms in the middle and 220 ms at the most. Each
returned its 100 records.

hw-kafka-client 5.3.0, which rdkafka-hs descends from, has the same three functions
with the same locking, and read the 100,000 records at 2,329 a second.

## Suggested repair

Untested. The first removes the wait; the second halves it and is not a repair by
itself.

1. Do not hold the status variable while the callback thread waits for an event.
   Poll with a timeout of zero under the variable and wait outside it, for the
   100 ms or until the native library says an event is there. A callback then
   still never runs beside a batch poll, and a batch poll waits only for a
   callback that is running.
2. Take the variable once in `pollMessageBatch`. In `CallbackPollModeAsync` the
   callback thread serves the events, so the call of `pollConsumerEvents` before the
   batch is not needed there; without it a call waits for one poll of the callback
   thread, not two.
