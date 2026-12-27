---
type: Improvement Request
title: Make destroying a consumer safe while another thread polls it
description: Have destroyConsumer end or wait for polls the application has in progress before it frees the native client, so a service that is told to stop while one of its threads polls can destroy its consumer without first serializing the two itself.
generated:
  by: claude-code/claude-fable-5-2
  at: "2026-12-26T03:29:52Z"
timestamp: 2026-12-27T23:05:34Z
requestId: IR-5
status: proposed
origin: mori://shinzui/rdkafka-hs-kenshou/plans/4-verify-consumer-offset-group-and-teardown-contracts
targetPlan: docs/plans/25-make-consumer-destruction-safe-during-record-polls.md
acceptanceCriteria:
  - id: AC-1
    statement: When destroyConsumer is called while another thread is inside pollMessage, pollMessageAttributed or pollMessageBatch on the same consumer, that poll has returned before the native client is freed, in both callback poll modes.
    verification: In an integration test one thread polls with a timeout of thirty seconds and nothing to read, and another calls destroyConsumer half a second later. The poll returns before destroyConsumer does, with the result the documentation names, in CallbackPollModeAsync and in CallbackPollModeSync.
  - id: AC-2
    statement: destroyConsumer keeps a bound that does not depend on the timeout of a poll in progress.
    verification: In the AC-1 test destroyConsumer returns within the bound its documentation states, which is far below the poll's thirty seconds.
  - id: AC-3
    statement: A poll that starts after destroyConsumer has begun returns the documented result without a native call.
    verification: In an integration test a thread polls in a loop while another destroys the consumer; every poll after the destroy returns the documented result, and the process survives ten thousand such polls.
  - id: AC-4
    statement: The documentation of destroyConsumer and of the poll functions says what a poll in progress and a later poll return, and ADR-1 on consumer queue and teardown ownership records the change of the rule that applications serialize polls with teardown.
    verification: The Haddock of the functions and the ADR state it, and the rule for other operations is unchanged or changed in the same place.
  - id: AC-5
    statement: A published tagged release contains the change and its tests.
    verification: The release commit passes its broker integration tests, and the scenario rdkafka/consumer/concurrency/destroy-during-poll of mori://shinzui/rdkafka-hs-kenshou, on a released cohort pinned to that release, shows the poll returned before the destroy.
reviews:
  - kind: model
    reviewer: claude-code/claude-fable-5-2
    reviewed_at: "2026-12-26T03:29:52Z"
    document_timestamp: "2026-12-26T03:29:52Z"
    scope: technical-accuracy
    outcome: commented
    provider: Anthropic
    model: claude-fable-5-2
    effort: unspecified
    context: Author self-check against the v1.1.0.0 source, against librdkafka 2.15.0's src/rdkafka.c and src/rdkafka_queue.c, and against runs of the rdkafka-hs-kenshou suite on Redpanda v26.2.1; not an independent review.
---

# Make destroying a consumer safe while another thread polls it

[ExecPlan 25 — Make consumer destruction safe during record polls](../plans/25-make-consumer-destruction-safe-during-record-polls.md) tracks this request.

## Reproduction and impact

`destroyConsumer` frees a consumer's native client at once, within a bound, and does
not wait for the broker. Its documentation asks the application to serialize it with
every other operation, and
[ADR-1](../adr/consumer-queue-and-teardown-ownership.md) records that rule. This
request asks to lift the rule for one operation, the poll, because that is the
operation a service is in when it is told to stop.

A consumer service spends its life inside a poll. To stop it under the present rule,
the stopping thread must first get the polling thread out of its poll, and it has no
means to do that except to wait for the poll's timeout. A service that polls with a
long timeout therefore cannot stop within a bound, which is what `destroyConsumer`
exists for; a service that wants the bound must poll with a short timeout for no
other reason. A service that gets this wrong, by destroying from a signal handler's
thread while the worker polls, breaks the rule without any sign.

The scenario `rdkafka/consumer/concurrency/destroy-during-poll` of
`mori://shinzui/rdkafka-hs-kenshou` does exactly that, in a process of its own, on
rdkafka-hs 1.1.0.0 (Hackage) with librdkafka 2.15.0. One thread polls with a timeout
of five seconds and nothing to read. Half a second later four other threads call
`destroyConsumer` at once.

| Poll mode | Run | Seed | Slowest destroy call | The poll |
|-----------|-----|------|----------------------|----------|
| async | `01a2b084-b5a4-71e8-837b-83072ad8cc19` | 1 | 23 ms | timed out after 5,005 ms |
| async | `01a2b084-ef6e-77fe-86b7-5d728fd6620b` | 2 | 9 ms | timed out after 5,001 ms |
| async | `01a2b085-1cfe-722a-a57c-5787d05e1a64` | 3 | 17 ms | timed out after 5,003 ms |
| sync | `01a2b084-bd8c-76e7-a9c7-6f6f3d82203f` | 1 | under 1 ms | timed out after 5,001 ms |
| sync | `01a2b084-f776-7765-92fc-60eb2adf075e` | 2 | under 1 ms | timed out after 5,005 ms |
| sync | `01a2b085-3107-7678-b893-6ecffb0e9991` | 3 | under 1 ms | timed out after 5,000 ms |

In every run of the scenario so far the process survived, the four destroy calls
returned together within 50 ms, as ADR-1 promises of concurrent callers, and the poll
returned `KafkaResponseError RdKafkaRespErrTimedOut` after its full timeout, about
four and a half seconds after the client it polled had been freed. In one run with
a poll timeout of thirty seconds the poll was still waiting fifteen seconds after the
destroy.

The source explains it. `pollMessage` in `src/Kafka/Consumer.hs` takes no lock that
`destroyConsumer` takes: it reads the queue reference and calls
`rdKafkaConsumeQueue` or `rdKafkaConsumerPoll`, wrapped in `withForeignPtr`, which
keeps the pointer reachable and does not hold off `finalizeForeignPtr`.
`destroyConsumer` stops the background callback loop, releases the queue reference
and runs the finalizer. librdkafka's destroy (`rd_kafka_destroy_app` in
`src/rdkafka.c` of `mori://confluentinc/librdkafka`, artifact-level URI pending)
joins its own threads and frees the client; it neither waits for nor wakes a thread
of the application that is waiting in a poll. That thread goes on waiting on a queue
of a client that no longer exists. That it then returns a timeout is what the runs
show, and neither library promises it.

No crash or wrong result was observed, so this is filed as a request and not as a
bug: the client does what it documents. The suite's `docs/known-limits.md` describes
the limit (`mori://shinzui/rdkafka-hs-kenshou`, project-relative
`docs/known-limits.md`, artifact-level URI pending).

Reproduce in `mori://shinzui/rdkafka-hs-kenshou`:

```bash
just scenario released rdkafka/consumer/concurrency/destroy-during-poll
just scenario released rdkafka/consumer/concurrency/destroy-during-poll --set consumer.poll-mode=sync
jq '.summaries.verdicts["destroy-during-poll"].worker' runs/destroy-during-poll.*/*/run-result.json
```

## Requested change

Make a poll and a destroy safe against each other inside the client, so that the rule
"serialize polls with teardown" need not be kept by every caller.

One way is to count the application's polls in progress in the consumer's state, have
`destroyConsumer` mark the consumer as going away, wake the waiting polls, wait until
the count is zero and only then run the finalizer, and have a poll that finds the mark
return without a native call. librdkafka has a call that wakes a thread waiting on a
queue, `rd_kafka_queue_yield`; `rd_kafka_q_pop_serve` in `src/rdkafka_queue.c`,
which the consumer polls wait in, checks for it. Whether that or a short native
timeout inside a longer Haskell one is the better means is the maintainer's choice,
as is what a poll returns when it is ended this way.

The request covers polls only. Commits, seeks and the other operations may keep the
present rule; a service is rarely inside one of them for long.
