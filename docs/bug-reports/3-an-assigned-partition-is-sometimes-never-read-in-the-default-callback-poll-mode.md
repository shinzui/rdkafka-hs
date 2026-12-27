---
type: Bug Report
title: An assigned partition is sometimes never read in the default callback poll mode
description: In the default callback poll mode the rebalance callback pauses and resumes every partition it has just assigned, while librdkafka starts those partitions from its own thread. When the two cross, librdkafka drops either the start of a partition's fetching or the resume, no call reports an error, and the consumer is handed nothing of that partition until the group rebalances again.
generated:
  by: claude-code/claude-fable-5-2
  at: "2026-12-26T21:32:05Z"
bugId: BUG-3
status: reported
severity: degraded
origin: mori://shinzui/rdkafka-hs-kenshou/plans/6-benchmark-rdkafka-hs-against-hw-kafka-client-and-set-regression-policies
affects: mori://shinzui/rdkafka-hs
affectedVersion: "1.1.0.0"
environment: rdkafka-hs 1.1.0.0 from Hackage, and commit c919c03c36cc781b01b3c30feef990097e4ab5a0 of its main branch, on GHC 9.12.4 with librdkafka 2.15.0, against one Redpanda v26.2.1 broker; aarch64 macOS with 36 cores. hw-kafka-client 5.3.0 behaves the same on the same librdkafka and broker.
observed: A consumer in the default callback poll mode, the only member of its group, subscribed to a topic of eight partitions that held 20,000 records. It was assigned all eight partitions, was handed every record of seven of them, 17,501 records, and none of the eighth in the 20.9 seconds before it gave up. No poll returned an error, the rebalance callback had reported the eighth partition as assigned, and rpk read all 20,000 records from the topic. With librdkafka's debug log on, which makes it common, this happened in 15 of 120 runs with 1.1.0.0, in 27 of 120 at c919c03 and in 15 of 120 with hw-kafka-client 5.3.0. Without the log it happened in one of 60 runs at c919c03 made twelve at a time, and once more in a run of the project's checks on a machine busy with other work.
expected: A consumer is handed the records of every partition it is assigned. Where the client cannot start a partition, a poll or the callback says so.
reproduction:
  - Create a topic with eight partitions and write 20,000 records to it.
  - Create a consumer with newConsumer in the default callback poll mode, with the property debug set to cgrp,topic,fetch, subscribed to the topic from its start in a group of its own. Call pollMessage with a timeout of 200 ms until 20,000 records have arrived or a hundred polls in a row have brought nothing.
  - Count the records of each partition. Do this 120 times, twelve at a time, each with a broker of its own.
  - In mori://shinzui/rdkafka-hs-kenshou, `just stall-repro released` does this and prints, for each run a partition was never read in, which of the two orders of events its log shows. The script is scripts/stall-repro.sh of that project; its artifact-level URI is pending. One run is `just scenario released rdkafka/consumer/correctness/every-record-once-in-order --set consumer.trace=on`, which fails by assigned-partition-never-read@member/0 when it happens.
workaround: Create the consumer with callbackPollMode CallbackPollModeSync. In that mode the client forwards no partition queue, so it neither pauses nor resumes a partition it is assigned; 60 runs of 60 read every record with the debug log on. In the default mode a partition that is never read is read again from the group's next rebalance, and nothing but the group's lag on that partition shows it in the meantime.
reviews:
  - kind: model
    reviewer: claude-code/claude-fable-5-2
    reviewed_at: "2026-12-26T21:32:05Z"
    document_timestamp: "2026-12-26T21:32:05Z"
    scope: technical-accuracy
    outcome: commented
    provider: Anthropic
    model: claude-fable-5-2
    effort: unspecified
    context: Author self-check against src/Kafka/Consumer/Callbacks.hs and src/Kafka/Consumer.hs at v1.1.0.0 and at c919c03 (the first is the same in both), against hw-kafka-client 5.3.0's src/Kafka/Consumer/Callbacks.hs, against src/rdkafka_partition.c, src/rdkafka_assignment.c and src/rdkafka_queue.c of librdkafka 2.15.0, against librdkafka's debug log of 103 runs in which a partition was never read, and against runs of the rdkafka-hs-kenshou scenario named in the reproduction on all three clients. The repair was tried on a copy of c919c03 with the eager assignor only.
---

# An assigned partition is sometimes never read in the default callback poll mode

Implementation plan — [ExecPlan 23 · Route partition queues before rebalance assignment](../plans/23-route-partition-queues-before-rebalance-assignment.md)

A consumer in the default callback poll mode can be assigned a partition and never
be handed a record of it. Nothing reports it: the rebalance callback has named the
partition, every poll returns records of the other partitions or a timeout, and
`resumePartitions` would return no error. The partition is read again only when the
group next rebalances. The cause is an ordering fault inside librdkafka 2.15.0, and
the client meets it because of two calls it makes on every assignment.
hw-kafka-client 5.3.0 makes the same two calls and fails the same way at the same
rate.

## What the client does

In `CallbackPollModeAsync` the client reads records from a queue of its own, and
forwards each assigned partition's queue to it. `setRebalanceCallback`
(`src/Kafka/Consumer/Callbacks.hs`) does that after it has assigned the partitions:

```haskell
checkRebalanceCode (rdKafkaAssign kptr pls) >> resetPendingMessages (getKafkaConf k)
...
void $ rdKafkaPausePartitions kptr pls
forwardPartitionsToMessageQueue k assignment
void $ rdKafkaResumePartitions kptr pls
```

The callback runs on the thread that serves the consumer's callbacks. The pause and
the resume are there so that no record is fetched onto the consumer queue between
the assignment and the forwarding.

## What librdkafka does with it

`rd_kafka_assign` hands the assignment to librdkafka's main thread. Once that
thread has the group's committed offsets, `rd_kafka_assignment_serve_pending`
(`src/rdkafka_assignment.c`) calls, for each partition,
`rd_kafka_toppar_op_pause_resume` to clear a pause of librdkafka's own and then
`rd_kafka_toppar_op_fetch_start`. The application's `rd_kafka_pause_partitions` and
`rd_kafka_resume_partitions` reach the same `rd_kafka_toppar_op_pause_resume` from
the application's thread.

Each of these calls takes the partition's next version number with
`rd_kafka_toppar_version_new_barrier` and then puts an operation that carries the
number on the partition's operation queue (`src/rdkafka_partition.c`). When
`rd_kafka_toppar_op_serve` takes an operation off that queue whose number is lower
than the highest it has seen, it answers it as outdated and does nothing else.
Taking the number and queueing the operation are two steps, so two threads can
queue their operations in the opposite order to their numbers. The debug log shows
both ways this goes wrong. In the excerpts the topic's name is shortened to `T` and
the lines between are left out.

**The start is dropped.** The main thread takes version 4 for the start of
fetching. Before it has queued the operation, the application's resume takes
version 5 and is queued:

```text
[thrd:main]: T [6]: rd_kafka_toppar_op_pause_resume:2524: new version barrier v3
[thrd:app]:  T [6]: rd_kafka_toppar_op_pause_resume:2524: new version barrier v5
[thrd:main]: T [6]: rd_kafka_toppar_op_fetch_start:2390: new version barrier v4
[thrd:main]: T [6] received op PAUSE (v5) in fetch-state none (opv3)
[thrd:main]: T [6] received outdated op FETCH_START (v4) in fetch-state none (opv5)
```

The assignment has already marked the partition as started, so nothing starts it
again. Its fetch state stays `none` until the partition is revoked.

**The resume is dropped.** The application's resume takes version 3. Before it is
queued, the main thread takes versions 4 and 5 and queues both operations:

```text
[thrd:main]: T [1]: rd_kafka_toppar_op_pause_resume:2524: new version barrier v4
[thrd:main]: T [1]: rd_kafka_toppar_op_fetch_start:2390: new version barrier v5
[thrd:app]:  T [1]: rd_kafka_toppar_op_pause_resume:2524: new version barrier v3
[thrd:main]: T [1] received op FETCH_START (v5) in fetch-state none (opv4)
[thrd:main]: T [1] received outdated op PAUSE (v3) in fetch-state offset-query (opv5)
```

The partition starts and becomes active, and stays paused by the application. The
application cannot know: `rd_kafka_toppars_pause_resume` sets each partition's
error to none when it queues the operation, and ignores the answer it then waits
for.

## Evidence

Each run is one consumer reading a topic of eight partitions and 20,000 records
from a broker of its own, twelve runs side by side on a 36-core machine, with
librdkafka 2.15.0 and Redpanda v26.2.1. With `debug=cgrp,topic,fetch` each thread
writes a log line between taking a version number and queueing its operation,
which is what makes the crossing common.

| Client | Poll mode | Debug log | Runs | A partition never read |
| --- | --- | --- | --- | --- |
| rdkafka-hs 1.1.0.0 | async | on | 120 | 15 |
| rdkafka-hs at c919c03 | async | on | 120 | 27 |
| hw-kafka-client 5.3.0 | async | on | 120 | 15 |
| rdkafka-hs 1.1.0.0 | sync | on | 60 | 0 |
| rdkafka-hs at c919c03 | async | off | 60 | 1 |
| rdkafka-hs 1.1.0.0 | async | off | 60 | 0 |
| hw-kafka-client 5.3.0 | async | off | 60 | 0 |
| rdkafka-hs at c919c03, repaired as below | async | on | 240 | 0 |

In the 57 failures of the first three rows the start was dropped in 21 and the
resume in 36. In every one the member lacked exactly the records of the partitions
it was handed nothing of, and had every record of the others once and in order.

Without the log the defect was first seen in a run of the project's whole check
suite at c919c03, while five other long runs loaded the same machine. How often an
application meets it depends on how its threads are scheduled when a group
rebalances, and these runs give no rate for a machine with processors to spare.

## Repair

Forward each partition's queue before assigning, and neither pause nor resume:

```diff
       protocol <- rdKafkaRebalanceProtocol kptr
+      forwardPartitionsToMessageQueue k assignment
       mask_ $
         if protocol == "COOPERATIVE"
           then checkRebalanceError (rdKafkaIncrementalAssign kptr pls) >> forgetPendingPartitions (getKafkaConf k) (Set.fromList assignment)
           else checkRebalanceCode (rdKafkaAssign kptr pls) >> resetPendingMessages (getKafkaConf k)
 
-      mbq <- getRdMsgQueue $ getKafkaConf k
-      case mbq of
-        Nothing -> pure ()
-        Just _ -> do
-          void $ rdKafkaPausePartitions kptr pls
-          forwardPartitionsToMessageQueue k assignment
-          void $ rdKafkaResumePartitions kptr pls
-
       containCallbackException $ f k (RebalanceAssign assignment)
```

librdkafka supports that order. `rd_kafka_queue_get_partition` creates the
partition if the client does not know it yet, `rd_kafka_queue_forward` marks the
queue as forwarded by the application, and `rd_kafka_toppar_op_fetch_start` leaves
a queue so marked as it is (`src/rdkafka_queue.c`, `src/rdkafka_partition.c`). The
comment this change removes quotes librdkafka's author naming it as the first of
two options. `assign` in `src/Kafka/Consumer.hs` already forwards before it
assigns.

With the change on a copy of c919c03, 240 runs of 240 read every record with the
debug log on, and the scenarios `membership-churn-no-loss`, in which members join
and leave a group twenty times, `pause-resume-loses-nothing` and
`resume-from-commit` of mori://shinzui/rdkafka-hs-kenshou each passed once.

Not tried: the cooperative assignor, whose incremental assignment takes the same
path. `assign` forwards a second time once `rd_kafka_assignment` has returned,
because a partition that is assigned again loses its forwarding when its earlier
stop is processed. The callback may need the same after an eager revocation; the
twenty reassignments of the churn scenario lost no record without it.

## Upstream

The ordering fault is librdkafka's: an operation with a lower version queued
after one with a higher version is discarded, whichever thread was first to ask.
A search of librdkafka's tracker on 2026-12-26 for the log line and for a resume
that races an assignment found no report of it. This work has not reported it
there.
