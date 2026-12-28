---
type: Improvement Request
title: Poll for records without allocating a buffer for a fatal error's text
description: Have the consumer's polls ask librdkafka for a raised fatal error without the 8 KiB text buffer they allocate on every call, which makes a consumer that reads one record a call allocate two and a half to three times what hw-kafka-client does and read a fifth to a quarter fewer records a second.
generated:
  by: claude-code/claude-fable-5-2
  at: "2026-12-26T11:42:53Z"
timestamp: 2026-12-28T05:24:12Z
requestId: IR-6
status: completed
completedAt: "2026-12-28T05:24:12Z"
resolution: Released in v1.1.0.1 at 613a0abd1e927ada43c2991697b65991c49c9832. The published client passed the allocation targets and both controlled comparisons were completed. IR-7 tracks the remaining throughput and CPU regressions.
origin: mori://shinzui/rdkafka-hs-kenshou/plans/6-benchmark-rdkafka-hs-against-hw-kafka-client-and-set-regression-policies
targetPlan: docs/plans/26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls.md
acceptanceCriteria:
  - id: AC-1
    statement: pollMessage, pollMessageAttributed and pollMessageBatch allocate no buffer for a fatal error's text on a consumer that has raised no fatal error.
    verification: The scenario rdkafka/client/benchmark/poll-idle-cost of mori://shinzui/rdkafka-hs-kenshou, on a cohort pinned to the change, reports an rts.alloc-bytes-per-unit within 1 KiB of the hw-baseline cohort's, where rdkafka-hs 1.1.0.0 is 8.1 KiB above it.
  - id: AC-2
    statement: A poll still reports a raised fatal error before anything else, as RdKafkaRespErrFatal, in both callback poll modes, and consumerFatalError still returns the cause and its text.
    verification: The existing tests of the fatal-error path pass unchanged.
  - id: AC-3
    statement: A published tagged release contains the change.
    verification: On a released cohort pinned to that release, rdkafka/consumer/benchmark/drain-throughput of mori://shinzui/rdkafka-hs-kenshou reports an rts.alloc-bytes-per-unit below 7 KiB for records of 1 KiB, and the comparison with the hw-baseline cohort is repeated on a controlled machine.
reviews:
  - kind: model
    reviewer: claude-code/claude-fable-5-2
    reviewed_at: "2026-12-26T11:42:53Z"
    document_timestamp: "2026-12-26T11:42:53Z"
    scope: technical-accuracy
    outcome: commented
    provider: Anthropic
    model: claude-fable-5-2
    effort: unspecified
    context: Author self-check against the v1.1.0.0 source of src/Kafka/Consumer.hs and src/Kafka/Internal/RdKafka.chs, against rd_kafka_fatal_error in librdkafka 2.15.0's src/rdkafka.c, against hw-kafka-client 5.3.0's pollMessage, and against two comparisons of five interleaved pairs each run with the rdkafka-hs-kenshou suite on a workstation. The throughput figures are from a workstation and are exploratory; the allocation figures do not depend on the machine. Not an independent review.
---

# Poll for records without allocating a buffer for a fatal error's text

[ExecPlan 26 — Avoid allocating fatal error text buffers during consumer polls](../plans/26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls.md) tracks this request.

## Reproduction and impact

Since 1.0.0.0 a poll first asks whether the client has raised a fatal error, so that
a poll on a dead client says so in both callback poll modes. `pollMessage`,
`pollMessageAttributed` and `pollMessageBatch` call `pollFatalError`
(`src/Kafka/Consumer.hs`), which calls `rdKafkaFatalError`
(`src/Kafka/Internal/RdKafka.chs`):

```haskell
rdKafkaFatalError k =
    allocaBytes nErrorBytes $ \charPtr -> do
        pokeByteOff charPtr 0 (0 :: CChar)
        code <- withForeignPtr k $ \kPtr ->
            {# call rd_kafka_fatal_error #} kPtr charPtr (fromIntegral nErrorBytes)
        description <- peekCText charPtr
        pure (cIntToEnum code, description)
```

`nErrorBytes` is 8,192. Every poll therefore allocates a pinned buffer of 8 KiB,
which is a large object to the runtime, and decodes an empty text from it; the poll
then throws the text away. The comment above the function is right that the native
call costs one atomic read while no fatal error is raised. The cost is on the Haskell
side.

hw-kafka-client 5.3.0 has no such check: its `pollMessage` goes straight to
`rd_kafka_consumer_poll`.

The benchmarks of `mori://shinzui/rdkafka-hs-kenshou` show what it costs. All
figures are from one workstation (aarch64 macOS, GHC 9.12.4, librdkafka 2.15.0, one
Redpanda v26.2.1 broker, four runtime capabilities), where measurements are
exploratory; the repetition on a controlled machine follows them below. The bytes
allocated do not depend on the machine.

**Against the baseline.** `rdkafka/consumer/benchmark/drain-throughput` fills a
topic of four partitions with 1,020,000 records of 1 KiB and reads it with
`pollMessage`, with `fetch.queue.backoff.ms` at 0. Five interleaved pairs,
hw-kafka-client 5.3.0 against rdkafka-hs 1.1.0.0 from Hackage; the ratio is the
worse over the better, with its 95% interval:

| Measure, a record | hw-kafka-client 5.3.0 | rdkafka-hs 1.1.0.0 | Ratio |
| --- | --- | --- | --- |
| Records a second | 610,774 to 627,669 | 451,177 to 460,602 | 1.36 (1.34 to 1.39) |
| Processor time | 2,818 to 2,872 ns | 3,529 to 3,606 ns | 1.26 (1.24 to 1.28) |
| Bytes allocated | 5,928 to 5,942 | 15,202 to 15,216 | 2.56 |

A consumer that polls a topic nothing is written to, every 10 ms
(`rdkafka/client/benchmark/poll-idle-cost`), allocates 5,875 bytes a poll on
hw-kafka-client and 14,001 on rdkafka-hs.

**With the buffer taken out.** The commit the suite's `head` cohort pins
(`c919c03`, eight commits after v1.1.0.0, with the same source under `src/`) was
built twice: as it is, and with `pollFatalError` changed to ask for the
code alone, passing a null buffer of size zero. Five interleaved pairs of the same
workload:

| Measure, a record | As it is | Without the buffer | Change |
| --- | --- | --- | --- |
| Records a second | 387,535 to 464,098 | 503,999 to 514,633 | up 15% (4% to 27%) |
| Processor time | 3,510 to 3,600 ns | 3,241 to 3,307 ns | down 8% (6% to 10%) |
| Bytes allocated | 15,206 to 15,219 | 6,312 to 6,329 | down 8,895 |

So the buffer is nearly all of the extra allocation, 8.9 of 9.3 KiB a record, and
about a third of the difference in records a second. The rest, roughly 510,000
against 618,000 records a second and 3,270 against 2,840 ns a record, is not
attributed here. What a poll of rdkafka-hs does besides and the baseline's does not:
the call of `rd_kafka_fatal_error` itself, which c2hs makes a safe foreign call;
`servePendingCallbacks` and `nextPendingMessage`, which read and atomically modify
the consumer's buffer of pending messages; and the copy of the message under
`bracket`.

**On a controlled machine.** The comparison was repeated on 2026-12-27 on a leased
cell of `mori://shinzui/load-testing-infra`: an x86_64 Linux driver (Intel Xeon at
2.80 GHz, 32 GB) and a separate machine with one Redpanda v26.2.1 broker. It ran
under the suite's release policy, fixed before the run: ten interleaved pairs in
ABBA order, 95% intervals, hw-kafka-client 5.3.0 against rdkafka-hs 1.1.0.0 from
Hackage, both on librdkafka 2.15.0. "Worse by" is how much worse rdkafka-hs is than
the baseline; a metric has regressed when its whole interval is past its limit and
past the floor that comparing a build with itself set for it.

`drain-single` fills a topic with 5,000,000 records of 1 KiB and reads it with
`pollMessage`:

| Measure, a record | hw-kafka-client 5.3.0 | rdkafka-hs 1.1.0.0 | Worse by | Limit | Verdict |
| --- | --- | --- | --- | --- | --- |
| Records read a second | 172,995 | 138,105 | 25.3% (21.8% to 28.8%) | 5% | regression |
| Processor time | 9.11 µs | 11.49 µs | 26.1% (22.0% to 30.3%) | 10% | regression |
| Bytes allocated | 4,818 | 14,146 | 193.6% | 10% | regression |

`end-to-end` (`rdkafka/client/benchmark/end-to-end-latency`) offers records at a
fixed rate for a minute while a consumer in the same process reads them with
`pollMessage`:

| Measure, a record | hw-kafka-client 5.3.0 | rdkafka-hs 1.1.0.0 | Worse by | Limit | Verdict |
| --- | --- | --- | --- | --- | --- |
| p99 from due time to receipt | 7.72 ms | 7.73 ms | 0.2% (-0.1% to 0.5%) | 10% | pass |
| Processor time | 120.31 µs | 124.17 µs | 3.1% (-1.4% to 7.7%) | 10% | pass |
| Bytes allocated | 19,984 | 29,568 | 48.0% (47.8% to 48.2%) | 10% | regression |

So the controlled runs confirm the workstation's: a consumer that reads one record
a call allocates 9,328 bytes a record more than the baseline when it drains a
backlog and 9,584 more at a fixed rate, and drains a backlog a fifth slower, 138,105
records a second against 172,995. At a fixed rate the extra allocation costs no
latency that the policy can see. The other five workloads of the campaign pass:
three that send at saturation, the producer's time to acknowledgement, and a drain
with `pollMessageBatch`, which makes the check once a batch and not once a record.

A sample of both processes' stacks while they read the same workload on the
workstation (macOS `sample`, one millisecond apart) agrees with the account above
as far as it can see into compiled Haskell. `Kafka.Internal.RdKafka.$w$ctoEnum1`
and `peekCString`, the two conversions `rdKafkaFatalError` makes after the native
call, were on the processor in 20 and 15 of 2,603 samples of the rdkafka-hs process
and in none of 1,074 of the baseline's, and the collector in 1.4% of the samples
against 0.6%. The sample covers the whole process, most of which is librdkafka's
own threads, so it names the parts and does not size them; the experiment with the
buffer taken out sizes the buffer, and the rest of the difference in records a
second stays unattributed.

The comparisons, their trials and the policy are in
`mori://shinzui/rdkafka-hs-kenshou` under
`docs/reports/2026-12-27-benchmarks/comparison/` and
`docs/reports/2026-12-27-rdkafka-hs-1.1.0.0-benchmarks.md` (artifact-level URIs
pending).

Reproduce in `mori://shinzui/rdkafka-hs-kenshou`:

```bash
BASELINE=hw-baseline CANDIDATE=released just bench-pairs drain-throughput 5
just scenario released rdkafka/client/benchmark/poll-idle-cost
just scenario hw-baseline rdkafka/client/benchmark/poll-idle-cost
```

## Requested change

Ask for the fatal error's code without a text buffer in the polls. librdkafka writes
the text with `rd_snprintf(errstr, errstr_size, …)` and only when a fatal error is
raised (`rd_kafka_fatal_error` in `src/rdkafka.c` of
`mori://confluentinc/librdkafka`, artifact-level URI pending), so a null buffer of
size zero is enough for the code. `consumerFatalError`, which an application calls
once it has been told of a fatal error, keeps the buffer and the text.

The experiment's change was this, and is offered as a starting point, not as the
form the maintainer must take:

```haskell
rdKafkaFatalErrorCode :: RdKafkaTPtr -> IO RdKafkaRespErrT
rdKafkaFatalErrorCode k =
    withForeignPtr k $ \kPtr ->
        cIntToEnum <$> {# call rd_kafka_fatal_error as rdKafkaFatalErrorCodeRaw #} kPtr nullPtr 0
```

Since the native call is one atomic read, an unsafe foreign call would do for it and
would take the cost of a safe call off every poll as well. That, and the remaining
difference to the baseline, are worth a profile once the buffer is gone; they are not
part of this request's acceptance.


## Candidate evidence

On 2026-12-27, commit `c7ff086af28a89ac9d7a28f25217af2cd127a382` passed
the original broker fencing tests and the new per-call checks in both modes.
All three healthy polls requested a code without a text buffer. A raised
fatal error took priority over buffered data and batch validation.
The diagnostic query returned the original cause and reason.

The following local runs are relative to `mori://shinzui/rdkafka-hs-kenshou`
(run artifact URIs pending). Verification commit
`de7b5fbe21077839048b7d1375796edd3cff5e39` pins the candidate.
Both clients used GHC 9.12.4 on Apple Silicon,
librdkafka 2.15.0, Redpanda v26.2.1 and the same runtime settings. The
`head` build used the Git commit above even though its package version
still reads 1.1.0.0.

The `hw-baseline` cohort (hw-kafka-client 5.3.0) allocated
3885.3051224944315 bytes per idle poll over 1,796 polls.
Its descriptor SHA-256 was
`7628e0b6424bd91a71eee0fab2ce1a0e37675b222a23e9c29afcee9e4ce75eae` and
its Cabal plan hash was
`sha256:bbff4dcf8b5a2719fb74612cc8dfe0d0d63f4cf634777f3aa46c95c38ef7447d`.
The result is in `runs/poll-idle-cost.dsNBGv/01a2b9ee-9bef-77c6-9cad-ccbac16621c2`.

The `head` cohort (rdkafka-hs 1.1.0.0) allocated
4095.057254030017 bytes per idle poll over 1,799 polls.
Its descriptor SHA-256 was
`f67ba1e6582f43c733f8877d0cea4b6fba74cb60885ee98ab6073fe6c9794719` and
its Cabal plan hash was
`sha256:bf645717e7072ca897ca7485b6173aee7d20e2aafe5bf994dbc3458dd9c07b09`.
The result is in `runs/poll-idle-cost.Ujea0J/01a2b9ef-1b1d-7224-b40b-a1fd288adc43`.

The unrounded difference was +209.75213153558525 bytes per poll, within
the 1,024-byte limit. The single-record `head` drain allocated 6,316.783552
bytes per 1,024-byte record over one million measured records after 20,000
warm-up records. All 1,020,000 records were stored and read without errors.
The result is in `runs/drain-throughput.aLbyts/01a2b9ef-992d-7381-bf40-bcb8154bef35`.

AC-1 and AC-2 passed on the candidate.

## Published release

The annotated [v1.1.0.1 tag](https://github.com/shinzui/rdkafka-hs/releases/tag/v1.1.0.1)
was fetched after publication and resolved to the tested commit
`613a0abd1e927ada43c2991697b65991c49c9832`.
The [Hackage package](https://hackage.haskell.org/package/rdkafka-hs-1.1.0.1)
matched the validated archive byte for byte, SHA-256
`61ae0a4145e49ff5551258c0c71271c0694514061537352b35bb42411bf487a4`.

The following paths are relative to `mori://shinzui/rdkafka-hs-kenshou`
(run artifact URIs pending). Verification commit
`402acf00a8156acdbd98e500cd733af84f14a776` pins the Hackage snapshot
at 2026-12-28T02:50:46Z. The release descriptor SHA-256 is
`42883c60e1cd8952c7a202925ea343250cc9bdb8118bcc80e458e32cb8aaf195`
and the local Cabal plan hash is
`sha256:e0ab4a20dae4a72367772a66d5bcbbf400b71d1fc3e5377c4539b838c550846a`.
The baseline descriptor and local plan are unchanged from the candidate
comparison. Both used the same runtime, librdkafka 2.15.0 and Redpanda
v26.2.1 on Apple Silicon.

| Client and workload | Measured units | Allocated bytes per unit | Run directory |
|---|---:|---:|---|
| hw-kafka-client 5.3.0 idle | 1,805 polls | 3851.4038781163435 | `runs/poll-idle-cost.bj6GHD/01a2baa6-6bc9-73d2-90b6-18d4e92c7713` |
| rdkafka-hs 1.1.0.1 idle | 1,844 polls | 3994.837310195228 | `runs/poll-idle-cost.hIwW2N/01a2baa6-e862-750b-b46b-b0cb44251f39` |
| rdkafka-hs 1.1.0.1 drain | 1,000,000 records | 6326.094824000001 | `runs/drain-throughput.06JPAI/01a2baa7-6481-7022-9401-93c1a86ddb73` |

The idle difference was +143.43343207888438 bytes per poll, within
1,024 bytes. The single-record drain passed the 7,168-byte limit for
1,024-byte values. It excluded 20,000 warm-up records and accounted for
all 1,020,000 stored records with zero strangers or poll errors.

## Controlled release comparison

Both Linux executables carry the same clean verification commit above.
Their Nix plan hashes are
`sha256:b10c3e47c03c2073d65d2abe9f36089fd3c070d5cd84acd886fd79bfae06ab70`
for the baseline and
`sha256:17d58b5c70d341b20630617c6e3b139eaaaa7b3ee19e6baa3716370863486d12`
for the release. Their descriptor hashes, client versions and source
hashes match the local builds.

The 2026-12-28 UTC comparison on cell alpha used ten interleaved pairs
per workload, alternating the starting client. Only the cohort changed.
All 40 trials had benchmark grade, matched their sealed manifests and
used librdkafka 2.15.0 with Redpanda v26.2.1. Recomputing the comparisons
from the fetched trials reproduced every metric and verdict.

Each drain read 100,000 warm-up and 5,000,000 measured 1 KiB records
with single-record polling and zero fetch queue backoff. Each fixed-rate
trial sent 2,000 records/s for 8 seconds of warm-up and 60 measured seconds.
Values are means across the ten trials of each arm. The 95% intervals
are for the adverse ratio, baseline divided by release for throughput
and release divided by baseline for the other metrics.

| Workload | Metric | Baseline | 1.1.0.1 | Adverse ratio (95% interval) | Verdict |
|---|---|---:|---:|---:|---|
| Drain | Bytes/record | 4818.06201488 | 5209.16538944 | 1.08117 (1.08102–1.08133) | pass |
| Drain | CPU ns/record | 8675.2 | 10209.2 | 1.17666 (1.13639–1.21836) | regression |
| Drain | Records/s | 179595.00085 | 157610.27262 | 1.13963 (1.11024–1.16980) | regression |
| End to end | Bytes/record | 20009.60819 | 20678.88359 | 1.03345 (1.03232–1.03458) | pass |
| End to end | CPU ns/record | 107708.33333 | 105608.33333 | 0.98004 (0.93261–1.02989) | pass |
| End to end | p99 ns | 7836875.8 | 7838104.6 | 1.00014 (0.99395–1.00638) | pass |

The local comparison directories are
`cell-pairs/drain-single.hw-baseline-vs-released.20261228T031815Z` and
`cell-pairs/end-to-end.hw-baseline-vs-released.20261228T042621Z`.
The raw files are archived in `docs/reports/2026-12-28-benchmarks/comparison/`.
The report `docs/reports/2026-12-28-rdkafka-hs-1.1.0.1-benchmarks.md`
and its evidence appendix identify the trials in
`mori://shinzui/rdkafka-hs-kenshou` (report URIs pending).

AC-3 passed. Allocation now meets policy on both workloads. The drain
still reads 12.2% fewer records per second and uses 17.7% more CPU time
per record. [IR-7](7-reduce-the-processor-cost-of-single-record-consumer-polls.md)
tracks that work separately.
