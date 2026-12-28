---
type: Improvement Request
title: Reduce the processor cost of single-record consumer polls
description: Close the throughput and processor time gaps that remain on the controlled single-record drain after the fatal error buffer was removed in 1.1.0.1.
generated:
  by: codex-cli/gpt-6.3-astra
  at: "2026-12-28T04:29:53Z"
timestamp: 2026-12-28T18:27:07Z
requestId: IR-7
status: proposed
origin: mori://shinzui/rdkafka-hs/plans/26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls
targetPlan: docs/plans/27-reduce-the-processor-cost-of-single-record-consumer-polls.md
acceptanceCriteria:
  - id: AC-1
    statement: Identify the work responsible for the remaining cost of receiving a single record.
    verification: Compare profiles of matched single-record drains with the same compiler, native library, record shape, queue settings and callback mode. Explain which measurements support the change.
  - id: AC-2
    statement: Keep immediate fatal error reporting, full on-demand diagnostics, record ownership and the allocation saving intact.
    verification: Pass the fatal priority and message lifetime tests in both callback modes, the idle allocation check and the single-record allocation limit in IR-6.
  - id: AC-3
    statement: The published client's single-record drain passes the release policy for records per second, processor time per record and allocation per record.
    verification: Compare the published client with hw-kafka-client 5.3.0 in ten interleaved pairs of drain-single under the release policy in mori://shinzui/rdkafka-hs-kenshou. Retain the trial identities, policy verdicts and intervals.
reviews:
  - kind: model
    reviewer: codex-cli/gpt-6.3-astra
    reviewed_at: "2026-12-28T04:30:25Z"
    document_timestamp: "2026-12-28T04:29:53Z"
    scope: technical-accuracy
    outcome: commented
    provider: OpenAI
    model: gpt-6.3-astra
    effort: unspecified
    context: Author self-check against all 20 drain trial identities, the three recomputed metrics, ratio directions and release limits.
---

# Reduce the processor cost of single-record consumer polls

[ExecPlan 27 — Reduce the processor cost of single-record consumer polls](../plans/27-reduce-the-processor-cost-of-single-record-consumer-polls.md) tracks this request.

[Plan 26](../plans/26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls.md)
removed the unused text buffer from each poll. The [IR-6](6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md)
allocation check passed on the published package. A service draining a
backlog one record at a time still needs more CPU time and drains more slowly.

## Evidence

On 2026-12-28 UTC, ten interleaved pairs compared Hackage 1.1.0.1 with
hw-kafka-client 5.3.0 on cell alpha, both using librdkafka 2.15.0. Each
trial read 100,000 warm-up and 5,000,000 measured records with 1 KiB values.
The same four-partition asynchronous workload used single-record polling
and zero fetch queue backoff on both clients.

| Metric | Baseline | 1.1.0.1 | Adverse ratio, 95% interval | Policy |
|---|---:|---:|---:|---|
| Records per second | 179,595 | 157,610 | 1.140 (1.110–1.170) | regression |
| CPU µs per record | 8.6752 | 10.2092 | 1.177 (1.136–1.218) | regression |
| Bytes per record | 4,818.06 | 5,209.17 | 1.0812 (1.0810–1.0813) | pass |

For throughput the policy divides baseline by candidate. For costs it
divides candidate by baseline. The comparison establishes the remaining
gap. Profiling is needed to attribute it to particular operations.

The comparison is in `mori://shinzui/rdkafka-hs-kenshou` at
`docs/reports/2026-12-28-benchmarks/comparison/drain-single.json`
(report URI pending), SHA-256
`6eabd7574601377fa5cb81b39b2335f0da10133155c900684c6182fc0baf2c55`.
