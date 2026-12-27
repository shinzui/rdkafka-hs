---
id: 26
slug: avoid-allocating-fatal-error-text-buffers-during-consumer-polls
title: "Avoid allocating fatal error text buffers during consumer polls"
kind: exec-plan
created_at: 2026-12-27T23:05:07Z
intention: "intention_01mawvzx14ec0aqrhpd23mh5sw"
provenance:
  created_by:
    model: "gpt-6.3-astra"
    harness: "codex-cli"
    at: 2026-12-27T23:05:07Z
---

# Avoid allocating fatal error text buffers during consumer polls

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

[IR-6](../improvement-requests/6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md) found that every healthy consumer poll allocates an 8,192-byte buffer and discards its decoded text. Ask for only the error code during polling. Applications should still see a fatal error immediately and recover its full explanation on demand. Demonstrate the saving on an idle consumer and one draining 1 KiB records.

## Progress

- [ ] All three public polls check the code without requesting text, and both callback modes retain fatal priority and diagnostics.
- [ ] A build fixed to the candidate commit allocates within 1,024 bytes per idle poll of the comparison client.
- [ ] A published release allocates under 7,168 bytes per 1,024-byte record and has a repeated comparison on a controlled machine.

## Surprises & Discoveries

## Decision Log

On 2026-12-27, keep the existing safe foreign-call convention and split the code query from the diagnostic query. The request isolates the cost of allocating and decoding text. Changing how the runtime schedules calls to C or pursuing the remaining throughput difference would confound that comparison.

## Outcomes & Retrospective

## Context and Orientation

`pollMessage`, `pollMessageAttributed` and `pollMessageBatch` in `src/Kafka/Consumer.hs` all call `pollFatalError` before serving records. It discards the description returned by `rdKafkaFatalError` in `src/Kafka/Internal/RdKafka.chs`. That wrapper allocates `nErrorBytes`, initializes the first byte and calls `peekCText` even on success. The public `consumerFatalError` uses both fields and must keep the full wrapper. Other functions also use `nErrorBytes`.

In `mori://confluentinc/librdkafka` (project-relative source paths, artifact URIs pending), `rd_kafka_fatal_error` in `src/rdkafka.c` reads the stored code, formatting text only on failure. `src/rdkafka_txnmgr.c` itself calls it with `NULL, 0`. Verify both healthy and raised-error paths against the linked library.

[ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) requires persistent generic fatal results even when the async callback thread has drained the original error. [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) keeps copied records pending in sync mode. [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) requires message acquisition and cleanup to remain scoped together. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) provides the private broker. [ADR-2](../adr/release-validation-before-publication.md) requires proof from an immutable published release.

## Plan of Work

### Milestone 1 — Query the code and preserve the explanation

In `src/Kafka/Internal/RdKafka.chs` add the internal wrapper below beside `rdKafkaFatalError`. Use `withForeignPtr` to retain the client, pass `nullPtr` and zero length to `rd_kafka_fatal_error` and convert the returned code with `cIntToEnum`. Give the inline call a distinct name such as `rdKafkaFatalErrorCodeRaw` in the c2hs directive that generates Haskell bindings from the C header. Do not allocate a buffer or decode text in this path. Keep the existing descriptive wrapper intact.

In `src/Kafka/Consumer.hs` change only the import and query used by `pollFatalError`. Map `RdKafkaRespErrNoError` to `Nothing` and every other code to `Just (KafkaResponseError RdKafkaRespErrFatal)`. Keep the check on each live poll before pending delivery, batch validation and queue reads. If [IR-5](../improvement-requests/5-make-destroying-a-consumer-safe-while-another-thread-polls-it.md) has added a shutdown check, retain it before any native access.

Run the existing `fatal` group in `test-integration/Kafka/Integration/FatalErrorTest.hs` unchanged first. It starts a second consumer with the same static group identity so the broker excludes the first. Check repeated fatal results, attributed errors without origin, the async singleton batch and the concrete `RdKafkaRespErrFencedInstanceId` cause with nonempty text. Add a separate case for fatal priority over ordinary sync batch rejection and zero batch size. Verify a healthy consumer still reports `Nothing` from `consumerFatalError`.

Reuse the observer from [ExecPlan 25](25-make-consumer-destruction-safe-during-record-polls.md) if already present. Use a single test-only forwarding wrapper in `test-integration/cbits/message_ownership.c` with observations exposed via `test-integration/Kafka/MessageTestSupport.hs`. For the monitored client count null/zero and non-null/positive arguments to the real native function during individual public calls. Isolate application probes from background calls and keep counters disabled outside the fixture. Require a code probe and no text requests for each healthy poll, including attributed and batch calls. Show that the explicit diagnostic query still requests text. Temporarily restore the old query to prove the check detects it. Regenerate `docs/bindings.md` and review the inventory for the single underlying C symbol. Refresh affected test mappings in `docs/testing/coverage-matrix.json` following `docs/testing/coverage.md`.

### Milestone 2 — Measure idle allocation on a fixed candidate

In `mori://shinzui/rdkafka-hs-kenshou` (all verification paths below are project-relative, artifact URIs pending), each cohort identifies a build with fixed dependencies. Set the same reachable candidate revision in `cohort/head.project` and `cohort/head.json`. Build `head` and `hw-baseline`, the comparison client, with matching compiler, native library, broker, runtime options and workload. Inspect each generated cohort identity and the run fingerprints. Rebuild after changing a pin. Verify a real idle group member with polls, no records and no poll errors.

The suite's `scripts/bench-check.sh` currently expects `head` and `released` to exceed baseline by 6,000 to 11,000 bytes per poll. In the verification change, apply the new absolute difference check to fixed cohorts and retain the old expectation only for historical builds. Keep the metric and workload checks. Record the actual bytes per poll, difference, build identities and run paths. A drop in total process memory cannot establish this result.

### Milestone 3 — Measure the release draining a backlog

After separately authorized publication, verify that the remote tag identifies the tested commit. Pin `cohort/released.project` and `cohort/released.json` to the published package at an index date containing it. Rebuild and verify the resolved identity. Repeat idle checks on the released build and drain with single-record polling. Confirm the actual payload size, record counts and absence of missing or unexpected records before interpreting measurements.

Repeat the comparison on a controlled driver with a separate private broker. Use the existing release policy, ten interleaved pairs in alternating order and matched native libraries. Report bytes per record, processor time and records per second for `drain-single`, plus the fixed-rate `end-to-end` comparison, including its 99th percentile latency. Retain intervals and policy verdicts even for remaining regressions. The old controlled drain measured 14,146 bytes per record on version 1.1.0.0. The exploratory buffer removal measured about 6,320 bytes on a different machine. Neither is release evidence for this change.

## Concrete Steps

From the repository root enter `nix develop`. With Apple Container running, use the project-local Redpanda on port 39092. Run these after the wrapper change and repeat the tests on the release candidate.

```bash
just bindings-inventory
just bindings-check
just test-it '--test-options=-p /fatal/'
just test
just test-it
just docs-check
```

From a fresh terminal enter the verification checkout and run the idle comparison. After publication repeat with `released` in place of `head`.

```bash
cd "$(mori path mori://shinzui/rdkafka-hs-kenshou)"
nix develop
for cohort in hw-baseline head; do
  just build-cohort "$cohort"
  just scenario "$cohort" rdkafka/client/benchmark/poll-idle-cost
done
```

For each `outcome=passed` line use the printed `run=` directory as `run`. Read the numeric metric from that run alone. The unit is one idle poll or one drained record, respectively.

```bash
jq -e '.summaries.measurements.measurements.metrics["rts.alloc-bytes-per-unit"].value | numbers' "$run/run-result.json"
```

In the same checkout use the rebuilt published cohort for the release drain. Run the final two commands only with authorized controlled-machine access and matching published payloads for both builds. Verify their identities first. The explicit policy selects release thresholds instead of the local exploratory defaults.

```bash
just build-cohort released
just scenario released rdkafka/consumer/benchmark/drain-throughput \
  --set consumer.poll=single --set record.payload-bytes=1024
POLICY=policies/rdkafka-release.json just cell-bench pair drain-single hw-baseline released 10
POLICY=policies/rdkafka-release.json just cell-bench pair end-to-end hw-baseline released 10
```

## Validation and Acceptance

AC-1 needs all three healthy poll paths free of a text buffer and an absolute idle difference of at most 1,024 bytes per poll. AC-2 requires the unchanged fatal tests and the full cause and description in both modes. AC-3 requires a published tag, strictly fewer than 7,168 bytes per 1,024-byte record on the released drain and a completed controlled comparison against `hw-baseline`. A batch average cannot substitute for the single-record drain. Record the tag, commit, cohort identities, run directories, raw measurements and controlled comparison in IR-6. Track any remaining throughput regression separately.

## Idempotence and Recovery

Each scenario creates its own run directory. Keep previous results, including failures. Discard comparisons with mismatched builds or invalid record counts and repeat with corrected inputs. If the idle gap remains high, inspect the call observer and the exact binary identity before profiling other allocations. Keep release proof open if the controlled environment or published package is unavailable. Never move a tag to incorporate a later change.

## Interfaces and Dependencies

```haskell
rdKafkaFatalErrorCode :: RdKafkaTPtr -> IO RdKafkaRespErrT
rdKafkaFatalError :: RdKafkaTPtr -> IO (RdKafkaRespErrT, Text)
```

Both wrappers live in `Kafka.Internal.RdKafka` and use the existing native symbol. Keep public types and dependency bounds unchanged. The first wrapper is for polling and the second remains the diagnostic path.
