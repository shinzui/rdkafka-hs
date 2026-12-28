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
  reviews:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-27T23:36:04Z
      verdict: "changes-requested"
      note: "The release commands can reuse stale cell payloads, the idle check rounds away boundary failures, and the poll observer lacks an isolation procedure."
  revisions:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-27T23:36:04Z
      mode: "update"
      note: "Specify per-call native controls, exact allocation checks, cohort and payload verification, and the evidence needed to close IR-6."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-27T23:47:00Z
      mode: "implement"
      note: "Implement code-only consumer probes and verify diagnostic priority, coverage and pinned allocation."
---

# Avoid allocating fatal error text buffers during consumer polls

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

[IR-6](../improvement-requests/6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md) found that every healthy consumer poll allocates an 8,192-byte buffer and discards its decoded text. Ask for only the error code during polling. Applications should still see a fatal error immediately and recover its full explanation on demand. Demonstrate the saving on an idle consumer and one draining 1 KiB records.

## Progress

- [x] 2026-12-27 — All three polls request only the code. Both callback modes passed real fencing and injected priority tests, including on the extracted package.
- [x] 2026-12-27 — The pinned candidate used 4,095.06 bytes per idle poll against 3,885.31 on the baseline. The unrounded difference passed the 1,024-byte limit.
- [x] 2026-12-28 UTC — Hackage 1.1.0.1 allocated 6,326.09 bytes per 1,024-byte record locally. Both ten-pair cell comparisons are complete. Allocation passed on both workloads.

The original two fencing cases passed before the edit. With the new tests and
the original query, a separate build in `dist-plan26-control` failed both
`probe async` and `probe sync` at `pollMessage text requests` (expected 0,
observed 1). All six cases matching `/fatal/` passed with the code-only
query. GitHub master resolved to the tested commit
`c7ff086af28a89ac9d7a28f25217af2cd127a382` after the approved push.

## Surprises & Discoveries

On 2026-12-27 a standalone C probe against linked librdkafka 2.15.0 queried a new consumer with `NULL, 0`, injected a fatal error with `rd_kafka_test_fatal_error`, read the code, requested text and read the code again. The diagnostic remained available. This checks the C interface only. Milestone 1 checks the Haskell paths independently.

```text
version=2.15.0 healthy=0 set=0 code=82 full=82 repeated=82 text=test_fatal_error: plan26-check
```

The default idle benchmark calls only `pollMessage`. The verification suite originally rounded each idle value before subtraction, and its controlled runs use separately published Linux executables. A local build alone cannot establish which code the controlled run measured.

During release validation two fresh secure Kafka fixtures returned
`GROUP_AUTHORIZATION_FAILED` before the allowed record in the sync ACL
test. In librdkafka 2.15.0, `rd_kafka_cgrp_handle_FindCoordinator` forwards
the first non-retriable group error to the consumer queue and suppresses
repeats. An independent assigned fetch can complete on either side of that
error. Commit `ef7eb2b` accepts that single ordering under a deadline,
requires the exact assigned record and preserves both the `WaitCoord`
commit result and the broker denial audit. No library behavior changed.

## Decision Log

On 2026-12-27, keep the existing safe foreign-call convention and split the code query from the diagnostic query. The request isolates the cost of allocating and decoding text. Changing how the runtime schedules calls to C or pursuing the remaining throughput difference would confound that comparison.

On 2026-12-27, use a native argument check for each public API and the unrounded idle difference for the allocation budget. The first catches a missed call site. The second measures actual Haskell allocation, including a buffer allocated but never passed to C.

## Outcomes & Retrospective

On 2026-12-27 the candidate passed 78 unit and 756 integration tests in
normal, mapped and isolated source-package runs on Apple Silicon with
GHC 9.12.4, librdkafka 2.15.0 and Redpanda v26.2.1. Four nonthreaded
cases and 43 tooling checks passed. Both generated foreign calls are safe.
The inventory lists the fatal query once. Binding, documentation and Cabal
checks passed. ADR-6 now records why the poll and diagnostic queries differ.

The mapped source fingerprint is
`ac551f61a3ef985edbba8e690a5598a356a9109ee35b05e00ea2c3e546816aac`.
The code-only wrapper ran 1,081 times and the diagnostic wrapper 12 times.
Neither had a missed tick. All 264 existing classifications in the two edited
modules still refer to unchanged source lines, including 78 moved by three
lines. No handwritten miss was unexplained.

The default `just coverage-check` lacks 26 external registrations. The
candidate passed all 17 authentication cases and all nine broker cases on
run-owned Apache Kafka 4.4.0 with Java 21.0.11. The first broker run reported
`UNKNOWN_TOPIC_OR_PART` before the cooperative sync split. The complete
fresh-fixture rerun passed without code changes. Checking the combined
evidence with `python3 scripts/check-coverage.py --evidence dist-compatibility/plan26/combined.json`
initially left four stale rows. After the broker policy check below, three
still require new evidence. Keep the previous fingerprints for `ENV-linux`,
`ENV-newer` and `ENV-producer-native-headers` until the Linux build, newer
toolchain and native heap diagnostics are qualified again.

The unreleased 1.1.0.0 source archive had SHA-256
`abdee6244ae79c37aba9f76b3c827a506780674a002a45a032766cf0e1c59e59`.
All four components built inside its extraction. All 108 runtime, test,
example, tooling and Cabal files matched. A scratch clone of
`mori://shinzui/kafka-effectful` at `75b5676c58eee3f333d3438aac1fbef53672a6a6`
used that extraction in place of the previous dependency in all five
components. Its build and 44 tests passed. A versioned release still needs
its own candidate validation.

Commit `de7b5fbe21077839048b7d1375796edd3cff5e39` in
`mori://shinzui/rdkafka-hs-kenshou` records the verification changes.
All three local cohorts built and the refreshed head payload check passed.
The 49-run `just bench-check` passed. Its shorter idle workload measured
a difference of +202.53 bytes per poll for head and +6,763.90 for the
historical release. BUG-2 still reproduced on all three clients. The
two short producer comparisons were inconclusive overall, as permitted
by this check. The five-pair deliberate slowdown registered a regression.
The head and baseline used identical workload settings, runtime fingerprints,
native versions and broker versions. The verification script accepts both
signs at 1,024 and rejects both at 1,024.1. Only the historical Hackage pin
uses the old open interval of 6,000 to 11,000 bytes. The candidate drain
measured 6,316.783552 bytes per 1 KiB record. [IR-6](../improvement-requests/6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md#candidate-evidence)
records the client identities, local result directories and measurements.

### Release validation

The user authorized publication of 1.1.0.1 and separately authorized
the two Linux payload uploads and two ten-pair comparisons on cell alpha.
On 2026-12-27 the fetched annotated tag [v1.1.0.1](https://github.com/shinzui/rdkafka-hs/releases/tag/v1.1.0.1)
resolved to the tested commit `613a0abd1e927ada43c2991697b65991c49c9832`.
The [published archive](https://hackage.haskell.org/package/rdkafka-hs-1.1.0.1)
matched the tested tarball byte for byte. Its SHA-256 is
`61ae0a4145e49ff5551258c0c71271c0694514061537352b35bb42411bf487a4`.
Haddock documentation was published with the package.

All 164 packaged files matched the checkout. All four components built
under the extraction-local Cabal project. The normal, mapped and packaged
suites each passed 78 unit and 756 integration tests on the primary tuple
above. The repeated downstream build passed all 44 tests. Formatting,
Cabal, bindings, knowledge bundles, Nix build, flake checks, 43 tooling
checks and four nonthreaded cases passed.

The release fingerprint is
`e68dd92d9e6b81ca6401bb9018f4a083ca8499d4b5364ae9c1f75a5980426c52`.
The code-only query ran 1,089 times and the diagnostic query 12 times.
The final extracted binary passed 17 authentication and nine broker
tests on disposable Apache Kafka 4.4.0 fixtures. The combined evidence
in `dist-compatibility/plan26-final/combined.json` verifies 178 contract
rows. The three outstanding supplemental rows listed above retain their
previous fingerprints.

### Release measurements and closure

The Hackage index at 2026-12-28T02:50:46Z contains 1.1.0.1.
Commit `402acf00a8156acdbd98e500cd733af84f14a776` in
`mori://shinzui/rdkafka-hs-kenshou` pins the published archive and
requires the same idle budget on both builds. The check accepted ±1,024
bytes and rejected ±1,024.1. All 59 benchmark checks ran successfully,
including one repeat of the deliberate slowdown after an inconclusive
first attempt. The focused idle result was +143.43343207888438 bytes
per poll. The 1,000,000-record drain measured 6326.094824000001 bytes
per record after warm-up.

Both Linux payloads matched the clean verification revision, source
hashes, descriptors and client versions. All 40 trials passed their record
checks. Local replay reproduced both policy verdicts and every metric
from the sealed trials. The cell reported no lease or quarantine afterwards.
The controlled drain allocated 5,209 bytes per record against 4,818.
Throughput and processor time still regressed, at 157,610 versus 179,595
records/s and 10.21 versus 8.68 µs per record. The fixed-rate workload
passed every metric, including p99 of 7.84 ms for both clients. The original
allocation target is met. No new cause is inferred for the residual gap.

[IR-6](../improvement-requests/6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md#controlled-release-comparison)
records the run directories, identities, figures and intervals. The
verification checkout archives the report and evidence in commit
`3809fbd773572140707e5183128a807b5053ada4`. The full readiness verdict
for 1.1.0.0 remains historical. [IR-7](../improvement-requests/7-reduce-the-processor-cost-of-single-record-consumer-polls.md)
tracks the CPU and throughput work separately. ADR-6 covers the durable
polling decision.

[FRIC-1](../friction-log/1-existing-request-origins-are-missing-from-the-local-plan-registry.md)
was accepted after direct verification of the four source plans behind
five unresolved request origins. Keep their canonical references.

### Broker topic policy

On 2026-12-27 the same integration executable from the measured Git candidate
passed `rdkafka-hs-integration.topic-configuration.unsupported configuration follows the declared broker policy`
twice. With `RDKAFKA_TEST_UNKNOWN_TOPIC_CONFIG_POLICY=ignore`, the private
Redpanda v26.2.1 broker applied the valid configuration and ignored the
unsupported one. With `RDKAFKA_TEST_UNKNOWN_TOPIC_CONFIG_POLICY=reject`, a
disposable Apache Kafka 4.4.0 broker returned `InvalidConfig` and created no
topic. Both runs checked the two native configuration calls and balanced
cleanup. The local log is `dist-compatibility/plan26/topic-policy.log`
with SHA-256 `29dbd8ef8d9509c5bf27797ae5e68b70e637a3b6e3a2a9bdeb531291c348ea00`.

The final 1.1.0.1 binary passed both checks again. The log is
`dist-compatibility/plan26-final/topic-policy.log` with SHA-256
`9792b6aa4938e37f80e33512587325eb59b6b23852f11e3a57f6075d0ec5c760`.

## Context and Orientation

`pollMessage`, `pollMessageAttributed` and `pollMessageBatch` in `src/Kafka/Consumer.hs` all call `pollFatalError` before serving records. It now calls `rdKafkaFatalErrorCode` with no text buffer. Previously it discarded the description returned by `rdKafkaFatalError` in `src/Kafka/Internal/RdKafka.chs`. That wrapper allocates `nErrorBytes`, initializes the first byte and calls `peekCText` even on success. The public `consumerFatalError` still uses both fields. Other functions also use `nErrorBytes`.

In `mori://confluentinc/librdkafka` (paths relative to the Mori project root, source artifact URIs pending), `librdkafka/src/rdkafka.c` reads the stored code in `rd_kafka_fatal_error`. Only a raised error takes a read lock and calls `rd_snprintf`. `librdkafka/src/rdkafka_txnmgr.c` uses `NULL, 0` to request only the code. The header `librdkafka/src/rdkafka.h` also declares the test injection function.

[ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) requires persistent generic fatal results even when the async callback thread has drained the original error. In sync mode the application serves callbacks itself. [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) keeps copied records pending in that mode. [ADR-22](../adr/async-consumers-require-a-threaded-runtime.md) requires a threaded runtime for async consumers and preserves ordinary sync batch rejection. [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) scopes message acquisition and cleanup together.

[ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) provides the private broker. [ADR-10](../adr/release-coverage-requires-behavior-and-ownership-evidence.md) requires controls that detect the original fault and evidence tied to the tested sources. [ADR-2](../adr/release-validation-before-publication.md) separates complete candidate validation, publication and remote tag verification.

## Plan of Work

### Milestone 1 — Query the code and preserve the explanation

In `src/Kafka/Internal/RdKafka.chs` add the following helper beside `rdKafkaFatalError`. The c2hs directive generates a safe Haskell call to C under a distinct name. Keep the existing descriptive wrapper intact, but move its “Cheap enough to call on every poll” comment to the code-only helper and qualify it as the healthy path.

```haskell
rdKafkaFatalErrorCode :: RdKafkaTPtr -> IO RdKafkaRespErrT
rdKafkaFatalErrorCode k =
    withForeignPtr k $ \kPtr ->
        cIntToEnum <$> {# call rd_kafka_fatal_error as rdKafkaFatalErrorCodeRaw #} kPtr nullPtr 0
```

In `src/Kafka/Consumer.hs` import both wrappers. Change only the query in `pollFatalError` to bind the code directly. Preserve the mapping from `RdKafkaRespErrNoError` to `Nothing` and every other code to `Just (KafkaResponseError RdKafkaRespErrFatal)`. Keep this check before pending delivery, batch validation and queue reads. If [IR-5](../improvement-requests/5-make-destroying-a-consumer-safe-while-another-thread-polls-it.md) has added a shutdown check, retain it before any native access.

First run the unchanged `public-contract.fatal.async` and `public-contract.fatal.sync` cases in `test-integration/Kafka/Integration/FatalErrorTest.hs`. A second consumer with the same static group identity causes the broker to exclude the first. Both modes must report repeated generic fatal errors, an attributed error without topic, partition or offset, and the concrete `RdKafkaRespErrFencedInstanceId` with nonempty text on request. Async batches return a single fatal error.

Add separate cases to the same group. Reuse the single `rd_kafka_fatal_error` observer from [ExecPlan 25](25-make-consumer-destruction-safe-during-record-polls.md) if present. Otherwise implement it in `test-integration/cbits/message_ownership.c` using `REAL` to forward every call unchanged, outside the mutex. In the existing `rd_kafka_new` wrapper in `test-integration/cbits/callback_lifetime.c`, follow the client-created hook pattern to capture the fixture's next successful consumer while armed. Clear the borrowed pointer before teardown. Expose bracketed controls in `test-integration/Kafka/MessageTestSupport.hs` independent of message-fault modes.

Measure one public call at a time on this client. Use `APPLICATION_CALL` to exclude librdkafka's own calls. It cannot distinguish Haskell threads. The current callback loop calls `pollConsumerEvents'` without a fatal probe, so check a callback-only control for zero probes and reuse any application-thread filter added by Plan 25. Count null/zero, non-null/positive and invalid combinations separately under the mutex. Disable and reset on exceptions.

On an empty assigned topic in each mode require at least one code query, zero text queries and zero invalid pairs per healthy poll. Check plain and attributed timeouts, an empty positive-size async batch and the usual sync `KafkaBadSpecification`. A separate `consumerFatalError` must request text and return `Nothing`. Run the new tests against the old query in an isolated build and require a text-request failure after successful compilation. Restore the fix and require them to pass.

For priority, add a test-only C helper that calls `rd_kafka_test_fatal_error` on the live fixture with `RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID` and a distinctive reason. Keep the consumer alive through the call, use a safe foreign import and require successful injection. Keep the real broker fencing cases as the independent check.

Before injection in sync mode, buffer a record via `pollConsumerEvents` with a bounded timeout. Use `withMessageFault 16` (observe a real sync record without changing it) and the `balanced 1` assertions shared through `test-integration/Kafka/MessageTestSupport.hs` to establish acquisition and release. End that observation before injection. Each single-record API must report fatal ahead of the buffered copy. A positive-size sync batch and zero-size async batch must each return `[Left (KafkaResponseError RdKafkaRespErrFatal)]`. Recover the injected cause and reason afterwards. Use the existing fenced cleanup pattern.

### Milestone 2 — Measure idle allocation on a fixed candidate

In `mori://shinzui/rdkafka-hs-kenshou` (all verification paths below are project-relative, artifact URIs pending), a cohort is a client build with fixed dependencies. Put the same reachable full candidate commit in `cohort/head.project` (`tag`) and `cohort/head.json` (`rdkafka-hs` source `rev`). Match the package version to the candidate's `rdkafka-hs.cabal`. Check the suite's `kenshou-rdkafka/kenshou-rdkafka.cabal` range before building. The current range is `>=1.1 && <1.2`. Refresh the source lock and rebuild whenever a descriptor changes.

Measure `head` against `hw-baseline` on the same quiet machine with matching compiler, native library, broker version, runtime options and workload. The default `poll-idle-cost` in `kenshou-rdkafka/src/Kenshou/Suite/Rdkafka/Benchmark/Consume.hs` uses `pollInto` in `kenshou-rdkafka/src/Kenshou/Suite/Rdkafka/Benchmark/Kit.hs` to poll one record at a time in async mode. One unit is one idle poll. Require an absolute difference of at most 1,024 bytes per poll.

Update `poll_allocation` in `scripts/bench-check.sh` and the current expectations in `docs/baseline-differences.md` alongside each pin change. Apply the new limit to `head` first. Keep the original signed excess above 6,000 and below 11,000 only for the historical `released` pin until it advances. Then require the new limit for both. Select the rule from the pinned build, never from the observed allocation. Compare raw positive numbers before rounding for display. Check both signs at 1,024 (pass) and 1,024.1 (fail). Keep the workload, native version and measurement checks.

### Milestone 3 — Measure the release draining a backlog

Validate the complete release candidate, including its source distribution and downstream build, before any separately authorized publication. Afterwards fetch the remote tag, resolve it to a commit and compare it with the tested candidate. In the verification checkout pin `cohort/released.project` and `cohort/released.json` to that Hackage version with matching index dates containing it. Rebuild, repeat idle checks and measure a single-record drain with 1,024-byte values. The measured window excludes warm-up records.

A controlled run uses a pair of machines called a cell. The local executable plans the workload. The driver runs the Linux executables described by `payloads/hw-baseline.json` and `payloads/released.json`. Refresh stale payloads before leasing the cell. Verify the descriptor digest, client source and version in each published identity against the intended cohort. Local Cabal builds and controlled Nix builds have different plan hashes.

Repeat the comparison on a controlled driver with a separate private broker. Use the existing release policy, ten interleaved pairs in alternating order and matched native libraries. Report bytes per record, processor time and records per second for `drain-single`, plus the fixed-rate `end-to-end` comparison, including its 99th percentile latency. Retain intervals and policy verdicts even for remaining regressions. The old controlled drain measured 14,146 bytes per record on version 1.1.0.0. The exploratory buffer removal measured about 6,320 bytes on a different machine. Neither is release evidence for this change.

## Concrete Steps

### Library checks

From the repository root enter `nix develop` with Apple Container running. The integration recipe starts the private Redpanda on port 39092. Run the focused command before adding cases and again after adding them. Run the full checks on the fixed candidate.

```bash
just test-it '--test-options=-p /fatal/'
just bindings-inventory
just bindings-check
just test
just test-it
just coverage
just docs-check
```

Require passing normal and instrumented tests, including the named fencing cases. `scripts/binding-inventory.sh` deduplicates inline calls by C name and label, so expect one `rd_kafka_fatal_error` row in `docs/bindings.md` and possibly no diff. Check the actual arguments with the observer.

Follow [the coverage guide](../testing/coverage.md) to map the four affected public functions to exact test names in `docs/testing/coverage-matrix.json`. Inspect `dist-coverage/evidence.json` and `dist-coverage/reports/misses.json` for the new wrapper and shifted source lines. Recheck affected classifications against the changed files before updating whole-file hashes. `just coverage` alone omits external qualification contexts. Only refresh fingerprints for behavior proved on this candidate. Report any outstanding supplemental evidence separately when running `just coverage-check`.

### Idle comparison

In a fresh terminal enter the verification checkout. Run the remaining commands inside its development shell, where each local scenario starts its own private broker.

```bash
cd "$(mori path mori://shinzui/rdkafka-hs-kenshou)"
nix develop
```

After updating the pins set `candidate=head`. Repeat with `candidate=released` after publication. Build all three for `just bench-check`. Its separate `held_up` check assumes [BUG-2](../bug-reports/2-a-batch-poll-waits-a-fifth-of-a-second-for-the-callback-thread.md) still reproduces. If that changes, report it separately and preserve the focused idle evidence.

```bash
candidate=head
(
  set -e
  just payload-lock "$candidate"
  for cohort in hw-baseline head released; do
    just build-cohort "$cohort"
  done
  just payload-check "$candidate"
)
```

Proceed only after all builds and the payload check succeed.

```bash
just bench-check
for cohort in hw-baseline "$candidate"; do
  just scenario "$cohort" rdkafka/client/benchmark/poll-idle-cost
done
```

For the two focused runs require `outcome=passed` and `exit=0`. Set `baseline_run` and `candidate_run` to the respective printed `run=` paths. Compare runtime and broker settings and inspect the resolved client in each `dist-COHORT/cohort-identity.json`. The following check uses the exact identities and reports the signed difference before testing both limits.

```bash
jq -es --slurpfile base dist-hw-baseline/cohort-identity.json \
  --slurpfile test "dist-$candidate/cohort-identity.json" '
  def idle:
    .summaries.measurements.measurements as $m |
    .summaries.verdicts["poll-idle-cost"] as $v |
    select(.outcome == "passed" and .failures == [] and
      $m.grade == "benchmark" and $m.health == [] and $v.labels == [] and
      $v.poll == "single" and $v.callbackPollMode == "async" and
      $v.pollWaitMillis == 10 and $v.handicapNanos == 0 and
      $v.groupMembers == 1 and $v.polls >= 800 and
      $v.recordsSeen == 0 and $v.pollErrors == 0) |
    $m.metrics["rts.alloc-bytes-per-unit"].value | numbers | select(. > 0);
  select(length == 2 and .[0].cohort == $base[0] and .[1].cohort == $test[0] and
    .[0].fingerprint.nativeLibraries.librdkafka != null and
    .[0].fingerprint.nativeLibraries.librdkafka == .[1].fingerprint.nativeLibraries.librdkafka and
    .[0].fingerprint.runtime == .[1].fingerprint.runtime) |
  (.[0] | idle) as $b | (.[1] | idle) as $c |
  {baseline: $b, candidate: $c, delta: ($c - $b)} |
  ., (.delta >= -1024 and .delta <= 1024)
' "$baseline_run/run-result.json" "$candidate_run/run-result.json"
```

### Release drain and controlled comparison

In the same verification shell after rebuilding `released`, run the default count of 20,000 warm-up and 1,000,000 measured records. Set `run` to this passing scenario's printed directory before running the second command.

```bash
just scenario released rdkafka/consumer/benchmark/drain-throughput \
  --set consumer.poll=single --set record.payload-bytes=1024

jq -e --slurpfile release dist-released/cohort-identity.json '
  .summaries.measurements.measurements as $m |
  .summaries.verdicts["drain-throughput"] as $v |
  select(.cohort == $release[0] and .outcome == "passed" and .failures == [] and
    $m.grade == "benchmark" and $m.health == [] and $v.labels == [] and
    $v.poll == "single" and $v.shape.payloadBytes == 1024 and
    $v.fetchQueueBackoffMillis == 0 and $v.handicapNanos == 0 and
    $v.sabotaged == false and $v.warmUpRecords == 20000 and
    $v.steadyRecords == 1000000 and $v.storedByBrokers == 1020000 and
    $v.taken.records == $v.storedByBrokers and $v.taken.strangers == 0 and
    $v.taken.pollErrors == 0) |
  $m.metrics["rts.alloc-bytes-per-unit"].value | numbers | ., (. > 0 and . < 7168)
' "$run/run-result.json"
```

Each allocation check must print a measurement followed by `true` and exit zero. Missing output, a false result or a failed scenario cannot count.

Only with authorization for uploads and paid cell time, follow the verification checkout's `README.md` section “Cell payloads”. Publishing requires a clean checkout, an x86_64 Linux builder and bucket write access. Run `just payload-publish released` for a stale or absent release payload and `just payload-publish hw-baseline` if the baseline also needs refreshing. Verify both identities before starting the cell. Expect the same clean suite revision and two successful checks.

```bash
jq '.harness' payloads/hw-baseline.json payloads/released.json
for cohort in hw-baseline released; do
  jq -e --slurpfile localBuild "dist-$cohort/cohort-identity.json" '
    .cohortIdentity as $cell | $localBuild[0] as $build |
    .harness.dirty == false and $cell.resolver == "nix" and
    $cell.cohort == $build.cohort and $cell.descriptorSha256 == $build.descriptorSha256 and
    ($cell.components | map(select(.id == "hw-kafka-client" or .id == "rdkafka-hs"))) ==
    ($build.components | map(select(.id == "hw-kafka-client" or .id == "rdkafka-hs")))
  ' "payloads/$cohort.json" || break
done
```

Confirm the authorized cell is available, then run the two comparisons with the release policy.

```bash
just cell status --cell alpha
POLICY=policies/rdkafka-release.json just cell-bench pair drain-single hw-baseline released 10
POLICY=policies/rdkafka-release.json just cell-bench pair end-to-end hw-baseline released 10
```

Keep both printed `comparison.json` files and their trials. Check `design=abba` (alternate which client runs first), ten pairs and only the cohort varying. Verify actual client identities, native versions and the 1,024-byte single-record drain from the trials. A policy regression can exit nonzero with a valid comparison. Run both workloads and distinguish that verdict from missing, invalid or inconclusive evidence.

## Validation and Acceptance

**AC-1.** Require zero text-buffer allocations in the three healthy poll paths, verified by inspecting the code and the per-call controls. The pinned candidate's absolute idle difference from `hw-baseline` must be at most 1,024 bytes per poll.

**AC-2.** Require the unchanged fencing cases and the priority checks to pass in both modes. Every live poll reports the generic fatal error first. The explicit diagnostic query still returns the underlying cause and description.

**AC-3.** Require a verified published tag, strictly fewer than 7,168 bytes per 1,024-byte record on the released single-record drain and the completed controlled comparison against `hw-baseline`. Record the tag, commit, cohort identities, run directories, raw measurements and controlled comparison in IR-6. Track remaining throughput regressions separately.

## Idempotence and Recovery

Each scenario creates its own run directory. Keep previous results, including failures. Discard comparisons with mismatched builds or invalid record counts and repeat with corrected inputs. If the idle gap remains high, inspect the call observer and the exact binary identity before profiling other allocations. Keep release proof open if the controlled environment or published package is unavailable. Never move a tag to incorporate a later change.

## Interfaces and Dependencies

```haskell
rdKafkaFatalErrorCode :: RdKafkaTPtr -> IO RdKafkaRespErrT
rdKafkaFatalError :: RdKafkaTPtr -> IO (RdKafkaRespErrT, Text)
```

Both wrappers live in `Kafka.Internal.RdKafka` and use the existing native symbol. Keep public types and dependency bounds unchanged. The first wrapper is for polling and the second remains the diagnostic path.

## Revision note

2026-12-27 — Added per-call controls and explicit checks of raw measurements, cohort identities and published payloads because the idle workload covers only one poll API and a local rebuild leaves the controlled executable unchanged.
