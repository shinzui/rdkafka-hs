---
id: 27
slug: reduce-the-processor-cost-of-single-record-consumer-polls
title: "Reduce the processor cost of single-record consumer polls"
kind: exec-plan
created_at: 2026-12-28T18:26:17Z
intention: "intention_01mayycmg5ejz9eqrads0557z1"
provenance:
  created_by:
    model: "gpt-6.3-astra"
    harness: "codex-cli"
    at: 2026-12-28T18:26:17Z
  reviews:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T19:39:49Z
      verdict: "changes-requested"
      note: "The release check accepts a mismatched executable, the local comparisons omit the release-to-checkout control, and admission does not protect against graceful close."
  revisions:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T19:39:49Z
      mode: "update"
      note: "Bind trials to sealed results and payloads, separate historical and current costs, and cover queue lifetime and both runtimes."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T19:52:38Z
      mode: "implement"
      note: "Measure the three controls, isolate consumer poll costs and verify the retained change."
---

# Reduce the processor cost of single-record consumer polls

Keep Progress, Surprises & Discoveries, Decision Log and Outcomes & Retrospective current. Record implementation friction using [the friction guide](../../agents/skills/exec-plan/FRICTION.md). Before completion, carry lasting decisions into `docs/adr/` and record the disposition of any friction entries here.


## Purpose / Big Picture

A service that calls `pollMessage` once per record should drain a backlog faster and spend less processor time on each record while retaining prompt fatal errors and safe shutdown. [IR-7](../improvement-requests/7-reduce-the-processor-cost-of-single-record-consumer-polls.md) asks for an explanation of the cost and a published client that passes all three performance checks against hw-kafka-client 5.3.0. The proof is a controlled comparison that accounts for every record.


## Progress

- [x] 2026-12-28 — Matched profiles and five uninstrumented pairs isolated the topic-name conversion. Removing the intermediate character list saved 448 CPU ns/record (95% interval 288–608) and 2,458 bytes/record. [Measurements](../testing/single-record-poll-cost.md) separate that shared cost from the original regression.
- [x] 2026-12-28 — The combined candidate saved 32% CPU against the starting checkout and passed both default allocation checks. The normal, mapped and extracted suites passed, and all 14 compiled faults failed as intended.
- [ ] The verified published package passes throughput, processor time and allocation policy in ten interleaved pairs, with all trial identities and intervals retained.

Use `de4d9683c71142110526b5844cda71329aa24c2c` for `before27` on every restart. Its Git archive has SHA-256 `5756dd7d7abb3f1dd4423538dacd8d8faaf7ab2f994765c1a9ea1377f8dac409`.

The retained build is `both27` at `cf83dc3bc247cdc7bab779834a9e053a946e8080`. The [run inventory](../testing/single-record-poll-cost.json) identifies each archive, executable and sample. The first candidate `after27` is the decoder alone at `f4a34bd`. Its drain passed allocation but the default idle comparison failed twice. Use fresh names when repeating local trials.

The user authorized a verified GitHub and Hackage release, excluding paid cell time. The release procedure requires approval of the proposed 1.1.0.2 version and changelog before editing the release files. After approval, repeat the checks at the versioned commit, verify the remote tag and archive, advance the published cohort and run its local allocation checks. Keep [IR-7](../improvement-requests/7-reduce-the-processor-cost-of-single-record-consumer-polls.md) open pending the separately authorized ten-pair comparison.


## Surprises & Discoveries

The first mapped run missed shutdown and deadline expiry inside the callback lock in `waitForRecords`. The idle background poll now sleeps outside that lock. Two new batch cases hold another admitted poll there, wait for the retry to block, then force shutdown or let the original deadline expire. They count native reads after the lock opens. Both branches ran on the repeat.

[FRIC-2](../friction-log/2-local-poll-comparisons-share-a-cohort-plan-hash.md) explains why the local series need a replay. The suite uses the package plan hash for the varying cohort. This ignores a change between local archives with the same package versions and flags. All ten trials were usable. The local control comparison holds the plan hash fixed and the independent digest checks below establish which executable ran.

The idle sampler reads cumulative allocation at garbage collections. In the first comparison the baseline advanced once during measurement and the decoder build twice, the second time at 27 seconds from sampler start in a window ending near 28 seconds. An idle poll never decodes a topic. The combined build passed the default check. A diagnostic with `GHCRTS=-A128k` exceeded the limit by 735 bytes/poll. Changing inlining did little to narrow that difference.

On 2026-12-28 the local five-pair comparison reproduced the historical CPU gap at +574 ns/record (95% interval +434 to +713). The checkout then added 717 bytes/record over the release, but its CPU interval of −58 to +300 ns/record did not establish a change. The published descriptors resolve different versions of `network`. The checkout and candidate share the release's version.

The December 28 cell results record one capability at process startup. The sealed `run-spec.json` sets `runtime.capabilities` to four and `onBenchBroker` applies it around the workload. Verify that setting in the run specification. The cohort identity describes packages and can stay the same across different executable builds, so also match the payload digest recorded by the cell.


## Decision Log

On 2026-12-28, retain the combined decoder and field reads. Its paired CPU interval against the checkout is entirely favorable, and both throughput and allocation improved. Leave admission, fatal checks, queue selection, callback processing, retry deadlines and cleanup intact. Keep the original default allocation checks for the release and report sensitivity to collection timing separately.

On 2026-12-28, drop the queue experiment. Its five pairs cost an extra 145 CPU ns/record (95% interval +58 to +232) despite saving 126 bytes. Keep the two bounded field accesses in [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) on the faster calling convention after confirming a 599–1,025 ns/record saving against the checkout. Preserve safe polling, diagnostic and header calls. Measure the combined build independently.

On 2026-12-28, follow the failed idle checks with the queue experiment. Also isolate the scheduler cost of reading borrowed topic and timestamp fields. On librdkafka 2.15.0 these are bounded field accesses. The fatal query, header parsing and all potentially blocking or callback-capable calls must stay safe.

On 2026-12-28, test the conversion of a borrowed topic name first. All three polling threads showed UTF-8 decoder frames. The sampled stacks did not isolate the pending-buffer update. The generated binding reads a list of characters and `readTopic` packs it back into text on every record. Both clients do this, so a saving here can offset a regression without explaining its origin. Preserve the original foreign decoder on non-ASCII input.

On 2026-12-28, separate the published 1.1.0.1 build from the pre-change checkout in the experiment. Both report the same package version. Only the latter includes poll admission and bounded waits from [Plan 25](25-make-consumer-destruction-safe-during-record-polls.md). Those operations can affect the new candidate but cannot explain the original release comparison. Keep them in the implementation control and in the optimized build. The checkout also changed background callback polling to a nonblocking call followed by a 100 ms sleep. Measure the combined checkout difference separately before attributing any part to a specific change.


## Outcomes & Retrospective

### Local performance

The [paired measurements](../testing/single-record-poll-cost.md) show a saving of 1,367 CPU ns/record against `before27` (95% interval 1,165–1,570). The final build also beat hw-kafka-client 5.3.0 on all three exploratory metrics. The decoder and two field reads were isolated in separate trials. Both clients paid conversion costs, and the workstation comparisons do not establish the cause of the historical Linux gap. All seven five-pair series passed the per-run record and identity checks. The default idle difference was +441.44 bytes/poll and the million-record drain used 4,547.70 bytes/record. Repeat both on the published cohort.

### Behavior and ownership

The new synchronous and asynchronous cases inspect complete plain and attributed records after release and subsequent timeouts. A native fixture exercises the non-ASCII fallback with Latin-1. The compiled truncation fault first affected the producer's delivery confirmation. Moving it to the consumer conversion isolated the expected record mismatch. The native retained-object control and the truncation test detect different failures.

On Apple Silicon Darwin, GHC 9.12.4 and librdkafka 2.15.0 with private Redpanda v26.2.1, normal, mapped and extracted suites at `955300f` each passed 78 unit and 804 integration tests. This revision adds test and runner changes only to the measured library. Focused runs passed 6 fatal, 94 message, 146 destruction, 14 callback buffer and 4 runtime cases. The four nonthreaded cases passed independently. A separate Apple Clang 21 AddressSanitizer build of `mori://confluentinc/librdkafka` at `9a94e11452cdeb0a844db44ee5dd01ccbe17d3ab` (revision URI pending) detected the intentional use-after-free and passed all 41 message tests. The logs are in `dist-compatibility/plan27-local/asan-{control,messages}.log`. Leak detection was disabled.

The unchanged controls passed and all eight buffer, five message and one runtime mutations failed at the intended assertions. The three manifests under `dist-mutations/` (`20261228T215216Z-buffer-53525-0`, `20261228T220011Z-messages-93060-0` and `20261228T215903Z-runtime-81812-0`) identify the same tested revision, source fingerprint and package archive.

### Coverage and packaging

All 43 tooling checks passed. The measured fingerprint is `c753f108d8b13283afc94a378364786906befa13cd22df5d18768542f7b28d68`. The combined manifest includes the 17 authentication and nine broker cases on isolated Apache Kafka 4.4.0 with Java 21.0.11. Both topic configuration policies passed. We remapped classifications against unchanged source lines and found no unexplained handwritten miss. The default inventory exits 1 because it also lacks the supplemental tests. With `--evidence dist-compatibility/plan27-local/combined.json`, the development and strict checks exit 1 only for stale `ENV-linux`, `ENV-newer` and `ENV-producer-native-headers`. We refreshed 178 contracts and retained the prior evidence on those three.

The unpublished archive kept version 1.1.0.1 with SHA-256 `e907d470c32265e450424150e6d0392d2637507167229928392f6eb313f87696`. A disposable checkout of `mori://shinzui/kafka-effectful` at `75b5676c58eee3f333d3438aac1fbef53672a6a6` (revision URI pending) used that extraction in all five declarations. The examples built and all 44 tests passed. Cabal verified the exact source path and version in the build plan. Haddock produced the documentation archive with unused import and link warnings.

Formatting, Cabal checks, binding inventory, bundle validation, Nix build and flake checks passed. Mori warned that the recorded schema hash differs from its embedded schema. Only `docs/testing/coverage-matrix.json` changed inside the repack after the evidence refresh. Its archive SHA-256 is `42bc5d03851546620e1f48e7c28797c84315643300bdf6746e7070db294ca0cd`.

### Friction

[FRIC-2](../friction-log/2-local-poll-comparisons-share-a-cohort-plan-hash.md) was accepted for local trials with independent source and executable verification. [FRIC-3](../friction-log/3-downstream-replay-selected-the-library-as-a-test-target.md) was resolved by selecting the downstream test component explicitly. [FRIC-4](../friction-log/4-buffer-mutation-control-exceeds-its-process-timeout.md) was resolved by giving the full unmodified public contract control five minutes. Its 326 cases took 187 seconds. The individual tests and compiled faults retain their existing timeouts.


## Context and Orientation

A drain reads records already stored on the broker as quickly as possible. [Plan 26](26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls.md) removed an 8 KiB text buffer from healthy polls. [IR-6](../improvement-requests/6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md) records the allocation limits that still apply. The December 28 controlled drain measured 179,595 versus 157,610 records/s, 8,675.2 versus 10,209.2 CPU ns/record and 4,818.06 versus 5,209.17 bytes/record, baseline first. Only allocation passed. Processor time includes the whole process, including native threads. The extra 1,534 ns per record is a starting observation, not a cost assigned to any function.

In `src/Kafka/Consumer.hs` both `pollMessage` and `pollMessageAttributed` enter `withRecordPoll` in `src/Kafka/Internal/Setup.hs`. Admission atomically counts an active poll unless shutdown has started. On exit, even after cancellation, the last poll can signal the waiting destroyer. Inside that scope `pollRecord` keeps the client alive, checks `pollFatalError` and looks for a copied record before reading a native queue. The plain API discards error origin. The attributed API retains any known topic, partition and offset.

In asynchronous mode a background thread handles callbacks and the application reads a separate queue. In synchronous mode the application also serves callbacks. Only the latter buffers copied results from `pollConsumerEvents'` for later delivery. Today `servePendingCallbacks` reads the queue reference, `nextPendingMessage` atomically updates the buffer even on the asynchronous path, then a miss reads the queue reference again. `waitForRecords` checks shutdown and splits a long timeout into waits of at most 50 ms. `fromMessagePtrAttributed` in `src/Kafka/Consumer/Convert.hs` owns each read through `withPolledMessage`, copies the result and releases it.

Apply these local architecture decisions throughout.

[ADR-1](../adr/consumer-queue-and-teardown-ownership.md) and [ADR-15](../adr/native-clients-own-persistent-haskell-callback-bridges.md) keep the client, queues and callbacks alive through cleanup. A refused poll returns `RdKafkaRespErrState` without a native call. `destroyConsumer` can overlap record polling. Callers must serialize `closeConsumer` with polls. An acquired result finishes before release. [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) requires cancellation protection from acquisition until cleanup is installed and exactly one owner per native message. Only a null pointer with timeout error can retry. A real timeout frame or interrupted read remains a result. [ADR-9](../adr/consumed-headers-preserve-wire-order.md) preserves repeated headers in order.

[ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) puts the fatal check first on admitted polls. `rdKafkaFatalErrorCode` in `src/Kafka/Internal/RdKafka.chs` passes a null buffer and zero size. `consumerFatalError` separately asks `rdKafkaFatalError` for the full cause and description. [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) requires ready callbacks before buffered delivery, in order among eligible records, respecting pause, seek and reassignment. [ADR-22](../adr/async-consumers-require-a-threaded-runtime.md) requires a threaded runtime for asynchronous mode and preserves synchronous batch rejection.

[ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) confines tests to private brokers. [ADR-10](../adr/release-coverage-requires-behavior-and-ownership-evidence.md) and [ADR-27](../adr/release-validation-has-explicit-primary-and-expanded-scopes.md) require evidence tied to the actual sources and distinguish primary validation from expanded platform coverage. [ADR-2](../adr/release-validation-before-publication.md) requires complete candidate checks before publication and remote verification afterwards.

All verification paths below are relative to `mori://shinzui/rdkafka-hs-kenshou` (file and report URIs pending). A cohort is one executable built with a specified client and dependency set. `mori://shinzui/rdkafka-hs-kenshou/okf/adrs/concepts/ADR-7` requires identical workload code, fixed runtime parallelism and record checks. `mori://shinzui/rdkafka-hs-kenshou/okf/adrs/concepts/ADR-8` reserves release verdicts for paired runs on a dedicated driver and broker, called a cell, under a policy fixed in advance.


## Plan of Work

### Milestone 1 — Account for the cost of receiving one record

Build three controls in an isolated verification checkout. Use `hw-baseline` for Hackage hw-kafka-client 5.3.0, `released` for Hackage rdkafka-hs 1.1.0.1 and `before27` for an archive of the current library before optimization. Exercise one ordinary drain per build before profiling. Check that the executable actually loaded the intended client and every stored record arrived. Keep the suite revision, compiler, optimization flags, runtime settings, loaded librdkafka, broker image, record shape, poll timeout and queue properties identical.

In the verification suite, `drainTopic` in `kenshou-rdkafka/src/Kenshou/Suite/Rdkafka/Benchmark/Consume.hs` fills the topic and warms the consumer before timing it. `pollInto Single` in `kenshou-rdkafka/src/Kenshou/Suite/Rdkafka/Benchmark/Kit.hs` calls `pollMessage` with a 100 ms timeout during the drain. Profile only the measured loop. Separate waiting stacks, native worker activity, Haskell runtime and garbage collection from work on the polling thread. Compare the baseline with the release first, then the release with the checkout. Preserve sample counts, durations, symbols and unresolved frames. Whole-process stack frequency alone cannot establish time saved per record.

Test one hypothesis at a time in scratch builds. Start with the duplicate queue lookup and synchronous buffer operation if profiles support them. Other candidates are the conversion of a healthy fatal code to a Haskell enumeration, deadline bookkeeping, and redundant work while copying a record. Use the single-change experiment below to distinguish operations that the compiler combined. Record the code difference and unprofiled paired CPU, throughput and allocation changes alongside each profile in `docs/testing/single-record-poll-cost.md` in this library. Accept attribution when the changed work can be located in the profiles or isolated by the differential experiment and removing it reproducibly reduces the measured cost. Report any unexplained remainder. If the change is lost in run-to-run variation, repeat with a longer matched drain or test the next hypothesis.


### Milestone 2 — Remove measured overhead and prove behavior

For the queue experiment, read `getRdMsgQueue` once after the fatal check inside `pollRecord`. With `Just queue` go straight to the existing bounded wait with `rdKafkaConsumeQueue queue`. With `Nothing` serve ready callbacks when copies exist, take the first eligible copy, then use `rdKafkaConsumerPoll` only on a miss. Move the mode decision out of `servePendingCallbacks` and share the native read and conversion logic. Trace `newConsumer` installing the asynchronous queue before starting the callback loop and `destroyConsumer` waiting in `drainRecordPolls` before `releaseMessageQueue`. Graceful `closeConsumer` can release that queue without draining polls. Callers must still serialize graceful close with polling. Check all writers of `kcfgPendingMessages` and confirm that only the `Nothing` branch in `pollConsumerEvents'` appends copies.

If the fatal conversion is material, separately compare the raw result to the native success constant inside the existing safe binding. Retain the exact null/zero call and map every nonzero code to generic fatal. In `mori://confluentinc/librdkafka`, project-relative `librdkafka/src/rdkafka.c` (source URI pending), `rd_kafka_fatal_error` takes a read lock and formats text on the raised path. A cheap healthy read alone cannot justify an unsafe foreign call. Keep blocking and callback-capable calls safe. If timing or copying dominates, specialize the first successful read while retaining the original deadline for retries and copying every borrowed field before destruction. Never sample fatal checks, skip admission, cache borrowed pointers or substitute batch polling.

Keep only changes supported by the experiments. Exercise plain and attributed reads in both modes against a private broker. Where a changed branch lacks a witness, add a case in `test-integration/Kafka/Integration/PublicConsumerContractTest.hs` using `test-integration/Kafka/MessageTestSupport.hs` and `test-integration/cbits/message_ownership.c`. Check the complete record, subsequent timeout and balanced native counts. Demonstrate that the relevant existing or new test rejects a compiled fault. Run the checks below, repeat the matched profiles on the final candidate, then compare uninstrumented builds again. Advance when the improvement persists against `before27`, all behavior checks hold and the allocation limits pass. Use the remaining gap to guide another iteration before proposing release.


### Milestone 3 — Verify the published client

Validate the exact versioned package, including the extracted source distribution and a scratch downstream build, before separately authorized publication. Preserve the tested commit and archive digest. Verify the remote tag and downloaded package, then advance the verification suite's `released` cohort to the published version. Repeat both allocation checks and run only the requested `drain-single` comparison under release policy. Preserve the full evidence even for an inconclusive result or regression. Close IR-7 only after all three metrics pass. Plan 25's outstanding release verification remains separate.


## Concrete Steps

### Prepare separate builds

From the library root, before changing library code, record the starting commit. Use Bash with Apple Container running. Use the same shell variables for the scratch builds. On a restart use the saved pre-change commit for `before` even if `HEAD` has moved. The pinned verification commit below contains the two historical package descriptors and the Plan 25 worker. Resolve the project name with Mori. The published controls should resolve to 5.3.0 and 1.1.0.1.

```bash
export library="$PWD" work="$(mktemp -d)" before="$(git rev-parse HEAD)"
printf '%s\n' "$before" > "$work/before.commit"
echo "$work $before"
git diff v1.1.0.1 "$before" --stat -- src
verification=mori://shinzui/rdkafka-hs-kenshou
git clone --local "$(mori path "${verification#mori://}")" "$work/suite"
cd "$work/suite"
git checkout --detach 6d997732e3e930ba565f3854ca415049286b87e8
nix develop
```

In that scratch verification shell, build both published controls. Define this function to build a distinct local cohort from a committed library revision. It imports the same harness and compiler as the release. The descriptor identifies the packages to inspect. `cohort show` records the actual local source resolved by Cabal. `cohort check` deliberately rejects local paths for publication, so use this function only for exploratory builds. Save the source revision and archive digest beside each local identity.

```bash
just build-cohort hw-baseline
just build-cohort released
build_poll_trial() (
  set -eu
  name=$1
  dist=dist-$name
  mkdir "$work/$name"
  revision=$(git -C "$library" rev-parse "$2^{commit}")
  echo "$revision" > "$work/$name.commit"
  git -C "$library" archive "$revision" > "$work/$name.tar"
  shasum -a 256 "$work/$name.tar" | tee "$work/$name.sha256"
  tar -xf "$work/$name.tar" -C "$work/$name"
  project=cohort/$name.project
  sed '/^constraints:/,$d' cohort/released.project > "$project"
  printf 'packages: %s/%s/rdkafka-hs.cabal\n' "$work" "$name" >> "$project"
  jq --arg n "$name" --arg p "$project" \
    '.name=$n | .projectFile=$p | .description="Local poll experiment"' \
    cohort/released.json > "cohort/$name.json"
  cabal build all --project-file="$project" --builddir="$dist"
  plan="$dist/cache/plan.json"
  bin=$(jq -er '.["install-plan"][] | select(.["component-name"]=="exe:rdkafka-kenshou") | .["bin-file"]' "$plan")
  mkdir -p "$dist/bin"
  ln -s "$bin" "$dist/bin/rdkafka-kenshou"
  shasum -a 256 "$bin" > "$dist/executable.sha256"
  "$bin" cohort show --json --descriptor "cohort/$name.json" --plan-json "$plan" > "$dist/cohort-identity.json"
  jq -e '.components[] | select(.id=="rdkafka-hs") | .packages[] |
    select(.source.type=="local") | {version,source}' "$dist/cohort-identity.json"
)
build_poll_trial before27 "$before"
drain=rdkafka/consumer/benchmark/drain-throughput
(
  for c in hw-baseline released before27; do
    just scenario "$c" "$drain" || exit 1
  done
)
```

Expect `outcome=passed  exit=0` and a unique `run=` directory for each. Verify the printed local source points at the intended extraction. On resumption recover `before` from `$work/before.commit` or the recorded pre-change commit in this plan. Record it here before making the first change. Compare `dist-NAME/cache/plan.json`, `dist-NAME/cohort-identity.json` and each `run-result.json`. Check GHC 9.12.4, loaded librdkafka 2.15.0, matched Redpanda image, four Haskell runtime capabilities (threads allowed to execute Haskell concurrently), four partitions, 1,024-byte values, zero headers, single asynchronous polling and `fetch.queue.backoff.ms=0`. Inspect the workload settings as well as the runtime fingerprint since the suite sets parallelism inside the benchmark. Do not run other workloads concurrently.

In the same scratch suite, collect uninstrumented controls before editing the library. Each pair runs both clients once. Successive pairs alternate which runs first. The first comparison measures the historical gap on this machine. The second measures everything that changed since publication. Retain both even if the local machine does not reproduce the cell gap.

```bash
compare_poll_trials() (
  unset HANDICAP POLICY
  BASELINE="$1" CANDIDATE="$2" just bench-pairs drain-throughput 5 \
    --set consumer.poll=single --set record.payload-bytes=1024 \
    --set bench.warm-up-records=100000 --set bench.records=5000000
)
compare_poll_trials hw-baseline released
compare_poll_trials released before27
```

### Profile and compare

Use a second disposable copy of the scratch suite for sampling so timed binaries stay untouched. From `$work/suite` clone its committed files with `git clone --local . "$work/profiles"` and change to `$work/profiles`. In the verification file `kenshou-rdkafka/src/Kenshou/Suite/Rdkafka/Benchmark/Consume.hs` import `System.IO (hPutStrLn, stderr)`. In `drainTopic` insert `hPutStrLn stderr "DRAIN_START"` immediately after `start <- enterSteady window` and `hPutStrLn stderr "DRAIN_END"` immediately after `taken <- takeUntil records measured warmed 0`. Use the same two markers for every profiled build. Rebuild both published cohorts here with `just build-cohort` and use `build_poll_trial profileBefore27 "$before"` for the local control.

Run this in the profiling copy on macOS. The suite runs the consumer in the scenario process. Capture its process ID directly and sample stacks every millisecond for two seconds inside the steady window. Keep the raw files. Check the marker order, sample output and scenario result before interpreting them.

```bash
profile_poll_trial() (
  set -eu
  c=$1
  out=$(mktemp -d "$work/sample-$c.XXXXXX")
  echo "$out"
  scripts/run-cohort.sh "$c" run "$drain" --out "$out" \
    --set bench.warm-up-records=100000 --set bench.records=5000000 \
    > "$out/stdout" 2> "$out/stderr" &
  worker=$!
  echo "$worker" > "$out/pid"
  until grep -q DRAIN_START "$out/stderr"; do
    kill -0 "$worker" || exit 1
    sleep 0.05
  done
  sampled=no
  if sample "$worker" 2 1 -file "$out/stacks.txt" && ! grep -q DRAIN_END "$out/stderr"; then
    sampled=yes
  fi
  wait "$worker"
  grep DRAIN_END "$out/stderr"
  test "$sampled" = yes
  jq -e '.outcome=="passed" and .failures==[]' "$out"/*/run-result.json
)
profile_poll_trial hw-baseline
profile_poll_trial released
profile_poll_trial profileBefore27
```

If the window ends too early, shorten the sample equally and repeat. If symbols are missing, rebuild both sides with identical debugging information and repeat. Never use instrumented results for the policy verdict. For each experiment, change one operation relative to `before27` and commit it. From `$work/suite` run the following with a fresh name for each experiment. Check that the source diff isolates the intended operation. Repeat for the combined candidate against the original checkout, then compare that candidate with the historical baseline too.

```bash
candidate=$(git -C "$library" rev-parse cf83dc3)
git -C "$library" diff "$before" "$candidate" -- src
trial=both27  # For isolated edits change both the revision and trial name.
build_poll_trial "$trial" "$candidate"
compare_poll_trials before27 "$trial"
(cd "$work/profiles" && build_poll_trial "profile-$trial" "$candidate" &&
  profile_poll_trial "profile-$trial")
# For the combined candidate
compare_poll_trials hw-baseline "$trial"
```

Save each printed `comparison.json` and its run directories, including nonzero verdicts. Require five complete pairs with passing scenarios and healthy measurements. In the CPU metric, `delta` is candidate minus baseline in ns/record. In throughput it is baseline minus candidate in records/s. A negative interval entirely below zero supports an improvement. If the CPU interval spans zero, repeat with longer matched windows or leave the effect unresolved. Check throughput and allocation for offsetting costs. The exploratory policy can pass an unchanged build. Its verdict alone cannot establish a saving.

For two local builds only, save the output of one series as `$work/pairs.log`. When comparison rejects the cohort axis after all ten runs pass, check that both identities have the same `planHash`. Check each arm's exact cohort JSON, its source directory and archive hash, and its `fingerprint.kenshou.executableSha256` against the actual executable. Require different source and executable hashes between arms. Replay those ten directories without modifying results or the policy. In Bash, set `trial` to the candidate and run the following from the scratch suite.

```bash
args=()
while read -r arm rest; do
  case "$arm" in
    baseline|candidate) args+=("--$arm" "${rest##*run=}") ;;
  esac
done < "$work/pairs.log"
out=$(awk '/^bench-pairs: rdkafka\// { print $NF }' "$work/pairs.log")
test "${#args[@]}" = 20 && test -d "$out" &&
  scripts/run-cohort.sh "$trial" compare --vary control \
    --policy policies/rdkafka-exploratory.json "${args[@]}" --out "$out/comparison.json"
```

Require `design=abba`, five pairs, and the ten original run IDs in their respective arms in time order. This replay cannot establish a release verdict. The published comparison still requires `--vary cohort`.

Attribute a saving on `before27` to the current checkout. To explain the historical gap, locate the same work in the release and baseline profiles. If those profiles cannot distinguish it, repeat the isolated edit on an extracted `v1.1.0.1` source tree and compare it with an unchanged extraction built the same way, or explicitly leave that part of the historical gap unexplained. Never infer the cost of one operation from the whole release-to-checkout difference.

### Verify correctness and allocation

In a separate terminal at the library root enter `nix develop`. The integration recipe starts private Redpanda at `127.0.0.1:39092`. Run the focused checks before and after editing, then the full checks on the retained change.

```bash
just test-it '--test-options=-p /fatal/'
just test-it '--test-options=-p /messages/'
just test-it '--test-options=-p /destroy/'
just test-it '--test-options=-p /callback-buffer/'
just test-mutations messages
just test-mutations buffer
cabal test rdkafka-hs-integration -f integration --builddir=dist-nonthreaded \
  --ghc-options='-single-threaded -with-rtsopts=-T' --test-show-details=direct \
  --test-options='-p /runtime-contract/'
just test-mutations runtime
just test
just test-it
just coverage
cabal build lib:rdkafka-hs
python3 scripts/check-coverage.py --allow-open
just bindings-check
just docs-check
```

Require actual selected tests, passing unchanged controls and failures of the intended assertions on deliberately broken builds. The `buffer` mutations exercise synchronous delivery, order, pause and invalidation in `test-integration/Kafka/Integration/ConsumerStateContractTest.hs`. Verify the four cases in `test-integration/Kafka/Integration/RuntimeContractTest.hs` in the regular threaded suite and the separate nonthreaded build, including synchronous record delivery and rejection of asynchronous construction without thread support. Adjust `scripts/test-mutations.hs` if a source edit moves a mutation target. Regenerate `docs/bindings.md` with `just bindings-inventory` if the binding inventory changes. Follow [the coverage guide](../testing/coverage.md) to inspect `dist-coverage/reports/misses.json` and refresh only proven entries in `docs/testing/coverage-matrix.json`. Investigate failures against the pre-change tree. Report stale or absent supplemental evidence separately, as Plan 25 did. Do not label a partial run complete compatibility coverage.

In `$work/suite` run the following for `both27`. Repeat in the release verification checkout with `trial=released` after publication. Set `base_idle`, `trial_idle` and `trial_drain` to the three printed `run=` paths in that order.

```bash
trial=both27  # Set this to released for the post-publication check
just scenario hw-baseline rdkafka/client/benchmark/poll-idle-cost
just scenario "$trial" rdkafka/client/benchmark/poll-idle-cost
just scenario "$trial" rdkafka/consumer/benchmark/drain-throughput
```

```bash
jq -es --slurpfile b dist-hw-baseline/cohort-identity.json \
  --slurpfile c "dist-$trial/cohort-identity.json" '
  def bytes: .summaries.measurements.measurements.metrics["rts.alloc-bytes-per-unit"].value;
  def clientMatches:
    .summaries.verdicts[].client as $client |
    any(.cohort.components[].packages[]; .name==$client.package and .version==$client.version);
  def idle: .summaries.verdicts["poll-idle-cost"] |
    .pollWaitMillis==10 and .polls>=800 and .recordsSeen==0 and .pollErrors==0 and
    .groupMembers==1 and .callbackPollMode=="async" and .poll=="single" and
    .labels==[] and .handicapNanos==0;
  def drain: .summaries.verdicts["drain-throughput"] |
    .poll=="single" and .callbackPollMode=="async" and .fetchQueueBackoffMillis==0 and
    .shape=={payloadBytes:1024,headers:0,partitions:4} and .labels==[] and
    .handicapNanos==0 and .sabotaged==false and .warmUpRecords==20000 and
    .steadyRecords==1000000 and .storedByBrokers==1020000 and
    .taken.records==1020000 and .taken.strangers==0 and .taken.pollErrors==0;
  select(length==3 and .[0].cohort==$b[0] and .[1].cohort==$c[0] and .[2].cohort==$c[0]) |
  select(all(.[]; clientMatches and .outcome=="passed" and .failures==[] and
    .fingerprint.nativeLibraries.librdkafka=="2.15.0" and
    .summaries.measurements.measurements.grade=="benchmark" and
    .summaries.measurements.measurements.health==[] and (bytes|type=="number" and .>0))) |
  select((.[0]|idle) and (.[1]|idle) and (.[2]|drain)) |
  {idleDelta:((.[1]|bytes)-(.[0]|bytes)),drainBytes:(.[2]|bytes)} |
  ., (.idleDelta >= -1024 and .idleDelta <= 1024 and .drainBytes < 7168)
' "$base_idle/run-result.json" "$trial_idle/run-result.json" "$trial_drain/run-result.json"
```

Expect two measurements and `true` with exit zero. Missing output fails. Compare unrounded values. The default local drain excludes 20,000 warm-up records from its million measured records.


### Validate the package and run the release comparison

When release preparation is authorized, follow [the release procedure](../../agents/skills/release/SKILL.md) for version selection and publication. At the clean versioned candidate repeat the library and candidate checks. In the library development shell, with the private broker running, verify the packaged sources and downstream consumer. Use `mori://shinzui/kafka-effectful` (project-relative `kafka-effectful.cabal` and `cabal.project`, file URIs pending). In the disposable copy replace every old client dependency with the exact tested version. Writing a fresh project file there removes the old fork pin.

```bash
just check
cabal check
release_commit=$(git rev-parse HEAD)
version=$(awk '/^version:/ {print $2}' rdkafka-hs.cabal)
proof=$(mktemp -d)
cabal sdist --output-directory="$proof"
archive="$proof/rdkafka-hs-$version.tar.gz"
shasum -a 256 "$archive"
tar -xzf "$archive" -C "$proof"
pkg="$proof/rdkafka-hs-$version"
(
  set -e
  cd "$pkg"
  printf 'packages: .\n' > cabal.project
  cabal build all -fexamples -fintegration
  cabal test all -fintegration --test-show-details=direct
)
downstream=mori://shinzui/kafka-effectful
git clone --local "$(mori path "${downstream#mori://}")" "$proof/downstream"
(
  set -e
  cd "$proof/downstream"
  git rev-parse HEAD
  sed -i.bak "s/hw-kafka-client >=5.3 && <6/rdkafka-hs ==$version/g" kafka-effectful.cabal
  git diff -- kafka-effectful.cabal
  printf 'packages: . %s\n' "$pkg" > cabal.project
  cabal build all -fexamples
  test "$(grep -c "rdkafka-hs ==$version" kafka-effectful.cabal)" = 5
  cabal test test:kafka-effectful-test --test-show-details=direct
  jq -e --arg dir "$pkg" --arg ver "$version" '
    [.["install-plan"][] | select(.["pkg-name"]=="rdkafka-hs" and .["component-name"]=="lib")] |
    length==1 and .[0]."pkg-version"==$ver and .[0]."pkg-src".path==$dir
  ' dist-newstyle/cache/plan.json
)
```

Confirm the five downstream declarations changed, the build plan resolves the extracted library and all tests pass. Save the commit, version and archive before publication. Compare any regenerated archive byte for byte with this one before uploading. Stop on a mismatch and validate the exact archive to be published. After authorized publication, verify in the same library shell. Both comparisons must exit zero.

```bash
git fetch origin "refs/tags/v$version" &&
  test "$(git rev-parse 'FETCH_HEAD^{commit}')" = "$release_commit"
curl -fsSL "https://hackage.haskell.org/package/rdkafka-hs-$version/rdkafka-hs-$version.tar.gz" \
  -o "$proof/published.tar.gz" && cmp "$archive" "$proof/published.tar.gz"
```

Now use the clean verification project at `mori://shinzui/rdkafka-hs-kenshou` in its own `nix develop` shell. Update `cohort/released.project` and `cohort/released.json` together to the verified Hackage version, matching index dates containing the package and an updated verification date. Keep the baseline at 5.3.0. Leave the profiling markers and scratch descriptors behind. Refresh the lock and commit the suite changes after validating them. Keep the workload and policy fixed. If the selected version falls outside the suite's `rdkafka-hs >=1.1 && <1.2` range in `kenshou-rdkafka/kenshou-rdkafka.cabal`, verify compatibility and update that bound before building.

```bash
just payload-lock released
(
  for c in hw-baseline released; do
    just build-cohort "$c" && just payload-check "$c" || exit 1
  done
  just cell-bench plan drain-single
)
```

Repeat the local allocation commands with `trial=released`. Check the client package hash against the published tarball. A payload is the Linux executable with its dependencies and identity. With authorization for uploads and paid cell time, use an x86_64 Linux builder, preferring local Apple Container when suitable, and the cell bucket credentials. Publish both payloads from the same clean verification commit if the current pair is stale. Verify both before leasing the cell.

```bash
(
  set -eu
  for c in hw-baseline released; do
    just payload-publish "$c"
  done
  for c in hw-baseline released; do
    jq -e --arg rev "$(git rev-parse HEAD)" --slurpfile localBuild "dist-$c/cohort-identity.json" '
      .cohortIdentity as $cell | $localBuild[0] as $build |
      .harness.dirty==false and .harness.revision==$rev and
      .cohortCheck.status=="consistent" and .cell.system=="x86_64-linux" and
      (.cell.bundle.sha256 | test("^[0-9a-f]{64}$")) and
      $cell.resolver=="nix" and $cell.cohort==$build.cohort and
      $cell.descriptorSha256==$build.descriptorSha256 and
      ($cell.components|map(select(.id=="hw-kafka-client" or .id=="rdkafka-hs"))) ==
      ($build.components|map(select(.id=="hw-kafka-client" or .id=="rdkafka-hs")))
    ' "payloads/$c.json" || exit 1
  done
  just cell status --cell alpha
)
```

Require two `true` results and an available cell with the calibrated machines and images. Save both verified payload JSON files with the series before any later publication overwrites them. The calibrated machine profile is `gcp/us-west1-a/shape-f8ed9373b60a5a28/images-814ebddf3b5ddeb9/pg18`. A change requires recalibration before a release verdict. The local Cabal and Linux Nix build plan hashes can differ. Save both. Run the series once with the policy specified explicitly because the default is exploratory.

```bash
CELL=alpha POLICY=policies/rdkafka-release.json just cell-bench pair drain-single hw-baseline released 10
```

Set `comparison` to the new series' `cell-pairs/drain-single.hw-baseline-vs-released.STAMP/comparison.json` using its actual timestamp. Verify the policy and all three verdicts. As a negative control, setting `comparison` to `docs/reports/2026-12-28-benchmarks/comparison/drain-single.json` should print two regressions and fail the final check.

```bash
jq '.metrics | map_values({status,ratio,delta})' "$comparison"
jq -e --slurpfile policy policies/rdkafka-release.json '
  .policy==$policy[0] and .design=="abba" and .pairCount==10 and
  .variedFactors==["cohort"] and .harnessDirty==false and
  (.baselineRuns|length)==10 and (.candidateRuns|length)==10 and
  ((.baselineRuns+.candidateRuns)|unique|length)==20 and
  .verdict=="pass" and .exitCode==0 and
  ([.metrics["op.consume.units-throughput"], .metrics["proc.cpu-ns-per-unit"],
    .metrics["rts.alloc-bytes-per-unit"]] |
    all(.[]; .status=="pass" and (.pairs|length)==10 and
      ([.ratio.low,.ratio.estimate,.ratio.high]|all(.[]; type=="number"))))
' "$comparison"
```

Verify the fetched trials with Python 3.9 or newer even when the policy reports a regression. Use the local series directory with its `cell-run.json` files and the two payload descriptors saved for that series. Replace `payloads` in the command with their directory if needed. Each cell receipt records the digest of a manifest, a list of file sizes and hashes that seals the results. Check the files against it, order the trials by start time, and recompute the comparison with the same verification executable. The sum of squared record numbers wraps at 64 bits in `Kit.hs`.

```bash
python3 - "$comparison" payloads <<'PY'
import hashlib, json, subprocess, sys, tempfile
from pathlib import Path

if not __debug__:
    raise SystemExit("Run with Python assertions enabled")
def read(path):
    return json.loads(path.read_bytes())
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

report, payloads = map(Path, sys.argv[1:])
x = read(report)
runs = list(report.parent.glob("*/tree/output/*/run-result.json"))
assert len(runs) == 20
args = ["scripts/run-cohort.sh", "released", "compare", "--vary", "cohort",
        "--policy", "policies/rdkafka-release.json"]
knobs = None
for i, path in enumerate(sorted(runs, key=lambda p: read(p)["timings"]["startedAt"])):
    result = read(path)
    root = path.parent
    run = result["runId"]
    cell = read(root.parents[2] / "cell-run.json")
    entry, = cell["runs"]
    assert cell["verifiedAt"] and cell["cellOutcome"] == "completed"
    assert entry["effectiveOutcome"] == "passed" and entry["runId"] == root.name == run
    assert entry["manifestSha256"] == digest(root / "manifest.json")
    manifest = read(root / "manifest.json")
    assert manifest["runId"] == run
    assert {"run-spec.json", "run-result.json"} <= {f["path"] for f in manifest["files"]}
    for f in manifest["files"]:
        file = root / f["path"]
        assert file.resolve().is_relative_to(root.resolve())
        assert file.stat().st_size == f["bytes"] and "sha256:" + digest(file) == f["sha256"], file
    spec = read(root / "run-spec.json")
    assert spec["runId"] == run and spec["scenario"] == result["scenario"] == "rdkafka/consumer/benchmark/drain-throughput"
    knobs = spec["knobs"] if knobs is None else knobs
    assert spec["knobs"] == knobs and knobs["runtime.capabilities"] == 4
    arm, name, package = (("baseline", "hw-baseline", "hw-kafka-client") if i % 4 in (0, 3)
                          else ("candidate", "released", "rdkafka-hs"))
    assert run == x[arm + "Runs"][i // 2] and result["comparison"]["arm"] == arm
    payload = read(payloads / (name + ".json"))
    cohort = result["cohort"]
    assert cohort == payload["cohortIdentity"] and cohort["cohort"] == name
    assert cohort["compiler"] == "ghc-9.12.4" and payload["cell"]["system"] == "x86_64-linux"
    fp = result["fingerprint"]
    actual = fp["cell"]["payload"]
    assert fp["cell"]["cellRun"] == cell["cellRun"] and fp["cell"]["cell"] == "alpha"
    assert fp["machineProfile"] == "gcp/us-west1-a/shape-f8ed9373b60a5a28/images-814ebddf3b5ddeb9/pg18"
    assert fp["cell"]["capabilities"]["broker"] == "redpanda v26.2.1"
    assert fp["nativeLibraries"]["librdkafka"] == "2.15.0" and fp["runtime"]["threaded"]
    assert actual["bundleSha256"] == payload["cell"]["bundle"]["sha256"], (run, "payload mismatch")
    assert actual["harness"] == payload["harness"] == {"dirty": False, "revision": x["harnessRevision"]}
    assert fp["kenshou"]["revision"] == x["harnessRevision"] and not fp["kenshou"]["dirty"]
    assert result["outcome"] == "passed" and result["failures"] == []
    m = result["summaries"]["measurements"]["measurements"]
    assert m["grade"] == "benchmark" and m["health"] == []
    d = result["summaries"]["verdicts"]["drain-throughput"]
    pin, = [p for c in cohort["components"] for p in c["packages"] if p["name"] == package]
    assert d["client"] == {"package": package, "version": pin["version"]}
    assert d["poll"] == "single" and d["callbackPollMode"] == "async" and d["fetchQueueBackoffMillis"] == 0
    assert d["shape"] == {"payloadBytes": 1024, "headers": 0, "partitions": 4}
    assert d["labels"] == [] and d["handicapNanos"] == 0 and d["sabotaged"] is False
    assert d["warmUpRecords"] == 100000 and d["steadyRecords"] == 5000000
    n = 5100000
    assert d["storedByBrokers"] == n
    assert d["taken"] == {"records": n, "strangers": 0, "pollErrors": 0,
                          "sum": n*(n-1)//2, "sumOfSquares": n*(n-1)*(2*n-1)//6 % 2**64}
    args.extend(["--" + arm, str(root)])

with tempfile.TemporaryDirectory() as tmp:
    replay = Path(tmp) / "comparison.json"
    status = subprocess.run(args + ["--out", str(replay)], stdout=subprocess.DEVNULL)
    assert status.returncode == x["exitCode"]
    y = read(replay)
    for key in ("policy", "baselineRuns", "candidateRuns", "design", "metrics", "verdict", "exitCode"):
        assert x[key] == y[key], key
print("Verified 20 trials and reproduced the comparison")
PY
```

Expect `Verified 20 trials and reproduced the comparison` and exit zero. This confirms the evidence even for a failed comparison. For release acceptance also require the policy check above to return `true`. As a control, change only `.cell.bundle.sha256` in a disposable copy of the released payload descriptor. The evidence check must fail even though the package versions still match.


## Validation and Acceptance

**AC-1.** Retain matched profiles, the isolated change, its effect on time and allocation per record in uninstrumented trials and an explanation of which part of the difference it supports. Distinguish the original release gap, subsequent changes and the saving against `before27`. Show the CPU improvement against `before27` for the retained candidate with the paired interval described above. Include the source and executable identities, workload, timestamp, commands and artifact locations. Explain what remains uncertain.

**AC-2.** In `test-integration/Kafka/Integration/FatalErrorTest.hs` require both real static-member fencing and injected failures in both modes. Healthy polls ask for code only. Repeated fatal polls return `KafkaResponseError RdKafkaRespErrFatal` ahead of buffered data and batch validation, without attributed origin or as a singleton batch. The explicit query still returns the original cause and text. Require the synchronous subscription to deliver the first record at offset zero in both threaded and nonthreaded runtimes. Verify callback order, pause, seek and reassignment with the buffer tests. Require the message tests to balance native acquisitions and releases even on cancellation and decode failure, including their retained-message control. Require `test-integration/Kafka/Integration/DestroyTest.hs` to preserve refused calls without native access, prompt idle shutdown, normal timeout behavior and cleanup before release. The absolute idle allocation difference must be at most 1,024 bytes per poll and the single-record drain strictly below 7,168 bytes per 1,024-byte value.

**AC-3.** Require `verdict=pass design=abba pairs=10 varies=cohort` and three explicit passes. ABBA alternates which client runs first in successive pairs. Match all twenty run IDs in chronological pair order to verified, sealed trial results and the intended payload digests. Reproduce the metrics, intervals and verdicts from those runs. Check the same compiler and native library, runtime settings, broker, shape and queue settings as above, benchmark grade, clean measurement health, no deliberate delay or dropped record, 100,000 warm-up and 5,000,000 measured records per trial. Require 5,100,000 stored and received with matching record checks, no strangers and no poll errors.

The adverse ratio divides baseline by candidate for `op.consume.units-throughput` and candidate by baseline for `proc.cpu-ns-per-unit` and `rts.alloc-bytes-per-unit`. The limits are 5%, 10% and 10% respectively, with absolute floors of 2 records/s, 310 ns/record and 0 bytes/record. An excessively wide interval is inconclusive. Otherwise the upper end of the 95% interval must meet either the relative limit on the adverse ratio or the absolute floor on the adverse difference. A point estimate alone cannot pass. Retain the policy, comparison, twenty trial identities, sealed evidence locations, build identities, measurements, intervals and verdicts in the verification project's `docs/reports/` following its existing reports. Link the exact report and digest from IR-7 using the canonical Mori project URI and relative path if the report URI is still pending.


## Idempotence and Recovery

Use a new scratch directory or trial name after a failed build. Keep raw results, including rejected experiments. Revert only experimental edits you own. Rebuild changed sources and repeat affected checks. A failed trial invalidates its pair. Preserve the failure, investigate it and collect a complete valid series. Exit 1 means regression, 3 inconclusive and 4 infrastructure failure from the cell comparison. For an inconclusive result, agree on additional evidence before spending more cell time. Keep the policy fixed and retain earlier results. If the package, authorization or controlled environment is unavailable, record the remaining proof and leave IR-7 open. Never move a published tag or replace an archive.


## Interfaces and Dependencies

Keep all public signatures in `src/Kafka/Consumer.hs` unchanged. Both single polls take a `KafkaConsumer` and millisecond `Timeout` and return either an error or a `ConsumerRecord` with optional byte-string key and value. The attributed variant uses `ConsumerMessageError`. Batch polls return a list of individual results. No new public mode, native dependency or dependency bound is required. Use the existing compiler, Cabal, generated C bindings, test observers and verification suite. Keep test instrumentation outside released code.


## Revision history

2026-12-28 — Record the measured choice of decoder and field reads, preserve the original checkout for replays and verify the downstream test target and package identity explicitly.

2026-12-28 — The original check accepted a changed payload digest. The revised procedure verifies sealed trials and replays the comparison. It also separates historical and checkout costs and clarifies graceful close and runtime coverage.
