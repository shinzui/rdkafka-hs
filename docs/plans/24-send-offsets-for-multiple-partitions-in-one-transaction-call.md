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
  reviews:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T23:31:39Z
      verdict: "changes-requested"
      note: "Plan 21 landed. Require read-membership checks on list sends, count native calls in the first broker proof and distinguish a mixed commit from a staging attempt."
  revisions:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T23:31:39Z
      mode: "update"
      note: "Share the existing fenced sender, specify atomicity and ownership checks, and separate candidate worker evidence from published release verification."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-29T01:22:48Z
      mode: "implement"
      note: "Implement the fenced list sender and verify native ownership, broker effects and candidate worker behavior."
---

# Send offsets for multiple partitions in one transaction call

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

[IR-4](../improvement-requests/4-send-the-offsets-of-several-partitions-to-a-transaction-in-one-call.md) describes a worker that reads two partitions, transforms the records and wants the output and both input positions committed together. Redpanda refused the second offset send in one transaction. Give the worker a single public call for all its positions. A committed reader should see the output and the group should advance on both partitions. Aborting should do neither.

## Progress

- [x] 2026-12-29 UTC — All 72 focused tests passed on private Redpanda. Both callback modes sent positions 2 and 1 once. Abort left both unset, commit advanced both, and readers counted three committed and six total labels through EOF.
- [x] 2026-12-29 UTC — All 90 focused cases, 13 mutation controls and the normal and instrumented suites passed. Verified the single-record link, example and recovery guidance in generated Haddock. The broader inventory failures are recorded below.
- [x] 2026-12-29 UTC — The local candidate worker committed three mixed batches with one offset call each on private Redpanda. Both readers counted all 2,000 inputs exactly once with zero lag. The GitHub pin repeated that result with the versioned candidate.
- [x] 2026-12-29 UTC — The remote tag matched the broker-tested commit. The Hackage build repeated all three mixed commits with one call each and zero lag. IR-4 is complete.

## Surprises & Discoveries

On 2026-12-28, [ExecPlan 21](21-fence-transactional-offset-sends-across-consumer-rebalances.md) landed in `5a423ad`. The binding now takes explicit group metadata. Looking up the latest membership for every send would reopen [BUG-1](../bug-reports/1-a-rebalance-during-an-open-transaction-commits-a-batch-twice.md), where two workers committed the same input after partitions changed hands.

On 2026-12-29 UTC, the comparison client reported the second send as `RdKafkaRespErrFail` with abort required. Its native log and Redpanda's group log confirmed the same unknown broker error and rejection described in IR-4. The baseline now checks the two-call event, broker rejection and client-specific error.

The separate background-rebalance scenario in `mori://shinzui/rdkafka-hs-kenshou`, run `runs/rebalance-during-transaction.FyjO8Q/01a2bf6b-39ff-7092-977d-3291fa50f22d` (run URI pending), timed out after 120 seconds with BUG-1 marked `not-reproduced`. The worker logged 226 recovery attempts after the stale membership rejection. Rewinding the same reader cannot reauthorize plain sends under Plan 21. The existing background check expects a duplicate, so a full transaction-check pass remains a separate issue.

## Decision Log

On 2026-12-27, choose explicit next positions, matching `commitPartitionsOffsets`. This lets callers specify their processed boundary even when they have fetched further ahead. Only the record helpers add one.

On 2026-12-28, treat a list of positions as `Plain`. It carries no evidence of which consumer assignment delivered the records. Share the existing authorization and recovery rules with the plain record helper. Keep the assignment-bearing record API unchanged.

On 2026-12-29 UTC, the maintainer authorized publication and approved the version and changelog. Choose 1.2.0.0 because async callers using plain offsets must recreate the consumer after a membership change following delivery. Keep the evidence update separate from the tagged archive.

## Outcomes & Retrospective

Release `v1.2.0.0` resolves to `451060c91b57890566f196697fdf26e1cbbd651d`. The published Hackage archive matched the tested SHA-256 `17247ae6f5dd6e2bea04a4c1a676a35c7f488da1324514a3b1025519c827bbb3`. The source checkout and extracted package each passed 78 unit and 859 broker tests. The scratch downstream build passed all 44 tests with the extracted 1.2.0.0 library. We verified the rendered transaction reference on Hackage.

The release passed the 90 focused cases, unchanged control, all 13 mutation checks, 43 tooling tests, 937 instrumented tests and four nonthreaded tests. Its measured fingerprint is `606ef15841f30a746cd78938e307b964fafdabf7287cebc28f9e4b1cbef2699b`. Updating only the 12 transaction contracts to this evidence left exactly the same inventory diagnostics and transaction misses as the development run below. The release logs and measured artifacts are under `dist-compatibility/plan24-release/`.

The Git and Hackage runs in [IR-4](../improvement-requests/4-send-the-offsets-of-several-partitions-to-a-transaction-in-one-call.md) passed with the cohort pins recorded at `f6a8ae979a40f399348f0ac7312e870435b634e8` in `mori://shinzui/rdkafka-hs-kenshou` (revision URI pending). Both Cabal identities and Nix payloads matched their descriptors. The Hackage tarball was available before Cabal saw 1.2.0.0. After updating the index, we verified the resolved source and archive digest before accepting the released run.

### Development candidate

The focused suite passed all 90 cases, including a simulated success after handoff and cancellation at all four decoder boundaries. The clean checkout and the extracted package each passed 78 unit and 859 integration tests on private Redpanda 26.2.1 with GHC 9.12.4 and librdkafka 2.15.0. The generated Haddock linked the helpers and showed the next-offset example and recovery rules. All 43 coverage tooling checks passed.

Instrumented execution passed the same 937 primary tests plus four nonthreaded cases. The measured fingerprint is `7052529ac0911daecdac3a1b8a0aba80623df2e29153663da0358ae54ece9d5b`. The only uncovered outcome on a changed line was the impossible false branch of `otherwise` at line 126 in `src/Kafka/Transaction.hs`. The unchanged missing-metadata fallback at line 162 was also unforced in this run. A separate mode 400 probe on a disposable extraction verified abort required, one released list and zero sends. The patch and log are `manual-missing.patch` and `missing-live` in the proof directory below. This probe adds no coverage ticks to the measured run.

The inventory command `python3 scripts/check-coverage.py --allow-open` exited 1 before and after the work. The original four unassigned Plan 21 exports and the new export are now covered. Only transaction rows were refreshed. The final check reported 172 stale evidence rows outside transactions (previously 181 total), 41 missing supplemental test references (21 broker and 20 authentication, unchanged), and 868 stale classification diagnostics in Kafka.Consumer and Kafka.Internal.RdKafka (previously 933). Both modules are unchanged here. Retain expanded qualification as a separate obligation. Documentation and friction validation passed. Mori warned about an older schema hash.

Candidate `5643803a2aed90688a08e5e2076ac20aa46f8851` is an unpublished build with Cabal version 1.1.0.1. Its archive SHA-256 is `f2ee3f44fa45c2050e45d662bbbcdedee2c2c31f0c700f6c9e61f487db050653`. The unchanged transaction control passed and all 13 compiled transaction mutations failed their intended assertions. A scratch build of `mori://shinzui/kafka-effectful` at `75b5676c58eee3f333d3438aac1fbef53672a6a6` (revision URI pending) resolved the extraction in all five declarations, built the examples and passed 44 tests.

[IR-4](../improvement-requests/4-send-the-offsets-of-several-partitions-to-a-transaction-in-one-call.md) records the candidate run. Worker revision `c71f1769d01d3f653d5754a4be3e6efda20655b0` in `mori://shinzui/rdkafka-hs-kenshou` (revision URI pending) keeps the flag off for older clients. Only the disposable head cohort pointed to the candidate. The enabled worker, comparison and flag-off released builds each passed 230 examples. The coverage matrix and guide ship in the source distribution, so we rebuilt and retested the versioned archive after those changes.

[FRIC-5](../friction-log/5-cohort-validation-rejects-local-git-source-urls.md) was accepted. The cohort schema requires HTTPS. Use the same explicitly local alias `https://plan24.invalid/rdkafka-hs.git` in both disposable head descriptors and a process-scoped Git `insteadOf` rule to the local checkout. Verify the Git checkout revision, Cabal plan, cohort identity and archive digest independently.

The local proof files are under `dist-compatibility/plan24-local/`. To replay the worker with an unpublished candidate in a disposable checkout, set `candidate_checkout` to a clean Git checkout of the tested revision. Use the saved `head.project` and `head.json` as the two cohort descriptors and export the following variables before running the worker commands. The mapping applies only to that shell.

```bash
export GIT_CONFIG_COUNT=1
export GIT_CONFIG_KEY_0="url.file://$candidate_checkout.insteadOf"
export GIT_CONFIG_VALUE_0=https://plan24.invalid/rdkafka-hs.git
```

## Context and Orientation

An offset identifies a record within a topic partition. A consumer group stores the next offset to read for each partition. Sending offsets stages them in an open producer transaction. Only a successful `commitTransaction` publishes the output and advances the group. Redpanda refused a second send in the transaction reported in IR-4. Count calls at the Haskell to C boundary, independently of any broker requests the native library makes internally.

In `src/Kafka/Transaction.hs`, both `commitOffsetMessageTransaction` and `commitTransactionRecordOffset` delegate to `sendOffset`. `commitTransactionRecordOffset` accepts an opaque `TransactionRecord` tied to the assignment that delivered it. [ADR-28](../adr/transactional-offsets-use-the-read-membership.md) requires an asynchronous subscriber, whose assignments can change in the background, to use the membership saved at read time. A synchronous consumer handles callbacks during polling. Synchronous and exclusively manually assigned readers use live group metadata.

[ADR-16](../adr/transaction-errors-are-decoded-within-native-ownership.md) requires complete error decoding before release and cleanup on cancellation. [ADR-26](../adr/consumer-inputs-preserve-native-topic-and-partition-identity.md) requires checking the entire input for names or partitions that C cannot represent. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) confines tests to private brokers. [ADR-10](../adr/release-coverage-requires-behavior-and-ownership-evidence.md) and [ADR-27](../adr/release-validation-has-explicit-primary-and-expanded-scopes.md) require evidence tied to the tested sources and separate broader qualification. [ADR-2](../adr/release-validation-before-publication.md) requires candidate validation before publication and remote proof before closure.

## Plan of Work

### Milestone 1 — Stage two positions in one call and verify commit and abort

Export `commitPartitionsOffsetsTransaction` from `src/Kafka/Transaction.hs` with the signature below. Follow `commitPartitionsOffsets` in `src/Kafka/Consumer.hs`. Pass all `(tpTopicName p, tpPartition p)` pairs to `validateTopicPartitions` from `src/Kafka/Internal/Shared.hs` before authorization or native allocation. On the first failure return `Just (TxError failure False False False)`. Keep this guard on the new entry point so neither record helper changes behavior.

Generalize `sendOffset` to take an `Origin` and a list of `TopicPartition` values. Each record helper passes a singleton using `topicPartitionFromMessageForCommit` in `src/Kafka/Consumer/Convert.hs` and keeps its existing `Plain` or `Wrapped evidence` origin. Pass the caller's list unchanged with `Plain`. Run `authorize` from `src/Kafka/Internal/Membership.hs` once for the entire list. Preserve `Reject` before list allocation, `Live` with `rdKafkaConsumerGroupMetadata`, and `Saved` with `restoreGroupMetadata`. After native success on the saved path, recheck `current`. Missing or stale membership requires abort, even after a successful native send. Return native failures intact.

Keep the nested `bracket` scopes, which release acquired resources on return or exception. Acquire one list with `toNativeTopicPartitionList` and register `finalizeForeignPtr` for cleanup. Inside that scope acquire and release metadata with `withGroupMetadata`. Call `rdKafkaSendOffsetsToTransaction'` in `src/Kafka/Internal/RdKafka.chs` once with that list, the selected metadata and the supplied timeout. Decode with `toTxError` before `rdKafkaErrorDestroy`.

Extend the observer in `test-integration/cbits/transaction_ownership.c` and its reader in `test-integration/Kafka/TransactionTestSupport.hs`. Reuse `sendCount` (counter 13). Under the observer lock capture the actual list length and copy both topics, partition IDs and 64-bit offsets while valid. Free copies on reset and teardown. Preserve the singleton offset at counter 12 and the membership snapshots. In the stable broker cases use a fresh `withTxFault 0` around each real send and inspect the snapshot inside that scope.

Add cases beside `atomicOffsets` in `test-integration/Kafka/Integration/TransactionErrorTest.hs`. Use `withTopic` and `produceTo` from `test-integration/Kafka/TestEnv.hs`, a two-partition input, a single-partition output, unique group and transaction IDs, `withTxProducer`, `noAutoCommit`, `noAutoOffsetStore` and `Earliest`. Start with synchronous callbacks, then repeat with asynchronous callbacks. Use bounded `pollMessage` calls in both modes. Require exactly the three input identities and values at offsets 0 and 1 on partition 0 and offset 0 on partition 1, allowing interleaving. Fail unexpected errors.

Query `committed` for both keys and require `PartitionOffsetInvalid` on each. Initialize the producer, begin a transaction and write one distinct output per input. Stage positions 2 and 1 once. Require `Nothing`, one native send, length two and exactly the two expected triples. Abort and verify both initial positions remain. Repeat with distinct labels in a new transaction, check the same native observations, commit and require positions 2 and 1 keyed by topic and partition. With writers idle, follow `checkOutput` in `test-integration/Kafka/Integration/TransactionFenceTest.hs` through the output partition's end marker under a deadline. Require each committed label once and no others under `read_committed`. Under `read_uncommitted` require all six labels to prove both sets were written. Reading only the first three values could miss extra output.

### Milestone 2 — Verify rejection, cleanup and compatibility

In the transaction error tests, append a NUL-containing topic or an out-of-range partition to a valid entry. On a manual reader require the validator's `KafkaBadSpecification`, all three flags false, `checkLists 0` inside `withLists 0`, zero sends and no live metadata lookup or reconstruction. Keep representable inputs subject to the native rules described below.

Use `withClients` for the manual reader and a nontransactional producer. Check the real not-configured error, NULL success (mode 201), all eight flag combinations (100–107), decoder exception (200) and cancellation at the observed decoder boundaries (20–23). For each attempted send verify one call with both exact entries, one list and one live metadata owner released, and `balanced` with one error or zero for NULL. Use `cancelDuringDecode` to prove cancellation occurred. On a stable async send, verify the sampled read membership and one restored metadata owner released. Isolate send counters from assignment capture and offset queries.

In `test-integration/Kafka/Integration/TransactionFenceTest.hs`, reuse `handoff` and `rejected` for a list containing one retained and one transferred partition after a second consumer joins. Expect the existing abort-required local error with no list or send. Follow `race` with `withLists 9` to pause after authorization at the list allocation barrier in `test-integration/cbits/partition_lists.c`. Wait for `awaitJoin`, then release the sender under simulated native success (201). Require one send under the original membership followed by the local abort-required error. Abort and check unchanged group positions. Always release the barrier and join the sender. Keep the existing plain and wrapped cases intact.

Preserve the source anchors for the transaction mutations in `scripts/test-mutations.hs`, adjusting them if the sender or its surrounding comments move. The unchanged control must pass and each deliberate fault must compile and fail its intended assertion. In the Haddock for `commitOffsetMessageTransaction`, state that it sends one partition’s next offset and link to `commitPartitionsOffsetsTransaction` for several partitions. Document the two-position example, the one-send restriction on the tested Redpanda and the recovery rules below. Check the generated reference.

### Milestone 3 — Prove a mixed transaction on the candidate worker

Use `mori://shinzui/rdkafka-hs-kenshou` for all verification checkout paths below (file-level URIs pending). A cohort is a build with fixed dependency sources. The worker package is `mori://shinzui/rdkafka-hs-kenshou/packages/kenshou-rdkafka`. Before this change the worker in `kenshou-rdkafka/src/Kenshou/Suite/Rdkafka/Roles.hs` called the record helper for each member of `last'`. Its `staged-*` event precedes error handling, so even an aborted attempt can produce that event.

Keep the shared exports in `kenshou-rdkafka/src/Kenshou/Rdkafka/Client.hs` unchanged. Register a private `Kenshou.Rdkafka.Client.Offsets` module in the library of `kenshou-rdkafka/kenshou-rdkafka.cabal`. Put `Kenshou/Rdkafka/Client/Offsets.hs` under both existing source roots `kenshou-rdkafka/client-rdkafka` and `kenshou-rdkafka/client-hw`. Select the new import only in the rdkafka build with a manual, default-off `transaction-offset-list` flag and conditional compilation. The comparison client and older builds keep the loop. A version check alone cannot distinguish an unreleased commit from the previous release.

For `many`, take the last processed record per (topic, partition) in poll order. In the enabled adapter add one to each record offset and pass the complete list in one `watched "offsets"` call with the existing timeout. Preserve `transactionProblemOf`, abort handling and commit retries. Leave the single-partition workload unchanged. Report distinct `partitionCount` and actual `offsetCalls` separately. Emit a `committed-*` control event with those counts and the transaction number only in the successful commit branch. In `scripts/transaction-check.sh` check this evidence for enabled cohorts and keep the Redpanda rejection and Apache two-call checks on a legacy build such as `hw-baseline`. The separate background-rebalance check currently expects BUG-1 even on `head`, which conflicts with Plan 21. Report any mismatch there separately from IR-4.

Pin the reachable candidate commit in both `cohort/head.project` and `cohort/head.json`, matching the actual package version, index date and verification date. Enable `+transaction-offset-list` under `package kenshou-rdkafka` in the project. Check the resolved source revision in `dist-head/cache/plan.json` and cohort identity. If the candidate is only local, use a disposable checkout with a local Git source for development and retain the remote verification step. Run the scenario below on its private Redpanda. A mixed transaction reads at least two distinct partitions.

### Milestone 4 — Verify the published package

Before separately authorized publication, validate the exact versioned candidate, including the broker suite, extracted Cabal source distribution and a scratch downstream build. Record its commit, package version and archive digest. After publication fetch the remote tag and compare its peeled commit to the tested commit. Verify the Hackage archive against the tested package.

In the verification checkout advance `cohort/released.project` and `cohort/released.json` together to that Hackage version with an index date including the release. Enable the same flag, check the resolved package source and version, and repeat the worker proof. Check the Cabal bound against the actual release before building. Record the tag, tested commit, package identity, worker revision, run directories and verdicts in IR-4. Keep AC-4 open until the released run passes. This plan grants no permission to push, tag or upload.

## Concrete Steps

From the library root enter `nix develop` with Apple Container running. `just test-it` starts the private Redpanda at `127.0.0.1:39092`. Never use the shared broker on port 9092. Run the first command during milestone 1 and again after adding the milestone 2 cases. Check that the named tests actually ran. The flag tests require the three private native setters listed in [the coverage guide](../testing/coverage.md). Run the remaining checks sequentially after milestone 2 and on the release candidate.

```bash
just test-it '--test-options=-p /transaction-errors/'
just test-mutations transaction
just test
just test-it
cabal haddock lib:rdkafka-hs
just coverage
cabal build lib:rdkafka-hs
python3 scripts/check-coverage.py --allow-open
just docs-check
```

Require passing normal and instrumented suites. Before the inventory check, reconcile compiler exports and the new contract in `docs/testing/coverage-matrix.json` using the existing transaction owner (12), exact test names from `dist-coverage/evidence.json` and the measured fingerprint. Review changed lines in `dist-coverage/reports/misses.json`. The matrix predates the Plan 21 exports. Compare diagnostics with the starting checkout and resolve new gaps. The primary run can also lack supplemental broker and authentication registrations. Report outstanding evidence separately and refresh only proven rows. Record the actual inventory result, including any unresolved failures.

For milestone 3 open a fresh terminal and enter the verification shell.

```bash
cd "$(mori path mori://shinzui/rdkafka-hs-kenshou)"
nix develop
```

Build the candidate and comparison clients. Repeat this block with `cohort=released` for milestone 4. The identity command must print the intended client and native versions with `outcome=passed`. The comparison script must report matching public signatures.

```bash
cohort=head
just build-cohort "$cohort"
just identity "$cohort"
just build-cohort hw-baseline
scripts/client-api-check.sh "$cohort" hw-baseline
just scenario "$cohort" rdkafka/transaction/correctness/consume-transform-produce-exactly-once \
  --set transform.partitions-per-transaction=many --set transform.batch=70 --set transform.kills=0
```

The scenario command bypasses `scripts/transaction-check.sh`. Set `run` to the printed `run=` directory in the same shell. Check the result and worker logs directly. Each command must print `true` and exit zero. The second check requires the new event, so an old worker cannot satisfy it.

```bash
jq -e '
  .outcome == "passed" and .failures == [] and
  (.summaries.verdicts["exactly-once"] |
    .partitionsPerTransaction == "many" and .batch == 70 and .kills == 0 and
    .lastWorker.problemCount == 0 and .inputs > 0 and
    .recordsReadByClient == .inputs and .recordsReadByRpk == .inputs and
    .lag == [0,0,0,0])
' "$run/run-result.json"
jq -es 'any(.[];
  ((.name // "") | startswith("committed-")) and
  (.payload.partitionCount | type == "number" and . >= 2) and
  .payload.offsetCalls == 1
)' "$run"/logs/rdkafka-transformer-*.control.jsonl
```

For remote verification in the library checkout, set `tag` to the published tag and `candidate` to the full tested commit ID. Fetch without updating a local tag and require exit zero from the comparison.

```bash
git fetch --no-tags origin "refs/tags/$tag"
test "$(git rev-parse 'FETCH_HEAD^{commit}')" = "$candidate"
```

## Validation and Acceptance

**AC-1** requires one native call containing both exact positions, unchanged group positions after abort and both positions advanced after commit. The new path must preserve error flags, cleanup and assignment checks.

**AC-2** requires the private broker test and the candidate Redpanda scenario. Both independent readers must see one committed output per input, every partition must have zero lag (no unprocessed records), and the worker must confirm a mixed commit with one offset call. A run with only single-partition commits is inconclusive.

**AC-3** requires unchanged single-record tests and generated documentation showing the offset arithmetic and when to switch to the list function. **AC-4** requires the published tag to match the broker-tested commit and the released cohort to repeat AC-2.

## Idempotence and Recovery

Use fresh fixture names per run. Abort unfinished transactions in cleanup and always release both clients. Keep failed run directories. If no mixed commit appears, inspect the cohort, flag and logged partition counts before retrying with another seed. Rebuild and repeat affected checks after changing a candidate. Stop on a release identity mismatch and never move a published tag.

## Interfaces and Dependencies

```haskell
commitPartitionsOffsetsTransaction ::
  MonadIO m => KafkaProducer -> KafkaConsumer -> [TopicPartition] ->
  Timeout -> m (Maybe TxError)
```

After processing offsets 0 and 1 on partition 0 and offset 0 on partition 1 of `source`, stage both positions together. Use the constructors from `Kafka.Consumer`, including `TopicPartition` defined in `src/Kafka/Consumer/Types.hs`.

```haskell
commitPartitionsOffsetsTransaction producer consumer
  [ TopicPartition source (PartitionId 0) (PartitionOffset 2)
  , TopicPartition source (PartitionId 1) (PartitionOffset 1)
  ] (Timeout 10000)
```

Use the original reader, disable auto commit and supply one concrete nonnegative next position per distinct key. The wrapper passes representable entries through without incrementing, merging or sorting them. Native code ignores logical and invalid offsets and can return success with no positions staged for an empty or all-ignored list. See `mori://confluentinc/librdkafka`, package `mori://confluentinc/librdkafka/packages/librdkafka`, project-relative `librdkafka/src/rdkafka.h` and `librdkafka/src/rdkafka_txnmgr.c` (file-level URIs pending).

`Nothing` indicates send success. Native failures retain fatal, retriable and abort-required flags. For a local membership failure abort, discard buffered work and recreate the async reader in the same group before sending plain positions again. Fresh polls alone cannot disambiguate earlier deliveries. Serialize synchronous or manual polls with sends, discard revoked work and serialize teardown with sends in every mode.

## Revision Note

2026-12-28 — Plan 21 changed how metadata is selected. Reuse its sender, prove the exact native call alongside broker effects and require a successful mixed commit on both candidate and released workers because staging can precede an abort.
